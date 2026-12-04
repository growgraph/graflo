"""Export a database to a graph-tables version, page by page.

An export is an emit whose source is a database. Each vertex type and each
edge is read in pages (:meth:`~graflo.db.conn.Connection.iter_docs`,
:meth:`~graflo.db.conn.Connection.iter_edges`) and turned back into the
neutral rows a version holds: stored names become logical names, and the
fields a database derives on writing (ArangoDB's ``_key``, GraFlo's
``relation`` attribute on edges) are dropped. The pages are staged under the
neutral flavor with coercion, folded and written as emit writes a version
(:mod:`graflo.hq.tables.emit`), so ``_key``, ``_hash`` and the column types
come out as an emitted version's, and the two diff. Memory is bounded by a
page where the backend reads in pages; staging and the fold are on disk.

An export is a rebuild: it holds what the database holds, with no parent.
Its rows are staged under the types of the version the store records the
database holds, when the schema gives that version's tables, so a value a
backend returns as text is coerced back; otherwise the types are inferred.
A field the database holds and the schema does not declare refuses the
export, naming it, before anything is committed.

An edge whose relation is read from the data has a table per relation, as
emit writes them. The database is asked which relations it stores between the
edge's endpoint types (:meth:`~graflo.db.conn.Connection.edge_relations`);
those that declared edges between the same types own are left to them, and
each other relation is read as its own table.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge
from graflo.architecture.tables.contract import (
    NEUTRAL_FLAVOR,
    TablesContract,
    is_reserved,
    tables_contract,
)
from graflo.architecture.tables.layout import edge_table_name, vertex_table_name
from graflo.architecture.tables.manifest import RunScope, SnapshotManifest
from graflo.connections.bulk import BulkConfig
from graflo.connections.onto import DBConfig
from graflo.hq.bulk.ledger import Phase
from graflo.hq.bulk.run import fold_staged, open_staging
from graflo.hq.bulk.stage import Stager
from graflo.hq.tables.emit import emit_version, plan_emit, same_tables, version_schema
from graflo.hq.tables.store import TablesStore, target_identity
from graflo.hq.write_prepare import (
    WriteContext,
    project_edges,
    stored_relation_name,
)
from graflo.onto import DBType

logger = logging.getLogger(__name__)

#: Fields a database derives on every vertex it stores, beyond the schema's.
DERIVED_VERTEX_FIELDS: dict[DBType, frozenset[str]] = {
    DBType.ARANGO: frozenset({"_key"}),
}
#: Fields a database derives on every edge it stores: GraFlo writes the
#: relation as an attribute where edges of several relations share storage.
DERIVED_EDGE_FIELDS: dict[DBType, frozenset[str]] = {
    DBType.ARANGO: frozenset({"_key", "relation"}),
    DBType.POSTGRES: frozenset({"relation"}),
}


class UndeclaredFieldsError(ValueError):
    """The database holds fields the schema does not declare."""


class DatabaseReader:
    """Reads a database written under *schema* as the neutral rows of a version."""

    def __init__(self, schema: Schema, flavor: DBType) -> None:
        self.schema = schema
        self.flavor = flavor
        self.ctx = WriteContext.for_flavor(schema, flavor)
        self.contract: TablesContract = tables_contract(schema)
        self.undeclared: dict[str, set[str]] = {}

    def _keep(
        self,
        table: str,
        doc: dict[str, Any],
        declared: set[str],
        derived: frozenset[str],
    ) -> dict[str, Any]:
        extra = set(doc) - declared - derived
        if extra:
            self.undeclared.setdefault(table, set()).update(extra)
        return {k: v for k, v in doc.items() if k in declared}

    def containers(self, db: Any, page_size: int) -> Iterator[GraphContainer]:
        """Every vertex type, then every edge, as containers of one page each."""
        vc = self.ctx.db_aware.vertex_config
        keys = self.ctx.keys
        derived = DERIVED_VERTEX_FIELDS.get(self.flavor, frozenset())
        for vertex in self.schema.core_schema.vertex_config.vertices:
            name = vertex.name
            table = vertex_table_name(name)
            declared = {
                c.name
                for c in self.contract.vertices[table].columns
                if not is_reserved(c.name)
            }
            vertex_derived = derived | set(vc.identity_fields(name))
            for page in db.iter_docs(vc.vertex_dbname(name), page_size=page_size):
                docs = [
                    self._keep(
                        table,
                        keys.logical_vertex_doc(name, doc),
                        declared,
                        vertex_derived,
                    )
                    for doc in page
                ]
                yield GraphContainer(vertices={name: docs})
        for edge in self.schema.core_schema.edge_config.values():
            relations = (
                [edge.relation]
                if edge.relation is not None
                else self._data_relations(db, edge)
            )
            for relation in relations:
                yield from self._edge_pages(db, edge, relation, page_size)

    def _data_relations(self, db: Any, edge: Edge) -> list[str | None]:
        """The relations *db* stores for *edge*, whose relation is read from the data.

        Relations that declared edges between the same vertex types own, under
        the names they are stored by, are left to them. A relation read from
        the data is stored under its own name.

        Raises:
            ValueError: The backend cannot list the relations it stores.
        """
        stored = project_edges(self.ctx, edge, None, [])
        try:
            names = db.edge_relations(
                stored.source_class,
                stored.target_class,
                collection_name=stored.collection_name,
            )
        except NotImplementedError as exc:
            raise ValueError(
                f"edge {edge.source} -> {edge.target} takes its relation from the "
                f"data, and {exc}"
            ) from exc
        pair = (edge.source, edge.target)
        owned = {
            stored_relation_name(self.ctx, other, other.relation)
            for other in self.schema.core_schema.edge_config.values()
            if (other.source, other.target) == pair and other.relation is not None
        }
        return [name for name in names if name not in owned]

    def _edge_pages(
        self, db: Any, edge: Edge, relation: str | None, page_size: int
    ) -> Iterator[GraphContainer]:
        """The edges of *edge* under the concrete *relation*, a container per page."""
        keys = self.ctx.keys
        edge_id = (edge.source, edge.target, relation)
        contract = self.contract.edge(edge_id)
        table = edge_table_name(edge_id)
        declared = {
            c.name for c in contract.columns if c.role in ("identity", "property")
        }
        derived = DERIVED_EDGE_FIELDS.get(self.flavor, frozenset())
        # Where relations share storage, each row carries its own: keep this one's.
        shared = edge.relation is None and "relation" in derived
        stored = project_edges(self.ctx, edge, relation, [])
        pages = db.iter_edges(
            stored.source_class,
            stored.target_class,
            stored.relation_name,
            match_keys_source=stored.match_keys_source,
            match_keys_target=stored.match_keys_target,
            collection_name=stored.collection_name,
            page_size=page_size,
        )
        for page in pages:
            logical = keys.logical_edge_triples(
                edge.edge_id, edge.source, edge.target, page
            )
            rows = [
                (
                    {f: source.get(f) for f in contract.source_identity},
                    {f: target.get(f) for f in contract.target_identity},
                    self._keep(table, props or {}, declared, derived),
                )
                for source, target, props in logical
                if not shared or (props or {}).get("relation") == relation
            ]
            if rows:
                yield GraphContainer(edges={edge_id: rows})

    def check(self) -> None:
        """Refuse an export that met fields the schema does not declare.

        Raises:
            UndeclaredFieldsError: Naming each table and its fields.
        """
        if self.undeclared:
            listed = "; ".join(
                f"{table}: {sorted(fields)}"
                for table, fields in sorted(self.undeclared.items())
            )
            raise UndeclaredFieldsError(
                f"the database holds fields the schema does not declare ({listed}); "
                "declare them to export them"
            )


def export_schema(
    store: TablesStore, source: DBConfig, schema: Schema | None
) -> Schema:
    """The schema *source* is read with: *schema*, or that of the version it holds.

    The version is the one the store's watermark for *source* names. When
    *source* leaves its database unnamed, the one watermark that matches it
    otherwise names it, and *source* takes that name. The version's schema is
    taken as authored (:meth:`~graflo.hq.tables.store.TablesStore.authored_schema`),
    so the export infers what the version inferred.

    Raises:
        ValueError: No *schema* is given and no single watermark matches *source*.
    """
    if schema is not None:
        return schema
    identity = target_identity(source)
    mark = store.watermark(identity)
    if mark is None and identity.database is None and identity.schema_name is None:
        unnamed = identity.model_dump(exclude={"database", "schema_name"})
        found = [
            m
            for m in store.watermarks()
            if m.target.model_dump(exclude={"database", "schema_name"}) == unnamed
        ]
        if len(found) == 1:
            mark = found[0]
            source.database = mark.target.database
            source.schema_name = mark.target.schema_name
    if mark is None:
        raise ValueError(
            f"the store {store.root} records no single version for the "
            f"{identity.db_type} database {identity.target_id()}; give the schema "
            "it was written under"
        )
    return store.authored_schema(mark.snapshot)


def _held_types(schema: Schema, store: TablesStore, source: DBConfig) -> Schema | None:
    """*schema* with the types of the version *source* holds pinned, to stage under.

    A backend may return a typed value as text (PostgreSQL stores every scalar
    as ``TEXT``); staging under the held version's types coerces it back, as
    an emit stages under its parent's, and the fields stay recorded as
    inferred. None when the store records no version for *source*, or
    *schema* gives other tables than that version: the rows' types are then
    inferred from what the database returns.
    """
    mark = store.watermark(target_identity(source))
    if mark is None:
        return None
    try:
        return same_tables(schema, store, mark.snapshot)
    except ValueError:
        return None


def export_version(
    schema: Schema,
    store: TablesStore,
    source: DBConfig,
    staging_dir: Path,
    *,
    page_size: int = 10_000,
) -> SnapshotManifest:
    """Write what database *source* holds as a new version; record that it holds it.

    *schema* is the schema the database was written under, as authored (no
    flavor resolved). The run resumes from *staging_dir*: a stopped read is
    read again; a finished fold is kept.

    Raises:
        ValueError: The source cannot export, an edge takes its relation from
            the data, or the staging directory holds another run.
        UndeclaredFieldsError: The database holds undeclared fields.
    """
    from graflo.db.conn import ConnectionCapability
    from graflo.db.manager import ConnectionManager
    from graflo.hq.tables.lock import writing

    staging_dir = Path(staging_dir)
    ledger = open_staging(staging_dir, "export")
    plan = plan_emit(staging_dir, store, rebuild=True)
    with writing(store, plan.snapshot_id, plan.parent, rebuild=plan.rebuild):
        staged_schema = _held_types(schema, store, source) or version_schema(
            schema, store, plan
        )
        if not ledger.has(Phase.STAGED):
            read_schema = schema.model_copy(deep=True)
            read_schema.db_profile.db_flavor = source.connection_type
            read_schema.finish_init()
            reader = DatabaseReader(read_schema, source.connection_type)
            stager = Stager(
                staged_schema,
                WriteContext.for_flavor(staged_schema, NEUTRAL_FLAVOR),
                staging_dir,
                version=True,
            )
            db = ConnectionManager.open_read_connection(
                source, require=ConnectionCapability.GRAPH_EXPORT
            )
            try:
                for batch, gc in enumerate(reader.containers(db, page_size)):
                    stager.stage(gc, (0, 0, batch, 0), copy_reserved=True)
            finally:
                db.close()
            reader.check()
            ledger.mark(Phase.STAGED)
        counts = fold_staged(staging_dir, ledger, BulkConfig(), dense_ids=False)
        identity = target_identity(source)
        manifest = emit_version(
            schema,
            staging_dir,
            ledger,
            store,
            plan,
            counts,
            RunScope(sources={"database": [identity.target_id()]}),
            staged_schema,
            kind="export",
        )
    store.record_holds(identity, manifest.id, "export")
    logger.info(
        "Exported %s %s to graph-tables version %s",
        identity.db_type,
        identity.target_id(),
        manifest.id,
    )
    return manifest


__all__ = [
    "DERIVED_EDGE_FIELDS",
    "DERIVED_VERTEX_FIELDS",
    "DatabaseReader",
    "UndeclaredFieldsError",
    "export_schema",
    "export_version",
]
