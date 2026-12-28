"""A graph-tables store as a database: writes build versions, reads see the latest.

Writes and deletes go to the store's run, which commits them as one version
(:class:`~graflo.hq.tables.writer.VersionWriter`; the runs of the process are
kept by :mod:`graflo.hq.tables.runs`). A run is begun with :meth:`begin_run`
and finished with :meth:`end_run`; writes made outside one start a run of this
connection that commits when it is closed. Reads see the latest version with
the open run's writes over it (:class:`~graflo.hq.tables.view.VersionView`).

Reads run in DuckDB, in process: a vertex or an edge endpoint is looked up by
its address, and a filter runs in SQL when it renders faithfully, else in
Python (:mod:`graflo.hq.tables.filters`). Defining a
schema, clearing the data and a ``recreate`` each commit an empty version,
after writing an open implicit run as its own version.
"""

from __future__ import annotations

import logging
import shutil
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from graflo.architecture.graph_types import EdgeDirection, EdgeId, GraphContainer
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import VertexConfig
from graflo.connections.bulk import BulkConfig
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.db.aggregation import aggregation_result, check_aggregation, hashable_key
from graflo.db.bulk import (
    BulkCounts,
    BulkEdgeChunk,
    BulkPlan,
    BulkVertexChunk,
    StoredEdgeId,
)
from graflo.db.conn import (
    DEFAULT_DELETE_CHUNK_SIZE,
    Connection,
    NamespaceNotFoundError,
    SchemaExistsError,
)
from graflo.db.traversal import bfs_neighbors, edge_query_name
from graflo.filter.onto import FilterExpression, conjoin
from graflo.onto import AggregationType, DBType
from graflo.util.typed_values import IdentityKeyError, edge_ends, typed_key

if TYPE_CHECKING:
    from graflo.architecture.contract.ingestion.aggregate import ResourceAggregate
    from graflo.architecture.graph_types.part import PartWrite
    from graflo.architecture.pipeline.runtime.tombstone import Tombstone
    from graflo.architecture.tables.aggregates import Support
    from graflo.architecture.tables.manifest import RunScope
    from graflo.hq.tables.parts import PartsReport

logger = logging.getLogger(__name__)


def _matcher(*filters: Any) -> Callable[[dict[str, Any]], bool]:
    """A predicate for the ``AND`` of *filters*; ``None`` operands are skipped."""
    predicate = conjoin(*filters)
    if predicate is None:
        return lambda _doc: True

    def _keep(doc: dict[str, Any]) -> bool:
        try:
            return predicate.matches(doc)
        except Exception:
            # A document missing a filtered field simply does not match.
            return False

    return _keep


def _address(doc: Any, fields: Sequence[str]) -> str | None:
    """The typed key of *doc* over *fields*, as the tables' ``_key`` holds it.

    ``None`` when a field is missing: such a document addresses no vertex.
    """
    if not isinstance(doc, dict) or not fields:
        return None
    values = [doc.get(field) for field in fields]
    if any(value is None for value in values):
        return None
    try:
        return typed_key(values)
    except IdentityKeyError:
        return None


def _aggregate(
    function: AggregationType, docs: list[dict[str, Any]], field: str | None
) -> Any:
    """The raw aggregate of *docs*, before :func:`aggregation_result` shapes it."""
    if function == AggregationType.COUNT:
        return len(docs)
    values = [doc[field] for doc in docs if field and doc.get(field) is not None]
    if function == AggregationType.SORTED_UNIQUE:
        distinct: list[Any] = []
        for value in values:
            if value not in distinct:
                distinct.append(value)
        return distinct
    if not values:
        return None
    if function == AggregationType.MAX:
        return max(values)
    if function == AggregationType.MIN:
        return min(values)
    return sum(values) / len(values)


def _concerns(name: str | EdgeId, key: str, vertex_type: str, at: str) -> bool:
    """Whether the element *key* of *name* is the vertex keyed *at*, or an edge of it."""
    if isinstance(name, str):
        return (name, key) == (vertex_type, at)
    return (vertex_type, at) in zip(name[:2], edge_ends(key), strict=True)


class GraphTablesConnection(Connection):
    """Read and write a graph-tables store (:class:`GraphTablesConfig`).

    Does not declare ``supports_query_timeout``: reads run in process with
    nothing to cancel them, so ``timeout_s`` is accepted and ignored.
    """

    flavor = DBType.GRAPH_TABLES
    supports_graph_export = True
    supports_schema_introspection = True
    #: Introspection reads the schema the latest version was written under.
    schema_introspection_is_sampled = False
    #: Guards are evaluated with the filters, on every document and edge row read.
    supports_read_guard = True
    supports_union_merge = True
    #: A field the write leaves out of ``union_properties`` replaces the folded
    #: members, from that write on.
    supports_union_replace = True
    supports_membership_read = True
    supports_bulk_load = True
    #: The fold keeps each source's latest target of a ``merge: replace`` edge;
    #: an ``exclusive`` edge's writer still reads the stored targets
    #: (:meth:`fetch_edge_targets`) to refuse a second one.
    supports_folded_replace = True
    supports_edge_target_read = True
    supports_instance_delete = True
    supports_schema_extend = True
    supports_scoped_delete = True
    supports_query_timeout = False

    def __init__(self, config: GraphTablesConfig) -> None:
        from graflo.hq.tables.store import TablesStore

        super().__init__()
        self.config = config
        self.store = TablesStore(config.root)
        self._key = self.store.root
        self._committed: tuple[str | None, Any] | None = None

    # -- runs -----------------------------------------------------------------

    def begin_run(
        self,
        schema: Schema,
        *,
        rebuild: bool = False,
        maintained: bool | None = None,
        scope: RunScope | None = None,
        resume_in: Path | None = None,
    ) -> None:
        _runs().begin(
            self.store,
            schema,
            rebuild=rebuild,
            maintained=maintained,
            scope=scope,
            staging_dir=resume_in or self.config.staging_dir,
            resumable=resume_in is not None,
            bulk=self.config.bulk,
            lease_seconds=self.config.lease_seconds,
        )

    def end_run(self, *, commit: bool) -> str | None:
        return _runs().end(self._key, commit=commit)

    def checkpoint_run(self) -> str | None:
        return _runs().checkpoint(self._key)

    def _run(self) -> Any:
        """The open run of the store; one of this connection's, when none is open."""
        return _runs().writer(
            self.store,
            id(self),
            staging_dir=self.config.staging_dir,
            bulk=self.config.bulk,
            lease_seconds=self.config.lease_seconds,
        )

    def abandon(self) -> None:
        """Mark the store's implicit run failed: it is dropped, not committed.

        Writes made outside a run are kept only when every block that made
        them ended cleanly. An explicit run is ended by its holder
        (:func:`~graflo.db.manager.write_run`), which drops it on an error.
        """
        _runs().abandon(self._key)

    def close(self) -> None:
        _runs().close(self._key, id(self))

    def _view(self) -> Any:
        """The open run's view, or the latest version's (kept while it is the latest)."""
        from graflo.hq.tables.view import VersionView

        writer = _runs().current(self._key)
        if writer is not None:
            return writer.view()
        if not self._exists():
            return VersionView(self.store, None, None)
        latest = self.store.latest()
        if self._committed is not None and self._committed[0] == latest:
            return self._committed[1]
        view = VersionView(
            self.store,
            latest,
            self.store.version_schema(latest).pinned() if latest else None,
        )
        self._committed = (latest, view)
        return view

    def _exists(self) -> bool:
        try:
            self.store.open(create=False)
        except FileNotFoundError:
            return False
        return True

    def _open_store(self) -> Any:
        return self.store.open(create=True)

    def _end_implicit_run(self) -> None:
        _runs().end_implicit(self._key)

    def _commit_empty(self, schema: Schema) -> str:
        """Commit a version holding no rows under *schema*, on no parent."""
        return _runs().commit_empty(
            self._open_store(),
            schema,
            staging_dir=self.config.staging_dir,
            lease_seconds=self.config.lease_seconds,
        )

    # -- the store as a database ------------------------------------------------

    def create_database(self, name: str) -> None:
        self._open_store()

    def delete_database(self, name: str) -> None:
        if self.store.remote:
            raise NotImplementedError(
                "deleting an s3:// graph-tables store is left to the object store's tools"
            )
        self._end_implicit_run()
        root = Path(self.store.root)
        if root.exists():
            shutil.rmtree(root)

    def define_schema(self, schema: Schema) -> None:
        self.apply_target_schema(schema, recreate=True)

    def delete_graph_structure(
        self,
        vertex_types: tuple[str, ...] | list[str] = (),
        graph_names: tuple[str, ...] | list[str] = (),
        delete_all: bool = False,
    ) -> None:
        if delete_all and self._exists():
            latest = self.store.latest()
            if latest is not None:
                self._commit_empty(self.store.version_schema(latest).authored)

    def ensure_target_namespace(self, schema: Schema, *, create: bool) -> None:
        if self._exists():
            return
        if not create:
            raise NamespaceNotFoundError(
                f"graph-tables store {self.store.root} does not exist; create it "
                "or call with create_namespace=True"
            )
        self._open_store()

    def apply_target_schema(
        self,
        schema: Schema,
        *,
        recreate: bool,
        create_namespace: bool = True,
    ) -> None:
        """Commit an empty version under *schema*; refused over a version unless *recreate*.

        Inside an explicit run whose version has no parent (an empty store,
        or a rebuild), the schema is the run's and joins its version.
        """
        self.report_edge_direction_support(schema)
        if self._exists() and self.store.latest() is not None and not recreate:
            raise SchemaExistsError(
                f"graph-tables store {self.store.root} already holds a version"
            )
        if not create_namespace and not self._exists():
            raise NamespaceNotFoundError(
                f"graph-tables store {self.store.root} does not exist"
            )
        if _runs().define_in_run(self._key, schema):
            return
        self._commit_empty(schema)

    def extend_schema(self, schema: Schema) -> None:
        """Commit the latest version again under *schema*, which adds to its tables."""
        _runs().extend(
            self.store,
            schema,
            staging_dir=self.config.staging_dir,
            lease_seconds=self.config.lease_seconds,
        )

    def init_db(
        self,
        schema: Schema,
        recreate_schema: bool = False,
        *,
        create_namespace: bool = True,
    ) -> None:
        """Make the store if allowed, then commit an empty version under *schema*."""
        self.ensure_target_namespace(schema, create=create_namespace)
        self.apply_target_schema(
            schema, recreate=recreate_schema, create_namespace=create_namespace
        )

    def clear_data(self, schema: Schema) -> None:
        """Commit an empty version under the schema of the latest one."""
        latest = self.store.latest() if self._exists() else None
        self._commit_empty(
            self.store.version_schema(latest).authored if latest is not None else schema
        )

    # -- writes -----------------------------------------------------------------

    def upsert_docs_batch(
        self,
        docs: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...],
        **kwargs: Any,
    ) -> None:
        if kwargs.get("dry") or not docs:
            return
        self._run().stage(
            GraphContainer(vertices={class_name: list(docs)}),
            unioned={class_name: tuple(kwargs.get("union_properties") or ())},
        )

    def insert_edges_batch(
        self,
        docs_edges: list[list[dict[str, Any]]] | list[Any] | None,
        source_class: str,
        target_class: str,
        relation_name: str,
        match_keys_source: tuple[str, ...],
        match_keys_target: tuple[str, ...],
        filter_uniques: bool = True,
        head: int | None = None,
        **kwargs: Any,
    ) -> None:
        if kwargs.get("dry") or not docs_edges:
            return
        edge_id = (source_class, target_class, relation_name or None)
        rows = [tuple(row) for row in docs_edges]
        self._run().stage(
            GraphContainer(edges={edge_id: rows}),
            unioned={edge_id: tuple(kwargs.get("union_properties") or ())},
        )

    def delete_vertices(
        self,
        class_name: str,
        key_docs: list[dict[str, Any]],
        match_keys: tuple[str, ...],
        *,
        chunk_size: int = DEFAULT_DELETE_CHUNK_SIZE,
    ) -> None:
        if key_docs:
            self._run().delete_vertices(class_name, list(key_docs))

    def delete_edges(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        endpoints: list[tuple[dict[str, Any], dict[str, Any]]],
        match_keys_source: tuple[str, ...],
        match_keys_target: tuple[str, ...],
        *,
        collection_name: str | None = None,
        chunk_size: int = DEFAULT_DELETE_CHUNK_SIZE,
    ) -> None:
        if endpoints:
            edge_id = (source_class, target_class, relation_name or None)
            self._run().delete_edges(edge_id, list(endpoints))

    def delete_scoped_vertices(self, class_name: str, field: str, value: Any) -> None:
        run = self._run()
        identity = run.schema.core_schema.vertex_config.identity_properties(class_name)
        doomed = [
            {f: doc.get(f) for f in identity}
            for doc in run.view().vertex_records(class_name)
            if doc.get(field) == value
        ]
        if doomed:
            run.delete_vertices(class_name, doomed)

    def delete_scoped_edges(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        field: str,
        value: Any,
        *,
        collection_name: str | None = None,
    ) -> None:
        run = self._run()
        edge_id = (source_class, target_class, relation_name or None)
        doomed = [
            record
            for record in run.view().edge_records(edge_id)
            if record[2].get(field) == value
        ]
        if doomed:
            run.delete_edge_rows(edge_id, doomed)

    # -- parts of a maintained manifest -----------------------------------------

    @property
    def run_resumed(self) -> bool:
        """Whether the store's open run was resumed from its staging directory."""
        run = self._run()
        return bool(run.resumable and run.resumed)

    def write_parts(
        self,
        writer: str,
        aggregates: Mapping[str, ResourceAggregate],
        writes: Sequence[PartWrite],
        tombstones: Sequence[Tombstone] = (),
    ) -> PartsReport:
        """Replace the parts *writes* hold and remove those *tombstones* name, in the run.

        See :func:`graflo.hq.tables.parts.apply_parts`.
        """
        from graflo.hq.tables.parts import apply_parts

        return apply_parts(self._run(), writer, aggregates, writes, tombstones)

    def write_derived(self, container: GraphContainer, removed: GraphContainer) -> None:
        """Write and remove elements of derived types, in the run.

        See :func:`graflo.hq.tables.parts.apply_derived`.
        """
        from graflo.hq.tables.parts import apply_derived

        apply_derived(self._run(), container, removed)

    def supports(
        self, name: str | EdgeId, *, about: tuple[str, str] | None = None
    ) -> list[Support]:
        """The supports of the derived vertex type or edge *name*: the open run's, else the latest version's.

        *about*, a vertex type and the :func:`typed_key` of one of its vertices,
        keeps those of that vertex, or of the edges it is an end of.
        """
        from graflo.architecture.tables.layout import edge_table_name
        from graflo.hq.tables.aggregates import read_supports

        table = name if isinstance(name, str) else edge_table_name(name)
        writer = _runs().current(self._key)
        if writer is not None:
            held = writer.read_supports(table)
            return [s for s in held if about is None or _concerns(name, s.key, *about)]
        latest = self.store.latest() if self._exists() else None
        if latest is None:
            return []
        con = self.store.connect()
        try:
            stored = self.store.snapshot(latest).supports.get(table)
            key = None if about is None else about[1]
            return [
                s
                for s in read_supports(con, self.store, stored, containing=key)
                if about is None or _concerns(name, s.key, *about)
            ]
        finally:
            con.close()

    def derived_hashes(self, name: str) -> dict[str, str]:
        """The hash of each vertex of the derived type *name* that reconcile wrote, by key.

        From the open run, else the latest version. A vertex only edges name is
        not among them.
        """
        from graflo.hq.tables.aggregates import read_parts
        from graflo.hq.tables.parts import DERIVED_WRITER

        writer = _runs().current(self._key)
        if writer is not None:
            held = writer.writer_parts(name, DERIVED_WRITER)
            return {key: part.hash for key, part in held.items()}
        latest = self.store.latest() if self._exists() else None
        if latest is None:
            return {}
        con = self.store.connect()
        try:
            table = self.store.snapshot(latest).aggregates.get(name)
            return {
                part.key: part.hash
                for part in read_parts(con, self.store, table)
                if part.writer == DERIVED_WRITER
            }
        finally:
            con.close()

    # -- bulk load: staged in a run, committed by bulk_finish -----------------

    def bulk_begin(
        self,
        schema: Schema,
        cfg: BulkConfig,
        *,
        recreate: bool = False,
        resume: bool = False,
    ) -> BulkPlan:
        """Define *schema* through the first-write guard, then begin a run.

        A run does not outlive its process, so a resumed load writes every
        chunk again, in a new run: one a stopped load left open is dropped.

        Raises:
            ValueError: Another run, not a stopped load's, is open on the store.
        """
        _runs().drop_stopped_load(self._key)
        self.ensure_target_namespace(schema, create=True)
        if not resume:
            self.apply_target_schema(schema, recreate=recreate)
        _runs().begin(
            self.store,
            schema,
            staging_dir=self.config.staging_dir,
            bulk=self.config.bulk,
            lease_seconds=self.config.lease_seconds,
            bulk_load=True,
        )
        return BulkPlan(max_parallel=1, restart=resume)

    def bulk_write_vertices(self, schema: Schema, chunk: BulkVertexChunk) -> None:
        self._run().stage(GraphContainer(vertices={chunk.class_name: chunk.rows}))

    def bulk_prepare_edges(self, schema: Schema) -> None:
        """Nothing to prepare: edges name their endpoints by key."""

    def bulk_write_edges(self, schema: Schema, chunk: BulkEdgeChunk) -> None:
        edge_id = (chunk.source_class, chunk.target_class, chunk.relation_name or None)
        rows = [tuple(row) for row in chunk.rows]
        self._run().stage(GraphContainer(edges={edge_id: rows}))

    def bulk_finish(self, schema: Schema) -> BulkCounts:
        """Commit the run; count the rows of the version it wrote."""
        version = self.end_run(commit=True)
        assert version is not None
        snapshot = self.store.snapshot(version)
        edges: dict[StoredEdgeId, int] = {
            (table.source, table.relation, table.target): sum(
                f.rows for f in table.files
            )
            for table in snapshot.edges.values()
        }
        return BulkCounts(
            vertices={
                name: sum(f.rows for f in table.files)
                for name, table in snapshot.vertices.items()
            },
            edges=edges,
        )

    # -- reads ------------------------------------------------------------------

    def fetch_docs(
        self,
        class_name: str,
        filters: list[Any] | dict[str, Any] | FilterExpression | None = None,
        limit: int | None = None,
        return_keys: list[str] | None = None,
        unset_keys: list[str] | None = None,
        guard: FilterExpression | None = None,
        *,
        timeout_s: float | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """Documents of *class_name*, one per entity, that match *filters*.

        Args:
            guard: A trusted predicate every document must also satisfy.
        """

        def _project(doc: dict[str, Any]) -> dict[str, Any]:
            if return_keys:
                doc = {k: doc.get(k) for k in return_keys}
            if unset_keys:
                doc = {k: v for k, v in doc.items() if k not in unset_keys}
            return doc

        view = self._view()
        return [
            _project(doc)
            for doc in _matching(view, class_name, (filters, guard), limit)
        ]

    def vertex_address(
        self, doc: dict[str, Any], identity_properties: Sequence[str]
    ) -> str | None:
        """The typed key of *doc* over every identity property, the tables' ``_key``.

        Values keep their types: ``1`` and ``"1"`` address two vertices, as
        they key two rows.
        """
        return _address(doc, identity_properties)

    def fetch_vertices_at(
        self,
        class_name: str,
        identity_properties: Sequence[str],
        addresses: Sequence[str],
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """The documents of *class_name* whose typed key is one of *addresses*."""
        wanted = set(addresses)
        if not identity_properties or not wanted:
            return []
        view = self._view()
        if view.identity(class_name) == list(identity_properties):
            return list(view.vertex_records(class_name, keys=wanted))
        return [
            doc
            for doc in view.vertex_records(class_name)
            if _address(doc, identity_properties) in wanted
        ]

    def fetch_edges(
        self,
        from_type: str,
        from_id: str,
        edge_type: str | None = None,
        to_type: str | None = None,
        to_id: str | None = None,
        filters: list[Any] | dict[str, Any] | None = None,
        limit: int | None = None,
        return_keys: list[str] | None = None,
        unset_keys: list[str] | None = None,
        direction: EdgeDirection = EdgeDirection.OUT,
        *,
        timeout_s: float | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """Edges incident to one vertex, read from the edge tables by its address."""
        view = self._view()
        keep = _matcher(filters)
        matched: list[dict[str, Any]] = []
        for edge_id, edge in _edges_named(view, edge_type, self.flavor):
            source_identity = view.identity(edge.source) or []
            target_identity = view.identity(edge.target) or []
            sides = []
            if direction is not EdgeDirection.IN and edge.source == from_type:
                sides.append("out")
            if direction is not EdgeDirection.OUT and edge.target == from_type:
                sides.append("in")
            for side in sides:
                if side == "out" and to_type is not None and edge.target != to_type:
                    continue
                if side == "in" and to_type is not None and edge.source != to_type:
                    continue
                records = view.edge_records(
                    edge_id,
                    sources=[from_id] if side == "out" else None,
                    targets=[from_id] if side == "in" else None,
                )
                for source_doc, target_doc, weight in records:
                    row = {
                        **weight,
                        "_from_key": _address(source_doc, source_identity),
                        "_to_key": _address(target_doc, target_identity),
                    }
                    if side == "in" and "out" in sides and row["_from_key"] == from_id:
                        continue  # a loop, already read as an outgoing edge
                    far = row["_to_key"] if side == "out" else row["_from_key"]
                    if to_id is not None and far != to_id:
                        continue
                    if not keep(row):
                        continue
                    matched.append(row)
                    if limit is not None and len(matched) >= limit:
                        return _projected(matched, return_keys, unset_keys)
        return _projected(matched, return_keys, unset_keys)

    def fetch_present_documents(
        self,
        batch: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...],
        keep_keys: list[str] | tuple[str, ...] | None = None,
        flatten: bool = False,
        filters: list[Any] | dict[str, Any] | None = None,
    ) -> list[dict[str, Any]] | dict[int, list[dict[str, Any]]]:
        if not match_keys:
            return [] if flatten else {}
        existing = _stored_at(self._view(), class_name, match_keys, batch)
        if flatten:
            present: list[dict[str, Any]] = []
            for doc in batch:
                match = existing.get(_address(doc, match_keys))
                if match is not None:
                    present.append(match)
            return present
        result: dict[int, list[dict[str, Any]]] = {}
        for index, doc in enumerate(batch):
            match = existing.get(_address(doc, match_keys))
            if match is not None:
                result[index] = [match]
        return result

    def _aggregate(
        self,
        class_name: str,
        aggregation_function: AggregationType,
        discriminant: str | None = None,
        aggregated_field: str | None = None,
        filters: FilterExpression | list[Any] | dict[str, Any] | None = None,
        *,
        timeout_s: float | None = None,
    ) -> Any:
        """Aggregate over the documents of a vertex type, read in full."""
        function = check_aggregation(aggregation_function, aggregated_field)
        docs = self.fetch_docs(class_name, filters=cast(Any, filters))
        if discriminant is None:
            return aggregation_result(
                function,
                [(None, _aggregate(function, docs, aggregated_field))],
                grouped=False,
            )
        groups: dict[Any, list[dict[str, Any]]] = {}
        for doc in docs:
            groups.setdefault(hashable_key(doc.get(discriminant)), []).append(doc)
        return aggregation_result(
            function,
            [
                (key, _aggregate(function, members, aggregated_field))
                for key, members in groups.items()
            ],
            grouped=True,
        )

    def keep_absent_documents(
        self,
        batch: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...],
        keep_keys: list[str] | tuple[str, ...] | None = None,
        filters: list[Any] | dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if not match_keys:
            return batch
        existing = _stored_at(self._view(), class_name, match_keys, batch)
        return [doc for doc in batch if _address(doc, match_keys) not in existing]

    def define_vertex_indexes(
        self, vertex_config: VertexConfig, schema: Schema | None = None
    ) -> None:
        return None

    def define_edge_indexes(
        self, edges: list[Edge], schema: Schema | None = None
    ) -> None:
        return None

    def introspect_graph_schema(
        self,
        schema_name: str | None = None,
        *,
        sample_limit: int = 100,
    ) -> Schema:
        schema = self._view().schema
        if schema is None:
            raise ValueError(f"graph-tables store {self.store.root} holds no version")
        return schema

    def fetch_all_docs(
        self,
        class_name: str,
        *,
        limit: int | None = None,
        timeout_s: float | None = None,
    ) -> list[dict[str, Any]]:
        return self.fetch_docs(class_name, limit=limit)

    def fetch_all_edges(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        *,
        match_keys_source: tuple[str, ...] | None = None,
        match_keys_target: tuple[str, ...] | None = None,
        limit: int | None = None,
        collection_name: str | None = None,
    ) -> list[list[dict[str, Any]]]:
        edge_id = (source_class, target_class, relation_name or None)
        return [list(r) for r in _take(self._view().edge_records(edge_id), limit)]

    def edge_relations(
        self,
        source_class: str,
        target_class: str,
        *,
        collection_name: str | None = None,
    ) -> list[str | None]:
        """The relations edges between two vertex types are stored under, sorted."""
        found = {
            relation
            for source, target, relation in self._view().edge_ids()
            if (source, target) == (source_class, target_class)
        }
        return sorted(found, key=lambda r: (r is not None, r or ""))

    def fetch_edge_targets(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        sources: list[dict[str, Any]],
        match_keys_source: tuple[str, ...],
        match_keys_target: tuple[str, ...],
        *,
        collection_name: str | None = None,
        chunk_size: int = DEFAULT_DELETE_CHUNK_SIZE,
    ) -> dict[int, list[dict[str, Any]]]:
        """The stored targets of each source's edges, read from the folded rows."""
        found: dict[int, list[dict[str, Any]]] = {}
        if not match_keys_source or not match_keys_target:
            return found
        stored: dict[str, list[dict[str, Any]]] = {}
        edge_id = (source_class, target_class, relation_name or None)
        view = self._view()
        addresses = None
        if view.identity(source_class) == list(match_keys_source):
            addresses = {
                a for doc in sources if (a := _address(doc, match_keys_source))
            }
            if not addresses:
                return found
        for source_doc, target_doc, _ in view.edge_records(edge_id, sources=addresses):
            source_key = _address(source_doc, match_keys_source)
            target_key = _address(target_doc, match_keys_target)
            if source_key is None or target_key is None:
                continue
            stored.setdefault(source_key, []).append(
                {k: target_doc[k] for k in match_keys_target}
            )
        for position, doc in enumerate(sources):
            key = _address(doc, match_keys_source)
            if key is not None and key in stored:
                found[position] = [dict(target) for target in stored[key]]
        return found

    def _graph_neighbors(
        self,
        vertex_type: str,
        key: str | dict[str, Any],
        *,
        hops: int = 1,
        direction: EdgeDirection = EdgeDirection.OUT,
        edge_types: Sequence[str] | None = None,
        filters: Any | None = None,
        limit: int | None = None,
        schema: Schema | None = None,
        guard: FilterExpression | None = None,
        timeout_s: float | None = None,
    ) -> GraphContainer:
        """The default breadth-first walk, with *guard* applied to every element."""
        return bfs_neighbors(
            self,
            anchor_type=vertex_type,
            anchor_key=key,
            hops=hops,
            direction=direction,
            edge_types=edge_types,
            filters=filters,
            limit=limit,
            schema=schema,
            guard=guard,
        )

    def export_graph_container(
        self, schema: Schema, *, limit: int | None = None
    ) -> GraphContainer:
        """The latest version (with an open run's writes), by logical names."""
        view = self._view()
        stored = view.schema or schema
        vertices = {
            name: _take(view.vertex_records(name), limit)
            for name in stored.core_schema.vertex_config.vertex_set
        }
        edges: dict[EdgeId, list[Any]] = {
            edge_id: [tuple(r) for r in _take(view.edge_records(edge_id), limit)]
            for edge_id in view.edge_ids()
        }
        return GraphContainer(
            vertices={k: v for k, v in vertices.items() if v},
            edges={k: v for k, v in edges.items() if v},
        )


def _matching(
    view: Any, class_name: str, filters: tuple[Any, ...], limit: int | None
) -> Iterator[dict[str, Any]]:
    """The documents of *class_name* matching every one of *filters*, at most *limit*.

    The filters run in DuckDB when they render faithfully
    (:func:`~graflo.hq.tables.filters.render_filter`), else in Python.
    """
    from graflo.hq.tables.filters import render_filter

    table = view.vertex_table(class_name)
    if table is None:
        return
    predicate = conjoin(*filters)
    where = render_filter(predicate, table.fields)
    if where is not None:
        yield from view.vertex_records(class_name, where=where, limit=limit)
        return
    keep = _matcher(predicate)
    kept = (doc for doc in view.vertex_records(class_name) if keep(doc))
    yield from kept if limit is None else _take(kept, limit)


def _stored_at(
    view: Any,
    class_name: str,
    match_keys: Sequence[str],
    batch: list[dict[str, Any]],
) -> dict[str | None, dict[str, Any]]:
    """The stored documents the documents of *batch* address on *match_keys*, by address."""
    wanted = {a for doc in batch if (a := _address(doc, match_keys)) is not None}
    if not wanted:
        return {}
    if view.identity(class_name) == list(match_keys):
        docs = view.vertex_records(class_name, keys=wanted)
    else:
        docs = view.vertex_records(class_name)
    found = {_address(doc, match_keys): doc for doc in docs}
    found.pop(None, None)
    return found


def _edges_named(
    view: Any, edge_type: str | None, flavor: DBType
) -> Iterator[tuple[EdgeId, Edge]]:
    """The view's edges whose query name is *edge_type* (every edge for none)."""
    schema = view.schema
    if schema is None:
        return
    db_aware = schema.resolve_db_aware(flavor)
    for edge_id in view.edge_ids():
        edge = schema.core_schema.edge_config.declared(edge_id)
        if edge is None:
            continue
        name = (
            edge_query_name(db_aware, edge, flavor)
            if edge.relation is not None
            else edge_id[2]
        )
        if name is None or (edge_type is not None and name != edge_type):
            continue
        yield edge_id, edge


def _projected(
    rows: list[dict[str, Any]],
    return_keys: list[str] | None,
    unset_keys: list[str] | None,
) -> list[dict[str, Any]]:
    if not (return_keys or unset_keys):
        return rows
    kept = set(return_keys) if return_keys else None
    drop = set(unset_keys) if unset_keys else set()
    return [
        {k: v for k, v in row.items() if (kept is None or k in kept) and k not in drop}
        for row in rows
    ]


def _runs() -> Any:
    from graflo.hq.tables.runs import RUNS

    return RUNS


def _take(records: Iterator[Any], limit: int | None) -> list[Any]:
    if limit is None:
        return list(records)
    return [r for _, r in zip(range(limit), records, strict=False)]


__all__ = ["GraphTablesConnection"]
