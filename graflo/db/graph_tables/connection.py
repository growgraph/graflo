"""A graph-tables store as a database: writes build versions, reads see the latest.

Writes and deletes go to a run (:class:`~graflo.hq.tables.run.TablesRun`),
which commits them as one version. A run is begun with :meth:`begin_run` and
finished with :meth:`end_run`; writes made outside one start a run of this
connection that commits when it is closed. Reads see the latest version with
the open run's writes folded over it.

Reads are served in process: every read scans the tables it reads. Defining a
schema, clearing the data and a ``recreate`` each commit an empty version,
after writing an open implicit run as its own version.
"""

from __future__ import annotations

import logging
import shutil
import threading
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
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

if TYPE_CHECKING:
    from graflo.architecture.tables.manifest import RunScope

logger = logging.getLogger(__name__)

#: Ceiling on rows held in the in-process edge index. Traversal over a store
#: larger than this is the wrong tool; the bound is logged, never silent.
_EDGE_INDEX_MAX_ROWS = 2_000_000

#: Index-only keys: each edge row's stored endpoint types, never returned.
_FROM_TYPE, _TO_TYPE = "_from_type", "_to_type"


@dataclass
class _Active:
    """An open run of one store in this process, shared by its connections."""

    run: Any
    depth: int = 1
    failed: bool = False
    owner: int | None = None
    """The connection that began it implicitly, which commits it on close."""


_RUNS: dict[str, _Active] = {}
_RUNS_LOCK = threading.Lock()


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


def _first_value(doc: Any, fields: list[str]) -> str | None:
    """First present identity value in *doc*, as a string."""
    if not isinstance(doc, dict):
        return None
    for field in [*fields, "id"]:
        value = doc.get(field)
        if value is not None:
            return str(value)
    return None


def _key_of(doc: Any, fields: Sequence[str]) -> tuple[str, ...] | None:
    """The values of *fields* in *doc* as strings, or ``None`` when one is missing."""
    if not isinstance(doc, dict):
        return None
    values = [doc.get(field) for field in fields]
    if any(value is None for value in values):
        return None
    return tuple(str(value) for value in values)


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
    #: Guards are evaluated in process, on every document and edge row read.
    supports_read_guard = True
    supports_union_merge = True
    #: A field the write leaves out of ``union_fields`` replaces the folded
    #: members, from that write on.
    supports_union_replace = True
    supports_membership_read = True
    supports_bulk_load = True
    #: A ``merge: replace`` edge keeps one target per source: the writer reads
    #: the stored targets (:meth:`fetch_edge_targets`) and deletes the stale ones.
    supports_edge_target_read = True
    supports_instance_delete = True
    supports_scoped_delete = True
    supports_query_timeout = False

    def __init__(self, config: GraphTablesConfig) -> None:
        from graflo.hq.tables.store import TablesStore

        super().__init__()
        self.config = config
        self.store = TablesStore(config.root)
        self._key = self.store.root
        self._edge_index_cache: tuple[Any, dict[str, list[dict[str, Any]]]] | None = (
            None
        )

    # -- runs -----------------------------------------------------------------

    def begin_run(
        self,
        schema: Schema,
        *,
        rebuild: bool = False,
        scope: RunScope | None = None,
    ) -> None:
        from graflo.hq.tables.run import TablesRun

        with _RUNS_LOCK:
            active = _RUNS.get(self._key)
            if active is not None:
                active.depth += 1
                return
            run = TablesRun(
                self.store.open(),
                schema,
                rebuild=rebuild,
                staging_dir=self.config.staging_dir,
                scope=scope,
            )
            _RUNS[self._key] = _Active(run=run)

    def end_run(self, *, commit: bool) -> str | None:
        with _RUNS_LOCK:
            active = _RUNS.get(self._key)
            if active is None:
                return None
            active.depth -= 1
            active.failed |= not commit
            if active.depth > 0:
                return None
            del _RUNS[self._key]
        if active.failed:
            active.run.abort()
            return None
        return active.run.commit().id

    def checkpoint_run(self) -> str | None:
        with _RUNS_LOCK:
            active = _RUNS.get(self._key)
        if active is None:
            return None
        return active.run.checkpoint().id

    def _run(self) -> Any:
        """The open run of the store; one of this connection's, when none is open."""
        from graflo.hq.tables.run import TablesRun

        with _RUNS_LOCK:
            active = _RUNS.get(self._key)
            if active is not None:
                return active.run
            latest = self._open_store().latest()
            if latest is None:
                raise ValueError(
                    f"graph-tables store {self.store.root} holds no version: define "
                    "the schema first (init_db or define_schema)"
                )
            run = TablesRun(
                self.store,
                self.store.authored_schema(latest),
                staging_dir=self.config.staging_dir,
            )
            _RUNS[self._key] = _Active(run=run, owner=id(self))
            return run

    def close(self) -> None:
        with _RUNS_LOCK:
            active = _RUNS.get(self._key)
            implicit = active is not None and active.owner == id(self)
        if implicit:
            self.end_run(commit=True)

    def _view(self) -> Any:
        from graflo.hq.tables.run import TablesView

        with _RUNS_LOCK:
            active = _RUNS.get(self._key)
        if active is not None:
            return active.run.view()
        if not self._exists():
            return TablesView(self.store, None, None)
        latest = self.store.latest()
        return TablesView(
            self.store, latest, self.store.schema(latest) if latest else None
        )

    def _exists(self) -> bool:
        try:
            self.store.open(create=False)
        except FileNotFoundError:
            return False
        return True

    def _open_store(self) -> Any:
        return self.store.open()

    def _end_implicit_run(self) -> None:
        """Write the store's implicit run as its own version, before a schema change.

        On a database, writes made before a recreate or a clear are applied and
        then wiped; the store's history keeps the same order. An explicit run
        (:meth:`begin_run`) is refused instead: a schema change in its middle
        would leave its version inconsistent.

        Raises:
            ValueError: An explicit run is open on the store.
        """
        with _RUNS_LOCK:
            active = _RUNS.get(self._key)
            if active is None:
                return
            if active.owner is None:
                raise ValueError(
                    f"a run is open on graph-tables store {self.store.root}; "
                    "define, clear or recreate the schema before begin_run or "
                    "after end_run"
                )
            del _RUNS[self._key]
        if active.failed:
            active.run.abort()
        else:
            active.run.commit()

    def _commit_empty(self, schema: Schema) -> str:
        """Commit a version holding no rows under *schema*, on no parent."""
        from graflo.hq.tables.run import TablesRun

        self._end_implicit_run()
        run = TablesRun(
            self._open_store(),
            schema,
            rebuild=True,
            staging_dir=self.config.staging_dir,
        )
        try:
            return run.commit().id
        except BaseException:
            run.abort()
            raise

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

    def execute(self, query: str | Any, **kwargs: Any) -> Any:
        raise NotImplementedError("a graph-tables store takes no ad-hoc queries")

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
                self._commit_empty(self.store.authored_schema(latest))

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
        """Commit an empty version under *schema*; refused over a version unless *recreate*."""
        self.report_edge_direction_support(schema)
        if self._exists() and self.store.latest() is not None and not recreate:
            raise SchemaExistsError(
                f"graph-tables store {self.store.root} already holds a version"
            )
        if not create_namespace and not self._exists():
            raise NamespaceNotFoundError(
                f"graph-tables store {self.store.root} does not exist"
            )
        self._commit_empty(schema)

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
            self.store.authored_schema(latest) if latest is not None else schema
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
            unioned={class_name: tuple(kwargs.get("union_fields") or ())},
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
            unioned={edge_id: tuple(kwargs.get("union_fields") or ())},
        )

    def insert_return_batch(
        self, docs: list[dict[str, Any]], class_name: str
    ) -> list[dict[str, Any]]:
        self.upsert_docs_batch(docs, class_name, match_keys=[])
        return docs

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
        identity = run.schema.core_schema.vertex_config.identity_fields(class_name)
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
        """
        with _RUNS_LOCK:
            stale = _RUNS.pop(self._key, None)
        if stale is not None:
            stale.run.abort()
        self.ensure_target_namespace(schema, create=True)
        if not resume:
            self.apply_target_schema(schema, recreate=recreate)
        self.begin_run(schema)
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
        keep = _matcher(filters, guard)

        def _project(doc: dict[str, Any]) -> dict[str, Any]:
            if return_keys:
                doc = {k: doc.get(k) for k in return_keys}
            if unset_keys:
                doc = {k: v for k, v in doc.items() if k not in unset_keys}
            return doc

        # `limit` bounds the *result* size, so filtering happens before slicing.
        docs = [
            _project(doc)
            for doc in self._view().vertex_records(class_name)
            if keep(doc)
        ]
        return docs if limit is None else docs[:limit]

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
        """Edges incident to one vertex, served from an index built per view."""
        index = self._edge_index()
        entries = index.get(edge_type) if edge_type is not None else None
        if entries is None:
            entries = [row for rows in index.values() for row in rows]

        keep = _matcher(filters)
        matched: list[dict[str, Any]] = []
        for row in entries:
            out = row.get(_FROM_TYPE) == from_type and row.get("_from_key") == from_id
            into = row.get(_TO_TYPE) == from_type and row.get("_to_key") == from_id
            if out and direction is not EdgeDirection.IN:
                far, far_type = row.get("_to_key"), row.get(_TO_TYPE)
            elif into and direction is not EdgeDirection.OUT:
                far, far_type = row.get("_from_key"), row.get(_FROM_TYPE)
            else:
                continue
            if to_type is not None and far_type != to_type:
                continue
            if to_id is not None and far != to_id:
                continue
            if not keep(row):
                continue
            matched.append(
                {k: v for k, v in row.items() if k not in (_FROM_TYPE, _TO_TYPE)}
            )
            if limit is not None and len(matched) >= limit:
                break

        if return_keys or unset_keys:
            kept = set(return_keys) if return_keys else None
            drop = set(unset_keys) if unset_keys else set()
            matched = [
                {
                    k: v
                    for k, v in row.items()
                    if (kept is None or k in kept) and k not in drop
                }
                for row in matched
            ]
        return matched

    def _edge_index(self) -> dict[str, list[dict[str, Any]]]:
        """Edge query name -> flat edge rows, for the current view.

        Rows carry ``_from_key`` / ``_to_key`` so both orientations are
        answerable from one pass, and their endpoint types, since one relation
        name may join several pairs of types.
        """
        view = self._view()
        if self._edge_index_cache is not None and self._edge_index_cache[0] is view:
            return self._edge_index_cache[1]
        index: dict[str, list[dict[str, Any]]] = {}
        schema = view.schema
        if schema is None:
            self._edge_index_cache = (view, index)
            return index
        db_aware = schema.resolve_db_aware(self.flavor)
        vc = db_aware.vertex_config
        total = 0
        for edge_id in view.edge_ids():
            edge = schema.core_schema.edge_config.declared(edge_id)
            if edge is None:
                continue
            name = (
                edge_query_name(db_aware, edge, self.flavor)
                if edge.relation is not None
                else edge_id[2]
            )
            if name is None:
                continue
            rows = index.setdefault(name, [])
            source_identity = list(vc.identity_fields(edge.source))
            target_identity = list(vc.identity_fields(edge.target))
            types = {
                _FROM_TYPE: vc.vertex_dbname(edge.source),
                _TO_TYPE: vc.vertex_dbname(edge.target),
            }
            for source_doc, target_doc, weight in view.edge_records(edge_id):
                rows.append(
                    {
                        **weight,
                        "_from_key": _first_value(source_doc, source_identity),
                        "_to_key": _first_value(target_doc, target_identity),
                        **types,
                    }
                )
                total += 1
                if total >= _EDGE_INDEX_MAX_ROWS:
                    logger.warning(
                        "graph-tables edge index hit its %s-row bound; traversal "
                        "results may be incomplete",
                        _EDGE_INDEX_MAX_ROWS,
                    )
                    self._edge_index_cache = (view, index)
                    return index
        self._edge_index_cache = (view, index)
        return index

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
        existing = {
            tuple(doc.get(key) for key in match_keys): doc
            for doc in self.fetch_docs(class_name)
        }
        if flatten:
            present: list[dict[str, Any]] = []
            for doc in batch:
                match = existing.get(tuple(doc.get(f) for f in match_keys))
                if match is not None:
                    present.append(match)
            return present
        result: dict[int, list[dict[str, Any]]] = {}
        for index, doc in enumerate(batch):
            match = existing.get(tuple(doc.get(f) for f in match_keys))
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
        existing = {
            tuple(doc.get(key) for key in match_keys)
            for doc in self.fetch_docs(class_name)
        }
        return [
            doc
            for doc in batch
            if tuple(doc.get(field) for field in match_keys) not in existing
        ]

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
        stored: dict[tuple[str, ...], list[dict[str, Any]]] = {}
        edge_id = (source_class, target_class, relation_name or None)
        for source_doc, target_doc, _ in self._view().edge_records(edge_id):
            source_key = _key_of(source_doc, match_keys_source)
            target_key = _key_of(target_doc, match_keys_target)
            if source_key is None or target_key is None:
                continue
            stored.setdefault(source_key, []).append(
                {k: target_doc[k] for k in match_keys_target}
            )
        for position, doc in enumerate(sources):
            key = _key_of(doc, match_keys_source)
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


def _take(records: Iterator[Any], limit: int | None) -> list[Any]:
    if limit is None:
        return list(records)
    return [r for _, r in zip(range(limit), records, strict=False)]


__all__ = ["GraphTablesConnection"]
