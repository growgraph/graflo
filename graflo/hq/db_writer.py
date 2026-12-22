"""Database writer for pushing graph data to the target database.

Handles vertex upserts, attaching records to
vertices found by a secondary identity, extra-weight enrichment, and edge
insertion.  All heavy DB I/O lives here so that
:class:`Caster` stays a lightweight orchestrator.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import logging
import queue
import threading
from collections.abc import Coroutine, Generator, Iterator, Mapping, Sequence
from contextlib import AsyncExitStack, contextmanager
from typing import TYPE_CHECKING, Any, TypeVar, cast

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.graph_types import EdgeId, GraphContainer, Weight
from graflo.architecture.graph_types.merge import fuse_doc_basis
from graflo.architecture.graph_types.transform import VertexRep
from graflo.architecture.refusal import WriteRefusal
from graflo.architecture.schema import Schema, SchemaDBAware
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.physical_keys import PhysicalKeys
from graflo.architecture.schema.vertex import is_list_property_type, property_type_value
from graflo.connections.onto import DBConfig
from graflo.db.conn import Connection, ConnectionCapability
from graflo.db.guard import check_guard_coverage
from graflo.db.manager import ConnectionManager, elements_per_statement
from graflo.db.resolve import KeyTuple, key_tuple
from graflo.hq.endpoint_resolve import (
    AttachStats,
    WriteStats,
    resolve_edge_endpoints,
    select_matches,
)
from graflo.hq.write_prepare import (
    CYPHER_FLAVORS,
    StoredEdges,
    StoredVertices,
    WriteContext,
    canonical_endpoint_order,
    derive_vertex_properties,
    edge_union_properties,
    mint_identities,
    mirror_default_identity,
    prepare_vertices,
    project_edge_docs,
    project_edges,
    project_vertices,
    union_properties,
)
from graflo.onto import DBType, EndpointAmbiguityPolicy

if TYPE_CHECKING:
    from graflo.filter.onto import FilterExpression

logger = logging.getLogger(__name__)

_T = TypeVar("_T")


def statements(rows: Sequence[_T], conn_conf: DBConfig) -> Iterator[Sequence[_T]]:
    """*rows* in consecutive slices, each at most one statement's elements.

    One batch of source records can yield far more elements than one statement
    should carry (``Connection.elements_per_statement``); each slice is written
    as its own statement. Nothing when *rows* is empty.
    """
    size = elements_per_statement(conn_conf)
    for start in range(0, len(rows), size):
        yield rows[start : start + size]


# Backends whose upsert primitive is atomic per key under concurrency:
# Postgres INSERT .. ON CONFLICT and the keyed REST/NGQL upserts of TigerGraph
# and Nebula cannot create duplicate vertices for the same identity. Cypher
# MERGE, by contrast, is check-then-create per transaction: two concurrent
# writers merging the same key can BOTH create a node, or, under the identity
# constraint Neo4j and Memgraph get, one fails; two Arango transactions writing
# one document fail with a write-write conflict. Flavors not listed here write
# each vertex type and each relation through one batch at a time.
_CONCURRENT_UPSERT_SAFE_FLAVORS = frozenset(
    {DBType.POSTGRES, DBType.TIGERGRAPH, DBType.NEBULA}
)

# Flavors that write one edge type at a time: Memgraph aborts concurrent
# transactions that change the edges of one node, and does not retry them;
# Grafeo runs one query at a time per store, so concurrency buys nothing.
_SERIAL_EDGE_FLAVORS = frozenset({DBType.MEMGRAPH, DBType.GRAFEO})


async def _gather_settled(aws: Sequence[Coroutine[Any, Any, _T]]) -> list[_T]:
    """Await every coroutine to the end, then raise the first failure if any.

    Unlike a plain ``gather``, no sibling is still running when the error
    surfaces — a thread cannot be cancelled, so it would otherwise go on to
    write after its caller has failed.
    """
    results = await asyncio.gather(*aws, return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException):
            raise result
    return cast(list[_T], results)


def _weight_source_fields(weight: Weight) -> list[str]:
    """Vertex properties a weight reads: ``fields`` then ``map`` keys, deduplicated."""
    return list(dict.fromkeys([*weight.properties, *weight.map]))


def _weight_properties(weight: Weight, doc: dict[str, Any]) -> dict[str, Any]:
    """The edge properties *weight* derives from one vertex document.

    Same projection as the pipeline's edge render: ``properties`` are written
    under :meth:`Weight.edge_property`, ``map`` entries under the property they
    name.
    """
    props = {weight.edge_property(k): doc[k] for k in weight.properties if k in doc}
    props.update({q: doc[k] for k, q in weight.map.items() if k in doc})
    return props


def _document_edges(item: dict[Any, list], edge: Edge) -> list[tuple]:
    """The ``(source, target, properties)`` triples of *edge* one document produced.

    A document keys its edges by the relation it resolved, so an *edge* that
    names none covers every relation between its endpoints.
    """
    triples: list[tuple] = []
    for key, docs in item.items():
        if not isinstance(key, tuple) or key[:2] != (edge.source, edge.target):
            continue
        if edge.relation is None or key[2] == edge.relation:
            triples.extend(docs)
    return triples


class DBWriter:
    """Push :class:`GraphContainer` data to the target graph database.

    The orchestrator (e.g. :class:`Caster`) must initialize ``schema``, a copy
    it owns, and ``ingestion_model`` for the target database (``db_profile.db_flavor``,
    :meth:`Schema.finish_init`, :meth:`IngestionModel.finish_init`) before
    calling :meth:`write`; this class does not repeat that work on every batch.

    Concurrency contract: one instance may serve concurrent :meth:`write`
    calls (sibling batches in flight) from a single event loop. All per-batch
    mutation happens on the caller's ``gc``; instance state is limited to the
    cached db-aware schema (pre-warm it via :meth:`_db_aware_for` before
    fanning out) and one shared semaphore, so ``max_concurrent`` bounds DB
    operations across every in-flight batch, not per call.

    Naming contract: documents in ``gc`` carry logical property names, and
    stay that way. Storage, relation and property names the target stores
    differently come from the profile (completed by
    :func:`~graflo.architecture.evolution.sanitize.with_physical_names`), and
    every document and field list is translated to them at the backend call,
    then translated back for anything the backend returns.

    Attributes:
        schema: Schema configuration providing vertex/edge metadata.
        dry: When ``True`` no database mutations are performed.
        max_concurrent: Upper bound on concurrent DB operations (semaphore size).
        stats: What attaching records and resolving edge endpoints found,
            accumulated over every :meth:`write` of this instance.
    """

    def __init__(
        self,
        schema: Schema,
        ingestion_model: IngestionModel,
        *,
        dry: bool = False,
        max_concurrent: int = 1,
    ):
        self.schema = schema
        self.ingestion_model = ingestion_model
        self.dry = dry
        self.max_concurrent = max_concurrent
        self._context: WriteContext | None = None
        self._semaphore: asyncio.Semaphore | None = None
        self._semaphore_loop: asyncio.AbstractEventLoop | None = None
        self._semaphore_bound: int | None = None
        self._collection_locks: dict[tuple[str | None, ...], asyncio.Lock] = {}
        self._collection_locks_loop: asyncio.AbstractEventLoop | None = None
        self._reported_undeclared_edges: set[tuple] = set()
        # Idle connections per config object, as (manager, connection) pairs.
        self._pools: dict[int, tuple[DBConfig, queue.SimpleQueue[tuple[Any, Any]]]] = {}
        self._pools_lock = threading.Lock()
        self.stats = WriteStats()

    def close(self) -> None:
        """Close the connections this writer keeps for its run.

        A connection still in use is closed when its work returns. A failure to
        close one is logged, not raised, so it neither stops the others closing
        nor replaces the error a failed run is raising.
        """
        with self._pools_lock:
            pools, self._pools = self._pools, {}
        for _, idle in pools.values():
            while True:
                try:
                    manager, _ = idle.get_nowait()
                except queue.Empty:
                    break
                self._close_quietly(manager)

    @staticmethod
    def _close_quietly(manager: Any, error: BaseException | None = None) -> None:
        """Close *manager*; after *error*, as a block that raised it would."""
        try:
            if error is None:
                manager.__exit__(None, None, None)
            else:
                manager.__exit__(type(error), error, error.__traceback__)
        except Exception:
            logger.warning("Could not close a database connection", exc_info=True)

    @contextmanager
    def _connection(self, conn_conf: DBConfig) -> Generator[Any, None, None]:
        """A connection to *conn_conf* for one unit of work, kept for the run.

        Connections are opened lazily and reused, so a run holds at most as
        many as it ran operations at once (``max_concurrent`` for writes). Each
        is used by one thread at a time; one whose work raised is closed rather
        than reused. :meth:`close` closes the rest.
        """
        with self._pools_lock:
            entry = self._pools.get(id(conn_conf))
            if entry is None:
                entry = (conn_conf, queue.SimpleQueue())
                self._pools[id(conn_conf)] = entry
        idle = entry[1]
        try:
            manager, db = idle.get_nowait()
        except queue.Empty:
            manager = ConnectionManager(connection_config=conn_conf)
            db = manager.__enter__()
        try:
            yield db
            if isinstance(db, Connection):
                db.reset_after_use()
        except BaseException as error:
            self._close_quietly(manager, error)
            raise
        with self._pools_lock:
            # A writer closed while this work ran has dropped the pool.
            kept = self._pools.get(id(conn_conf)) is entry
            if kept:
                idle.put((manager, db))
        if not kept:
            self._close_quietly(manager)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def write(
        self,
        gc: GraphContainer,
        conn_conf: DBConfig,
        resource_name: str | None,
        *,
        stamp: Mapping[str, Any] | None = None,
        guard: FilterExpression | None = None,
    ) -> list[WriteRefusal]:
        """Push *gc* to the database (vertices, attached records, extra weights,
        then edges).

        Every reserved property of every element written is set from *stamp*,
        whatever value a document carries.

        *guard* is a trusted read guard every write-time lookup must pass —
        secondary-identity edge endpoints, attached-record matches and
        extra-weight vertices — so a write never links to, attaches onto or
        copies from a vertex the guard hides.

        A container with no documents opens no connection and writes nothing;
        a class with no documents is skipped the same way.

        .. note::
            *gc* is mutated in place: generated keys are set on documents
            that lack them.

        Returns:
            The elements the stored graph refused, one :class:`WriteRefusal`
            per kind (empty when none): ``exclusive-conflict``, for edges of an
            ``exclusive`` edge whose source already holds another target;
            ``zone-relabel``, for attached records that match a vertex whose
            ``merge: replace`` reserved property holds another value than the
            stamp's. Those elements are not written; everything else in *gc*
            is. Each is also added to :attr:`stats`.

        Raises:
            ValueError: If an element of a type with a reserved property and
                *stamp* does not set it, or a ``merge: replace`` edge goes to a
                target that can keep it single-valued neither by deleting nor
                by folding; nothing is written then.
            NotImplementedError: If *guard* is given and the backend does not
                apply read guards; nothing is written.
            GuardCoverageError: If a type of the schema lacks a field *guard*
                names; nothing is written.
        """
        refusals = await self._write(
            gc, conn_conf, resource_name, stamp=stamp, guard=guard
        )
        for refusal in refusals:
            logger.warning("%s", refusal)
        self.stats.add_refusals(refusals)
        return refusals

    async def _write_trusted_copy(
        self, gc: GraphContainer, conn_conf: DBConfig
    ) -> None:
        """Write *gc* as a copy of a graph, reserved values as each element carries them.

        For :meth:`~graflo.hq.graph_engine.GraphEngine.migrate_graph` only: no
        stamp is checked or applied, so the caller vouches that every reserved
        value in *gc* was read from a graph written through stamps.

        Raises:
            WriteRefusal: The copy left elements out: a copy is exact or fails.
        """
        refusals = await self._write(gc, conn_conf, None, copy_reserved=True)
        if refusals:
            first, *rest = refusals
            for refusal in rest:
                first.add_note(str(refusal))
            raise first

    async def _write(
        self,
        gc: GraphContainer,
        conn_conf: DBConfig,
        resource_name: str | None,
        *,
        stamp: Mapping[str, Any] | None = None,
        guard: FilterExpression | None = None,
        copy_reserved: bool = False,
    ) -> list[WriteRefusal]:
        """:meth:`write`; with *copy_reserved*, reserved values stay as carried."""
        # Checks that hold whatever the container holds run first, so a batch
        # that cast to nothing is refused like any other.
        if guard is not None:
            require_read_guard(conn_conf)
            check_guard_coverage(self.schema, guard, conn_conf.connection_type)
        if gc.is_empty():
            return []
        if not copy_reserved:
            check_stamp(gc, self.schema, stamp)
        refuse_reserved_properties(gc, self.schema)
        self._check_union(gc, conn_conf)
        self._check_single_valued(gc, conn_conf)
        # A container that no resource produced (``migrate_graph`` writes an
        # exported graph through an empty ingestion model) has no resource to
        # consult, and needs none: extra weights and endpoint selections are
        # resource-level ingestion features.
        resource = (
            self.ingestion_model.fetch_resource(resource_name)
            if resource_name is not None or self.ingestion_model.resources
            else None
        )

        if not copy_reserved:
            apply_stamp(gc, self.schema, stamp, edges=False)
        await self._push_vertices(gc, conn_conf)
        relabels = await self._attach_vertices(gc, conn_conf, guard=guard)
        if resource is not None:
            await self._enrich_extra_weights(gc, conn_conf, resource, guard=guard)
        # Edges last: extra weights add properties, and the stamp must win.
        refuse_reserved_properties(gc, self.schema)
        if not copy_reserved:
            apply_stamp(gc, self.schema, stamp, vertices=False)
        relabel_refusal = (
            WriteRefusal(
                "attached records not written, each would relabel a vertex "
                "another stamp labelled:\n" + "\n".join(relabels),
                check="zone-relabel",
                subjects=tuple(relabels),
            )
            if relabels
            else None
        )
        edge_refusal = await self._push_edges(gc, conn_conf, resource, guard=guard)
        return [r for r in (relabel_refusal, edge_refusal) if r is not None]

    def delete_vertices(
        self, conn_conf: DBConfig, vertex: str, key_docs: list[dict[str, Any]]
    ) -> None:
        """Remove vertices of *vertex*, with every edge incident to them.

        *key_docs* carry the vertex's identity properties, under logical names; a
        document missing one removes nothing. A key the target derives (a
        digest, ArangoDB's ``_key``) is derived from them as a write derives
        it, so a document as written finds its vertex. Nothing is removed in a
        dry run.

        Raises:
            ValueError: If the target does not support deleting vertices.
        """
        ConnectionManager.require(conn_conf, ConnectionCapability.INSTANCE_DELETE)
        if self.dry:
            return
        vc = self._db_aware_for(conn_conf).vertex_config
        keys = self._keys_for(conn_conf)
        match_keys = tuple(
            keys.vertex_properties(vertex, vc.identity_properties(vertex))
        )
        derived = [dict(doc) for doc in key_docs]
        mint_identities(self.context(conn_conf), vertex, derived)
        with ConnectionManager(connection_config=conn_conf) as db:
            db.delete_vertices(
                vc.vertex_dbname(vertex), keys.vertex_docs(vertex, derived), match_keys
            )

    def delete_edges(
        self,
        conn_conf: DBConfig,
        edge_id: EdgeId,
        endpoints: list[tuple[dict[str, Any], dict[str, Any]]],
    ) -> None:
        """Remove the edges *edge_id* between the given ``(source, target)`` pairs.

        Endpoints carry their vertices' identity properties, under logical names.
        A relation read from the data is named in *edge_id*, as it is written.
        Where the target stores such a relation as an edge property, every
        relation's edges between a pair go. Nothing is removed in a dry run.

        Raises:
            ValueError: If the target does not support deleting edges, or the
                schema does not declare *edge_id*.
        """
        ConnectionManager.require(conn_conf, ConnectionCapability.INSTANCE_DELETE)
        core_ec = self.schema.core_schema.edge_config
        edge = core_ec.declared(edge_id)
        if edge is None:
            raise ValueError(f"Edge {edge_id} is not declared in the schema")
        if self.dry:
            return
        schema_db = self._db_aware_for(conn_conf)
        vc = schema_db.vertex_config
        keys = self._keys_for(conn_conf)
        runtime = schema_db.edge_config.runtime(edge)
        _, relation_name = project_edge_docs(
            self.context(conn_conf), [], edge_id[2], runtime
        )
        source_keys = vc.identity_properties(edge.source)
        target_keys = vc.identity_properties(edge.target)
        stored = [
            (keys.vertex_doc(edge.source, source), keys.vertex_doc(edge.target, target))
            for source, target in endpoints
        ]
        with ConnectionManager(connection_config=conn_conf) as db:
            db.delete_edges(
                vc.vertex_dbname(edge.source),
                vc.vertex_dbname(edge.target),
                relation_name,
                stored,
                tuple(keys.vertex_properties(edge.source, source_keys)),
                tuple(keys.vertex_properties(edge.target, target_keys)),
                collection_name=runtime.storage_name(),
            )

    def delete_scoped(
        self,
        conn_conf: DBConfig,
        field: str,
        value: Any,
        *,
        vertices: Sequence[str] = (),
        edges: Sequence[EdgeId] = (),
    ) -> None:
        """Remove the elements of the given types whose *field* equals *value*.

        Names are logical. Edges go first; a removed vertex takes every edge
        incident to it, scoped or not. Nothing is removed in a dry run.

        Args:
            conn_conf: The database to remove them from.
            field: The scope field, declared on every type named.
            value: The scope; never ``None``.
            vertices: Logical vertex types.
            edges: Logical ``(source, target, relation)`` of declared edges.

        Raises:
            ValueError: If the target does not support scoped deletes, *value*
                is ``None``, an edge is not declared, or a type does not
                declare *field*.
        """
        ConnectionManager.require(conn_conf, ConnectionCapability.SCOPED_DELETE)
        if value is None:
            raise ValueError("a scoped delete needs a scope value, not None")
        core = self.schema.core_schema
        for vertex in vertices:
            if field not in core.vertex_config.property_names(vertex):
                raise ValueError(f"Vertex {vertex!r} declares no property {field!r}")
        for edge_id in edges:
            if edge_id not in core.edge_config:
                raise ValueError(f"Edge {edge_id} is not declared in the schema")
            if field not in core.edge_config.edge_for(edge_id).property_names:
                raise ValueError(f"Edge {edge_id} declares no property {field!r}")
        if self.dry:
            return
        schema_db = self._db_aware_for(conn_conf)
        vc = schema_db.vertex_config
        keys = self._keys_for(conn_conf)
        with ConnectionManager(connection_config=conn_conf) as db:
            for edge_id in edges:
                edge = core.edge_config.edge_for(edge_id)
                runtime = schema_db.edge_config.runtime(edge)
                _, relation_name = project_edge_docs(
                    self.context(conn_conf), [], edge.relation, runtime
                )
                db.delete_scoped_edges(
                    vc.vertex_dbname(edge.source),
                    vc.vertex_dbname(edge.target),
                    relation_name,
                    keys.edge_properties(edge_id, [field])[0],
                    value,
                    collection_name=runtime.storage_name(),
                )
            for vertex in vertices:
                db.delete_scoped_vertices(
                    vc.vertex_dbname(vertex),
                    keys.vertex_properties(vertex, [field])[0],
                    value,
                )

    def relabel(
        self,
        conn_conf: DBConfig,
        gc: GraphContainer,
        stamp: Mapping[str, Any],
    ) -> RelabelStats:
        """Set the reserved properties of the stored elements named in *gc* to *stamp*.

        A trusted write: the value replaces what is stored whatever the field's
        merge mode, so a ``merge: union`` label can shrink. Nothing else is
        written. Vertices are named by their identity properties and edges by their
        endpoints' (other fields are ignored), under logical names; an element
        not stored is skipped, never created. Nothing is written in a dry run.

        Raises:
            ValueError: *gc* holds attached or linear rows, a type with no
                reserved property, an undeclared edge, or a stamp that does not
                set every reserved property it names; or a ``merge: union`` field
                on a target that cannot replace one (``supports_union_replace``);
                or edges on a target that cannot read which are
                stored. Nothing is written then.
        """
        if any(gc.attached.values()) or gc.linear:
            raise ValueError("a relabel names vertices and edges only")
        core = self.schema.core_schema
        vc_core = core.vertex_config
        for edge_id, rows in gc.edges.items():
            if rows and core.edge_config.declared(edge_id) is None:
                raise ValueError(f"Edge {edge_id} is not declared in the schema")
        owners = dict(_reserved_by_owner(gc, self.schema))
        named = [
            *(f"vertex {vcol!r}" for vcol, docs in gc.vertices.items() if docs),
            *(f"edge {edge_id}" for edge_id, rows in gc.edges.items() if rows),
        ]
        bare = sorted(owner for owner in named if owner not in owners)
        if bare:
            raise ValueError(f"{bare} have no reserved property to relabel")
        values = {
            owner: _stamp_values(fields, stamp, owner)
            for owner, fields in owners.items()
        }
        if any(
            f.merge == "union" for fields in owners.values() for f in fields
        ) and not ConnectionManager.declares(
            conn_conf, ConnectionCapability.UNION_REPLACE
        ):
            raise ValueError(
                f"{conn_conf.connection_type} cannot replace a union-merged field, "
                "so a union label cannot be relabelled"
            )
        if any(gc.edges.values()):
            # Which named edges are stored is read first, so none is created.
            ConnectionManager.require(conn_conf, ConnectionCapability.EDGE_TARGET_READ)
        stats = RelabelStats()
        if self.dry:
            return stats
        ctx = self.context(conn_conf)
        with ConnectionManager(connection_config=conn_conf) as db:
            for vcol, docs in gc.vertices.items():
                if not docs:
                    continue
                identity = list(vc_core.identity_properties(vcol))
                label = values[f"vertex {vcol!r}"]
                unique: dict[KeyTuple, dict[str, Any]] = {}
                for doc in docs:
                    key = _text_key(doc, identity)
                    if key is not None:
                        unique[key] = {f: doc[f] for f in identity}
                stored = project_vertices(
                    ctx, vcol, [{**k, **label} for k in unique.values()]
                )
                present = db.fetch_present_documents(
                    stored.docs,
                    stored.class_name,
                    stored.match_keys,
                    keep_keys=list(stored.match_keys),
                    flatten=True,
                )
                found = {_text_key(d, stored.match_keys) for d in present or []}
                kept = [
                    d for d in stored.docs if _text_key(d, stored.match_keys) in found
                ]
                stats.skipped[vcol] = len(stored.docs) - len(kept)
                for chunk in statements(kept, conn_conf):
                    db.upsert_docs_batch(
                        chunk,
                        stored.class_name,
                        stored.match_keys,
                        update_keys="doc",
                        filter_uniques=True,
                    )
                stats.vertices[vcol] = len(kept)
            for edge_id, rows in gc.edges.items():
                if not rows:
                    continue
                edge = core.edge_config.edge_for(edge_id)
                label = values[f"edge {edge_id}"]
                merge = [
                    f
                    for f in ctx.db_aware.edge_config.relationship_merge_property_names(
                        edge
                    )
                    if f not in label
                ]
                source_identity = list(vc_core.identity_properties(edge.source))
                target_identity = list(vc_core.identity_properties(edge.target))
                docs = [
                    (
                        {f: row[0][f] for f in source_identity if f in row[0]},
                        {f: row[1][f] for f in target_identity if f in row[1]},
                        {
                            **{
                                f: row[2][f]
                                for f in merge
                                if len(row) > 2 and f in row[2]
                            },
                            **label,
                        },
                    )
                    for row in rows
                ]
                stored_edges = project_edges(ctx, edge, edge_id[2], docs)
                held = db.fetch_edge_targets(
                    stored_edges.source_class,
                    stored_edges.target_class,
                    stored_edges.relation_name,
                    [row[0] for row in stored_edges.docs],
                    stored_edges.match_keys_source,
                    stored_edges.match_keys_target,
                    collection_name=stored_edges.collection_name,
                )
                kept_rows = [
                    row
                    for position, row in enumerate(stored_edges.docs)
                    if _text_key(row[1], stored_edges.match_keys_target)
                    in {
                        _text_key(t, stored_edges.match_keys_target)
                        for t in held.get(position, [])
                    }
                ]
                key = "-".join(str(part) for part in edge_id)
                stats.skipped[key] = len(stored_edges.docs) - len(kept_rows)
                if kept_rows:
                    replaced = stored_edges.model_copy(update={"union_properties": ()})
                    for chunk in statements(kept_rows, conn_conf):
                        db.insert_edges_batch(
                            docs_edges=chunk,
                            source_class=stored_edges.source_class,
                            target_class=stored_edges.target_class,
                            relation_name=stored_edges.relation_name,
                            match_keys_source=stored_edges.match_keys_source,
                            match_keys_target=stored_edges.match_keys_target,
                            **self._edge_kwargs(replaced, conn_conf),
                        )
                stats.edges[key] = len(kept_rows)
        return stats

    # ------------------------------------------------------------------
    # Vertices
    # ------------------------------------------------------------------

    async def _push_vertices(self, gc: GraphContainer, conn_conf: DBConfig) -> None:
        """Upsert all vertex collections in *gc*.

        Pre-write hooks depend on :attr:`~graflo.architecture.schema.vertex.Vertex.identity_mode`:
        ``hash`` vertices get deterministic SHA256 ids;
        ``assigned`` vertices get idempotent uuid4 fill (usually already minted at assemble);
        ``blank`` vertices keep the key the cast derived from their record
        (a document that comes without one gets a key from its own fields);
        ``natural`` vertices upsert directly on ``identity`` fields (one or many).
        UUID-typed natural identity properties are validated when present.
        """
        ctx = self.context(conn_conf)
        vc = ctx.db_aware.vertex_config

        def _prepare(vcol: str, data: list[dict]) -> StoredVertices:
            writable = prepare_vertices(ctx, vcol, data)
            identity_properties = vc.identity_properties(vcol)
            if identity_properties:
                # One row per vertex per batch, later wins: a backend that
                # replaces a row or refuses a second touch would otherwise lose
                # or fail on the earlier document.
                writable = fuse_doc_basis(
                    writable, tuple(identity_properties), union_properties(ctx, vcol)
                )
            return project_vertices(ctx, vcol, writable)

        async def _push_one(vcol: str, data: list[dict]) -> None:
            # Prepared before a write slot or a connection is taken: nothing in
            # it reads the database.
            batch = await asyncio.to_thread(_prepare, vcol, data)
            async with AsyncExitStack() as stack:
                await self._acquire_write_slot(
                    stack, conn_conf, ("vertex", vc.vertex_dbname(vcol))
                )

                def _sync() -> None:
                    with self._connection(conn_conf) as db:
                        self._upsert(db, batch, conn_conf)

                await asyncio.to_thread(_sync)

        await _gather_settled(
            [_push_one(vcol, data) for vcol, data in gc.vertices.items() if data]
        )

    def _check_union(self, gc: GraphContainer, conn_conf: DBConfig) -> None:
        """Refuse a write with ``merge: union`` fields the target cannot union.

        Checked once, before anything is written, on every path.

        Raises:
            ValueError: A union field on a vertex or an edge when the target
                lacks union support.
        """
        core = self.schema.core_schema
        vc = core.vertex_config
        on_vertices = any(
            vcol in vc.vertex_set
            and docs
            and any(f.merge == "union" for f in vc.properties(vcol))
            for docs_by_type in (gc.vertices, gc.attached)
            for vcol, docs in docs_by_type.items()
        )
        on_edges = any(
            rows
            and (edge := core.edge_config.declared(edge_id)) is not None
            and edge_union_properties(edge)
            for edge_id, rows in gc.edges.items()
        )
        if on_vertices or on_edges:
            ConnectionManager.require(conn_conf, ConnectionCapability.UNION_MERGE)

    def _check_single_valued(self, gc: GraphContainer, conn_conf: DBConfig) -> None:
        """Refuse a ``merge: replace`` edge the target cannot keep single-valued.

        Checked once, before anything is written.

        Raises:
            ValueError: As :func:`reads_targets`.
        """
        core_ec = self.schema.core_schema.edge_config
        for edge_id, rows in gc.edges.items():
            edge = core_ec.declared(edge_id)
            if rows and edge is not None:
                reads_targets(edge, conn_conf)

    def _upsert(self, db: Any, batch: StoredVertices, conn_conf: DBConfig) -> None:
        """Upsert one vertex type's stored documents on their identity.

        Raises:
            ValueError: If the batch has union fields the target cannot write
                as a union, rather than writing a replace in its place.
        """
        union_kw: dict[str, Any] = {}
        if batch.union_properties:
            ConnectionManager.require(conn_conf, ConnectionCapability.UNION_MERGE)
            union_kw["union_properties"] = batch.union_properties
        for docs in statements(batch.docs, conn_conf):
            db.upsert_docs_batch(
                docs,
                batch.class_name,
                batch.match_keys,
                update_keys="doc",
                filter_uniques=True,
                dry=self.dry,
                **union_kw,
            )

    # ------------------------------------------------------------------
    # Attached records
    # ------------------------------------------------------------------

    async def _attach_vertices(
        self,
        gc: GraphContainer,
        conn_conf: DBConfig,
        *,
        guard: FilterExpression | None = None,
    ) -> list[str]:
        """Write attached records onto the vertices their secondary identity finds.

        Each record is looked up by the identity ``gc.attached_by`` names for its
        class, takes the primary identity of the vertex it matches, and is
        upserted on it (records landing on one vertex fused into one row) — in a call of its own, after the class's owners, so a
        record never nulls a property the owners wrote in the same batch. A
        record that matches nothing is counted and not written: attaching never
        creates a vertex. Several matches follow ``endpoints_on_ambiguous``,
        writing the record onto each vertex it keeps. A vertex *guard* hides is
        never matched. A dry run only counts.

        A record whose type has a reserved ``merge: replace`` field is written
        only onto a vertex that field already holds the stamp's value on: an
        attach links a record to a vertex, and never relabels another writer's
        vertex. Others are not written.

        Returns:
            One line per record refused that way.

        Raises:
            ValueError: If an attached class has no selector in ``gc.attached_by``.
            AmbiguousEndpointError: on several matches under the ``error`` policy;
                no class's records are written then.
        """
        vc = self._db_aware_for(conn_conf).vertex_config
        policy = self.ingestion_model.endpoints_on_ambiguous

        async def _resolve_one(
            vcol: str, docs: list[dict]
        ) -> tuple[str, str, list[dict[str, Any]], AttachStats, list[str]]:
            selector = gc.attached_by.get(vcol)
            if selector is None:
                raise ValueError(
                    f"Attached '{vcol}' records name no secondary identity to be "
                    "found by."
                )
            if self.dry:
                return vcol, selector, [], AttachStats(documents=len(docs)), []
            async with self._db_semaphore(conn_conf):

                def _sync() -> tuple[list[dict[str, Any]], AttachStats, list[str]]:
                    with self._connection(conn_conf) as db:
                        return self._resolve_attached(
                            db,
                            vcol,
                            docs,
                            selector,
                            conn_conf=conn_conf,
                            policy=policy,
                            guard=guard,
                        )

                filled, stats, refused = await asyncio.to_thread(_sync)
            return vcol, selector, filled, stats, refused

        async def _upsert_one(
            vcol: str,
            selector: str,
            filled: list[dict[str, Any]],
            stats: AttachStats,
            _refused: list[str],
        ) -> None:
            if filled:
                async with AsyncExitStack() as stack:
                    await self._acquire_write_slot(
                        stack, conn_conf, ("vertex", vc.vertex_dbname(vcol))
                    )

                    def _sync() -> None:
                        with self._connection(conn_conf) as db:
                            self._upsert_attached(db, vcol, filled, conn_conf=conn_conf)

                    await asyncio.to_thread(_sync)
                stats.written = len(filled)
            self._record_attach(vcol, selector, stats)

        # Every class resolves before any writes, so an ``error`` raised for one
        # class leaves the others unwritten too.
        resolved = await _gather_settled(
            [_resolve_one(vcol, docs) for vcol, docs in gc.attached.items() if docs]
        )
        await _gather_settled([_upsert_one(*entry) for entry in resolved])
        return [line for *_, refused in resolved for line in refused]

    def _resolve_attached(
        self,
        db: Any,
        vcol: str,
        docs: list[dict],
        selector: str,
        *,
        conn_conf: DBConfig,
        policy: EndpointAmbiguityPolicy,
        guard: FilterExpression | None = None,
    ) -> tuple[list[dict[str, Any]], AttachStats, list[str]]:
        """Resolve one class's attached records to the rows to upsert.

        Returns the rows, fused one per vertex and keyed like their owners, the
        counts (``written`` is left for the upsert to set), and one line per
        record refused because it would relabel the vertex it matched.

        Raises:
            AmbiguousEndpointError: on several matches under the ``error`` policy.
        """
        vc = self._db_aware_for(conn_conf).vertex_config
        keys = self._keys_for(conn_conf)
        stats = AttachStats(documents=len(docs))
        match_properties = vc.match_properties(vcol, selector)
        identity_properties = vc.identity_properties(vcol)
        # Resolution reads the database, so it runs on stored names.
        match_keys = tuple(keys.vertex_properties(vcol, match_properties))
        identity_keys = tuple(keys.vertex_properties(vcol, identity_properties))
        stored_docs = keys.vertex_docs(vcol, docs)
        # Replace-mode labels: a record carries the stamp's value (applied
        # before), and is written only where the vertex already holds it.
        labels = [
            field.name
            for field in self.schema.core_schema.vertex_config.properties(vcol)
            if field.reserved and field.merge == "replace"
        ]
        label_keys = tuple(keys.vertex_properties(vcol, labels))
        refused: list[str] = []

        resolvable = [key_tuple(doc, match_keys) is not None for doc in stored_docs]
        found: dict[int, list[dict[str, Any]]] = {}
        if any(resolvable):
            found = db.resolve_vertices(
                vc.vertex_dbname(vcol),
                stored_docs,
                match_keys,
                (*identity_keys, *label_keys),
                **_guard_kwargs(guard),
            )

        filled: list[dict[str, Any]] = []
        for position, doc in enumerate(docs):
            if not resolvable[position]:
                # A partial composite key must never be partially matched.
                stats.unresolvable += 1
                continue
            # A match without its primary identity cannot be upserted onto: keyed
            # on null, the write would create a vertex.
            matches = [
                match
                for match in found.get(position) or []
                if key_tuple(match, identity_keys) is not None
            ]
            if not matches:
                stats.unmatched += 1
                continue
            if len(matches) > 1:
                stats.ambiguous += 1
            selected = select_matches(
                matches,
                policy=policy,
                identity_properties=identity_keys,
                describe=lambda count, doc=stored_docs[position]: (
                    f"Attached '{vcol}' record matched {count} vertices on "
                    f"{selector} {list(match_keys)}={key_tuple(doc, match_keys)}."
                ),
            )
            # Selection projects onto the identity; the labels are read off the
            # match each selected identity came from.
            stored_labels = {
                key_tuple(match, identity_keys): match for match in matches
            }
            relabelled = [
                identity
                for identity in selected
                if any(
                    not _same_label(
                        stored_labels[key_tuple(identity, identity_keys)].get(stored),
                        stored_docs[position].get(stored),
                    )
                    for stored in label_keys
                )
            ]
            if relabelled:
                stats.relabel += 1
                refused.append(
                    f"'{vcol}' record {selector} "
                    f"{list(match_keys)}={key_tuple(stored_docs[position], match_keys)}"
                )
                continue
            if selected:
                stats.attached += 1
            filled.extend(
                {
                    **doc,
                    **keys.logical_vertex_doc(
                        vcol, {k: identity[k] for k in identity_keys if k in identity}
                    ),
                }
                for identity in selected
            )

        if not filled:
            return filled, stats, refused
        # Records landing on one vertex become one row, later records winning:
        # a batch upsert may not touch the same row twice.
        ctx = self.context(conn_conf)
        filled = fuse_doc_basis(
            filled, tuple(identity_properties), union_properties(ctx, vcol)
        )
        # Keyed as their owners were when written.
        mirror_default_identity(ctx, vcol, filled)
        return filled, stats, refused

    def _upsert_attached(
        self, db: Any, vcol: str, filled: list[dict[str, Any]], *, conn_conf: DBConfig
    ) -> None:
        """Upsert one class's resolved attached rows on their primary identity."""
        ctx = self.context(conn_conf)
        derive_vertex_properties(ctx, vcol, filled)
        self._upsert(db, project_vertices(ctx, vcol, filled), conn_conf)

    def _record_attach(self, vcol: str, selector: str, stats: AttachStats) -> None:
        self.stats.add_attached(vcol, stats)
        if stats.has_findings():
            logger.warning(
                "Attached '%s' records found by %s: %s",
                vcol,
                selector,
                stats.summary(),
            )
        else:
            logger.debug(
                "Attached '%s' records found by %s: %s", vcol, selector, stats.summary()
            )

    # ------------------------------------------------------------------
    # Extra weights
    # ------------------------------------------------------------------

    async def _enrich_extra_weights(
        self,
        gc: GraphContainer,
        conn_conf: DBConfig,
        resource,
        *,
        guard: FilterExpression | None = None,
    ) -> None:
        """Copy stored vertex properties onto the edges of the documents that name the vertex.

        For each ``extra_weights`` rule, the weight vertex a document produced
        is read back from the database, and its fields become properties of
        that document's edges. A document that produced several takes the first
        one the database holds; one that produced none, or none the database
        holds, keeps its edges as cast. A vertex *guard* hides is not read.
        """
        rules = [
            (entry.edge, weight)
            for entry in resource.config.extra_weights
            for weight in entry.vertex_weights
        ]
        if self.dry or not rules:
            return
        vc = self._db_aware_for(conn_conf).vertex_config

        def _sync() -> None:
            with self._connection(conn_conf) as db:
                for edge, weight in rules:
                    if not vc.has_vertex(weight.name):
                        logger.error(f"{weight.name} not a valid vertex")
                        continue
                    self._enrich_edges_from_stored_vertex(
                        db, gc, conn_conf, edge=edge, weight=weight, guard=guard
                    )

        await asyncio.to_thread(_sync)

    def _enrich_edges_from_stored_vertex(
        self,
        db: Any,
        gc: GraphContainer,
        conn_conf: DBConfig,
        *,
        edge: Edge,
        weight: Weight,
        guard: FilterExpression | None = None,
    ) -> None:
        """Apply one ``extra_weights`` rule to every document of *gc*."""
        name = weight.name
        source_fields = _weight_source_fields(weight)
        if name is None or not source_fields:
            return
        vc = self._db_aware_for(conn_conf).vertex_config
        keys = self._keys_for(conn_conf)

        # One lookup for the batch; `owners` says which document asked for each key.
        key_docs: list[dict[str, Any]] = []
        owners: list[int] = []
        pending: dict[int, list[tuple]] = {}
        for position, item in enumerate(gc.linear):
            triples = _document_edges(item, edge)
            if not triples:
                continue
            pending[position] = triples
            for doc in item.get(name, ()):
                key_docs.append(doc)
                owners.append(position)
        if not key_docs:
            return

        resolved = db.resolve_vertices(
            vc.vertex_dbname(name),
            keys.vertex_docs(name, key_docs),
            tuple(keys.vertex_properties(name, vc.identity_properties(name))),
            tuple(keys.vertex_properties(name, source_fields)),
            **_guard_kwargs(guard),
        )
        for index in sorted(resolved):
            matches = resolved[index]
            if not matches:
                continue
            # Popped, so a document's first stored vertex is the one it takes.
            triples = pending.pop(owners[index], None)
            if triples is None:
                continue
            props = _weight_properties(
                weight, keys.logical_vertex_doc(name, matches[0])
            )
            for triple in triples:
                # The property dict is the one `gc.edges` holds, so the edge
                # write sees it.
                triple[2].update(props)

    # ------------------------------------------------------------------
    # Edges
    # ------------------------------------------------------------------

    async def _push_edges(
        self,
        gc: GraphContainer,
        conn_conf: DBConfig,
        resource: Any | None = None,
        *,
        guard: FilterExpression | None = None,
    ) -> WriteRefusal | None:
        """Insert all edges in *gc*; the exclusive edges refused, if any.

        Each key in ``gc.edges`` is a concrete ``(source, target, relation)``
        triple produced by the extraction pipeline.  We look up the matching
        schema :class:`Edge` for each key (trying an exact match first, then a
        ``relation=None`` schema entry for dynamic-relation edges) and fire one
        async task per key — one DB write per concrete relation, no inner loop.

        Endpoints declared by a secondary identity are resolved to their primary
        identity first, so the write itself stays a plain primary-key operation
        on every backend; a vertex *guard* hides is never matched.

        Raises:
            AmbiguousEndpointError: on several matches under the ``error`` policy;
                no edge of *gc* is inserted then.
        """
        ctx = self.context(conn_conf)
        vc = ctx.db_aware.vertex_config
        core_ec = self.schema.core_schema.edge_config

        def _schema_edge_for(edge_id: tuple) -> Edge | None:
            """Return the schema Edge for a gc edge key, or None if not declared."""
            return core_ec.declared(edge_id)

        endpoint_match_for = self._endpoint_match_lookup(resource)

        def _ordered(edge: Edge, docs: list) -> list:
            # After resolution, so both ends carry their primary identity.
            return canonical_endpoint_order(
                edge, vc.identity_properties(edge.source), docs
            )

        async def _resolve_one(
            edge_id: tuple, docs: list
        ) -> tuple[tuple, Edge, list] | None:
            edge = _schema_edge_for(edge_id)
            if edge is None:
                self._report_undeclared_edge(edge_id, len(docs))
                return None
            endpoint_match = endpoint_match_for(edge_id)
            if endpoint_match is None:
                return edge_id, edge, _ordered(edge, docs)
            async with self._db_semaphore(conn_conf):

                def _sync() -> list:
                    with self._connection(conn_conf) as db:
                        return self._resolve_endpoints(
                            db=db,
                            docs=docs,
                            edge=edge,
                            edge_id=edge_id,
                            match=endpoint_match,
                            ctx=ctx,
                            guard=guard,
                        )

                edge_docs = await asyncio.to_thread(_sync)
            return (edge_id, edge, _ordered(edge, edge_docs)) if edge_docs else None

        async def _insert_one(edge_id: tuple, edge: Edge, edge_docs: list) -> list[str]:
            conflicts, unmatched = await _insert_rows(edge_id, edge, edge_docs)
            if unmatched:
                logger.warning(
                    "edge %s: %d rows not written, an endpoint matched no stored "
                    "vertex",
                    edge_id,
                    unmatched,
                )
                self.stats.add_unmatched(edge_id, unmatched)
            return conflicts

        async def _insert_rows(
            edge_id: tuple, edge: Edge, edge_docs: list
        ) -> tuple[list[str], int]:
            """The conflicts refused, and the rows matching no stored endpoint."""
            source, target, relation = edge_id
            single = reads_targets(edge, conn_conf)
            # Projected before a write slot or a connection is taken.
            stored = (
                None
                if self.dry
                else await asyncio.to_thread(
                    project_edges, ctx, edge, relation, edge_docs
                )
            )
            async with AsyncExitStack() as stack:
                # Cypher relationship MERGE has the same concurrent
                # check-then-create race as node MERGE. Two edge ids never MERGE
                # one pattern (their labels or relation type differ), so the
                # lock is per concrete id -- the container key, since a
                # ``relation_field`` template's schema relation is None.
                lock_key: tuple[str | None, ...] = (
                    ("edge",)
                    if conn_conf.connection_type in _SERIAL_EDGE_FLAVORS
                    else (
                        "edge",
                        vc.vertex_dbname(source),
                        vc.vertex_dbname(target),
                        relation,
                    )
                )
                # A single-valued edge reads, then deletes, then inserts: two
                # batches doing that for one source at once would both keep
                # their target, so its writes never overlap, on any flavor.
                await self._acquire_write_slot(
                    stack, conn_conf, lock_key, serialize=single
                )

                def _sync() -> tuple[list[str], int]:
                    with self._connection(conn_conf) as db:
                        if stored is None:
                            return [], 0
                        docs, conflicts = stored.docs, []
                        if single:
                            docs, conflicts = self._keep_single_valued(
                                db, edge, stored, ctx
                            )
                        unmatched = 0
                        for chunk in statements(docs, conn_conf):
                            unmatched += (
                                db.insert_edges_batch(
                                    docs_edges=chunk,
                                    source_class=stored.source_class,
                                    target_class=stored.target_class,
                                    relation_name=stored.relation_name,
                                    match_keys_source=stored.match_keys_source,
                                    match_keys_target=stored.match_keys_target,
                                    **self._edge_kwargs(stored, conn_conf),
                                )
                                or 0
                            )
                        return conflicts, unmatched

                return await asyncio.to_thread(_sync)

        # Every edge id resolves before any inserts, so an ``error`` raised for
        # one leaves the others unwritten too.
        resolved = await _gather_settled(
            [_resolve_one(edge_id, docs) for edge_id, docs in gc.edges.items() if docs]
        )
        # Every insert runs to the end before a conflict is reported, so the
        # edges that do not conflict are written.
        conflicts = await _gather_settled(
            [_insert_one(*entry) for entry in resolved if entry is not None]
        )
        refused = [line for lines in conflicts for line in lines]
        if not refused:
            return None
        return WriteRefusal(
            "exclusive edges not written, their source holds another target:\n"
            + "\n".join(refused),
            check="exclusive-conflict",
            subjects=tuple(refused),
        )

    def _keep_single_valued(
        self,
        db: Any,
        edge: Edge,
        stored: StoredEdges,
        ctx: WriteContext,
    ) -> tuple[list[Any], list[str]]:
        """The rows of a ``merge: replace`` edge to insert, one per source.

        Within the batch the last row per source wins, or, for an
        ``exclusive`` edge, the first target per source. A source's other stored
        targets are read and removed here, before the insert. A row of an
        ``exclusive`` edge whose source holds another target is not written.
        Only for a target :func:`reads_targets` reads; one that folds a replace
        edge is given its rows as cast.

        Returns:
            The rows to insert, and one line per row refused as a conflict.
        """
        source_keys = stored.match_keys_source
        target_keys = stored.match_keys_target
        keys = ctx.keys
        conflicts: list[str] = []

        def conflict(row: Any, held: dict[str, Any]) -> None:
            conflicts.append(
                f"edge {edge.edge_id}: {edge.source} "
                f"{keys.logical_vertex_doc(edge.source, _project(row[0], source_keys))} "
                f"holds {edge.target} "
                f"{keys.logical_vertex_doc(edge.target, _project(held, target_keys))}, "
                f"refused "
                f"{keys.logical_vertex_doc(edge.target, _project(row[1], target_keys))}"
            )

        # One row per source; rows without a complete source key stay as cast.
        rows: list[Any] = []
        at: dict[KeyTuple, int] = {}
        for row in stored.docs:
            source = _text_key(row[0], source_keys)
            if source is None:
                rows.append(row)
                continue
            position = at.get(source)
            if position is None:
                at[source] = len(rows)
                rows.append(row)
            elif not edge.exclusive or _text_key(
                rows[position][1], target_keys
            ) == _text_key(row[1], target_keys):
                rows[position] = row
            else:
                conflict(row, rows[position][1])

        held = db.fetch_edge_targets(
            stored.source_class,
            stored.target_class,
            stored.relation_name,
            [row[0] for row in rows],
            source_keys,
            target_keys,
            collection_name=stored.collection_name,
        )
        kept: list[Any] = []
        stale: list[tuple[dict[str, Any], dict[str, Any]]] = []
        for position, row in enumerate(rows):
            target = _text_key(row[1], target_keys)
            others = [
                doc
                for doc in held.get(position, [])
                if _text_key(doc, target_keys) != target
            ]
            if others and edge.exclusive:
                conflict(row, others[0])
                continue
            stale.extend((row[0], doc) for doc in others)
            kept.append(row)
        if stale:
            db.delete_edges(
                stored.source_class,
                stored.target_class,
                stored.relation_name,
                stale,
                source_keys,
                target_keys,
                collection_name=stored.collection_name,
            )
        return kept, conflicts

    def _edge_kwargs(self, stored: StoredEdges, conn_conf: DBConfig) -> dict[str, Any]:
        """The flavor's options for inserting *stored*.

        Raises:
            ValueError: If the edge has union fields the target cannot write as
                a union, rather than writing a replace in its place.
        """
        merge_props = stored.merge_properties
        flavor = conn_conf.connection_type
        edge_kw: dict[str, Any] = {
            "filter_uniques": False,
            "dry": self.dry,
            "collection_name": stored.collection_name,
        }
        if flavor in CYPHER_FLAVORS or flavor in (DBType.POSTGRES, DBType.NEBULA):
            # On PostgreSQL the conflict target must match the edge table's
            # unique key, built from the same names; on NebulaGraph they rank
            # the edge.
            if merge_props is not None:
                edge_kw["relationship_merge_properties"] = merge_props
        elif flavor == DBType.ARANGO and merge_props is not None:
            edge_kw["uniq_weight_fields"] = list(merge_props)
        if stored.union_properties:
            ConnectionManager.require(conn_conf, ConnectionCapability.UNION_MERGE)
            edge_kw["union_properties"] = stored.union_properties
        return edge_kw

    def _report_undeclared_edge(self, edge_id: tuple, count: int) -> None:
        """Say, once per edge id, that its edges are not written."""
        if edge_id in self._reported_undeclared_edges:
            return
        self._reported_undeclared_edges.add(edge_id)
        logger.warning(
            "Edge %s is not written: the schema does not declare it (%s in this "
            "batch; reported once). Declare the edge, or name the declared "
            "relation on the step that produces it.",
            edge_id,
            count,
        )

    def _endpoint_match_lookup(self, resource: Any | None) -> Any:
        """Return a lookup for a resource's endpoint identity selections.

        Only edges that select a secondary identity have an entry, so edges
        matched on the primary identity never touch the resolution path.
        """
        registry = getattr(resource, "edge_derivation", None) if resource else None
        if registry is None:
            return lambda edge_id: None
        return registry.endpoint_match_for

    def _resolve_endpoints(
        self,
        *,
        db: Any,
        docs: list,
        edge: Edge,
        edge_id: tuple,
        match: Any,
        ctx: WriteContext,
        guard: FilterExpression | None = None,
    ) -> list:
        """Map secondary-identity endpoints to primary identities before writing."""
        vertex_config = ctx.db_aware.vertex_config
        source_fields = vertex_config.match_properties(edge.source, match.source)
        target_fields = vertex_config.match_properties(edge.target, match.target)
        source_identity = vertex_config.identity_properties(edge.source)
        target_identity = vertex_config.identity_properties(edge.target)
        policy = match.on_ambiguous or self.ingestion_model.endpoints_on_ambiguous
        keys = ctx.keys

        # Resolution reads the database, so it runs on stored names; the
        # resolved endpoints come back to logical names for the rest of the write.
        stored_docs = docs
        if keys.active:
            stored_docs = [
                (
                    keys.vertex_doc(edge.source, doc[0]),
                    keys.vertex_doc(edge.target, doc[1]),
                    *doc[2:],
                )
                for doc in docs
            ]

        def _stored(vertex: str, fields: list[str]) -> list[str]:
            return keys.vertex_properties(vertex, fields)

        resolved, stats = resolve_edge_endpoints(
            db,
            stored_docs,
            source_class=vertex_config.vertex_dbname(edge.source),
            target_class=vertex_config.vertex_dbname(edge.target),
            source_match_properties=_stored(edge.source, source_fields),
            target_match_properties=_stored(edge.target, target_fields),
            source_identity_properties=_stored(edge.source, source_identity),
            target_identity_properties=_stored(edge.target, target_identity),
            resolve_source=list(source_fields) != list(source_identity),
            resolve_target=list(target_fields) != list(target_identity),
            policy=policy,
            guard=guard,
        )
        self.stats.add_endpoints(edge_id, stats)
        if keys.active:
            resolved = [
                (
                    keys.logical_vertex_doc(edge.source, doc[0]),
                    keys.logical_vertex_doc(edge.target, doc[1]),
                    *doc[2:],
                )
                for doc in resolved
            ]
        if stats.has_findings():
            logger.warning(
                "Edge %s endpoint resolution (policy=%s): %s",
                edge_id,
                policy,
                stats.summary(),
            )
        else:
            logger.debug("Edge %s endpoint resolution: %s", edge_id, stats.summary())
        return resolved

    def _db_semaphore(self, conn_conf: DBConfig) -> asyncio.Semaphore:
        """Shared semaphore so ``max_concurrent`` bounds the whole run.

        Created lazily per event loop: a writer reused across separate
        ``asyncio.run`` calls must not carry a semaphore bound to a closed loop.
        """
        loop = asyncio.get_running_loop()
        bound = self.max_concurrent
        if (
            self._semaphore is None
            or self._semaphore_loop is not loop
            or self._semaphore_bound != bound
        ):
            self._semaphore = asyncio.Semaphore(bound)
            self._semaphore_loop = loop
            self._semaphore_bound = bound
        return self._semaphore

    async def _acquire_write_slot(
        self,
        stack: AsyncExitStack,
        conn_conf: DBConfig,
        collection: tuple[str | None, ...],
        *,
        serialize: bool = False,
    ) -> None:
        """Enter the semaphore and, when the backend's upsert can race with
        itself (Cypher MERGE has no cross-transaction atomicity) or the caller
        asks to *serialize*, a per-collection lock so the same collection is
        written by one batch at a time while distinct collections still proceed
        in parallel.

        The lock is taken before the semaphore, so a write queued behind its
        collection does not hold a ``max_concurrent`` slot while it waits.
        """
        if (
            serialize
            or conn_conf.connection_type not in _CONCURRENT_UPSERT_SAFE_FLAVORS
        ):
            loop = asyncio.get_running_loop()
            if self._collection_locks_loop is not loop:
                self._collection_locks = {}
                self._collection_locks_loop = loop
            lock = self._collection_locks.setdefault(collection, asyncio.Lock())
            await stack.enter_async_context(lock)
        await stack.enter_async_context(self._db_semaphore(conn_conf))

    def context(self, conn_conf: DBConfig) -> WriteContext:
        """The schema resolved for *conn_conf*'s flavor, cached for the run.

        Physical names are filled in, so the storage and relation names written
        to are the ones DDL declared. Resolve it before fanning out concurrent
        :meth:`write` calls, so they never race the cache fill.
        """
        flavor = conn_conf.connection_type
        if self._context is None or self._context.flavor != flavor:
            self._context = WriteContext.for_flavor(self.schema, flavor)
        return self._context

    def _db_aware_for(self, conn_conf: DBConfig) -> SchemaDBAware:
        return self.context(conn_conf).db_aware

    def _keys_for(self, conn_conf: DBConfig) -> PhysicalKeys:
        return self.context(conn_conf).keys


def require_read_guard(conn_conf: DBConfig) -> None:
    """Refuse a guard, before any write, on a backend that cannot apply it.

    Raises:
        NotImplementedError: unless the backend declares ``supports_read_guard``.
    """
    try:
        ConnectionManager.require(conn_conf, ConnectionCapability.READ_GUARD)
    except ValueError as exc:
        raise NotImplementedError(
            f"{exc}; a guarded write is refused rather than looked up unguarded"
        ) from exc


def reads_targets(edge: Edge, conn_conf: DBConfig) -> bool:
    """Whether writing *edge* to *conn_conf*'s target reads its sources' stored targets first.

    A ``merge: replace`` edge keeps one target per source. A target whose fold
    keeps it (``supports_folded_replace``) takes its rows as cast; any other
    target is read for a source's stored targets, and the others are deleted
    (``supports_edge_target_read`` with ``supports_instance_delete``). An
    ``exclusive`` edge is always read, to refuse a second target.

    Raises:
        ValueError: If the target can keep it neither way, rather than letting
            targets accumulate.
    """
    if edge.merge != "replace":
        return False
    declares = ConnectionManager.declares
    if not edge.exclusive and declares(conn_conf, ConnectionCapability.FOLDED_REPLACE):
        return False
    if declares(conn_conf, ConnectionCapability.INSTANCE_DELETE) and declares(
        conn_conf, ConnectionCapability.EDGE_TARGET_READ
    ):
        return True
    read = ConnectionCapability.EDGE_TARGET_READ.label
    delete = ConnectionCapability.INSTANCE_DELETE.label
    needs = f"{delete} and {read}"
    raise ValueError(
        f"Database type {conn_conf.connection_type!r} cannot write edge "
        f"{edge.edge_id}: merge 'replace'{' with exclusive' if edge.exclusive else ''}"
        f" holds one target per source, which needs {needs}"
    )


def _project(doc: dict[str, Any], fields: Sequence[str]) -> dict[str, Any]:
    return {field: doc.get(field) for field in fields}


def _text_key(doc: Any, fields: Sequence[str]) -> KeyTuple | None:
    """*doc*'s values of *fields* as text, which every target compares equal.

    ``None`` when one is missing.
    """
    if not isinstance(doc, dict):
        return None
    key = key_tuple(doc, fields)
    return None if key is None else tuple(str(value) for value in key)


def _guard_kwargs(guard: FilterExpression | None) -> dict[str, Any]:
    """``{"guard": guard}`` for a lookup, or nothing when there is no guard."""
    return {"guard": guard} if guard is not None else {}


def _same_label(stored: Any, stamped: Any) -> bool:
    """Whether a stored reserved value is the stamp's: as sets, for lists."""
    if isinstance(stored, (list, tuple)) and isinstance(stamped, (list, tuple)):
        return set(stored) == set(stamped)
    return stored == stamped


@dataclasses.dataclass
class RelabelStats:
    """What :meth:`DBWriter.relabel` set, by vertex type and by edge.

    Edges are keyed ``source-target-relation``.
    """

    vertices: dict[str, int] = dataclasses.field(default_factory=dict)
    """Stored vertices relabelled."""
    edges: dict[str, int] = dataclasses.field(default_factory=dict)
    """Stored edges relabelled."""
    skipped: dict[str, int] = dataclasses.field(default_factory=dict)
    """Elements named but not stored, so not written."""


def check_stamp(
    gc: GraphContainer, schema: Schema, stamp: Mapping[str, Any] | None
) -> None:
    """Refuse a write whose stamp does not set every reserved property it needs.

    Checked for every vertex, attached record and declared edge type in *gc*,
    before anything is written. A stamp value for a ``LIST`` field must be a
    list (or tuple) whose members match the field's ``item_type`` where that is
    an integer type.

    Raises:
        ValueError: A reserved property the stamp does not set, or a stamp value
            of the wrong shape.
    """
    for owner, fields in _reserved_by_owner(gc, schema):
        _stamp_values(fields, stamp, owner)


def apply_stamp(
    gc: GraphContainer,
    schema: Schema,
    stamp: Mapping[str, Any] | None,
    *,
    vertices: bool = True,
    edges: bool = True,
) -> None:
    """Set every reserved property of the elements of *gc* from *stamp*, in place.

    A value a document carries is overwritten: only the caller's stamp may set
    a reserved property. Edge property dicts are updated in place, so every
    reference to them (extra weights, linear rows) sees the stamp.

    Raises:
        ValueError: As :func:`check_stamp`.
    """
    core = schema.core_schema
    vc = core.vertex_config
    if vertices:
        for docs_by_type in (gc.vertices, gc.attached):
            for vcol, docs in docs_by_type.items():
                if vcol not in vc.vertex_set or not docs:
                    continue
                fields = [f for f in vc.properties(vcol) if f.reserved]
                if not fields:
                    continue
                values = _stamp_values(fields, stamp, f"vertex {vcol!r}")
                for doc in docs:
                    target = doc.vertex if isinstance(doc, VertexRep) else doc
                    target.update(copy.deepcopy(values))
    if edges:
        for edge_id, rows in gc.edges.items():
            edge = core.edge_config.declared(edge_id)
            if edge is None or not rows:
                continue
            fields = [f for f in edge.properties if f.reserved]
            if not fields:
                continue
            values = _stamp_values(fields, stamp, f"edge {edge_id}")
            for i, row in enumerate(rows):
                if len(row) > 2 and isinstance(row[2], dict):
                    row[2].update(copy.deepcopy(values))
                else:
                    rows[i] = (row[0], row[1], copy.deepcopy(values))


def refuse_reserved_properties(gc: GraphContainer, schema: Schema) -> None:
    """Refuse an edge property that copies a reserved property onto a readable one.

    An extra weight can carry a vertex property onto an edge as ``f`` or ``V@f``.
    When ``f`` is reserved, the copy would be readable, and a read guard would
    take an unstamped ``f`` for a label. Only an edge that declares the
    property reserved itself may carry it; the stamp then overwrites it.

    Raises:
        ValueError: An edge property named after a reserved property.
    """
    reserved = schema.reserved_properties()
    if not reserved:
        return
    core = schema.core_schema
    vc = core.vertex_config
    for edge_id, rows in gc.edges.items():
        edge = core.edge_config.declared(edge_id)
        own = (
            {f.name for f in edge.properties if f.reserved}
            if edge is not None
            else set()
        )
        for row in rows:
            if len(row) <= 2 or not isinstance(row[2], dict):
                continue
            for key in row[2]:
                if key in own:
                    continue
                vertex, at, name = key.partition("@")
                if at:
                    copied = vertex in vc.vertex_set and any(
                        f.reserved and f.name == name for f in vc.properties(vertex)
                    )
                else:
                    copied = key in reserved
                if copied:
                    raise ValueError(
                        f"edge {edge_id} carries property {key!r}, a copy of a "
                        "reserved property; only the writer's stamp may set it"
                    )


def _reserved_by_owner(
    gc: GraphContainer, schema: Schema
) -> Iterator[tuple[str, list[Any]]]:
    """``(owner label, reserved properties)`` for each type *gc* writes."""
    core = schema.core_schema
    vc = core.vertex_config
    for docs_by_type in (gc.vertices, gc.attached):
        for vcol, docs in docs_by_type.items():
            if vcol in vc.vertex_set and docs:
                fields = [f for f in vc.properties(vcol) if f.reserved]
                if fields:
                    yield f"vertex {vcol!r}", fields
    for edge_id, rows in gc.edges.items():
        edge = core.edge_config.declared(edge_id)
        if edge is not None and rows:
            fields = [f for f in edge.properties if f.reserved]
            if fields:
                yield f"edge {edge_id}", fields


def _stamp_values(
    fields: list[Any], stamp: Mapping[str, Any] | None, owner: str
) -> dict[str, Any]:
    """The stamp's value for each of *fields*, checked against its type."""
    stamp = stamp or {}
    missing = sorted(f.name for f in fields if f.name not in stamp)
    if missing:
        raise ValueError(
            f"{owner} has reserved properties {missing}; write it with a stamp that "
            "sets them"
        )
    values: dict[str, Any] = {}
    for field in fields:
        value = stamp[field.name]
        if is_list_property_type(field.type):
            if not isinstance(value, (list, tuple)):
                raise ValueError(
                    f"stamp {field.name!r} for {owner} must be a list, got "
                    f"{type(value).__name__}"
                )
            value = list(value)
            if property_type_value(field.item_type) in ("INT", "UINT") and not all(
                isinstance(v, int) and not isinstance(v, bool) for v in value
            ):
                raise ValueError(f"stamp {field.name!r} for {owner} must hold integers")
        values[field.name] = copy.deepcopy(value)
    return values
