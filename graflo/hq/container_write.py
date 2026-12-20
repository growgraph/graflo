"""Write a graph container to a database by identity upsert, without a resource.

For producers that assemble a :class:`GraphContainer` themselves rather than
casting rows through an ingestion resource. The schema is defined on the
target first, and an existing definition is reused. Edges whose endpoint is
known only by a secondary identity (:class:`PendingEdge`) are looked up in the
target after the container is written, so an endpoint the container itself
carries is found. Everything is upserted by identity through :class:`DBWriter`,
so writing the same container twice leaves the database as it was after the
first write.

On a maintained manifest the container is the writer of the root type it
``defines`` (marked ``writer: container``): each root it holds replaces the
container writer's part of that root, as a record replaces its resource's part
(:mod:`graflo.hq.tables.parts`), and the roots it names as ``removed`` lose it.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from pydantic import Field

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.ingestion.aggregate import (
    AggregateEdge,
    AggregateRoot,
    ResourceAggregate,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.sanitize import with_physical_names
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.graph_types.pending import PendingEdge
from graflo.architecture.pipeline.runtime.parts import PartError, PartSplit
from graflo.architecture.pipeline.runtime.stored_values import StoredForms
from graflo.architecture.pipeline.runtime.tombstone import Tombstone
from graflo.architecture.refusal import WriteRefusal
from graflo.architecture.schema.aggregate import has_aggregate_marks
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.physical_keys import PhysicalKeys
from graflo.connections.onto import DBConfig
from graflo.db.conn import SchemaExistsError
from graflo.db.manager import ConnectionManager, write_run
from graflo.hq.db_writer import DBWriter
from graflo.hq.endpoint_resolve import resolve_edge_endpoints
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.tables.parts import PartsReport, stamp_part
from graflo.onto import DBType, EndpointAmbiguityPolicy
from graflo.util.typed_values import key_text

if TYPE_CHECKING:
    from graflo.filter.onto import FilterExpression


class ContainerWriteReport(ConfigBaseModel):
    """What :func:`write_container` sent to the database."""

    target: str = Field(description="Connection type written to.")
    schema_defined: bool = Field(
        description="False when an existing definition was reused."
    )
    vertices: dict[str, int] = Field(description="Documents per vertex type.")
    edges: dict[str, int] = Field(
        description="Edges per edge, keyed ``source-relation-target``."
    )
    lookups_resolved: int = Field(
        default=0, description="Pending edges whose endpoints were found."
    )
    lookups_unresolved: int = Field(
        default=0, description="Pending edges dropped: no match, or an ambiguous one."
    )
    refused: list[str] = Field(
        default_factory=list,
        description="Elements the stored graph refused, one line each; not written.",
    )
    parts: PartsReport | None = Field(
        default=None,
        description="What the parts did, when the container defines a root type.",
    )


def edge_label(edge_id: EdgeId) -> str:
    """``source-relation-target``, the key of :attr:`ContainerWriteReport.edges`."""
    return f"{edge_id[0]}-{edge_id[2] or ''}-{edge_id[1]}"


def copy_container(container: GraphContainer) -> GraphContainer:
    """*container*'s vertices and edges, with every document and row dict copied.

    So storing and stamping the copy leaves *container* as it was.
    """
    return GraphContainer(
        vertices={
            name: [dict(doc) for doc in docs]
            for name, docs in container.vertices.items()
        },
        edges={
            edge_id: [
                tuple(dict(p) if isinstance(p, dict) else p for p in row)
                for row in rows
            ]
            for edge_id, rows in container.edges.items()
        },
    )


def define_schema(schema: Schema, conn_conf: DBConfig, recreate: bool) -> bool:
    """Define *schema* on the target, or reuse its definition; True when defined.

    Points *schema* at the target's flavor, for the writes that follow: callers
    pass a copy they own.
    """
    schema.db_profile.db_flavor = conn_conf.connection_type
    schema.finish_init()
    manifest = GraphManifest(
        graph_schema=schema, ingestion_model=IngestionModel(resources=[])
    )
    try:
        GraphEngine(target_db_flavor=conn_conf.connection_type).define_schema(
            manifest=manifest, target_db_config=conn_conf, recreate_schema=recreate
        )
    except SchemaExistsError:
        return False
    return True


def _resolve_pending(
    schema: Schema,
    conn_conf: DBConfig,
    pending: Sequence[PendingEdge],
    ambiguity: EndpointAmbiguityPolicy,
    guard: FilterExpression | None = None,
) -> tuple[dict[EdgeId, list[Any]], int, int]:
    """Edges by id with looked-up endpoints, how many resolved, how many dropped."""
    flavor = conn_conf.connection_type
    named = with_physical_names(schema, flavor)
    keys = PhysicalKeys(named.db_profile)
    vertex_config = named.resolve_db_aware(flavor).vertex_config

    # One lookup per edge and pair of match-key sets.
    groups: dict[tuple, list[PendingEdge]] = defaultdict(list)
    for edge in pending:
        groups[
            (
                edge.edge_id,
                tuple(sorted(edge.source.match or {})),
                tuple(sorted(edge.target.match or {})),
            )
        ].append(edge)

    resolved: dict[EdgeId, list[Any]] = defaultdict(list)
    written = dropped = 0
    with ConnectionManager(connection_config=conn_conf) as db:
        if guard is not None:
            db.require_read_guard()
            db.check_guard_coverage(schema, guard)
        for (edge_id, source_match, target_match), edges in groups.items():
            source, target = edge_id[0], edge_id[1]
            source_identity = list(vertex_config.identity_properties(source))
            target_identity = list(vertex_config.identity_properties(target))
            docs = [
                (
                    keys.vertex_doc(source, e.source.match or e.source.identity or {}),
                    keys.vertex_doc(target, e.target.match or e.target.identity or {}),
                    e.props,
                )
                for e in edges
            ]
            triples, stats = resolve_edge_endpoints(
                db,
                docs,
                source_class=vertex_config.vertex_dbname(source),
                target_class=vertex_config.vertex_dbname(target),
                source_match_properties=keys.vertex_properties(
                    source, list(source_match) or source_identity
                ),
                target_match_properties=keys.vertex_properties(
                    target, list(target_match) or target_identity
                ),
                source_identity_properties=keys.vertex_properties(
                    source, source_identity
                ),
                target_identity_properties=keys.vertex_properties(
                    target, target_identity
                ),
                resolve_source=bool(source_match),
                resolve_target=bool(target_match),
                policy=ambiguity,
                guard=guard,
            )
            for triple in triples:
                resolved[edge_id].append(
                    (
                        keys.logical_vertex_doc(source, triple[0]),
                        keys.logical_vertex_doc(target, triple[1]),
                        triple[2],
                    )
                )
            written += stats.written
            dropped += stats.dropped
    return resolved, written, dropped


async def write_container(
    schema: Schema,
    container: GraphContainer,
    conn_conf: DBConfig,
    *,
    pending: Sequence[PendingEdge] = (),
    recreate_schema: bool = False,
    ambiguity: EndpointAmbiguityPolicy = "skip",
    stamp: Mapping[str, Any] | None = None,
    guard: FilterExpression | None = None,
    defines: str | None = None,
    removed: Sequence[Mapping[str, Any]] = (),
) -> ContainerWriteReport:
    """Define *schema* on the target and upsert *container* by identity.

    Args:
        schema: The schema every document conforms to. Never mutated.
        container: Vertices and edges keyed by primary identity. Never mutated.
        conn_conf: The target database.
        pending: Edges with an endpoint known only by a secondary identity;
            each is looked up in the target once *container* is written, and
            written when found.
        recreate_schema: Drop and redefine the schema instead of reusing it.
        ambiguity: What a secondary identity matching several vertices does.
            ``skip`` (the default) drops the edge rather than guess.
        stamp: Values of the schema's reserved properties, set on everything
            written, pending edges included (``DBWriter.write``). Required when
            the container holds a type with a reserved property.
        guard: A trusted read guard every *pending* lookup must pass, so an
            endpoint is never resolved to a vertex the guard hides; refused,
            before anything is written, by a backend without read guards.
        defines: On a maintained manifest, the root type the container
            defines, marked ``writer: container``; required when the schema
            carries aggregate marks, and only into graph tables. Each vertex
            of the type replaces the container writer's part of its root: the
            type's every property but its identity and reserved ones, the
            members its via edges reach, and the edges at the root or a member.
            Any other vertex is a reference, carrying its key only. Stamps
            the root, its members and edges; a reference that holds no part
            takes its zones from its edges.
        removed: Key documents of roots of *defines* whose container part
            goes, as a tombstone removes a resource's part.

    Returns:
        ContainerWriteReport: counts of what was sent and what was looked up,
        and what the stored graph refused (``DBWriter.write``); the rest is
        written either way.

    Raises:
        ValueError: *container* holds ``attached`` or ``linear`` rows, which
            this write does not carry; refused before anything is written
            rather than dropped. Or the schema carries aggregate marks and
            *defines* is missing, names a type not marked ``writer:
            container``, or comes with *pending* edges or a target that is
            not graph tables; or *removed* without *defines*.
        PartError: *defines* is given and the container holds what no part
            can hold (:meth:`PartSplit.split_container`).
        PropertyValueError: A value does not fit its field's declared type;
            refused before anything is written. Typed values are written in
            their stored form (:mod:`graflo.architecture.pipeline.runtime.stored_values`).
    """
    carried = sorted(
        name
        for name, rows in (
            ("attached", [doc for docs in container.attached.values() for doc in docs]),
            ("linear", [item for item in container.linear if item]),
        )
        if rows
    )
    if carried:
        raise ValueError(
            f"write_container writes vertices and edges only; the container "
            f"holds {' and '.join(carried)} rows, which would be dropped"
        )
    _check_defines(schema, conn_conf, defines, pending, removed)
    schema = schema.model_copy(deep=True)
    to_write = copy_container(container)
    StoredForms(
        schema.core_schema.vertex_config, schema.core_schema.edge_config
    ).store_entities({**to_write.vertices, **to_write.edges})
    if defines is not None:
        return await _write_parts(
            schema, to_write, conn_conf, defines, removed, recreate_schema, stamp
        )
    defined = await asyncio.to_thread(define_schema, schema, conn_conf, recreate_schema)

    ingestion_model = IngestionModel(resources=[])
    ingestion_model.finish_init(schema.core_schema)
    resolved: dict[EdgeId, list[Any]] = {}
    resolved_count = unresolved_count = 0
    writer = DBWriter(schema=schema, ingestion_model=ingestion_model)
    refusals: list[WriteRefusal] = []
    with write_run(conn_conf, schema):
        try:
            refusals += await writer.write(
                gc=to_write,
                conn_conf=conn_conf,
                resource_name=None,
                stamp=stamp,
                guard=guard,
            )
            if pending:
                resolved, resolved_count, unresolved_count = await asyncio.to_thread(
                    _resolve_pending, schema, conn_conf, pending, ambiguity, guard
                )
                if resolved:
                    refusals += await writer.write(
                        gc=GraphContainer(edges=dict(resolved)),
                        conn_conf=conn_conf,
                        resource_name=None,
                        stamp=stamp,
                        guard=guard,
                    )
        finally:
            writer.close()

    edges: dict[str, int] = {}
    for source in (to_write.edges, resolved):
        for edge_id, triples in source.items():
            label = edge_label(edge_id)
            edges[label] = edges.get(label, 0) + len(triples)
    return ContainerWriteReport(
        target=str(conn_conf.connection_type),
        schema_defined=defined,
        vertices={name: len(docs) for name, docs in to_write.vertices.items()},
        edges=edges,
        lookups_resolved=resolved_count,
        lookups_unresolved=unresolved_count,
        refused=[line for refusal in refusals for line in refusal.subjects],
    )


def _check_defines(
    schema: Schema,
    conn_conf: DBConfig,
    defines: str | None,
    pending: Sequence[PendingEdge],
    removed: Sequence[Mapping[str, Any]],
) -> None:
    """Refuse a write that does not fit the schema's aggregate marks.

    Raises:
        ValueError: As :func:`write_container`.
    """
    core = schema.core_schema
    if defines is None:
        if removed:
            raise ValueError("removed names roots of the type defines names; give it")
        if has_aggregate_marks(core.vertex_config, core.edge_config):
            raise ValueError(
                "the schema is maintained (it carries aggregate marks): name the "
                "root type the container defines with defines"
            )
        return
    vertex = core.vertex_config.vertex_set
    if defines not in vertex or core.vertex_config[defines].writer != "container":
        raise ValueError(
            f"defines names {defines!r}, which the schema does not mark "
            "writer: container"
        )
    if conn_conf.connection_type != DBType.GRAPH_TABLES:
        raise ValueError(
            f"a container that defines {defines!r} writes parts, kept by graph "
            f"tables only; the target is {conn_conf.connection_type}"
        )
    if pending:
        raise ValueError(
            "a container that defines a root type names every endpoint by its "
            "key; pending edges are not written into parts"
        )


def container_aggregate(schema: Schema, root: str) -> ResourceAggregate:
    """The aggregate block of the container writer of *root*.

    Its group is every property of *root* but its identity, reserved and
    derived ones; its edges, every declared edge at *root* or one of its
    member types that is not derived.
    """
    core = schema.core_schema
    vc = core.vertex_config
    identity = set(vc.identity_properties(root))
    group = [
        p.name
        for p in vc.properties(root)
        if p.name not in identity and not p.reserved and p.derived is None
    ]
    owned = {root} | {
        v.name
        for v in vc.vertices
        if v.member_of is not None and v.member_of.type == root
    }
    edges = [
        AggregateEdge(source=e.source, target=e.target, relation=e.relation)
        for _, e in core.edge_config.items()
        if not e.derived and {e.source, e.target} & owned
    ]
    return ResourceAggregate(
        defines=[AggregateRoot(type=root, properties=group)], edges=edges
    )


async def _write_parts(
    schema: Schema,
    container: GraphContainer,
    conn_conf: DBConfig,
    root: str,
    removed: Sequence[Mapping[str, Any]],
    recreate: bool,
    stamp: Mapping[str, Any] | None,
) -> ContainerWriteReport:
    """Replace the container writer's parts of *root* that *container* holds."""
    core = schema.core_schema
    aggregate = container_aggregate(schema, root)
    split = PartSplit(aggregate, core.vertex_config, core.edge_config)
    parts = split.split_container(container.vertices, container.edges)
    for part in parts:
        stamp_part(part, schema, stamp)
    written = {split.key(root, p.doc) for p in parts if isinstance(p.doc, dict)}
    tombstones = []
    identity = set(core.vertex_config.identity_properties(root))
    for i, doc in enumerate(removed):
        extra = sorted(k for k in doc if k not in identity)
        key = split.key(root, doc)
        if extra or key is None:
            raise PartError(
                f"removed names {root!r} roots by key {sorted(identity)}; got {dict(doc)}"
            )
        if key in written:
            raise PartError(
                f"the container writes {root} {key_text(key)} and removes it"
            )
        tombstones.append(Tombstone({root: dict(doc)}, {}, record=len(parts) + i))
    defined = await asyncio.to_thread(define_schema, schema, conn_conf, recreate)

    def write() -> PartsReport:
        with write_run(conn_conf, schema) as db:
            return db.write_parts("container", aggregate, parts, tombstones)

    report = await asyncio.to_thread(write)
    return ContainerWriteReport(
        target=str(conn_conf.connection_type),
        schema_defined=defined,
        vertices={name: len(docs) for name, docs in container.vertices.items()},
        edges={
            edge_label(edge_id): len(rows) for edge_id, rows in container.edges.items()
        },
        parts=report,
    )
