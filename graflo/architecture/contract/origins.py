"""Who writes each element of a maintained manifest: its origins, read from the declarations.

Every vertex type is a root (its writers each set a property group), a member
(written with its root by the writer that states its via edge), derived
(written by reconcile only) or a reference (named by key, written by no one).
Every edge type a writer states is a member edge or an edge root of exactly one
writer, or derived. A writer is a resource, or :data:`CONTAINER` for a root
type marked ``writer: container``.
"""

from __future__ import annotations

from typing import Literal

from pydantic import Field

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.ingestion.aggregate import (
    AggregateEdge,
    AggregateRoot,
    ResourceAggregate,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.schema import CoreSchema

#: The writer name of the roots a container writes.
CONTAINER = "container"

VertexKind = Literal["root", "member", "derived", "reference"]
EdgeKind = Literal["member_edge", "edge_root", "derived"]


class VertexOrigin(ConfigBaseModel):
    """The origin of one vertex type."""

    kind: VertexKind
    writers: dict[str, list[str]] = Field(
        default_factory=dict,
        description=(
            "Per writer, the properties it sets: a root's property group; empty "
            "for a member's writer. No writer for a derived type or a reference."
        ),
    )
    root: str | None = Field(default=None, description="A member's root type.")


class EdgeOrigin(ConfigBaseModel):
    """The origin of one edge type."""

    source: str
    target: str
    relation: str | None = None
    kind: EdgeKind
    writer: str | None = Field(
        default=None, description="The one writer that states it; none when derived."
    )

    @property
    def edge_id(self) -> EdgeId:
        return (self.source, self.target, self.relation)


class Origins(ConfigBaseModel):
    """The origins of a maintained manifest's vertex and edge types."""

    vertices: dict[str, VertexOrigin]
    edges: list[EdgeOrigin] = Field(
        description="Each edge type with an origin; an edge no writer states and "
        "not derived is left out."
    )
    connector_fed: list[str] = Field(
        description="The resources a connector feeds, sorted."
    )

    def edge(self, edge_id: EdgeId) -> EdgeOrigin | None:
        """The origin of *edge_id*, or ``None`` when it has none."""
        return next((e for e in self.edges if e.edge_id == edge_id), None)


def container_aggregate(core: CoreSchema, root: str) -> ResourceAggregate:
    """The aggregate block of the container writer of *root*.

    Its group is every property of *root* but its identity, reserved and
    derived ones; its edges, every declared edge at *root* or one of its
    member types that is not derived.
    """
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


def origins(manifest: GraphManifest) -> Origins:
    """The origins of every vertex and edge type of *manifest*.

    Raises:
        ValueError: The manifest is plain, or has no schema: only a maintained
            manifest declares origins. One without an ingestion model has only
            container writers.
    """
    if not manifest.maintained:
        raise ValueError("a plain manifest declares no origins (maintained: false)")
    if manifest.graph_schema is None:
        raise ValueError("origins need a schema")
    core = manifest.graph_schema.core_schema
    vc = core.vertex_config
    model = manifest.ingestion_model
    resources = model.resources if model is not None else []
    writes: list[tuple[str, ResourceAggregate]] = []
    for resource in resources:
        assert resource.aggregate is not None  # a maintained manifest holds one
        writes.append((resource.name, resource.aggregate))
    writes += [
        (CONTAINER, container_aggregate(core, vertex.name))
        for vertex in vc.vertices
        if vertex.writer == CONTAINER
    ]

    groups: dict[str, dict[str, list[str]]] = {}
    edges: dict[EdgeId, EdgeOrigin] = {}
    for writer, block in writes:
        for root in block.vertex_roots:
            groups.setdefault(root.type, {})[writer] = list(root.properties)
        for entry in block.edges:
            edges[entry.edge_id] = _edge(entry.edge_id, "member_edge", writer)
        for edge_root in block.edge_roots:
            edges[edge_root.edge_id] = _edge(edge_root.edge_id, "edge_root", writer)
    for edge_id, edge in core.edge_config.items():
        if edge.derived:
            edges[edge_id] = _edge(edge_id, "derived", None)

    vertices: dict[str, VertexOrigin] = {}
    for vertex in vc.vertices:
        name = vertex.name
        if vertex.derived:
            vertices[name] = VertexOrigin(kind="derived")
        elif vertex.member_of is not None:
            via = edges.get(vertex.member_of.via.edge_id)
            writers = {via.writer: []} if via is not None and via.writer else {}
            vertices[name] = VertexOrigin(
                kind="member", writers=writers, root=vertex.member_of.type
            )
        elif name in groups:
            vertices[name] = VertexOrigin(
                kind="root", writers=dict(sorted(groups[name].items()))
            )
        else:
            vertices[name] = VertexOrigin(kind="reference")
    bindings = manifest.bindings
    fed = (
        []
        if bindings is None
        else sorted(
            r.name for r in resources if bindings.get_connectors_for_resource(r.name)
        )
    )
    return Origins(
        vertices=vertices,
        edges=sorted(edges.values(), key=lambda e: tuple(map(str, e.edge_id))),
        connector_fed=fed,
    )


def _edge(edge_id: EdgeId, kind: EdgeKind, writer: str | None) -> EdgeOrigin:
    source, target, relation = edge_id
    return EdgeOrigin(
        source=source, target=target, relation=relation, kind=kind, writer=writer
    )


__all__ = [
    "CONTAINER",
    "EdgeOrigin",
    "Origins",
    "VertexOrigin",
    "container_aggregate",
    "origins",
]
