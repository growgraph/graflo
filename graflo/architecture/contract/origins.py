"""Who writes each element of a maintained manifest: its origins, read from the declarations.

Every vertex type is a root (its writers each set a property group), a member
(written with its root by the writer that states its via edge), derived
(written by reconcile only) or a reference (named by key, written by no one).
Every edge type a writer states is a member edge or an edge root of one writer,
or derived. Only the alternative writers of a root type share its properties,
members and member edges. A writer is a resource or a container writer, each
named by its ``aggregate`` block.
"""

from __future__ import annotations

from typing import Literal

from pydantic import Field

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.ingestion.aggregate import alternative_writers
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types.identifiers import EdgeId

VertexKind = Literal["root", "member", "derived", "reference"]
EdgeKind = Literal["member_edge", "edge_root", "derived"]


class VertexOrigin(ConfigBaseModel):
    """The origin of one vertex type."""

    kind: VertexKind
    writers: dict[str, list[str]] = Field(
        default_factory=dict,
        description=(
            "Per writer, the properties it sets: a root's property group; empty "
            "for a member's writers. No writer for a derived type or a reference."
        ),
    )
    alternatives: list[str] = Field(
        default_factory=list,
        description="A root's alternative writers, sorted: a root holds the part "
        "of one of them.",
    )
    root: str | None = Field(default=None, description="A member's root type.")


class EdgeOrigin(ConfigBaseModel):
    """The origin of one edge type."""

    source: str
    target: str
    relation: str | None = None
    kind: EdgeKind
    writers: list[str] = Field(
        default_factory=list,
        description="The writers that state it, sorted: one, several when they are "
        "alternative writers of its root type, none when derived.",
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


def origins(manifest: GraphManifest) -> Origins:
    """The origins of every vertex and edge type of *manifest*.

    Raises:
        ValueError: The manifest is plain, or has no schema: only a maintained
            manifest declares origins.
    """
    if not manifest.maintained:
        raise ValueError("a plain manifest declares no origins (maintained: false)")
    if manifest.graph_schema is None:
        raise ValueError("origins need a schema")
    core = manifest.graph_schema.core_schema
    vc = core.vertex_config
    model = manifest.ingestion_model

    groups: dict[str, dict[str, list[str]]] = {}
    blocks = model.writers() if model is not None else {}
    alternatives = alternative_writers(blocks)
    edges: dict[EdgeId, EdgeOrigin] = {}
    for writer, block in sorted(blocks.items()):
        for root in block.vertex_roots:
            groups.setdefault(root.type, {})[writer] = list(root.properties)
        for entry in block.edges:
            edges.setdefault(
                entry.edge_id, _edge(entry.edge_id, "member_edge")
            ).writers.append(writer)
        for edge_root in block.edge_roots:
            edges[edge_root.edge_id] = _edge(edge_root.edge_id, "edge_root", writer)
    for edge_id, edge in core.edge_config.items():
        if edge.derived:
            edges[edge_id] = _edge(edge_id, "derived")

    vertices: dict[str, VertexOrigin] = {}
    for vertex in vc.vertices:
        name = vertex.name
        if vertex.derived:
            vertices[name] = VertexOrigin(kind="derived")
        elif vertex.member_of is not None:
            via = edges.get(vertex.member_of.via.edge_id)
            vertices[name] = VertexOrigin(
                kind="member",
                writers={writer: [] for writer in (via.writers if via else [])},
                root=vertex.member_of.type,
            )
        elif name in groups:
            vertices[name] = VertexOrigin(
                kind="root",
                writers=groups[name],
                alternatives=sorted(alternatives.get(name, ())),
            )
        else:
            vertices[name] = VertexOrigin(kind="reference")
    bindings = manifest.bindings
    resources = model.resources if model is not None else []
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


def _edge(edge_id: EdgeId, kind: EdgeKind, *writers: str) -> EdgeOrigin:
    source, target, relation = edge_id
    return EdgeOrigin(
        source=source, target=target, relation=relation, kind=kind, writers=[*writers]
    )


__all__ = [
    "EdgeOrigin",
    "Origins",
    "VertexOrigin",
    "origins",
]
