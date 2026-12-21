"""The aggregate declarations a manifest's ingestion model implies.

The lift writes them (``graflo lift --aspect aggregate``); a maintained
manifest's load check compares its declarations with them. Per resource:

- each vertex type it writes under a natural identity, with properties or
  touched by none of its edges, is a root it defines, and the properties it
  writes are its property group; one written by key beside an edge is a
  reference;
- a ``hash`` or ``blank`` type it writes is a member of the one root it defines
  that an edge it writes joins to it, that edge being the via edge;
- a resource that defines a vertex root states each edge it writes as a member
  edge, except the edges its author names as edge roots; one that defines none
  defines each edge it writes as an edge root.

``deleted``, ``version``, the ``owner_property`` of an edge touching none of
its resource's roots and the edge roots beside a vertex root cannot be read
from the model; they are the author's
:class:`~graflo.architecture.contract.ingestion.aggregate.AggregateChoices`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING

from pydantic import Field as PydanticField

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.ingestion.aggregate import (
    AggregateChoices,
    AggregateEdge,
    AggregateEdgeRoot,
    AggregateRoot,
    ResourceAggregate,
)
from graflo.architecture.schema.aggregate import (
    container_root_types,
    derived_vertex_types,
    member_types,
)
from graflo.architecture.schema.edge_ref import EdgeRef
from graflo.architecture.schema.vertex import MemberOf

if TYPE_CHECKING:
    from graflo.architecture.contract.ingestion.resource import ResourceConfig
    from graflo.architecture.contract.ingestion.transform import ProtoTransform
    from graflo.architecture.graph_types import EdgeId
    from graflo.architecture.schema import CoreSchema
    from graflo.architecture.schema.vertex import VertexConfig

#: Identity modes whose key the lift places under a root (G5).
MINTED = ("hash", "blank")


class AggregateInference(ConfigBaseModel):
    """What the ingestion model implies, and what it leaves unplaced."""

    blocks: dict[str, ResourceAggregate] = PydanticField(
        default_factory=dict, description="Each resource's aggregate block."
    )
    member_of: dict[str, MemberOf] = PydanticField(
        default_factory=dict,
        description="The member mark of each hash or blank type the model writes.",
    )
    problems: list[str] = PydanticField(
        default_factory=list,
        description="Why an element cannot be placed: two writers, no root.",
    )


def infer_aggregates(
    core_schema: CoreSchema,
    resources: Sequence[ResourceConfig],
    *,
    produced: Mapping[str, set[str]],
    transforms: Mapping[str, ProtoTransform],
    choices: Mapping[str, AggregateChoices] | None = None,
) -> AggregateInference:
    """The aggregate declarations *resources* imply against *core_schema*.

    Args:
        core_schema: The schema; its ``derived`` and ``writer`` marks, and the
            ``member_of`` marks of natural types, are taken as given.
        resources: Every resource of the ingestion model.
        produced: The vertex types each resource can produce, by name.
        transforms: The named transforms a ``call.use`` step references.
        choices: The author's choices, by resource name.
    """
    from graflo.architecture.contract.ingestion.emits import may_emit
    from graflo.architecture.contract.ingestion.writes import vertex_writes

    choices = choices or {}
    vertex_config = core_schema.vertex_config
    declared = {
        edge_id: edge
        for edge_id, edge in core_schema.edge_config.items()
        if not edge.derived
    }
    derived = derived_vertex_types(vertex_config)
    containers = container_root_types(vertex_config)
    given_members = {
        member: root
        for member, root in member_types(vertex_config).items()
        if vertex_config[member].identity_mode not in MINTED
    }
    given_vias = {
        mark.via.edge_id
        for member in given_members
        if (mark := vertex_config[member].member_of) is not None
    }
    problems: list[str] = []
    member_of: dict[str, MemberOf] = {}
    member_writer: dict[str, str] = {}
    property_writers: dict[tuple[str, str], list[str]] = {}
    edge_writers: dict[EdgeId, list[str]] = {}
    plans: list[tuple[ResourceConfig, dict[str, frozenset[str]], list[EdgeId]]] = []

    for resource in resources:
        name = resource.name
        made = produced.get(name, set())
        writes = {
            vertex: props
            for vertex, props in vertex_writes(
                resource, vertex_config, transforms
            ).items()
            if vertex in made
        }
        emitted = sorted(
            (edge_id for edge_id in declared if may_emit(resource, edge_id, made)),
            key=str,
        )
        touched = {end for edge_id in emitted for end in edge_id[:2]}
        roots: dict[str, frozenset[str]] = {}
        for vertex, props in sorted(writes.items()):
            mode = vertex_config[vertex].identity_mode
            if vertex in derived or vertex in given_members:
                continue
            if not props and vertex in touched:
                # Key only, beside an edge: a reference.
                continue
            if vertex in containers:
                problems.append(
                    f"{name}: defines {vertex!r}, which a container writer "
                    "defines (writer: container)"
                )
            elif mode == "natural":
                roots[vertex] = props
        for vertex in sorted(writes):
            mode = vertex_config[vertex].identity_mode
            if vertex in derived or mode == "natural":
                continue
            if mode not in MINTED:
                problems.append(
                    f"{name}: writes {vertex!r}, whose identity is {mode}; it is "
                    "neither a root nor a member"
                )
                continue
            joins = [
                edge_id
                for edge_id in emitted
                if {edge_id[0], edge_id[1]} - {vertex} <= set(roots)
                and vertex in edge_id[:2]
                and edge_id[0] != edge_id[1]
            ]
            if len(joins) != 1:
                problems.append(
                    f"{name}: writes {vertex!r}, a {mode} type, which "
                    + (
                        "no edge joins to a root it defines"
                        if not joins
                        else f"several edges join to its roots ({joins})"
                    )
                    + "; a minted type is a member of one root"
                )
                continue
            source, target, _relation = via = joins[0]
            mark = MemberOf(
                type=target if source == vertex else source, via=EdgeRef.of(via)
            )
            if vertex in member_of and member_of[vertex] != mark:
                problems.append(
                    f"{name}: places {vertex!r} under {mark.type!r}, while "
                    f"{member_writer[vertex]!r} places it under "
                    f"{member_of[vertex].type!r}"
                )
                continue
            member_of[vertex] = mark
            member_writer[vertex] = name
        for vertex, props in roots.items():
            for prop in props:
                property_writers.setdefault((vertex, prop), []).append(name)
        for edge_id in emitted:
            edge_writers.setdefault(edge_id, []).append(name)
        plans.append((resource, roots, emitted))

    for (vertex, prop), writers in sorted(property_writers.items()):
        if len(writers) > 1:
            problems.append(f"property {vertex}.{prop} is written by {writers}")
    for edge_id, writers in sorted(edge_writers.items(), key=lambda kv: str(kv[0])):
        if len(writers) > 1:
            problems.append(f"edge {edge_id} is written by {writers}")

    members = given_members | {v: mark.type for v, mark in member_of.items()}
    vias = given_vias | {mark.via.edge_id for mark in member_of.values()}
    blocks: dict[str, ResourceAggregate] = {}
    for resource, roots, emitted in plans:
        name = resource.name
        chosen = choices.get(name) or AggregateChoices()
        owners = {
            entry.edge_id: entry.owner_property for entry in chosen.owner_properties
        }
        defines: list[AggregateRoot | AggregateEdgeRoot] = [
            AggregateRoot(type=vertex, properties=sorted(props))
            for vertex, props in sorted(roots.items())
        ]
        edges: list[AggregateEdge] = []
        if not roots:
            defines += [AggregateEdgeRoot(edge=EdgeRef.of(e)) for e in emitted]
        else:
            rows = {ref.edge_id for ref in chosen.edge_roots}
            for edge_id in sorted(rows - set(emitted), key=str):
                problems.append(
                    f"{name}: names {edge_id} an edge root, but writes no such edge"
                )
            for edge_id in sorted(rows & vias, key=str):
                problems.append(
                    f"{name}: names {edge_id} an edge root, but it is a via edge; "
                    "a member is reached through its root's part"
                )
            defines += [
                AggregateEdgeRoot(edge=EdgeRef.of(e)) for e in emitted if e in rows
            ]
            probe = ResourceAggregate(defines=defines)
            for source, target, relation in (e for e in emitted if e not in rows):
                entry = AggregateEdge(source=source, target=target, relation=relation)
                if probe.owner_side(entry, members) is None:
                    owner = owners.get(entry.edge_id)
                    if owner is None:
                        problems.append(
                            f"{name}: edge {entry.edge_id} touches no root it "
                            "defines; give the identity property that holds its "
                            "root's key as owner_property"
                        )
                    entry = entry.model_copy(update={"owner_property": owner})
                edges.append(entry)
        blocks[name] = ResourceAggregate(
            defines=defines,
            edges=edges,
            deleted=chosen.deleted,
            version=chosen.version,
        )
    return AggregateInference(blocks=blocks, member_of=member_of, problems=problems)


def compared_parts(block: ResourceAggregate) -> dict[str, object]:
    """The parts of *block* the ingestion model fixes, order aside (U3).

    Property groups, edge roots and member edges; ``deleted``, ``version`` and
    ``owner_property`` are the author's.
    """
    return {
        "property groups": {r.type: sorted(r.properties) for r in block.vertex_roots},
        "edge roots": sorted(str(r.edge_id) for r in block.edge_roots),
        "member edges": sorted(str(e.edge_id) for e in block.edges),
    }


def member_mark_drift(
    vertex_config: VertexConfig, inferred: Mapping[str, MemberOf]
) -> dict[str, tuple[MemberOf | None, MemberOf | None]]:
    """Each minted type whose member mark differs from *inferred*: ``(declared, implied)``.

    A container writer places the members of its roots, so a mark under a
    container root that no resource implies is the author's.
    """
    containers = container_root_types(vertex_config)
    drift: dict[str, tuple[MemberOf | None, MemberOf | None]] = {}
    for vertex in vertex_config.vertices:
        if vertex.identity_mode not in MINTED:
            continue
        have = vertex.member_of
        want = inferred.get(vertex.name)
        if want is None and have is not None and have.type in containers:
            continue
        if have != want:
            drift[vertex.name] = (have, want)
    return drift


def declared_choices(
    resources: Sequence[ResourceConfig],
) -> dict[str, AggregateChoices]:
    """The author's choices already held in *resources*' aggregate blocks."""
    out: dict[str, AggregateChoices] = {}
    for resource in resources:
        block = resource.aggregate
        if block is None:
            continue
        out[resource.name] = AggregateChoices(
            deleted=block.deleted,
            version=block.version,
            owner_properties=[e for e in block.edges if e.owner_property is not None],
            edge_roots=[r.edge for r in block.edge_roots] if block.vertex_roots else [],
        )
    return out


__all__ = [
    "MINTED",
    "AggregateInference",
    "compared_parts",
    "declared_choices",
    "infer_aggregates",
    "member_mark_drift",
]
