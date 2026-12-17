"""Record sync ownership: which resource's records replace which elements.

A resource that declares ``sync`` **owns** one vertex type, a set of edges and,
optionally, child vertex types. In sync mode, re-ingesting one of its records
replaces that record's vertex properties, deletes and recreates its children,
and deletes and recreates the edges it owns. A record whose ``deleted`` field is
true is a tombstone: its vertex, children and owned edges are deleted. A child belongs to the owner its
``via`` edge links it to. Each owned edge belongs to one owner record, its
**owner key**: the source endpoint when the resource owns the source type, else
the target endpoint when it owns the target type, else the child endpoint (the
edge then belongs to that child's owner), else the value of the edge's
``owner_property``.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, ClassVar, Literal, NamedTuple

from pydantic import Field as PydanticField

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.graph_types import EdgeId

if TYPE_CHECKING:
    from graflo.architecture.contract.ingestion.resource import ResourceConfig
    from graflo.architecture.schema import CoreSchema

#: Where an owned edge's owner key is read: an endpoint, or ``owner_property``.
OwnerSide = Literal["source", "target", "property"]


class OwnedEdge(NamedTuple):
    """How one declared edge is owned: by which vertex type, read from where."""

    owner: str
    side: OwnerSide
    owner_property: str | None
    child: str | None = None
    """The child type at ``side``: the edge belongs to that child's owner."""
    via: Literal["source", "target"] | None = None
    """For the edge a child is owned through: the endpoint that is the child."""


class SyncEdge(ConfigBaseModel):
    """An edge a resource's records own."""

    RENAMED: ClassVar[Mapping[str, str]] = MappingProxyType(
        {"owner_field": "owner_property"}
    )

    source: str = PydanticField(..., description="Edge source vertex type.")
    target: str = PydanticField(..., description="Edge target vertex type.")
    relation: str | None = PydanticField(default=None, description="Edge relation.")
    owner_property: str | None = PydanticField(
        default=None,
        description=(
            "Edge identity property holding the owner key, for an edge whose "
            "endpoints are neither of the owned type."
        ),
    )

    @property
    def edge_id(self) -> EdgeId:
        return self.source, self.target, self.relation


class SyncVertex(ConfigBaseModel):
    """A vertex type a resource's records own whole: each one belongs to one record."""

    type: str = PydanticField(..., description="The child vertex type.")
    via: SyncEdge = PydanticField(
        ...,
        description=(
            "The owned edge between the child type and the owned type; a child "
            "belongs to the owner it links."
        ),
    )


class ResourceSync(ConfigBaseModel):
    """What a resource's records replace when re-ingested in sync mode."""

    owns: str = PydanticField(
        ..., description="Vertex type whose properties the resource's records replace."
    )
    edges: list[SyncEdge] = PydanticField(
        default_factory=list,
        description="Edges the resource's records replace, each owned by one record.",
    )
    vertices: list[SyncVertex] = PydanticField(
        default_factory=list,
        description=(
            "Child vertex types the resource's records replace: a changed record's "
            "children are deleted, with their edges, and created again."
        ),
    )
    deleted: str | None = PydanticField(
        default=None,
        description=(
            "Record field marking a tombstone: a record where it is true deletes "
            "the owned vertex it yields, its children and its owned edges, and "
            "writes nothing else."
        ),
    )

    @property
    def children(self) -> set[str]:
        return {v.type for v in self.vertices}

    def owner_side(self, edge: SyncEdge) -> OwnerSide:
        """Where *edge*'s owner key is read; the source wins when both endpoints qualify."""
        for owners in ({self.owns}, self.children):
            if edge.source in owners:
                return "source"
            if edge.target in owners:
                return "target"
        return "property"

    def owned(self, edge: SyncEdge) -> OwnedEdge:
        """How *edge* is owned."""
        side = self.owner_side(edge)
        endpoint = {"source": edge.source, "target": edge.target}.get(side)
        child = endpoint if endpoint is not None and endpoint != self.owns else None
        via: Literal["source", "target"] | None = None
        for vertex in self.vertices:
            if vertex.via.edge_id == edge.edge_id:
                via = "source" if edge.source == vertex.type else "target"
        return OwnedEdge(self.owns, side, edge.owner_property, child, via)


def owned_edges(resources: Iterable[ResourceConfig]) -> dict[EdgeId, OwnedEdge]:
    """Every edge the *resources* own, by its declared id."""
    return {
        entry.edge_id: resource.sync.owned(entry)
        for resource in resources
        if resource.sync is not None
        for entry in resource.sync.edges
    }


def owned_types(resources: Iterable[ResourceConfig]) -> set[str]:
    """Every vertex type the *resources* own."""
    return {r.sync.owns for r in resources if r.sync is not None}


def owned_children(resources: Iterable[ResourceConfig]) -> dict[str, list[SyncVertex]]:
    """Each owned vertex type with a child, mapped to its children."""
    return {
        r.sync.owns: list(r.sync.vertices)
        for r in resources
        if r.sync is not None and r.sync.vertices
    }


def sync_errors(
    resources: Sequence[ResourceConfig],
    produced: Mapping[str, set[str]],
    core_schema: CoreSchema,
) -> list[str]:
    """Why the resources' ``sync`` blocks cannot be honoured; empty when they can.

    Args:
        resources: Every resource of the ingestion model.
        produced: The vertex types each resource can produce, by resource name.
        core_schema: The schema the blocks refer to.
    """
    from graflo.architecture.contract.ingestion.emits import may_emit, step_may_write
    from graflo.architecture.contract.ingestion.steps.ref import iter_edge_steps

    errors: list[str] = []
    owners: dict[str, str] = {}
    edge_owners: dict[EdgeId, str] = {}
    vertices = core_schema.vertex_config.vertex_set
    declared = dict(core_schema.edge_config.items())
    for resource in resources:
        sync = resource.sync
        if sync is None:
            continue
        name = resource.name
        if sync.owns not in vertices:
            errors.append(
                f"{name}: owns {sync.owns!r}, which the schema does not declare"
            )
        elif sync.owns not in produced[name]:
            errors.append(f"{name}: owns {sync.owns!r}, which it does not produce")
        if sync.owns in owners:
            errors.append(
                f"{name}: owns {sync.owns!r}, already owned by {owners[sync.owns]!r}"
            )
        owners.setdefault(sync.owns, name)
        if sync.deleted is not None and sync.owns in vertices:
            config = core_schema.vertex_config
            if (
                config.is_hash_identity(sync.owns)
                or config.is_blank(sync.owns)
                or config.is_assigned(sync.owns)
            ):
                # A tombstone carries no content to mint the identity from.
                errors.append(
                    f"{name}: deleted needs {sync.owns!r} keyed by properties a "
                    "record carries; its identity is minted"
                )
        for entry in sync.edges:
            edge_id = entry.edge_id
            if edge_id in edge_owners:
                errors.append(
                    f"{name}: owns edge {edge_id}, already owned by "
                    f"{edge_owners[edge_id]!r}"
                )
                continue
            edge_owners[edge_id] = name
            edge = declared.get(edge_id)
            if edge is None:
                errors.append(
                    f"{name}: owns edge {edge_id}, which the schema does not declare"
                )
                continue
            if not may_emit(resource, edge_id, produced[name]):
                errors.append(f"{name}: owns edge {edge_id}, which it does not write")
            if any(
                view.relation_is_data_driven and step_may_write(view, edge_id)
                for view in iter_edge_steps(resource.pipeline)
            ):
                # Its owned edges are deleted by type, which must be known here.
                errors.append(
                    f"{name}: owns edge {edge_id}, whose relation a step reads "
                    "from the data"
                )
            side = sync.owner_side(entry)
            identity = edge.identities[0] if edge.identities else []
            if side != "property":
                if entry.owner_property is not None:
                    errors.append(
                        f"{name}: edge {edge_id} is owned by its {side}; "
                        "it takes no owner_property"
                    )
            elif entry.owner_property is None:
                errors.append(
                    f"{name}: edge {edge_id} touches no {sync.owns!r}; name the "
                    "identity property that holds its owner as owner_property"
                )
            elif entry.owner_property in ("source", "target", "relation") or (
                entry.owner_property not in identity
            ):
                errors.append(
                    f"{name}: owner_property {entry.owner_property!r} of edge {edge_id} "
                    f"is not an identity property of the edge ({identity})"
                )
            elif (
                sync.owns in vertices
                and len(core_schema.vertex_config.identity_properties(sync.owns)) != 1
            ):
                # The field holds one value, so it names an owner by one field.
                errors.append(
                    f"{name}: edge {edge_id} names its owner by owner_property, which "
                    f"needs {sync.owns!r} to have a single identity property"
                )
    children: dict[str, str] = {}
    for resource in resources:
        sync = resource.sync
        if sync is None:
            continue
        name = resource.name
        own_edges = {entry.edge_id for entry in sync.edges}
        for child in sync.vertices:
            if child.type in children:
                errors.append(
                    f"{name}: owns vertices {child.type!r}, already owned by "
                    f"{children[child.type]!r}"
                )
                continue
            children[child.type] = name
            if child.type not in vertices:
                errors.append(
                    f"{name}: owns vertices {child.type!r}, which the schema does "
                    "not declare"
                )
            elif child.type not in produced[name]:
                errors.append(
                    f"{name}: owns vertices {child.type!r}, which it does not produce"
                )
            if child.type in owners:
                errors.append(
                    f"{name}: owns vertices {child.type!r}, which {owners[child.type]!r} "
                    "owns as its record type"
                )
            via = child.via
            if {via.source, via.target} != {child.type, sync.owns}:
                errors.append(
                    f"{name}: child {child.type!r} is owned via edge {via.edge_id}, "
                    f"which does not join {child.type!r} to {sync.owns!r}"
                )
            elif via.edge_id not in own_edges:
                errors.append(
                    f"{name}: child {child.type!r} is owned via edge {via.edge_id}, "
                    "which the block does not own"
                )
    for child, owner in sorted(children.items()):
        others = [
            resource.name
            for resource in resources
            if resource.name != owner and child in produced[resource.name]
        ]
        if others:
            errors.append(
                f"vertices {child!r} are owned by {owner!r} but also written by {others}"
            )
    for edge_id in declared:
        source, target, _ = edge_id
        for end in (source, target):
            if end in children and edge_owners.get(edge_id) != children[end]:
                # Deleting a child deletes its edges: each must be its owner's.
                errors.append(
                    f"edge {edge_id} touches {end!r}, owned by {children[end]!r}, "
                    "whose sync block does not own the edge"
                )
                break
    for edge_id, owner in edge_owners.items():
        others = [
            resource.name
            for resource in resources
            if resource.name != owner
            and may_emit(resource, edge_id, produced[resource.name])
        ]
        if others:
            errors.append(
                f"edge {edge_id} is owned by {owner!r} but also written by {others}"
            )
    return errors
