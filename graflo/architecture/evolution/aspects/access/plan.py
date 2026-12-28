"""Planning the access aspect: a reserved ``access_zones`` field on every type.

The lift is total: every vertex type and every edge of the manifest gains the
label, since a guarded read refuses a schema with a type that lacks it. Each
label has a merge mode: ``replace`` (an upsert sets the zones), the default, or
``union`` (an upsert keeps every zone stored and written), named per vertex
type or edge relation. A maintained manifest takes ``replace`` only: a root's
zones are the union of its writers' parts, and a vertex with no part takes its
edges' zones.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema.identity_only import (
    identity_only_edge,
    identity_only_vertex,
)
from graflo.architecture.schema.vertex import Property, PropertyMerge, PropertyType

from ...ops import ManifestOp
from ..base import LiftError
from ..join import join

#: The field the lift adds.
ACCESS_ZONES = "access_zones"


def zone_field(properties: Iterable[Property]) -> Property | None:
    """The ``access_zones`` among the *properties* of a type or edge, if it has them."""
    return next((f for f in properties if f.name == ACCESS_ZONES), None)


def access_property(merge: PropertyMerge = "replace") -> Property:
    """``access_zones``: a reserved list of zone ids, set by the writer's stamp."""
    return Property(
        name=ACCESS_ZONES,
        type=PropertyType.LIST,
        item_type=PropertyType.INT,
        reserved=True,
        merge=merge,
        description=(
            "Ids of the access zones this element is visible in; set by the "
            "writer from its stamp."
        ),
    )


def plan_access(
    manifest: GraphManifest,
    *,
    vertices: Mapping[str, PropertyMerge] | None = None,
    edges: Mapping[str, PropertyMerge] | None = None,
) -> list[ManifestOp]:
    """The ops that label every vertex type and edge with ``access_zones``.

    A type or edge named in neither map takes ``replace``, or keeps the merge
    mode of the label it already declares. A type that already declares the
    field keeps it when it is the same field; one declared with another type or
    merge mode is a contradiction
    (:func:`~graflo.architecture.evolution.aspects.join.join`).

    Args:
        manifest: the manifest to lift, already ``finish_init()``-ed.
        vertices: vertex type -> merge mode, for types that do not take
            ``replace``.
        edges: edge relation -> merge mode, for every edge of that relation;
            an edge with no relation always takes ``replace``.

    ``union`` is refused on a type that is not identity-only
    (:func:`~graflo.architecture.schema.identity_only.identity_only_vertex`):
    another field would be written last-writer-wins under a label every writer
    adds to.

    Raises:
        LiftError: no schema, a type or relation the manifest does not have,
            ``union`` on a type that is not identity-only or on a maintained
            manifest, or a field that contradicts the aspect's.
    """
    vertices = vertices or {}
    edges = edges or {}
    schema = manifest.graph_schema
    if schema is None:
        raise LiftError("cannot lift a manifest with no schema block")
    core = schema.core_schema
    declared_relations = {edge.relation for edge in core.edge_config.values()}
    unknown = sorted(set(vertices) - set(core.vertex_config.vertex_set)) + sorted(
        set(edges) - declared_relations
    )
    if unknown:
        raise LiftError(
            f"the lift names types or relations the manifest lacks: {unknown}"
        )
    named_union = sorted(
        name for name, merge in [*vertices.items(), *edges.items()] if merge == "union"
    )
    if manifest.maintained and named_union:
        raise LiftError(
            f"zones of {named_union} merge by union; a maintained manifest takes "
            "replace only, since a root's zones are the union of its writers' parts"
        )

    def merge_of(
        named: PropertyMerge | None, fields: Sequence[Property]
    ) -> PropertyMerge:
        if named is not None:
            return named
        present = zone_field(fields)
        return present.merge if present is not None else "replace"

    vertex_merge = {
        vertex.name: merge_of(vertices.get(vertex.name), vertex.properties)
        for vertex in core.vertex_config.vertices
    }
    ordered_edges = sorted(
        core.edge_config.values(), key=lambda e: tuple(map(str, e.edge_id))
    )
    edge_merge = {
        edge.edge_id: merge_of(
            edges.get(edge.relation) if edge.relation else None, edge.properties
        )
        for edge in ordered_edges
    }
    not_identity_only = [
        vertex.name
        for vertex in core.vertex_config.vertices
        if vertex_merge[vertex.name] == "union" and not identity_only_vertex(vertex)
    ] + [
        "-".join(str(part) for part in edge.edge_id)
        for edge in ordered_edges
        if edge_merge[edge.edge_id] == "union" and not identity_only_edge(edge)
    ]
    if not_identity_only:
        raise LiftError(
            "zones merge by union only on identity-only types (every other property "
            "part of, or derived from, a key); not identity-only: "
            f"{sorted(not_identity_only)}"
        )
    return join(
        core,
        vertex_properties={
            name: [access_property(vertex_merge[name])]
            for name in sorted(core.vertex_config.vertex_set)
        },
        edge_properties={
            edge.edge_id: [access_property(edge_merge[edge.edge_id])]
            for edge in ordered_edges
        },
    )


__all__ = ["ACCESS_ZONES", "access_property", "plan_access", "zone_field"]
