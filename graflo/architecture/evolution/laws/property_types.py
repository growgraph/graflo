"""The laws of the property_types ops: how each applies, what it writes and reads, how it is undone."""

from __future__ import annotations

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.vertex import Property, PropertyType

from .. import ops
from ..footprint import (
    PROPERTY,
    RelationAliases,
    Slot,
    _relation_members,
    edge_property_slot,
    property_slot,
    relation_slot,
    vertex_slot,
)
from ..ops import ChangePropertyTypesOp, PropertyTypeSpec
from ..physical import _assert_supported
from ..refusal_subjects import edge_subject, names, prop_subject
from . import register
from ._shared import _per_edge_reads, _relation_endpoints


def _change_property_types_writes(
    op: ops.ChangePropertyTypesOp, base: GraphManifest | None
) -> set[Slot]:
    slots: set[Slot] = set()
    for vertex, props in op.vertices.items():
        slots |= {(*property_slot(vertex, prop), "type") for prop in props}
    for relation, props in op.edges.items():
        slots |= {
            (*relation_slot(relation), PROPERTY, str(prop), "type") for prop in props
        }
    for entry in op.per_edge:
        slots |= {
            (*edge_property_slot(*entry.edge_id()), str(name), "type")
            for name in entry.properties
        }
    return slots


def _change_property_types_reads(
    op: ops.ChangePropertyTypesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    # A field that keys its vertex may not become a list.
    reads: set[Slot] = {(*vertex_slot(name), "identity") for name in op.vertices}
    for relation in op.edges:
        reads |= _relation_endpoints(base, relation, aliases)
        reads |= _relation_members(relation, aliases)
    reads |= _per_edge_reads(op.per_edge)
    return reads


def _retyped(field: Property, spec: PropertyTypeSpec) -> Property:
    return field.model_copy(update={"type": spec.type, "item_type": spec.item_type})


def apply_change_property_types(
    manifest: GraphManifest, op: ChangePropertyTypesOp
) -> None:
    """Set the logical type of existing vertex and edge properties."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "change_property_types requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    vertex_config = schema.core_schema.vertex_config
    unknown = sorted(set(op.vertices) - vertex_config.vertex_set)
    if unknown:
        raise OpRefusal(
            f"change_property_types: unknown vertices: {unknown}",
            check="unknown-vertex",
            subjects=names(unknown),
        )

    for vertex in vertex_config.vertices:
        changes = op.vertices.get(vertex.name)
        if not changes:
            continue
        declared = {field.name for field in vertex.properties}
        missing = sorted(set(changes) - declared)
        if missing:
            raise OpRefusal(
                f"change_property_types: vertex '{vertex.name}' does not declare {missing}",
                check="unknown-property",
                subjects=names(prop_subject(vertex.name, name) for name in missing),
            )
        identity_properties = set(vertex.identity) | set(
            vertex.hash_identity_properties
        )
        for field_name, spec in changes.items():
            if spec.type == PropertyType.LIST and field_name in identity_properties:
                raise OpRefusal(
                    f"change_property_types: vertex '{vertex.name}' property "
                    f"'{field_name}' participates in the identity and cannot become "
                    "a LIST",
                    check="identity-property",
                    subjects=(prop_subject(vertex.name, field_name),),
                )
        new_properties = []
        for field in vertex.properties:
            spec = changes.get(field.name)
            if spec is None:
                new_properties.append(field)
                continue
            retyped = _retyped(field, spec)
            _assert_supported(manifest, retyped, vertex.name)
            new_properties.append(retyped)
        vertex.properties = new_properties

    if op.edges or op.per_edge:
        relations = {
            edge.relation
            for edge in schema.core_schema.edge_config.edges
            if edge.relation
        }
        unknown_relations = sorted(set(op.edges) - relations)
        if unknown_relations:
            raise OpRefusal(
                f"change_property_types: unknown relations: {unknown_relations}",
                check="unknown-relation",
                subjects=names(unknown_relations),
            )

        # A relation can join several endpoint pairs, each declaring its own
        # properties: a field is retyped on every edge of the relation that
        # declares it, and refused only when none does.
        edges = schema.core_schema.edge_config.edges
        for relation, changes in op.edges.items():
            declared = {
                field.name
                for edge in edges
                if edge.relation == relation
                for field in edge.properties
            }
            missing = sorted(set(changes) - declared)
            if missing:
                raise OpRefusal(
                    f"change_property_types: edge '{relation}' does not declare {missing}",
                    check="unknown-property",
                    subjects=names(prop_subject(relation, name) for name in missing),
                )
        on_edge = {edge.edge_id: {f.name for f in edge.properties} for edge in edges}
        for entry in op.per_edge:
            if entry.edge_id() not in on_edge:
                raise OpRefusal(
                    f"change_property_types: unknown edge: {entry.edge_id()}",
                    check="unknown-edge",
                    subjects=(edge_subject(*entry.edge_id()),),
                )
            missing = sorted(set(entry.properties) - on_edge[entry.edge_id()])
            if missing:
                raise OpRefusal(
                    f"change_property_types: edge {entry.edge_id()} does not declare "
                    f"{missing}",
                    check="unknown-property",
                    subjects=names(
                        prop_subject(edge_subject(*entry.edge_id()), name)
                        for name in missing
                    ),
                )

        for edge in edges:
            changes = op.edge_changes_for(edge.edge_id)
            if not changes:
                continue
            declared = {field.name for field in edge.properties}
            identity_tokens = {token for key in edge.identities for token in key}
            for field_name, spec in changes.items():
                if field_name not in declared:
                    continue
                if spec.type == PropertyType.LIST and field_name in identity_tokens:
                    raise OpRefusal(
                        f"change_property_types: edge '{edge.relation}' property "
                        f"'{field_name}' participates in an identity key and "
                        "cannot become a LIST",
                        check="identity-property",
                        subjects=(
                            prop_subject(edge_subject(*edge.edge_id), field_name),
                        ),
                    )
            new_properties = []
            for field in edge.properties:
                spec = changes.get(field.name)
                if spec is None:
                    new_properties.append(field)
                    continue
                retyped = _retyped(field, spec)
                _assert_supported(manifest, retyped, edge_subject(*edge.edge_id))
                new_properties.append(retyped)
            edge.properties = new_properties

    schema.finish_init()


register(
    ops.ChangePropertyTypesOp,
    apply=apply_change_property_types,
    writes=_change_property_types_writes,
    reads=_change_property_types_reads,
    irreversible="the previous property type is not recoverable once overwritten",
    split=(
        ("vertices", "entries"),
        ("edges", "entries"),
        ("per_edge", "items"),
    ),
)
