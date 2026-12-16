"""A manifest as slots: what each slot holds, and which slots that content names.

:mod:`.footprint` says which slots an op writes. This module says what is *in*
a slot, so that a write can be checked against what an op actually changed:
each part of a manifest is placed under the slot that owns it -- a property's
type under ``vertex/<v>/field/<f>/type``, a vertex's indexes (kept in the
database profile) under ``vertex/<v>/index``, an edge's properties under its
relation's ``field`` slot, as the footprints address them.

Content also *names* other slots: an edge names its endpoint types, an
identity or an index its key fields, a subproperty its parent edge, a declared
pair its relations' edges, a resource what its pipeline names, the bindings
the resources they wire. What a part names is what its fields read
(:func:`.references.reads`); this module only lays the parts out. Two layout
rules add names: every part of an edge names the edge's endpoints, and a
property of an edge names the edge; every part of the database profile names
the profile. Renaming or removing a named thing changes the content that
names it, though that content lies under another slot. A write therefore
accounts for a change to the slots it covers and to every slot whose content
names one of them (:func:`changes_outside`). That is the same rule the
three-way merge applies through reads: an op on an edge reads its endpoints,
so a rename of an endpoint on the other side is a conflict.

The block slots are coarse: the database profile apart from indexes, edge specs
and native inverses is one slot, the bindings one, each resource one.
"""

from __future__ import annotations

import json
from collections import defaultdict
from typing import Any, NamedTuple

from pydantic import BaseModel

from graflo.architecture.contract.manifest import GraphManifest

from .footprint import (
    INGESTION,
    PROFILE,
    PROPERTY,
    SPEC,
    Slot,
    covers,
    edge_property_slot,
    edge_slot,
    property_slot,
    relation_slot,
    resource_slot,
    vertex_slot,
)
from .references import Context, Kind, reads, references


class SlotContent(NamedTuple):
    """One slot's content in canonical JSON, and the slots that content names."""

    content: str
    names: frozenset[Slot]


def _dump(value: Any) -> Any:
    if hasattr(value, "to_minimal_canonical_dict"):
        return value.to_minimal_canonical_dict()
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json", exclude_defaults=True)
    return value


def _without(payload: dict[str, Any], *keys: str) -> dict[str, Any]:
    return {key: value for key, value in payload.items() if key not in keys}


def _other_fields(model: BaseModel, *excluded: str) -> set[str]:
    return set(type(model).model_fields) - set(excluded)


class _Projection:
    def __init__(self) -> None:
        self.parts: dict[Slot, list[Any]] = defaultdict(list)
        self.names: dict[Slot, set[Slot]] = defaultdict(set)

    def put(self, slot: Slot, content: Any, names: set[Slot] | None = None) -> None:
        self.parts[slot].append(content)
        self.names[slot] |= names or set()

    def result(self) -> dict[Slot, SlotContent]:
        return {
            slot: SlotContent(
                json.dumps(parts, sort_keys=True, default=str),
                frozenset(self.names[slot]),
            )
            for slot, parts in self.parts.items()
        }


#: The parts of a vertex kept under slots of their own.
_VERTEX_PARTS = (
    "properties",
    "identity",
    "hash_identity_properties",
    "identity_funnel",
    "assigned",
    "blank",
    "secondary_identities",
    "semantics",
    "description",
    "subclass_of",
)
_IDENTITY_PARTS = (
    "identity",
    "hash_identity_properties",
    "identity_funnel",
    "assigned",
    "blank",
)


def _project_vertices(out: _Projection, manifest: GraphManifest) -> None:
    assert manifest.graph_schema is not None
    vertex_config = manifest.graph_schema.core_schema.vertex_config
    ctx = Context(base=manifest)
    for vertex in vertex_config.vertices:
        slot = vertex_slot(vertex.name)

        def named(*fields: str, vertex: Any = vertex) -> set[Slot]:
            return reads(vertex, ctx, fields=fields)

        out.put(
            slot,
            _without(_dump(vertex), *_VERTEX_PARTS),
            named(*_other_fields(vertex, *_VERTEX_PARTS)),
        )
        if vertex.name in vertex_config.force_types:
            out.put(
                slot, {"force_types": _dump(vertex_config.force_types[vertex.name])}
            )
        out.put(
            (*slot, "identity"),
            {
                "identity": list(vertex.identity),
                "hash": list(vertex.hash_identity_properties),
                "funnel": _dump(vertex.identity_funnel),
                "assigned": vertex.assigned,
                "blank": vertex.blank,
            },
            named(*_IDENTITY_PARTS),
        )
        if vertex.secondary_identities:
            out.put(
                (*slot, "secondary"),
                [_dump(entry) for entry in vertex.secondary_identities],
                named("secondary_identities"),
            )
        if vertex.semantics is not None:
            out.put((*slot, "semantics"), _dump(vertex.semantics))
        if vertex.description is not None:
            out.put((*slot, "description"), vertex.description)
        if vertex.subclass_of:
            out.put(
                (*slot, "subclass_of"),
                [_dump(parent) for parent in vertex.subclass_of],
                named("subclass_of"),
            )
        for prop in vertex.properties:
            field = property_slot(vertex.name, prop.name)
            payload = _dump(prop)
            out.put(
                field,
                _without(payload, "type", "item_type", *_FIELD_PARTS),
                reads(
                    prop,
                    ctx.under(vertex.name),
                    fields=_other_fields(prop, "type", "item_type", *_FIELD_PARTS),
                ),
            )
            typed = {k: payload[k] for k in ("type", "item_type") if k in payload}
            if typed:
                out.put((*field, "type"), typed)
            for part in _FIELD_PARTS:
                if part in payload:
                    out.put((*field, part), payload[part])


#: The parts of a property kept under slots of their own, besides its type.
_FIELD_PARTS = ("semantics", "description")


#: The parts of an edge kept under slots of their own.
_EDGE_PARTS = ("properties", "directed", "semantics", "description", "subproperty_of")


def _project_edges(out: _Projection, manifest: GraphManifest) -> None:
    assert manifest.graph_schema is not None
    edge_config = manifest.graph_schema.core_schema.edge_config
    ctx = Context(base=manifest)
    for edge in edge_config.edges:
        slot = edge_slot(edge.source, edge.target, edge.relation)

        def named(*fields: str, edge: Any = edge) -> set[Slot]:
            # Every part of an edge names the edge's endpoints.
            return reads(edge, ctx, fields=("source", "target", *fields))

        fields = edge_property_slot(edge.source, edge.target, edge.relation)
        out.put(
            slot,
            _without(_dump(edge), *_EDGE_PARTS),
            named(*_other_fields(edge, *_EDGE_PARTS)),
        )
        out.put((*slot, "directed"), edge.directed, named())
        if edge.semantics is not None:
            out.put((*slot, "semantics"), _dump(edge.semantics), named())
        if edge.description is not None:
            out.put((*slot, "description"), edge.description, named())
        if edge.subproperty_of:
            out.put(
                (*slot, "subproperty_of"),
                [_dump(parent) for parent in edge.subproperty_of],
                named("subproperty_of"),
            )
        # A property of an edge lives under its relation's property slot, keyed
        # by the edge, and names the edge it belongs to.
        key = json.dumps([edge.source, edge.target, edge.relation])
        for prop in edge.properties:
            payload = _dump(prop)
            prop_names = named() | {slot} | reads(prop, ctx.under(None))
            out.put(
                (*fields, prop.name),
                {key: _without(payload, "type", "item_type", *_FIELD_PARTS)},
                prop_names,
            )
            typed = {k: payload[k] for k in ("type", "item_type") if k in payload}
            if typed:
                out.put((*fields, prop.name, "type"), {key: typed}, prop_names)
            # A part names its property, which a removal of it writes.
            part_names = prop_names | {(*fields, prop.name)}
            for part in _FIELD_PARTS:
                if part in payload:
                    out.put(
                        (*slot, PROPERTY, prop.name, part), payload[part], part_names
                    )

    # A declaration lasts while its relations have edges, so it names their
    # edges and endpoints; a pair also names its partner's side of itself.
    for pair in edge_config.inverses:
        payload = _dump(pair)
        for relation in (pair.relation, pair.inverse):
            out.put((*relation_slot(relation), "inverse"), payload, reads(pair, ctx))
    symmetric = {
        ref.name: ref.reads
        for ref in references(edge_config, ctx, fields=("symmetric",))
        if ref.kind is Kind.RELATION
    }
    for relation in edge_config.symmetric:
        out.put(
            (*relation_slot(relation), "inverse"),
            {"symmetric": relation},
            set(symmetric.get(relation, ())),
        )


#: The parts of the database profile kept under their elements' slots.
_PROFILE_PARTS = ("native_inverses", "vertex_indexes", "edge_specs")


def _project_profile(out: _Projection, manifest: GraphManifest) -> None:
    assert manifest.graph_schema is not None
    profile = manifest.graph_schema.db_profile
    ctx = Context(base=manifest)
    # Every part of the profile names the profile.
    whole = {PROFILE}
    native: dict[str, set[Slot]] = {}
    for ref in references(profile, ctx, fields=("native_inverses",)):
        native.setdefault(ref.name, set()).update(ref.reads)
    for relation in profile.native_inverses:
        out.put(
            (*relation_slot(relation), "native_inverse"),
            True,
            whole | native.get(relation, set()),
        )
    for vertex, indexes in profile.vertex_indexes.items():
        named: set[Slot] = set(whole)
        for index in indexes:
            named |= reads(index, ctx.under(vertex))
        out.put(
            (*vertex_slot(vertex), "index"), [_dump(index) for index in indexes], named
        )
    for spec in profile.edge_specs:
        edge = edge_slot(spec.source, spec.target, spec.relation)
        out.put((*edge, SPEC), _dump(spec), whole | reads(spec, ctx))
    rest = _other_fields(profile, *_PROFILE_PARTS)
    out.put(
        PROFILE,
        _without(_dump(profile), *_PROFILE_PARTS),
        reads(profile, ctx, fields=rest),
    )


def slot_contents(manifest: GraphManifest) -> dict[Slot, SlotContent]:
    """*manifest* as ``{slot: SlotContent}``, each part under the slot that owns it.

    Metadata (name, version) is left out, as the content hash leaves it out.
    """
    out = _Projection()
    ctx = Context(base=manifest)
    if manifest.graph_schema is not None:
        _project_vertices(out, manifest)
        _project_edges(out, manifest)
        _project_profile(out, manifest)
    if manifest.bindings is not None:
        out.put(("bindings",), _dump(manifest.bindings), reads(manifest.bindings, ctx))
    if manifest.ingestion_model is not None:
        for resource in manifest.ingestion_model.resources:
            out.put(resource_slot(resource.name), _dump(resource), reads(resource, ctx))
        # Absent when empty: a block exists exactly when it holds something,
        # so a block of resources alone says nothing they do not.
        if rest := _without(_dump(manifest.ingestion_model), "resources"):
            out.put(
                INGESTION,
                rest,
                reads(
                    manifest.ingestion_model,
                    ctx,
                    fields=_other_fields(manifest.ingestion_model, "resources"),
                ),
            )
    return out.result()


def changes_outside(
    writes: set[Slot],
    before: dict[Slot, SlotContent],
    after: dict[Slot, SlotContent],
) -> list[Slot]:
    """The changed slots that *writes* does not account for, sorted.

    A slot whose content differs between *before* and *after* is accounted for
    when a write covers it, or covers a slot its content names before or after.
    An empty result is write soundness: the op changed nothing it did not
    declare.
    """
    unaccounted: list[Slot] = []
    for slot in sorted(set(before) | set(after)):
        old, new = before.get(slot), after.get(slot)
        if (old and old.content) == (new and new.content):
            continue
        if any(covers(write, slot) for write in writes):
            continue
        named = (old.names if old else frozenset()) | (
            new.names if new else frozenset()
        )
        if any(covers(write, name) for write in writes for name in named):
            continue
        unaccounted.append(slot)
    return unaccounted


__all__ = ["SlotContent", "changes_outside", "slot_contents"]
