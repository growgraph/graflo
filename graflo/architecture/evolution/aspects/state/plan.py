"""Planning the state aspect: validity intervals, observations, units, groundings.

A pure planner: it emits :data:`~graflo.architecture.evolution.ops.ManifestOp`
values and applies nothing. ``apply_evolution`` applies them, ``invert_ops``
undoes them, and the op list itself is the reviewable artifact -- an operator
reads what the lift proposes before any of it runs. That is the whole argument
for expressing this as Operations rather than as a bespoke transform: a
transform is a black box that either did the right thing or did not.

**What a lift does not do.** It changes the *contract*, not the data flow. A
lifted manifest declares ``<Type>State``, but no resource populates it, so a
manifest that carries an ``ingestion_model`` will still report the profile's
"provenance materialised at ingest" finding afterwards -- correctly.
Scaffolding the pipelines needs resource-level ops and a statement of which
resource feeds which type, and is deliberately out of scope here. This is the
misreading the next reader will have, so it is also in the CLI help.
"""

from __future__ import annotations

from typing import Any

from pydantic import Field as PydanticField

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.semantics import PropertySemantics, Semantics
from graflo.architecture.schema.vertex import Property, PropertyType, Vertex

from ...ops import (
    ManifestOp,
    PropertySemanticsTarget,
    RemoveVertexPropertiesOp,
    ReplaceIdentityOp,
    SetEdgeDirectedOp,
    SetEdgeSemanticsOp,
    SetPropertySemanticsOp,
    SetVertexSemanticsOp,
)
from ..base import LiftError
from ..join import join
from ..spec import LiftSpec
from . import vocabulary as vocab


class StatePlan(ConfigBaseModel):
    """What the state aspect planned, in the two halves a composed lift needs apart.

    Attributes:
        ops: The additive ops, in application order: grounding first, then
            structure, then the scaffolding.
        scaffolded: Names of the ``<Type>State`` and ``<Type>Observation``
            types the ops add, for an aspect that attaches to them.
        retire: The destructive half, to be applied last.
    """

    ops: list[ManifestOp] = PydanticField(default_factory=list)
    scaffolded: list[str] = PydanticField(default_factory=list)
    retire: list[ManifestOp] = PydanticField(default_factory=list)


def _semantics(grounding: Any) -> Semantics:
    return Semantics(
        iri=grounding.iri,
        exact_match=list(grounding.exact_match),
        synonyms=list(grounding.synonyms),
    )


def _key_properties(vertex: Vertex) -> list[Property]:
    """The properties that identify *vertex*, as fields a scaffold can carry."""
    names = list(vertex.identity or vertex.hash_identity_properties or [])
    by_name = {field.name: field for field in vertex.properties}
    return [by_name[name] for name in names if name in by_name]


def plan_state(
    manifest: GraphManifest,
    spec: LiftSpec,
    *,
    authored: dict[str, Any] | None = None,
) -> StatePlan:
    """The ops that lift *manifest* into one that tracks state and measurements.

    Args:
        manifest: the manifest to lift, already ``finish_init()``-ed.
        spec: the semantic declarations the planner cannot infer.
        authored: the manifest as written, when available. Only an authored
            document distinguishes "this vertex declared no identity" from
            "this vertex declared every property as its identity", so without
            it the planner cannot detect the fallback and does not try.

    Returns:
        The additive ops, the scaffolded type names, and the removals kept
        apart so they can run last. Ordering matters -- a property is moved
        onto its ``State`` before it is removed from the entity.

    Raises:
        LiftError: a declaration the planner needs is missing, or a name it
            would mint is already taken.
    """
    schema = manifest.graph_schema
    if schema is None:
        raise LiftError(
            "cannot lift a manifest with no schema block: there are no types to "
            "ground and nothing to attach state to"
        )

    core = schema.core_schema
    vertex_config = core.vertex_config
    existing = set(vertex_config.vertex_set)
    by_name = {vertex.name: vertex for vertex in vertex_config.vertices}

    unknown = sorted(
        (set(spec.grounding) | set(spec.stateful) | set(spec.observed)) - existing
    )
    if unknown:
        raise LiftError(f"spec names types the manifest does not have: {unknown}")

    ops: list[ManifestOp] = []
    ops += _identity_ops(spec, vertex_config, authored)
    ops += _grounding_ops(spec, core)
    ops += _directionality_ops(core)
    ops += _unit_ops(spec, by_name)
    scaffold_ops, scaffolded = _scaffold_ops(spec, by_name, core)
    ops += scaffold_ops
    return StatePlan(ops=ops, scaffolded=scaffolded, retire=_retire_ops(spec, by_name))


# --- declared identity ------------------------------------------------------


def _identity_ops(
    spec: LiftSpec, vertex_config: Any, authored: dict[str, Any] | None
) -> list[ManifestOp]:
    """Pin an identity for any type that only has one by fallback.

    Only detectable from the authored document: ``VertexConfig`` fills an unset
    identity from every property, so by the time there is a model the fallback
    and a deliberate all-properties key are the same thing. Without *authored*
    the planner stays quiet rather than pinning identities nobody asked it to.
    """
    if not spec.identity:
        if authored is None:
            return []
        fallbacks = sorted(_identity_fallbacks(authored))
        if fallbacks:
            raise LiftError(
                f"these types declare no identity and fall back to "
                f"identity_from_all_properties: {fallbacks}. Declare one per type "
                "under `identity:` in the spec -- keying a type on every property "
                "it happens to carry is not an identity the lift can adopt for you"
            )
        return []

    replacements = {
        name: {
            "to": {"mode": "natural", "identity": fields},
            # The old "identity" was the all-properties fallback, so
            # there is nothing worth demoting to a lookup key.
            "retire": "keep",
        }
        for name, fields in sorted(spec.identity.items())
        # Already declared: a second lift leaves it as it is.
        if list(vertex_config[name].identity) != list(fields)
    }
    return [ReplaceIdentityOp(replacements=replacements)] if replacements else []


def _identity_fallbacks(authored: dict[str, Any]) -> set[str]:
    """Vertex names in *authored* that declare no identity of any kind."""
    schema = authored.get("schema") or authored.get("graph_schema") or {}
    core = schema.get("core_schema") or schema.get("graph") or {}
    blocks = (core.get("vertex_config") or {}).get("vertices") or []
    keys = (
        "identity",
        "blank",
        "assigned",
        "hash_identity_properties",
        "identity_funnel",
    )
    return {
        block["name"]
        for block in blocks
        if isinstance(block, dict)
        and "name" in block
        and not any(block.get(key) for key in keys)
    }


# --- grounded types ---------------------------------------------------------


def _grounding_ops(spec: LiftSpec, core: Any) -> list[ManifestOp]:
    ops: list[ManifestOp] = []
    if spec.grounding:
        ops.append(
            SetVertexSemanticsOp(
                semantics={
                    name: _semantics(grounding)
                    for name, grounding in sorted(spec.grounding.items())
                }
            )
        )
    # One op per distinct grounding: the payload carries a single value for the
    # whole selection, so grouping unlike edges would flatten them.
    for entry in spec.edge_grounding:
        ops.append(
            SetEdgeSemanticsOp(
                edges=[
                    {
                        "source": entry.source,
                        "target": entry.target,
                        "relation": entry.relation,
                    }
                ],
                semantics=_semantics(entry),
            )
        )
    return ops


# --- declared directionality ------------------------------------------------


def _directionality_ops(core: Any) -> list[ManifestOp]:
    """Restate ``directed`` on every edge, so the writer can emit it explicitly.

    The op is a no-op against the model -- the value it sets is the value that is
    already there. It exists so the *change set* records the decision, which is
    what a replay of this lift needs in order to mean the same thing.
    """
    edges = list(core.edge_config.edges)
    if not edges:
        return []
    ops: list[ManifestOp] = []
    for value in (True, False):
        selected = [
            {"source": e.source, "target": e.target, "relation": e.relation}
            for e in edges
            if bool(e.directed) is value
        ]
        if selected:
            ops.append(SetEdgeDirectedOp(edges=selected, directed=value))
    return ops


# --- declared units ---------------------------------------------------------


def _unit_ops(spec: LiftSpec, by_name: dict[str, Vertex]) -> list[ManifestOp]:
    targets: list[PropertySemanticsTarget] = []
    missing: list[str] = []
    for address, unit in sorted(spec.measured.items()):
        vertex_name, field_name = address.split(".", 1)
        vertex = by_name.get(vertex_name)
        if vertex is None or field_name not in {f.name for f in vertex.properties}:
            missing.append(address)
            continue
        existing = next(f for f in vertex.properties if f.name == field_name).semantics
        targets.append(
            PropertySemanticsTarget(
                vertex=vertex_name,
                property=field_name,
                # Preserve any grounding already on the property: a unit is an
                # addition to what a field means, not a replacement for it.
                semantics=(
                    existing.model_copy(update={"unit": unit}, deep=True)
                    if existing
                    else PropertySemantics(unit=unit)
                ),
            )
        )
    if missing:
        raise LiftError(f"`measured` names properties that do not exist: {missing}")
    return [SetPropertySemanticsOp(targets=targets)] if targets else []


# --- temporal validity, and the attachment points -----------------------------


def _scaffold_ops(
    spec: LiftSpec, by_name: dict[str, Vertex], core: Any
) -> tuple[list[ManifestOp], list[str]]:
    """``<Type>State`` / ``<Type>Observation`` types and the edges tying them back.

    Joined with what the manifest has (:func:`~..join.join`), so a scaffold it
    already declares is kept and completed, and a second lift adds nothing.
    """
    vertices: list[Vertex] = []
    edges: list[Edge] = []

    for subject in sorted(spec.stateful):
        vertex = by_name[subject]
        key_properties = _key_properties(vertex)
        if not key_properties:
            raise LiftError(
                f"{subject!r} has no identity properties, so its state rows would have "
                "nothing to point back to"
            )
        name = vocab.state_type_name(subject)
        names = spec.stateful[subject]
        relations = _single_relations(subject, names, core)
        moved = _moved_properties(
            subject,
            [n for n in names if n not in relations],
            vertex,
            key_properties,
            by_name.get(name),
        ) + [
            Property(name=relation, type=PropertyType.STRING) for relation in relations
        ]
        vertices.append(vocab.state_vertex(subject, key_properties, moved))
        edges.append(vocab.specialization_edge(subject))

    for subject in sorted(spec.observed):
        vertex = by_name[subject]
        key_properties = _key_properties(vertex)
        if not key_properties:
            raise LiftError(
                f"{subject!r} has no identity properties, so its observations would "
                "have nothing to point back to"
            )
        vertices.append(vocab.observation_vertex(subject, key_properties))
        edges.append(vocab.feature_of_interest_edge(subject))

    return join(core, vertices=vertices, edges=edges), [v.name for v in vertices]


def _single_relations(subject: str, names: list[str], core: Any) -> list[str]:
    """The names in *names* that are relations from *subject*, in order.

    A relation's history is the target it held over each interval, so only a
    single-valued one (``merge: replace``) has one to keep. Its state column
    holds the target's key; the edge stays on the entity as the current value.
    """
    edges = {
        edge.relation: edge
        for edge in core.edge_config.edges
        if edge.source == subject and edge.relation
    }
    relations = [name for name in names if name in edges]
    many = sorted(name for name in relations if edges[name].merge != "replace")
    if many:
        raise LiftError(
            f"{subject!r}: relations {many} hold many targets (merge 'union'), so "
            "they have no single value to keep history of; declare merge 'replace'"
        )
    return relations


def _moved_properties(
    subject: str,
    names: list[str],
    vertex: Vertex,
    key_properties: list[Property],
    state: Vertex | None,
) -> list[Property]:
    """The fields *names* moves to *state*: from the entity, or already moved.

    A field gone from the entity and present on its ``State`` was moved by an
    earlier lift.
    """
    on_entity = {field.name: field for field in vertex.properties}
    on_state = {field.name: field for field in state.properties} if state else {}
    unknown = sorted(set(names) - set(on_entity) - set(on_state))
    if unknown:
        raise LiftError(f"{subject!r} has no properties {unknown}")
    key_names = {field.name for field in key_properties}
    keyed = sorted(set(names) & key_names)
    if keyed:
        raise LiftError(
            f"{subject!r}: {keyed} identify the type, so they cannot also be facts "
            "that change over time -- an identity that changes is not an identity"
        )
    return [on_entity.get(name) or on_state[name] for name in names]


# --- the destructive half, emitted last -------------------------------------


def _retire_ops(spec: LiftSpec, by_name: dict[str, Vertex]) -> list[ManifestOp]:
    """Remove the moved properties from the entities they no longer belong on.

    Last, and separable: everything before this is additive, so a caller who
    wants the scaffolding without the surgery sets ``retire: keep`` and the op
    list simply ends earlier. A field already gone is not removed again.
    """
    if spec.retire == "keep":
        return []
    removals = {
        subject: kept
        for subject, names in sorted(spec.stateful.items())
        if (kept := [n for n in names if n in by_name[subject].property_names])
    }
    return [RemoveVertexPropertiesOp(removals=removals)] if removals else []


__all__ = ["StatePlan", "plan_state"]
