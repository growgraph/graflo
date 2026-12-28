"""Derive a contract change set from two manifests.

Before this, nothing produced :data:`~graflo.architecture.evolution.ops.ManifestOp`
values: every op in the codebase was hand-built. ``SchemaDiff`` (``migrate``)
produces *description records* on a different plane — it reports what changed
but emits nothing that can be applied — and it only ever looks at ``Schema``,
never at ``ingestion_model`` or ``bindings``.

:func:`diff_manifests` closes that gap for the mechanically derivable ops, and
is explicit about the rest. Its contract is the **replay invariant**::

    ops, warnings = diff_manifests(base, target)
    manifest_hash(apply_evolution(base, ops)) == manifest_hash(target)

Where that does not hold, :func:`diff_manifests_verified` reports the residual
rather than claiming success. Silence about an incomplete diff is the one
failure mode a change-set generator must not have — it produces a revision that
looks applied and is not.

Renames are ambiguous by construction: a dropped ``mail`` plus an added
``email`` is indistinguishable from a rename. Pass :class:`RenameHints` when the
intent is known; otherwise the pair is emitted as a drop and an add.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from typing import Any

from pydantic import Field as PydanticField
from pydantic import model_validator

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.ingestion.resource import ResourceConfig
from graflo.architecture.contract.ingestion.steps.ref import (
    EdgeStepRef,
    iter_edge_steps,
    with_emit_inverse,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import EdgeId, EdgePhysicalKey, Index
from graflo.architecture.schema.database_features import (
    DatabaseProfile,
    EdgePhysicalSpec,
)
from graflo.architecture.schema.edge import Edge, SuperProperty
from graflo.architecture.schema.edge_ref import EdgeRef
from graflo.architecture.schema.vertex import Property, SuperClass, Vertex

from .canonicalize import canonical_payload
from .identity import SYNTHETIC_ID_FIELD
from .ops import (
    AddEdgeIndexesOp,
    AddEdgePropertiesOp,
    AddEdgesOp,
    AddResourcesOp,
    AddResourceTransformsOp,
    AddSecondaryIdentitiesOp,
    AddVertexIndexesOp,
    AddVertexPropertiesOp,
    AddVerticesOp,
    ChangePropertyTypesOp,
    DeclareEdgeInversesOp,
    EdgeDescriptionTarget,
    EdgeIdentitiesEntry,
    EdgeIndexEntry,
    EdgeMarks,
    EdgePropertyAdditions,
    EdgePropertyDescriptionTarget,
    EdgePropertyRemovals,
    EdgePropertySemanticsTarget,
    EdgePropertyTypes,
    EdgeSubpropertyTarget,
    ManifestOp,
    PropertyDescriptionTarget,
    PropertySemanticsTarget,
    RemoveEdgeIndexesOp,
    RemoveEdgePropertiesOp,
    RemoveEdgesOp,
    RemoveResourcesOp,
    RemoveSecondaryIdentitiesOp,
    RemoveVertexIndexesOp,
    RemoveVertexPropertiesOp,
    RemoveVerticesOp,
    RenameEdgePropertiesOp,
    RenameRelationsOp,
    RenameResourcesOp,
    RenameVertexPropertiesOp,
    RenameVerticesOp,
    ReorderResourcesOp,
    ReplaceEdgeIdentitiesOp,
    ReplaceIdentityOp,
    ReplaceResourcesOp,
    RetractEdgeInversesOp,
    SetBindingsOp,
    SetContainerWritersOp,
    SetDbProfileOp,
    SetEdgeDescriptionsOp,
    SetEdgeDirectedOp,
    SetEdgeSemanticsOp,
    SetEdgeSubpropertyOfOp,
    SetInverseEmissionOp,
    SetMaintainedOp,
    SetNativeInversesOp,
    SetPropertyDescriptionsOp,
    SetPropertySemanticsOp,
    SetResourceAggregatesOp,
    SetTypeMarksOp,
    SetVertexDescriptionsOp,
    SetVertexSemanticsOp,
    SetVertexSubclassOfOp,
    VertexMarks,
    validate_rename_map_is_injective,
    validate_rename_map_moves,
)
from .pipeline_fold import revised
from .rewrite import rename_secondary_selectors_in_pipeline

logger = logging.getLogger(__name__)


class RenameHints(ConfigBaseModel):
    """Renames the differ cannot infer, supplied by the caller.

    A drop plus an add is structurally identical to a rename. Guessing would
    turn a data-preserving rename into a destructive drop (or the reverse), so
    the differ never guesses.
    """

    vertices: dict[str, str] = PydanticField(
        default_factory=dict, description="``{old_vertex_name: new_vertex_name}``."
    )
    relations: dict[str, str] = PydanticField(
        default_factory=dict, description="``{old_relation: new_relation}``."
    )
    resources: dict[str, str] = PydanticField(
        default_factory=dict, description="``{old_resource: new_resource}``."
    )
    vertex_properties: dict[str, dict[str, str]] = PydanticField(
        default_factory=dict,
        description="``{vertex_name: {old_property: new_property}}``.",
    )
    edge_properties: dict[str, dict[str, str]] = PydanticField(
        default_factory=dict,
        description="``{relation: {old_property: new_property}}``.",
    )

    @model_validator(mode="after")
    def _reject_collapsing_maps(self) -> RenameHints:
        """Reject hints that would collapse two names onto one, or keep one.

        The hints are handed to the rename ops verbatim, and the differ itself keys
        by the renamed name (``hints.vertices.get(name, name)``), so a collapsing
        hint corrupts the *diff* before any op is applied.
        """
        for kind, renames in (
            ("vertices", self.vertices),
            ("relations", self.relations),
            ("resources", self.resources),
            *(
                (f"vertex_properties[{owner!r}]", fields)
                for owner, fields in self.vertex_properties.items()
            ),
            *(
                (f"edge_properties[{owner!r}]", fields)
                for owner, fields in self.edge_properties.items()
            ),
        ):
            validate_rename_map_moves(renames, kind=f"rename hint: {kind}")
        validate_rename_map_is_injective(
            self.vertices,
            kind="rename hint: vertices",
            merge_hint="MergeVerticesOp(sources=[...], into=...)",
        )
        validate_rename_map_is_injective(
            self.relations,
            kind="rename hint: relations",
            merge_hint="MergeEdgesOp(sources=[...], into=...)",
        )
        validate_rename_map_is_injective(
            self.resources,
            kind="rename hint: resources",
            merge_hint="MergeManifestsOp renames.<side>.resources",
        )
        for vertex_name, field_renames in self.vertex_properties.items():
            validate_rename_map_is_injective(
                field_renames,
                kind=f"rename hint: vertex_properties[{vertex_name!r}]",
                merge_hint="RemoveVertexPropertiesOp to drop the redundant field first",
            )
        for relation, field_renames in self.edge_properties.items():
            validate_rename_map_is_injective(
                field_renames,
                kind=f"rename hint: edge_properties[{relation!r}]",
                merge_hint="RemoveEdgePropertiesOp to drop the redundant field first",
            )
        return self

    def to_ops(self) -> list[ManifestOp]:
        """The rename ops these hints stand for, in the order a diff emits them."""
        ops: list[ManifestOp] = []
        if self.vertices:
            ops.append(RenameVerticesOp(renames=dict(self.vertices)))
        if self.relations:
            ops.append(RenameRelationsOp(renames=dict(self.relations)))
        if self.resources:
            ops.append(RenameResourcesOp(renames=dict(self.resources)))
        if self.vertex_properties:
            ops.append(
                RenameVertexPropertiesOp(
                    renames={k: dict(v) for k, v in self.vertex_properties.items()}
                )
            )
        if self.edge_properties:
            ops.append(
                RenameEdgePropertiesOp(
                    renames={k: dict(v) for k, v in self.edge_properties.items()}
                )
            )
        return ops

    @classmethod
    def from_ops(cls, ops: list[ManifestOp], *, base: GraphManifest) -> RenameHints:
        """The renames *ops* perform on *base*, as hints for diffing it.

        Renames chain (``A → B`` then ``B → C`` is ``A → C``), and a property
        rename follows its owner's later renames. A name *base* does not have is
        left out: renaming an element the ops themselves added is part of that
        addition, not a rename of anything in *base*.
        """
        vertices: dict[str, str] = {}
        relations: dict[str, str] = {}
        resources: dict[str, str] = {}
        vertex_properties: dict[str, dict[str, str]] = {}
        edge_properties: dict[str, dict[str, str]] = {}
        for op in ops:
            if isinstance(op, RenameVerticesOp):
                vertices = _chain_renames(vertices, op.renames)
                vertex_properties = {
                    op.renames.get(owner, owner): fields
                    for owner, fields in vertex_properties.items()
                }
            elif isinstance(op, RenameRelationsOp):
                relations = _chain_renames(relations, op.renames)
                edge_properties = {
                    op.renames.get(owner, owner): fields
                    for owner, fields in edge_properties.items()
                }
            elif isinstance(op, RenameResourcesOp):
                resources = _chain_renames(resources, op.renames)
            elif isinstance(op, RenameVertexPropertiesOp):
                for owner, renames in op.renames.items():
                    vertex_properties[owner] = _chain_renames(
                        vertex_properties.get(owner, {}), renames
                    )
            elif isinstance(op, RenameEdgePropertiesOp):
                # Hints are per relation; a per_edge rename is diffed as a
                # removal plus an addition.
                for owner, renames in op.renames.items():
                    edge_properties[owner] = _chain_renames(
                        edge_properties.get(owner, {}), renames
                    )

        base_vertices = _vertices(base)
        base_relation_fields: dict[str, set[str]] = {}
        for (_s, _t, relation), edge in _edges(base).items():
            if relation:
                base_relation_fields.setdefault(relation, set()).update(
                    edge.property_names
                )
        base_resources = (
            {r.name for r in base.ingestion_model.resources}
            if base.ingestion_model is not None
            else set()
        )
        vertex_origin = {new: old for old, new in vertices.items()}
        relation_origin = {new: old for old, new in relations.items()}
        return cls(
            vertices={
                old: new
                for old, new in vertices.items()
                if old in base_vertices and old != new
            },
            relations={
                old: new
                for old, new in relations.items()
                if old in base_relation_fields and old != new
            },
            resources={
                old: new
                for old, new in resources.items()
                if old in base_resources and old != new
            },
            vertex_properties={
                owner: kept
                for owner, fields in vertex_properties.items()
                if (vertex := base_vertices.get(vertex_origin.get(owner, owner)))
                is not None
                and (
                    kept := {
                        old: new
                        for old, new in fields.items()
                        if old in vertex.property_names and old != new
                    }
                )
            },
            edge_properties={
                owner: kept
                for owner, fields in edge_properties.items()
                if (
                    kept := {
                        old: new
                        for old, new in fields.items()
                        if old
                        in base_relation_fields.get(
                            relation_origin.get(owner, owner), set()
                        )
                        and old != new
                    }
                )
            },
        )


def _chain_renames(renames: dict[str, str], then: dict[str, str]) -> dict[str, str]:
    """*renames* followed by *then*, keyed by the original names."""
    out = {old: then.get(new, new) for old, new in renames.items()}
    current = set(renames.values())
    for old, new in then.items():
        if old not in current and old not in out:
            out[old] = new
    return out


def diff_manifests(
    base: GraphManifest,
    target: GraphManifest,
    *,
    hints: RenameHints | None = None,
) -> tuple[list[ManifestOp], list[str]]:
    """Ops turning *base* into *target*, plus warnings for what was not expressed.

    The ops come in phases, and each phase is computed against the manifest the
    earlier ones produce -- applied, not predicted -- so every op meets the
    state it will run on, cascades included:

    1. renames, so later ops address the new names;
    2. withdrawals and removals: resources, mirroring flags, native inverses
       and inverse declarations, edge parents and lookup keys the target
       drops (a kept resource selecting one matches by identity first), then
       edges;
    3. edits and additions: vertices, edge properties (before edge additions,
       so a relation-wide change cannot reach an edge the diff adds), vertex
       properties, edge directions then added edges, identities, property
       removals once no key names them, groundings, then inverse
       declarations;
    4. ingestion: appended transforms, added and replaced resources, flags;
    5. vertex removals, once the resources no longer need the vertices, then
       the order the resources run in;
    6. the aggregate declarations: type marks, then the blocks the cascades
       left different, then one ``set_maintained`` stating every declaration
       when member marks still differ; or one ``set_maintained`` making the
       manifest maintained, while one making it plain comes right after the
       renames;
    7. indexes, or the whole profile, and the bindings, against what the
       cascades above left.

    A resource's ``aggregate`` block is compared in phase 6 only: on a
    maintained manifest each op re-reads what a block places, so a replaced
    resource carries its target block for the author's choices.
    """
    hints = hints or RenameHints()
    warnings: list[str] = []
    ops: list[ManifestOp] = []
    current = base

    rename_ops = _rename_ops(hints)
    renamed = _apply_renames(base, rename_ops)
    if renamed is not None:
        # A rename rewrites resource pipelines, secondary identities and index
        # keys; every later phase reads the renamed manifest rather than
        # re-deriving each rename's reach.
        current, hints = renamed, RenameHints()
    ops += rename_ops
    if current.maintained and not target.maintained:
        # Plain first, so no later op meets declarations the target drops.
        plain: list[ManifestOp] = [SetMaintainedOp(maintained=False)]
        ops += plain
        current = _apply_quietly(current, plain) or current
    # Decided up front: native inverses are enabled in phase 3 only when the
    # profile is not replaced later, since a profile change (the flavor) may
    # be what admits them.
    profile_replaced = _profile_needs_replacing(current, target)

    def _phase(phase_ops: list[ManifestOp]) -> None:
        nonlocal current
        ops.extend(phase_ops)
        if phase_ops:
            # A failing phase is left for verification to report; the later
            # phases then read the last manifest that applied.
            current = _apply_quietly(current, phase_ops) or current

    _phase(
        [
            # Resources first: a step of a resource the target drops must not
            # hold up a withdrawal the target makes.
            *_resource_removal_ops(current, target, hints),
            *_inverse_withdrawal_ops(current, target, hints),
            *_parent_withdrawal_ops(current, target, hints),
            *_secondary_identity_withdrawal_ops(current, target, hints, warnings),
            *_edge_removal_ops(current, target, hints),
        ]
    )
    _phase(
        [
            *_vertex_structure_ops(current, target, hints, warnings),
            *_edge_property_ops(current, target, hints),
            # Before the edges: on a maintained manifest a property can be what
            # makes a type a root, which an added edge must belong to.
            *_vertex_property_ops(current, target, hints),
            *_edge_structure_ops(current, target, hints, warnings),
            *_identity_ops(current, target, hints),
            *_vertex_property_removal_ops(current, target, hints),
            *_semantics_ops(current, target, hints),
            *_inverse_declaration_ops(
                current, target, hints, profile_replaced=profile_replaced
            ),
        ]
    )
    vertex_removals = _vertex_removal_ops(current, target, hints)
    _phase(_ingestion_ops(current, target, hints, warnings, vertex_removals))
    _phase(vertex_removals)
    _phase(_resource_order_ops(current, target))
    _phase(_type_marks_ops(current, target))
    _phase(_aggregate_block_ops(current, target))
    _phase(_container_writer_ops(current, target))
    _phase(_maintained_ops(current, target))
    ops += _block_ops(current, target, hints, profile_replaced=profile_replaced)

    _warn_unexpressed(base, target, warnings, hints)
    return ops, warnings


def diff_manifests_verified(
    base: GraphManifest,
    target: GraphManifest,
    *,
    hints: RenameHints | None = None,
) -> tuple[list[ManifestOp], list[str]]:
    """:func:`diff_manifests`, with the replay invariant actually checked.

    Applies the derived ops to a copy of *base* and compares the result's hash
    to *target*'s. A mismatch appends a warning naming the residual difference
    instead of letting an incomplete change set pass as complete.
    """
    from .apply import apply_evolution
    from .hashing import manifest_hash

    ops, warnings = diff_manifests(base, target, hints=hints)
    if not ops:
        if manifest_hash(base) != manifest_hash(target):
            warnings.append(
                "manifests differ but no operation was derived; the change is "
                "not expressible in the current op vocabulary"
            )
        return ops, warnings

    try:
        # No version bump: the hash comparison is about content, and a bump
        # would make every verified diff report a spurious difference.
        replayed = apply_evolution(base, ops, bump_version=False, finish_init=False)
    except Exception as exc:
        warnings.append(f"derived operations do not apply cleanly: {exc}")
        return ops, warnings

    if manifest_hash(replayed) != manifest_hash(target):
        warnings.append(
            "replaying the derived operations does not reproduce the target "
            f"manifest; residual: {_residual(replayed, target)}"
        )
    return ops, warnings


# -- ordering stages ----------------------------------------------------


def _apply_renames(
    base: GraphManifest, rename_ops: list[ManifestOp]
) -> GraphManifest | None:
    """*base* with *rename_ops* applied, or ``None`` when there are none or they fail.

    A failing rename is left for verification to report; the stages then fall
    back to reading the hints against the unrenamed base.
    """
    if not rename_ops:
        return None
    return _apply_quietly(base, rename_ops)


def _apply_quietly(base: GraphManifest, ops: list[ManifestOp]) -> GraphManifest | None:
    """*base* with *ops* applied, or ``None`` when they fail.

    A failure is left for verification to report.
    """
    from .apply import apply_evolution

    try:
        return apply_evolution(base, ops, bump_version=False, finish_init=False)
    except Exception:
        logger.debug("derived operations do not apply to the base", exc_info=True)
        return None


def _rename_ops(hints: RenameHints) -> list[ManifestOp]:
    return hints.to_ops()


def _vertex_structure_ops(
    base: GraphManifest,
    target: GraphManifest,
    hints: RenameHints,
    warnings: list[str],
) -> list[ManifestOp]:
    base_names = _renamed_vertex_names(base, hints)
    added = [v for name, v in _vertices(target).items() if name not in base_names]
    if not added:
        return []
    return [AddVerticesOp(vertices=added)]


def _edge_structure_ops(
    base: GraphManifest,
    target: GraphManifest,
    hints: RenameHints,
    warnings: list[str],
) -> list[ManifestOp]:
    """Direction changes, then added edges.

    Every edge of a relation agrees on ``directed``, so the kept edges take
    their new direction before an edge in that direction joins them.
    """
    ops: list[ManifestOp] = []
    base_edges = _edges_after_renames(base, hints)
    target_edges = _edges(target)

    flipped: dict[bool, list[EdgeRef]] = {True: [], False: []}
    for key, edge in target_edges.items():
        old = base_edges.get(key)
        if old is not None and bool(old.directed) != bool(edge.directed):
            flipped[bool(edge.directed)].append(
                EdgeRef(source=key[0], target=key[1], relation=key[2])
            )
    for directed, selectors in flipped.items():
        if selectors:
            ops.append(SetEdgeDirectedOp(edges=selectors, directed=directed))

    added = [edge for key, edge in target_edges.items() if key not in base_edges]
    if added:
        ops.append(AddEdgesOp(edges=added))
    return ops


def _declared_inverses(
    manifest: GraphManifest, relations: dict[str, str] | None = None
) -> set[frozenset[str]]:
    """Declared pairs and symmetric relations as unordered name sets, renamed by *relations*."""
    schema = manifest.graph_schema
    if schema is None:
        return set()
    edge_config = schema.core_schema.edge_config
    rename = relations or {}
    return {
        frozenset(rename.get(name, name) for name in (pair.relation, pair.inverse))
        for pair in edge_config.inverses
    } | {frozenset((rename.get(name, name),)) for name in edge_config.symmetric}


def _native_inverses(
    manifest: GraphManifest, relations: dict[str, str] | None = None
) -> set[str]:
    profile = _profile(manifest)
    if profile is None:
        return set()
    rename = relations or {}
    return {rename.get(name, name) for name in profile.native_inverses}


def _inverse_withdrawal_ops(
    base: GraphManifest, target: GraphManifest, hints: RenameHints
) -> list[ManifestOp]:
    """Clear mirroring flags, withdraw native inverses, then retract declarations.

    All before any edge changes. A declaration constrains ``directed`` (a pair
    forbids undirected edges, a symmetric relation requires them) and a native
    inverse pins its pair, so both go before ``set_edge_directed`` and removals
    can trip over them.
    """
    ops: list[ManifestOp] = []
    # Flags go first of all: a step that still mirrors a pair would refuse the
    # retraction below, and its position is read against the pipelines as they
    # stand now, before anything else moves a step.
    _set, cleared = _emission_flag_changes(base, target, hints)
    if cleared:
        ops.append(SetInverseEmissionOp(steps=cleared, enabled=False))
    withdrawn = sorted(
        _native_inverses(base, hints.relations) - _native_inverses(target)
    )
    if withdrawn:
        ops.append(SetNativeInversesOp(relations=withdrawn, enabled=False))
    retracted = sorted(
        min(declared)
        for declared in _declared_inverses(base, hints.relations)
        - _declared_inverses(target)
    )
    if retracted:
        ops.append(RetractEdgeInversesOp(relations=retracted))
    return ops


def _parent_withdrawal_ops(
    base: GraphManifest, target: GraphManifest, hints: RenameHints
) -> list[ManifestOp]:
    """Drop the edge parents the target does not keep, before direction changes.

    A parent and its subproperty agree on ``directed``, so a parent that goes
    must go before either edge flips; parents the target adds come with the
    groundings, once the direction is final.
    """
    base_edges = _edges_after_renames(base, hints)
    narrowed: list[EdgeSubpropertyTarget] = []
    for key, new_edge in sorted(
        _edges(target).items(), key=lambda item: _edge_sort_key(item[0])
    ):
        old_edge = base_edges.get(key)
        if old_edge is None:
            continue
        old_refs = _renamed_parents(old_edge, hints)
        kept = [ref for ref in old_refs if ref in new_edge.subproperty_of]
        if kept != old_refs:
            narrowed.append(
                EdgeSubpropertyTarget(
                    source=key[0],
                    target=key[1],
                    relation=key[2],
                    subproperty_of=kept,
                )
            )
    return [SetEdgeSubpropertyOfOp(edges=narrowed)] if narrowed else []


def _renamed_parents(edge: Edge, hints: RenameHints) -> list[SuperProperty]:
    """*edge*'s parents, a local parent under the id the hints rename it to."""
    return [
        SuperProperty(edge=EdgeRef.of(_renamed_edge_id(p.edge.edge_id, hints)))
        if p.edge is not None
        else p
        for p in edge.subproperty_of
    ]


def _inverse_declaration_ops(
    base: GraphManifest,
    target: GraphManifest,
    hints: RenameHints,
    *,
    profile_replaced: bool,
) -> list[ManifestOp]:
    """Declare, then enable native inverses, once the edges they name are in place.

    Enabling is left to ``set_db_profile`` when the profile is replaced wholesale
    anyway.
    """
    ops: list[ManifestOp] = []
    new = _declared_inverses(target) - _declared_inverses(base, hints.relations)
    pairs = {min(names): max(names) for names in new if len(names) == 2}
    symmetric = sorted(next(iter(names)) for names in new if len(names) == 1)
    if pairs or symmetric:
        ops.append(
            DeclareEdgeInversesOp(
                inverses=dict(sorted(pairs.items())), symmetric=symmetric
            )
        )
    enabled = sorted(_native_inverses(target) - _native_inverses(base, hints.relations))
    if enabled and not profile_replaced:
        ops.append(SetNativeInversesOp(relations=enabled))
    return ops


def _vertex_property_ops(
    base: GraphManifest, target: GraphManifest, hints: RenameHints
) -> list[ManifestOp]:
    ops: list[ManifestOp] = []
    base_vertices = _vertices_after_renames(base, hints)
    target_vertices = _vertices(target)

    additions: dict[str, list[str | Property]] = {}
    type_changes: dict[str, dict[str, dict[str, Any]]] = {}

    for name, new_vertex in target_vertices.items():
        old_vertex = base_vertices.get(name)
        if old_vertex is None:
            continue
        old_fields = {f.name: f for f in old_vertex.properties}
        new_fields = {f.name: f for f in new_vertex.properties}
        # A synthetic key the target gains comes with its identity: the
        # identity stage's `replace_identity` adds it, and adding it earlier
        # would declare it on a natural vertex, where it is a data column.
        synthetic = (
            set(new_vertex.identity)
            if new_vertex.identity_mode != "natural"
            and old_vertex.identity_mode == "natural"
            else set()
        )

        # A gained field is emitted as authored, so its type and grounding
        # replay with it rather than being dropped to a bare name.
        gained = [
            _property_entry(new_fields[f])
            for f in new_fields
            if f not in old_fields and f not in synthetic
        ]
        if gained:
            additions[name] = gained

        changed = _property_type_changes(old_fields, new_fields)
        if changed:
            type_changes[name] = changed

    if additions:
        ops.append(AddVertexPropertiesOp(additions=additions))
    if type_changes:
        ops.append(ChangePropertyTypesOp(vertices=type_changes))
    return ops


def _vertex_property_removal_ops(
    base: GraphManifest, target: GraphManifest, hints: RenameHints
) -> list[ManifestOp]:
    """Properties the target drops, once the identity ops have freed them."""
    base_vertices = _vertices_after_renames(base, hints)
    removals = {
        name: lost
        for name, new_vertex in _vertices(target).items()
        if (old_vertex := base_vertices.get(name)) is not None
        and (
            lost := [
                f.name
                for f in old_vertex.properties
                if f.name not in new_vertex.property_names
            ]
        )
    }
    return [RemoveVertexPropertiesOp(removals=removals)] if removals else []


def _edge_property_ops(
    base: GraphManifest,
    target: GraphManifest,
    hints: RenameHints,
) -> list[ManifestOp]:
    """Edge property additions, removals and retypes, by relation or by edge.

    A change every sibling edge of a relation makes alike is emitted for the
    relation; one that differs between siblings, or that is on an edge with no
    relation, is emitted for each edge it is on (``per_edge``), since a
    relation-wide op would apply it to every sibling.
    """
    ops: list[ManifestOp] = []
    base_edges = _edges_after_renames(base, hints)
    target_edges = _edges(target)

    by_relation: dict[str | None, list[tuple[EdgeId, Edge, Edge]]] = {}
    for key, new_edge in target_edges.items():
        old_edge = base_edges.get(key)
        if old_edge is not None:
            by_relation.setdefault(key[2], []).append((key, old_edge, new_edge))

    additions: dict[str, list[str | Property]] = {}
    removals: dict[str, list[str]] = {}
    type_changes: dict[str, dict[str, Any]] = {}
    add_per_edge: dict[EdgeId, list[str | Property]] = {}
    remove_per_edge: dict[EdgeId, list[str]] = {}
    types_per_edge: dict[EdgeId, dict[str, Any]] = {}
    for relation, pairs in sorted(by_relation.items(), key=lambda item: item[0] or ""):
        gained: dict[EdgeId, dict[str, Property]] = {}
        lost: dict[EdgeId, set[str]] = {}
        retyped: dict[EdgeId, dict[str, Any]] = {}
        for key, old, new in pairs:
            old_fields = {f.name: f for f in old.properties}
            new_fields = {f.name: f for f in new.properties}
            gained[key] = {n: f for n, f in new_fields.items() if n not in old_fields}
            lost[key] = set(old_fields) - set(new_fields)
            retyped[key] = _property_type_changes(old_fields, new_fields)

        wide_add: list[str] = []
        wide_remove: list[str] = []
        wide_types: dict[str, Any] = {}
        if relation is not None:
            # An addition is relation-wide when every sibling gains the same
            # field and none had it; a removal when no sibling keeps it; a
            # retype when every sibling that keeps the field changes it alike.
            names = {n for fields in gained.values() for n in fields}
            old_any = {f.name for _, old, _ in pairs for f in old.properties}
            for name in sorted(names - old_any):
                entries = [gained[key].get(name) for key, _, _ in pairs]
                if all(entry is not None and entry == entries[0] for entry in entries):
                    wide_add.append(name)
            new_any = {f.name for _, _, new in pairs for f in new.properties}
            wide_remove = sorted(set().union(*lost.values()) - new_any)
            for name in sorted({n for changes in retyped.values() for n in changes}):
                keeping = [
                    key
                    for key, old, new in pairs
                    if name in old.property_names and name in new.property_names
                ]
                specs = [retyped[key].get(name) for key in keeping]
                if all(spec is not None for spec in specs) and all(
                    spec == specs[0] for spec in specs
                ):
                    wide_types[name] = specs[0]
            if wide_add:
                first = gained[pairs[0][0]]
                additions[relation] = [_property_entry(first[n]) for n in wide_add]
            if wide_remove:
                removals[relation] = wide_remove
            if wide_types:
                type_changes[relation] = wide_types

        for key, _, _ in pairs:
            entries = [
                _property_entry(field)
                for name, field in sorted(gained[key].items())
                if name not in wide_add
            ]
            if entries:
                add_per_edge[key] = entries
            if names_lost := sorted(lost[key] - set(wide_remove)):
                remove_per_edge[key] = names_lost
            if changes := {
                n: spec for n, spec in retyped[key].items() if n not in wide_types
            }:
                types_per_edge[key] = changes

    if additions or add_per_edge:
        ops.append(
            AddEdgePropertiesOp(
                additions=additions,
                per_edge=[
                    EdgePropertyAdditions(**_selector(key), properties=entries)
                    for key, entries in sorted(
                        add_per_edge.items(), key=lambda item: _edge_sort_key(item[0])
                    )
                ],
            )
        )
    if type_changes or types_per_edge:
        ops.append(
            ChangePropertyTypesOp(
                edges=type_changes,
                per_edge=[
                    EdgePropertyTypes(**_selector(key), properties=changes)
                    for key, changes in sorted(
                        types_per_edge.items(), key=lambda item: _edge_sort_key(item[0])
                    )
                ],
            )
        )
    # Keys change between the additions they may name and the removals of
    # properties an old key named.
    rekeyed = [
        EdgeIdentitiesEntry(
            source=source,
            target=target_name,
            relation=relation,
            identities=[list(key) for key in new_edge.identities],
        )
        for (source, target_name, relation), new_edge in sorted(
            target_edges.items(), key=lambda item: _edge_sort_key(item[0])
        )
        if (old_edge := base_edges.get((source, target_name, relation))) is not None
        and _identity_keys(old_edge) != _identity_keys(new_edge)
    ]
    if rekeyed:
        ops.append(ReplaceEdgeIdentitiesOp(edges=rekeyed))
    if removals or remove_per_edge:
        ops.append(
            RemoveEdgePropertiesOp(
                removals=removals,
                per_edge=[
                    EdgePropertyRemovals(**_selector(key), properties=names)
                    for key, names in sorted(
                        remove_per_edge.items(),
                        key=lambda item: _edge_sort_key(item[0]),
                    )
                ],
            )
        )
    return ops


def _selector(edge_id: EdgeId) -> dict[str, Any]:
    return {"source": edge_id[0], "target": edge_id[1], "relation": edge_id[2]}


def _identity_keys(edge: Edge) -> set[tuple[str, ...]]:
    return {tuple(key) for key in edge.identities}


def _edge_sort_key(key: tuple[str, str, str | None]) -> tuple[str, str, str]:
    source, target, relation = key
    return source, target, relation or ""


def _property_entry(field: Property) -> str | Property:
    """The field as authored when it carries more than a name, else the name."""
    return field if set(field.to_dict(skip_defaults=True)) - {"name"} else field.name


def _property_type_changes(
    old_fields: dict[str, Property], new_fields: dict[str, Property]
) -> dict[str, dict[str, Any]]:
    """Type specs for the fields present on both sides whose type changed.

    Compared on the whole spec rather than on ``type``: ``LIST<STRING>`` and
    ``LIST<INT>`` share a ``type`` and rewrite every stored value, so a
    ``type``-only comparison emits no op for the change that needs one most.
    """
    return {
        field: _type_spec(new_fields[field])
        for field in new_fields
        if field in old_fields
        and _type_spec(old_fields[field]) != _type_spec(new_fields[field])
    }


def _semantics_ops(
    base: GraphManifest, target: GraphManifest, hints: RenameHints
) -> list[ManifestOp]:
    """Grounding and description changes on vertices, their properties, and edges.

    Runs after the property stages so every property it addresses exists.
    ``set_edge_semantics`` carries one value per selection, so edges are
    grouped by their target grounding and one op is emitted per distinct value.
    """
    ops: list[ManifestOp] = []
    base_vertices = _vertices_after_renames(base, hints)

    vertex_semantics: dict[str, Any] = {}
    vertex_descriptions: dict[str, str | None] = {}
    vertex_parents: dict[str, list[SuperClass]] = {}
    field_targets: list[PropertySemanticsTarget | EdgePropertySemanticsTarget] = []
    field_descriptions: list[
        PropertyDescriptionTarget | EdgePropertyDescriptionTarget
    ] = []
    for name, new_vertex in _vertices(target).items():
        old_vertex = base_vertices.get(name)
        if old_vertex is None:
            continue
        if old_vertex.semantics != new_vertex.semantics:
            vertex_semantics[name] = new_vertex.semantics
        if old_vertex.description != new_vertex.description:
            vertex_descriptions[name] = new_vertex.description
        # A local parent the hints rename is the same parent under its new name.
        old_parents = [
            p.model_copy(update={"vertex": hints.vertices.get(p.vertex, p.vertex)})
            if p.vertex is not None
            else p
            for p in old_vertex.subclass_of
        ]
        if old_parents != new_vertex.subclass_of:
            vertex_parents[name] = list(new_vertex.subclass_of)
        old_fields = {f.name: f for f in old_vertex.properties}
        for field in new_vertex.properties:
            old_field = old_fields.get(field.name)
            if old_field is None:
                continue
            if old_field.semantics != field.semantics:
                field_targets.append(
                    PropertySemanticsTarget(
                        vertex=name, property=field.name, semantics=field.semantics
                    )
                )
            if old_field.description != field.description:
                field_descriptions.append(
                    PropertyDescriptionTarget(
                        vertex=name, property=field.name, description=field.description
                    )
                )
    if vertex_semantics:
        ops.append(SetVertexSemanticsOp(semantics=vertex_semantics))
    if vertex_descriptions:
        ops.append(SetVertexDescriptionsOp(descriptions=vertex_descriptions))
    if vertex_parents:
        ops.append(SetVertexSubclassOfOp(subclass_of=vertex_parents))

    base_edges = _edges_after_renames(base, hints)
    groups: dict[str, tuple[Any, list[EdgeRef]]] = {}
    edge_descriptions: list[EdgeDescriptionTarget] = []
    edge_parents: list[EdgeSubpropertyTarget] = []
    for key, new_edge in _edges(target).items():
        old_edge = base_edges.get(key)
        if old_edge is None:
            continue
        if _renamed_parents(old_edge, hints) != new_edge.subproperty_of:
            edge_parents.append(
                EdgeSubpropertyTarget(
                    source=key[0],
                    target=key[1],
                    relation=key[2],
                    subproperty_of=list(new_edge.subproperty_of),
                )
            )
        if old_edge.description != new_edge.description:
            edge_descriptions.append(
                EdgeDescriptionTarget(
                    source=key[0],
                    target=key[1],
                    relation=key[2],
                    description=new_edge.description,
                )
            )
        old_fields = {f.name: f for f in old_edge.properties}
        for field in new_edge.properties:
            old_field = old_fields.get(field.name)
            if old_field is None:
                continue
            if old_field.semantics != field.semantics:
                field_targets.append(
                    EdgePropertySemanticsTarget(
                        source=key[0],
                        target=key[1],
                        relation=key[2],
                        property=field.name,
                        semantics=field.semantics,
                    )
                )
            if old_field.description != field.description:
                field_descriptions.append(
                    EdgePropertyDescriptionTarget(
                        source=key[0],
                        target=key[1],
                        relation=key[2],
                        property=field.name,
                        description=field.description,
                    )
                )
        if old_edge.semantics == new_edge.semantics:
            continue
        canon = (
            ""
            if new_edge.semantics is None
            else json.dumps(
                new_edge.semantics.to_dict(skip_defaults=False), sort_keys=True
            )
        )
        groups.setdefault(canon, (new_edge.semantics, []))[1].append(
            EdgeRef(source=key[0], target=key[1], relation=key[2])
        )
    if edge_descriptions:
        ops.append(SetEdgeDescriptionsOp(edges=edge_descriptions))
    if edge_parents:
        ops.append(SetEdgeSubpropertyOfOp(edges=edge_parents))
    if field_targets:
        ops.append(SetPropertySemanticsOp(targets=field_targets))
    if field_descriptions:
        ops.append(SetPropertyDescriptionsOp(targets=field_descriptions))
    for canon in sorted(groups):
        semantics, selectors = groups[canon]
        ops.append(SetEdgeSemanticsOp(edges=selectors, semantics=semantics))
    return ops


def _canonical_registry(transforms: Any) -> list[Any]:
    """A transform registry as a set: resolved by name, so order is not an edit."""
    return sorted(
        (canonical_payload(t) for t in transforms),
        key=lambda item: json.dumps(item, sort_keys=True, default=str),
    )


def _ingestion_ops(
    base: GraphManifest,
    target: GraphManifest,
    hints: RenameHints,
    warnings: list[str],
    vertex_removals: list[ManifestOp],
) -> list[ManifestOp]:
    """Appended transforms, added resources and flags, then replaced resources."""
    edited: list[str] = []
    ops, pending_transforms = _resource_ops(base, target, hints, warnings, edited)
    return [
        *ops,
        *_replacement_ops(
            base, vertex_removals, target, edited, pending_transforms, warnings
        ),
    ]


def _resource_ops(
    base: GraphManifest,
    target: GraphManifest,
    hints: RenameHints,
    warnings: list[str],
    edited: list[str],
) -> tuple[list[ManifestOp], list[Any]]:
    """Added resources and appended transforms, plus ``(ops, pending transforms)``.

    A pipeline that only gains trailing root transforms is
    ``add_resource_transforms``. Any other edit is collected in *edited* for
    :func:`_replacement_ops`, which decides it against what the removal
    cascades already produce; the transforms returned second are the new
    registry entries only such a replacement can carry. Removed resources are
    emitted by the removal stage.
    """
    base_ingestion, target_ingestion = base.ingestion_model, target.ingestion_model
    if target_ingestion is None:
        return [], []
    base_resources = (
        {hints.resources.get(r.name, r.name): r for r in base_ingestion.resources}
        if base_ingestion is not None
        else {}
    )
    added = [r for r in target_ingestion.resources if r.name not in base_resources]

    appended: dict[str, list[dict[str, Any]]] = {}
    for resource in target_ingestion.resources:
        old = base_resources.get(resource.name)
        if old is None:
            continue
        # ``emit_inverse`` has an op of its own, so it is set aside here: a
        # pipeline that differs only in those flags is not an inexpressible edit.
        old, resource = _without_emission(old), _without_emission(resource)
        if _resource_body(old) == _resource_body(resource):
            continue
        steps = _appended_root_transforms(old, resource)
        if steps is None:
            edited.append(resource.name)
        else:
            appended[resource.name] = steps
    # Transforms new to the registry ride on the op that adds or edits the
    # resources using them. Anything else -- a removed or redefined transform,
    # or a new one no such op brings -- has no op and is reported.
    base_transforms = list(base_ingestion.transforms) if base_ingestion else []
    base_names = {t.name for t in base_transforms}
    registered = [t for t in target_ingestion.transforms if t.name not in base_names]
    carried = registered if (added or appended or edited) else []
    if _canonical_registry([*base_transforms, *carried]) != _canonical_registry(
        target_ingestion.transforms
    ):
        warnings.append(
            "the transform registry differs; no op expresses registry edits "
            "beyond add_resource_transforms"
        )

    ops: list[ManifestOp] = []
    # Appends go first and take the new registry entries with them: they touch
    # only resources that already exist, so the registry then holds every
    # transform an added resource's steps may name. `add_resource_transforms`
    # is already irreversible, so carrying the transforms there costs
    # `add_resources` nothing of its inverse.
    if appended:
        ops.append(AddResourceTransformsOp(additions=appended, transforms=carried))
    if added:
        ops.append(
            AddResourcesOp(resources=added, transforms=[] if appended else carried)
        )
    # Last in this stage: the inverse edges a flag writes into were added by the
    # edge stage, the pairs declared by the declaration stage, and appends only
    # grow a pipeline at its tail, so the positions still hold.
    flagged, _cleared = _emission_flag_changes(base, target, hints)
    if flagged:
        ops.append(SetInverseEmissionOp(steps=flagged))
    return ops, [] if (appended or added) else carried


def _replacement_ops(
    base: GraphManifest,
    removals: list[ManifestOp],
    target: GraphManifest,
    edited: list[str],
    transforms: list[Any],
    warnings: list[str],
) -> list[ManifestOp]:
    """``replace_resources`` for the edited resources the removals do not produce.

    A vertex removal trims every pipeline naming what it removes, so a resource
    the target holds in exactly that trimmed form needs no op of its own. The
    rest are replaced whole, ahead of the removals: a target definition names
    nothing that is removed, so no cascade touches it afterwards.
    """
    target_ingestion = target.ingestion_model
    if not edited or target_ingestion is None:
        if transforms:
            warnings.append(
                "the transform registry differs; no op expresses registry edits "
                "beyond add_resource_transforms"
            )
        return []
    # A removal that would empty the ingestion block refuses; the resources are
    # then read as they stand, and every edited one is replaced.
    probe = (_apply_quietly(base, removals) if removals else None) or base
    produced = (
        {r.name: r for r in probe.ingestion_model.resources}
        if probe.ingestion_model is not None
        else {}
    )
    wanted = set(edited)
    replaced = [
        resource
        for resource in target_ingestion.resources
        if resource.name in wanted
        and (
            resource.name not in produced
            or _resource_body(produced[resource.name]) != _resource_body(resource)
        )
    ]
    if not replaced:
        if transforms:
            warnings.append(
                "the transform registry differs; no op expresses registry edits "
                "beyond add_resource_transforms"
            )
        return []
    return [ReplaceResourcesOp(resources=replaced, transforms=transforms)]


def _without_emission(resource: ResourceConfig) -> ResourceConfig:
    """*resource* with every ``emit_inverse`` flag cleared."""
    pipeline = list(resource.pipeline)
    flagged = [view.ref for view in iter_edge_steps(pipeline) if view.emit_inverse]
    if not flagged:
        return resource
    for ref in flagged:
        pipeline = with_emit_inverse(pipeline, ref, False)
    payload = resource.to_dict(skip_defaults=False)
    payload["pipeline"] = pipeline
    return ResourceConfig.model_validate(payload)


def _emission_flag_changes(
    base: GraphManifest, target: GraphManifest, hints: RenameHints
) -> tuple[dict[str, list[EdgeStepRef]], dict[str, list[EdgeStepRef]]]:
    """``(flags to set, flags to clear)`` between *base* and *target*, by resource.

    Steps are addressed by position, so a change is reported only where the
    positions of the two pipelines correspond: the pipelines are the same with
    the flags set aside, or the target only appends transform steps at the root.
    A resource edited any other way is replaced whole, flags included, so every
    flag it holds now is cleared: one could hold up a withdrawal before then.
    """
    base_ingestion, target_ingestion = base.ingestion_model, target.ingestion_model
    if base_ingestion is None or target_ingestion is None:
        return {}, {}
    base_resources = {
        hints.resources.get(r.name, r.name): r for r in base_ingestion.resources
    }
    to_set: dict[str, list[EdgeStepRef]] = {}
    to_clear: dict[str, list[EdgeStepRef]] = {}
    for resource in target_ingestion.resources:
        old = base_resources.get(resource.name)
        if old is None:
            continue
        before = {str(view.ref): view for view in iter_edge_steps(list(old.pipeline))}
        after = {
            str(view.ref): view for view in iter_edge_steps(list(resource.pipeline))
        }
        held = [view.ref for view in before.values() if view.emit_inverse]
        if not held and not any(view.emit_inverse for view in after.values()):
            continue
        old_plain, new_plain = _without_emission(old), _without_emission(resource)
        comparable = (
            _resource_body(old_plain) == _resource_body(new_plain)
            or _appended_root_transforms(old_plain, new_plain) is not None
        )
        if not comparable:
            if held:
                to_clear[resource.name] = sorted(held, key=str)
            continue
        for key in sorted(before.keys() & after.keys()):
            was, now = before[key].emit_inverse, after[key].emit_inverse
            if now and not was:
                to_set.setdefault(resource.name, []).append(after[key].ref)
            elif was and not now:
                to_clear.setdefault(resource.name, []).append(after[key].ref)
    return to_set, to_clear


def _resource_body(resource: ResourceConfig) -> dict[str, Any]:
    """A resource as compared by the differ: canonical, without its name or block.

    The name is what the rename hint accounts for, and the ``aggregate`` block
    what the aggregate phase does. Canonical, so two spellings of one step -- or
    a reordered membership set -- are not reported as a pipeline edit.
    """
    return {
        k: v
        for k, v in canonical_payload(resource).items()
        if k not in ("name", "aggregate")
    }


def _appended_root_transforms(
    old: ResourceConfig, new: ResourceConfig
) -> list[dict[str, Any]] | None:
    """The transform steps *new* appends to *old*'s root pipeline, if that is all.

    ``add_resource_transforms`` appends at the root unless told otherwise, so a
    pipeline that is the old one plus trailing transform steps -- and differs in
    nothing else -- is exactly that op. Anything else returns ``None``.
    """
    old_body = _resource_body(old)
    new_body = _resource_body(new)
    old_steps = old_body.pop("pipeline", [])
    new_steps = new_body.pop("pipeline", [])
    if old_body != new_body or len(new_steps) <= len(old_steps):
        return None
    if new_steps[: len(old_steps)] != old_steps:
        return None
    tail = new_steps[len(old_steps) :]
    if any(step.get("type") != "transform" for step in tail):
        return None
    return [dict(step) for step in new.pipeline[len(old_steps) :]]


def _type_marks_ops(current: GraphManifest, target: GraphManifest) -> list[ManifestOp]:
    """``set_type_marks`` for the types both maintained manifests hold, marked otherwise."""
    if not (current.maintained and target.maintained):
        return []
    if current.graph_schema is None or target.graph_schema is None:
        return []
    have, want = current.graph_schema.core_schema, target.graph_schema.core_schema
    vertices = {
        v.name: VertexMarks(derived=v.derived)
        for v in want.vertex_config.vertices
        if v.name in have.vertex_config.vertex_set
        and v.derived != have.vertex_config[v.name].derived
    }
    held = dict(have.edge_config.items())
    edges = [
        EdgeMarks(source=s, target=t, relation=r, derived=edge.derived)
        for (s, t, r), edge in want.edge_config.items()
        if (s, t, r) in held and held[(s, t, r)].derived != edge.derived
    ]
    if not vertices and not edges:
        return []
    return [SetTypeMarksOp(vertices=vertices, edges=edges)]


def _aggregate_block_ops(
    current: GraphManifest, target: GraphManifest
) -> list[ManifestOp]:
    """``set_resource_aggregates`` for the blocks the cascades left different."""
    if not (current.maintained and target.maintained):
        return []
    if current.ingestion_model is None or target.ingestion_model is None:
        return []
    have = {r.name: r.aggregate for r in current.ingestion_model.resources}
    blocks = {
        r.name: r.aggregate
        for r in target.ingestion_model.resources
        if r.aggregate is not None
        and r.name in have
        and (
            have[r.name] is None
            or canonical_payload(have[r.name]) != canonical_payload(r.aggregate)
        )
    }
    return [SetResourceAggregatesOp(aggregates=blocks)] if blocks else []


def _container_writer_ops(
    current: GraphManifest, target: GraphManifest
) -> list[ManifestOp]:
    """``set_container_writers`` for the writers the two maintained manifests differ in.

    None when member marks differ too: a writer and the marks of the members it
    places change together, in the one ``set_maintained`` of the last phase.
    """
    if not (current.maintained and target.maintained):
        return []
    if _member_marks(current) != _member_marks(target):
        return []

    def blocks(manifest: GraphManifest) -> dict[str, Any]:
        model = manifest.ingestion_model
        return {w.name: w.aggregate for w in (model.container_writers if model else [])}

    have, want = blocks(current), blocks(target)
    writers: dict[str, Any] = {name: None for name in have if name not in want}
    writers |= {
        name: block
        for name, block in want.items()
        if name not in have or canonical_payload(have[name]) != canonical_payload(block)
    }
    return [SetContainerWritersOp(writers=writers)] if writers else []


def _member_marks(manifest: GraphManifest) -> dict[str, Any]:
    if manifest.graph_schema is None:
        return {}
    return {
        v.name: canonical_payload(v.member_of)
        for v in manifest.graph_schema.core_schema.vertex_config.vertices
        if v.member_of is not None
    }


def _maintained_ops(current: GraphManifest, target: GraphManifest) -> list[ManifestOp]:
    """One ``set_maintained`` carrying the target's declarations, when it is maintained.

    Between two maintained manifests it is emitted only for member marks the
    earlier phases left different: those of minted types, which no op infers.
    """
    from .laws.aggregates import held_marks

    if not target.maintained:
        return []
    if current.maintained and _member_marks(current) == _member_marks(target):
        return []
    resources = target.ingestion_model.resources if target.ingestion_model else []
    vertices = (
        target.graph_schema.core_schema.vertex_config.vertices
        if target.graph_schema is not None
        else []
    )
    return [
        SetMaintainedOp(
            maintained=True,
            aggregates={r.name: r.aggregate for r in resources if r.aggregate},
            member_of={v.name: v.member_of for v in vertices if v.member_of},
            marks=held_marks(
                target.graph_schema.core_schema if target.graph_schema else None
            ),
            container_writers=(
                list(target.ingestion_model.container_writers)
                if target.ingestion_model
                else []
            ),
        )
    ]


def _secondary_identity_withdrawal_ops(
    base: GraphManifest,
    target: GraphManifest,
    hints: RenameHints,
    warnings: list[str],
) -> list[ManifestOp]:
    """Lookup keys the target drops, before any property they name is removed."""
    base_vertices = _vertices_after_renames(base, hints)
    secondary_remove: dict[str, list[str]] = {}
    for name, new_vertex in _vertices(target).items():
        old_vertex = base_vertices.get(name)
        if old_vertex is None:
            continue
        new_keys = {_secondary_key(s) for s in new_vertex.secondary_identities}
        lost = [
            s.name or ""
            for s in old_vertex.secondary_identities
            if _secondary_key(s) not in new_keys
        ]
        if lost and all(lost):
            secondary_remove[name] = lost
        elif lost:
            warnings.append(
                f"vertex '{name}': an unnamed secondary identity was removed and "
                "cannot be addressed by name"
            )
    if not secondary_remove:
        return []
    return [
        *_released_resource_ops(base, target, hints, secondary_remove),
        RemoveSecondaryIdentitiesOp(removals=secondary_remove),
    ]


def _released_resource_ops(
    base: GraphManifest,
    target: GraphManifest,
    hints: RenameHints,
    withdrawn: Mapping[str, list[str]],
) -> list[ManifestOp]:
    """Kept resources selecting a withdrawn lookup key, matching by identity instead.

    A key still selected cannot be withdrawn, and the target's definitions only
    arrive once the properties the key names are gone. Each such resource is
    replaced first by its own pipeline with those selectors dropped; the
    ingestion phase replaces it with the target's definition as for any edit.
    """
    base_ingestion, target_ingestion = base.ingestion_model, target.ingestion_model
    if base_ingestion is None or target_ingestion is None:
        return []
    kept = {r.name for r in target_ingestion.resources}
    to_identity = {
        vertex: dict.fromkeys(keys, None) for vertex, keys in withdrawn.items()
    }
    released = [
        changed
        for resource in base_ingestion.resources
        if hints.resources.get(resource.name, resource.name) in kept
        and (
            changed := revised(
                resource,
                pipeline=rename_secondary_selectors_in_pipeline(
                    resource.pipeline, to_identity
                ),
            )
        )
        is not resource
    ]
    return [ReplaceResourcesOp(resources=released)] if released else []


def _identity_ops(
    base: GraphManifest, target: GraphManifest, hints: RenameHints
) -> list[ManifestOp]:
    ops: list[ManifestOp] = []
    base_vertices = _vertices_after_renames(base, hints)
    target_vertices = _vertices(target)

    replacements: dict[str, dict[str, Any]] = {}
    secondary_add: dict[str, list[Any]] = {}

    for name, new_vertex in target_vertices.items():
        old_vertex = base_vertices.get(name)
        if old_vertex is None:
            continue
        if _identity_key(old_vertex) != _identity_key(new_vertex):
            replacements[name] = {
                "to": _identity_target(new_vertex),
                # The old identity's fate is already visible in the target's
                # property list, so demoting it would invent a lookup key the
                # author did not ask for.
                "retire": "keep",
            }

        old_keys = {_secondary_key(s) for s in old_vertex.secondary_identities}
        gained = [
            s
            for s in new_vertex.secondary_identities
            if _secondary_key(s) not in old_keys
        ]
        if gained:
            secondary_add[name] = gained

    if replacements:
        ops.append(ReplaceIdentityOp(replacements=replacements))
    if secondary_add:
        ops.append(AddSecondaryIdentitiesOp(additions=secondary_add))
    return ops


def _index_ops(
    base: GraphManifest, target: GraphManifest, hints: RenameHints
) -> list[ManifestOp]:
    ops: list[ManifestOp] = []
    base_profile = _profile(base)
    target_profile = _profile(target)
    if base_profile is None or target_profile is None:
        return ops

    renamed = dict(hints.vertices)
    base_vertex_indexes = {
        renamed.get(name, name): indexes
        for name, indexes in base_profile.vertex_indexes.items()
    }

    # An index over a secondary identity's fields is registered by
    # `finish_init` from the identity itself, so it is not an authored index:
    # removing it is refused (the identity would re-register it) and adding it
    # is redundant. It moves with its secondary identity, which the identity
    # stage already diffs.
    base_derived = _derived_index_field_sets(base, renamed)
    target_derived = _derived_index_field_sets(target, {})

    added: dict[str, list[Index]] = {}
    removed: dict[str, list[list[str]]] = {}
    for name, indexes in target_profile.vertex_indexes.items():
        old = {tuple(ix.properties) for ix in base_vertex_indexes.get(name, [])}
        derived = target_derived.get(name, set())
        new_ones = [
            ix
            for ix in indexes
            if tuple(ix.properties) not in old
            and frozenset(ix.properties) not in derived
        ]
        if new_ones:
            added[name] = new_ones
    for name, indexes in base_vertex_indexes.items():
        new = {
            tuple(ix.properties) for ix in target_profile.vertex_indexes.get(name, [])
        }
        derived = base_derived.get(name, set())
        gone = [
            list(ix.properties)
            for ix in indexes
            if tuple(ix.properties) not in new
            and frozenset(ix.properties) not in derived
        ]
        if gone:
            removed[name] = gone

    if added:
        ops.append(AddVertexIndexesOp(indexes=added))
    if removed:
        ops.append(RemoveVertexIndexesOp(indexes=removed))

    ops += _edge_index_ops(base_profile, target_profile)
    return ops


def _derived_index_field_sets(
    manifest: GraphManifest, renamed: dict[str, str]
) -> dict[str, set[frozenset[str]]]:
    """Per vertex, the field sets whose indexes its secondary identities derive."""
    schema = manifest.graph_schema
    if schema is None:
        return {}
    return {
        renamed.get(vertex.name, vertex.name): {
            entry.field_set for entry in vertex.secondary_identities
        }
        for vertex in schema.core_schema.vertex_config.vertices
    }


def _edge_index_ops(
    base_profile: DatabaseProfile, target_profile: DatabaseProfile
) -> list[ManifestOp]:
    added: list[EdgeIndexEntry] = []
    removed: list[EdgeIndexEntry] = []
    base_specs = _edge_specs(base_profile)
    target_specs = _edge_specs(target_profile)

    for key, spec in target_specs.items():
        old = base_specs.get(key)
        old_fields = {tuple(ix.properties) for ix in old.indexes} if old else set()
        new_ones = [ix for ix in spec.indexes if tuple(ix.properties) not in old_fields]
        if new_ones:
            added.append(_edge_index_entry(key, indexes=new_ones))
    for key, spec in base_specs.items():
        new = target_specs.get(key)
        new_fields = {tuple(ix.properties) for ix in new.indexes} if new else set()
        gone = [
            list(ix.properties)
            for ix in spec.indexes
            if tuple(ix.properties) not in new_fields
        ]
        if gone:
            removed.append(_edge_index_entry(key, fields=gone))

    ops: list[ManifestOp] = []
    if added:
        ops.append(AddEdgeIndexesOp(edges=added))
    if removed:
        ops.append(RemoveEdgeIndexesOp(edges=removed))
    return ops


def _resource_order_ops(
    current: GraphManifest, target: GraphManifest
) -> list[ManifestOp]:
    """Put the resources both hold in *target*'s order; they run in that order.

    Read after resources were added and removed, so an added resource is
    placed by the reorder rather than left where ``add_resources`` appended it.
    """
    if current.ingestion_model is None or target.ingestion_model is None:
        return []
    held = {r.name for r in current.ingestion_model.resources}
    wanted = [r.name for r in target.ingestion_model.resources if r.name in held]
    shared = set(wanted)
    have = [r.name for r in current.ingestion_model.resources if r.name in shared]
    if len(wanted) < 2 or have == wanted:
        return []
    return [ReorderResourcesOp(order=wanted)]


def _resource_removal_ops(
    base: GraphManifest, target: GraphManifest, hints: RenameHints
) -> list[ManifestOp]:
    """Resources the target drops; first, so no cascade has dropped one already.

    A target without the block drops every resource: removing the last one
    drops the block.
    """
    base_ingestion, target_ingestion = base.ingestion_model, target.ingestion_model
    if base_ingestion is None:
        return []
    target_names = (
        {r.name for r in target_ingestion.resources} if target_ingestion else set()
    )
    gone = sorted(
        {hints.resources.get(r.name, r.name) for r in base_ingestion.resources}
        - target_names
    )
    return [RemoveResourcesOp(names=gone)] if gone else []


def _edge_removal_ops(
    base: GraphManifest, target: GraphManifest, hints: RenameHints
) -> list[ManifestOp]:
    """Edges the target drops, before any is added or edited.

    A relation is removed by name only when the target keeps no edge on it:
    removal by name takes every edge of the relation.
    """
    base_edges = _edges_after_renames(base, hints)
    target_edges = _edges(target)
    gone = [key for key in base_edges if key not in target_edges]
    surviving = {key[2] for key in target_edges}
    gone_relations = sorted(
        {key[2] for key in gone if key[2] is not None and key[2] not in surviving}
    )
    gone_edges = sorted(
        (key for key in gone if key[2] is None or key[2] in surviving), key=str
    )
    if not gone_relations and not gone_edges:
        return []
    return [
        RemoveEdgesOp(
            relations=gone_relations,
            edges=[
                EdgeRef(source=source, target=target_name, relation=relation)
                for source, target_name, relation in gone_edges
            ],
        )
    ]


def _vertex_removal_ops(
    base: GraphManifest, target: GraphManifest, hints: RenameHints
) -> list[ManifestOp]:
    """Vertices the target drops; after ingestion, so no resource still needs one."""
    gone = sorted(set(_vertices_after_renames(base, hints)) - set(_vertices(target)))
    return [RemoveVerticesOp(names=gone)] if gone else []


def _profile_needs_replacing(base: GraphManifest, target: GraphManifest) -> bool:
    """Whether the profile differs anywhere the index ops cannot reach."""
    base_profile, target_profile = _profile(base), _profile(target)
    if base_profile is None or target_profile is None:
        return False
    return bool(
        _profile_differences_outside_the_index_ops(base_profile, target_profile)
    )


def _block_ops(
    base: GraphManifest,
    target: GraphManifest,
    hints: RenameHints,
    *,
    profile_replaced: bool,
) -> list[ManifestOp]:
    """Indexes, or the whole ``db_profile``, then the ``bindings`` block.

    Read off the manifest the earlier phases produce, since their cascades
    prune profile and bindings entries: a property removal narrows an index, a
    lookup key's removal drops the index it derived, a vertex removal prunes
    both blocks.
    """
    ops: list[ManifestOp] = []

    target_profile = _profile(target)
    if target_profile is not None and (
        profile_replaced
        or _profile_needs_replacing(base, target)
        or _spec_presence_differs(base, target)
    ):
        # A replacement carries the indexes too, so it stands in for them.
        ops.append(SetDbProfileOp(profile=target_profile.model_copy(deep=True)))
    else:
        ops += _index_ops(base, target, hints)

    if _bindings_differ(base, target):
        ops.append(
            SetBindingsOp(
                bindings=(
                    target.bindings.model_copy(deep=True)
                    if target.bindings is not None
                    else None
                )
            )
        )

    return ops


def _spec_presence_differs(base: GraphManifest, target: GraphManifest) -> bool:
    """Whether the index ops would leave an edge spec where the target has none, or the reverse.

    They create a spec with its first index and drop one their removal leaves
    bare, so a bare spec on either side is out of their reach.
    """
    base_profile, target_profile = _profile(base), _profile(target)
    if base_profile is None or target_profile is None:
        return False
    base_specs, target_specs = _edge_specs(base_profile), _edge_specs(target_profile)
    for key in base_specs.keys() | target_specs.keys():
        old, new = base_specs.get(key), target_specs.get(key)
        wanted = (
            {tuple(ix.properties) for ix in new.indexes} if new is not None else set()
        )
        if old is None:
            kept = bool(wanted)
        else:
            emptied = bool(old.indexes) and not wanted
            kept = not (emptied and _is_bare_but_indexes(old))
        if kept != (new is not None):
            return True
    return False


def _is_bare_but_indexes(spec: EdgePhysicalSpec) -> bool:
    from .physical import is_bare_edge_spec

    return is_bare_edge_spec(spec.model_copy(update={"indexes": []}))


def _bindings_differ(base: GraphManifest, target: GraphManifest) -> bool:
    if (base.bindings is None) != (target.bindings is None):
        return True
    return (
        base.bindings is not None
        and target.bindings is not None
        and base.bindings.to_minimal_canonical_dict()
        != target.bindings.to_minimal_canonical_dict()
    )


def _warn_unexpressed(
    base: GraphManifest,
    target: GraphManifest,
    warnings: list[str],
    hints: RenameHints,
) -> None:
    """Flag differences the op vocabulary cannot currently author."""
    if (
        base.ingestion_model is not None
        and target.ingestion_model is None
        and any(
            key not in ("resources", "container_writers")
            for key in base.ingestion_model.to_minimal_canonical_dict()
        )
    ):
        # remove_resources empties the block, but no op withdraws its registry
        # transforms or settings.
        warnings.append(
            "the ingestion block was removed with its transforms or settings; "
            "no op expresses that"
        )


def _profile_differences_outside_the_index_ops(
    base_profile: DatabaseProfile, target_profile: DatabaseProfile
) -> list[str]:
    """Profile keys that differ once the index-addressable parts are set aside.

    ``vertex_indexes`` and the ``indexes`` of each edge spec are what the index
    ops author, and ``native_inverses`` what ``set_native_inverses`` authors;
    everything else on the profile has no op yet.
    """

    authored_by_ops = {"indexes"}
    spec_defaults = EdgePhysicalSpec(source="_", target="_").to_dict(
        skip_defaults=False
    )

    def _comparable(profile: DatabaseProfile) -> dict[str, Any]:
        data = profile.to_dict(skip_defaults=False)
        data.pop("vertex_indexes", None)
        # Authored by `set_native_inverses`.
        data.pop("native_inverses", None)
        specs = []
        for spec in data.get("edge_specs") or []:
            rest = {k: v for k, v in spec.items() if k not in authored_by_ops}
            # A spec carrying nothing beyond what the ops author is, for this
            # comparison, the same as no spec: the index ops create and empty
            # exactly such specs.
            if all(
                rest.get(k) == spec_defaults.get(k)
                for k in rest
                if k not in {"source", "target", "relation"}
            ):
                continue
            specs.append(json.dumps(rest, sort_keys=True))
        data["edge_specs"] = sorted(specs)
        return data

    left, right = _comparable(base_profile), _comparable(target_profile)
    return sorted(
        key for key in set(left) | set(right) if left.get(key) != right.get(key)
    )


# -- accessors ----------------------------------------------------------


def _vertices(manifest: GraphManifest) -> dict[str, Vertex]:
    schema = manifest.graph_schema
    if schema is None:
        return {}
    return {v.name: v for v in schema.core_schema.vertex_config.vertices}


def _edges(manifest: GraphManifest) -> dict[tuple[str, str, str | None], Edge]:
    schema = manifest.graph_schema
    if schema is None:
        return {}
    return {
        (e.source, e.target, e.relation): e
        for e in schema.core_schema.edge_config.edges
    }


def _profile(manifest: GraphManifest) -> DatabaseProfile | None:
    schema = manifest.graph_schema
    return None if schema is None else schema.db_profile


def _edge_specs(profile: DatabaseProfile) -> dict[EdgePhysicalKey, EdgePhysicalSpec]:
    """Physical specs keyed by their full physical key, ``purpose`` included.

    Keying on the full key is what keeps a ``purpose`` variant distinct from the
    base spec of the same triple: an index diff addressed without the purpose
    would be applied to the wrong spec on replay.
    """
    return {spec.physical_key: spec for spec in profile.edge_specs}


def _edge_index_entry(
    key: EdgePhysicalKey,
    *,
    indexes: list[Index] | None = None,
    fields: list[list[str]] | None = None,
) -> EdgeIndexEntry:
    return EdgeIndexEntry(
        source=key[0],
        target=key[1],
        relation=key[2],
        purpose=key[3],
        indexes=indexes or [],
        properties=fields or [],
    )


def _renamed_vertex_names(manifest: GraphManifest, hints: RenameHints) -> set[str]:
    return {hints.vertices.get(name, name) for name in _vertices(manifest)}


def _vertices_after_renames(
    manifest: GraphManifest, hints: RenameHints
) -> dict[str, Vertex]:
    return {
        hints.vertices.get(name, name): vertex
        for name, vertex in _vertices(manifest).items()
    }


def _renamed_edge_id(
    edge_id: tuple[str, str, str | None], hints: RenameHints
) -> tuple[str, str, str | None]:
    source, target, relation = edge_id
    return (
        hints.vertices.get(source, source),
        hints.vertices.get(target, target),
        hints.relations.get(relation, relation) if relation else relation,
    )


def _edges_after_renames(
    manifest: GraphManifest, hints: RenameHints
) -> dict[tuple[str, str, str | None], Edge]:
    return {
        _renamed_edge_id(edge_id, hints): edge
        for edge_id, edge in _edges(manifest).items()
    }


def _type_of(field: Any) -> Any:
    value = getattr(field, "type", None)
    return getattr(value, "value", value)


def _type_spec(field: Any) -> dict[str, Any]:
    item = getattr(field, "item_type", None)
    return {
        "type": _type_of(field),
        "item_type": getattr(item, "value", item),
    }


def _identity_key(vertex: Vertex) -> tuple:
    return (
        vertex.identity_mode,
        tuple(vertex.identity),
        tuple(sorted(vertex.hash_identity_properties)),
        None
        if vertex.identity_funnel is None
        else str(canonical_payload(vertex.identity_funnel)),
    )


def _identity_target(vertex: Vertex) -> dict[str, Any]:
    if vertex.identity_funnel is not None:
        target: dict[str, Any] = {
            "mode": "funnel",
            "funnel": vertex.identity_funnel.to_dict(skip_defaults=False),
        }
        if vertex.identity and vertex.identity[0] != SYNTHETIC_ID_FIELD:
            target["digest_property"] = vertex.identity[0]
        return target
    if vertex.hash_identity_properties:
        return {"mode": "hash", "hash_from": list(vertex.hash_identity_properties)}
    if vertex.assigned:
        return {"mode": "assigned"}
    if vertex.blank:
        return {"mode": "blank"}
    return {"mode": "natural", "identity": list(vertex.identity)}


def _secondary_key(secondary: Any) -> tuple:
    return (secondary.name, tuple(sorted(secondary.properties)))


def _residual(replayed: GraphManifest, target: GraphManifest) -> str:
    """A short description of what still differs after replay."""
    parts: list[str] = []
    replayed_vertices, target_vertices = _vertices(replayed), _vertices(target)
    if set(replayed_vertices) != set(target_vertices):
        parts.append(
            f"vertices {sorted(set(replayed_vertices) ^ set(target_vertices))}"
        )
    replayed_edges, target_edges = _edges(replayed), _edges(target)
    if set(replayed_edges) != set(target_edges):
        parts.append(f"edges {sorted(set(replayed_edges) ^ set(target_edges))}")
    for name, vertex in target_vertices.items():
        other = replayed_vertices.get(name)
        if other is not None and other.to_minimal_canonical_dict() != (
            vertex.to_minimal_canonical_dict()
        ):
            parts.append(f"vertex '{name}' differs")
    return "; ".join(parts) or "manifest blocks differ"


__all__ = [
    "RenameHints",
    "diff_manifests",
    "diff_manifests_verified",
]
