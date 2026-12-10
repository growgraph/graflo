"""The laws of the inverses ops: how each applies, what it writes and reads, how it is undone."""

from __future__ import annotations

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.ingestion.steps import (
    EdgeActorConfig,
    EdgeLinkConfig,
)
from graflo.architecture.contract.ingestion.steps.ref import find_edge_step
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types.edge_derivation import EdgeDerivation
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema import Schema
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.edge import (
    EdgeConfig,
    inverse_map,
    normalize_inverse_table,
)
from graflo.architecture.schema.inverse_realization import inverse_emission_refusal

from .. import ops
from ..apply import _revalidate_db_profile
from ..db_profile import apply_inverse_edges_to_db_profile
from ..footprint import (
    WHOLE_MANIFEST,
    RelationAliases,
    Slot,
    _reads_nothing,
    _reads_profile,
    _relation_members,
    relation_slot,
    resource_slot,
)
from ..ingestion import set_emit_inverse_flags
from ..inverse_edges import (
    mirror_resource_selectors,
    plan_inverse_edges,
    plan_inverse_emission,
)
from ..ops import (
    AddInverseEdgesOp,
    DeclareEdgeInversesOp,
    ManifestOp,
    RemoveEdgesOp,
    RetractEdgeInversesOp,
    SetInverseEmissionOp,
    SetNativeInversesOp,
)
from ..refusal_subjects import edge_subject, names
from ..refusal_subjects import names as name_subjects
from . import register
from ._shared import (
    _cascading,
    _native_inverse_reads,
    _profile,
    _relation_endpoints,
    _selectors,
)


def _replace_edge_config(schema: Schema, edge_config: EdgeConfig) -> None:
    schema.core_schema = CoreSchema(
        vertex_config=schema.core_schema.vertex_config, edge_config=edge_config
    )


def apply_declare_edge_inverses(
    manifest: GraphManifest, op: DeclareEdgeInversesOp
) -> None:
    """Record inverse pairs and symmetric relations; creates no edge.

    Restating a declaration, in either order, is a no-op; giving a relation a
    second inverse is refused by the one table rule.
    """
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "declare_edge_inverses requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )
    edge_config = schema.core_schema.edge_config
    inverses, symmetric = normalize_inverse_table(
        [(p.relation, p.inverse) for p in edge_config.inverses]
        + list(op.inverses.items()),
        [*edge_config.symmetric, *op.symmetric],
        kind="declare_edge_inverses",
    )
    _replace_edge_config(
        schema,
        EdgeConfig(
            edges=list(edge_config.edges), inverses=inverses, symmetric=symmetric
        ),
    )
    schema.finish_init()


def _steps_mirroring(
    manifest: GraphManifest, relations: set[str]
) -> list[tuple[str, str]]:
    """Flagged steps that name exactly one edge of ``relations``: ``(resource:ref, relation)``.

    Such a step is refused at load once its relation has no declared pair, so a
    retraction that leaves one behind would produce a manifest that does not
    load. A flagged step whose relation comes from the data simply stops
    mirroring the retracted pair, and is not reported.
    """
    from graflo.architecture.contract.ingestion.steps.ref import iter_edge_steps

    if manifest.ingestion_model is None:
        return []
    return [
        (f"{resource.name}:{view.ref}", view.static_edge_id[2])
        for resource in manifest.ingestion_model.resources
        for view in iter_edge_steps(resource.pipeline)
        if view.emit_inverse
        and view.static_edge_id is not None
        and view.static_edge_id[2] in relations
    ]


def apply_retract_edge_inverses(
    manifest: GraphManifest, op: RetractEdgeInversesOp
) -> None:
    """Withdraw declarations by relation name; refused while a native inverse realizes one."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "retract_edge_inverses requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )
    edge_config = schema.core_schema.edge_config
    declared = inverse_map(edge_config.inverses, edge_config.symmetric)
    unknown = sorted(set(op.relations) - set(declared))
    if unknown:
        raise OpRefusal(
            f"retract_edge_inverses: no declared inverse for relations: {unknown}",
            check="unknown-inverse",
            subjects=name_subjects(unknown),
        )
    retracted = {name for r in op.relations for name in (r, declared[r])}
    native = sorted(retracted & set(schema.db_profile.native_inverses))
    if native:
        raise OpRefusal(
            "retract_edge_inverses: pairs are still realized by native inverses of "
            f"{native}; withdraw them first (set_native_inverses enabled=false)",
            check="still-referenced",
            subjects=name_subjects(native),
        )
    mirroring = _steps_mirroring(manifest, retracted)
    if mirroring:
        feeding = [step for step, _ in mirroring]
        raise OpRefusal(
            "retract_edge_inverses: edge steps still mirror these relations into "
            f"their inverse (emit_inverse): {feeding}; clear the flags first "
            "(set_inverse_emission enabled=false), or remove the inverse edges "
            "(remove_edges), which clears them",
            check="still-referenced",
            subjects=name_subjects({relation for _, relation in mirroring}),
        )
    _replace_edge_config(
        schema,
        EdgeConfig(
            edges=list(edge_config.edges),
            inverses=[
                pair.model_copy(deep=True)
                for pair in edge_config.inverses
                if pair.relation not in retracted
            ],
            symmetric=[name for name in edge_config.symmetric if name not in retracted],
        ),
    )
    schema.finish_init()


def apply_add_inverse_edges(manifest: GraphManifest, op: AddInverseEdgesOp) -> None:
    """Realize declared inverses as explicit edges across schema, profile and ingestion."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "add_inverse_edges requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )
    edge_config = schema.core_schema.edge_config

    relation_map, added = plan_inverse_edges(schema, op.relations)
    created = {edge.edge_id for edge in added}
    new_edges = [*edge_config.edges, *added]

    _replace_edge_config(schema, edge_config.with_edges(new_edges))
    apply_inverse_edges_to_db_profile(schema.db_profile, relation_map, created)
    schema.db_profile = _revalidate_db_profile(schema.db_profile)
    schema.finish_init()

    if manifest.ingestion_model is None or not created:
        return

    from graflo.architecture.contract.ingestion.resource import Resource

    from ..ingestion import set_emit_inverse_flags

    # Which steps mirror is decided against the pipelines as they are; the
    # selectors are extended first because they do not move step positions.
    emission = plan_inverse_emission(manifest, relation_map, created)
    manifest.ingestion_model.resources = [
        Resource.model_validate(
            mirror_resource_selectors(
                resource.to_dict(skip_defaults=False), relation_map, created
            )
        )
        for resource in manifest.ingestion_model.resources
    ]
    manifest.ingestion_model = IngestionModel.model_validate(
        manifest.ingestion_model.to_dict(skip_defaults=False)
    )
    if emission:
        set_emit_inverse_flags(manifest, emission, True)


@_cascading
def _add_inverse_edges_writes(
    op: ops.AddInverseEdgesOp, base: GraphManifest | None
) -> set[Slot]:
    if op.relations is None:
        # Realizes whatever is paired when it runs: its reach is the inverse
        # table, every paired relation's edges and their directions, none of
        # which the op names. Conservatively, the whole manifest.
        return {WHOLE_MANIFEST}
    slots = {relation_slot(relation) for relation in op.relations}
    # The inverse edges land under each relation's declared partner.
    for relation in op.relations:
        if (inverse := _declared_inverse(base, relation)) is not None:
            slots.add(relation_slot(inverse))
    return slots


def _declare_edge_inverses_writes(
    op: ops.DeclareEdgeInversesOp, base: GraphManifest | None
) -> set[Slot]:
    slots: set[Slot] = set()
    for relation, inverse in op.inverses.items():
        slots |= {
            (*relation_slot(relation), "inverse"),
            (*relation_slot(inverse), "inverse"),
        }
    slots |= {(*relation_slot(name), "inverse") for name in op.symmetric}
    return slots


def _retract_edge_inverses_writes(
    op: ops.RetractEdgeInversesOp, base: GraphManifest | None
) -> set[Slot]:
    return {(*relation_slot(relation), "inverse") for relation in op.relations}


def _set_native_inverses_writes(
    op: ops.SetNativeInversesOp, base: GraphManifest | None
) -> set[Slot]:
    return {(*relation_slot(relation), "native_inverse") for relation in op.relations}


def _set_inverse_emission_writes(
    op: ops.SetInverseEmissionOp, base: GraphManifest | None
) -> set[Slot]:
    # Steps are addressed by position, and a position is only meaningful
    # against the pipeline it was read from: one slot per resource.
    return {resource_slot(name) for name in op.steps}


def _declared_inverse(base: GraphManifest | None, relation: str) -> str | None:
    """The inverse *relation* is paired with in *base*, if any."""
    if base is None or base.graph_schema is None:
        return None
    return base.graph_schema.core_schema.edge_config.inverse_of(relation)


def _add_inverse_edges_reads(
    op: ops.AddInverseEdgesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for relation in op.relations or []:
        reads |= _relation_endpoints(base, relation, aliases)
        # It adds edges to the inverse relation, unless one is there already.
        inverse = _declared_inverse(base, relation)
        if inverse is not None:
            reads |= _relation_endpoints(base, inverse, aliases)
            reads |= _relation_members(inverse, aliases)
    return reads


@_reads_profile
def _set_native_inverses_reads(
    op: ops.SetNativeInversesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for relation in op.relations or []:
        reads |= _native_inverse_reads(base, relation, aliases)
    return reads


def _retract_edge_inverses_reads(
    op: ops.RetractEdgeInversesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    # A declaration lapses with the edges of its pair, and retracting a lapsed
    # one is refused: it reads the edges and endpoints of both relations.
    reads: set[Slot] = set()
    for relation in op.relations:
        inverse = _declared_inverse(base, relation)
        for name in {relation} if inverse is None else {relation, inverse}:
            reads |= _relation_endpoints(base, name, aliases)
            reads |= _relation_members(name, aliases)
    return reads


def _declare_edge_inverses_reads(
    op: ops.DeclareEdgeInversesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for relation in [*op.inverses, *op.inverses.values(), *op.symmetric]:
        reads |= _relation_endpoints(base, relation, aliases)
        # A pair is refused unless its relations have edges.
        reads |= _relation_members(relation, aliases)
    for relation in op.symmetric:
        # ... and a symmetric relation unless every edge of it is undirected.
        reads |= {
            (*slot, "directed")
            for slot in _relation_endpoints(base, relation, aliases)
            if slot[0] == "relation"
        }
    return reads


def _invert_declare_edge_inverses(
    op: DeclareEdgeInversesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Retract exactly the declarations the op newly made."""
    schema = manifest.graph_schema
    edge_config = None if schema is None else schema.core_schema.edge_config
    declared = (
        {}
        if edge_config is None
        else inverse_map(edge_config.inverses, edge_config.symmetric)
    )
    # Naming both sides of one pair is a valid retraction, so no pair dedup.
    relations = sorted(
        {relation for relation in op.inverses if relation not in declared}
        | {name for name in op.symmetric if name not in declared}
    )
    return RetractEdgeInversesOp(relations=relations) if relations else None


def _invert_retract_edge_inverses(
    op: RetractEdgeInversesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Re-declare the retracted pairs and symmetric relations."""
    schema = manifest.graph_schema
    if schema is None:
        return None
    edge_config = schema.core_schema.edge_config
    named = set(op.relations)
    pairs = {
        pair.relation: pair.inverse
        for pair in edge_config.inverses
        if pair.relation in named or pair.inverse in named
    }
    symmetric = [name for name in edge_config.symmetric if name in named]
    if not pairs and not symmetric:
        return None
    return DeclareEdgeInversesOp(inverses=pairs, symmetric=symmetric)


def _invert_add_inverse_edges(
    op: AddInverseEdgesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Remove exactly the edges the forward op creates against this pre-state.

    Planned by the forward op's own derivation, so an inverse edge that already
    existed, or one realized natively, is accounted for the same way both ways.
    The declared pairs are not the op's to undo: it never declares.
    """
    from ..inverse_edges import plan_inverse_edges

    if manifest.graph_schema is None:
        return None
    try:
        _, created = plan_inverse_edges(manifest.graph_schema, op.relations)
    except ValueError:
        return None
    if not created:
        return None
    return RemoveEdgesOp(edges=_selectors(created))


def _invert_set_native_inverses(
    op: SetNativeInversesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the prior state of the selected relations that actually change."""
    profile = _profile(manifest)
    if profile is None:
        return None
    changed = [
        relation
        for relation in op.relations
        if profile.has_native_inverse(relation) != op.enabled
    ]
    if not changed:
        return None
    return SetNativeInversesOp(relations=changed, enabled=not op.enabled)


def _invert_set_inverse_emission(
    op: SetInverseEmissionOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the prior flag of the addressed steps that actually change."""
    from graflo.architecture.contract.ingestion.steps.ref import find_edge_step

    ingestion = manifest.ingestion_model
    if ingestion is None:
        return None
    by_name = {resource.name: resource for resource in ingestion.resources}
    changed: dict[str, list] = {}
    for name, refs in op.steps.items():
        resource = by_name.get(name)
        if resource is None:
            return None
        flipped = [
            ref
            for ref in refs
            if (view := find_edge_step(resource.pipeline, ref)) is not None
            and view.emit_inverse != op.enabled
        ]
        if flipped:
            changed[name] = flipped
    if not changed:
        return None
    return SetInverseEmissionOp(steps=changed, enabled=not op.enabled)


def _selects_by_lookup_key(step: EdgeActorConfig | EdgeLinkConfig) -> bool:
    """Whether *step* matches an endpoint on something other than its identity.

    The writer registers swapped selectors per edge id, so an inverse known only
    per document cannot carry them.
    """
    return EdgeDerivation(
        source_match=step.source_match, target_match=step.target_match
    ).uses_secondary_identity()


def apply_set_inverse_emission(
    manifest: GraphManifest, op: SetInverseEmissionOp
) -> None:
    """Set or clear ``emit_inverse`` on edge steps addressed by position.

    Enabling a step that names exactly one edge is checked against the schema
    here, in the op's own words, rather than left to the next manifest load: the
    relation needs a declared pair, must not be symmetric, and its inverse edge
    must be declared.
    """
    ingestion = manifest.ingestion_model
    if ingestion is None:
        raise OpRefusal(
            "set_inverse_emission requires ingestion_model",
            check="missing-block",
            subjects=("ingestion_model",),
        )
    schema = manifest.graph_schema
    if op.enabled and schema is not None:
        edge_config = schema.core_schema.edge_config
        by_name = {resource.name: resource for resource in ingestion.resources}
        for name, refs in op.steps.items():
            resource = by_name.get(name)
            if resource is None:
                continue
            for ref in refs:
                view = find_edge_step(resource.pipeline, ref)
                if view is None:
                    continue
                static = view.static_edge_id
                if static is None:
                    if _selects_by_lookup_key(view.payload):
                        raise OpRefusal(
                            f"set_inverse_emission: resource {name!r} step {ref} "
                            "takes its relation or endpoints from the data and "
                            "matches an endpoint by a lookup key; write the "
                            "inverse with a step of its own",
                            check="not-applicable",
                            subjects=(f"{name}:{ref}",),
                        )
                    continue
                refusal = inverse_emission_refusal(edge_config, static)
                if refusal is not None:
                    kind, reason = refusal
                    raise OpRefusal(
                        f"set_inverse_emission: resource {name!r} step {ref} "
                        f"writes {static}: {reason}",
                        check=kind,
                        subjects=(f"{name}:{ref}", edge_subject(*static)),
                    )
    set_emit_inverse_flags(manifest, op.steps, op.enabled)


def apply_set_native_inverses(manifest: GraphManifest, op: SetNativeInversesOp) -> None:
    """Add relations to, or withdraw them from, ``db_profile.native_inverses``.

    The rules (declared pair, not symmetric, no explicit inverse edges, one
    physical edge type, TigerGraph) are the schema's own and are checked by
    :meth:`Schema.finish_init`; this op only names itself in the refusal.
    """
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "set_native_inverses requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    known = {
        edge.relation
        for edge in schema.core_schema.edge_config.edges
        if edge.relation is not None
    }
    unknown = sorted(set(op.relations) - known)
    if unknown:
        raise OpRefusal(
            f"set_native_inverses: unknown relations: {unknown}",
            check="unknown-relation",
            subjects=names(unknown),
        )

    profile = schema.db_profile
    current = set(profile.native_inverses)
    selected = set(op.relations)
    profile.native_inverses = sorted(
        current | selected if op.enabled else current - selected
    )
    try:
        schema.finish_init()
    except ValueError as exc:
        raise OpRefusal(
            f"set_native_inverses: {exc}",
            check="invalid-result",
            subjects=names(op.relations),
        ) from exc


def _pairs_summary(op: ops.SetNativeInversesOp | ops.AddInverseEdgesOp) -> str:
    """The relations whose pairs the op stores, or every pair."""
    relations = op.relations if op.relations is not None else ["<every pair>"]
    suffix = "" if getattr(op, "enabled", True) else " (withdraw)"
    return ", ".join(relations) + suffix


def _set_inverse_emission_summary(op: ops.SetInverseEmissionOp) -> str:
    """The steps whose emission the op sets."""
    where = ", ".join(
        f"{name}:{ref}" for name, refs in op.steps.items() for ref in refs
    )
    return where + ("" if op.enabled else " (clear)")


def _declare_edge_inverses_summary(op: ops.DeclareEdgeInversesOp) -> str:
    """The symmetric relations and the pairs the op declares."""
    return ", ".join([*op.symmetric, *(f"{a}<->{b}" for a, b in op.inverses.items())])


def _retract_edge_inverses_summary(op: ops.RetractEdgeInversesOp) -> str:
    """The relations whose declarations the op retracts."""
    return ", ".join(op.relations)


register(
    ops.DeclareEdgeInversesOp,
    summary=_declare_edge_inverses_summary,
    apply=apply_declare_edge_inverses,
    writes=_declare_edge_inverses_writes,
    reads=_declare_edge_inverses_reads,
    invert=_invert_declare_edge_inverses,
)


register(
    ops.RetractEdgeInversesOp,
    summary=_retract_edge_inverses_summary,
    apply=apply_retract_edge_inverses,
    writes=_retract_edge_inverses_writes,
    reads=_retract_edge_inverses_reads,
    invert=_invert_retract_edge_inverses,
)


register(
    ops.AddInverseEdgesOp,
    summary=_pairs_summary,
    apply=apply_add_inverse_edges,
    writes=_add_inverse_edges_writes,
    reads=_add_inverse_edges_reads,
    invert=_invert_add_inverse_edges,
    rewrites_ingestion=True,
)


register(
    ops.SetNativeInversesOp,
    summary=_pairs_summary,
    apply=apply_set_native_inverses,
    writes=_set_native_inverses_writes,
    reads=_set_native_inverses_reads,
    invert=_invert_set_native_inverses,
)


register(
    ops.SetInverseEmissionOp,
    summary=_set_inverse_emission_summary,
    apply=apply_set_inverse_emission,
    writes=_set_inverse_emission_writes,
    reads=_reads_nothing,
    invert=_invert_set_inverse_emission,
    split=(("steps", "keys"),),
    rewrites_ingestion=True,
)
