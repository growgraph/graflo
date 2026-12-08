"""The laws of the manifest ops: how each applies, what it writes and reads, how it is undone."""

from __future__ import annotations

import logging
from typing import Any

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.refusal import OpRefusal

from .. import ops
from ..apply import _revalidate_db_profile, prune_bindings_for_resources
from ..footprint import (
    INGESTION,
    NAMESPACES,
    PROFILE,
    SPEC,
    RelationAliases,
    Slot,
    _reads_nothing,
    _whole_manifest_writes,
    edge_field_slot,
    edge_slot,
    field_slot,
    relation_slot,
    resource_slot,
    vertex_slot,
    wired_resources,
)
from ..ops import (
    ManifestOp,
    ProjectManifestOp,
    RemoveVerticesOp,
    SanitizeOp,
    SetBindingsOp,
    SetDbProfileOp,
)
from ..project import compute_projection
from ..refusal_subjects import names
from ..refusal_subjects import names as name_subjects
from ..sanitize import assign_physical_names
from . import register
from ._shared import _native_inverse_reads, apply_remove_edge_ids
from .vertices import apply_remove_vertices

logger = logging.getLogger(__name__)


def _apply_keep_resources(manifest: GraphManifest, allowed: set[str]) -> None:
    """Retain only ingestion resources (and bindings rows) in *allowed*."""
    if manifest.ingestion_model is None:
        return
    present = {resource.name for resource in manifest.ingestion_model.resources}
    missing = allowed - present
    if missing:
        raise OpRefusal(
            f"keep_resources not found on ingestion_model: {sorted(missing)}",
            check="unknown-resource",
            subjects=name_subjects(missing),
        )
    manifest.ingestion_model.resources = [
        resource
        for resource in manifest.ingestion_model.resources
        if resource.name in allowed
    ]
    manifest.ingestion_model = IngestionModel.model_validate(
        manifest.ingestion_model.to_dict(skip_defaults=False)
    )
    prune_bindings_for_resources(manifest, present - allowed)
    if not manifest.ingestion_model.resources:
        raise OpRefusal(
            "project_manifest would leave ingestion_model.resources empty; aborting.",
            check="not-applicable",
            subjects=("ingestion_model",),
        )


def apply_project_manifest(manifest: GraphManifest, op: ProjectManifestOp) -> None:
    """Project manifest to surviving vertices/edges with consistent cascade.

    A resource the cascade shortened is kept trimmed, with a warning naming it,
    or dropped under ``partial_resources="drop"``.
    """
    from ..canonicalize import canonical_payload

    before = (
        {r.name: canonical_payload(r) for r in manifest.ingestion_model.resources}
        if manifest.ingestion_model is not None
        else {}
    )
    plan = compute_projection(manifest, op)
    if plan.removed_edge_ids:
        apply_remove_edge_ids(manifest, plan.removed_edge_ids)
    if plan.removed_vertices:
        apply_remove_vertices(
            manifest,
            RemoveVerticesOp(names=sorted(plan.removed_vertices)),
        )
    if manifest.ingestion_model is None:
        return
    present = [r.name for r in manifest.ingestion_model.resources]
    allowed = set(op.keep_resources) if op.keep_resources is not None else set(present)
    trimmed = sorted(
        r.name
        for r in manifest.ingestion_model.resources
        if r.name in allowed
        and r.name in before
        and canonical_payload(r) != before[r.name]
    )
    if trimmed and op.partial_resources == "drop":
        allowed -= set(trimmed)
    elif trimmed:
        logger.warning(
            "project_manifest trimmed resources %s to the kept types; they still "
            "read their sources. Set partial_resources='drop' to remove them.",
            trimmed,
        )
    if allowed != set(present):
        _apply_keep_resources(manifest, allowed)


def apply_sanitize(manifest: GraphManifest, op: SanitizeOp) -> None:
    """Record the target flavor's physical names in the profile, in place.

    Only ``schema.db_profile`` changes: vertex storage names, relation names
    and vertex/edge property names the flavor cannot store get a stored name
    there (see :func:`~graflo.architecture.evolution.sanitize.assign_physical_names`).
    The logical schema and the ingestion model are untouched, so documents keep
    their logical keys and the writer translates them at the database call.
    """
    from graflo.db.util import load_reserved_words

    if manifest.graph_schema is None:
        return

    schema = manifest.graph_schema
    if op.reserved_words is not None:
        reserved_words = {word.upper() for word in op.reserved_words}
    else:
        reserved_words = load_reserved_words(op.db_flavor)

    assign_physical_names(schema, reserved_words, db_flavor=op.db_flavor)
    schema.db_profile = _revalidate_db_profile(schema.db_profile)
    schema.finish_init()


def _set_bindings_writes(
    op: ops.SetBindingsOp, base: GraphManifest | None
) -> set[Slot]:
    return {("bindings",)}


def _set_db_profile_writes(
    op: ops.SetDbProfileOp, base: GraphManifest | None
) -> set[Slot]:
    # It replaces the whole profile, the parts kept under their elements
    # included: those it sets and, given the base, those it drops. A part the
    # other side adds is seen through that op's read of the profile.
    slots: set[Slot] = {PROFILE} | _profile_parts(op.profile)
    if base is not None and base.graph_schema is not None:
        slots |= _profile_parts(base.graph_schema.db_profile)
    return slots


def _profile_parts(profile: Any) -> set[Slot]:
    """The slots of a profile's indexes, edge specs and native inverses."""
    slots: set[Slot] = {(*vertex_slot(v), "index") for v in profile.vertex_indexes}
    slots |= {
        (*edge_slot(s.source, s.target, s.relation), SPEC) for s in profile.edge_specs
    }
    slots |= {(*relation_slot(r), "native_inverse") for r in profile.native_inverses}
    return slots


def _sanitize_writes(op: ops.SanitizeOp, base: GraphManifest | None) -> set[Slot]:
    # Writes physical names into the profile and nothing else; what it reads
    # is every name in the schema (`_sanitize_reads`).
    return {PROFILE}


def _set_bindings_reads(
    op: ops.SetBindingsOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    # A binding is refused unless the resource it wires exists, and that is
    # checked only once an ingestion block exists: creating one is a write here.
    if op.bindings is None:
        return set()
    wired = {resource_slot(name) for name in wired_resources(op.bindings)}
    return (wired | {INGESTION}) if wired else set()


def _profile_names(profile: Any) -> set[Slot]:
    """The vertex, field, edge and relation slots a database profile names."""
    names: set[Slot] = {vertex_slot(vertex) for vertex in profile.vertex_storage_names}
    for vertex, renames in profile.vertex_property_names.items():
        names |= {vertex_slot(vertex)} | {field_slot(vertex, f) for f in renames}
    for vertex, indexes in profile.vertex_indexes.items():
        names.add(vertex_slot(vertex))
        names |= {field_slot(vertex, f) for index in indexes for f in index.fields}
    for spec in profile.edge_specs:
        edge = (spec.source, spec.target, spec.relation)
        fields = {f for index in spec.indexes for f in index.fields}
        fields |= set(spec.property_names)
        names |= {edge_slot(*edge), vertex_slot(spec.source), vertex_slot(spec.target)}
        names |= {(*edge_field_slot(*edge), f) for f in fields}
    defaults = profile.default_property_values
    if defaults is not None:
        for vertex, values in defaults.vertices.items():
            names |= {vertex_slot(vertex)} | {field_slot(vertex, f) for f in values}
        for entry in defaults.edges:
            edge = (entry.source, entry.target, entry.relation)
            names |= {
                edge_slot(*edge),
                vertex_slot(entry.source),
                vertex_slot(entry.target),
            }
            names |= {(*edge_field_slot(*edge), f) for f in entry.values}
    names |= {relation_slot(relation) for relation in profile.native_inverses}
    return names


def _set_db_profile_reads(
    op: ops.SetDbProfileOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads = _profile_names(op.profile)
    for relation in op.profile.native_inverses:
        reads |= _native_inverse_reads(base, relation, aliases)
    return reads


def _sanitize_reads(
    op: ops.SanitizeOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    # The stored names it records depend on every name present -- a reserved
    # word, or a collision within a namespace -- so any type, relation or
    # property added, renamed or removed beside it changes what it records.
    return set(NAMESPACES)


def _invert_set_bindings(
    op: SetBindingsOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the bindings block the op replaced.

    Total: the op sets the block to a value or to ``None``, and the inverse
    sets it back to whatever is there now -- including ``None``, which is why
    the field is optional rather than required.
    """
    del op
    current = manifest.bindings
    return SetBindingsOp(
        bindings=current.model_copy(deep=True) if current is not None else None
    )


def _invert_set_db_profile(
    op: SetDbProfileOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the database profile the op replaced."""
    del op
    schema = manifest.graph_schema
    if schema is None:
        return None
    return SetDbProfileOp(profile=schema.db_profile.model_copy(deep=True))


def apply_set_bindings(manifest: GraphManifest, op: SetBindingsOp) -> None:
    """Replace the manifest's bindings block.

    With an ingestion block, every resource the new bindings name must be one
    of its resources.
    """
    candidate = manifest.model_copy(update={"bindings": op.bindings})
    if dangling := candidate.dangling_bound_resources():
        raise OpRefusal(
            f"set_bindings: bindings name unknown resources: {dangling}",
            check="unknown-resource",
            subjects=names(dangling),
        )
    manifest.bindings = (
        op.bindings.model_copy(deep=True) if op.bindings is not None else None
    )


def apply_set_db_profile(manifest: GraphManifest, op: SetDbProfileOp) -> None:
    """Replace the schema's database profile."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "set_db_profile requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    schema.db_profile = op.profile.model_copy(deep=True)
    schema.finish_init()


register(
    ops.SetBindingsOp,
    apply=apply_set_bindings,
    writes=_set_bindings_writes,
    reads=_set_bindings_reads,
    invert=_invert_set_bindings,
)


register(
    ops.SetDbProfileOp,
    apply=apply_set_db_profile,
    writes=_set_db_profile_writes,
    reads=_set_db_profile_reads,
    invert=_invert_set_db_profile,
)


register(
    ops.ProjectManifestOp,
    apply=apply_project_manifest,
    writes=_whole_manifest_writes,
    reads=_reads_nothing,
    irreversible="projection drops elements outright",
    rewrites_ingestion=True,
)


register(
    ops.SanitizeOp,
    apply=apply_sanitize,
    writes=_sanitize_writes,
    reads=_sanitize_reads,
    irreversible="the profile names it replaces are not recorded",
    rewrites_ingestion=True,
)
