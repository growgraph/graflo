"""The laws of the vertices ops: how each applies, what it writes and reads, how it is undone."""

from __future__ import annotations

import logging
from collections.abc import Collection
from typing import Any

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema import Schema
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.hierarchy import (
    rewrite_vertex_refs,
    spliced_superclasses,
    spliced_superproperties,
)
from graflo.architecture.schema.vertex import (
    Field,
    Vertex,
    VertexConfig,
)

from .. import ops
from ..apply import (
    _rebuild_ingestion_with_pipeline_rewrite,
    _revalidate_db_profile,
    name_referenced_positional_secondaries,
    prune_bindings_for_resources,
    relabel_vertex_fields,
)
from ..db_profile import (
    apply_field_rename_to_db_profile,
    apply_vertex_merge_to_db_profile,
    apply_vertex_removal_to_db_profile,
    retain_native_inverses,
)
from ..footprint import (
    RelationAliases,
    Slot,
    _reads_nothing,
    field_slot,
    vertex_slot,
)
from ..merge_core import (
    merge_vertex_models,
    redirect_and_merge_edges,
    refuse_disagreeing_keys,
)
from ..ops import (
    AddVertexPropertiesOp,
    AddVerticesOp,
    ManifestOp,
    MergeVerticesOp,
    RemoveVertexPropertiesOp,
    RemoveVerticesOp,
    RenameVertexPropertiesOp,
    RenameVerticesOp,
)
from ..ops.accept import accepts
from ..refusal_subjects import names, prop_subject
from ..refusal_subjects import names as name_subjects
from ..rewrite import (
    pipeline_mentions_any_vertex,
    rewrite_remove_vertex_properties_in_pipeline,
    rewrite_remove_vertices_in_pipeline,
    rewrite_vertex_field_names_in_pipeline,
    rewrite_vertex_names_in_pipeline,
    rewrite_vertex_names_in_value,
)
from ..source_pruning import prune_sources_for_removed
from . import register
from ._shared import (
    _apply_rename_entities,
    _cascading,
    _describe_merge_impact,
    _drop_dead_resources,
    _edge_id_from_resource_spec,
    _flip,
    _pruning,
    _refuse_folding_renames,
    _refuse_redeclaration,
    _relations_of,
    _self_relation_subjects,
    _superclass_reads,
    _validate_rename_against_existing,
    _vertices,
)

logger = logging.getLogger(__name__)


def _prune_ingestion_for_removed_vertices(
    im: IngestionModel, removed: set[str], *, surviving: set[str]
) -> None:
    """Trim each resource step-wise; drop one only when nothing in it is left.

    A resource survives while its pipeline still produces or references a
    surviving class — and a ``vertex_router`` produces every class the schema
    still declares, table or no table, so it keeps routing the rest. Runtime
    actors are no oracle here: a router builds its children lazily, so before
    ingestion it references nothing.
    """
    from graflo.architecture.contract.ingestion.resource import (
        Resource,
        pipeline_has_unbounded_router,
    )

    def _names_removed(spec: Any) -> bool:
        edge_id = _edge_id_from_resource_spec(spec)
        return edge_id is not None and bool({edge_id[0], edge_id[1]} & removed)

    had_resources = bool(im.resources)
    resources: list[Resource] = []
    for resource in im.resources:
        pipeline = rewrite_remove_vertices_in_pipeline(
            resource.pipeline, removed, declared=surviving | removed
        )
        if not (
            pipeline_mentions_any_vertex(pipeline, surviving)
            or pipeline_has_unbounded_router(pipeline)
        ):
            continue
        payload = resource.to_dict(skip_defaults=False)
        payload["pipeline"] = pipeline
        for key in ("infer_edge_only", "infer_edge_except", "extra_weights"):
            specs = payload.get(key)
            if isinstance(specs, list):
                payload[key] = [spec for spec in specs if not _names_removed(spec)]
        resources.append(Resource.model_validate(payload))
    im.resources = resources

    if had_resources and not im.resources:
        raise OpRefusal(
            "remove_vertices would leave ingestion_model.resources empty; aborting.",
            check="not-applicable",
            subjects=("ingestion_model",),
        )


def apply_remove_vertices(manifest: GraphManifest, op: RemoveVerticesOp) -> None:
    """Mutate *manifest* in place: cascade-remove vertices (schema, ingestion, bindings)."""
    removed = set(op.names)
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "remove_vertices requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    core = schema.core_schema
    missing = removed - core.vertex_config.vertex_set
    if missing:
        raise OpRefusal(
            f"Unknown vertices to remove: {sorted(missing)}",
            check="unknown-vertex",
            subjects=name_subjects(missing),
        )
    # A removed class or relation is spliced out of the hierarchy: what was
    # under it moves under its parents, so the survivors' subsumptions hold.
    parents = spliced_superclasses(core.vertex_config.vertices, removed)
    edges_before = {e.edge_id for e in core.edge_config.edges}
    cascaded = {
        e.edge_id
        for e in core.edge_config.edges
        if e.source in removed or e.target in removed
    }
    edge_parents = spliced_superproperties(core.edge_config.edges, cascaded)

    vertex_config = core.vertex_config.without_vertices(removed)
    for vertex in vertex_config.vertices:
        if vertex.name in parents:
            vertex.subclass_of = parents[vertex.name]
    filtered_edges = [
        e
        for e in core.edge_config.edges
        if e.source not in removed and e.target not in removed
    ]
    for edge in filtered_edges:
        if edge.edge_id in edge_parents:
            edge.subproperty_of = edge_parents[edge.edge_id]
    retain_native_inverses(schema.db_profile, _relations_of(filtered_edges))
    # The profile is pruned in place before the core is set: setting the core
    # validates the profile against it, and a spec of a cascaded edge would name
    # an undeclared edge. Assigning the profile first would normalize it against
    # the old core and derive the removed types' lookup indexes again.
    apply_vertex_removal_to_db_profile(schema.db_profile, removed)
    schema.core_schema = CoreSchema(
        vertex_config=vertex_config,
        edge_config=core.edge_config.with_edges(filtered_edges),
    )
    schema.db_profile = _revalidate_db_profile(schema.db_profile)

    if manifest.ingestion_model is not None:
        resources_before = {r.name for r in manifest.ingestion_model.resources}
        surviving_vertices = set(vertex_config.vertex_set)
        dead = prune_sources_for_removed(
            manifest,
            removed_vertices=removed,
            removed_edges=cascaded,
            declared_vertices=surviving_vertices | removed,
            declared_edges=edges_before,
        )
        _prune_ingestion_for_removed_vertices(
            manifest.ingestion_model,
            removed,
            surviving=surviving_vertices,
        )
        manifest.ingestion_model = IngestionModel.model_validate(
            manifest.ingestion_model.to_dict(skip_defaults=False)
        )
        _drop_dead_resources(manifest, dead, op="remove_vertices")
        surviving = {r.name for r in manifest.ingestion_model.resources}
        prune_bindings_for_resources(manifest, resources_before - surviving)


def _build_merged_vertex_config(
    vc: VertexConfig, sources: list[str], into: str
) -> VertexConfig:
    sset = set(sources)
    if into in sset:
        raise OpRefusal(
            "merge_vertices: `sources` must not include `into`",
            check="invalid-op",
            subjects=(into,),
        )
    missing = sset - vc.vertex_set
    if missing:
        raise OpRefusal(
            f"Unknown source vertices: {sorted(missing)}",
            check="unknown-vertex",
            subjects=name_subjects(missing),
        )

    into_exists = into in vc.vertex_set

    if into_exists:
        merged = merge_vertex_models([vc[into]] + [vc[s] for s in sources], into)
        new_vertices: list[Vertex] = []
        for v in vc.vertices:
            if v.name in sset:
                continue
            if v.name == into:
                new_vertices.append(merged)
            else:
                new_vertices.append(v)
    else:
        merged = merge_vertex_models([vc[s] for s in sources], into)
        new_vertices = [v for v in vc.vertices if v.name not in sset] + [merged]

    keys_to_merge = set(sources)
    if into_exists:
        keys_to_merge.add(into)
    accumulated: list[Any] = []
    for k in sorted(keys_to_merge):
        if k in vc.force_types:
            accumulated.extend(vc.force_types[k])
    seen_ft: set[Any] = set()
    deduped_ft: list[Any] = []
    for x in accumulated:
        if x not in seen_ft:
            seen_ft.add(x)
            deduped_ft.append(x)

    new_force = {k: v for k, v in vc.force_types.items() if k not in sset and k != into}
    if deduped_ft:
        new_force[into] = deduped_ft

    return VertexConfig(
        vertices=rewrite_vertex_refs(new_vertices, {s: into for s in sources}),
        force_types=new_force,
    )


def _rewrite_ingestion_for_merge(
    im: IngestionModel, mapping: dict[str, str], *, declared: Collection[str]
) -> None:
    from graflo.architecture.contract.ingestion.resource import Resource

    new_resources: list[Resource] = []
    for r in im.resources:
        d = r.to_dict(skip_defaults=False)
        d["pipeline"] = rewrite_vertex_names_in_pipeline(
            r.pipeline, mapping, declared=declared
        )
        if d.get("infer_edge_only"):
            d["infer_edge_only"] = rewrite_vertex_names_in_value(
                d["infer_edge_only"], mapping
            )
        if d.get("infer_edge_except"):
            d["infer_edge_except"] = rewrite_vertex_names_in_value(
                d["infer_edge_except"], mapping
            )
        if d.get("extra_weights"):
            d["extra_weights"] = rewrite_vertex_names_in_value(
                d["extra_weights"], mapping
            )
        new_resources.append(Resource.model_validate(d))
    im.resources = new_resources


def apply_merge_vertices(
    manifest: GraphManifest,
    op: MergeVerticesOp,
) -> None:
    """Mutate *manifest* in place: merge source vertices into ``into``."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "merge_vertices requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    sources = list(op.sources)
    into = op.into
    sset = set(sources)
    if into in sset:
        raise OpRefusal(
            "merge_vertices: `into` must not appear in `sources`",
            check="invalid-op",
            subjects=(into,),
        )

    name_referenced_positional_secondaries(manifest, {into, *sources})
    core = schema.core_schema
    members = [*([into] if into in core.vertex_config.vertex_set else []), *sources]
    refuse_disagreeing_keys(
        [core.vertex_config[m] for m in members if m in core.vertex_config.vertex_set],
        into,
    )
    before_edges = list(core.edge_config.edges)
    new_vc = _build_merged_vertex_config(core.vertex_config, sources, into)
    m = {s: into for s in sources}
    merged_edges = redirect_and_merge_edges(core.edge_config.edges, m)

    # The profile is remapped in place before the core is set: setting the core
    # derives the merged type's lookup indexes, which then yield to the indexes
    # the profile carries over instead of being stated twice.
    apply_vertex_merge_to_db_profile(schema.db_profile, sset, into)
    schema.core_schema = CoreSchema(
        vertex_config=new_vc,
        edge_config=core.edge_config.with_edges(merged_edges),
    )
    schema.db_profile = _revalidate_db_profile(schema.db_profile)

    before_resources: list[Any] = []
    if manifest.ingestion_model is not None:
        # The rewrite rebuilds the resource list from dicts and never mutates
        # the old Resource objects, so holding them keeps the pre-merge view.
        before_resources = list(manifest.ingestion_model.resources)
        _rewrite_ingestion_for_merge(
            manifest.ingestion_model, m, declared=core.vertex_config.vertex_set
        )
        manifest.ingestion_model = IngestionModel.model_validate(
            manifest.ingestion_model.to_dict(skip_defaults=False)
        )

    self_relations, fused_levels, advisories = _describe_merge_impact(
        manifest,
        before_edges=before_edges,
        before_resources=before_resources,
        merged=into,
        mapping=m,
    )
    if self_relations and not accepts(op.accept, "self-relation", (into,)):
        raise OpRefusal(
            f"merge_vertices: merging {sorted(sset)} into {into!r} turns edges into "
            f"self-relations: {self_relations}. Both endpoints then share one "
            "accumulator slot, so assembly merges observations that were separate "
            "nodes. "
            "Remove or retarget those edges first, or add `accept: [self-relation]` "
            "to accept it.",
            check="self-relation",
            subjects=_self_relation_subjects(before_edges, m),
        )
    if fused_levels and not accepts(op.accept, "observation-fusion", (into,)):
        raise OpRefusal(
            f"merge_vertices: merging {sorted(sset)} into {into!r} leaves pipeline "
            f"slots producing {into!r} more than once: {fused_levels}. Steps at "
            "one level share an accumulator slot unless they carry distinct "
            "`role`s, so one document that yields both fuses them into a single "
            "node. Give each step its own `role` (and address it from the edge "
            "with `source_role` / `target_role`), split the resource, or add "
            "`accept: [observation-fusion]` if fusing them is the intent.",
            check="observation-fusion",
            subjects=(into,),
        )
    for advisory in advisories:
        logger.warning("merge_vertices: %s", advisory)


def _identity_planes(vertex: Vertex) -> list[tuple[str, set[str]]]:
    """Every field-set that keys *vertex*, named for the error it guards."""
    planes: list[tuple[str, set[str]]] = [
        ("identity", set(vertex.identity)),
        ("hash identity", set(vertex.hash_identity_properties)),
    ]
    if vertex.identity_funnel is not None:
        planes.append(
            (
                "identity funnel",
                {
                    field
                    for branch in vertex.identity_funnel.branches
                    for field in [*branch.fields, *(branch.when_all_present or [])]
                },
            )
        )
    for entry in vertex.secondary_identities:
        planes.append((f"secondary identity {entry.name!r}", set(entry.fields)))
    return planes


def apply_remove_vertex_properties(
    manifest: GraphManifest, op: RemoveVertexPropertiesOp
) -> None:
    """Remove vertex properties and clean up ingestion/db profile references."""
    if not op.removals:
        return
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "remove_vertex_properties requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    unknown_vertices = sorted(
        set(op.removals) - schema.core_schema.vertex_config.vertex_set
    )
    if unknown_vertices:
        raise OpRefusal(
            f"remove_vertex_properties: unknown vertices in removals: {unknown_vertices}",
            check="unknown-vertex",
            subjects=name_subjects(unknown_vertices),
        )

    removals = {vertex_name: set(fields) for vertex_name, fields in op.removals.items()}

    # A name the vertex never declared is a mistake in the change set, as an
    # unknown vertex is: skipping it would record a removal that removed nothing.
    unknown_fields = {
        vertex.name: missing
        for vertex in schema.core_schema.vertex_config.vertices
        if (
            missing := sorted(
                removals.get(vertex.name, set()) - {f.name for f in vertex.properties}
            )
        )
    }
    if unknown_fields:
        raise OpRefusal(
            f"remove_vertex_properties: unknown properties in removals: {unknown_fields}",
            check="unknown-property",
            subjects=tuple(
                sorted(
                    prop_subject(vertex_name, field)
                    for vertex_name, fields in unknown_fields.items()
                    for field in fields
                )
            ),
        )

    for vertex in schema.core_schema.vertex_config.vertices:
        remove_fields = removals.get(vertex.name, set())
        if not remove_fields:
            continue
        # Every identity plane, not only the primary key: a hash property, a
        # funnel branch field, or a secondary key that loses a field leaves a
        # key that can no longer be computed or selected.
        for plane, fields in _identity_planes(vertex):
            overlap = sorted(fields & remove_fields)
            if overlap:
                raise OpRefusal(
                    f"remove_vertex_properties cannot remove {plane} fields "
                    f"for vertex {vertex.name}: {overlap}",
                    check="identity-field",
                    subjects=tuple(
                        prop_subject(vertex.name, field) for field in overlap
                    ),
                )
        vertex.properties = [
            field for field in vertex.properties if field.name not in remove_fields
        ]

    for vertex_name, indexes in list(schema.db_profile.vertex_indexes.items()):
        remove_fields = removals.get(vertex_name, set())
        if not remove_fields:
            continue
        updated_indexes = []
        for index in indexes:
            fields = [field for field in index.fields if field not in remove_fields]
            if fields:
                updated_indexes.append(index.model_copy(update={"fields": fields}))
        schema.db_profile.vertex_indexes[vertex_name] = updated_indexes

    for edge_spec in schema.db_profile.edge_specs:
        updated_indexes = []
        for index in edge_spec.indexes:
            fields = list(index.fields)
            source_removals = removals.get(edge_spec.source, set())
            target_removals = removals.get(edge_spec.target, set())
            if source_removals:
                fields = [field for field in fields if field not in source_removals]
            if target_removals:
                fields = [field for field in fields if field not in target_removals]
            if fields:
                updated_indexes.append(index.model_copy(update={"fields": fields}))
        edge_spec.indexes = updated_indexes

    schema.db_profile = _revalidate_db_profile(schema.db_profile)
    schema.finish_init()

    if manifest.ingestion_model is not None:
        _rebuild_ingestion_with_pipeline_rewrite(
            manifest,
            lambda pipeline: rewrite_remove_vertex_properties_in_pipeline(
                pipeline,
                removals,
                declared=schema.core_schema.vertex_config.vertex_set,
            ),
        )
        for resource in manifest.ingestion_model.resources:
            if resource.extra_weights:
                for entry in resource.extra_weights:
                    for weight in entry.vertex_weights:
                        if not isinstance(weight.name, str):
                            continue
                        remove_fields = removals.get(weight.name, set())
                        if not remove_fields:
                            continue
                        weight.fields = [
                            field
                            for field in weight.fields
                            if field not in remove_fields
                        ]
                        weight.map = {
                            key: value
                            for key, value in weight.map.items()
                            if key not in remove_fields
                        }
                        weight.filter = {
                            key: value
                            for key, value in weight.filter.items()
                            if key not in remove_fields
                        }


def _rename_vertices_inplace(
    manifest: GraphManifest, vertex_map: dict[str, str]
) -> None:
    """Apply a vertex rename map without the injectivity or collision guards.

    Internal entry point for callers that map several vertices onto one name on
    purpose and merge the duplicates themselves. Callers that do *not* follow up
    with a merge must use :func:`apply_rename_vertices`; a whole vocabulary map
    applies atomically through :func:`apply_canonicalize`.
    """
    _apply_rename_entities(manifest, vertex_map=vertex_map)


def apply_rename_vertices(manifest: GraphManifest, op: RenameVerticesOp) -> None:
    """Rename logical vertex names across schema/ingestion/bindings."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "rename_vertices requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )
    _validate_rename_against_existing(
        op.renames,
        set(schema.core_schema.vertex_config.vertex_set),
        kind="rename_vertices",
        noun="vertices",
    )
    _rename_vertices_inplace(manifest, op.renames)


def apply_add_vertex_properties(
    manifest: GraphManifest, op: AddVertexPropertiesOp
) -> None:
    """Append new vertex properties to existing vertices.

    A property typed so the profile's backend cannot store it is refused, as a
    retype to that type is.
    """
    from ..physical import _assert_supported

    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "add_vertex_properties requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )
    unknown = set(op.additions) - schema.core_schema.vertex_config.vertex_set
    if unknown:
        raise OpRefusal(
            f"add_vertex_properties: unknown vertices: {sorted(unknown)}",
            check="unknown-vertex",
            subjects=name_subjects(unknown),
        )
    for vertex in schema.core_schema.vertex_config.vertices:
        additions = op.additions.get(vertex.name, [])
        if not additions:
            continue
        existing = {field.name: field for field in vertex.properties}
        for entry in additions:
            # A bare name keeps its original meaning (untyped property); a Field
            # is appended as authored, carrying its type and grounding.
            field = Field(name=entry, type=None) if isinstance(entry, str) else entry
            prior = existing.get(field.name)
            if prior is not None:
                _refuse_redeclaration(
                    prior,
                    field,
                    owner=f"vertex {vertex.name!r}",
                    subject_owner=vertex.name,
                )
                continue
            _assert_supported(manifest, field, vertex.name)
            vertex.properties.append(field.model_copy(deep=True))
            existing[field.name] = field
    schema.finish_init()


def _rename_fields_in_schema(
    schema: Schema, renames: dict[str, dict[str, str]]
) -> None:
    """Rewrite vertex properties + every identity field-set per the rename map.

    In place at the config level, but each vertex is rebuilt by
    :func:`relabel_vertex_fields` rather than mutated field by field.
    """
    if not renames:
        return
    vertex_config = schema.core_schema.vertex_config
    vertex_config.vertices = tuple(
        relabel_vertex_fields(vertex, renames.get(vertex.name) or {})
        for vertex in vertex_config.vertices
    )


def apply_rename_vertex_properties(
    manifest: GraphManifest, op: RenameVertexPropertiesOp
) -> None:
    """Rename vertex properties (and their references) across the manifest.

    Mutates *manifest* in place:

    - Rewrites schema ``Field.name`` and ``vertex.identity``.
    - Rewrites :class:`DatabaseProfile` field references (vertex_indexes,
      edge_specs.indexes, default_property_values).
    - Rewrites resource pipelines so that ``VertexActor.from`` covers the
      rename and ``TransformActor.rename`` produces the renamed property
      (see :func:`rewrite_vertex_field_names_in_pipeline`).
    - Rewrites ``Resource.extra_weights`` / ``vertex_weights`` (and any
      ``vertex_weights`` embedded in ``edge`` pipeline steps).
    """
    if not op.renames:
        return
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "rename_vertex_properties requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    unknown = sorted(set(op.renames) - schema.core_schema.vertex_config.vertex_set)
    if unknown:
        raise OpRefusal(
            f"rename_vertex_properties: unknown vertices in renames: {unknown}",
            check="unknown-vertex",
            subjects=name_subjects(unknown),
        )
    for vertex in schema.core_schema.vertex_config.vertices:
        per_vertex = op.renames.get(vertex.name) or {}
        declared = [field.name for field in vertex.properties]
        missing = sorted(set(per_vertex) - set(declared))
        if missing:
            raise OpRefusal(
                "rename_vertex_properties: unknown properties in renames for "
                f"{vertex.name}: {missing}",
                check="unknown-property",
                subjects=tuple(prop_subject(vertex.name, name) for name in missing),
            )
        _refuse_folding_renames(
            "rename_vertex_properties",
            f"vertex {vertex.name}",
            declared,
            per_vertex,
            subject_owner=vertex.name,
        )

    _rename_fields_in_schema(schema, op.renames)
    apply_field_rename_to_db_profile(schema.db_profile, op.renames)
    schema.db_profile = _revalidate_db_profile(schema.db_profile)
    schema.finish_init()

    _rebuild_ingestion_with_pipeline_rewrite(
        manifest,
        lambda pipeline: rewrite_vertex_field_names_in_pipeline(
            pipeline,
            op.renames,
            declared=schema.core_schema.vertex_config.vertex_set,
        ),
        vertex_field_renames=op.renames,
    )


def _add_vertices_writes(
    op: ops.AddVerticesOp, base: GraphManifest | None
) -> set[Slot]:
    return {vertex_slot(v.name) for v in op.vertices}


@_pruning
@_cascading
def _remove_vertices_writes(
    op: ops.RemoveVerticesOp, base: GraphManifest | None
) -> set[Slot]:
    return {vertex_slot(name) for name in op.names}


@_cascading
def _rename_vertices_writes(
    op: ops.RenameVerticesOp, base: GraphManifest | None
) -> set[Slot]:
    # Both names: a rename collides with any edit to either side of it.
    slots: set[Slot] = set()
    for old, new in op.renames.items():
        slots |= {vertex_slot(old), vertex_slot(new)}
    return slots


@_cascading
def _merge_vertices_writes(
    op: ops.MergeVerticesOp, base: GraphManifest | None
) -> set[Slot]:
    slots = {vertex_slot(name) for name in op.sources}
    slots.add(vertex_slot(op.into))
    return slots


def _add_vertex_properties_writes(
    op: ops.AddVertexPropertiesOp, base: GraphManifest | None
) -> set[Slot]:
    slots: set[Slot] = set()
    for vertex in op.additions:
        slots |= {field_slot(vertex, name) for name in op.field_names(vertex)}
    return slots


@_cascading
def _remove_vertex_properties_writes(
    op: ops.RemoveVertexPropertiesOp, base: GraphManifest | None
) -> set[Slot]:
    slots: set[Slot] = set()
    for vertex, fields in op.removals.items():
        slots |= {field_slot(vertex, field) for field in fields}
    return slots


@_cascading
def _rename_vertex_properties_writes(
    op: ops.RenameVertexPropertiesOp, base: GraphManifest | None
) -> set[Slot]:
    slots: set[Slot] = set()
    for vertex, renames in op.renames.items():
        for old, new in renames.items():
            slots |= {field_slot(vertex, old), field_slot(vertex, new)}
    return slots


def _add_vertices_reads(
    op: ops.AddVerticesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    return _superclass_reads(
        (parent for vertex in op.vertices for parent in vertex.subclass_of), base
    )


def _invert_add_vertices(op: AddVerticesOp, _manifest: GraphManifest) -> ManifestOp:
    return RemoveVerticesOp(names=[vertex.name for vertex in op.vertices])


def _invert_remove_vertices(
    op: RemoveVerticesOp, manifest: GraphManifest
) -> ManifestOp | None:
    vertices = _vertices(manifest)
    restored = [vertices[name] for name in op.names if name in vertices]
    if len(restored) != len(op.names):
        return None
    # Exact only when nothing cascaded: incident edges, profile entries and
    # pipeline steps go with the vertices, and re-adding the vertices brings none
    # of that back. ``invert_op`` replays the candidate and withholds it then.
    return AddVerticesOp(vertices=restored)


def _invert_add_vertex_properties(
    op: AddVertexPropertiesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Remove only what the op added: a name already present is skipped forward."""
    vertices = _vertices(manifest)
    removals: dict[str, list[str]] = {}
    for name in op.additions:
        vertex = vertices.get(name)
        if vertex is None:
            return None
        present = {field.name for field in vertex.properties}
        added = [field for field in op.field_names(name) if field not in present]
        if added:
            removals[name] = added
    return RemoveVertexPropertiesOp(removals=removals) if removals else None


def _invert_remove_vertex_properties(
    op: RemoveVertexPropertiesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Re-declare what was removed: the fields themselves, not just their names.

    A field carries a type, a description and a grounding, and a name alone
    brings back none of them. A name the type never had was skipped forward and
    is skipped here too.
    """
    vertices = _vertices(manifest)
    additions: dict[str, list[Any]] = {}
    for name, fields in op.removals.items():
        vertex = vertices.get(name)
        if vertex is None:
            return None
        declared = {field.name: field for field in vertex.properties}
        restored = [declared[field] for field in fields if field in declared]
        if restored:
            additions[name] = restored
    return AddVertexPropertiesOp(additions=additions) if additions else None


def _invert_rename_vertices(
    op: RenameVerticesOp, _manifest: GraphManifest
) -> ManifestOp:
    return RenameVerticesOp(renames=_flip(op.renames))


def _invert_rename_vertex_properties(
    op: RenameVertexPropertiesOp, _manifest: GraphManifest
) -> ManifestOp:
    return RenameVertexPropertiesOp(
        renames={name: _flip(mapping) for name, mapping in op.renames.items()}
    )


def apply_add_vertices(manifest: GraphManifest, op: AddVerticesOp) -> None:
    """Add new logical vertex types to the schema."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "add_vertices requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    vertex_config = schema.core_schema.vertex_config
    existing = vertex_config.vertex_set
    collisions = sorted(
        vertex.name for vertex in op.vertices if vertex.name in existing
    )
    if collisions:
        raise OpRefusal(
            f"add_vertices: vertices already exist: {collisions}; use "
            "RenameVerticesOp or MergeVerticesOp instead",
            check="already-exists",
            subjects=names(collisions),
        )

    vertex_config.vertices = (
        *vertex_config.vertices,
        *(vertex.model_copy(deep=True) for vertex in op.vertices),
    )
    schema.finish_init()


register(
    ops.RemoveVerticesOp,
    apply=apply_remove_vertices,
    writes=_remove_vertices_writes,
    reads=_reads_nothing,
    invert=_invert_remove_vertices,
    split=(("names", "items"),),
    rewrites_ingestion=True,
)


register(
    ops.MergeVerticesOp,
    apply=apply_merge_vertices,
    writes=_merge_vertices_writes,
    reads=_reads_nothing,
    irreversible="merging discards which source each property and identity came from",
    rewrites_ingestion=True,
)


register(
    ops.RenameVertexPropertiesOp,
    apply=apply_rename_vertex_properties,
    writes=_rename_vertex_properties_writes,
    reads=_reads_nothing,
    invert=_invert_rename_vertex_properties,
    split=(("renames", "entries"),),
    rewrites_ingestion=True,
    renames=True,
)


register(
    ops.RemoveVertexPropertiesOp,
    apply=apply_remove_vertex_properties,
    writes=_remove_vertex_properties_writes,
    reads=_reads_nothing,
    invert=_invert_remove_vertex_properties,
    split=(("removals", "entries"),),
    rewrites_ingestion=True,
)


register(
    ops.AddVertexPropertiesOp,
    apply=apply_add_vertex_properties,
    writes=_add_vertex_properties_writes,
    reads=_reads_nothing,
    invert=_invert_add_vertex_properties,
    split=(("additions", "entries"),),
)


register(
    ops.RenameVerticesOp,
    apply=apply_rename_vertices,
    writes=_rename_vertices_writes,
    reads=_reads_nothing,
    invert=_invert_rename_vertices,
    split=(("renames", "keys"),),
    rewrites_ingestion=True,
    renames=True,
)


register(
    ops.AddVerticesOp,
    apply=apply_add_vertices,
    writes=_add_vertices_writes,
    reads=_add_vertices_reads,
    invert=_invert_add_vertices,
    split=(("vertices", "items"),),
)
