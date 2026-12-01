"""Apply manifest evolution operations to a copy of a :class:`~graflo.architecture.contract.manifest.GraphManifest`."""

from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Mapping, Sequence
from functools import cache
from typing import Any, Literal

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.ingestion.resource import (
    iter_steps,
    step_produces_vertices,
)
from graflo.architecture.contract.ingestion.routing import (
    routed_field_source,
)
from graflo.architecture.contract.ingestion.steps import (
    ActorConfig,
    DescendActorConfig,
    TransformActorConfig,
    VertexActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.ingestion.transform import ProtoTransform
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import EdgeId
from graflo.architecture.refusal import OpRefusal, Refusal
from graflo.architecture.schema import Schema
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.database_features import DatabaseProfile
from graflo.architecture.schema.edge import (
    Edge,
    EdgeConfig,
    EdgeInverse,
    inverse_map,
    normalize_inverse_table,
    remap_inverses,
)
from graflo.architecture.schema.hierarchy import (
    rewrite_vertex_refs,
    spliced_superclasses,
    spliced_superproperties,
)
from graflo.architecture.schema.inverse_realization import (
    FindingsDelta,
    InverseFinding,
    check_reviewed,
    inverse_findings_delta,
)
from graflo.architecture.schema.vertex import (
    Field,
    FieldMergeConflict,
    Vertex,
    VertexConfig,
    format_field_type_label,
    merge_fields,
)

from .db_profile import (
    apply_edge_id_removal_to_db_profile,
    apply_edge_property_removal_to_db_profile,
    apply_edge_property_rename_to_db_profile,
    apply_field_rename_to_db_profile,
    apply_inverse_edges_to_db_profile,
    apply_relation_removal_to_db_profile,
    apply_relation_rename_to_db_profile,
    apply_vertex_merge_to_db_profile,
    apply_vertex_removal_to_db_profile,
    apply_vertex_rename_to_db_profile,
    merge_relation_entries_in_db_profile,
    remap_vertices_in_db_profile,
    retain_native_inverses,
)
from .inverse_edges import (
    mirror_resource_selectors,
    plan_inverse_edges,
    plan_inverse_emission,
)
from .merge_core import (
    is_positional_secondary_name,
    merge_vertex_models,
    redirect_and_merge_edges,
    refuse_disagreeing_keys,
    remap_relation_and_merge_edges,
)
from .ops import (
    AddEdgeIndexesOp,
    AddEdgePropertiesOp,
    AddEdgesOp,
    AddInverseEdgesOp,
    AddResourcesOp,
    AddResourceTransformsOp,
    AddSecondaryIdentitiesOp,
    AddVertexIndexesOp,
    AddVertexPropertiesOp,
    AddVerticesOp,
    CanonicalizeOp,
    ChangeFieldTypesOp,
    DeclareEdgeInversesOp,
    EnsureExtractedFieldsOp,
    ManifestOp,
    MergeEdgesOp,
    MergeManifestsOp,
    MergeVerticesOp,
    ProjectManifestOp,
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
    RetargetEdgesOp,
    RetractEdgeInversesOp,
    SanitizeOp,
    SetBindingsOp,
    SetDbProfileOp,
    SetEdgeDescriptionsOp,
    SetEdgeDirectedOp,
    SetEdgeSemanticsOp,
    SetEdgeSubpropertyOfOp,
    SetFieldSemanticsOp,
    SetInverseEmissionOp,
    SetNativeInversesOp,
    SetVertexDescriptionsOp,
    SetVertexSemanticsOp,
    SetVertexSubclassOfOp,
)
from .pipeline_dicts import pipeline_from_dicts, pipeline_to_dicts
from .project import compute_projection
from .refusal_subjects import edge_subject, prop_subject
from .refusal_subjects import edges as edge_subjects
from .refusal_subjects import names as name_subjects
from .rewrite import (
    collect_endpoint_selectors,
    pipeline_mentions_any_vertex,
    rename_secondary_selectors_in_pipeline,
    rewrite_edge_properties_in_pipeline,
    rewrite_entity_names_in_pipeline,
    rewrite_extra_weights_vertex_field_names,
    rewrite_remove_edge_ids_in_pipeline,
    rewrite_remove_relations_in_pipeline,
    rewrite_remove_vertex_properties_in_pipeline,
    rewrite_remove_vertices_in_pipeline,
    rewrite_vertex_field_names_in_pipeline,
    rewrite_vertex_names_in_pipeline,
    rewrite_vertex_names_in_value,
    rewrite_vertex_weight_names,
)
from .sanitize import assign_physical_names
from .version import bump_semver_minor

logger = logging.getLogger(__name__)


def _revalidate_db_profile(profile: DatabaseProfile) -> DatabaseProfile:
    """Re-run :class:`DatabaseProfile` validators after in-place edge_spec edits."""
    return DatabaseProfile.model_validate(profile.to_dict(skip_defaults=False))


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


def _record_reach(
    pipeline: Sequence[ActorConfig],
    constants: Mapping[str, Any],
    declared: Collection[str],
    transforms: Mapping[str, ProtoTransform],
) -> set[str]:
    """Classes *pipeline* can produce from a record carrying *constants*.

    A top-level ``vertex_router`` routes the value the constants fix for the
    source field its ``type_field`` reads (:func:`routed_field_source`), the
    way the runtime does. Every other producing step, at any level, counts
    with all it can produce.
    """
    reach: set[str] = set()
    for step in pipeline:
        if isinstance(step, TransformActorConfig):
            continue
        if isinstance(step, VertexRouterActorConfig):
            source = routed_field_source(pipeline, step.type_field, transforms).name
            fixed = constants.get(source) if source is not None else None
            if isinstance(fixed, str | int | float | bool):
                vertex = step.route(fixed, declared)
                if vertex is not None:
                    reach.add(vertex)
                continue
        for inner in iter_steps([step]):
            reach.update(step_produces_vertices(inner, known_vertices=declared))
    return reach


def prune_connectors_for_removed_vertices(
    manifest: GraphManifest, removed: set[str], *, declared: Collection[str]
) -> None:
    """Drop what the bindings fetch only for classes in *removed*, in place.

    Runs before the resources are trimmed. Each request a connector makes puts
    constants on its rows (:meth:`ResourceConnector.row_constants`); routed
    through the pipeline of every resource the connector is bound to, they
    reach some classes of *declared*. A request is dead when it reached some
    class and every class it reached, in every bound resource, is removed. An
    enumerated connector loses each value all of whose requests are dead, and
    is dropped when a variable has no value left; any other connector is
    dropped when its request is dead. A connector bound to no resource, or
    named as another connector's parent, is left alone.
    """
    from graflo.architecture.contract.bindings import (
        APIConnector,
        Bindings,
        TemplatedConnector,
    )
    from graflo.architecture.contract.bindings.core import ResourceConnectorBinding

    bindings = manifest.bindings
    ingestion = manifest.ingestion_model
    if bindings is None or ingestion is None or not removed:
        return
    pipelines = {resource.name: resource.pipeline for resource in ingestion.resources}
    transforms = ingestion.transforms_by_name
    rows = [
        ResourceConnectorBinding.model_validate(row) if isinstance(row, dict) else row
        for row in bindings.resource_connector
    ]
    bound: dict[str, set[str]] = {}
    for connector in bindings.connectors:
        if connector.resource_name is not None:
            bound.setdefault(connector.hash, set()).add(connector.resource_name)
    for row in rows:
        for connector_hash in bindings.resolve_connector_refs_to_hashes(
            [row.connector]
        ):
            bound.setdefault(connector_hash, set()).add(row.resource)
    parents = {
        parent.hash
        for connector in bindings.connectors
        if isinstance(connector, APIConnector)
        and (parent := bindings.get_parent_connector(connector)) is not None
    }

    def dead(constants: Mapping[str, Any], resources: set[str]) -> bool:
        reaches = [
            _record_reach(pipelines[name], constants, declared, transforms)
            for name in resources
            if name in pipelines
        ]
        return bool(reaches) and all(reach and reach <= removed for reach in reaches)

    dropped: set[str] = set()
    replaced: dict[str, Any] = {}
    for connector in bindings.connectors:
        resources = bound.get(connector.hash)
        if not resources or connector.hash in parents:
            continue
        if not isinstance(connector, TemplatedConnector) or not connector.values:
            if all(dead(c, resources) for c in connector.row_constants()):
                dropped.add(connector.hash)
            continue
        combinations = connector.row_constants()
        kept: dict[str, list[Any]] = {}
        for name, items in connector.values.items():
            kept[name] = [
                item
                for item in items
                if not all(
                    dead(c, resources)
                    for c in combinations
                    if type(c[name]) is type(item) and c[name] == item
                )
            ]
        if any(not items for items in kept.values()):
            dropped.add(connector.hash)
        elif kept != connector.values:
            payload = connector.to_dict(skip_defaults=False)
            payload["values"] = kept
            replaced[connector.hash] = type(connector).model_validate(payload)

    if not dropped and not replaced:
        return

    def ref(reference: str) -> str | None:
        """*reference* as it should read now; ``None`` when its connector is gone."""
        hashes = bindings.resolve_connector_refs_to_hashes([reference])
        if hashes & dropped:
            return None
        for old_hash in hashes:
            if old_hash in replaced and reference == old_hash:
                return replaced[old_hash].hash
        return reference

    data = bindings.to_dict(skip_defaults=False)
    data["connectors"] = [
        (replaced.get(c.hash) or c).to_dict(skip_defaults=False)
        for c in bindings.connectors
        if c.hash not in dropped
    ]
    data["resource_connector"] = [
        {**row.to_dict(), "connector": new}
        for row in rows
        if (new := ref(row.connector)) is not None
    ]
    data["connector_connection"] = [
        {**row.to_dict(), "connector": new}
        for row in bindings.connector_connection_bindings
        if (new := ref(row.connector)) is not None
    ]
    manifest.bindings = Bindings.model_validate(data)


def prune_bindings_for_resources(manifest: GraphManifest, removed: set[str]) -> None:
    """Drop the bindings that served only resources in *removed*, in place.

    *removed* is what the op took out, so a binding the op did not touch is
    never pruned. ``resource_connector`` rows lose the removed resources. A
    connector bound to resources (by ``resource_name`` or by a row), all of them
    removed, is dropped with its ``connector_connection`` rows; a connector
    shared with a kept resource, or bound to no resource at all, stays.
    """
    from graflo.architecture.contract.bindings import Bindings
    from graflo.architecture.contract.bindings.core import ResourceConnectorBinding

    bindings = manifest.bindings
    if bindings is None or not removed:
        return
    rows = [
        ResourceConnectorBinding.model_validate(row) if isinstance(row, dict) else row
        for row in bindings.resource_connector
    ]
    bound: dict[str, set[str]] = {}
    for connector in bindings.connectors:
        if connector.resource_name is not None:
            bound.setdefault(connector.hash, set()).add(connector.resource_name)
    for row in rows:
        for connector_hash in bindings.resolve_connector_refs_to_hashes(
            [row.connector]
        ):
            bound.setdefault(connector_hash, set()).add(row.resource)
    dropped = {
        connector_hash
        for connector_hash, resources in bound.items()
        if resources <= removed
    }

    data = bindings.to_dict(skip_defaults=False)
    data["resource_connector"] = [
        row.to_dict() for row in rows if row.resource not in removed
    ]
    data["connectors"] = [
        connector.to_dict(skip_defaults=False)
        for connector in bindings.connectors
        if connector.hash not in dropped
    ]
    data["connector_connection"] = [
        row.to_dict()
        for row in bindings.connector_connection_bindings
        if not bindings.resolve_connector_refs_to_hashes([row.connector]) & dropped
    ]
    manifest.bindings = Bindings.model_validate(data)


def _edge_id_from_resource_spec(spec: Any) -> EdgeId | None:
    """Extract logical edge id from infer/extra_weights dict payloads."""
    if not isinstance(spec, dict):
        return None
    edge_payload = spec.get("edge")
    if isinstance(edge_payload, dict):
        source = edge_payload.get("source") or edge_payload.get("from")
        target = edge_payload.get("target") or edge_payload.get("to")
        relation = edge_payload.get("relation")
    else:
        source = spec.get("source")
        target = spec.get("target")
        relation = spec.get("relation")
    if not isinstance(source, str) or not isinstance(target, str):
        return None
    rel = relation if isinstance(relation, str) else None
    return source, target, rel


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


def _relations_of(edges: Sequence[Edge]) -> set[str]:
    return {edge.relation for edge in edges if edge.relation is not None}


def _bump_schema_version(
    manifest: GraphManifest, mode: bool | Literal["minor"]
) -> None:
    if manifest.graph_schema is None:
        return
    if mode is False:
        return
    if mode is True or mode == "minor":
        meta = manifest.graph_schema.metadata
        meta.version = bump_semver_minor(meta.version)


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
    cascaded = {
        e.edge_id
        for e in core.edge_config.edges
        if e.source in removed or e.target in removed
    }
    edge_parents = spliced_superproperties(core.edge_config.edges, cascaded)

    core.vertex_config.remove_vertices(removed)
    for vertex in core.vertex_config.vertices:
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
    schema.core_schema = CoreSchema(
        vertex_config=core.vertex_config,
        edge_config=core.edge_config.with_edges(filtered_edges),
    )

    apply_vertex_removal_to_db_profile(schema.db_profile, removed)
    schema.db_profile = _revalidate_db_profile(schema.db_profile)

    if manifest.ingestion_model is not None:
        resources_before = {r.name for r in manifest.ingestion_model.resources}
        surviving_vertices = set(core.vertex_config.vertex_set)
        prune_connectors_for_removed_vertices(
            manifest, removed, declared=surviving_vertices | removed
        )
        _prune_ingestion_for_removed_vertices(
            manifest.ingestion_model,
            removed,
            surviving=surviving_vertices,
        )
        manifest.ingestion_model = IngestionModel.model_validate(
            manifest.ingestion_model.to_dict(skip_defaults=False)
        )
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


def _fused_slots(
    steps: Sequence[ActorConfig],
    *,
    merged: str,
    mapping: dict[str, str],
    path: str = "pipeline",
) -> list[str]:
    """Accumulator slots of a *pre-merge* pipeline where *merged* would fuse.

    The runtime never fuses by level: a vertex step stores its observation at
    ``lindex.extend((role, 0))`` when it carries a ``role`` and at the bare
    ``lindex`` otherwise, a router always at ``(role or type_field, 0)``, and
    assembly merges one ``(vertex, lindex)`` bucket at a time. So two steps at
    one level share a slot only when their roles agree (or both are bare).

    A router produces its reach (:meth:`VertexRouterActorConfig.reach`) -- an unbounded one every
    member, by pass-through. A slot is reported when it holds more than one
    producing step *and* those steps came from more than one pre-merge name: one source document then
    yields both members, and after the merge they share the bucket, so
    ``assemble`` folds them into a single node — two real-world entities
    become one. A slot that already repeated a single name is pre-existing
    behaviour, not the merge's doing, and a lone router emits at most one
    vertex per document, so neither is a fusion.
    """
    hits: list[str] = []
    slots: dict[str | None, list[set[str]]] = {}
    for index, step in enumerate(steps):
        if isinstance(step, VertexActorConfig):
            if mapping.get(step.vertex, step.vertex) == merged:
                slots.setdefault(step.role, []).append({step.vertex})
        elif isinstance(step, VertexRouterActorConfig):
            reach = step.reach()
            if reach is None:
                # Unbounded: the table's classes, and every member by
                # pass-through.
                reach = step.mapped_classes() | {
                    name for name, target in mapping.items() if target == merged
                }
            members = {name for name in reach if mapping.get(name, name) == merged}
            if members:
                slots.setdefault(step.slot, []).append(members)
        elif isinstance(step, DescendActorConfig):
            hits.extend(
                _fused_slots(
                    step.pipeline,
                    merged=merged,
                    mapping=mapping,
                    path=f"{path}[{index}].pipeline",
                )
            )
    for slot, producers in slots.items():
        members = sorted(set().union(*producers))
        if len(producers) > 1 and len(members) > 1:
            label = "<bare>" if slot is None else repr(slot)
            hits.append(
                f"{path} (slot {label}: {len(producers)} steps produce "
                f"{merged!r} from {members})"
            )
    return hits


def merge_self_relations(
    edges: Sequence[Edge], mapping: Mapping[str, str]
) -> list[str]:
    """Edges between two distinct vertices that *mapping* sends to one name.

    *edges* are the pre-merge schema edges. Each such edge becomes an edge from
    the merged vertex to itself.
    """
    return sorted(
        f"({edge.source}, {edge.target}, {edge.relation}) -> "
        f"({mapping.get(edge.source, edge.source)}, "
        f"{mapping.get(edge.target, edge.target)}, {edge.relation})"
        for edge in edges
        if edge.source != edge.target
        and mapping.get(edge.source, edge.source)
        == mapping.get(edge.target, edge.target)
    )


def _self_relation_subjects(
    edges: Sequence[Edge], mapping: Mapping[str, str]
) -> tuple[str, ...]:
    """The pre-merge edges :func:`merge_self_relations` reports, as refusal subjects."""
    return edge_subjects(
        edge.edge_id
        for edge in edges
        if edge.source != edge.target
        and mapping.get(edge.source, edge.source)
        == mapping.get(edge.target, edge.target)
    )


def merge_fused_slots(
    resources: Sequence[Any], *, merged: str, mapping: Mapping[str, str]
) -> list[str]:
    """Accumulator slots of the pre-merge *resources* where *merged* would fuse two members.

    One source document then yields two members that land in one slot, and
    assembly folds them into a single node.
    """
    out: list[str] = []
    for resource in resources:
        out.extend(
            f"{resource.name}: {hit}"
            for hit in _fused_slots(
                resource.pipeline, merged=merged, mapping=dict(mapping)
            )
        )
    return out


def _describe_merge_impact(
    manifest: GraphManifest,
    *,
    before_edges: list[Edge],
    before_resources: list[Any],
    merged: str,
    mapping: dict[str, str],
) -> tuple[list[str], list[str], list[str]]:
    """Return ``(self_relations, fused_slots, advisories)`` for a completed merge.

    Everything here is invisible in the manifest diff but changes what ingestion
    emits, which is why the merge reports it rather than leaving it to be
    discovered against a populated database. ``before_edges`` and
    ``before_resources`` are the pre-merge schema edges and resources: fusion
    is judged on which *members* land in one slot, and after the relabel the
    pipeline no longer says which member a step produced.
    """
    self_relations = merge_self_relations(before_edges, mapping)
    fused_levels = merge_fused_slots(before_resources, merged=merged, mapping=mapping)

    advisories: list[str] = []
    schema = manifest.graph_schema
    if schema is not None:
        vertex_config = schema.core_schema.vertex_config
        if merged in vertex_config.vertex_set:
            identity = list(vertex_config[merged].identity)
            if len(identity) > 1:
                advisories.append(
                    f"merged identity for {merged!r} is the union {identity}; if no "
                    "source document carries all of these, observations will not "
                    "collide and the types merge without the entities merging"
                )
        pairs: dict[tuple[str, str], list[str | None]] = {}
        for edge in schema.core_schema.edge_config.edges:
            pairs.setdefault((edge.source, edge.target), []).append(edge.relation)
        ambiguous = sorted(
            f"({source}, {target}): {sorted(str(r) for r in relations)}"
            for (source, target), relations in pairs.items()
            if len(relations) > 1
        )
        if ambiguous:
            advisories.append(
                "vertex pairs now carry more than one relation, which changes edge "
                f"inference for resources using infer_edges: {ambiguous}"
            )
    return self_relations, fused_levels, advisories


def name_referenced_positional_secondaries(
    manifest: GraphManifest, vertices: Collection[str]
) -> None:
    """Name each positional secondary identity of *vertices* a step refers to.

    An unnamed secondary identity answers to ``secondary_<n>``, its position,
    and a merge re-numbers the merged type's secondaries: a step's
    ``find: secondary_0`` would come to mean another field set. Before a merge,
    each such name a step uses becomes ``<type>_secondary_<n>``, named by the
    type it came from, and every step is pointed at it.
    """
    schema = manifest.graph_schema
    if schema is None or manifest.ingestion_model is None:
        return
    vertex_config = schema.core_schema.vertex_config
    referenced: dict[str, set[str]] = {}
    for resource in manifest.ingestion_model.resources:
        for vertex, selector in collect_endpoint_selectors(resource.pipeline):
            if (
                vertex in vertices
                and isinstance(selector, str)
                and is_positional_secondary_name(selector)
            ):
                referenced.setdefault(vertex, set()).add(selector)
    if not referenced:
        return
    renames: dict[str, dict[str, str]] = {}
    rebuilt: list[Vertex] = []
    for vertex in vertex_config.vertices:
        names = referenced.get(vertex.name)
        if not names:
            rebuilt.append(vertex)
            continue
        taken = {entry.name for entry in vertex.secondary_identities}
        mapping: dict[str, str] = {}
        for name in sorted(names):
            new = f"{vertex.name}_{name}"
            if new in taken:
                raise OpRefusal(
                    f"merge: {vertex.name!r} has a secondary identity named "
                    f"{new!r}, the name its unnamed {name!r} would take before "
                    f"the merge; name {name!r} explicitly",
                    check="name-collision",
                    subjects=(vertex.name,),
                )
            mapping[name] = new
        payload = vertex.to_dict(skip_defaults=False)
        payload["secondary_identities"] = [
            {**entry, "name": mapping.get(entry["name"], entry["name"])}
            for entry in payload["secondary_identities"]
        ]
        rebuilt.append(Vertex.model_validate(payload))
        renames[vertex.name] = mapping
    schema.core_schema = CoreSchema(
        vertex_config=VertexConfig(
            vertices=rebuilt, force_types=dict(vertex_config.force_types)
        ),
        edge_config=schema.core_schema.edge_config,
    )
    _rebuild_ingestion_with_pipeline_rewrite(
        manifest,
        lambda pipeline: rename_secondary_selectors_in_pipeline(pipeline, renames),
    )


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

    schema.core_schema = CoreSchema(
        vertex_config=new_vc,
        edge_config=core.edge_config.with_edges(merged_edges),
    )
    apply_vertex_merge_to_db_profile(schema.db_profile, sset, into)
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
    if self_relations and not op.allow_self_relations:
        raise OpRefusal(
            f"merge_vertices: merging {sorted(sset)} into {into!r} turns edges into "
            f"self-relations: {self_relations}. Both endpoints then share one "
            "accumulator slot, so assembly merges observations that were separate "
            "nodes. "
            "Remove or retarget those edges first, or set allow_self_relations=true "
            "to accept the self-relation.",
            check="self-relation",
            subjects=_self_relation_subjects(before_edges, m),
        )
    if fused_levels and not op.allow_observation_fusion:
        raise OpRefusal(
            f"merge_vertices: merging {sorted(sset)} into {into!r} leaves pipeline "
            f"slots producing {into!r} more than once: {fused_levels}. Steps at "
            "one level share an accumulator slot unless they carry distinct "
            "`role`s, so one document that yields both fuses them into a single "
            "node. Give each step its own `role` (and address it from the edge "
            "with `source_role` / `target_role`), split the resource, or set "
            "allow_observation_fusion=true if fusing them is the intent.",
            check="observation-fusion",
            subjects=(into,),
        )
    for advisory in advisories:
        logger.warning("merge_vertices: %s", advisory)


def _check_vocabulary_map(
    mapping: dict[str, str], existing: set[str], *, noun: str
) -> dict[str, list[str]]:
    """Refuse unknown sources and undeclared occupied targets; return the groups.

    An unknown source is a typo that would apply as a silent no-op. A target
    that exists, stays put, and is not declared a member of its own group would
    be merged into silently — the same collapse a plain rename refuses. A
    target that exists but moves elsewhere is a chain: the map applies in one
    step, so the group lands on a vacated name.
    """
    unknown = sorted(set(mapping) - existing)
    if unknown and noun == "vertices":
        raise OpRefusal(
            f"canonicalize: unknown {noun}: {unknown}",
            check="unknown-vertex",
            subjects=name_subjects(unknown),
        )
    if unknown:
        raise OpRefusal(
            f"canonicalize: unknown {noun}: {unknown}",
            check="unknown-relation",
            subjects=name_subjects(unknown),
        )
    moving = {source for source, target in mapping.items() if source != target}
    groups: dict[str, list[str]] = {}
    for source, target in mapping.items():
        groups.setdefault(target, []).append(source)
    occupied = sorted(
        target
        for target, members in groups.items()
        if target in existing and target not in moving and target not in members
    )
    if occupied:
        raise OpRefusal(
            f"canonicalize: target {noun} {occupied} already exist and are not "
            "declared members of their own group. Add a self entry "
            "(`name: name`) to merge into an existing one, or pick a free name.",
            check="name-collision",
            subjects=name_subjects(occupied),
        )
    return groups


def _ordered_members(target: str, members: list[str]) -> list[str]:
    """The existing target first (it keeps its place), then the sources by name."""
    return ([target] if target in members else []) + sorted(
        member for member in members if member != target
    )


def _canonicalize_vertex_config(
    vc: VertexConfig, mapping: dict[str, str], groups: dict[str, list[str]]
) -> VertexConfig:
    """Rebuild *vc* under *mapping* in one construction over the original models."""
    moving = {source for source, target in mapping.items() if source != target}
    by_name = {vertex.name: vertex for vertex in vc.vertices}
    rebuilt = {
        target
        for target, members in groups.items()
        if len(members) > 1 or members[0] != target
    }

    def _model(target: str) -> Vertex:
        ordered = _ordered_members(target, groups[target])
        if len(ordered) == 1:
            payload = by_name[ordered[0]].to_dict(skip_defaults=False)
            payload["name"] = target
            return Vertex.model_validate(payload)
        return merge_vertex_models([by_name[member] for member in ordered], target)

    new_vertices: list[Vertex] = []
    for vertex in vc.vertices:
        if vertex.name in moving:
            continue
        new_vertices.append(_model(vertex.name) if vertex.name in rebuilt else vertex)
    placed = {vertex.name for vertex in new_vertices}
    new_vertices.extend(_model(target) for target in sorted(rebuilt - placed))

    new_force: dict[str, Any] = {
        name: value
        for name, value in vc.force_types.items()
        if name not in moving and name not in rebuilt
    }
    for target in sorted(rebuilt):
        accumulated: list[Any] = []
        for member in _ordered_members(target, groups[target]):
            for entry in vc.force_types.get(member, []):
                if entry not in accumulated:
                    accumulated.append(entry)
        if accumulated:
            new_force[target] = accumulated
    return VertexConfig(
        vertices=rewrite_vertex_refs(new_vertices, mapping), force_types=new_force
    )


def _check_property_renames(
    vc: VertexConfig, renames: dict[str, dict[str, str]]
) -> None:
    """Refuse an attribute rename whose source is absent or whose target collides.

    ``apply_rename_vertex_properties`` keeps the first field on a collision and
    drops the other, so this pre-check turns that into an error instead of a
    quiet data loss.
    """
    unknown = sorted(set(renames) - vc.vertex_set)
    if unknown:
        raise OpRefusal(
            f"canonicalize: unknown vertices in properties: {unknown}",
            check="unknown-vertex",
            subjects=name_subjects(unknown),
        )
    for vertex, attr_map in renames.items():
        existing = set(vc.property_names(vertex))
        surviving = existing - set(attr_map)
        for old, new in attr_map.items():
            if old not in existing:
                raise OpRefusal(
                    f"canonicalize: {vertex}.{old!r} is not a declared property",
                    check="unknown-property",
                    subjects=(prop_subject(vertex, old),),
                )
            if new in surviving:
                raise OpRefusal(
                    f"canonicalize: {vertex}.{old!r} -> {new!r} collides with an "
                    "existing property of that name. A rename cannot merge "
                    "fields — combine them with a transform upstream instead.",
                    check="name-collision",
                    subjects=(prop_subject(vertex, new),),
                )


def _rewrite_relation_names_in_value(value: Any, relation_map: dict[str, str]) -> Any:
    """Deep-rewrite ``relation`` keys (infer specs, extra_weights) by *relation_map*."""
    if isinstance(value, list):
        return [_rewrite_relation_names_in_value(item, relation_map) for item in value]
    if isinstance(value, dict):
        out = {
            key: _rewrite_relation_names_in_value(item, relation_map)
            for key, item in value.items()
        }
        relation = out.get("relation")
        if isinstance(relation, str):
            out["relation"] = relation_map.get(relation, relation)
        return out
    return value


def _rewrite_ingestion_for_canonicalize(
    im: IngestionModel,
    vertex_map: dict[str, str],
    relation_map: dict[str, str],
    *,
    declared: Collection[str] | None,
) -> None:
    """One pass over every name slot of the ingestion block, against original names."""
    from graflo.architecture.contract.ingestion.resource import Resource

    new_resources: list[Resource] = []
    for resource in im.resources:
        d = resource.to_dict(skip_defaults=False)
        # The vertex rewriter unions colliding `vertex_from_map` entries, which
        # a merge needs; relations live in disjoint slots and follow in a
        # second pass that reads each slot once.
        pipeline = pipeline_to_dicts(
            rewrite_vertex_names_in_pipeline(
                resource.pipeline, vertex_map, declared=declared
            )
        )
        rewrite_entity_names_in_pipeline(pipeline, edges=relation_map)
        d["pipeline"] = pipeline_from_dicts(pipeline)
        for key in ("infer_edge_only", "infer_edge_except", "extra_weights"):
            if d.get(key):
                d[key] = _rewrite_relation_names_in_value(
                    rewrite_vertex_names_in_value(d[key], vertex_map), relation_map
                )
        new_resources.append(Resource.model_validate(d))
    im.resources = new_resources


def apply_canonicalize(manifest: GraphManifest, op: CanonicalizeOp) -> None:
    """Mutate *manifest* in place: relabel by *op*'s vocabulary map in one step.

    Every refusal — unknown names, an undeclared occupied target, an attribute
    collision, an unacknowledged self-relation or observation fusion — leaves
    *manifest* untouched: the work happens on a copy that is swapped in only
    once it is accepted.
    """
    vertex_map = {s: t for s, t in op.vertices.items() if s != t}
    relation_map = {s: t for s, t in op.relations.items() if s != t}
    property_renames = {
        cls: {old: new for old, new in attrs.items() if old != new}
        for cls, attrs in op.properties.items()
    }
    property_renames = {cls: attrs for cls, attrs in property_renames.items() if attrs}

    work = manifest.model_copy(deep=True)
    schema = work.graph_schema
    if schema is None:
        if property_renames:
            raise OpRefusal(
                "canonicalize: properties require graph_schema",
                check="missing-block",
                subjects=("schema",),
            )
        if work.ingestion_model is not None and (vertex_map or relation_map):
            _rewrite_ingestion_for_canonicalize(
                work.ingestion_model, vertex_map, relation_map, declared=None
            )
            manifest.ingestion_model = IngestionModel.model_validate(
                work.ingestion_model.to_dict(skip_defaults=False)
            )
        return

    core = schema.core_schema
    _check_property_renames(core.vertex_config, property_renames)
    vertex_groups = _check_vocabulary_map(
        op.vertices, set(core.vertex_config.vertex_set), noun="vertices"
    )
    relation_groups = _check_vocabulary_map(
        op.relations,
        {edge.relation for edge in core.edge_config.edges if edge.relation is not None},
        noun="relations",
    )
    merged_targets = sorted(
        target for target, members in vertex_groups.items() if len(members) > 1
    )

    if property_renames:
        apply_rename_vertex_properties(
            work, RenameVertexPropertiesOp(renames=property_renames)
        )
        core = schema.core_schema

    relabels = (
        bool(vertex_map)
        or bool(relation_map)
        or bool(merged_targets)
        or any(len(members) > 1 for members in relation_groups.values())
    )
    if relabels:
        before_edges = list(core.edge_config.edges)
        new_vc = _canonicalize_vertex_config(
            core.vertex_config, op.vertices, vertex_groups
        )
        edges = redirect_and_merge_edges(core.edge_config.edges, vertex_map)
        edges = remap_relation_and_merge_edges(edges, relation_map)

        # The profile is remapped ahead of the assignment because assigning
        # `core_schema` revalidates the profile against it.
        remap_vertices_in_db_profile(schema.db_profile, vertex_map)
        apply_relation_rename_to_db_profile(schema.db_profile, relation_map)
        merge_relation_entries_in_db_profile(schema.db_profile)
        inverses, symmetric = remap_inverses(
            core.edge_config.inverses,
            core.edge_config.symmetric,
            relation_map,
            kind="canonicalize",
        )
        remapped = EdgeConfig(
            edges=list(core.edge_config.edges),
            inverses=inverses,
            symmetric=symmetric,
        )
        schema.core_schema = CoreSchema(
            vertex_config=new_vc, edge_config=remapped.with_edges(edges)
        )
        schema.db_profile = _revalidate_db_profile(schema.db_profile)
        schema.finish_init()

        if work.ingestion_model is not None:
            _rewrite_ingestion_for_canonicalize(
                work.ingestion_model,
                vertex_map,
                relation_map,
                declared=core.vertex_config.vertex_set,
            )
            work.ingestion_model = IngestionModel.model_validate(
                work.ingestion_model.to_dict(skip_defaults=False)
            )

        advisories: list[str] = []
        # `manifest` is untouched until the swap below, so its resources are
        # the pre-relabel view the fusion check needs.
        before_resources: list[Any] = (
            list(manifest.ingestion_model.resources)
            if manifest.ingestion_model is not None
            else []
        )
        for target in merged_targets:
            self_relations, fused_levels, target_advisories = _describe_merge_impact(
                work,
                before_edges=before_edges,
                before_resources=before_resources,
                merged=target,
                mapping=vertex_map,
            )
            sources = sorted(m for m in vertex_groups[target] if m != target)
            if self_relations and not op.allow_self_relations:
                raise OpRefusal(
                    f"canonicalize: merging {sources} into {target!r} turns edges "
                    f"into self-relations: {self_relations}. Both endpoints then "
                    "share one accumulator slot, so assembly merges observations "
                    "that were separate nodes. Remove or retarget those edges "
                    "first, or set allow_self_relations=true to accept the "
                    "self-relation.",
                    check="self-relation",
                    subjects=_self_relation_subjects(before_edges, vertex_map),
                )
            if fused_levels and not op.allow_observation_fusion:
                raise OpRefusal(
                    f"canonicalize: merging {sources} into {target!r} leaves "
                    f"pipeline slots producing {target!r} more than once: "
                    f"{fused_levels}. Steps at one level share an accumulator "
                    "slot unless they carry distinct `role`s, so one document "
                    "that yields both fuses them into a single node. Give each "
                    "step its own `role` (and address it from the edge with "
                    "`source_role` / `target_role`), split the resource, or set "
                    "allow_observation_fusion=true if fusing them is the intent.",
                    check="observation-fusion",
                    subjects=(target,),
                )
            advisories.extend(a for a in target_advisories if a not in advisories)
        for advisory in advisories:
            logger.warning("canonicalize: %s", advisory)

    manifest.graph_schema = work.graph_schema
    manifest.ingestion_model = work.ingestion_model
    manifest.bindings = work.bindings


def _rename_field_list(names: list[str], renames: Mapping[str, str]) -> list[str]:
    """Apply *renames* to *names*, preserving order and dropping duplicates."""
    out: list[str] = []
    seen: set[str] = set()
    for name in names:
        new_name = renames.get(name, name)
        if new_name in seen:
            continue
        seen.add(new_name)
        out.append(new_name)
    return out


def relabel_vertex_fields(vertex: Vertex, renames: Mapping[str, str]) -> Vertex:
    """One vertex with its attribute names rewritten, as a new validated model.

    Every field-set that names a property follows the rename: ``properties``,
    ``identity``, ``hash_identity_properties``, each funnel branch's ``fields``
    and ``when_all_present``, each secondary identity's ``fields``, and the
    leaf fields of ``filters``.

    **A property whose new name is already taken is dropped, not appended.**
    That is not a shortcut -- ``_check_property_renames`` has already refused a
    genuine rename collision by then, naming it as one. Appending instead would
    hand :meth:`Vertex.set_identity` two fields of one name, and the
    ``union_field_lists`` it runs would report a *type conflict* for what is
    really a collision, misclassified and wrapped by pydantic besides.

    Pure: the argument is untouched, and the result is built in one
    ``model_validate`` rather than by assignment, so there is no intermediate
    state in which ``validate_assignment`` can re-add a stale pre-rename name
    as an untyped ghost property.
    """
    if not renames:
        return vertex

    payload = vertex.to_dict(skip_defaults=False)
    payload["identity"] = _rename_field_list(vertex.identity, renames)
    payload["hash_identity_properties"] = _rename_field_list(
        vertex.hash_identity_properties, renames
    )
    if vertex.identity_funnel is not None:
        payload["identity_funnel"] = vertex.identity_funnel.model_copy(
            update={
                "branches": [
                    branch.model_copy(
                        update={
                            "fields": _rename_field_list(branch.fields, renames),
                            "when_all_present": (
                                _rename_field_list(branch.when_all_present, renames)
                                if branch.when_all_present is not None
                                else None
                            ),
                        }
                    )
                    for branch in vertex.identity_funnel.branches
                ]
            }
        ).to_dict(skip_defaults=False)
    if vertex.secondary_identities:
        payload["secondary_identities"] = [
            entry.model_copy(
                update={"fields": _rename_field_list(entry.fields, renames)}
            ).to_dict(skip_defaults=False)
            for entry in vertex.secondary_identities
        ]
    if vertex.filters:
        payload["filters"] = [
            expression.rename_fields(renames) for expression in vertex.filters
        ]

    new_properties: list[Field] = []
    seen_names: set[str] = set()
    for field in vertex.properties:
        new_name = renames.get(field.name, field.name)
        if new_name in seen_names:
            continue
        seen_names.add(new_name)
        new_properties.append(
            field
            if new_name == field.name
            else field.model_copy(update={"name": new_name})
        )
    payload["properties"] = [f.to_dict(skip_defaults=False) for f in new_properties]
    return Vertex.model_validate(payload)


def _refuse_folding_renames(
    op_name: str,
    owner: str,
    declared: list[str],
    renames: dict[str, str],
    *,
    subject_owner: str,
) -> None:
    """Refuse a property rename onto a name the owner already declares.

    That folds two properties into one -- their types and groundings with them
    -- and no rename back makes them two again, so it would be recorded as a
    reversible rename that was not one. A map that names both properties
    (``{first: full_name, last: full_name}``) says the fold outright and is
    applied; so is a swap. What is refused is the fold nobody wrote down: a
    target that happens to be taken by a property the map leaves alone.
    """
    untouched = {name for name in declared if name not in renames}
    taken = sorted({renames[name] for name in declared if name in renames} & untouched)
    if taken:
        raise OpRefusal(
            f"{op_name}: {owner} already declares {taken}; renaming onto it would "
            "fold two properties into one. Remove one first, or name both in the "
            "rename if the fold is intended",
            check="name-collision",
            subjects=tuple(prop_subject(subject_owner, name) for name in taken),
        )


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
    vertex_config.vertices = [
        relabel_vertex_fields(vertex, renames.get(vertex.name) or {})
        for vertex in vertex_config.vertices
    ]


def _rebuild_ingestion_with_pipeline_rewrite(
    manifest: GraphManifest,
    rewriter,  # callable: pipeline -> new pipeline
    *,
    vertex_field_renames: dict[str, dict[str, str]] | None = None,
) -> None:
    """Rebuild ``manifest.ingestion_model`` after applying *rewriter* to each
    resource's pipeline.

    When *vertex_field_renames* is non-empty, ``Resource.extra_weights`` vertex
    weight rules are updated to reference renamed vertex fields (``fields``, and
    ``map`` / ``filter`` keys that address vertex observation columns).
    """
    if manifest.ingestion_model is None:
        return
    from graflo.architecture.contract.ingestion.resource import Resource

    renames_ctx = vertex_field_renames if vertex_field_renames else {}

    new_resources: list[Resource] = []
    for resource in manifest.ingestion_model.resources:
        d = resource.to_dict(skip_defaults=False)
        d["pipeline"] = rewriter(resource.pipeline)
        ew = d.get("extra_weights")
        if isinstance(ew, list) and renames_ctx:
            d["extra_weights"] = rewrite_extra_weights_vertex_field_names(
                ew, renames_ctx
            )
        new_resources.append(Resource.model_validate(d))
    manifest.ingestion_model.resources = new_resources
    manifest.ingestion_model = IngestionModel.model_validate(
        manifest.ingestion_model.to_dict(skip_defaults=False)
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


def _apply_rename_entities(
    manifest: GraphManifest,
    *,
    vertex_map: dict[str, str] | None = None,
    edge_map: dict[str, str] | None = None,
    resource_map: dict[str, str] | None = None,
) -> None:
    """Rename logical vertices/relations/resources across manifest payload blocks."""
    declared = (
        set(manifest.graph_schema.core_schema.vertex_config.vertex_set)
        if manifest.graph_schema is not None
        else None
    )
    payload = manifest.to_dict(skip_defaults=False)

    vertex_map = vertex_map or {}
    edge_map = edge_map or {}
    resource_map = resource_map or {}

    schema_payload = payload.get("schema")
    if isinstance(schema_payload, dict):
        graph_payload = schema_payload.get("core_schema")
        if isinstance(graph_payload, dict):
            vertex_config = graph_payload.get("vertex_config")
            if isinstance(vertex_config, dict):
                vertices_payload = vertex_config.get("vertices")
                if isinstance(vertices_payload, list):
                    for vertex in vertices_payload:
                        if isinstance(vertex, dict) and isinstance(
                            vertex.get("name"), str
                        ):
                            vertex["name"] = vertex_map.get(
                                vertex["name"], vertex["name"]
                            )
                        # A local superclass is named like any other reference.
                        for parent in (
                            vertex.get("subclass_of") or []
                            if isinstance(vertex, dict)
                            else []
                        ):
                            if isinstance(parent, dict) and isinstance(
                                parent.get("vertex"), str
                            ):
                                parent["vertex"] = vertex_map.get(
                                    parent["vertex"], parent["vertex"]
                                )

                force_types = vertex_config.get("force_types")
                if isinstance(force_types, dict):
                    vertex_config["force_types"] = {
                        vertex_map.get(name, name): value
                        for name, value in force_types.items()
                    }

            edge_config = graph_payload.get("edge_config")
            if isinstance(edge_config, dict):
                inverses_payload = edge_config.get("inverses")
                symmetric_payload = edge_config.get("symmetric")
                if edge_map and (inverses_payload or symmetric_payload):
                    inverses, symmetric = remap_inverses(
                        [EdgeInverse.model_validate(p) for p in inverses_payload or []],
                        list(symmetric_payload or []),
                        edge_map,
                        kind="rename_relations",
                    )
                    edge_config["inverses"] = [
                        pair.to_dict(skip_defaults=False) for pair in inverses
                    ]
                    edge_config["symmetric"] = symmetric
                edges_payload = edge_config.get("edges")
                if isinstance(edges_payload, list):
                    for edge in edges_payload:
                        if not isinstance(edge, dict):
                            continue
                        if isinstance(edge.get("source"), str):
                            edge["source"] = vertex_map.get(
                                edge["source"], edge["source"]
                            )
                        if isinstance(edge.get("target"), str):
                            edge["target"] = vertex_map.get(
                                edge["target"], edge["target"]
                            )
                        if isinstance(edge.get("relation"), str):
                            edge["relation"] = edge_map.get(
                                edge["relation"], edge["relation"]
                            )
                        # A local superproperty names an edge by its id.
                        for parent in edge.get("subproperty_of") or []:
                            ref = (
                                parent.get("edge") if isinstance(parent, dict) else None
                            )
                            if not isinstance(ref, dict):
                                continue
                            for end in ("source", "target"):
                                if isinstance(ref.get(end), str):
                                    ref[end] = vertex_map.get(ref[end], ref[end])
                            if isinstance(ref.get("relation"), str):
                                ref["relation"] = edge_map.get(
                                    ref["relation"], ref["relation"]
                                )

    ingestion_payload = payload.get("ingestion_model")
    if isinstance(ingestion_payload, dict):
        resources_payload = ingestion_payload.get("resources")
        if isinstance(resources_payload, list):
            for resource in resources_payload:
                if not isinstance(resource, dict):
                    continue
                if isinstance(resource.get("name"), str):
                    resource["name"] = resource_map.get(
                        resource["name"], resource["name"]
                    )

                pipeline = resource.get("pipeline")
                if isinstance(pipeline, list):
                    rewrite_entity_names_in_pipeline(
                        pipeline,
                        vertices=vertex_map,
                        edges=edge_map,
                        declared=declared,
                    )

                for spec_key in ("infer_edge_only", "infer_edge_except"):
                    specs = resource.get(spec_key)
                    if not isinstance(specs, list):
                        continue
                    for spec in specs:
                        if not isinstance(spec, dict):
                            continue
                        if isinstance(spec.get("source"), str):
                            spec["source"] = vertex_map.get(
                                spec["source"], spec["source"]
                            )
                        if isinstance(spec.get("target"), str):
                            spec["target"] = vertex_map.get(
                                spec["target"], spec["target"]
                            )
                        if isinstance(spec.get("relation"), str):
                            spec["relation"] = edge_map.get(
                                spec["relation"], spec["relation"]
                            )

                extra_weights = resource.get("extra_weights")
                if isinstance(extra_weights, list):
                    for entry in extra_weights:
                        if not isinstance(entry, dict):
                            continue
                        edge = entry.get("edge")
                        if isinstance(edge, dict):
                            if isinstance(edge.get("source"), str):
                                edge["source"] = vertex_map.get(
                                    edge["source"], edge["source"]
                                )
                            if isinstance(edge.get("target"), str):
                                edge["target"] = vertex_map.get(
                                    edge["target"], edge["target"]
                                )
                            if isinstance(edge.get("relation"), str):
                                edge["relation"] = edge_map.get(
                                    edge["relation"], edge["relation"]
                                )
                        # `vertex_weights[].name` is a vertex name, on the entry and
                        # on its nested edge alike.
                        for holder in (entry, edge):
                            if isinstance(holder, dict):
                                rewrite_vertex_weight_names(
                                    holder, lambda name: vertex_map.get(name, name)
                                )

    bindings_payload = payload.get("bindings")
    if isinstance(bindings_payload, dict):
        connectors = bindings_payload.get("connectors")
        if isinstance(connectors, list):
            for connector in connectors:
                if isinstance(connector, dict) and isinstance(
                    connector.get("resource_name"), str
                ):
                    connector["resource_name"] = resource_map.get(
                        connector["resource_name"],
                        connector["resource_name"],
                    )

        resource_connector = bindings_payload.get("resource_connector")
        if isinstance(resource_connector, list):
            for mapping in resource_connector:
                if isinstance(mapping, dict) and isinstance(
                    mapping.get("resource"), str
                ):
                    mapping["resource"] = resource_map.get(
                        mapping["resource"],
                        mapping["resource"],
                    )

    schema = manifest.graph_schema
    if schema is not None and (vertex_map or edge_map):
        if vertex_map:
            apply_vertex_rename_to_db_profile(schema.db_profile, vertex_map)
        if edge_map:
            apply_relation_rename_to_db_profile(schema.db_profile, edge_map)
        if isinstance(schema_payload, dict):
            schema_payload["db_profile"] = schema.db_profile.to_dict(
                skip_defaults=False
            )

    updated = GraphManifest.from_dict(payload)
    manifest.graph_schema = updated.graph_schema
    manifest.ingestion_model = updated.ingestion_model
    manifest.bindings = updated.bindings


def _validate_rename_against_existing(
    renames: dict[str, str], existing: set[str], *, kind: str, noun: str
) -> None:
    """Reject renames whose sources are absent or whose targets collide.

    An unknown source is a typo that would otherwise apply as a silent no-op and
    still be recorded as a real change by the revision machinery. A target that
    collides with a name staying put is the same collapse the op-level injectivity
    check rejects, just spread across the map and the schema instead of within
    the map.
    """
    unknown = sorted(set(renames) - existing)
    if unknown and noun == "vertices":
        raise OpRefusal(
            f"{kind}: unknown {noun}: {unknown}",
            check="unknown-vertex",
            subjects=name_subjects(unknown),
        )
    if unknown:
        raise OpRefusal(
            f"{kind}: unknown {noun}: {unknown}",
            check="unknown-resource",
            subjects=name_subjects(unknown),
        )

    surviving = existing - set(renames)
    collisions = sorted(
        f"{source!r} -> {target!r}"
        for source, target in renames.items()
        if target in surviving
    )
    if collisions:
        raise OpRefusal(
            f"{kind}: renamed {noun} collide with existing ones: {collisions}. "
            f"Renaming cannot merge types — merge them explicitly instead.",
            check="name-collision",
            subjects=name_subjects(
                target for target in renames.values() if target in surviving
            ),
        )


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


def _rename_relations_inplace(
    manifest: GraphManifest, relation_map: dict[str, str]
) -> None:
    """Apply a relation rename map without the injectivity guard.

    Internal entry point for :func:`apply_merge_edges`, which merges *by* mapping
    several relations onto one and so is deliberately non-injective.
    """
    # `_apply_rename_entities` already rewrites the db_profile relation keys, and it
    # replaces `manifest.graph_schema` wholesale — so the profile must not be renamed
    # a second time here (a chained map like {r1: r2, r2: r3} would merge with
    # itself and take the profile to r3 while the schema stopped at r2), and the
    # schema has to be re-read afterwards rather than captured before.
    _apply_rename_entities(manifest, edge_map=relation_map)
    schema = manifest.graph_schema
    if schema is None:
        return
    merge_relation_entries_in_db_profile(schema.db_profile)
    schema.db_profile = _revalidate_db_profile(schema.db_profile)
    schema.finish_init()


def apply_rename_relations(manifest: GraphManifest, op: RenameRelationsOp) -> None:
    """Rename logical relation names across schema/ingestion/db profile."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "rename_relations requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )
    known_relations = {
        edge.relation
        for edge in schema.core_schema.edge_config.edges
        if edge.relation is not None
    }
    unknown = sorted(set(op.renames) - known_relations)
    if unknown:
        raise OpRefusal(
            f"rename_relations: unknown relations: {unknown}",
            check="unknown-relation",
            subjects=name_subjects(unknown),
        )
    # A relation name is only unique per (source, target) pair, so the
    # collision guard is at the edge-id level -- unlike vertices, a target
    # relation name reused on a *different* pair is not a collision. Only
    # ids that survive the rename can be collided with: the map applies in
    # one step, so a chain like ``{x: z, z: q}`` on one pair is legal.
    edges = schema.core_schema.edge_config.edges
    surviving_ids = {edge.edge_id for edge in edges if edge.relation not in op.renames}
    collisions = sorted(
        f"({edge.source}, {edge.target}, {edge.relation!r} -> "
        f"{op.renames[edge.relation]!r})"
        for edge in edges
        if edge.relation in op.renames
        and (edge.source, edge.target, op.renames[edge.relation]) in surviving_ids
    )
    if collisions:
        raise OpRefusal(
            f"rename_relations: renamed relations collide with an existing "
            f"edge: {collisions}. Renaming cannot merge edges — merge them "
            "explicitly instead.",
            check="name-collision",
            subjects=edge_subjects(
                (edge.source, edge.target, op.renames[edge.relation])
                for edge in edges
                if edge.relation in op.renames
                and (edge.source, edge.target, op.renames[edge.relation])
                in surviving_ids
            ),
        )
    _rename_relations_inplace(manifest, op.renames)


def apply_rename_resources(manifest: GraphManifest, op: RenameResourcesOp) -> None:
    """Rename ingestion resources and bindings references."""
    if manifest.ingestion_model is None:
        raise OpRefusal(
            "rename_resources requires ingestion_model",
            check="missing-block",
            subjects=("ingestion_model",),
        )
    _validate_rename_against_existing(
        op.renames,
        {resource.name for resource in manifest.ingestion_model.resources},
        kind="rename_resources",
        noun="resources",
    )
    _apply_rename_entities(manifest, resource_map=op.renames)


def apply_remove_edges(manifest: GraphManifest, op: RemoveEdgesOp) -> None:
    """Remove edges by relation name and/or by triple, pruning related references."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "remove_edges requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )
    removed = set(op.relations)
    # A relation no edge carries is a mistake in the change set: skipping it
    # would record a removal that removed nothing.
    unknown_relations = removed - {
        edge.relation
        for edge in schema.core_schema.edge_config.edges
        if edge.relation is not None
    }
    if unknown_relations:
        raise OpRefusal(
            f"remove_edges: unknown relations: {sorted(unknown_relations)}",
            check="unknown-relation",
            subjects=name_subjects(unknown_relations),
        )
    if op.edges:
        wanted = {selector.edge_id() for selector in op.edges}
        existing = {edge.edge_id for edge in schema.core_schema.edge_config.edges}
        unknown = sorted(wanted - existing, key=str)
        if unknown:
            raise OpRefusal(
                f"remove_edges: unknown edges: {unknown}",
                check="unknown-edge",
                subjects=edge_subjects(unknown),
            )
        apply_remove_edge_ids(manifest, wanted)
    if not removed:
        return
    _splice_superproperties(
        schema.core_schema,
        {
            edge.edge_id
            for edge in schema.core_schema.edge_config.edges
            if edge.relation in removed
        },
    )
    edge_config_before = schema.core_schema.edge_config
    apply_relation_removal_to_db_profile(schema.db_profile, removed)
    schema.db_profile = _revalidate_db_profile(schema.db_profile)
    schema.core_schema = CoreSchema(
        vertex_config=schema.core_schema.vertex_config,
        edge_config=schema.core_schema.edge_config.with_edges(
            [
                edge
                for edge in schema.core_schema.edge_config.edges
                if edge.relation not in removed
            ]
        ),
    )
    schema.finish_init()

    if manifest.ingestion_model is not None:
        from graflo.architecture.contract.ingestion.resource import Resource

        _clear_stranded_flags(
            manifest, edge_config_before, schema.core_schema.edge_config
        )
        resources: list[Resource] = []
        for resource in manifest.ingestion_model.resources:
            payload = resource.to_dict(skip_defaults=False)
            payload["pipeline"] = rewrite_remove_relations_in_pipeline(
                resource.pipeline, removed
            )
            for key in ("infer_edge_only", "infer_edge_except"):
                specs = payload.get(key)
                if isinstance(specs, list):
                    payload[key] = [
                        spec
                        for spec in specs
                        if not (
                            isinstance(spec, dict) and spec.get("relation") in removed
                        )
                    ]
            extra_weights = payload.get("extra_weights")
            if isinstance(extra_weights, list):
                payload["extra_weights"] = [
                    entry
                    for entry in extra_weights
                    if not (
                        isinstance(entry, dict)
                        and isinstance(entry.get("edge"), dict)
                        and entry["edge"].get("relation") in removed
                    )
                ]
            resources.append(Resource.model_validate(payload))
        manifest.ingestion_model.resources = resources
        manifest.ingestion_model = IngestionModel.model_validate(
            manifest.ingestion_model.to_dict(skip_defaults=False)
        )


def _clear_stranded_flags(
    manifest: GraphManifest, before: EdgeConfig, after: EdgeConfig
) -> None:
    """Clear ``emit_inverse`` on steps whose inverse edge the removal took.

    A step that mirrored into a removed inverse edge has nothing left to write
    into. Run before steps are dropped, while step positions still hold.
    """
    from .ingestion import set_emit_inverse_flags, stranded_emission_flags

    stranded = stranded_emission_flags(manifest, before, after)
    if stranded:
        set_emit_inverse_flags(manifest, stranded, False)


def _splice_superproperties(core: CoreSchema, removed: set[EdgeId]) -> None:
    """Splice removed edges out of the relation hierarchy, in place."""
    for edge_id, parents in spliced_superproperties(
        core.edge_config.edges, removed
    ).items():
        core.edge_config.edge_for(edge_id).subproperty_of = parents


def apply_remove_edge_ids(
    manifest: GraphManifest, removed_edge_ids: set[EdgeId]
) -> None:
    """Remove edges by logical triple and prune related references."""
    if not removed_edge_ids:
        return
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "remove_edge_ids requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )
    _splice_superproperties(schema.core_schema, removed_edge_ids)

    surviving = [
        edge
        for edge in schema.core_schema.edge_config.edges
        if edge.edge_id not in removed_edge_ids
    ]
    edge_config_before = schema.core_schema.edge_config
    apply_edge_id_removal_to_db_profile(schema.db_profile, removed_edge_ids)
    retain_native_inverses(schema.db_profile, _relations_of(surviving))
    schema.db_profile = _revalidate_db_profile(schema.db_profile)
    schema.core_schema = CoreSchema(
        vertex_config=schema.core_schema.vertex_config,
        edge_config=schema.core_schema.edge_config.with_edges(surviving),
    )
    schema.finish_init()

    if manifest.ingestion_model is None:
        return

    from graflo.architecture.contract.ingestion.resource import Resource

    _clear_stranded_flags(manifest, edge_config_before, schema.core_schema.edge_config)

    resources: list[Resource] = []
    for resource in manifest.ingestion_model.resources:
        payload = resource.to_dict(skip_defaults=False)
        payload["pipeline"] = rewrite_remove_edge_ids_in_pipeline(
            resource.pipeline, removed_edge_ids
        )
        for key in ("infer_edge_only", "infer_edge_except"):
            specs = payload.get(key)
            if isinstance(specs, list):
                payload[key] = [
                    spec
                    for spec in specs
                    if _edge_id_from_resource_spec(spec) not in removed_edge_ids
                ]
        extra_weights = payload.get("extra_weights")
        if isinstance(extra_weights, list):
            payload["extra_weights"] = [
                entry
                for entry in extra_weights
                if _edge_id_from_resource_spec(entry) not in removed_edge_ids
            ]
        resources.append(Resource.model_validate(payload))
    manifest.ingestion_model.resources = resources
    manifest.ingestion_model = IngestionModel.model_validate(
        manifest.ingestion_model.to_dict(skip_defaults=False)
    )


def apply_project_manifest(manifest: GraphManifest, op: ProjectManifestOp) -> None:
    """Project manifest to surviving vertices/edges with consistent cascade.

    A resource the cascade shortened is kept trimmed, with a warning naming it,
    or dropped under ``partial_resources="drop"``.
    """
    from .canonicalize import canonical_payload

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


def apply_merge_edges(manifest: GraphManifest, op: MergeEdgesOp) -> None:
    """Merge edge relation names into one canonical relation."""
    if op.into in set(op.sources):
        raise OpRefusal(
            "merge_edges: `sources` must not include `into`",
            check="invalid-op",
            subjects=(op.into,),
        )
    relation_map = {source: op.into for source in op.sources}
    schema = manifest.graph_schema
    if schema is not None:
        # Collapse the schema edges *first*, on the model, so `merge_edge_pair` unions
        # properties and identities. Renaming first would leave two edges under one
        # edge_id, which `EdgeConfig` now rejects — and silently shadowed one of them
        # before it did. The profile is renamed in place ahead of the assignment
        # because assigning `core_schema` revalidates the profile against it.
        apply_relation_rename_to_db_profile(schema.db_profile, relation_map)
        merge_relation_entries_in_db_profile(schema.db_profile)
        edge_config = schema.core_schema.edge_config
        merged_edges = remap_relation_and_merge_edges(edge_config.edges, relation_map)
        inverses, symmetric = remap_inverses(
            edge_config.inverses,
            edge_config.symmetric,
            relation_map,
            kind="merge_edges",
        )
        remapped = EdgeConfig(
            edges=list(edge_config.edges),
            inverses=inverses,
            symmetric=symmetric,
        )
        schema.core_schema = CoreSchema(
            vertex_config=schema.core_schema.vertex_config,
            edge_config=remapped.with_edges(merged_edges),
        )
        schema.db_profile = _revalidate_db_profile(schema.db_profile)
    # Deliberately non-injective, so this takes the unguarded internal path. Schema and
    # profile are already collapsed; this carries the rename into ingestion. Reapplying
    # the map to the profile is a no-op because `into` is never one of `sources`.
    _rename_relations_inplace(manifest, relation_map)


def _refuse_unknown_edge_properties(
    op_name: str,
    schema: Schema,
    named: dict[str, set[str]],
    per_edge: dict[EdgeId, set[str]] | None = None,
) -> None:
    """Refuse a relation or triple no edge carries, and a property it lacks.

    A relation-addressed change applies per edge, so a property on only some
    sibling edges is ordinary; one on *none* of them, or a per-edge change to
    a property that edge lacks, is a mistake in the change set, and skipping it
    would record a change that changed nothing.
    """
    edges = schema.core_schema.edge_config.edges
    declared: dict[str, set[str]] = {}
    for edge in edges:
        if edge.relation is not None:
            declared.setdefault(edge.relation, set()).update(
                field.name for field in edge.properties
            )
    unknown_relations = sorted(set(named) - set(declared))
    if unknown_relations:
        raise OpRefusal(
            f"{op_name}: unknown relations: {unknown_relations}",
            check="unknown-relation",
            subjects=name_subjects(unknown_relations),
        )
    unknown: dict[Any, list[str]] = {
        relation: missing
        for relation, fields in sorted(named.items())
        if (missing := sorted(fields - declared[relation]))
    }
    subjects = [
        prop_subject(relation, field)
        for relation, fields in unknown.items()
        for field in fields
    ]
    on_edge = {
        edge.edge_id: {field.name for field in edge.properties} for edge in edges
    }
    for edge_id, fields in (per_edge or {}).items():
        if edge_id not in on_edge:
            raise OpRefusal(
                f"{op_name}: unknown edge: {edge_id}",
                check="unknown-edge",
                subjects=(edge_subject(*edge_id),),
            )
        if missing := sorted(fields - on_edge[edge_id]):
            unknown[edge_id] = missing
            subjects.extend(
                prop_subject(edge_subject(*edge_id), field) for field in missing
            )
    if unknown:
        raise OpRefusal(
            f"{op_name}: unknown properties: {unknown}",
            check="unknown-property",
            subjects=tuple(sorted(subjects)),
        )


def apply_rename_edge_properties(
    manifest: GraphManifest, op: RenameEdgePropertiesOp
) -> None:
    """Rename edge properties by relation or by triple and propagate references."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "rename_edge_properties requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )
    _refuse_unknown_edge_properties(
        "rename_edge_properties",
        schema,
        {relation: set(renames) for relation, renames in op.renames.items()},
        {entry.edge_id(): set(entry.renames) for entry in op.per_edge},
    )
    for edge in schema.core_schema.edge_config.edges:
        if renames := op.renames_for(edge.edge_id):
            _refuse_folding_renames(
                "rename_edge_properties",
                f"edge {edge.edge_id}",
                [field.name for field in edge.properties],
                renames,
                subject_owner=edge_subject(*edge.edge_id),
            )
    for edge in schema.core_schema.edge_config.edges:
        renames = op.renames_for(edge.edge_id)
        if not renames:
            continue
        seen: set[str] = set()
        new_properties: list[Field] = []
        for field in edge.properties:
            new_name = renames.get(field.name, field.name)
            if new_name in seen:
                continue
            seen.add(new_name)
            new_properties.append(field.model_copy(update={"name": new_name}))
        edge.properties = new_properties
        edge.identities = [
            [
                renames.get(token, token)
                if token not in {"source", "target", "relation"}
                else token
                for token in identity
            ]
            for identity in edge.identities
        ]
    renames_by_edge = {entry.edge_id(): dict(entry.renames) for entry in op.per_edge}
    apply_edge_property_rename_to_db_profile(
        schema.db_profile, op.renames, renames_by_edge=renames_by_edge
    )
    schema.db_profile = _revalidate_db_profile(schema.db_profile)
    schema.finish_init()

    _rebuild_ingestion_with_pipeline_rewrite(
        manifest,
        lambda pipeline: rewrite_edge_properties_in_pipeline(
            pipeline, renames_by_relation=op.renames, renames_by_edge=renames_by_edge
        ),
    )


def apply_remove_edge_properties(
    manifest: GraphManifest, op: RemoveEdgePropertiesOp
) -> None:
    """Remove edge properties by relation or by triple and clean references."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "remove_edge_properties requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )
    removals = {relation: set(fields) for relation, fields in op.removals.items()}
    removals_by_edge = {entry.edge_id(): set(entry.fields) for entry in op.per_edge}
    _refuse_unknown_edge_properties(
        "remove_edge_properties", schema, removals, removals_by_edge
    )
    for edge in schema.core_schema.edge_config.edges:
        remove_fields = op.removals_for(edge.edge_id)
        if not remove_fields:
            continue
        blocked_tokens = set().union(
            *[
                set(identity) - {"source", "target", "relation"}
                for identity in edge.identities
            ]
        )
        overlap = sorted(blocked_tokens & remove_fields)
        if overlap:
            raise OpRefusal(
                "remove_edge_properties cannot remove identity fields "
                f"for edge {edge.edge_id}: {overlap}",
                check="identity-field",
                subjects=tuple(
                    prop_subject(edge_subject(*edge.edge_id), field)
                    for field in overlap
                ),
            )
        edge.properties = [
            field for field in edge.properties if field.name not in remove_fields
        ]
    apply_edge_property_removal_to_db_profile(
        schema.db_profile, removals, removals_by_edge=removals_by_edge
    )
    schema.db_profile = _revalidate_db_profile(schema.db_profile)
    schema.finish_init()
    _rebuild_ingestion_with_pipeline_rewrite(
        manifest,
        lambda pipeline: rewrite_edge_properties_in_pipeline(
            pipeline, removals_by_relation=removals, removals_by_edge=removals_by_edge
        ),
    )


def _refuse_redeclaration(
    prior: Field, incoming: Field, *, owner: str, subject_owner: str
) -> None:
    """Accept an addition that restates an existing property, refuse one that changes it.

    ``add_*_properties`` is additive by contract, and its inverse
    (``_invert_add_vertex_properties``) is a single op computed against the
    pre-state: it removes the names the addition introduced. Letting an addition
    also *retype* or *reground* an existing property would need a second op to
    restore the old value, so the inverse would silently stop reconstructing the
    pre-state -- a worse failure than the silent skip this replaces, because it
    corrupts revert rather than one apply. Retyping is ``change_field_types``
    and regrounding is ``set_field_semantics``; both are inverted properly.

    A bare name over an existing property stays a no-op: it declares nothing the
    property does not already say.
    """
    try:
        merged = merge_fields(prior, incoming, owner=owner)
    except FieldMergeConflict as conflict:
        # Re-raised in the caller's vocabulary: the author wrote an addition,
        # not a merge, so "retype one side before merging" names a step they
        # never took.
        raise OpRefusal(
            f"add_properties: {owner} already declares property {prior.name!r} as "
            f"{format_field_type_label(prior)}, which the addition contradicts "
            f"({conflict.reason}). Use change_field_types to retype it.",
            check="definition-conflict",
            subjects=(prop_subject(subject_owner, prior.name),),
        ) from None
    if merged.to_dict(skip_defaults=False) == prior.to_dict(skip_defaults=False):
        return
    raise OpRefusal(
        f"add_properties: {owner} already declares property {prior.name!r} as "
        f"{format_field_type_label(prior)}; the addition would change it to "
        f"{format_field_type_label(incoming)}. Use change_field_types to retype "
        "it and set_field_semantics to reground it.",
        check="definition-conflict",
        subjects=(prop_subject(subject_owner, prior.name),),
    )


def apply_add_vertex_properties(
    manifest: GraphManifest, op: AddVertexPropertiesOp
) -> None:
    """Append new vertex properties to existing vertices.

    A property typed so the profile's backend cannot store it is refused, as a
    retype to that type is.
    """
    from .physical import _assert_supported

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


def apply_add_edge_properties(manifest: GraphManifest, op: AddEdgePropertiesOp) -> None:
    """Append new edge properties to existing relations or edge triples.

    A property typed so the profile's backend cannot store it is refused, as a
    retype to that type is.
    """
    from .physical import _assert_supported

    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "add_edge_properties requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )
    edges = schema.core_schema.edge_config.edges
    known = {edge.relation for edge in edges if edge.relation is not None}
    unknown = sorted(set(op.additions) - known)
    if unknown:
        raise OpRefusal(
            f"add_edge_properties: unknown relations: {unknown}",
            check="unknown-relation",
            subjects=name_subjects(unknown),
        )
    edge_ids = {edge.edge_id for edge in edges}
    unknown_edges = [e.edge_id() for e in op.per_edge if e.edge_id() not in edge_ids]
    if unknown_edges:
        raise OpRefusal(
            f"add_edge_properties: unknown edges: {unknown_edges}",
            check="unknown-edge",
            subjects=edge_subjects(unknown_edges),
        )
    for edge in edges:
        additions = op.additions_for(edge.edge_id)
        if not additions:
            continue
        existing = {field.name: field for field in edge.properties}
        for entry in additions:
            field = Field(name=entry, type=None) if isinstance(entry, str) else entry
            prior = existing.get(field.name)
            if prior is not None:
                _refuse_redeclaration(
                    prior,
                    field,
                    owner=f"edge {edge.edge_id!r}",
                    subject_owner=edge_subject(*edge.edge_id),
                )
                continue
            _assert_supported(manifest, field, edge_subject(*edge.edge_id))
            edge.properties.append(field.model_copy(deep=True))
            existing[field.name] = field
    schema.finish_init()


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

    from .ingestion import set_emit_inverse_flags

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


def _refuse_merge_manifests(manifest: GraphManifest, op: MergeManifestsOp) -> None:
    raise OpRefusal(
        "merge_manifests is binary; use "
        "graflo.architecture.evolution.merge_manifests(left, right, op)",
        check="invalid-op",
    )


@cache
def appliers() -> dict[type, Callable[[GraphManifest, Any], None]]:
    """Each op type's in-place apply function. Total over the op vocabulary.

    Built on first use: the handlers in ``identity``, ``structure``,
    ``physical``, ``semantics`` and ``ingestion`` import from this module.
    """
    from .identity import (
        apply_add_secondary_identities,
        apply_remove_secondary_identities,
        apply_replace_edge_identities,
        apply_replace_identity,
    )
    from .ingestion import (
        apply_add_resource_transforms,
        apply_add_resources,
        apply_ensure_extracted_fields,
        apply_remove_resources,
        apply_reorder_resources,
        apply_replace_resources,
        apply_set_inverse_emission,
    )
    from .physical import (
        apply_add_edge_indexes,
        apply_add_vertex_indexes,
        apply_change_field_types,
        apply_remove_edge_indexes,
        apply_remove_vertex_indexes,
        apply_set_bindings,
        apply_set_db_profile,
        apply_set_edge_directed,
        apply_set_native_inverses,
    )
    from .semantics import (
        apply_set_edge_descriptions,
        apply_set_edge_semantics,
        apply_set_edge_subproperty_of,
        apply_set_field_semantics,
        apply_set_vertex_descriptions,
        apply_set_vertex_semantics,
        apply_set_vertex_subclass_of,
    )
    from .structure import apply_add_edges, apply_add_vertices, apply_retarget_edges

    return {
        MergeManifestsOp: _refuse_merge_manifests,
        RemoveVerticesOp: apply_remove_vertices,
        MergeVerticesOp: apply_merge_vertices,
        CanonicalizeOp: apply_canonicalize,
        RenameVertexPropertiesOp: apply_rename_vertex_properties,
        RemoveVertexPropertiesOp: apply_remove_vertex_properties,
        AddVertexPropertiesOp: apply_add_vertex_properties,
        RenameVerticesOp: apply_rename_vertices,
        RenameRelationsOp: apply_rename_relations,
        RenameResourcesOp: apply_rename_resources,
        RemoveEdgesOp: apply_remove_edges,
        MergeEdgesOp: apply_merge_edges,
        RenameEdgePropertiesOp: apply_rename_edge_properties,
        RemoveEdgePropertiesOp: apply_remove_edge_properties,
        AddEdgePropertiesOp: apply_add_edge_properties,
        DeclareEdgeInversesOp: apply_declare_edge_inverses,
        RetractEdgeInversesOp: apply_retract_edge_inverses,
        AddInverseEdgesOp: apply_add_inverse_edges,
        SetInverseEmissionOp: apply_set_inverse_emission,
        SetNativeInversesOp: apply_set_native_inverses,
        ProjectManifestOp: apply_project_manifest,
        ReplaceIdentityOp: apply_replace_identity,
        AddSecondaryIdentitiesOp: apply_add_secondary_identities,
        RemoveSecondaryIdentitiesOp: apply_remove_secondary_identities,
        ReplaceEdgeIdentitiesOp: apply_replace_edge_identities,
        AddVerticesOp: apply_add_vertices,
        AddEdgesOp: apply_add_edges,
        RetargetEdgesOp: apply_retarget_edges,
        ChangeFieldTypesOp: apply_change_field_types,
        AddVertexIndexesOp: apply_add_vertex_indexes,
        RemoveVertexIndexesOp: apply_remove_vertex_indexes,
        AddEdgeIndexesOp: apply_add_edge_indexes,
        RemoveEdgeIndexesOp: apply_remove_edge_indexes,
        SetEdgeDirectedOp: apply_set_edge_directed,
        SetBindingsOp: apply_set_bindings,
        SetDbProfileOp: apply_set_db_profile,
        SetVertexSemanticsOp: apply_set_vertex_semantics,
        SetVertexDescriptionsOp: apply_set_vertex_descriptions,
        SetVertexSubclassOfOp: apply_set_vertex_subclass_of,
        SetEdgeDescriptionsOp: apply_set_edge_descriptions,
        SetEdgeSubpropertyOfOp: apply_set_edge_subproperty_of,
        SetEdgeSemanticsOp: apply_set_edge_semantics,
        SetFieldSemanticsOp: apply_set_field_semantics,
        SanitizeOp: apply_sanitize,
        AddResourceTransformsOp: apply_add_resource_transforms,
        EnsureExtractedFieldsOp: apply_ensure_extracted_fields,
        AddResourcesOp: apply_add_resources,
        RemoveResourcesOp: apply_remove_resources,
        ReplaceResourcesOp: apply_replace_resources,
        ReorderResourcesOp: apply_reorder_resources,
    }


def _dispatch_op(manifest: GraphManifest, op: Any) -> None:
    """Dispatch a single evolution op to its in-place apply function."""
    handler = appliers().get(type(op))
    if handler is None:
        raise TypeError(f"Unsupported evolution op: {type(op)!r}")
    handler(manifest, op)


def _inverse_advisories(manifest: GraphManifest) -> list[InverseFinding]:
    schema = manifest.graph_schema
    if schema is None:
        return []
    return schema.core_schema.edge_config.inverse_advisory_findings()


def _check_reviewed(reviewed: Collection[str]) -> None:
    try:
        check_reviewed(reviewed)
    except ValueError as exc:
        raise OpRefusal(str(exc), check="unsuppressible-finding") from exc


def inverse_advisory_delta(
    before: GraphManifest,
    after: GraphManifest,
    *,
    reviewed: Collection[str] = (),
) -> FindingsDelta:
    """The inverse findings a change from *before* to *after* raised and settled.

    The findings :func:`apply_evolution` logs, typed and with stable ids, for a
    caller that aggregates them across runs.

    Raises:
        OpRefusal: ``unsuppressible-finding`` when *reviewed* names a finding
            kind that cannot be silenced.
    """
    _check_reviewed(reviewed)
    return inverse_findings_delta(
        _inverse_advisories(before), _inverse_advisories(after), reviewed=reviewed
    )


def _apply_one(manifest: GraphManifest, op: Any) -> None:
    """Apply *op*; a validation failure on the result is refused as ``invalid-result``.

    Preconditions raise their own :class:`OpRefusal`. Anything else a handler
    lets through as :class:`ValueError` (a validator on the changed manifest,
    ``finish_init``) is the op producing a manifest that does not hold
    together, which is a refusal too. Other refusals pass through unchanged.
    """
    try:
        _dispatch_op(manifest, op)
    except Refusal:
        raise
    except ValueError as exc:
        raise OpRefusal(str(exc), check="invalid-result") from exc


def apply_manifest_ops_inplace(
    manifest: GraphManifest,
    ops: Sequence[ManifestOp],
) -> None:
    """Apply each evolution op to *manifest* in place.

    Does not copy the manifest, bump schema version, or call :meth:`GraphManifest.finish_init`.
    Callers that need re-validation after mutation should invoke ``finish_init`` themselves.

    ``MergeManifestsOp`` is rejected at dispatch — use
    :func:`~graflo.architecture.evolution.merge.merge_manifests` instead.
    """
    for op in ops:
        _apply_one(manifest, op)


def apply_evolution(
    manifest: GraphManifest,
    ops: Sequence[ManifestOp],
    *,
    bump_version: bool | Literal["minor"] = "minor",
    finish_init: bool = True,
    strict_references: bool = False,
    dynamic_edge_feedback: bool = False,
    reviewed: Collection[str] = (),
) -> GraphManifest:
    """Return a deep copy of *manifest* with *ops* applied and optionally re-initialized.

    Compare before/after contract identity with :func:`graflo.migrate.io.manifest_hash`
    (stable hash over schema, ingestion_model, and bindings blocks).

    Inverse findings the ops raise are logged with their ids; those whose id is
    in *reviewed* are not. :func:`inverse_advisory_delta` returns the same
    findings typed.

    ``MergeManifestsOp`` is rejected at dispatch — use
    :func:`~graflo.architecture.evolution.merge.merge_manifests` instead.

    Raises:
        OpRefusal: ``unsuppressible-finding`` when *reviewed* names a finding
            kind that cannot be silenced.
    """
    _check_reviewed(reviewed)
    out = manifest.model_copy(deep=True)
    for op in ops:
        _apply_one(out, op)

    delta = inverse_advisory_delta(manifest, out, reviewed=reviewed)
    for finding in delta.new:
        logger.warning("declared inverses: %s [%s]", finding.message, finding.id)

    _bump_schema_version(out, bump_version)

    if finish_init:
        try:
            out.finish_init(
                strict_references=strict_references,
                dynamic_edge_feedback=dynamic_edge_feedback,
            )
        except Refusal:
            raise
        except ValueError as exc:
            raise OpRefusal(str(exc), check="invalid-result") from exc
    return out
