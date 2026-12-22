"""The laws of the edges ops: how each applies, what it writes and reads, how it is undone."""

from __future__ import annotations

import logging
from typing import Any

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import EdgeId
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema import Schema
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.edge import (
    Edge,
    EdgeConfig,
    remap_inverses,
)
from graflo.architecture.schema.hierarchy import (
    rewrite_edge_refs,
)
from graflo.architecture.schema.vertex import Property

from .. import ops
from ..apply import (
    _rebuild_ingestion_with_pipeline_rewrite,
    _revalidate_db_profile,
    fold_renamed_properties,
    prune_bindings_for_resources,
)
from ..db_profile import (
    apply_edge_property_removal_to_db_profile,
    apply_edge_property_rename_to_db_profile,
    apply_relation_removal_to_db_profile,
    apply_relation_rename_to_db_profile,
    merge_relation_entries_in_db_profile,
)
from ..footprint import (
    PROPERTY,
    RelationAliases,
    Slot,
    _edge_selector_reads,
    _edge_triple_writes,
    _relation_members,
    edge_property_slot,
    edge_slot,
    relation_slot,
    vertex_slot,
)
from ..merge_core import remap_relation_and_merge_edges
from ..ops import (
    AddEdgePropertiesOp,
    AddEdgesOp,
    EdgePropertyAdditions,
    EdgePropertyRemovals,
    EdgePropertyRenames,
    EdgeRef,
    EdgeRetargetEntry,
    ManifestOp,
    MergeEdgesOp,
    RemoveEdgePropertiesOp,
    RemoveEdgesOp,
    RenameEdgePropertiesOp,
    RenameRelationsOp,
    RetargetEdgesOp,
    SetEdgeDirectedOp,
)
from ..pipeline_fold import revised
from ..references import Kind
from ..refusal_subjects import edge_subject, edges, names, prop_subject
from ..refusal_subjects import edges as edge_subjects
from ..refusal_subjects import names as name_subjects
from ..rewrite import (
    rewrite_edge_properties_in_pipeline,
    rewrite_remove_relations_in_pipeline,
)
from ..source_pruning import prune_sources_for_removed
from . import register
from ._shared import (
    _apply_renames,
    _cascading,
    _chains,
    _clear_stranded_flags,
    _drop_dead_resources,
    _edges,
    _flip,
    _per_edge_reads,
    _pruning,
    _refuse_folding_renames,
    _refuse_redeclaration,
    _relation_endpoints,
    _selectors,
    _splice_superproperties,
    _superproperty_reads,
    apply_remove_edge_ids,
)

logger = logging.getLogger(__name__)


def _rename_relations_inplace(
    manifest: GraphManifest, relation_map: dict[str, str]
) -> None:
    """Apply a relation rename map without the injectivity guard.

    Internal entry point for :func:`apply_merge_edges`, which merges *by* mapping
    several relations onto one and so is deliberately non-injective.
    """
    # `_apply_renames` already rewrites the db_profile relation keys, and it
    # replaces `manifest.graph_schema` wholesale — so the profile must not be renamed
    # a second time here (a chained map like {r1: r2, r2: r3} would merge with
    # itself and take the profile to r3 while the schema stopped at r2), and the
    # schema has to be re-read afterwards rather than captured before.
    _apply_renames(manifest, {Kind.RELATION: relation_map})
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
        wanted = {selector.edge_id for selector in op.edges}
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
    edges_before = {edge.edge_id for edge in schema.core_schema.edge_config.edges}
    dead = prune_sources_for_removed(
        manifest,
        removed_vertices=set(),
        removed_edges={
            edge.edge_id
            for edge in schema.core_schema.edge_config.edges
            if edge.relation in removed
        },
        declared_vertices=schema.core_schema.vertex_config.vertex_set,
        declared_edges=edges_before,
    )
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
        prune_bindings_for_resources(manifest, _drop_dead_resources(manifest, dead))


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
        {entry.edge_id: set(entry.renames) for entry in op.per_edge},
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
        edge.properties = fold_renamed_properties(
            edge.properties,
            renames,
            owner=f"edge {edge.edge_id}",
            subject_owner=edge_subject(*edge.edge_id),
        )
        edge.identities = [
            [
                renames.get(token, token)
                if token not in {"source", "target", "relation"}
                else token
                for token in identity
            ]
            for identity in edge.identities
        ]
    renames_by_edge = {entry.edge_id: dict(entry.renames) for entry in op.per_edge}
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
    _rename_owner_properties(manifest, op)


def _rename_owner_properties(
    manifest: GraphManifest, op: RenameEdgePropertiesOp
) -> None:
    """Each aggregate block's ``owner_property`` follows its edge's property rename."""
    if manifest.ingestion_model is None:
        return
    for resource in manifest.ingestion_model.resources:
        block = resource.aggregate
        if block is None:
            continue
        edges = [
            revised(
                edge,
                owner_property=op.renames_for(edge.edge_id).get(
                    edge.owner_property, edge.owner_property
                ),
            )
            if edge.owner_property is not None
            else edge
            for edge in block.edges
        ]
        if edges != block.edges:
            resource.aggregate = revised(block, edges=edges)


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
    removals_by_edge = {entry.edge_id: set(entry.properties) for entry in op.per_edge}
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
                "remove_edge_properties cannot remove identity properties "
                f"for edge {edge.edge_id}: {overlap}",
                check="identity-property",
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


def apply_add_edge_properties(manifest: GraphManifest, op: AddEdgePropertiesOp) -> None:
    """Append new edge properties to existing relations or edge triples.

    A property typed so the profile's backend cannot store it is refused, as a
    retype to that type is.
    """
    from ..physical import _assert_supported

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
    unknown_edges = [e.edge_id for e in op.per_edge if e.edge_id not in edge_ids]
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
            field = Property(name=entry, type=None) if isinstance(entry, str) else entry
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


@_cascading
def _retarget_edges_writes(
    op: ops.RetargetEdgesOp, base: GraphManifest | None
) -> set[Slot]:
    # Both triples: the edge it moves away from one, and the edge it creates
    # at the other, which an edge added there by the other side collides with.
    return {
        edge_slot(*edge_id)
        for entry in op.edges
        for edge_id in (entry.edge_id, entry.retargeted_edge_id())
    }


def _set_edge_directed_writes(
    op: ops.SetEdgeDirectedOp, base: GraphManifest | None
) -> set[Slot]:
    return {(*edge_slot(*entry.edge_id), "directed") for entry in op.edges}


@_pruning
@_cascading
def _remove_edges_writes(
    op: ops.RemoveEdgesOp, base: GraphManifest | None
) -> set[Slot]:
    slots = {relation_slot(relation) for relation in op.relations}
    slots |= {edge_slot(*selector.edge_id) for selector in op.edges}
    return slots


@_cascading
def _rename_relations_writes(
    op: ops.RenameRelationsOp, base: GraphManifest | None
) -> set[Slot]:
    # `{old: new}` -- both names are occupied.
    slots: set[Slot] = set()
    for old, new in op.renames.items():
        slots |= {relation_slot(old), relation_slot(new)}
    return slots


@_cascading
def _merge_edges_writes(op: ops.MergeEdgesOp, base: GraphManifest | None) -> set[Slot]:
    slots = {relation_slot(relation) for relation in op.sources}
    slots.add(relation_slot(op.into))
    return slots


def _add_edge_properties_writes(
    op: ops.AddEdgePropertiesOp, base: GraphManifest | None
) -> set[Slot]:
    slots: set[Slot] = {(*relation_slot(rel), PROPERTY) for rel in op.additions}
    slots |= {edge_property_slot(*entry.edge_id) for entry in op.per_edge}
    return slots


@_cascading
def _remove_edge_properties_writes(
    op: ops.RemoveEdgePropertiesOp, base: GraphManifest | None
) -> set[Slot]:
    slots: set[Slot] = {(*relation_slot(rel), PROPERTY) for rel in op.removals}
    slots |= {edge_property_slot(*entry.edge_id) for entry in op.per_edge}
    return slots


@_cascading
def _rename_edge_properties_writes(
    op: ops.RenameEdgePropertiesOp, base: GraphManifest | None
) -> set[Slot]:
    slots: set[Slot] = {(*relation_slot(rel), PROPERTY) for rel in op.renames}
    slots |= {edge_property_slot(*entry.edge_id) for entry in op.per_edge}
    return slots


def _add_edges_reads(
    op: ops.AddEdgesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for edge in op.edges:
        reads |= {vertex_slot(edge.source), vertex_slot(edge.target)}
        if edge.by is not None:
            reads.add(vertex_slot(edge.by))
        reads |= _superproperty_reads(edge.edge_id, edge.subproperty_of, base)
    return reads


def _retarget_edges_reads(
    op: ops.RetargetEdgesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for entry in op.edges:
        reads |= {vertex_slot(entry.source), vertex_slot(entry.target)}
        reads |= {
            vertex_slot(name)
            for name in (entry.new_source, entry.new_target)
            if name is not None
        }
    return reads


def _remove_edges_reads(
    op: ops.RemoveEdgesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for selector in op.edges:
        reads |= {vertex_slot(selector.source), vertex_slot(selector.target)}
    for relation in op.relations:
        reads |= _relation_endpoints(base, relation, aliases)
    return reads


def _add_edge_properties_reads(
    op: ops.AddEdgePropertiesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for relation in op.additions:
        reads |= _relation_endpoints(base, relation, aliases)
        reads |= _relation_members(relation, aliases)
    reads |= _per_edge_reads(op.per_edge)
    return reads


def _remove_edge_properties_reads(
    op: ops.RemoveEdgePropertiesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for relation in op.removals:
        reads |= _relation_endpoints(base, relation, aliases)
        reads |= _relation_members(relation, aliases)
    reads |= _per_edge_reads(op.per_edge)
    return reads


def _rename_edge_properties_reads(
    op: ops.RenameEdgePropertiesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for relation in op.renames:
        reads |= _relation_endpoints(base, relation, aliases)
        reads |= _relation_members(relation, aliases)
    reads |= _per_edge_reads(op.per_edge)
    return reads


def _rename_relations_reads(
    op: ops.RenameRelationsOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for relation in op.renames:
        reads |= _relation_endpoints(base, relation, aliases)
    return reads


def _merge_edges_reads(
    op: ops.MergeEdgesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for relation in [*op.sources, op.into]:
        reads |= _relation_endpoints(base, relation, aliases)
    return reads


def _invert_add_edges(op: AddEdgesOp, _manifest: GraphManifest) -> ManifestOp:
    # ``apply_add_edges`` rejects an edge that already exists, so every listed
    # triple is new and removing exactly those triples is the exact inverse.
    return RemoveEdgesOp(edges=_selectors(op.edges))


def _invert_remove_edges(
    op: RemoveEdgesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore every edge the op addressed, by relation and by triple alike."""
    relations = set(op.relations)
    edge_ids = {selector.edge_id for selector in op.edges}
    edges = [
        edge
        for edge in _edges(manifest)
        if edge.relation in relations or edge.edge_id in edge_ids
    ]
    if not edges or edge_ids - {edge.edge_id for edge in edges}:
        return None
    return AddEdgesOp(edges=edges)


def _by_relation_or_edge(
    manifest: GraphManifest, per_edge: dict[EdgeId, list[Any]]
) -> tuple[dict[str, list[Any]], dict[EdgeId, list[Any]]]:
    """*per_edge* collapsed to one entry per relation where every edge agrees.

    A relation whose edges all carry the same non-empty entry is addressed as
    the relation; the rest stay per edge, so siblings that disagree are each
    restored exactly.
    """
    by_relation: dict[str, list[Any]] = {}
    for edge in _edges(manifest):
        if edge.relation is not None:
            by_relation.setdefault(edge.relation, []).append(edge.edge_id)
    relation_wide: dict[str, list[Any]] = {}
    rest = dict(per_edge)
    for relation, edge_ids in by_relation.items():
        entries = [per_edge.get(edge_id, []) for edge_id in edge_ids]
        first = entries[0]
        if first and all(_same_entries(entry, first) for entry in entries[1:]):
            relation_wide[relation] = first
            for edge_id in edge_ids:
                rest.pop(edge_id, None)
    return relation_wide, {edge_id: entry for edge_id, entry in rest.items() if entry}


def _same_entries(a: list[Any], b: list[Any]) -> bool:
    def _key(entry: Any) -> Any:
        return entry if isinstance(entry, str) else entry.to_dict(skip_defaults=False)

    return [_key(x) for x in a] == [_key(x) for x in b]


def _selector(edge_id: EdgeId) -> dict[str, Any]:
    return {"source": edge_id[0], "target": edge_id[1], "relation": edge_id[2]}


def _invert_add_edge_properties(
    op: AddEdgePropertiesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Remove only what the op added, from each edge it added it to.

    The forward op skips a name an edge already has, so what it added is read
    per edge off the pre-state; a relation whose edges all gained the same
    names is removed relation-wide, the rest per edge.
    """
    edges = {edge.edge_id: edge for edge in _edges(manifest)}
    relations = {edge_id[2] for edge_id in edges if edge_id[2] is not None}
    if set(op.additions) - relations or any(
        entry.edge_id not in edges for entry in op.per_edge
    ):
        return None
    added: dict[EdgeId, list[Any]] = {}
    for edge_id, edge in edges.items():
        present = {field.name for field in edge.properties}
        names: list[str] = []
        for entry in op.additions_for(edge_id):
            name = entry if isinstance(entry, str) else entry.name
            if name not in present and name not in names:
                names.append(name)
        added[edge_id] = names
    removals, per_edge = _by_relation_or_edge(manifest, added)
    if not removals and not per_edge:
        return None
    return RemoveEdgePropertiesOp(
        removals=removals,
        per_edge=[
            EdgePropertyRemovals(**_selector(edge_id), properties=names)
            for edge_id, names in per_edge.items()
        ],
    )


def _invert_remove_edge_properties(
    op: RemoveEdgePropertiesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Re-declare what was removed, on each edge, as that edge declared it.

    A relation whose edges all declared the same fields gets them back
    relation-wide, the rest per edge. ``invert_op`` withholds the result when
    re-adding does not reproduce the pre-state (property order, profile
    entries the removal pruned).
    """
    restored: dict[EdgeId, list[Any]] = {}
    for edge in _edges(manifest):
        removed = op.removals_for(edge.edge_id)
        restored[edge.edge_id] = [f for f in edge.properties if f.name in removed]
    additions, per_edge = _by_relation_or_edge(manifest, restored)
    if not additions and not per_edge:
        return None
    return AddEdgePropertiesOp(
        additions=additions,
        per_edge=[
            EdgePropertyAdditions(**_selector(edge_id), properties=fields)
            for edge_id, fields in per_edge.items()
        ],
    )


def _invert_rename_relations(
    op: RenameRelationsOp, _manifest: GraphManifest
) -> ManifestOp:
    return RenameRelationsOp(renames=_flip(op.renames))


def _invert_rename_edge_properties(
    op: RenameEdgePropertiesOp, _manifest: GraphManifest
) -> ManifestOp:
    return RenameEdgePropertiesOp(
        renames={name: _flip(mapping) for name, mapping in op.renames.items()},
        per_edge=[
            EdgePropertyRenames(
                **_selector(entry.edge_id), renames=_flip(entry.renames)
            )
            for entry in op.per_edge
        ],
    )


def _invert_set_edge_directed(
    op: SetEdgeDirectedOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Flip back only the edges that actually change, grouped by prior value."""
    by_prior: dict[bool, list[EdgeRef]] = {True: [], False: []}
    existing = {(e.source, e.target, e.relation): e for e in _edges(manifest)}
    for selector in op.edges:
        edge = existing.get((selector.source, selector.target, selector.relation))
        if edge is None:
            return None
        by_prior[bool(edge.directed)].append(selector)

    groups = [(value, sel) for value, sel in by_prior.items() if sel]
    if len(groups) != 1:
        # Restoring mixed prior values needs two ops; the revision layer emits
        # one inverse per op, so refuse rather than restore half of it.
        return None
    directed, selectors = groups[0]
    return SetEdgeDirectedOp(edges=selectors, directed=directed)


def _invert_retarget_edges(op: RetargetEdgesOp, _manifest: GraphManifest) -> ManifestOp:
    """Retarget back: the new endpoints select, the old ones become the target."""
    return RetargetEdgesOp(
        edges=[
            EdgeRetargetEntry(
                source=entry.new_source or entry.source,
                target=entry.new_target or entry.target,
                relation=entry.relation,
                new_source=entry.source if entry.new_source else None,
                new_target=entry.target if entry.new_target else None,
            )
            for entry in op.edges
        ]
    )


def apply_set_edge_directed(manifest: GraphManifest, op: SetEdgeDirectedOp) -> None:
    """Set the ``directed`` flag on selected edges."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "set_edge_directed requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    by_edge_id = {edge.edge_id: edge for edge in schema.core_schema.edge_config.edges}
    unknown_ids = [
        selector.edge_id for selector in op.edges if selector.edge_id not in by_edge_id
    ]
    unknown = sorted(str(edge_id) for edge_id in unknown_ids)
    if unknown:
        raise OpRefusal(
            f"set_edge_directed: unknown edges: {unknown}",
            check="unknown-edge",
            subjects=edges(unknown_ids),
        )

    for selector in op.edges:
        by_edge_id[selector.edge_id].directed = op.directed

    schema.finish_init()


def apply_add_edges(manifest: GraphManifest, op: AddEdgesOp) -> None:
    """Add new logical edge relations between existing vertex types."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "add_edges requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    edge_config = schema.core_schema.edge_config
    known_vertices = schema.core_schema.vertex_config.vertex_set
    existing_ids = {edge.edge_id for edge in edge_config.edges}

    colliding_ids = [
        (edge.source, edge.target, edge.relation)
        for edge in op.edges
        if (edge.source, edge.target, edge.relation) in existing_ids
    ]
    collisions = sorted(str(edge_id) for edge_id in colliding_ids)
    if collisions:
        raise OpRefusal(
            f"add_edges: edges already exist: {collisions}",
            check="already-exists",
            subjects=edges(colliding_ids),
        )

    unknown = sorted(
        {
            name
            for edge in op.edges
            for name in (edge.source, edge.target)
            if name not in known_vertices
        }
    )
    if unknown:
        raise OpRefusal(
            f"add_edges: unknown endpoint vertex types: {unknown}; add them with "
            "AddVerticesOp first",
            check="unknown-vertex",
            subjects=names(unknown),
        )

    edge_config.edges = (
        *edge_config.edges,
        *(edge.model_copy(deep=True) for edge in op.edges),
    )
    schema.finish_init()


def apply_retarget_edges(manifest: GraphManifest, op: RetargetEdgesOp) -> None:
    """Repoint edges at different endpoint vertex types, keeping everything else.

    Mutates *manifest* in place: rewrites the edge's ``source`` / ``target``, moves the
    matching ``db_profile`` physical specs onto the new ``EdgeId``, and repoints
    pipeline edge steps that named the old triple.
    """
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "retarget_edges requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    edge_config = schema.core_schema.edge_config
    edge_config_before = edge_config.model_copy(deep=True)
    by_edge_id = {edge.edge_id: edge for edge in edge_config.edges}
    known_vertices = schema.core_schema.vertex_config.vertex_set

    unknown_ids = [
        entry.edge_id for entry in op.edges if entry.edge_id not in by_edge_id
    ]
    unknown_edges = sorted(str(edge_id) for edge_id in unknown_ids)
    if unknown_edges:
        raise OpRefusal(
            f"retarget_edges: unknown edges: {unknown_edges}",
            check="unknown-edge",
            subjects=edges(unknown_ids),
        )

    unknown_vertices = sorted(
        {
            name
            for entry in op.edges
            for name in (entry.new_source, entry.new_target)
            if name is not None and name not in known_vertices
        }
    )
    if unknown_vertices:
        raise OpRefusal(
            f"retarget_edges: unknown endpoint vertex types: {unknown_vertices}",
            check="unknown-vertex",
            subjects=names(unknown_vertices),
        )

    colliding_ids = [
        entry.retargeted_edge_id()
        for entry in op.edges
        if entry.retargeted_edge_id() in by_edge_id
    ]
    collisions = sorted(str(edge_id) for edge_id in colliding_ids)
    if collisions:
        raise OpRefusal(
            f"retarget_edges: retargeted edges collide with existing ones: "
            f"{collisions}; use MergeEdgesOp to combine them",
            check="name-collision",
            subjects=edges(colliding_ids),
        )

    mapping: dict[EdgeId, tuple[str, str]] = {}
    retargeted: dict[EdgeId, Edge] = {}
    for entry in op.edges:
        edge = by_edge_id[entry.edge_id]
        new_source, new_target, _ = entry.retargeted_edge_id()
        mapping[entry.edge_id] = (new_source, new_target)

        for spec in schema.db_profile.edge_specs:
            if (spec.source, spec.target, spec.relation) == entry.edge_id:
                spec.source = new_source
                spec.target = new_target

        # An edge's endpoints are its id, so a retargeted edge is a new edge.
        retargeted[entry.edge_id] = edge.model_copy(
            update={"source": new_source, "target": new_target}
        )
        logger.debug(
            "retarget_edges: %s -> %s", entry.edge_id, entry.retargeted_edge_id()
        )

    # A superproperty names its edge by id, so it follows the retarget too.
    try:
        edge_config.edges = tuple(
            rewrite_edge_refs(
                [retargeted.get(e.edge_id, e) for e in edge_config.edges],
                edge_map={
                    entry.edge_id: entry.retargeted_edge_id() for entry in op.edges
                },
            )
        )
        schema.db_profile = _revalidated_profile(schema)
        schema.finish_init()
    except ValueError as exc:
        # A retargeted subproperty whose endpoints no longer sit under its
        # parent's is only visible on the whole hierarchy.
        raise OpRefusal(
            str(exc),
            check="invalid-result",
            subjects=edges(entry.edge_id for entry in op.edges),
        ) from exc

    _refuse_stranded_emission(manifest, op, edge_config_before, edge_config)

    if manifest.ingestion_model is not None:
        from ..apply import _rebuild_ingestion_with_pipeline_rewrite
        from ..rewrite import rewrite_edge_endpoints_in_pipeline

        _rebuild_ingestion_with_pipeline_rewrite(
            manifest,
            lambda pipeline: rewrite_edge_endpoints_in_pipeline(pipeline, mapping),
        )


def _refuse_stranded_emission(
    manifest: GraphManifest,
    op: RetargetEdgesOp,
    before: EdgeConfig,
    after: EdgeConfig,
) -> None:
    """Refuse a retarget that leaves an ``emit_inverse`` step no inverse to write.

    Read before the steps are repointed, each at its retargeted id. Clearing the
    flag instead would make the op's inverse unable to restore it.
    """
    from ..ingestion import stranded_emission_flags

    stranded = stranded_emission_flags(
        manifest,
        before,
        after,
        {entry.edge_id: entry.retargeted_edge_id() for entry in op.edges},
    )
    if stranded:
        steps = [f"{name}:{ref}" for name, refs in stranded.items() for ref in refs]
        raise OpRefusal(
            f"retarget_edges: emit_inverse on steps {steps} would mirror into an "
            "inverse edge that is not declared; retarget the inverse edge in the "
            "same op, or clear the flag first with set_inverse_emission",
            check="invalid-result",
            subjects=tuple(steps),
        )


def _revalidated_profile(schema):
    """Re-run ``DatabaseProfile`` validators after in-place edge_spec endpoint edits."""
    from ..apply import _revalidate_db_profile

    return _revalidate_db_profile(schema.db_profile)


def _edge_ids_summary(op: ops.SetEdgeDirectedOp | ops.RemoveEdgesOp) -> str:
    """The edges the op addresses."""
    return ", ".join(str(selector.edge_id) for selector in op.edges)


def _add_edge_properties_summary(op: ops.AddEdgePropertiesOp) -> str:
    """The fields the op adds, per relation and per edge."""
    return ", ".join(
        [f"{r}: {op.field_names(r)}" for r in op.additions]
        + [f"{e.edge_id}: {e.field_names()}" for e in op.per_edge]
    )


def _retarget_edges_summary(op: ops.RetargetEdgesOp) -> str:
    """Each edge the op retargets, and where to."""
    return ", ".join(
        f"{entry.edge_id} -> {entry.retargeted_edge_id()}" for entry in op.edges
    )


def _merge_edges_summary(op: ops.MergeEdgesOp) -> str:
    """The relations the op merges, and into which."""
    return f"{', '.join(op.sources)} -> {op.into}"


register(
    ops.RenameRelationsOp,
    apply=apply_rename_relations,
    writes=_rename_relations_writes,
    reads=_rename_relations_reads,
    invert=_invert_rename_relations,
    split=(("renames", "keys"),),
    rewrites_ingestion=True,
    renames=True,
)


register(
    ops.RemoveEdgesOp,
    summary=_edge_ids_summary,
    apply=apply_remove_edges,
    writes=_remove_edges_writes,
    reads=_remove_edges_reads,
    invert=_invert_remove_edges,
    split=(("relations", "items"), ("edges", "items")),
    rewrites_ingestion=True,
)


register(
    ops.MergeEdgesOp,
    summary=_merge_edges_summary,
    apply=apply_merge_edges,
    writes=_merge_edges_writes,
    reads=_merge_edges_reads,
    irreversible="merging discards the source relations' individual definitions",
    rewrites_ingestion=True,
)


register(
    ops.RenameEdgePropertiesOp,
    apply=apply_rename_edge_properties,
    writes=_rename_edge_properties_writes,
    reads=_rename_edge_properties_reads,
    invert=_invert_rename_edge_properties,
    split=(("renames", "keys"), ("per_edge", "items")),
    rewrites_ingestion=True,
    renames=True,
)


register(
    ops.RemoveEdgePropertiesOp,
    apply=apply_remove_edge_properties,
    writes=_remove_edge_properties_writes,
    reads=_remove_edge_properties_reads,
    invert=_invert_remove_edge_properties,
    split=(("removals", "keys"), ("per_edge", "items")),
    rewrites_ingestion=True,
)


register(
    ops.AddEdgePropertiesOp,
    summary=_add_edge_properties_summary,
    apply=apply_add_edge_properties,
    writes=_add_edge_properties_writes,
    reads=_add_edge_properties_reads,
    invert=_invert_add_edge_properties,
    split=(("additions", "keys"), ("per_edge", "items")),
)


def _add_edges_joined(
    pieces: list[ops.AddEdgesOp], base: GraphManifest | None
) -> list[list[int]]:
    """Pieces whose edges one ``subproperty_of`` links: a sub-property is
    declared only once its parent is, so a parent added by the same op goes
    with it."""
    heads = [piece.edges[0].edge_id for piece in pieces]
    added = set(heads)
    links = [
        (edge.edge_id, parent.edge.edge_id)
        for piece in pieces
        for edge in piece.edges
        for parent in edge.subproperty_of
        if parent.edge is not None and parent.edge.edge_id in added
    ]
    return _chains(heads, links)


register(
    ops.AddEdgesOp,
    apply=apply_add_edges,
    writes=_edge_triple_writes,
    reads=_add_edges_reads,
    invert=_invert_add_edges,
    split=(("edges", "items"),),
    joined=_add_edges_joined,
)


register(
    ops.RetargetEdgesOp,
    summary=_retarget_edges_summary,
    apply=apply_retarget_edges,
    writes=_retarget_edges_writes,
    reads=_retarget_edges_reads,
    invert=_invert_retarget_edges,
    rewrites_ingestion=True,
)


register(
    ops.SetEdgeDirectedOp,
    summary=_edge_ids_summary,
    apply=apply_set_edge_directed,
    writes=_set_edge_directed_writes,
    reads=_edge_selector_reads,
    invert=_invert_set_edge_directed,
    split=(("edges", "relation"),),
)
