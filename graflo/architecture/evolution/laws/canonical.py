"""The laws of the canonical ops: how each applies, what it writes and reads, how it is undone."""

from __future__ import annotations

import logging
from collections.abc import Collection
from typing import Any

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.edge import EdgeConfig, remap_inverses
from graflo.architecture.schema.hierarchy import rewrite_vertex_refs
from graflo.architecture.schema.vertex import Vertex, VertexConfig

from .. import ops
from ..apply import _revalidate_db_profile
from ..db_profile import (
    apply_relation_rename_to_db_profile,
    merge_relation_entries_in_db_profile,
    remap_vertices_in_db_profile,
)
from ..footprint import (
    RelationAliases,
    Slot,
    field_slot,
    relation_slot,
    vertex_slot,
)
from ..merge_core import (
    merge_vertex_models,
    redirect_and_merge_edges,
    remap_relation_and_merge_edges,
)
from ..ops import CanonicalizeOp, ManifestOp, RenameVertexPropertiesOp
from ..ops.accept import accepts
from ..pipeline_dicts import pipeline_from_dicts, pipeline_to_dicts
from ..refusal_subjects import names as name_subjects
from ..refusal_subjects import prop_subject
from ..rewrite import (
    rewrite_entity_names_in_pipeline,
    rewrite_vertex_names_in_pipeline,
    rewrite_vertex_names_in_value,
)
from . import register
from ._shared import (
    _cascading,
    _describe_merge_impact,
    _relation_endpoints,
    _self_relation_subjects,
)
from .vertices import apply_rename_vertex_properties

logger = logging.getLogger(__name__)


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
            if self_relations and not accepts(op.accept, "self-relation", (target,)):
                raise OpRefusal(
                    f"canonicalize: merging {sources} into {target!r} turns edges "
                    f"into self-relations: {self_relations}. Both endpoints then "
                    "share one accumulator slot, so assembly merges observations "
                    "that were separate nodes. Remove or retarget those edges "
                    "first, or add `accept: [self-relation]` to accept it.",
                    check="self-relation",
                    subjects=_self_relation_subjects(before_edges, vertex_map),
                )
            if fused_levels and not accepts(op.accept, "observation-fusion", (target,)):
                raise OpRefusal(
                    f"canonicalize: merging {sources} into {target!r} leaves "
                    f"pipeline slots producing {target!r} more than once: "
                    f"{fused_levels}. Steps at one level share an accumulator "
                    "slot unless they carry distinct `role`s, so one document "
                    "that yields both fuses them into a single node. Give each "
                    "step its own `role` (and address it from the edge with "
                    "`source_role` / `target_role`), split the resource, or add "
                    "`accept: [observation-fusion]` if fusing them is the intent.",
                    check="observation-fusion",
                    subjects=(target,),
                )
            advisories.extend(a for a in target_advisories if a not in advisories)
        for advisory in advisories:
            logger.warning("canonicalize: %s", advisory)

    manifest.graph_schema = work.graph_schema
    manifest.ingestion_model = work.ingestion_model
    manifest.bindings = work.bindings


@_cascading
def _canonicalize_writes(
    op: ops.CanonicalizeOp, base: GraphManifest | None
) -> set[Slot]:
    # Every name on either side of the map is occupied, as for a rename.
    slots: set[Slot] = set()
    for old, new in op.vertices.items():
        slots |= {vertex_slot(old), vertex_slot(new)}
    for vertex, renames in op.properties.items():
        for old, new in renames.items():
            slots |= {field_slot(vertex, old), field_slot(vertex, new)}
    for old, new in op.relations.items():
        slots |= {relation_slot(old), relation_slot(new)}
    return slots


def _canonicalize_reads(
    op: ops.CanonicalizeOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    # A relation it maps is refused unless it has edges, as for a rename.
    reads: set[Slot] = set()
    for relation in {*op.relations, *op.relations.values()}:
        reads |= _relation_endpoints(base, relation, aliases)
    return reads


def _invert_canonicalize(op: CanonicalizeOp, _manifest: GraphManifest) -> ManifestOp:
    """Reverse every rename; attribute maps re-key onto the renamed class."""
    return CanonicalizeOp(
        vertices={new: old for old, new in op.vertices.items() if old != new},
        relations={new: old for old, new in op.relations.items() if old != new},
        properties={
            op.vertices.get(vertex, vertex): {
                new: old for old, new in renames.items() if old != new
            }
            for vertex, renames in op.properties.items()
            if any(old != new for old, new in renames.items())
        },
    )


def _canonicalize_merges(op: ops.CanonicalizeOp) -> str | None:
    """Why this ``canonicalize`` cannot be undone: it merges, rather than renames.

    A group of more than one class or relation is a merge, which discards where
    each property and identity came from; an op that only renames is reversible.
    """
    if not op.merges:
        return None
    return (
        "canonicalize merges classes or relations, which discards which "
        "source each property and identity came from"
    )


register(
    ops.CanonicalizeOp,
    apply=apply_canonicalize,
    writes=_canonicalize_writes,
    reads=_canonicalize_reads,
    invert=_invert_canonicalize,
    irreversible_when=_canonicalize_merges,
    rewrites_ingestion=True,
    renames=True,
)
