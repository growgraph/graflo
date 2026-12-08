"""Helpers the op families share: what more than one family's laws call."""

from __future__ import annotations

import functools
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import EdgeId
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.edge import (
    Edge,
    EdgeConfig,
    EdgeInverse,
    SuperProperty,
    remap_inverses,
)
from graflo.architecture.schema.hierarchy import Hierarchy, spliced_superproperties
from graflo.architecture.schema.vertex import (
    Field,
    FieldMergeConflict,
    SuperClass,
    format_field_type_label,
    merge_fields,
)

from .. import ops
from ..apply import (
    _revalidate_db_profile,
    merge_fused_slots,
    merge_self_relations,
    prune_bindings_for_resources,
)
from ..db_profile import (
    apply_edge_id_removal_to_db_profile,
    apply_relation_rename_to_db_profile,
    apply_vertex_rename_to_db_profile,
    retain_native_inverses,
)
from ..footprint import (
    RelationAliases,
    Slot,
    _pipeline_reads,
    _relation_members,
    covers,
    depends_on,
    edge_slot,
    relation_slot,
    resource_name_slot,
    resource_slot,
    vertex_slot,
    wired_resources,
)
from ..ops import EdgeSelector
from ..refusal_subjects import edges as edge_subjects
from ..refusal_subjects import names as name_subjects
from ..refusal_subjects import prop_subject
from ..rewrite import (
    rewrite_entity_names_in_pipeline,
    rewrite_remove_edge_ids_in_pipeline,
    rewrite_vertex_weight_names,
)
from ..source_pruning import prune_sources_for_removed


def _clear_stranded_flags(
    manifest: GraphManifest, before: EdgeConfig, after: EdgeConfig
) -> None:
    """Clear ``emit_inverse`` on steps whose inverse edge the removal took.

    A step that mirrored into a removed inverse edge has nothing left to write
    into. Run before steps are dropped, while step positions still hold.
    """
    from ..ingestion import set_emit_inverse_flags, stranded_emission_flags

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
    edges_before = {edge.edge_id for edge in schema.core_schema.edge_config.edges}
    dead = prune_sources_for_removed(
        manifest,
        removed_vertices=set(),
        removed_edges=removed_edge_ids & edges_before,
        declared_vertices=schema.core_schema.vertex_config.vertex_set,
        declared_edges=edges_before,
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
    prune_bindings_for_resources(
        manifest, _drop_dead_resources(manifest, dead, op="remove_edges")
    )


def _per_edge_reads(entries: Iterable[ops.EdgeSelector]) -> set[Slot]:
    """The edge triples *entries* name, and the vertices they connect."""
    return {
        vertex_slot(name) for entry in entries for name in (entry.source, entry.target)
    } | {edge_slot(*entry.edge_id()) for entry in entries}


def _relation_endpoints(
    base: GraphManifest | None,
    relation: str,
    aliases: RelationAliases | None = None,
) -> set[Slot]:
    """The edges of *relation*, or the relations it stands for, in *base*, and their vertices.

    The edges themselves are read too: removing the relation's last edge by
    triple leaves no relation for the op to address.
    """
    if base is None or base.graph_schema is None:
        return set()
    wanted = {
        relation_slot(name) for name in {relation, *(aliases or {}).get(relation, ())}
    }
    edges = [
        edge
        for edge in base.graph_schema.core_schema.edge_config.edges
        if edge.relation is not None and relation_slot(edge.relation) in wanted
    ]
    return {
        vertex_slot(name) for edge in edges for name in (edge.source, edge.target)
    } | {edge_slot(edge.source, edge.target, edge.relation) for edge in edges}


def _native_inverse_reads(
    base: GraphManifest | None,
    relation: str,
    aliases: RelationAliases | None = None,
) -> set[Slot]:
    """What deciding whether *relation* can be a native inverse reads.

    It needs edges on the relation and a declared pair, and the pair's inverse
    must name neither declared edges nor a vertex type.
    """
    reads = _relation_endpoints(base, relation, aliases)
    reads |= _relation_members(relation, aliases)
    reads.add((*relation_slot(relation), "inverse"))
    if base is None or base.graph_schema is None:
        return reads
    inverse = base.graph_schema.core_schema.edge_config.inverse_of(relation)
    if inverse is not None:
        reads |= _relation_members(inverse, aliases)
        reads.add(vertex_slot(inverse))
    return reads


def _superproperty_reads(
    child: EdgeId, parents: Iterable[SuperProperty], base: GraphManifest | None
) -> set[Slot]:
    local = [p.edge.edge_id for p in parents if p.edge is not None]
    if not local:
        return set()
    hierarchy = _hierarchy(base)
    chain = set(local)
    if hierarchy is not None:
        chain |= {p for edge_id in local for p in hierarchy.superproperties(edge_id)}
    reads: set[Slot] = {(*edge_slot(*child), "directed")}
    for edge_id in local:
        reads |= {
            edge_slot(*edge_id),
            (*edge_slot(*edge_id), "directed"),
            vertex_slot(edge_id[0]),
            vertex_slot(edge_id[1]),
        }
    reads |= {(*edge_slot(*edge_id), "subproperty_of") for edge_id in chain}
    # Endpoint subsumption runs up the child's endpoints' class chains.
    return reads | _class_chain_reads(child[:2], hierarchy)


def _selectors(edges: list[Any]) -> list[EdgeSelector]:
    return [
        EdgeSelector(source=edge.source, target=edge.target, relation=edge.relation)
        for edge in edges
    ]


def _edges(manifest: GraphManifest) -> list[Any]:
    schema = manifest.graph_schema
    if schema is None:
        return []
    return list(schema.core_schema.edge_config.edges)


def _profile(manifest: GraphManifest) -> Any:
    schema = manifest.graph_schema
    return None if schema is None else schema.db_profile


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


def _bindings_wire(base: GraphManifest, resources: set[str]) -> bool:
    """Whether *base*'s bindings wire any of *resources*."""
    return base.bindings is not None and bool(
        wired_resources(base.bindings) & resources
    )


def _vertex(base: GraphManifest | None, name: str) -> Any:
    """The vertex *name* in *base*, if both exist."""
    if base is None or base.graph_schema is None:
        return None
    for vertex in base.graph_schema.core_schema.vertex_config.vertices:
        if vertex.name == name:
            return vertex
    return None


def _flip(mapping: dict[str, str]) -> dict[str, str]:
    """Invert a rename map.

    Sound only because the rename ops reject non-injective maps at construction
    (``validate_rename_map_is_injective``): flipping ``{a: c, b: c}`` would silently
    drop one entry and make the "inverse" lossy. The flipped map is itself validated
    when the inverse op is constructed, so a violation surfaces rather than replaying
    a corrupted manifest.
    """
    return {new: old for old, new in mapping.items()}


def _drop_dead_resources(
    manifest: GraphManifest, dead: set[str], *, op: str
) -> set[str]:
    """Drop the resources in *dead* still present; return those it dropped.

    The caller prunes their bindings. Refuses when no resource would be left.
    """
    ingestion = manifest.ingestion_model
    if ingestion is None:
        return set()
    gone = dead & {resource.name for resource in ingestion.resources}
    if not gone:
        return set()
    ingestion.resources = [r for r in ingestion.resources if r.name not in gone]
    if not ingestion.resources:
        raise OpRefusal(
            f"{op} would leave ingestion_model.resources empty; aborting.",
            check="not-applicable",
            subjects=("ingestion_model",),
        )
    manifest.ingestion_model = IngestionModel.model_validate(
        ingestion.to_dict(skip_defaults=False)
    )
    return gone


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


def _relations_of(edges: Sequence[Edge]) -> set[str]:
    return {edge.relation for edge in edges if edge.relation is not None}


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


WriteFn = Callable[[Any, GraphManifest | None], set[Slot]]


def _cascade(base: GraphManifest | None, written: set[Slot]) -> set[Slot]:
    """What a schema op's cascade rewrites in *base*'s ingestion and bindings.

    A resource is rewritten when *written* disturbs what its pipeline reads
    (:func:`_pipeline_reads`, :func:`depends_on`) -- the rule that decides
    whether an op beside the resource is independent of it, so a cascade
    reaches a resource another side adds only if the two ops conflict. The
    bindings are rewritten when they wire one.
    """
    if base is None or base.ingestion_model is None:
        return set()
    slots: set[Slot] = set()
    emptied: set[str] = set()
    for resource in base.ingestion_model.resources:
        reads = _pipeline_reads(resource, base)
        if any(depends_on(read, w) for read in reads for w in written):
            slots.add(resource_slot(resource.name))
        # Only a step's element removed or renamed drops the step, so only then
        # can the resource be emptied and dropped, its name and bindings with it.
        if any(
            _is_element(read) and covers(w, read) for read in reads for w in written
        ):
            emptied.add(resource.name)
    slots |= {resource_name_slot(name) for name in emptied}
    if _bindings_wire(base, emptied):
        slots.add(("bindings",))
    return slots


def _is_element(slot: Slot) -> bool:
    """Whether *slot* is a vertex, a relation or an edge, not a part of one."""
    if slot[0] in ("vertex", "relation"):
        return len(slot) == 2 or (len(slot) == 5 and slot[2] == "edge")
    return slot[0] == "edge" and len(slot) == 3


def _cascading(fn: WriteFn) -> WriteFn:
    """Extend a write footprint with what its cascade rewrites in the base."""

    @functools.wraps(fn)
    def with_cascade(op: Any, base: GraphManifest | None) -> set[Slot]:
        written = fn(op, base)
        return written | _cascade(base, written)

    return with_cascade


def _pruning(fn: WriteFn) -> WriteFn:
    """Extend a removal's cascading write footprint with what source pruning drops.

    A removal drops the resources and connector requests whose reach it empties
    (:func:`..source_pruning.prune_sources_for_removed`), judged on what a
    pipeline can write, not on the steps it names: a router routing by a field
    loses its resource once every class goes. So any resource the cascade
    reaches may go, its name and the bindings wiring it with it.
    """

    @functools.wraps(fn)
    def with_pruning(op: Any, base: GraphManifest | None) -> set[Slot]:
        written = fn(op, base)
        reached = {
            slot[1] for slot in written if len(slot) == 2 and slot[0] == "resource"
        }
        slots = {resource_name_slot(name) for name in reached}
        if base is not None and _bindings_wire(base, reached):
            slots.add(("bindings",))
        return written | slots

    return with_pruning


def _hierarchy(base: GraphManifest | None) -> Hierarchy | None:
    schema = base.graph_schema if base is not None else None
    return Hierarchy.of(schema.core_schema) if schema is not None else None


def _class_chain_reads(names: Iterable[str], hierarchy: Hierarchy | None) -> set[Slot]:
    chain = set(names)
    if hierarchy is not None:
        chain |= {p for name in list(chain) for p in hierarchy.superclasses(name)}
    return {(*vertex_slot(name), "subclass_of") for name in chain}


def _superclass_reads(
    parents: Iterable[SuperClass], base: GraphManifest | None
) -> set[Slot]:
    local = [p.vertex for p in parents if p.vertex is not None]
    return {vertex_slot(name) for name in local} | _class_chain_reads(
        local, _hierarchy(base)
    )


def _vertices(manifest: GraphManifest) -> dict[str, Any]:
    schema = manifest.graph_schema
    if schema is None:
        return {}
    return {v.name: v for v in schema.core_schema.vertex_config.vertices}
