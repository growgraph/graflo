"""Apply manifest evolution operations to a copy of a :class:`~graflo.architecture.contract.manifest.GraphManifest`."""

from __future__ import annotations

import logging
from collections.abc import Collection, Mapping, Sequence
from typing import Any, Literal

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.ingestion.aggregate import (
    AggregateRoot,
    ResourceAggregate,
)
from graflo.architecture.contract.ingestion.steps import (
    ActorConfig,
    DescendActorConfig,
    VertexActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.refusal import OpRefusal, Refusal
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.database_features import DatabaseProfile
from graflo.architecture.schema.edge import (
    Edge,
)
from graflo.architecture.schema.inverse_realization import (
    FindingsDelta,
    InverseFinding,
    check_reviewed,
    inverse_findings_delta,
)
from graflo.architecture.schema.vertex import (
    Property,
    PropertyMergeConflict,
    Vertex,
    VertexConfig,
    merge_properties,
)

from .merge_core import (
    is_positional_secondary_name,
)
from .ops import (
    ManifestOp,
)
from .pipeline_fold import revised
from .refusal_subjects import prop_subject
from .rewrite import (
    collect_endpoint_selectors,
    rename_secondary_selectors_in_pipeline,
    rewrite_extra_weights_vertex_property_names,
)
from .version import bump_semver_minor

logger = logging.getLogger(__name__)


def _revalidate_db_profile(profile: DatabaseProfile) -> DatabaseProfile:
    """Re-run :class:`DatabaseProfile` validators after in-place edge_spec edits."""
    return DatabaseProfile.model_validate(profile.to_dict(skip_defaults=False))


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


def _rename_property_list(names: list[str], renames: Mapping[str, str]) -> list[str]:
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


def relabel_vertex_properties(vertex: Vertex, renames: Mapping[str, str]) -> Vertex:
    """One vertex with its attribute names rewritten, as a new validated model.

    Every field-set that names a property follows the rename: ``properties``,
    ``identity``, ``hash_identity_properties``, each funnel branch's ``fields``
    and ``when_all_present``, each secondary identity's ``fields``, and the
    leaf fields of ``filters``.

    **Properties renamed onto one name fold into their union** (spec §5.6), at
    the position of the first; a union that is refused refuses the rename as
    ``definition-conflict``. A rename onto a name the map leaves alone has been
    refused before this runs, so every fold here is one the map writes out.

    Pure: the argument is untouched, and the result is built in one
    ``model_validate`` rather than by assignment, so there is no intermediate
    state in which ``validate_assignment`` can re-add a stale pre-rename name
    as an untyped ghost property.
    """
    if not renames:
        return vertex

    payload = vertex.to_dict(skip_defaults=False)
    payload["identity"] = _rename_property_list(vertex.identity, renames)
    payload["hash_identity_properties"] = _rename_property_list(
        vertex.hash_identity_properties, renames
    )
    if vertex.identity_funnel is not None:
        payload["identity_funnel"] = vertex.identity_funnel.model_copy(
            update={
                "branches": [
                    branch.model_copy(
                        update={
                            "properties": _rename_property_list(
                                branch.properties, renames
                            ),
                            "when_all_present": (
                                _rename_property_list(branch.when_all_present, renames)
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
                update={"properties": _rename_property_list(entry.properties, renames)}
            ).to_dict(skip_defaults=False)
            for entry in vertex.secondary_identities
        ]
    if vertex.filters:
        payload["filters"] = [
            expression.rename_properties(renames) for expression in vertex.filters
        ]

    payload["properties"] = [
        field.to_dict(skip_defaults=False)
        for field in fold_renamed_properties(
            vertex.properties,
            renames,
            owner=f"vertex {vertex.name!r}",
            subject_owner=vertex.name,
        )
    ]
    return Vertex.model_validate(payload)


def fold_renamed_properties(
    properties: Sequence[Property],
    renames: Mapping[str, str],
    *,
    owner: str,
    subject_owner: str,
) -> list[Property]:
    """*properties* renamed; those renamed onto one name become their union.

    The union takes the position of the first of them. A union that is refused
    is an :class:`OpRefusal` with ``definition-conflict``.
    """
    folded: dict[str, Property] = {}
    for field in properties:
        new_name = renames.get(field.name, field.name)
        renamed = (
            field
            if new_name == field.name
            else field.model_copy(update={"name": new_name})
        )
        prior = folded.get(new_name)
        if prior is None:
            folded[new_name] = renamed
            continue
        try:
            folded[new_name] = merge_properties(prior, renamed, owner=owner)
        except PropertyMergeConflict as conflict:
            raise OpRefusal(
                f"the rename folds properties of {owner} into {new_name!r}, and "
                f"their definitions disagree: {conflict.reason}. Make them agree "
                "first, or rename them apart.",
                check="definition-conflict",
                subjects=(prop_subject(subject_owner, new_name),),
            ) from None
    return list(folded.values())


def _rebuild_ingestion_with_pipeline_rewrite(
    manifest: GraphManifest,
    rewriter,  # callable: pipeline -> new pipeline
    *,
    vertex_property_renames: dict[str, dict[str, str]] | None = None,
) -> None:
    """Rebuild ``manifest.ingestion_model`` after applying *rewriter* to each
    resource's pipeline.

    When *vertex_property_renames* is non-empty, ``Resource.extra_weights`` vertex
    weight rules are updated to reference renamed vertex properties (``fields``, and
    ``map`` / ``filter`` keys that address vertex observation columns), and so are
    the property groups of the resource's aggregate block.
    """
    if manifest.ingestion_model is None:
        return
    from graflo.architecture.contract.ingestion.resource import Resource

    renames_ctx = vertex_property_renames if vertex_property_renames else {}

    new_resources: list[Resource] = [
        revised(
            resource,
            pipeline=rewriter(resource.pipeline),
            extra_weights=rewrite_extra_weights_vertex_property_names(
                resource.extra_weights, renames_ctx
            ),
            aggregate=_rename_aggregate_properties(resource.aggregate, renames_ctx),
        )
        for resource in manifest.ingestion_model.resources
    ]
    manifest.ingestion_model.resources = new_resources
    manifest.ingestion_model.container_writers = [
        revised(
            writer,
            aggregate=_rename_aggregate_properties(writer.aggregate, renames_ctx),
        )
        for writer in manifest.ingestion_model.container_writers
    ]
    manifest.ingestion_model = IngestionModel.model_validate(
        manifest.ingestion_model.to_dict(skip_defaults=False)
    )


def _rename_aggregate_properties(
    aggregate: ResourceAggregate | None, renames: dict[str, dict[str, str]]
) -> ResourceAggregate | None:
    """*aggregate* with each root's property group following *renames* (vertex → old → new)."""
    if aggregate is None or not renames:
        return aggregate
    return revised(
        aggregate,
        defines=[
            revised(
                root,
                properties=[
                    renames.get(root.type, {}).get(name, name)
                    for name in root.properties
                ],
            )
            if isinstance(root, AggregateRoot)
            else root
            for root in aggregate.defines
        ],
    )


def _dispatch_op(manifest: GraphManifest, op: Any) -> None:
    """Dispatch a single evolution op to its in-place apply function (its laws)."""
    from .laws import apply_alone, find_laws

    if find_laws(op) is None:
        raise TypeError(f"Unsupported evolution op: {type(op)!r}")
    apply_alone(manifest, op)


def _inverse_advisories(manifest: GraphManifest) -> list[InverseFinding]:
    schema = manifest.graph_schema
    if schema is None:
        return []
    return schema.core_schema.edge_config.inverse_advisory_findings()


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
    check_reviewed(reviewed)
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


def _apply_all(manifest: GraphManifest, ops: Sequence[ManifestOp]) -> OpRefusal | None:
    """Apply *ops* in place; the refusal their end state leaves standing, if any.

    On a maintained manifest an op may leave aggregate declarations that cannot
    follow the resources until a later op of the same sequence, such as an edge
    a block can place only once a type is removed. That refusal is held, and dropped
    once an op leaves declarations that do follow. Any other refusal raises at
    once, or the held one when the result fails because of it.
    """
    from .laws import follow_declarations

    held: OpRefusal | None = None
    for op in ops:
        try:
            _apply_one(manifest, op)
        except Refusal as refusal:
            if held is not None and refusal.check == "invalid-result":
                raise held from refusal
            raise
        try:
            follow_declarations(manifest, op)
        except OpRefusal as refusal:
            held = held or refusal
        except ValueError as exc:
            held = held or OpRefusal(str(exc), check="invalid-result")
        else:
            held = None
    return held


def apply_part(manifest: GraphManifest, ops: Sequence[ManifestOp]) -> GraphManifest:
    """A copy of *manifest* with *ops* applied, as a sequence they begin leaves it.

    Unlike :func:`apply_evolution`, the result may hold aggregate declarations
    that only a later op makes follow the resources, so it may not load.
    """
    out = manifest.model_copy(deep=True)
    _apply_all(out, ops)
    return out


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
    if (refusal := _apply_all(manifest, ops)) is not None:
        raise refusal


def apply_evolution(
    manifest: GraphManifest,
    ops: Sequence[ManifestOp],
    *,
    bump_version: bool | Literal["minor"] = "minor",
    finish_init: bool = True,
    strict_references: bool = True,
    reviewed: Collection[str] = (),
) -> GraphManifest:
    """Return a deep copy of *manifest* with *ops* applied and optionally re-initialized.

    Compare before/after contract identity with :func:`~graflo.architecture.evolution.hashing.manifest_hash`
    (stable hash over schema, ingestion_model, and bindings blocks).

    On a maintained manifest the aggregate declarations must follow the resources
    where *ops* end; an op may need a later one for that.

    Inverse findings the ops raise are logged with their ids; those whose id is
    in *reviewed* are not. :func:`inverse_advisory_delta` returns the same
    findings typed.

    ``MergeManifestsOp`` is rejected at dispatch — use
    :func:`~graflo.architecture.evolution.merge.merge_manifests` instead.

    Raises:
        OpRefusal: ``unsuppressible-finding`` when *reviewed* names a finding
            kind that cannot be silenced.
    """
    check_reviewed(reviewed)
    out = manifest.model_copy(deep=True)
    if (refusal := _apply_all(out, ops)) is not None:
        raise refusal

    delta = inverse_advisory_delta(manifest, out, reviewed=reviewed)
    for finding in delta.new:
        logger.warning("declared inverses: %s [%s]", finding.message, finding.id)

    _bump_schema_version(out, bump_version)

    if finish_init:
        try:
            out.finish_init(
                strict_references=strict_references,
            )
        except Refusal:
            raise
        except ValueError as exc:
            raise OpRefusal(str(exc), check="invalid-result") from exc
    return out
