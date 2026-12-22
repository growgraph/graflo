"""The laws of the resources ops: how each applies, what it writes and reads, how it is undone."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.ingestion.steps import (
    ActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.ingestion.steps.models import TransformActorConfig
from graflo.architecture.contract.ingestion.steps.scope import scope_in_level
from graflo.architecture.contract.ingestion.transform import ProtoTransform
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.vertex import VertexConfig

from .. import ops
from ..footprint import (
    INGESTION,
    RelationAliases,
    Slot,
    _pipeline_reads,
    _reads_nothing,
    resource_name_slot,
    resource_slot,
)
from ..ops import (
    AddResourcesOp,
    AddResourceTransformsOp,
    EnsureExtractedPropertiesOp,
    ManifestOp,
    RemoveResourcesOp,
    RenameResourcesOp,
    ReorderResourcesOp,
    ReplaceResourcesOp,
)
from ..pipeline_fold import replace_at, revised
from ..references import Kind
from ..refusal_subjects import names, prop_subject
from . import register
from ._shared import (
    _apply_renames,
    _bindings_wire,
    _flip,
    _validate_rename_against_existing,
)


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
    _apply_renames(manifest, {Kind.RESOURCE: op.renames})


def _pipeline_additions_writes(
    op: ops.AddResourceTransformsOp | ops.EnsureExtractedPropertiesOp,
    base: GraphManifest | None,
) -> set[Slot]:
    # A pipeline is one slot per resource: an ordered program cannot be
    # half-merged, so it conflicts as a unit or merges as a unit.
    slots = {resource_slot(name) for name in op.additions}
    if isinstance(op, ops.AddResourceTransformsOp):
        slots |= _registry_writes(op.transforms, base)
    return slots


def _registry_writes(
    transforms: Sequence[Any], base: GraphManifest | None
) -> set[Slot]:
    """The registry slot, when *transforms* adds an entry *base*'s registry lacks.

    Without *base* there is nothing to compare with, so nothing.
    """
    if not transforms or base is None:
        return set()
    if base.ingestion_model is None:
        return {INGESTION}
    known = base.ingestion_model.transforms_by_name
    added = any(
        transform.name is None
        or transform.name not in known
        or known[transform.name].to_dict(skip_defaults=False)
        != transform.to_dict(skip_defaults=False)
        for transform in transforms
    )
    return {INGESTION} if added else set()


def _wiring_writes(base: GraphManifest | None, resources: set[str]) -> set[Slot]:
    """The bindings slot, when *base*'s bindings wire one of *resources*."""
    if base is not None and _bindings_wire(base, resources):
        return {("bindings",)}
    return set()


def _rename_resources_writes(
    op: ops.RenameResourcesOp, base: GraphManifest | None
) -> set[Slot]:
    slots: set[Slot] = set()
    for old, new in op.renames.items():
        slots |= {resource_slot(old), resource_slot(new)}
        slots |= {resource_name_slot(old), resource_name_slot(new)}
    return slots | _wiring_writes(base, set(op.renames))


def _resources_writes(
    op: ops.AddResourcesOp | ops.ReplaceResourcesOp, base: GraphManifest | None
) -> set[Slot]:
    slots = {resource_slot(resource.name) for resource in op.resources}
    slots |= _registry_writes(op.transforms, base)
    if isinstance(op, ops.AddResourcesOp):
        slots |= {resource_name_slot(resource.name) for resource in op.resources}
    if (
        isinstance(op, ops.AddResourcesOp)
        and base is not None
        and base.ingestion_model is None
    ):
        slots.add(INGESTION)  # creates the block
    return slots


def _remove_resources_writes(
    op: ops.RemoveResourcesOp, base: GraphManifest | None
) -> set[Slot]:
    slots = {resource_slot(name) for name in op.names}
    slots |= {resource_name_slot(name) for name in op.names}
    return slots | _wiring_writes(base, set(op.names))


#: The order resources run in. Two reorders collide here; a resource added
#: elsewhere does not, since a reorder keeps the positions it does not name.
RESOURCE_ORDER: Slot = ("resource-order",)


def _reorder_resources_writes(
    op: ops.ReorderResourcesOp, base: GraphManifest | None
) -> set[Slot]:
    return {RESOURCE_ORDER}


def _reorder_resources_reads(
    op: ops.ReorderResourcesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    # Only that the named resources still exist: a resource renamed or removed
    # on the other side is no longer the one named, but an edited one is.
    return {resource_name_slot(name) for name in op.order}


def _resources_reads(
    op: ops.AddResourcesOp | ops.ReplaceResourcesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for resource in op.resources:
        reads |= _pipeline_reads(resource, base)
    if (
        isinstance(op, ops.AddResourcesOp)
        and base is not None
        and base.ingestion_model is None
    ):
        # Creating the block is refused while the bindings wire a resource it lacks.
        reads.add(("bindings",))
    return reads


def _invert_rename_resources(
    op: RenameResourcesOp, _manifest: GraphManifest
) -> ManifestOp:
    return RenameResourcesOp(renames=_flip(op.renames))


def _invert_add_resources(
    op: AddResourcesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Remove the added resources -- unless the op also registered transforms.

    ``apply_add_resources`` rejects a name already present, so every listed
    resource is new. A transform the op registered, though, stays registered
    after ``remove_resources``, and no op withdraws one; so an op that brought
    a transform the pre-state did not hold has no single-op inverse.
    """
    if op.transforms:
        held = (
            {t.name for t in manifest.ingestion_model.transforms}
            if manifest.ingestion_model is not None
            else set()
        )
        if any(t.name not in held for t in op.transforms):
            return None
    return RemoveResourcesOp(names=[resource.name for resource in op.resources])


def _invert_remove_resources(
    op: RemoveResourcesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the removed resources -- unless bindings wired them.

    Removal also prunes the bindings that served the resource -- its
    ``resource_connector`` entries and a connector bound by ``resource_name`` --
    and no op restores those, so a wired resource has no single-op inverse.
    """
    if manifest.ingestion_model is None:
        return None
    by_name = {r.name: r for r in manifest.ingestion_model.resources}
    if any(name not in by_name for name in op.names):
        return None
    removed = set(op.names)
    if manifest.bindings is not None and (
        any(
            _bound_resource(entry) in removed
            for entry in manifest.bindings.resource_connector
        )
        or any(
            connector.resource_name in removed
            for connector in manifest.bindings.connectors
        )
    ):
        return None
    return AddResourcesOp(resources=[by_name[name] for name in op.names])


def _invert_replace_resources(
    op: ReplaceResourcesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Put back the definitions the op replaced -- unless it registered transforms.

    A transform the op registered stays registered after the definitions are
    put back, and no op withdraws one, as for ``add_resources``.
    """
    if manifest.ingestion_model is None:
        return None
    by_name = {r.name: r for r in manifest.ingestion_model.resources}
    if any(resource.name not in by_name for resource in op.resources):
        return None
    held = {t.name for t in manifest.ingestion_model.transforms}
    if any(t.name not in held for t in op.transforms):
        return None
    return ReplaceResourcesOp(
        resources=[by_name[resource.name] for resource in op.resources]
    )


def _invert_reorder_resources(
    op: ReorderResourcesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Put the named resources back in the order they ran before."""
    if manifest.ingestion_model is None:
        return None
    named = set(op.order)
    before = [r.name for r in manifest.ingestion_model.resources if r.name in named]
    if len(before) != len(named):
        return None
    return ReorderResourcesOp(order=before)


def _bound_resource(entry: Any) -> str | None:
    """The resource a ``resource_connector`` entry names, whether model or mapping."""
    if isinstance(entry, dict):
        value = entry.get("resource")
        return value if isinstance(value, str) else None
    return entry.resource


def apply_add_resources(manifest: GraphManifest, op: AddResourcesOp) -> None:
    """Append resources to ``ingestion_model``, creating the block if absent.

    A name already present raises: two definitions under one name would
    shadow each other in the name-keyed lookup, and ``rename_resources`` or
    ``remove_resources`` exist to make room explicitly. Creating the block
    refuses bindings that would then name a resource it does not declare. A
    step's ``call.use`` must name a transform the manifest or the op registers.
    """
    im = manifest.ingestion_model
    existing = {resource.name for resource in im.resources} if im is not None else set()
    collisions = sorted(existing & {resource.name for resource in op.resources})
    if collisions:
        raise OpRefusal(
            f"add_resources: resources already exist: {collisions}",
            check="already-exists",
            subjects=names(collisions),
        )
    payload = im.to_dict(skip_defaults=False) if im is not None else {"resources": []}
    payload["resources"] = [
        *payload.get("resources", []),
        *(resource.to_dict(skip_defaults=False) for resource in op.resources),
    ]
    registry = _union_transforms(
        list(im.transforms) if im is not None else [], list(op.transforms)
    )
    _refuse_unknown_transforms(
        "add_resources", [resource.pipeline for resource in op.resources], registry
    )
    if op.transforms:
        payload["transforms"] = [t.to_dict(skip_defaults=False) for t in registry]
    ingestion = IngestionModel.model_validate(payload)
    candidate = manifest.model_copy(update={"ingestion_model": ingestion})
    if dangling := candidate.dangling_bound_resources():
        raise OpRefusal(
            f"add_resources: bindings name unknown resources: {dangling}",
            check="unknown-resource",
            subjects=names(dangling),
        )
    manifest.ingestion_model = ingestion


def reordered_resources[R](
    resources: Sequence[R], order: Sequence[str], name_of: Callable[[R], str]
) -> list[R]:
    """*resources* with those named in *order* put in that order, in place.

    The named resources are written back into the positions they held; the
    others keep theirs.
    """
    by_name = {name_of(resource): resource for resource in resources}
    queue = iter(order)
    wanted = set(order)
    return [
        by_name[next(queue)] if name_of(resource) in wanted else resource
        for resource in resources
    ]


def apply_reorder_resources(manifest: GraphManifest, op: ReorderResourcesOp) -> None:
    """Run the named resources in the given order (:class:`ReorderResourcesOp`)."""
    im = manifest.ingestion_model
    if im is None:
        raise OpRefusal(
            "reorder_resources requires ingestion_model",
            check="missing-block",
            subjects=("ingestion_model",),
        )
    existing = {resource.name for resource in im.resources}
    unknown = sorted(set(op.order) - existing)
    if unknown:
        raise OpRefusal(
            f"reorder_resources: unknown resources: {unknown}",
            check="unknown-resource",
            subjects=names(unknown),
        )
    payload = im.to_dict(skip_defaults=False)
    payload["resources"] = reordered_resources(
        payload.get("resources", []), op.order, lambda r: r["name"]
    )
    manifest.ingestion_model = IngestionModel.model_validate(payload)


def apply_remove_resources(manifest: GraphManifest, op: RemoveResourcesOp) -> None:
    """Drop resources and the ``resource_connector`` entries that wired them.

    Removing the last resource drops the block unless it holds transforms or
    settings.
    """
    from ..apply import prune_bindings_for_resources

    im = manifest.ingestion_model
    if im is None:
        raise OpRefusal(
            "remove_resources requires ingestion_model",
            check="missing-block",
            subjects=("ingestion_model",),
        )
    existing = {resource.name for resource in im.resources}
    unknown = sorted(set(op.names) - existing)
    if unknown:
        raise OpRefusal(
            f"remove_resources: unknown resources: {unknown}",
            check="unknown-resource",
            subjects=names(unknown),
        )
    removed = set(op.names)
    payload = im.to_dict(skip_defaults=False)
    payload["resources"] = [
        resource
        for resource in payload.get("resources", [])
        if resource.get("name") not in removed
    ]
    manifest.ingestion_model = IngestionModel.model_validate(payload)
    prune_bindings_for_resources(manifest, removed)


def apply_replace_resources(manifest: GraphManifest, op: ReplaceResourcesOp) -> None:
    """Swap resource definitions in place, keeping their positions and bindings.

    Raises when a named resource does not exist: replacing is not adding, and
    a replace that quietly added would hide a rename on the other side. A
    step's ``call.use`` must name a transform the manifest or the op registers.
    """
    im = manifest.ingestion_model
    if im is None:
        raise OpRefusal(
            "replace_resources requires ingestion_model",
            check="missing-block",
            subjects=("ingestion_model",),
        )
    existing = {resource.name for resource in im.resources}
    unknown = sorted({resource.name for resource in op.resources} - existing)
    if unknown:
        raise OpRefusal(
            f"replace_resources: unknown resources: {unknown}",
            check="unknown-resource",
            subjects=names(unknown),
        )
    by_name = {
        resource.name: resource.to_dict(skip_defaults=False)
        for resource in op.resources
    }
    payload = im.to_dict(skip_defaults=False)
    payload["resources"] = [
        by_name.get(resource.get("name"), resource)
        for resource in payload.get("resources", [])
    ]
    registry = _union_transforms(list(im.transforms), list(op.transforms))
    _refuse_unknown_transforms(
        "replace_resources", [resource.pipeline for resource in op.resources], registry
    )
    if op.transforms:
        payload["transforms"] = [t.to_dict(skip_defaults=False) for t in registry]
    manifest.ingestion_model = IngestionModel.model_validate(payload)


def _union_transforms(
    existing: list[ProtoTransform], added: list[ProtoTransform]
) -> list[ProtoTransform]:
    """Union registries by name: identical bodies dedupe, divergent ones raise.

    Mirrors ``merge_manifests`` transform-union semantics so an op collides
    exactly as loudly as a merge would.
    """
    by_name: dict[str, ProtoTransform] = {}
    out: list[ProtoTransform] = []
    for t in list(existing) + list(added):
        name = t.name
        if name is None:
            out.append(t)
            continue
        if name in by_name:
            existing_t = by_name[name]
            if existing_t.to_dict(skip_defaults=False) != t.to_dict(
                skip_defaults=False
            ):
                raise OpRefusal(
                    f"add_resource_transforms: incompatible transform "
                    f"definitions for {name!r}",
                    check="definition-conflict",
                    subjects=(name,),
                )
            continue
        by_name[name] = t
        out.append(t)
    return out


def _step_use_name(step: TransformActorConfig) -> str | None:
    return step.call.use if step.call is not None else None


def _refuse_unknown_transforms(
    kind: str,
    pipelines: Sequence[Sequence[ActorConfig]],
    registry: Sequence[ProtoTransform],
) -> None:
    """Refuse a step, at any depth of *pipelines*, whose ``call.use`` *registry* lacks."""
    from graflo.architecture.contract.ingestion.resource import iter_steps

    known = {transform.name for transform in registry if transform.name}
    unknown = sorted(
        {
            use
            for pipeline in pipelines
            for step in iter_steps(pipeline)
            if isinstance(step, TransformActorConfig)
            and (use := _step_use_name(step)) is not None
            and use not in known
        }
    )
    if unknown:
        raise OpRefusal(
            f"{kind}: steps reference unknown transforms {unknown}; "
            f"registered: {sorted(known)}",
            check="unknown-transform",
            subjects=names(unknown),
        )


def apply_add_resource_transforms(
    manifest: GraphManifest, op: AddResourceTransformsOp
) -> None:
    """Append transform steps to named resources' pipelines, in place.

    Raises when the manifest carries no ``ingestion_model`` (an ingestion-only
    op dropped without an error would appear in the revision log as applied), when a named
    resource does not exist, when a registry name collides with a different
    body, when a step's ``call.use`` resolves against neither the existing
    registry nor ``op.transforms``, or when an ``op.at`` path does not resolve
    to a ``descend`` level. Steps are appended at the end of the level
    ``op.at`` names (the root pipeline by default); actor type-priority
    ordering runs them before vertex extraction at that level.
    """
    im = manifest.ingestion_model
    if im is None:
        raise OpRefusal(
            "add_resource_transforms requires ingestion_model — the op's "
            "entire effect is the pipeline",
            check="missing-block",
            subjects=("ingestion_model",),
        )

    known = {resource.name for resource in im.resources}
    missing = sorted(set(op.additions) - known)
    if missing:
        raise OpRefusal(
            f"add_resource_transforms: unknown resources {missing}; "
            f"manifest defines {sorted(known)}",
            check="unknown-resource",
            subjects=names(missing),
        )

    registry = _union_transforms(list(im.transforms), list(op.transforms))
    _refuse_unknown_transforms(
        "add_resource_transforms", list(op.additions.values()), registry
    )

    from graflo.architecture.contract.ingestion.resource import Resource

    resources: list[Resource] = []
    for resource in im.resources:
        added = op.additions.get(resource.name)
        if added:
            path = op.at.get(resource.name) or []
            try:
                pipeline = replace_at(
                    resource.pipeline, path, lambda level, new=added: [*level, *new]
                )
            except ValueError as exc:
                raise OpRefusal(
                    f"add_resource_transforms: resource {resource.name!r}: {exc}",
                    check="unknown-step",
                    subjects=(f"{resource.name}:{'/'.join(map(str, path))}",),
                ) from exc
            resource = revised(resource, pipeline=pipeline)
        resources.append(resource)

    im.resources = resources
    im.transforms = registry
    # Full round-trip re-validation: rebuilds the name maps and runtimes, and
    # ProtoTransform resolves its function eagerly: a bad one fails here.
    manifest.ingestion_model = IngestionModel.model_validate(
        im.to_dict(skip_defaults=False)
    )


def _widen_router_projection(
    step: ActorConfig,
    vertex: str,
    fields: list[str],
    *,
    level: list[ActorConfig],
    vertex_config: VertexConfig | None,
) -> ActorConfig:
    """Return *step* widened so *fields* survive extraction for *vertex*.

    *step* itself when nothing needs widening — a plain ``vertex`` step (it reads the
    transform buffer directly), a router that cannot produce *vertex*, or one
    that restricts neither ``keep_properties`` nor its scope in *level*. A router
    produces *vertex* when it is in its reach (:meth:`VertexRouterActorConfig.reach`) -- an open router
    without ``vertex_types`` routes an unmapped discriminator value as the
    class name, so one without an entry for *vertex* still produces it, and a
    derived property it does not keep is written and then discarded without a
    word.
    """
    if not isinstance(step, VertexRouterActorConfig):
        return step
    reach = step.reach()
    if reach is not None and vertex not in reach:
        return step

    keep_properties = step.keep_properties
    mapped_only = scope_in_level(step, level, vertex_config, vertex) == "mapped_only"
    if keep_properties is None and not mapped_only:
        return step

    changes: dict[str, Any] = {}
    if keep_properties is not None:
        changes["keep_properties"] = list(keep_properties) + [
            field for field in fields if field not in keep_properties
        ]
    if mapped_only:
        vertex_from_map = dict(step.vertex_from_map or {})
        # Seed from the router-level `from` so creating the entry extends the
        # author's projection instead of replacing it: the router falls back to
        # `from_doc` only for types absent from `vertex_from_map`.
        per_type = dict(vertex_from_map.get(vertex) or step.from_doc or {})
        for field in fields:
            per_type.setdefault(field, field)
        vertex_from_map[vertex] = per_type
        changes["vertex_from_map"] = vertex_from_map
    return revised(step, **changes)


def _declared_properties(vertex_config: VertexConfig, vertex: str) -> set[str]:
    if not vertex_config.has_vertex(vertex):
        return set()
    return {field.name for field in vertex_config.properties(vertex)}


def apply_ensure_extracted_properties(
    manifest: GraphManifest, op: EnsureExtractedPropertiesOp
) -> None:
    """Widen producing steps' projections so named fields survive, in place.

    Raises when the manifest carries no ``ingestion_model``, when a named
    resource does not exist, when an entry names a property its vertex does
    not declare, or when an entry's ``at`` path does not resolve.
    An entry naming a level that produces the vertex through a plain ``vertex``
    step, or through an unrestricted router, applies cleanly and changes
    nothing — the fields already survive there.
    """
    im = manifest.ingestion_model
    if im is None:
        raise OpRefusal(
            "ensure_extracted_properties requires ingestion_model — the op's "
            "entire effect is the pipeline",
            check="missing-block",
            subjects=("ingestion_model",),
        )

    known = {resource.name for resource in im.resources}
    missing = sorted(set(op.additions) - known)
    if missing:
        raise OpRefusal(
            f"ensure_extracted_properties: unknown resources {missing}; "
            f"manifest defines {sorted(known)}",
            check="unknown-resource",
            subjects=names(missing),
        )

    from graflo.architecture.contract.ingestion.resource import Resource

    schema = manifest.graph_schema
    vertex_config = schema.core_schema.vertex_config if schema is not None else None
    if vertex_config is not None:
        # A widened projection maps each name onto the vertex: one it does not
        # declare would be a loose reference, not a survival guarantee.
        unknown = sorted(
            {
                (entry.vertex, field)
                for entries in op.additions.values()
                for entry in entries
                for field in entry.properties
                if field not in _declared_properties(vertex_config, entry.vertex)
            }
        )
        if unknown:
            raise OpRefusal(
                "ensure_extracted_properties: properties the vertex does not "
                f"declare: {[prop_subject(v, f) for v, f in unknown]}",
                check="unknown-property",
                subjects=tuple(prop_subject(v, f) for v, f in unknown),
            )
    resources: list[Resource] = []
    for resource in im.resources:
        entries = op.additions.get(resource.name)
        pipeline = resource.pipeline
        for entry in entries or []:
            try:
                pipeline = replace_at(
                    pipeline,
                    entry.at,
                    lambda level, e=entry: [
                        _widen_router_projection(
                            step,
                            e.vertex,
                            list(e.properties),
                            level=level,
                            vertex_config=vertex_config,
                        )
                        for step in level
                    ],
                )
            except ValueError as exc:
                raise OpRefusal(
                    f"ensure_extracted_properties: resource {resource.name!r}: {exc}",
                    check="unknown-step",
                    subjects=(f"{resource.name}:{'/'.join(map(str, entry.at))}",),
                ) from exc
        resources.append(revised(resource, pipeline=pipeline))

    im.resources = resources
    manifest.ingestion_model = IngestionModel.model_validate(
        im.to_dict(skip_defaults=False)
    )


register(
    ops.RenameResourcesOp,
    apply=apply_rename_resources,
    writes=_rename_resources_writes,
    reads=_reads_nothing,
    invert=_invert_rename_resources,
    split=(("renames", "keys"),),
    rewrites_ingestion=True,
    renames=True,
)


register(
    ops.AddResourceTransformsOp,
    apply=apply_add_resource_transforms,
    writes=_pipeline_additions_writes,
    reads=_reads_nothing,
    irreversible="appended pipeline steps are not tracked per-op; there is no "
    "remove_resource_transforms op",
    split=(("additions", "keys"),),
    rewrites_ingestion=True,
)


register(
    ops.EnsureExtractedPropertiesOp,
    apply=apply_ensure_extracted_properties,
    writes=_pipeline_additions_writes,
    reads=_reads_nothing,
    irreversible="widened projections are not tracked per-op; there is no narrowing op",
    split=(("additions", "keys"),),
    rewrites_ingestion=True,
)


register(
    ops.AddResourcesOp,
    apply=apply_add_resources,
    writes=_resources_writes,
    reads=_resources_reads,
    invert=_invert_add_resources,
    split=(("resources", "items"),),
    rewrites_ingestion=True,
)


register(
    ops.RemoveResourcesOp,
    apply=apply_remove_resources,
    writes=_remove_resources_writes,
    reads=_reads_nothing,
    invert=_invert_remove_resources,
    split=(("names", "items"),),
    rewrites_ingestion=True,
)


register(
    ops.ReplaceResourcesOp,
    apply=apply_replace_resources,
    writes=_resources_writes,
    reads=_resources_reads,
    invert=_invert_replace_resources,
    split=(("resources", "items"),),
    rewrites_ingestion=True,
)


register(
    ops.ReorderResourcesOp,
    apply=apply_reorder_resources,
    writes=_reorder_resources_writes,
    reads=_reorder_resources_reads,
    invert=_invert_reorder_resources,
    rewrites_ingestion=True,
)
