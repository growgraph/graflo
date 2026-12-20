"""The steps a tombstone of a maintained resource is read and cast through.

A tombstone is a record whose ``aggregate.deleted`` field is true once the
resource's top-level transforms have run. It names the roots whose part it
removes, so it is cast through only the steps that key those roots: the
vertex steps of its vertex roots (or, for edge roots, of their endpoints and
the edge steps), the descends that hold them, and the transforms they read.
A payload carrying only the identity is then enough.

Which fields a transform reads or writes is read from its declaration
(:meth:`TransformActorConfig.fields_read`, :meth:`~TransformActorConfig.fields_written`);
a transform whose output cannot be known is kept.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence

from graflo.architecture.contract.ingestion.resource import ResourceConfig
from graflo.architecture.contract.ingestion.steps.models import (
    ActorConfig,
    DescendActorConfig,
    EdgeActorConfig,
    TransformActorConfig,
    VertexActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.ingestion.transform import ProtoTransform
from graflo.architecture.schema.vertex import VertexConfig


def _with_feeding_transforms(
    level: Sequence[ActorConfig],
    kept: Sequence[ActorConfig],
    needed: set[str] | None,
    transforms: Mapping[str, ProtoTransform],
) -> list[ActorConfig]:
    """*kept* steps of *level*, in order, with the transforms that write what they read.

    Args:
        needed: The fields the kept steps read; ``None`` keeps every transform.
    """
    keep_ids = {id(step) for step in kept}
    wanted = None if needed is None else set(needed)
    # Backwards, so a transform that feeds a kept transform is kept too.
    for step in reversed(level):
        if not isinstance(step, TransformActorConfig):
            continue
        written = step.fields_written(transforms)
        if wanted is not None and written is not None and not written & wanted:
            continue
        keep_ids.add(id(step))
        if wanted is not None:
            read = step.fields_read(transforms)
            if read is None:
                wanted = None
            else:
                wanted |= read
    return [step for step in level if id(step) in keep_ids]


def _vertex_fields(step: VertexActorConfig, vertex_config: VertexConfig) -> set[str]:
    """The record fields *step* reads its vertex's key from."""
    from_doc = step.from_doc or {}
    return {from_doc.get(f, f) for f in vertex_config.identity_properties(step.vertex)}


def _prune(
    level: Sequence[ActorConfig],
    vertices: Collection[str],
    vertex_config: VertexConfig,
    transforms: Mapping[str, ProtoTransform],
    *,
    keep_edges: bool,
) -> list[ActorConfig]:
    kept: list[ActorConfig] = []
    needed: set[str] | None = set()
    for step in level:
        if isinstance(step, VertexActorConfig):
            if step.vertex in vertices and not step.lookup_only and step.find is None:
                kept.append(step)
                if needed is not None:
                    needed |= _vertex_fields(step, vertex_config)
        elif isinstance(step, VertexRouterActorConfig):
            reach = step.reach(vertex_config.vertex_set)
            if reach is None or set(reach) & set(vertices):
                kept.append(step)
                needed = None
        elif isinstance(step, EdgeActorConfig):
            if keep_edges:
                kept.append(step)
                needed = None
        elif isinstance(step, DescendActorConfig):
            inner = _prune(
                step.pipeline,
                vertices,
                vertex_config,
                transforms,
                keep_edges=keep_edges,
            )
            if inner:
                kept.append(step.model_copy(update={"pipeline": inner}))
                if needed is not None and step.key is not None:
                    needed.add(step.key)
                elif step.key is None:
                    needed = None
    if not kept:
        return []
    return _with_feeding_transforms(level, kept, needed, transforms)


def tombstone_resource(
    resource: ResourceConfig,
    vertex_config: VertexConfig,
    transforms: Mapping[str, ProtoTransform],
) -> ResourceConfig:
    """*resource* cut down to the steps that key the roots its tombstones name.

    Vertex roots keep their vertex steps and no edge; edge roots keep the
    vertex steps of their endpoints, the edge steps and the resource's edge
    inference. A resource with edge roots names them alone in its tombstones,
    beside vertex roots too.
    """
    block = resource.aggregate
    assert block is not None
    if block.edge_roots:
        vertices = {end for root in block.edge_roots for end in root.edge_id[:2] if end}
        keep_edges = True
    else:
        vertices = set(block.root_types)
        keep_edges = False
    pipeline = _prune(
        resource.pipeline, vertices, vertex_config, transforms, keep_edges=keep_edges
    )
    # A cut-down resource only casts: it forms no parts and reads no tombstones.
    update: dict[str, object] = {"pipeline": pipeline, "aggregate": None}
    if not keep_edges:
        update.update(infer_edges=False, infer_edge_only=[], infer_edge_except=[])
    return resource.model_copy(update=update)


def record_fields_resource(
    resource: ResourceConfig,
    transforms: Mapping[str, ProtoTransform],
    fields: Collection[str],
) -> ResourceConfig | None:
    """*resource* cut down to the top-level transforms its *fields* are read after.

    The aggregate block's ``deleted`` and ``version`` fields are read this way.
    ``None`` when no top-level transform writes one of them: they are read from
    the record as it arrives.
    """
    needed = set(fields)
    writers = [
        step
        for step in resource.pipeline
        if isinstance(step, TransformActorConfig)
        and ((written := step.fields_written(transforms)) is None or written & needed)
    ]
    if not writers:
        return None
    pipeline = _with_feeding_transforms(resource.pipeline, writers, needed, transforms)
    return resource.model_copy(
        update={
            "pipeline": pipeline,
            "aggregate": None,
            "infer_edges": False,
            "infer_edge_only": [],
            "infer_edge_except": [],
        }
    )


__all__ = ["record_fields_resource", "tombstone_resource"]
