"""Transform steps whose output no other step reads, and pipelines without them.

A transform's output lives in the transform buffer of its pipeline level: the
level's later transforms, vertex steps and routers read it there, and edges
read it as weights at the locations of their endpoints. A nested ``descend``
gets the raw sub-document, so no level reads another level's output. A
transform is dead when nothing reads what it writes, nor the fields a rename
takes away; it is dead too when only dead transforms read it.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING

from graflo.architecture.contract.ingestion.model import IngestionModel
from graflo.architecture.contract.ingestion.resource import (
    collect_vertex_names_from_pipeline,
    iter_steps,
    pipeline_has_unbounded_router,
    step_produces_vertices,
)
from graflo.architecture.contract.ingestion.steps.models import (
    ActorConfig,
    DescendActorConfig,
    EdgeActorConfig,
    TransformActorConfig,
    VertexActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.ingestion.transform import ProtoTransform
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.vertex import VertexConfig

from .pipeline_fold import revised

if TYPE_CHECKING:
    from graflo.architecture.contract.manifest import GraphManifest

#: Reads every field: a step whose reads cannot be named.
_ANY = None


def edge_read_fields(
    pipeline: Sequence[ActorConfig],
    *,
    vertex_config: VertexConfig,
    edge_config: EdgeConfig,
    extra_edges: Iterable[Edge] = (),
) -> set[str]:
    """The record fields the edges of a resource read, at any of its levels.

    The properties of every schema edge whose endpoints the resource can
    produce, of each edge step and of *extra_edges* (the resource's
    ``extra_weights`` edges), and each relation field.
    """
    produced = (
        set(vertex_config.vertex_set)
        if pipeline_has_unbounded_router(pipeline)
        else collect_vertex_names_from_pipeline(pipeline)
    )
    fields: set[str] = set()
    for edge in edge_config.edges:
        if edge.source in produced and edge.target in produced:
            fields |= {p.name for p in edge.properties}
    for edge in extra_edges:
        fields |= {p.name for p in edge.properties}
    for step in iter_steps(pipeline):
        if isinstance(step, EdgeActorConfig):
            fields |= {p.name for p in step.properties}
            for link in [step, *(step.links or ())]:
                if link.relation_field is not None:
                    fields.add(link.relation_field)
    return fields


def _vertex_properties(vertex_config: VertexConfig, vertex: str) -> set[str] | None:
    if not vertex_config.has_vertex(vertex):
        return _ANY
    return {f.name for f in vertex_config[vertex].properties}


def _step_reads(step: ActorConfig, vertex_config: VertexConfig) -> set[str] | None:
    """What a non-transform step of a level reads from the level's buffer."""
    if isinstance(step, VertexActorConfig):
        fields = _vertex_properties(vertex_config, step.vertex)
        if fields is None:
            return _ANY
        return fields | set((step.from_doc or {}).values())
    if isinstance(step, VertexRouterActorConfig):
        fields = {step.type_field, *(step.from_doc or {}).values()}
        for mapping in (step.vertex_from_map or {}).values():
            fields |= set(mapping.values())
        for vertex in vertex_config.vertex_set:
            fields |= _vertex_properties(vertex_config, vertex) or set()
        return fields
    if isinstance(step, DescendActorConfig | EdgeActorConfig):
        # A descend reads the raw sub-document; edges are counted resource-wide.
        return set()
    return _ANY


def _level_dead(
    level: Sequence[ActorConfig],
    *,
    vertex_config: VertexConfig,
    edge_properties: Collection[str],
    registry: Mapping[str, ProtoTransform],
) -> set[int]:
    """Positions in *level* of its dead transforms."""
    read: set[str] = set(edge_properties)
    for step in level:
        if isinstance(step, TransformActorConfig):
            continue
        step_reads = _step_reads(step, vertex_config)
        if step_reads is None:
            return set()
        read |= step_reads
    transforms = {
        i: step
        for i, step in enumerate(level)
        if isinstance(step, TransformActorConfig)
    }
    touched: dict[int, frozenset[str]] = {}
    reads_of: dict[int, frozenset[str] | None] = {}
    for i, step in transforms.items():
        written = step.fields_written(registry)
        reads_of[i] = step.fields_read(registry)
        if written is not None:
            # A rename also takes its source fields away from the level.
            touched[i] = written | frozenset(step.rename or {})
    dead: set[int] = set()
    changed = True
    while changed:
        changed = False
        for i, fields in touched.items():
            if i in dead:
                continue
            others = [reads_of[j] for j in transforms if j != i and j not in dead]
            if any(other is None for other in others):
                return set()
            other_reads = {f for other in others if other is not None for f in other}
            if not fields & (read | other_reads):
                dead.add(i)
                changed = True
    return dead


def prune_dead_transforms(
    pipeline: Sequence[ActorConfig],
    *,
    vertex_config: VertexConfig,
    edge_properties: Collection[str],
    registry: Mapping[str, ProtoTransform],
    producing: Collection[str] | None = None,
) -> list[ActorConfig]:
    """*pipeline* without its dead transforms, nor descends they alone filled.

    With *producing*, only levels with a step producing one of those vertices
    are pruned.
    """

    def prune(level: Sequence[ActorConfig]) -> list[ActorConfig]:
        out: list[ActorConfig] = []
        for step in level:
            if isinstance(step, DescendActorConfig):
                inner = prune(step.pipeline)
                if inner == list(step.pipeline):
                    out.append(step)
                elif inner:
                    out.append(revised(step, pipeline=inner))
                continue
            out.append(step)
        if producing is not None and not any(
            step_produces_vertices(step, known_vertices=vertex_config.vertex_set)
            & set(producing)
            for step in out
        ):
            return out
        dead = _level_dead(
            out,
            vertex_config=vertex_config,
            edge_properties=edge_properties,
            registry=registry,
        )
        return [step for i, step in enumerate(out) if i not in dead]

    return prune(pipeline)


def prune_manifest_transforms(
    manifest: GraphManifest, *, producing: Collection[str] | None = None
) -> None:
    """Drop every resource's dead transforms from *manifest*, in place.

    With *producing*, only levels producing one of those vertices are pruned.
    """
    ingestion, schema = manifest.ingestion_model, manifest.graph_schema
    if ingestion is None or schema is None:
        return
    core = schema.core_schema
    registry = ingestion.transforms_by_name
    resources = [
        revised(
            resource,
            pipeline=prune_dead_transforms(
                resource.pipeline,
                vertex_config=core.vertex_config,
                edge_properties=edge_read_fields(
                    resource.pipeline,
                    vertex_config=core.vertex_config,
                    edge_config=core.edge_config,
                    extra_edges=[entry.edge for entry in resource.extra_weights],
                ),
                registry=registry,
                producing=producing,
            ),
        )
        for resource in ingestion.resources
    ]
    if any(new is not old for new, old in zip(resources, ingestion.resources)):
        ingestion.resources = resources
        manifest.ingestion_model = IngestionModel.model_validate(
            ingestion.to_dict(skip_defaults=False)
        )
