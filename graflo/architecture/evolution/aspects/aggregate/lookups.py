"""Lookups turned into references, which a maintained write can make.

A maintained run reads nothing stored, so it refuses a step that looks a vertex
up. A ``lookup_only`` step whose ``from`` maps the vertex's whole primary key
needs no read: it becomes a reference, a step that writes the key only and
nothing for a record without one. Any other lookup is a problem that names it.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence

from graflo.architecture.contract.ingestion.resource import ResourceConfig
from graflo.architecture.contract.ingestion.steps.models import (
    ActorConfig,
    DescendActorConfig,
    VertexActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.ingestion.steps.scope import (
    level_subject,
    scope_in_level,
)
from graflo.architecture.contract.ingestion.transform import ProtoTransform
from graflo.architecture.contract.ingestion.writes import level_outputs
from graflo.architecture.schema.vertex import VertexConfig

from ...pipeline_fold import revised


def lookups_as_references(
    resources: Sequence[ResourceConfig],
    vertex_config: VertexConfig,
    transforms: Mapping[str, ProtoTransform],
) -> tuple[dict[str, ResourceConfig], list[str]]:
    """The resources whose lookups become references, by name, and why others cannot."""
    changed: dict[str, ResourceConfig] = {}
    problems: list[str] = []
    for resource in resources:
        pipeline, found = _level(resource.pipeline, vertex_config, transforms)
        problems += [f"{resource.name}: {problem}" for problem in found]
        if any(a is not b for a, b in zip(pipeline, resource.pipeline, strict=True)):
            changed[resource.name] = revised(resource, pipeline=pipeline)
    return changed, problems


def _level(
    steps: Sequence[ActorConfig],
    vertex_config: VertexConfig,
    transforms: Mapping[str, ProtoTransform],
) -> tuple[list[ActorConfig], list[str]]:
    out: list[ActorConfig] = []
    problems: list[str] = []
    for step in steps:
        if isinstance(step, DescendActorConfig):
            inner, found = _level(step.pipeline, vertex_config, transforms)
            problems += found
            if any(a is not b for a, b in zip(inner, step.pipeline, strict=True)):
                step = revised(step, pipeline=inner)
        elif isinstance(step, VertexActorConfig | VertexRouterActorConfig):
            found = list(_reads(step, steps, vertex_config, transforms))
            problems += found
            if (
                not found
                and isinstance(step, VertexActorConfig)
                and step.lookup_only
                and vertex_config.has_vertex(step.vertex)
            ):
                step = _reference(step, vertex_config)
        out.append(step)
    return _with_subject_scope(steps, out, vertex_config), problems


def _reads(
    step: VertexActorConfig | VertexRouterActorConfig,
    level: Sequence[ActorConfig],
    vertex_config: VertexConfig,
    transforms: Mapping[str, ProtoTransform],
) -> Iterator[str]:
    """Why *step* needs a read of the stored graph; nothing when it does not."""
    if isinstance(step, VertexRouterActorConfig):
        if step.lookup_only:
            yield (
                "a vertex_router looks its records up; route them to vertex steps "
                "that map each type's primary key"
            )
        for vertex, identity in sorted((step.find or {}).items()):
            yield _found_by(vertex, identity, vertex_config)
        return
    vertex = step.vertex
    if step.find is not None:
        yield _found_by(vertex, step.find, vertex_config)
        return
    if not step.lookup_only or not vertex_config.has_vertex(vertex):
        return
    mode = vertex_config[vertex].identity_mode
    if mode != "natural":
        yield (
            f"looks {vertex!r} up, whose identity is {mode}; a record names a "
            "vertex by a key it carries"
        )
        return
    identity = set(vertex_config.identity_properties(vertex))
    if missing := sorted(identity - set(step.from_doc or ())):
        yield (
            f"looks {vertex!r} up, and its from does not map {missing}; map the "
            "whole primary key, so the step names the vertex without a read"
        )
        return
    outputs = level_outputs(level, transforms)
    others = set(vertex_config.property_names(vertex)) - identity
    if filled := sorted(others if outputs is None else others & outputs):
        yield (
            f"looks {vertex!r} up, and the transforms beside it write its {filled}; "
            "a reference carries the key only"
        )


def _found_by(vertex: str, identity: str, vertex_config: VertexConfig) -> str:
    key = (
        vertex_config.identity_properties(vertex)
        if vertex_config.has_vertex(vertex)
        else []
    )
    return (
        f"finds {vertex!r} by {identity!r}, which reads the stored graph; name it "
        f"by its primary key {key}"
    )


def _reference(step: VertexActorConfig, vertex_config: VertexConfig) -> ActorConfig:
    identity = set(vertex_config.identity_properties(step.vertex))
    return revised(
        step,
        lookup_only=False,
        from_doc={p: f for p, f in (step.from_doc or {}).items() if p in identity},
        keep_properties=None,
        extraction_scope="mapped_only",
        identity_optional=True,
    )


def _with_subject_scope(
    before: Sequence[ActorConfig],
    after: list[ActorConfig],
    vertex_config: VertexConfig,
) -> list[ActorConfig]:
    """*after*, with the scope of its former subject stated.

    A lookup is never the subject of its level, a reference can be: the step
    that was would then stop reading the record's same-named fields.
    """
    position = level_subject(before)
    if position is None or level_subject(after) == position:
        return after
    subject = after[position]
    assert isinstance(subject, VertexActorConfig | VertexRouterActorConfig)
    if subject.extraction_scope is not None:
        return after
    reached = (
        {subject.vertex}
        if isinstance(subject, VertexActorConfig)
        else subject.reach(vertex_config.vertex_set) or set()
    )
    if any(scope_in_level(subject, after, vertex_config, v) != "full" for v in reached):
        after[position] = revised(subject, extraction_scope="full")
    return after


__all__ = ["lookups_as_references"]
