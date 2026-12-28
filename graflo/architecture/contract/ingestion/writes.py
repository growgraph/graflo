"""Which vertex properties a resource can write, read from its authored steps.

A vertex step writes the properties its ``from`` maps, those the transforms of
its level output, and, under the ``full`` extraction scope, every declared
property (or those ``keep_properties`` names) from the record's same-named
fields. Which fields a record carries is not known here, so the answer is an
over-approximation, as :mod:`.emits` gives for edges.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence

from graflo.architecture.contract.ingestion.resource import ResourceConfig
from graflo.architecture.contract.ingestion.steps.models import (
    ActorConfig,
    DescendActorConfig,
    TransformActorConfig,
    VertexActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.ingestion.steps.scope import (
    entity_fields,
    names_entity,
    scope_in_level,
)
from graflo.architecture.contract.ingestion.transform import ProtoTransform
from graflo.architecture.schema.vertex import VertexConfig

VertexStep = VertexActorConfig | VertexRouterActorConfig


def level_outputs(
    level: Sequence[ActorConfig], transforms: Mapping[str, ProtoTransform]
) -> frozenset[str] | None:
    """The fields the transforms of *level* write; None when one cannot be known."""
    out: set[str] = set()
    for step in level:
        if isinstance(step, TransformActorConfig):
            written = step.fields_written(transforms)
            if written is None:
                return None
            out |= written
    return frozenset(out)


def _targets(
    step: VertexStep, vertex_config: VertexConfig
) -> Iterator[tuple[str, dict[str, str] | None]]:
    """Each vertex type *step* writes, with the ``from`` it reads that type by."""
    if isinstance(step, VertexActorConfig):
        if not step.lookup_only and vertex_config.has_vertex(step.vertex):
            yield step.vertex, step.from_doc
        return
    if step.lookup_only is True:
        return
    locked = set(step.lookup_only) if isinstance(step.lookup_only, list) else set()
    for vertex in sorted(step.reach(vertex_config.vertex_set) or ()):
        if vertex not in locked and vertex_config.has_vertex(vertex):
            yield vertex, (step.vertex_from_map or {}).get(vertex, step.from_doc)


def iter_vertex_steps(
    pipeline: Sequence[ActorConfig],
) -> Iterator[tuple[VertexStep, Sequence[ActorConfig]]]:
    """Every vertex step and router of *pipeline*, at any level, with its level."""
    for step in pipeline:
        if isinstance(step, DescendActorConfig):
            yield from iter_vertex_steps(step.pipeline)
        elif isinstance(step, VertexStep):
            yield step, pipeline


def _by_name(
    step: VertexStep,
    level: Sequence[ActorConfig],
    vertex_config: VertexConfig,
    vertex: str,
    from_doc: Mapping[str, str] | None,
    outputs: frozenset[str] | None,
) -> set[str]:
    """The declared properties of *vertex* *step* fills from same-named record fields.

    A transform output of the level fills a property ``from`` does not map; under
    the ``full`` scope, so does every declared property, or each one
    ``keep_properties`` names.
    """
    declared = set(vertex_config.property_names(vertex))
    props = set(declared if outputs is None else outputs & declared)
    if scope_in_level(step, level, vertex_config, vertex) == "full":
        keep = step.keep_properties
        props |= declared if keep is None else set(keep) & declared
    return props - set(from_doc or ())


def _looked_up(step: VertexStep, vertex_config: VertexConfig, vertex: str) -> bool:
    """Whether *step* only looks *vertex* up."""
    if isinstance(step, VertexActorConfig):
        return step.lookup_only and step.vertex == vertex
    if step.lookup_only is True:
        reach = step.reach(vertex_config.vertex_set)
        return reach is None or vertex in reach
    return isinstance(step.lookup_only, list) and vertex in step.lookup_only


def reads_by_name(
    step: VertexStep,
    level: Sequence[ActorConfig],
    vertex_config: VertexConfig,
    vertex: str,
    transforms: Mapping[str, ProtoTransform],
) -> frozenset[str]:
    """The properties of *vertex*, identity included, that *step* (one of *level*)
    reads from the record's same-named fields rather than through ``from``.

    A step that writes the type reads what it fills by name; a lookup reads the
    fields it finds the vertex by: its identity, its lookup keys and the
    properties ``find`` matches on.
    """
    targets = dict(_targets(step, vertex_config))
    if vertex in targets:
        outputs = level_outputs(level, transforms)
        return frozenset(
            _by_name(step, level, vertex_config, vertex, targets[vertex], outputs)
        )
    if not vertex_config.has_vertex(vertex) or not _looked_up(
        step, vertex_config, vertex
    ):
        return frozenset()
    keys = entity_fields(vertex_config, vertex)
    if isinstance(step, VertexActorConfig):
        from_doc = step.from_doc
        if step.find is not None:
            keys |= set(vertex_config.match_properties(vertex, step.find))
    else:
        from_doc = (step.vertex_from_map or {}).get(vertex, step.from_doc)
    return frozenset(keys - set(from_doc or ()))


def vertex_writes(
    resource: ResourceConfig,
    vertex_config: VertexConfig,
    transforms: Mapping[str, ProtoTransform],
) -> dict[str, frozenset[str]]:
    """The properties *resource* can write, by vertex type, identity excluded.

    A type it writes by key only maps to an empty set; a type it only looks up
    is absent.
    """
    writes: dict[str, set[str]] = {}
    outputs_by_level: dict[int, frozenset[str] | None] = {}
    for step, level in iter_vertex_steps(resource.pipeline):
        if id(level) not in outputs_by_level:
            outputs_by_level[id(level)] = level_outputs(level, transforms)
        outputs = outputs_by_level[id(level)]
        for vertex, from_doc in _targets(step, vertex_config):
            declared = set(vertex_config.property_names(vertex))
            props = set(from_doc or ()) & declared
            props |= _by_name(step, level, vertex_config, vertex, from_doc, outputs)
            keyed = set(vertex_config.identity_properties(vertex))
            if isinstance(step, VertexActorConfig) and step.find is not None:
                keyed |= set(vertex_config.match_properties(vertex, step.find))
            writes.setdefault(vertex, set()).update(props - keyed)
    return {vertex: frozenset(props) for vertex, props in writes.items()}


def foreign_key_steps(
    resource: ResourceConfig, vertex_config: VertexConfig, vertex: str
) -> list[VertexStep]:
    """The steps of *resource* that copy *vertex*'s same-named fields although
    their ``from`` maps its key from another field.

    Such a step is the first of its level, so the record's columns stand for
    the vertex; its ``from`` says the record names the vertex by a foreign key
    instead. A router is one only when it reads every type it reaches so.
    """
    found: list[VertexStep] = []
    for step, level in iter_vertex_steps(resource.pipeline):
        if step.extraction_scope is not None:
            continue
        targets = dict(_targets(step, vertex_config))
        if vertex not in targets:
            continue
        if scope_in_level(step, level, vertex_config, vertex) != "full":
            continue
        if all(
            names_entity(vertex_config, reached, from_doc)
            for reached, from_doc in targets.items()
        ):
            found.append(step)
    return found


__all__ = [
    "foreign_key_steps",
    "iter_vertex_steps",
    "level_outputs",
    "reads_by_name",
    "vertex_writes",
]
