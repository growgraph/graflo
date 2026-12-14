"""Which row columns a vertex step fills by name: the subject of a pipeline level.

A record describes one entity, its subject: the first vertex step or router of
the level, in declaration order, that is not ``lookup_only``. The subject (and
any step that reads its key by name) fills its other properties from the row's
same-named columns. A later step whose ``from`` names its key (an identity or a
lookup-key field) reads another entity, whose properties those columns do not
describe; with no stated ``extraction_scope`` it takes only what ``from`` names.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Literal

from graflo.architecture.schema.vertex import VertexConfig

from .models import ActorConfig, VertexActorConfig, VertexRouterActorConfig

ExtractionScope = Literal["full", "mapped_only"]


def level_subject(steps: Sequence[ActorConfig]) -> int | None:
    """Position in *steps* of the level's subject, or ``None`` if it has none."""
    for position, step in enumerate(steps):
        if isinstance(step, VertexActorConfig) and not step.lookup_only:
            return position
        if isinstance(step, VertexRouterActorConfig) and step.lookup_only is not True:
            return position
    return None


def entity_fields(vertex_config: VertexConfig, vertex: str) -> set[str]:
    """Fields that pick out one *vertex*: its identity and every lookup key."""
    fields = set(vertex_config.identity_properties(vertex))
    for secondary in vertex_config.secondary_identities(vertex):
        fields.update(secondary.properties)
    return fields


def names_entity(
    vertex_config: VertexConfig, vertex: str, from_doc: Mapping[str, str] | None
) -> bool:
    """Whether *from_doc* maps a field that picks out one *vertex*."""
    return bool(from_doc) and bool(
        entity_fields(vertex_config, vertex) & set(from_doc or ())
    )


def effective_scope(
    stated: ExtractionScope | None, *, subject: bool, names_key: bool
) -> ExtractionScope:
    """The scope a step runs under: the stated one, else by the subject rule."""
    if stated is not None:
        return stated
    return "mapped_only" if names_key and not subject else "full"


def scope_in_level(
    step: VertexActorConfig | VertexRouterActorConfig,
    level: Sequence[ActorConfig],
    vertex_config: VertexConfig | None,
    vertex: str,
) -> ExtractionScope:
    """The scope *step*, one of *level*, runs under for the records of *vertex*."""
    position = level_subject(level)
    subject = position is not None and level[position] is step
    if isinstance(step, VertexRouterActorConfig):
        from_doc = (step.vertex_from_map or {}).get(vertex, step.from_doc)
    else:
        from_doc = step.from_doc
    names_key = (
        vertex_config is not None
        and vertex_config.has_vertex(vertex)
        and names_entity(vertex_config, vertex, from_doc)
    )
    return effective_scope(step.extraction_scope, subject=subject, names_key=names_key)


def subjects(steps: Iterable[ActorConfig]) -> list[bool]:
    """Per step of one level, whether it is the level's subject."""
    listed = list(steps)
    position = level_subject(listed)
    return [i == position for i in range(len(listed))]
