"""Transform payloads and observation merging."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# The values below live for one document inside the cast and are built only by
# graflo's actors from validated input, so they are plain slotted classes, not
# pydantic models: one is built per element.


@dataclass(slots=True)
class VertexRep:
    """One observation of a vertex in a document.

    Attributes:
        vertex: doc representing a vertex
    """

    vertex: dict[str, Any]
    lookup_only: bool = False
    """True when this observation exists only to locate an existing vertex.

    Such documents take part in edge rendering but are never upserted. Tagging
    the observation rather than the vertex type keeps it correct when one
    resource both writes and merely references the same vertex type.
    """
    find: str | None = None
    """Secondary identity this observation finds its existing vertex by.

    Such a document carries the find properties and no primary key: it is written
    onto the vertex it finds (or, with ``lookup_only``, only referenced) and
    never creates one.
    """


@dataclass(slots=True)
class TransformPayload:
    """Typed transform output shared between extraction and assembly phases."""

    named: dict[str, Any] = field(default_factory=dict)
    positional: tuple[Any, ...] = ()
    removed_keys: frozenset[str] = frozenset()

    @classmethod
    def from_result(cls, result: Any) -> TransformPayload:
        if isinstance(result, dict):
            return cls(named=dict(result))
        if isinstance(result, tuple):
            return cls(positional=tuple(result))
        return cls(positional=(result,))

    def context_doc(self) -> dict[str, Any]:
        """Named values available for weight and relation extraction."""
        return dict(self.named)


def context_dict_from_transform_buffer_item(item: Any) -> dict[str, Any]:
    """Map one ``transform_buffer`` entry to a flat context dict (named keys only)."""
    if isinstance(item, TransformPayload):
        return item.context_doc()
    if isinstance(item, dict):
        return dict(item)
    return {}


def merge_observation_with_transform_buffer(
    observation: dict[str, Any],
    buffer_items: list[Any],
) -> dict[str, Any]:
    """Merge a JSON observation slice with transform outputs at the same location.

    ``observation`` is the current dict-shaped fragment of the nested document
    passed into actors (often a child object under a :class:`DescendActor`).
    ``buffer_items`` are the entries in ``ExtractionContext.transform_buffer``
    for the same :class:`LocationIndex`.

    Starts from a shallow copy of ``observation``; each buffer entry (in pipeline
    order) updates the merged view, so later transforms override earlier keys
    and transform output overrides the raw JSON on key conflicts.
    """
    return apply_transform_buffer(dict(observation), buffer_items)


def apply_transform_buffer(
    merged: dict[str, Any], buffer_items: list[Any]
) -> dict[str, Any]:
    """Apply *buffer_items* to *merged* in place, in order, and return it.

    :func:`merge_observation_with_transform_buffer` is this over a copy of the
    observation; applying the items in two runs gives the same view as one.
    """
    for item in buffer_items:
        merged.update(context_dict_from_transform_buffer_item(item))
        if isinstance(item, TransformPayload) and item.removed_keys:
            for k in item.removed_keys:
                merged.pop(k, None)
    return merged
