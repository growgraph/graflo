"""Which vertex of a root type in one record is the record's root.

On a maintained manifest a record defines at most one vertex of each root type
its resource defines. That vertex is the one whose document carries a field of
the resource's property group of the type (a null value counts: a whole record
carries its group). Every other vertex of the type in the record carries its
key only and is a reference, such as the cited end of a self-referencing edge.
For an empty group, the record's only keyed vertex of the type is its root.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Hashable, Iterable, Mapping
from typing import Any, TypeVar

Doc = TypeVar("Doc", bound=Mapping[str, Any])


class RecordRootError(ValueError):
    """A record defines two vertices of one root type, or a member without its root."""


def carries_group(doc: Mapping[str, Any], group: Collection[str]) -> bool:
    """Whether *doc* carries a field of *group*, null or not."""
    return any(field in doc for field in group)


def record_root(
    docs: Iterable[Doc],
    group: Collection[str],
    key: Callable[[Doc], Hashable | None],
    *,
    root_type: str,
) -> list[Doc]:
    """The documents of the record's root among *docs*, the record's vertices of *root_type*.

    Several documents of one key are the same root, returned in order; an
    empty list means the record defines no vertex of the type.

    Args:
        docs: The record's documents of *root_type*.
        group: The resource's property group of *root_type*.
        key: A document's key, ``None`` when it has none.
        root_type: For the message.

    Raises:
        RecordRootError: Documents of two keys qualify.
    """
    keyed = [(k, doc) for doc in docs if (k := key(doc)) is not None]
    if group:
        keyed = [(k, doc) for k, doc in keyed if carries_group(doc, group)]
    keys = list(dict.fromkeys(k for k, _ in keyed))
    if len(keys) > 1:
        shown = ", ".join(repr(k) for k in keys[:5])
        how = (
            "carry fields of its property group"
            if group
            else "are keyed, and its property group is empty"
        )
        raise RecordRootError(
            f"the record defines one {root_type!r}, but {len(keys)} of its "
            f"{root_type!r} vertices {how}: {shown}; cast the ones it only refers "
            "to by key (extraction_scope: mapped_only)"
        )
    return [doc for _, doc in keyed]


__all__ = ["RecordRootError", "carries_group", "record_root"]
