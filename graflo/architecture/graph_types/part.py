"""What one record writes for one root of a maintained manifest: a part.

A part is one writer's share of one root: the root vertex's identity and the
writer's property group (a group property the record leaves out is null), the
members and member edges the record holds for that root, and the vertices it
names by key only. A record whose resource defines an edge root instead writes
that edge whole. The elements of derived types the record casts ride with one
of its parts as supports, which reconcile reads. A new version of the record replaces the part; a tombstone
removes it.
"""

from __future__ import annotations

from typing import Any

from graflo.architecture.graph_types.identifiers import EdgeId

#: An edge as a resource casts it: ``(source, target)`` or ``(source, target, properties)``.
EdgeRow = tuple[Any, ...]


class PartWrite:
    """One record's part of one root, as the cast forms it.

    Attributes:
        root: The root vertex type, or the edge id of an edge root.
        doc: The root vertex's identity and group fields; for an edge root,
            the edge's row.
        members: Member documents, by member type.
        edges: Member edge rows, by edge id.
        references: Key-only documents of the vertices the part names but
            does not define, by type.
        supports: The record's documents and edge rows of derived types, by
            vertex type or edge id; staged as supports, never as facts.
        version: The record's version (:func:`~graflo.architecture.tables.aggregates.version_text`),
            ``None`` when the resource states none.
        record: The record's position in its batch.
    """

    __slots__ = (
        "doc",
        "edges",
        "members",
        "record",
        "references",
        "root",
        "supports",
        "version",
    )

    def __init__(
        self,
        root: str | EdgeId,
        doc: dict[str, Any] | EdgeRow,
        *,
        members: dict[str, list[dict[str, Any]]] | None = None,
        edges: dict[EdgeId, list[EdgeRow]] | None = None,
        references: dict[str, list[dict[str, Any]]] | None = None,
        supports: dict[str | EdgeId, list[Any]] | None = None,
        version: str | None = None,
        record: int = 0,
    ) -> None:
        self.root = root
        self.doc = doc
        self.members = members if members is not None else {}
        self.edges = edges if edges is not None else {}
        self.references = references if references is not None else {}
        self.supports = supports if supports is not None else {}
        self.version = version
        self.record = record

    @property
    def is_edge(self) -> bool:
        """Whether the part's root is an edge."""
        return isinstance(self.root, tuple)

    def __repr__(self) -> str:
        return f"PartWrite({self.root!r}, {self.doc!r})"


__all__ = ["EdgeRow", "PartWrite"]
