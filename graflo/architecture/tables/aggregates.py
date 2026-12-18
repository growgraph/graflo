"""The aggregate table of a graph-tables store: one row per part.

A part is one writer's share of a root of a maintained manifest: its property
group, members and member edges. The store keeps each part's bookkeeping in a
table per root type, beside the graph and outside the tables contract, so a
database never receives it. A row is keyed by the root's ``_key`` (as its
vertex table holds it) and the writer; the table is sorted by both, so a
lookup by root key reads only the row groups that hold it.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

KEY = "_key"
WRITER = "writer"

#: The columns of an aggregate table, in order, with their DuckDB types.
AGGREGATE_COLUMNS: dict[str, str] = {
    KEY: "VARCHAR",
    WRITER: "VARCHAR",
    "hash": "VARCHAR",
    "version": "VARCHAR",
    "zones": "VARCHAR[]",
    "members": "STRUCT(type VARCHAR, key VARCHAR)[]",
    "member_edges": "STRUCT(edge VARCHAR, key VARCHAR)[]",
}


class Part:
    """One writer's part of one root, as its aggregate table row holds it.

    Attributes:
        key: The root's ``_key``.
        writer: The resource, or container writer, that wrote the part.
        hash: The digest of what the writer last wrote for the root.
        version: The record's version, encoded by the writer; ``None`` when
            the resource states no version.
        zones: The zones the writer stamped on the root.
        members: ``(member type, _key)`` of each member the part wrote.
        member_edges: ``(edge table name, _key)`` of each member edge it wrote.
    """

    __slots__ = ("hash", "key", "member_edges", "members", "version", "writer", "zones")

    def __init__(
        self,
        key: str,
        writer: str,
        hash: str,
        *,
        version: str | None = None,
        zones: Iterable[str] = (),
        members: Iterable[tuple[str, str]] = (),
        member_edges: Iterable[tuple[str, str]] = (),
    ) -> None:
        self.key = key
        self.writer = writer
        self.hash = hash
        self.version = version
        self.zones = tuple(sorted(set(zones)))
        self.members = tuple(sorted(set(members)))
        self.member_edges = tuple(sorted(set(member_edges)))

    @property
    def address(self) -> tuple[str, str]:
        """``(root key, writer)``: what identifies the part."""
        return (self.key, self.writer)

    def row(self) -> dict[str, Any]:
        """The part as an aggregate table row."""
        return {
            KEY: self.key,
            WRITER: self.writer,
            "hash": self.hash,
            "version": self.version,
            "zones": list(self.zones),
            "members": [{"type": t, "key": k} for t, k in self.members],
            "member_edges": [{"edge": e, "key": k} for e, k in self.member_edges],
        }

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> Part:
        """The part an aggregate table *row* holds."""
        return cls(
            row[KEY],
            row[WRITER],
            row["hash"],
            version=row.get("version"),
            zones=row.get("zones") or (),
            members=((m["type"], m["key"]) for m in row.get("members") or ()),
            member_edges=((m["edge"], m["key"]) for m in row.get("member_edges") or ()),
        )

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Part) and self.row() == other.row()

    def __hash__(self) -> int:
        return hash(self.address)

    def __repr__(self) -> str:
        return f"Part({self.key!r}, {self.writer!r}, {self.hash!r})"


__all__ = ["AGGREGATE_COLUMNS", "KEY", "WRITER", "Part"]
