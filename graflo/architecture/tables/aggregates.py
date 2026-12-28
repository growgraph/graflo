"""The store's own tables of a maintained manifest: parts and supports.

A part is one writer's share of a root: its property group, members and member
edges. The store keeps each part's bookkeeping in a table per root type, keyed
by the root's ``_key`` (as its vertex table holds it) and the writer, sorted by
both, so a lookup by root key reads only the row groups that hold it.

A support is an element of a derived type that a record cast: it is never
written as a fact, and reconcile reads it. The part of the record's root holds
it, so the record's next version replaces it and its tombstone removes it. The
store keeps supports in a table per derived type, keyed by the element's
``_key``, the writer and the holding part.

Both families sit beside the graph and outside the tables contract, so a
database never receives them.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Iterable, Mapping
from decimal import Decimal
from typing import Any

from graflo.architecture.schema.vertex import Property, PropertyType
from graflo.util.typed_values import decode, encode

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
    "supports": "STRUCT(type VARCHAR, key VARCHAR)[]",
}

ROOT = "root"
ROOT_KEY = "root_key"
#: The basis of a support a record states: a system of record states it.
RECORDED = "recorded"

#: The columns of a support table, in order, with their DuckDB types.
SUPPORT_COLUMNS: dict[str, str] = {
    KEY: "VARCHAR",
    WRITER: "VARCHAR",
    ROOT: "VARCHAR",
    ROOT_KEY: "VARCHAR",
    "zones": "VARCHAR[]",
    "basis": "VARCHAR",
    "doc": "VARCHAR",
}


def zone_texts(zones: Iterable[Any]) -> tuple[str, ...]:
    """*zones* as a part keeps them: as text, whatever type the schema declares, sorted."""
    return tuple(sorted({str(zone) for zone in zones}))


def typed_zones(zones: Iterable[str], field: Property) -> list[Any]:
    """:func:`zone_texts` undone: *zones* as members of the list *field* declares, sorted."""
    whole = field.item_type in (PropertyType.INT, PropertyType.UINT)
    return sorted(int(zone) if whole else zone for zone in zones)


class Part:
    """One writer's part of one root, as its aggregate table row holds it.

    Attributes:
        key: The root's ``_key``.
        writer: The resource, or container writer, that wrote the part.
        hash: The digest of what the writer last wrote for the root.
        version: The record's version as :func:`version_text` encodes it;
            ``None`` when the resource states no version.
        zones: The zones the writer stamped on the root, as :func:`zone_texts`.
        members: ``(member type, _key)`` of each member the part wrote.
        member_edges: ``(edge id, _key)`` of each member edge it wrote, the
            edge id as :func:`~graflo.architecture.graph_types.identifiers.serialize_edge_key`
            writes it.
        supports: ``(support table, _key)`` of each support it holds.
    """

    __slots__ = (
        "hash",
        "key",
        "member_edges",
        "members",
        "supports",
        "version",
        "writer",
        "zones",
    )

    def __init__(
        self,
        key: str,
        writer: str,
        hash: str,
        *,
        version: str | None = None,
        zones: Iterable[Any] = (),
        members: Iterable[tuple[str, str]] = (),
        member_edges: Iterable[tuple[str, str]] = (),
        supports: Iterable[tuple[str, str]] = (),
    ) -> None:
        self.key = key
        self.writer = writer
        self.hash = hash
        self.version = version
        self.zones = zone_texts(zones)
        self.members = tuple(sorted(set(members)))
        self.member_edges = tuple(sorted(set(member_edges)))
        self.supports = tuple(sorted(set(supports)))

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
            "supports": [{"type": t, "key": k} for t, k in self.supports],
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
            supports=((m["type"], m["key"]) for m in row.get("supports") or ()),
        )

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Part) and self.row() == other.row()

    def __hash__(self) -> int:
        return hash(self.address)

    def __repr__(self) -> str:
        return f"Part({self.key!r}, {self.writer!r}, {self.hash!r})"


class Support:
    """An element of a derived type that a record cast, as its support table row holds it.

    Attributes:
        key: The element's ``_key``.
        writer: The resource that cast it.
        root: The table of the part that holds it: a root type, or an edge
            root's table.
        root_key: That part's root key.
        zones: The zones the record was stamped with, as :func:`zone_texts`.
        doc: The element, as lossless JSON: a vertex document, or an edge's
            ``[source, target, properties]``.
        basis: How it was obtained (:data:`RECORDED`).
    """

    __slots__ = ("basis", "doc", "key", "root", "root_key", "writer", "zones")

    def __init__(
        self,
        key: str,
        writer: str,
        root: str,
        root_key: str,
        doc: str,
        *,
        zones: Iterable[Any] = (),
        basis: str = RECORDED,
    ) -> None:
        self.key = key
        self.writer = writer
        self.root = root
        self.root_key = root_key
        self.doc = doc
        self.zones = zone_texts(zones)
        self.basis = basis

    @property
    def address(self) -> tuple[str, str, str, str]:
        """``(key, writer, root, root key)``: what identifies the support."""
        return (self.key, self.writer, self.root, self.root_key)

    def row(self) -> dict[str, Any]:
        """The support as a support table row."""
        return {
            KEY: self.key,
            WRITER: self.writer,
            ROOT: self.root,
            ROOT_KEY: self.root_key,
            "zones": list(self.zones),
            "basis": self.basis,
            "doc": self.doc,
        }

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> Support:
        """The support a support table *row* holds."""
        return cls(
            row[KEY],
            row[WRITER],
            row[ROOT],
            row[ROOT_KEY],
            row["doc"],
            zones=row.get("zones") or (),
            basis=row.get("basis") or RECORDED,
        )

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Support) and self.row() == other.row()

    def __hash__(self) -> int:
        return hash(self.address)

    def value(self) -> Any:
        """The element :attr:`doc` holds: a vertex document, or ``[source, target, properties]``."""
        return decode(json.loads(self.doc))

    def __repr__(self) -> str:
        return f"Support({self.key!r}, {self.writer!r}, {self.root!r})"


def support_doc(value: Any) -> str:
    """*value*, a vertex document or ``[source, target, properties]``, as :attr:`Support.doc`."""
    return json.dumps(
        encode(value), sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )


class VersionError(ValueError):
    """A version value that cannot be ordered, or two versions of different kinds."""


class AlternativeWriterError(ValueError):
    """A root written by two alternative writers of its type."""

    def __init__(self, root: str, key: str, held: str, writer: str) -> None:
        super().__init__(
            f"{root} {key} holds the part of {held!r}, and {writer!r} writes it: they "
            "are alternative writers of the type, so a root is written by one of them"
        )


#: Exponent offset of a number's text: adjusted exponents in (-50000, 50000).
_EXP = 50_000


def version_text(value: Any) -> str:
    """*value* as text whose order is the order of the values, tagged by kind.

    Numbers (``n``), dates (``d``), timezone-aware datetimes (``t``, in UTC)
    and strings (``s``) are versions; two versions compare only within one
    kind (:func:`version_kind`).

    Raises:
        VersionError: A boolean, a naive datetime, a number that is not
            finite, or a value of another type.
    """
    if isinstance(value, bool):
        raise VersionError(f"a boolean ({value!r}) cannot order versions")
    if isinstance(value, int | float | Decimal):
        return "n" + _number_text(value)
    if isinstance(value, dt.datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise VersionError(
                f"a version datetime needs a time zone, but {value.isoformat()} has none"
            )
        utc = value.astimezone(dt.UTC)
        return "t" + utc.strftime("%Y-%m-%dT%H:%M:%S.%f")
    if isinstance(value, dt.date):
        return "d" + value.isoformat()
    if isinstance(value, str):
        return "s" + value
    raise VersionError(f"a {type(value).__name__} cannot order versions")


def version_kind(text: str) -> str:
    """The kind of a :func:`version_text`: ``n``, ``d``, ``t`` or ``s``."""
    return text[:1]


def version_older(new: str, stored: str, *, what: str) -> bool:
    """Whether version *new* is older than *stored*.

    Raises:
        VersionError: The two are of different kinds, naming *what*.
    """
    if version_kind(new) != version_kind(stored):
        raise VersionError(
            f"{what}: version {new[1:]!r} and the stored {stored[1:]!r} are of "
            "different kinds and cannot be ordered"
        )
    return new < stored


def _number_text(value: float | Decimal) -> str:
    """Sign, exponent and digits, so that text order is numeric order."""
    number = Decimal(value) if isinstance(value, int) else Decimal(str(value))
    if not number.is_finite():
        raise VersionError(f"a version number must be finite, not {value!r}")
    if number == 0:
        return "1"
    sign, digits, _ = number.normalize().as_tuple()
    exponent = number.adjusted() + _EXP
    mantissa = "".join(str(d) for d in digits)
    if not sign:
        return f"2{exponent:06d}{mantissa}"
    # Negative: a larger exponent or digit is a smaller number; "~" sorts after
    # every digit, so a longer mantissa (further from zero) sorts first.
    flipped = "".join(str(9 - int(d)) for d in mantissa)
    return f"0{2 * _EXP - exponent:06d}{flipped}~"


__all__ = [
    "AGGREGATE_COLUMNS",
    "KEY",
    "RECORDED",
    "ROOT",
    "ROOT_KEY",
    "SUPPORT_COLUMNS",
    "WRITER",
    "AlternativeWriterError",
    "Part",
    "Support",
    "VersionError",
    "support_doc",
    "typed_zones",
    "version_kind",
    "version_older",
    "version_text",
    "zone_texts",
]
