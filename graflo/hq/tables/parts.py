"""Write and remove the parts of a maintained manifest in a graph-tables run.

A part is one writer's share of one root (:class:`~graflo.architecture.graph_types.part.PartWrite`).
Writing it replaces what the writer last wrote for the root: the members and
member edges its stored part names are deleted by key, then the root's
identity and the writer's group, the new members, member edges and the key-only
vertices they reach are staged, with the part's row. A tombstone deletes the
members and member edges (an edge root's, the edge), clears the group, and
drops the part row; a root left with no part is deleted once no edge touches
it, and keeps its key otherwise.

Within a batch the later record of a root wins, or the higher version where
the resource names one. A write older than the stored part is skipped, and so
is one whose hash equals the stored part's (only a newer version is recorded).
The root's zones are the union of its writers' zones. One writer's records of
one root under different zones in one run are refused.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel

from graflo.architecture.evolution.aspects.access.plan import ACCESS_ZONES
from graflo.architecture.graph_types import EdgeId, GraphContainer
from graflo.architecture.graph_types.identifiers import (
    deserialize_edge_key,
    serialize_edge_key,
)
from graflo.architecture.graph_types.part import PartWrite
from graflo.architecture.pipeline.runtime.tombstone import Tombstone
from graflo.architecture.tables.aggregates import Part, version_older
from graflo.architecture.tables.layout import edge_table_name
from graflo.hq.bulk.stage import key_values
from graflo.hq.sync.hash import sync_hash
from graflo.util.typed_values import IdentityKeyError

if TYPE_CHECKING:
    from graflo.hq.tables.writer import VersionWriter

logger = logging.getLogger(__name__)


class MixedZonesError(ValueError):
    """One writer's records of one root carry different zones in one run."""


class PartsReport(BaseModel):
    """What a write of parts did, per root table (a root type, or an edge root's table)."""

    written: dict[str, int] = {}
    unchanged: dict[str, int] = {}
    older: dict[str, int] = {}
    removed: dict[str, int] = {}

    def count(self, what: str, root: str) -> None:
        held: dict[str, int] = getattr(self, what)
        held[root] = held.get(root, 0) + 1

    def add(self, other: PartsReport) -> None:
        for what in ("written", "unchanged", "older", "removed"):
            for root, n in getattr(other, what).items():
                held: dict[str, int] = getattr(self, what)
                held[root] = held.get(root, 0) + n


def part_hash(part: PartWrite) -> str:
    """The digest of what *part* writes: its root's group, members and member edges."""
    if part.is_edge:
        root = part.root
        assert isinstance(root, tuple)
        row = part.doc
        assert isinstance(row, tuple)
        return sync_hash(
            _props(row), [{"edge": list(root), "source": row[0], "target": row[1]}]
        )
    assert isinstance(part.doc, dict)
    edges = [
        {"edge": list(edge_id), "source": r[0], "target": r[1], "doc": _props(r)}
        for edge_id, rows in part.edges.items()
        for r in rows
    ]
    members = [
        {"type": name, "doc": doc}
        for name, docs in part.members.items()
        for doc in docs
    ]
    return sync_hash(part.doc, edges, children=members)


def part_zones(part: PartWrite) -> tuple[str, ...]:
    """The zones *part*'s root (or edge) is stamped with."""
    doc = _props(part.doc) if isinstance(part.doc, tuple) else part.doc
    return tuple(sorted(set(doc.get(ACCESS_ZONES) or ())))


class _Item:
    """One write or removal of one part, in batch order."""

    __slots__ = ("key", "part", "record", "root", "table", "tombstone", "version")

    def __init__(
        self,
        root: str | EdgeId,
        key: str,
        record: int,
        version: str | None,
        *,
        part: PartWrite | None = None,
        tombstone: bool = False,
    ) -> None:
        self.root = root
        self.table = root if isinstance(root, str) else edge_table_name(root)
        self.key = key
        self.record = record
        self.version = version
        self.part = part
        self.tombstone = tombstone


def apply_parts(
    run: VersionWriter,
    writer: str,
    groups: Mapping[str, Sequence[str]],
    writes: Sequence[PartWrite],
    tombstones: Sequence[Tombstone] = (),
) -> PartsReport:
    """Write *writes* and remove what *tombstones* name, as one group of the run.

    Args:
        run: An open run of a graph-tables store.
        writer: The resource (or container writer) the parts belong to.
        groups: The writer's property group of each vertex root type it defines.
        writes: The parts of a batch's records, stamped.
        tombstones: The batch's tombstones.

    Raises:
        MixedZonesError: One root's records carry different zones in the run.
        VersionError: Two versions of one root are of different kinds.
    """
    report = PartsReport()
    with run.group():
        items = _items(run, writes, tombstones)
        winners = _latest(items, report, writer)
        by_table: dict[str, list[_Item]] = {}
        for item in winners:
            by_table.setdefault(item.table, []).append(item)
        orphans: dict[str, set[str]] = {}
        for table, held in by_table.items():
            stored = run.parts(table, {item.key for item in held})
            staged = run.staged_parts(table)
            for item in held:
                _apply(run, writer, groups, item, stored, staged, report, orphans)
        _collect_orphans(run, orphans)
    return report


def _items(
    run: VersionWriter, writes: Sequence[PartWrite], tombstones: Sequence[Tombstone]
) -> list[_Item]:
    items: list[_Item] = []
    for part in writes:
        key = _root_key(run, part.root, part.doc)
        if key is not None:
            items.append(_Item(part.root, key, part.record, part.version, part=part))
    for tombstone in tombstones:
        for root, doc in tombstone.vertices.items():
            key = _root_key(run, root, doc)
            if key is not None:
                items.append(
                    _Item(
                        root, key, tombstone.record, tombstone.version, tombstone=True
                    )
                )
        for edge_id, edge in tombstone.edges.items():
            key = _root_key(run, edge_id, edge)
            if key is not None:
                items.append(
                    _Item(
                        edge_id,
                        key,
                        tombstone.record,
                        tombstone.version,
                        tombstone=True,
                    )
                )
    items.sort(key=lambda item: item.record)
    return items


def _root_key(run: VersionWriter, root: str | EdgeId, doc: Any) -> str | None:
    try:
        if isinstance(root, str):
            return run.vertex_key(root, doc)
        return run.edge_key(root, doc)
    except (ValueError, IdentityKeyError) as exc:
        logger.warning("A part of %s has no key it can be stored by: %s", root, exc)
        return None


def _latest(items: list[_Item], report: PartsReport, writer: str) -> list[_Item]:
    """The item of each root that wins in the batch: the later, unless it is older.

    Raises:
        MixedZonesError: Two writes of one root carry different zones.
    """
    winners: dict[tuple[str, str], _Item] = {}
    for item in items:
        address = (item.table, item.key)
        held = winners.get(address)
        if held is not None:
            if (
                held.part is not None
                and item.part is not None
                and part_zones(held.part) != part_zones(item.part)
            ):
                raise _mixed(writer, item.table, item.key)
            if (
                item.version is not None
                and held.version is not None
                and version_older(item.version, held.version, what=_what(item))
            ):
                report.count("older", item.table)
                continue
        winners[address] = item
    return list(winners.values())


def _apply(
    run: VersionWriter,
    writer: str,
    groups: Mapping[str, Sequence[str]],
    item: _Item,
    stored: Mapping[tuple[str, str], Part],
    staged: Mapping[tuple[str, str], Part | None],
    report: PartsReport,
    orphans: dict[str, set[str]],
) -> None:
    held = stored.get((item.key, writer))
    if (
        held is not None
        and item.version is not None
        and held.version is not None
        and version_older(item.version, held.version, what=_what(item))
    ):
        report.count("older", item.table)
        return
    others = [
        part for (key, w), part in stored.items() if key == item.key and w != writer
    ]
    if item.tombstone:
        if held is None:
            return
        _unwrite(run, held)
        if not isinstance(item.root, str):
            run.delete_edge_keys(item.root, [item.key])
        else:
            _stage_cleared(run, item.root, item.key, groups.get(item.root, ()), others)
            if not others:
                orphans.setdefault(item.root, set()).add(item.key)
        run.delete_parts(item.table, [(item.key, writer)])
        report.count("removed", item.table)
        return
    part = item.part
    assert part is not None
    zones = part_zones(part)
    earlier = staged.get((item.key, writer))
    if earlier is not None and earlier.zones != zones:
        raise _mixed(writer, item.table, item.key)
    digest = part_hash(part)
    if held is not None and held.hash == digest:
        if held.version != item.version:
            run.stage_parts(
                item.table,
                [
                    Part(
                        item.key,
                        writer,
                        digest,
                        version=item.version,
                        zones=zones,
                        members=held.members,
                        member_edges=held.member_edges,
                    )
                ],
            )
        report.count("unchanged", item.table)
        return
    if held is not None:
        _unwrite(run, held)
    members, member_edges = _write(run, part, others)
    run.stage_parts(
        item.table,
        [
            Part(
                item.key,
                writer,
                digest,
                version=item.version,
                zones=zones,
                members=members,
                member_edges=member_edges,
            )
        ],
    )
    report.count("written", item.table)


def _unwrite(run: VersionWriter, held: Part) -> None:
    """Delete the members and member edges a stored part names."""
    by_type: dict[str, list[str]] = {}
    for name, key in held.members:
        by_type.setdefault(name, []).append(key)
    for name, keys in by_type.items():
        run.delete_vertex_keys(name, keys)
    by_edge: dict[str, list[str]] = {}
    for edge, key in held.member_edges:
        by_edge.setdefault(edge, []).append(key)
    for edge, keys in by_edge.items():
        run.delete_edge_keys(_edge_id(edge), keys)


def _write(
    run: VersionWriter, part: PartWrite, others: Sequence[Part]
) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    """Stage *part*; the keys of the members and member edges it wrote."""
    if part.is_edge:
        root = part.root
        assert isinstance(root, tuple)
        row = part.doc
        assert isinstance(row, tuple)
        run.delete_edge_keys(root, [run.edge_key(root, row)])
        run.stage(GraphContainer(edges={root: [row]}), unioned={root: ()})
        _stage_references(run, part.references)
        return [], []
    root = part.root
    assert isinstance(root, str) and isinstance(part.doc, dict)
    doc = dict(part.doc)
    if _has_zones(run, root):
        doc[ACCESS_ZONES] = _label(part_zones(part), others)
    gc = GraphContainer(
        vertices={root: [doc], **{m: list(docs) for m, docs in part.members.items()}},
        edges={edge_id: list(rows) for edge_id, rows in part.edges.items()},
    )
    unioned: dict[str | EdgeId, tuple[str, ...]] = {name: () for name in gc.vertices}
    unioned.update({edge_id: () for edge_id in gc.edges})
    _stage_references(run, part.references)
    run.stage(gc, unioned=unioned)
    members = sorted(
        {
            (name, key)
            for name, docs in part.members.items()
            for d in docs
            if (key := _key_or_none(run.vertex_key, name, d)) is not None
        }
    )
    member_edges = sorted(
        {
            (serialize_edge_key(edge_id), key)
            for edge_id, rows in part.edges.items()
            for r in rows
            if (key := _key_or_none(run.edge_key, edge_id, r)) is not None
        }
    )
    return members, member_edges


def _stage_cleared(
    run: VersionWriter,
    root: str,
    key: str,
    group: Sequence[str],
    others: Sequence[Part],
) -> None:
    """Stage *root* at *key* with *group* cleared and the other writers' zones."""
    identity = run.schema.core_schema.vertex_config.identity_properties(root)
    doc: dict[str, Any] = dict(zip(identity, key_values(key), strict=True))
    doc.update({field: None for field in group})
    if _has_zones(run, root):
        doc[ACCESS_ZONES] = _label((), others) or None
    run.stage(GraphContainer(vertices={root: [doc]}), unioned={root: ()})


def _stage_references(
    run: VersionWriter, references: Mapping[str, Sequence[dict[str, Any]]]
) -> None:
    if references:
        run.stage(
            GraphContainer(
                vertices={name: list(docs) for name, docs in references.items()}
            )
        )


def _collect_orphans(run: VersionWriter, orphans: Mapping[str, set[str]]) -> None:
    """Delete each root of *orphans* (type -> keys) that no edge touches."""
    if not orphans:
        return
    view = run.view()
    for root, keys in orphans.items():
        touched: set[str] = set()
        for edge_id in view.edge_ids():
            for end, wanted in ((0, edge_id[0]), (1, edge_id[1])):
                if wanted != root:
                    continue
                records = (
                    view.edge_records(edge_id, sources=keys)
                    if end == 0
                    else view.edge_records(edge_id, targets=keys)
                )
                for record in records:
                    key = _key_or_none(run.vertex_key, root, record[end])
                    if key is not None:
                        touched.add(key)
        run.delete_vertex_keys(root, sorted(keys - touched))


def _label(zones: Iterable[str], others: Sequence[Part]) -> list[str]:
    return sorted(set(zones).union(*(set(p.zones) for p in others)))


def _has_zones(run: VersionWriter, root: str) -> bool:
    return any(
        f.name == ACCESS_ZONES
        for f in run.schema.core_schema.vertex_config.properties(root)
    )


def _key_or_none(fn: Any, name: Any, doc: Any) -> str | None:
    try:
        return fn(name, doc)
    except (ValueError, IdentityKeyError):
        return None


def _props(row: Sequence[Any]) -> dict[str, Any]:
    return dict(row[2]) if len(row) > 2 and row[2] else {}


def _edge_id(text: str) -> EdgeId:
    return deserialize_edge_key(text)


def _what(item: _Item) -> str:
    return f"{item.table} {item.key}"


def _mixed(writer: str, table: str, key: str) -> MixedZonesError:
    return MixedZonesError(
        f"{writer!r} writes {table} {key} under different zones in one run; one "
        "writer's records of one root carry one stamp"
    )


__all__ = [
    "MixedZonesError",
    "PartsReport",
    "apply_parts",
    "part_hash",
    "part_zones",
]
