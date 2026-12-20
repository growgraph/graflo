"""Write and remove the parts of a maintained manifest in a graph-tables run.

A part is one writer's share of one root (:class:`~graflo.architecture.graph_types.part.PartWrite`).
Writing it replaces what the writer last wrote for the root: the members and
member edges its stored part names are deleted by key, then the root's
identity and the writer's group, the new members, member edges and the key-only
vertices they reach are staged, with the part's row. A tombstone deletes the
members and member edges (an edge root's, the edge), clears the group, and
drops the part row; a root left with no part is deleted once no edge touches
it, and keeps its key otherwise. So is every other vertex at an end of an edge
a write or tombstone deletes: one that holds no part and that no edge touches
goes, so a vertex a record no longer names is not left behind. Where the writer's records are edges beside a
vertex root (a link table), a tombstone removes the edge, and the writer's part
of a root goes once none of the writer's edge roots touches it.

Within a batch the later record of a root wins, or the higher version where
the resource names one. A write older than the stored part is skipped, and so
is one whose hash equals the stored part's (only a newer version is recorded).
The root's zones are the union of its writers' zones. One writer's records of
one root under different zones in one run are refused. A vertex that holds no
part takes the union of the zones of the edges touching it, recomputed after
each batch for the ends of the edges it wrote or deleted; a reference is never
stamped.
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
from graflo.hq.db_writer import apply_stamp, check_stamp
from graflo.hq.sync.hash import sync_hash
from graflo.util.typed_values import IdentityKeyError, edge_ends

if TYPE_CHECKING:
    from graflo.architecture.contract.ingestion.aggregate import ResourceAggregate
    from graflo.architecture.schema import Schema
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


def stamp_part(
    part: PartWrite, schema: Schema, stamp: Mapping[str, Any] | None
) -> None:
    """Stamp *part*'s root, members and edges, in place.

    Its references are left unstamped: a vertex that holds no part takes its
    zones from the edges touching it (:func:`zone_labels`).

    Raises:
        ValueError: The stamp does not set a reserved property the part needs.
    """
    gc = GraphContainer()
    if part.is_edge:
        assert isinstance(part.root, tuple) and isinstance(part.doc, tuple)
        gc.edges[part.root] = [part.doc]
    else:
        assert isinstance(part.root, str) and isinstance(part.doc, dict)
        gc.vertices[part.root] = [part.doc]
        gc.vertices.update(part.members)
        gc.edges.update(part.edges)
    check_stamp(gc, schema, stamp)
    apply_stamp(gc, schema, stamp)
    if part.is_edge:
        assert isinstance(part.root, tuple)
        part.doc = gc.edges[part.root][0]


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

    __slots__ = (
        "edge",
        "key",
        "part",
        "record",
        "root",
        "table",
        "tombstone",
        "version",
    )

    def __init__(
        self,
        root: str | EdgeId,
        key: str,
        record: int,
        version: str | None,
        *,
        part: PartWrite | None = None,
        tombstone: bool = False,
        edge: Sequence[Any] | None = None,
    ) -> None:
        self.root = root
        self.table = root if isinstance(root, str) else edge_table_name(root)
        self.key = key
        self.record = record
        self.version = version
        self.part = part
        self.tombstone = tombstone
        self.edge = edge


def apply_parts(
    run: VersionWriter,
    writer: str,
    aggregate: ResourceAggregate,
    writes: Sequence[PartWrite],
    tombstones: Sequence[Tombstone] = (),
) -> PartsReport:
    """Write *writes* and remove what *tombstones* name, as one group of the run.

    Args:
        run: An open run of a graph-tables store.
        writer: The resource (or container writer) the parts belong to.
        aggregate: The writer's aggregate block: its roots, property groups and
            edge roots.
        writes: The parts of a batch's records, stamped.
        tombstones: The batch's tombstones.

    Raises:
        MixedZonesError: One root's records carry different zones in the run.
        VersionError: Two versions of one root are of different kinds.
    """
    groups = {root.type: tuple(root.properties) for root in aggregate.vertex_roots}
    report = PartsReport()
    with run.group():
        items = _items(run, writes, tombstones)
        winners = _latest(items, report, writer)
        by_table: dict[str, list[_Item]] = {}
        for item in winners:
            by_table.setdefault(item.table, []).append(item)
        orphans: dict[str, set[str]] = {}
        released: dict[str, set[str]] = {}
        loose: dict[str, set[str]] = {}
        written: dict[str, set[str]] = {}
        for table, held in by_table.items():
            stored = run.parts(table, {item.key for item in held})
            staged = run.staged_parts(table)
            for item in held:
                if _apply(
                    run,
                    writer,
                    groups,
                    item,
                    stored,
                    staged,
                    report,
                    orphans,
                    loose,
                    written,
                ):
                    _ends(run, groups, item, released)
        if released:
            _release(run, writer, groups, aggregate, released, report, orphans, loose)
        _add_partless(run, loose, orphans)
        _collect_orphans(run, orphans)
        labels = zone_labels(run, _merged(loose, written, orphans))
        if labels.vertices:
            run.stage(labels, unioned={name: () for name in labels.vertices})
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
                        edge=edge,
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
    loose: dict[str, set[str]],
    written: dict[str, set[str]],
) -> bool:
    """Write, skip or remove *item*'s part; whether it is a tombstone not older than the part.

    Such a tombstone releases its edge's ends even when no part was held: the
    edge it removes may have been written earlier in the batch. The ends of
    the edges it deletes are added to *loose*, those of the edges it writes to
    *written*.
    """
    held = stored.get((item.key, writer))
    if (
        held is not None
        and item.version is not None
        and held.version is not None
        and version_older(item.version, held.version, what=_what(item))
    ):
        report.count("older", item.table)
        return False
    others = [
        part for (key, w), part in stored.items() if key == item.key and w != writer
    ]
    if item.tombstone:
        if held is None:
            return True
        if isinstance(item.root, str):
            _remove(
                run, writer, groups, item.root, item.key, held, others, orphans, loose
            )
        else:
            _unwrite(run, held, loose)
            run.delete_edge_keys(item.root, [item.key])
            _add_ends(loose, item.root, item.key)
            run.delete_parts(item.table, [(item.key, writer)])
        report.count("removed", item.table)
        return True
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
        return False
    if held is not None:
        _unwrite(run, held, loose)
    members, member_edges = _write(run, part, others, written)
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
    return False


def _remove(
    run: VersionWriter,
    writer: str,
    groups: Mapping[str, Sequence[str]],
    root: str,
    key: str,
    held: Part,
    others: Sequence[Part],
    orphans: dict[str, set[str]],
    loose: dict[str, set[str]],
) -> None:
    """Remove *writer*'s part *held* of the vertex *root* at *key*."""
    _unwrite(run, held, loose)
    _stage_cleared(run, root, key, groups.get(root, ()), others)
    if not others:
        orphans.setdefault(root, set()).add(key)
    run.delete_parts(root, [(key, writer)])


def _ends(
    run: VersionWriter,
    groups: Mapping[str, Sequence[str]],
    item: _Item,
    released: dict[str, set[str]],
) -> None:
    """Note the ends of a removed edge root that are vertex roots of its writer."""
    if item.edge is None or isinstance(item.root, str):
        return
    for end, vertex in ((item.edge[0], item.root[0]), (item.edge[1], item.root[1])):
        if vertex in groups and (key := _key_or_none(run.vertex_key, vertex, end)):
            released.setdefault(vertex, set()).add(key)


def _release(
    run: VersionWriter,
    writer: str,
    groups: Mapping[str, Sequence[str]],
    aggregate: ResourceAggregate,
    released: Mapping[str, set[str]],
    report: PartsReport,
    orphans: dict[str, set[str]],
    loose: dict[str, set[str]],
) -> None:
    """Remove *writer*'s part of each root in *released* that none of its edge roots touches."""
    edge_roots = [root.edge_id for root in aggregate.edge_roots]
    view = run.view()
    for root, keys in released.items():
        touched = _touched(run, view, root, keys, edge_roots)
        untouched = keys - touched
        if not untouched:
            continue
        stored = run.parts(root, untouched)
        for key in sorted(untouched):
            held = stored.get((key, writer))
            if held is None:
                continue
            others = [p for (k, w), p in stored.items() if k == key and w != writer]
            _remove(run, writer, groups, root, key, held, others, orphans, loose)
            report.count("removed", root)


def _touched(
    run: VersionWriter,
    view: Any,
    root: str,
    keys: set[str],
    edge_ids: Iterable[EdgeId],
) -> set[str]:
    """The keys of *keys* (vertices of *root*) that an edge of *edge_ids* touches."""
    touched: set[str] = set()
    for edge_id in edge_ids:
        for end in (0, 1):
            if edge_id[end] != root:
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
    return touched


def _unwrite(run: VersionWriter, held: Part, loose: dict[str, set[str]]) -> None:
    """Delete the members and member edges a stored part names; their ends join *loose*."""
    by_type: dict[str, list[str]] = {}
    for name, key in held.members:
        by_type.setdefault(name, []).append(key)
    for name, keys in by_type.items():
        run.delete_vertex_keys(name, keys)
    by_edge: dict[str, list[str]] = {}
    for edge, key in held.member_edges:
        by_edge.setdefault(edge, []).append(key)
    for edge, keys in by_edge.items():
        edge_id = _edge_id(edge)
        run.delete_edge_keys(edge_id, keys)
        for key in keys:
            _add_ends(loose, edge_id, key)


def _add_ends(loose: dict[str, set[str]], edge_id: EdgeId, key: str) -> None:
    """Add the ends of the edge of *edge_id* at *key* to *loose*."""
    for vertex, end in zip(edge_id[:2], edge_ends(key), strict=True):
        loose.setdefault(vertex, set()).add(end)


def _add_partless(
    run: VersionWriter, loose: Mapping[str, set[str]], orphans: dict[str, set[str]]
) -> None:
    """Add to *orphans* each vertex of *loose* that holds no part.

    A member goes with its root's part, and a derived vertex is reconcile's,
    so neither is collected here.
    """
    vc = run.schema.core_schema.vertex_config
    for vertex, keys in loose.items():
        if vertex not in vc.vertex_set or vc[vertex].member_of or vc[vertex].derived:
            continue
        held = {key for key, _ in run.parts(vertex, keys)}
        if partless := keys - held:
            orphans.setdefault(vertex, set()).update(partless)


def zone_labels(run: VersionWriter, vertices: Mapping[str, set[str]]) -> GraphContainer:
    """The zones of each vertex of *vertices* (type -> keys) that holds no part.

    Each is the union of the zones of the edges touching it, null when none
    carries one; a vertex no edge touches is left out, and so are members
    (their root's part stamps them), derived vertices, and types without
    zones. Returned as documents of the identity and the zones, to stage.
    """
    vc = run.schema.core_schema.vertex_config
    out = GraphContainer()
    view = None
    for vertex, keys in vertices.items():
        if (
            not keys
            or vertex not in vc.vertex_set
            or vc[vertex].member_of
            or vc[vertex].derived
            or not _has_zones(run, vertex)
        ):
            continue
        held = {key for key, _ in run.parts(vertex, keys)}
        partless = keys - held
        if not partless:
            continue
        view = view or run.view()
        zones = _edge_zones(run, view, vertex, partless)
        identity = vc.identity_properties(vertex)
        out.vertices[vertex] = [
            {
                **dict(zip(identity, key_values(key), strict=True)),
                ACCESS_ZONES: sorted(label) or None,
            }
            for key, label in sorted(zones.items())
        ]
    return out


def _edge_zones(
    run: VersionWriter, view: Any, vertex: str, keys: set[str]
) -> dict[str, set[str]]:
    """The zones of the edges touching each of *keys* (vertices of *vertex*), by key."""
    zones: dict[str, set[str]] = {}
    for edge_id in view.edge_ids():
        for end in (0, 1):
            if edge_id[end] != vertex:
                continue
            records = (
                view.edge_records(edge_id, sources=keys)
                if end == 0
                else view.edge_records(edge_id, targets=keys)
            )
            for record in records:
                key = _key_or_none(run.vertex_key, vertex, record[end])
                if key is not None:
                    label = zones.setdefault(key, set())
                    label.update(record[2].get(ACCESS_ZONES) or ())
    return zones


def _merged(*sets: Mapping[str, set[str]]) -> dict[str, set[str]]:
    out: dict[str, set[str]] = {}
    for by_type in sets:
        for vertex, keys in by_type.items():
            out.setdefault(vertex, set()).update(keys)
    return out


def _write(
    run: VersionWriter,
    part: PartWrite,
    others: Sequence[Part],
    written: dict[str, set[str]],
) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    """Stage *part*; the keys of the members and member edges it wrote.

    The ends of the edges it writes are added to *written*.
    """
    if part.is_edge:
        root = part.root
        assert isinstance(root, tuple)
        row = part.doc
        assert isinstance(row, tuple)
        key = run.edge_key(root, row)
        run.delete_edge_keys(root, [key])
        _add_ends(written, root, key)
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
    for edge, key in member_edges:
        _add_ends(written, _edge_id(edge), key)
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
        touched = _touched(run, view, root, keys, view.edge_ids())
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
