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

A root holds the part of one alternative writer of its type at most: a write of
a root another one holds is refused.

Within a batch the later record of a root wins, or the higher version where
the resource names one. A write older than the stored part is skipped, and so
is one whose hash equals the stored part's (only a newer version is recorded).
A part's zones are its record's, replaced with it, and the root's zones are
the union of its writers' zones. A vertex that holds no part takes the union of
the zones of the edges touching it, recomputed after each batch for the ends of
the edges it wrote or deleted; a reference is never stamped.

The elements of derived types a record cast ride with its part as supports, in
a support table per derived type: written with the part, deleted when the part
is replaced or removed, and read by reconcile, the only writer of derived facts
(:func:`apply_derived`). A derived vertex it writes holds one part, of the
writer :data:`DERIVED_WRITER`; one that only edges name holds none, and is a
reference like any other.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any

import suthing
from pydantic import BaseModel

from graflo.architecture.contract.ingestion.aggregate import alternative_writers
from graflo.architecture.evolution.aspects.access.plan import ACCESS_ZONES
from graflo.architecture.graph_types import EdgeId, GraphContainer
from graflo.architecture.graph_types.identifiers import (
    deserialize_edge_key,
    serialize_edge_key,
)
from graflo.architecture.graph_types.part import PartWrite
from graflo.architecture.pipeline.runtime.tombstone import Tombstone
from graflo.architecture.schema.vertex import PropertyType
from graflo.architecture.tables.aggregates import (
    AlternativeWriterError,
    Part,
    Support,
    support_doc,
    version_older,
    zone_texts,
)
from graflo.architecture.tables.layout import edge_table_name
from graflo.hq.bulk.stage import key_values
from graflo.hq.db_writer import apply_stamp, check_stamp
from graflo.util.typed_values import IdentityKeyError, edge_ends, encode

if TYPE_CHECKING:
    from graflo.architecture.contract.ingestion.aggregate import ResourceAggregate
    from graflo.architecture.schema import Schema
    from graflo.architecture.schema.vertex import VertexConfig
    from graflo.hq.tables.writer import VersionWriter

logger = logging.getLogger(__name__)

#: The writer of the part a derived vertex holds once reconcile wrote it. No
#: resource or container writer holds a part of a derived type.
DERIVED_WRITER = "reconcile"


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
    """The digest of what *part* writes: its root's group, members, member edges and supports."""
    supports = [
        {
            "support": [*name] if isinstance(name, tuple) else name,
            "doc": _value(name, d),
        }
        for name, items in part.supports.items()
        for d in items
    ]
    if part.is_edge:
        root = part.root
        assert isinstance(root, tuple)
        row = part.doc
        assert isinstance(row, tuple)
        return _digest(
            _props(row),
            [{"edge": list(root), "source": row[0], "target": row[1]}],
            children=supports,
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
    return _digest(part.doc, edges, children=[*members, *supports])


def _digest(
    doc: Mapping[str, Any],
    edges: Iterable[Mapping[str, Any]],
    children: Iterable[Mapping[str, Any]] = (),
) -> str:
    """The digest of a root's document, its *edges* and its *children*, in any order.

    Stores keep it, so its bytes never change: a part without children hashes
    as ``[vertex, edges]``.
    """
    vertex = encode(dict(doc))
    entries = sorted(
        json.dumps(encode(dict(e)), sort_keys=True, separators=(",", ":"))
        for e in edges
    )
    kids = sorted(
        json.dumps(encode(dict(c)), sort_keys=True, separators=(",", ":"))
        for c in children
    )
    return suthing.stable_hash([vertex, entries, kids] if kids else [vertex, entries])


def part_supports(
    run: VersionWriter, writer: str, table: str, root_key: str, part: PartWrite
) -> dict[str, list[Support]]:
    """The supports *part* (of *writer*, at *root_key* of *table*) holds, by support table.

    One per element key: a vertex's documents merge, an edge's later row wins.
    An element without a key is skipped, as a member is.
    """
    zones = part_zones(part)
    found: dict[str, dict[str, Any]] = {}
    for name, items in part.supports.items():
        if isinstance(name, tuple):
            held = found.setdefault(edge_table_name(name), {})
            for row in items:
                if (key := _key_or_none(run.edge_key, name, row)) is not None:
                    held[key] = _value(name, row)
        else:
            held = found.setdefault(name, {})
            many = [
                p.name
                for p in run.schema.core_schema.vertex_config.properties(name)
                if p.merge == "union"
            ]
            for doc in items:
                if (key := _key_or_none(run.vertex_key, name, doc)) is not None:
                    before = held.get(key, {})
                    held[key] = {**before, **doc}
                    for field in many:
                        if before.get(field) and doc.get(field):
                            joined = [*before[field], *doc[field]]
                            held[key][field] = [
                                v for i, v in enumerate(joined) if v not in joined[:i]
                            ]
    return {
        support_table: [
            Support(key, writer, table, root_key, support_doc(value), zones=zones)
            for key, value in sorted(by_key.items())
        ]
        for support_table, by_key in sorted(found.items())
        if by_key
    }


def _value(name: str | EdgeId, item: Any) -> Any:
    """A support's element: a vertex document, or an edge's ``[source, target, properties]``."""
    return [item[0], item[1], _props(item)] if isinstance(name, tuple) else item


def part_zones(part: PartWrite) -> tuple[str, ...]:
    """The zones *part*'s root (or edge) is stamped with, as a part keeps them."""
    doc = _props(part.doc) if isinstance(part.doc, tuple) else part.doc
    return zone_texts(doc.get(ACCESS_ZONES) or ())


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
    aggregates: Mapping[str, ResourceAggregate],
    writes: Sequence[PartWrite],
    tombstones: Sequence[Tombstone] = (),
) -> PartsReport:
    """Write *writes* and remove what *tombstones* name, as one group of the run.

    Args:
        run: An open run of a graph-tables store.
        writer: The resource (or container writer) the parts belong to.
        aggregates: Every writer's aggregate block by name, *writer*'s with its
            roots, property groups and edge roots.
        writes: The parts of a batch's records, stamped.
        tombstones: The batch's tombstones.

    Raises:
        VersionError: Two versions of one root are of different kinds.
        AlternativeWriterError: A write of a root that holds the part of another
            alternative writer of its type.
    """
    aggregate = aggregates[writer]
    rivals = {
        root: writers - {writer}
        for root, writers in alternative_writers(aggregates).items()
        if writer in writers
    }
    groups = {root.type: tuple(root.properties) for root in aggregate.vertex_roots}
    report = PartsReport()
    with run.group():
        items = _items(run, writes, tombstones)
        winners = _latest(items, report)
        by_table: dict[str, list[_Item]] = {}
        for item in winners:
            by_table.setdefault(item.table, []).append(item)
        orphans: dict[str, set[str]] = {}
        released: dict[str, set[str]] = {}
        loose: dict[str, set[str]] = {}
        written: dict[str, set[str]] = {}
        for table, held in by_table.items():
            stored = _by_key(run.parts(table, {item.key for item in held}))
            for item in held:
                if _apply(
                    run,
                    writer,
                    groups,
                    rivals.get(table, frozenset()),
                    item,
                    stored.get(item.key, {}),
                    report,
                    orphans,
                    loose,
                    written,
                ):
                    _ends(run, groups, item, released)
        edges = _Edges(run)
        if released:
            _release(
                run, writer, groups, aggregate, released, report, orphans, loose, edges
            )
        _add_partless(run, loose, orphans)
        _collect_orphans(run, orphans, edges)
        labels = zone_labels(run, _merged(loose, written, orphans), edges)
        if labels.vertices:
            run.stage(labels, unioned={name: () for name in labels.vertices})
    return report


class _Edges:
    """The run's edges as one view shows them, less the edges deleted since it was built.

    The view is built on first use, so a call that needs none builds none, and
    once per call: the deletes staged after it are filtered out instead of
    folding the run again.
    """

    __slots__ = ("_gone", "_run", "_view")

    def __init__(self, run: VersionWriter) -> None:
        self._run = run
        self._view: Any = None
        self._gone: dict[EdgeId, set[str]] = {}

    def _built(self) -> Any:
        if self._view is None:
            self._view = self._run.view()
        return self._view

    def edge_ids(self) -> list[EdgeId]:
        return list(self._built().edge_ids())

    def edge_ends(
        self, edge_id: EdgeId, end: int, addresses: Collection[str], *, zones: bool
    ) -> Iterator[tuple[str, str, list[str] | None]]:
        gone = self._gone.get(edge_id, set())
        for found in self._built().edge_ends(edge_id, end, addresses, zones=zones):
            if found[0] not in gone:
                yield found

    def deleted(self, edge_id: EdgeId, keys: Iterable[str]) -> None:
        """Note the edges of *edge_id* at *keys* as deleted; before the view, it holds them."""
        if self._view is not None:
            self._gone.setdefault(edge_id, set()).update(keys)


def _by_key(parts: Mapping[tuple[str, str], Part]) -> dict[str, dict[str, Part]]:
    """*parts* (by ``(root key, writer)``) by root key, then writer."""
    out: dict[str, dict[str, Part]] = {}
    for (key, writer), part in parts.items():
        out.setdefault(key, {})[writer] = part
    return out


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


def _latest(items: list[_Item], report: PartsReport) -> list[_Item]:
    """The item of each root that wins in the batch: the later, unless it is older."""
    winners: dict[tuple[str, str], _Item] = {}
    for item in items:
        address = (item.table, item.key)
        held = winners.get(address)
        if (
            held is not None
            and item.version is not None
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
    rivals: frozenset[str],
    item: _Item,
    stored: Mapping[str, Part],
    report: PartsReport,
    orphans: dict[str, set[str]],
    loose: dict[str, set[str]],
    written: dict[str, set[str]],
) -> bool:
    """Write, skip or remove *item*'s part; whether it is a tombstone not older than the part.

    *stored* holds the parts of the item's root key, by writer; a write is
    refused when one of them is of *rivals*, the other alternative writers. Such a
    tombstone releases its edge's ends even when no part was held: the edge it
    removes may have been written earlier in the batch. The ends of the edges
    it deletes are added to *loose*, those of the edges it writes to *written*.
    """
    held = stored.get(writer)
    if (
        held is not None
        and item.version is not None
        and held.version is not None
        and version_older(item.version, held.version, what=_what(item))
    ):
        report.count("older", item.table)
        return False
    others = [part for w, part in stored.items() if w != writer]
    if item.tombstone:
        if held is None:
            return True
        if isinstance(item.root, str):
            _remove(
                run, writer, groups, item.root, item.key, held, others, orphans, loose
            )
        else:
            _unwrite(run, item.table, held, loose)
            run.delete_edge_keys(item.root, [item.key])
            _add_ends(loose, item.root, item.key)
            run.delete_parts(item.table, [(item.key, writer)])
        report.count("removed", item.table)
        return True
    for rival in sorted(rivals & stored.keys()):
        raise AlternativeWriterError(item.table, item.key, rival, writer)
    part = item.part
    assert part is not None
    zones = part_zones(part)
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
                        supports=held.supports,
                    )
                ],
            )
        report.count("unchanged", item.table)
        return False
    if held is not None:
        _unwrite(run, item.table, held, loose)
    members, member_edges = _write(run, part, others, written)
    supports = part_supports(run, writer, item.table, item.key, part)
    for support_table, rows in supports.items():
        run.stage_supports(support_table, rows)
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
                supports=[
                    (support_table, s.key)
                    for support_table, rows in supports.items()
                    for s in rows
                ],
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
    edges: _Edges | None = None,
) -> None:
    """Remove *writer*'s part *held* of the vertex *root* at *key*."""
    _unwrite(run, root, held, loose, edges)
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
    edges: _Edges,
) -> None:
    """Remove *writer*'s part of each root in *released* that none of its edge roots touches."""
    edge_roots = [root.edge_id for root in aggregate.edge_roots]
    for root, keys in released.items():
        touched = _touched(edges, root, keys, edge_roots)
        untouched = keys - touched
        if not untouched:
            continue
        stored = _by_key(run.parts(root, untouched))
        for key in sorted(untouched):
            at_key = stored.get(key, {})
            held = at_key.get(writer)
            if held is None:
                continue
            others = [p for w, p in at_key.items() if w != writer]
            _remove(run, writer, groups, root, key, held, others, orphans, loose, edges)
            report.count("removed", root)


def _touched(
    view: Any,
    root: str,
    keys: set[str],
    edge_ids: Iterable[EdgeId],
) -> set[str]:
    """The keys of *keys* (vertices of *root*) that an edge of *edge_ids* touches."""
    touched: set[str] = set()
    for edge_id in edge_ids:
        for end in (0, 1):
            if edge_id[end] == root:
                touched.update(
                    address
                    for _, address, _ in view.edge_ends(edge_id, end, keys, zones=False)
                )
    return touched


def _unwrite(
    run: VersionWriter,
    table: str,
    held: Part,
    loose: dict[str, set[str]],
    edges: _Edges | None = None,
) -> None:
    """Delete the members, member edges and supports a stored part of *table* names.

    The ends of the member edges join *loose*; a support names no endpoint.
    """
    supports: dict[str, list[tuple[str, str, str, str]]] = {}
    for support_table, key in held.supports:
        supports.setdefault(support_table, []).append(
            (key, held.writer, table, held.key)
        )
    for support_table, addresses in supports.items():
        run.delete_supports(support_table, addresses)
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
        if edges is not None:
            edges.deleted(edge_id, keys)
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

    A member goes with its root's part, so none is collected here.
    """
    vc = run.schema.core_schema.vertex_config
    for vertex, keys in loose.items():
        if vertex not in vc.vertex_set or vc[vertex].member_of:
            continue
        held = {key for key, _ in run.parts(vertex, keys)}
        if partless := keys - held:
            orphans.setdefault(vertex, set()).update(partless)


def zone_labels(
    run: VersionWriter, vertices: Mapping[str, set[str]], edges: Any = None
) -> GraphContainer:
    """The zones of each vertex of *vertices* (type -> keys) that holds no part.

    Each is the union of the zones of the edges touching it, null when none
    carries one; a vertex no edge touches is left out, and so are members
    (their root's part stamps them) and types without zones. Returned as
    documents of the identity and the zones, to stage.
    The edges are read from *edges* (a view), else from a view built once if
    needed.
    """
    vc = run.schema.core_schema.vertex_config
    out = GraphContainer()
    view = edges
    for vertex, keys in vertices.items():
        if (
            not keys
            or vertex not in vc.vertex_set
            or vc[vertex].member_of
            or not _has_zones(run, vertex)
        ):
            continue
        held = {key for key, _ in run.parts(vertex, keys)}
        partless = keys - held
        if not partless:
            continue
        view = view or run.view()
        zones = _edge_zones(view, vertex, partless)
        identity = vc.identity_properties(vertex)
        out.vertices[vertex] = [
            {
                **dict(zip(identity, key_values(key), strict=True)),
                ACCESS_ZONES: sorted(label) or None,
            }
            for key, label in sorted(zones.items())
        ]
    return out


def _edge_zones(view: Any, vertex: str, keys: set[str]) -> dict[str, set[str]]:
    """The zones of the edges touching each of *keys* (vertices of *vertex*), by key."""
    zones: dict[str, set[str]] = {}
    for edge_id in view.edge_ids():
        for end in (0, 1):
            if edge_id[end] == vertex:
                for _, address, label in view.edge_ends(edge_id, end, keys, zones=True):
                    zones.setdefault(address, set()).update(label or ())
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
        doc[ACCESS_ZONES] = _label(run, root, part_zones(part), others)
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


class DerivedWriteError(ValueError):
    """A derived write names a type that is not derived, or writes and removes one vertex."""


def check_derived(
    schema: Schema, container: GraphContainer, removed: GraphContainer
) -> None:
    """Refuse a derived write that names a type not marked ``derived``.

    Raises:
        DerivedWriteError: Naming each such type.
    """
    core = schema.core_schema
    vc = core.vertex_config
    names: list[str | EdgeId] = [
        *container.vertices,
        *container.edges,
        *removed.vertices,
        *removed.edges,
    ]
    others = set()
    for name in names:
        if isinstance(name, tuple):
            edge = core.edge_config.declared(name)
            if edge is None or not edge.derived:
                others.add(str(name))
        elif name not in vc.vertex_set or not vc[name].derived:
            others.add(name)
    if others:
        raise DerivedWriteError(
            f"a derived write writes derived types only; {sorted(others)} are not "
            "derived"
        )


def apply_derived(
    run: VersionWriter, container: GraphContainer, removed: GraphContainer
) -> None:
    """Write *container*'s derived elements and remove *removed*'s, as one group of the run.

    A vertex is written whole: each property it leaves out but its identity,
    reserved and derived ones is cleared; it holds a part until it is removed.
    An edge replaces the edge at its key and names its ends by key only, as a
    reference. A removed edge (``(source, target)`` key documents) takes every
    edge of its id between them; a removed vertex (a key document) loses its
    part and its properties. The vertices left without a part, and the ends of
    the edges written or removed, are then collected and their zones recomputed,
    as a part's are (:func:`apply_parts`).

    Raises:
        DerivedWriteError: A type not marked ``derived``, or one vertex
            written and removed. An edge removed and written is written.
    """
    check_derived(run.schema, container, removed)
    vc = run.schema.core_schema.vertex_config
    loose: dict[str, set[str]] = {}
    written: dict[str, set[str]] = {}
    orphans: dict[str, set[str]] = {}
    with run.group():
        for edge_id, pairs in removed.edges.items():
            run.delete_edges(edge_id, [(row[0], row[1]) for row in pairs])
            for row in pairs:
                for end, vertex in ((row[0], edge_id[0]), (row[1], edge_id[1])):
                    if (key := _key_or_none(run.vertex_key, vertex, end)) is not None:
                        loose.setdefault(vertex, set()).add(key)
        for vertex, docs in removed.vertices.items():
            keys = {run.vertex_key(vertex, doc) for doc in docs}
            kept = {
                run.vertex_key(vertex, doc)
                for doc in container.vertices.get(vertex, [])
            }
            if both := keys & kept:
                raise DerivedWriteError(
                    f"the write writes and removes {vertex} {sorted(both)}"
                )
            _retire(run, vertex, keys)
            orphans.setdefault(vertex, set()).update(keys)
        for vertex, docs in container.vertices.items():
            whole = [_whole(vc, vertex, doc) for doc in docs]
            # Before staging, which adds the computed properties to each document.
            parts = _derived_parts(run, vertex, whole)
            run.stage(GraphContainer(vertices={vertex: whole}), unioned={vertex: ()})
            run.stage_parts(vertex, parts)
        ends: dict[str, list[dict[str, Any]]] = {}
        for edge_id, rows in container.edges.items():
            for row in rows:
                for end, vertex in ((row[0], edge_id[0]), (row[1], edge_id[1])):
                    identity = vc.identity_properties(vertex)
                    ends.setdefault(vertex, []).append(
                        {f: end.get(f) for f in identity}
                    )
        _stage_references(run, ends)
        for edge_id, rows in container.edges.items():
            keys = [run.edge_key(edge_id, row) for row in rows]
            run.delete_edge_keys(edge_id, keys)
            for key in keys:
                _add_ends(written, edge_id, key)
            run.stage(
                GraphContainer(edges={edge_id: list(rows)}), unioned={edge_id: ()}
            )
        edges = _Edges(run)
        _add_partless(run, loose, orphans)
        _collect_orphans(run, orphans, edges)
        labels = zone_labels(run, _merged(loose, written, orphans), edges)
        if labels.vertices:
            run.stage(labels, unioned={name: () for name in labels.vertices})


def _whole(vc: VertexConfig, vertex: str, doc: Mapping[str, Any]) -> dict[str, Any]:
    """*doc* with each property it leaves out set to null, reserved and computed ones excepted."""
    cleared = {
        p.name: None
        for p in vc.properties(vertex)
        if not p.reserved and p.derived is None
    }
    return {**cleared, **doc}


def derived_hash(schema: Schema, vertex: str, doc: Mapping[str, Any]) -> str:
    """The hash of the part *doc*, a stamped derived vertex in stored form, is kept with."""
    return _digest(_whole(schema.core_schema.vertex_config, vertex, doc), [])


def _derived_parts(
    run: VersionWriter, vertex: str, docs: Iterable[Mapping[str, Any]]
) -> list[Part]:
    """The part each of *docs*, derived vertices of *vertex* written whole, holds."""
    return [
        Part(key, DERIVED_WRITER, _digest(doc, []), zones=doc.get(ACCESS_ZONES) or ())
        for doc in docs
        if (key := _key_or_none(run.vertex_key, vertex, doc)) is not None
    ]


def _retire(run: VersionWriter, vertex: str, keys: set[str]) -> None:
    """Take the part and the properties of the derived vertices of *vertex* at *keys*."""
    vc = run.schema.core_schema.vertex_config
    identity = vc.identity_properties(vertex)
    cleared = {
        p.name: None
        for p in vc.properties(vertex)
        if p.name not in identity and p.derived is None
    }
    docs = [
        {**dict(zip(identity, key_values(key), strict=True)), **cleared}
        for key in sorted(keys)
    ]
    run.stage(GraphContainer(vertices={vertex: docs}), unioned={vertex: ()})
    run.delete_parts(vertex, [(key, DERIVED_WRITER) for key in sorted(keys)])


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
        doc[ACCESS_ZONES] = _label(run, root, (), others) or None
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


def _collect_orphans(
    run: VersionWriter, orphans: Mapping[str, set[str]], edges: _Edges
) -> None:
    """Delete each root of *orphans* (type -> keys) that no edge touches.

    The deletes touch no edge, so *edges* stays true after them.
    """
    if not orphans:
        return
    for root, keys in orphans.items():
        touched = _touched(edges, root, keys, edges.edge_ids())
        run.delete_vertex_keys(root, sorted(keys - touched))


def _label(
    run: VersionWriter, root: str, zones: Iterable[str], others: Sequence[Part]
) -> list[Any]:
    """The zones of *root*: *zones* and those of the *others*' parts."""
    return zone_values(run, root, set(zones).union(*(p.zones for p in others)))


def zone_values(run: VersionWriter, root: str, zones: Iterable[str]) -> list[Any]:
    """*zones* of parts in the type *root* declares its zones in, sorted."""
    fields = run.schema.core_schema.vertex_config.properties(root)
    declared = next(f.item_type for f in fields if f.name == ACCESS_ZONES)
    whole = declared in (PropertyType.INT, PropertyType.UINT)
    return sorted(int(zone) if whole else zone for zone in zones)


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


__all__ = [
    "DerivedWriteError",
    "PartsReport",
    "apply_derived",
    "apply_parts",
    "check_derived",
    "derived_hash",
    "part_hash",
    "part_zones",
]
