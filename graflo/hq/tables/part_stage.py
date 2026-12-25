"""The parts of a maintained sync or bulk run: staged whole, folded, then written.

Each batch's parts and tombstones are staged as rows under the run's staging
directory (:func:`stage_parts`). The fold keeps one item per root and writer:
the item with the highest version among those after the writer's last item
without one, the later on a tie, or that last item itself; with no versions,
the latest. A winning tombstone writes nothing. Two versions of different kinds
of one root are refused, and so are two alternative writers' winners of one
root. The winner's zones are the part's, as its other fields are.

A bulk run, into an empty version, expands the winners into the version
(:func:`expand_parts`): cut-off members are never staged, and a root's zones are
the union of its winners'. A sync run applies them to the store's run with
:func:`~graflo.hq.tables.parts.apply_parts` (:func:`parts_chunks`).
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

from graflo.architecture.contract.ingestion.aggregate import alternative_writers
from graflo.architecture.evolution.aspects.access.plan import ACCESS_ZONES
from graflo.architecture.graph_types import EdgeId, GraphContainer
from graflo.architecture.graph_types.identifiers import serialize_edge_key
from graflo.architecture.graph_types.part import PartWrite
from graflo.architecture.pipeline.runtime.tombstone import Tombstone
from graflo.architecture.tables.aggregates import (
    AlternativeWriterError,
    Part,
    Support,
    VersionError,
)
from graflo.architecture.tables.layout import edge_table_name
from graflo.hq.bulk.encode import decode, dumps, encode, write_rows
from graflo.hq.bulk.stage import batch_name
from graflo.hq.tables.parts import (
    PartsReport,
    part_hash,
    part_supports,
    part_zones,
    zone_labels,
    zone_values,
)
from graflo.util.typed_values import IdentityKeyError

if TYPE_CHECKING:
    from graflo.architecture.contract.ingestion.aggregate import ResourceAggregate
    from graflo.hq.bulk.stage import Stager
    from graflo.hq.tables.writer import VersionWriter

logger = logging.getLogger(__name__)

#: The directory of a run's staging that holds its parts.
PARTS_STAGE = "parts"

_COLUMNS = {
    "tbl": "VARCHAR",
    "key": "VARCHAR",
    "writer": "VARCHAR",
    "version": "VARCHAR",
    "seq": "BIGINT[]",
    "tombstone": "BOOLEAN",
    "edge": "BOOLEAN",
    "zones": "VARCHAR[]",
    "skey": "VARCHAR",
    "tkey": "VARCHAR",
    "payload": "JSON",
}


def stage_parts(
    stager: Stager,
    seq: Sequence[int],
    writer: str,
    writes: Sequence[PartWrite],
    tombstones: Sequence[Tombstone] = (),
) -> None:
    """Stage batch *seq* ``(resource, source, batch)``'s parts and tombstones of *writer*."""
    rows: list[bytes] = []
    for part in writes:
        key = _key(stager, part.root, part.doc)
        if key is None:
            continue
        rows.append(
            _row(
                stager,
                part.root,
                key,
                writer,
                part.version,
                [*seq, part.record],
                payload=_payload(part),
                tombstone=False,
                zones=part_zones(part),
                ends=part.doc if part.is_edge else None,
            )
        )
    for tombstone in tombstones:
        found: list[tuple[str | EdgeId, Any]] = [
            *tombstone.vertices.items(),
            *tombstone.edges.items(),
        ]
        for root, doc in found:
            key = _key(stager, root, doc)
            if key is None:
                continue
            rows.append(
                _row(
                    stager,
                    root,
                    key,
                    writer,
                    tombstone.version,
                    [*seq, tombstone.record],
                    payload={"root": _root_text(root), "doc": encode(doc)},
                    tombstone=True,
                    ends=doc if isinstance(root, tuple) else None,
                )
            )
    if rows:
        write_rows(Path(stager.root) / PARTS_STAGE / batch_name((*seq, 0)), rows)


def _row(
    stager: Stager,
    root: str | EdgeId,
    key: str,
    writer: str,
    version: str | None,
    seq: list[int],
    *,
    payload: dict[str, Any],
    tombstone: bool,
    zones: Sequence[str] = (),
    ends: Any = None,
) -> bytes:
    skey = tkey = None
    if isinstance(root, tuple) and ends is not None:
        skey = _key(stager, root[0], ends[0])
        tkey = _key(stager, root[1], ends[1])
    return dumps(
        {
            "tbl": root if isinstance(root, str) else edge_table_name(root),
            "key": key,
            "writer": writer,
            "version": version,
            "seq": seq,
            "tombstone": tombstone,
            "edge": isinstance(root, tuple),
            "zones": list(zones),
            "skey": skey,
            "tkey": tkey,
            "payload": payload,
        }
    )


def _key(stager: Stager, root: str | EdgeId, doc: Any) -> str | None:
    try:
        if isinstance(root, str):
            return stager.vertex_key(root, doc)
        edge = stager.schema.core_schema.edge_config.declared(root)
        if edge is None:
            raise ValueError(f"edge {root} is not declared")
        return stager.edge_key(edge, doc)
    except (ValueError, IdentityKeyError) as exc:
        logger.warning("A part of %s has no key it can be stored by: %s", root, exc)
        return None


def _root_text(root: str | EdgeId) -> Any:
    return root if isinstance(root, str) else list(root)


def _payload(part: PartWrite) -> dict[str, Any]:
    return {
        "root": _root_text(part.root),
        "doc": encode(part.doc),
        "members": encode(part.members),
        "edges": [[list(e), encode(rows)] for e, rows in part.edges.items()],
        "references": encode(part.references),
        "supports": [
            [_root_text(n), encode(items)] for n, items in part.supports.items()
        ],
        "record": part.record,
    }


def _root(value: Any) -> str | EdgeId:
    return value if isinstance(value, str) else _edge_id(value)


def _part(payload: Mapping[str, Any], version: str | None) -> PartWrite:
    root = _root(payload["root"])
    doc = decode(payload["doc"])
    return PartWrite(
        root,
        tuple(doc) if isinstance(root, tuple) else doc,
        members=decode(payload["members"]),
        edges={
            _edge_id(e): [_edge_row(r) for r in decode(rows)]
            for e, rows in payload["edges"]
        },
        references=decode(payload["references"]),
        supports={
            _root(n): [
                _edge_row(i) if isinstance(n, list) else i for i in decode(items)
            ]
            for n, items in payload["supports"]
        },
        version=version,
        record=payload["record"],
    )


def _edge_id(value: Sequence[Any]) -> EdgeId:
    return value[0], value[1], value[2]


def _edge_row(value: Sequence[Any]) -> tuple[Any, ...]:
    return tuple(value)


def _tombstone(payload: Mapping[str, Any], version: str | None) -> Tombstone:
    root = _root(payload["root"])
    doc = decode(payload["doc"])
    if isinstance(root, tuple):
        return Tombstone({}, {root: tuple(doc)}, version=version)
    return Tombstone({root: doc}, {}, version=version)


# -- the fold ---------------------------------------------------------------------


def fold_parts(
    con: Any, staging_dir: Path, aggregates: Mapping[str, ResourceAggregate]
) -> bool:
    """Fold the staged parts into table ``winners`` of *con*; whether any were staged.

    Raises:
        VersionError: Two versions of one root are of different kinds.
        AlternativeWriterError: Two alternative writers of a type (as *aggregates*,
            every writer's block, marks them) each have a winning write of one root.
    """
    directory = Path(staging_dir) / PARTS_STAGE
    if not any(directory.glob("*.jsonl.zst")):
        return False
    spec = "{" + ", ".join(f"'{c}': '{t}'" for c, t in _COLUMNS.items()) + "}"
    con.execute(
        f"""CREATE OR REPLACE TABLE staged_parts AS SELECT * FROM read_json(
            {_lit(str(directory / "*.jsonl.zst"))}, format = 'newline_delimited',
            compression = 'zstd', columns = {spec})"""
    )
    kinds = con.execute(
        """SELECT tbl, key, list(DISTINCT version) FROM staged_parts
        WHERE version IS NOT NULL GROUP BY tbl, key, writer
        HAVING count(DISTINCT version[1]) > 1 LIMIT 1"""
    ).fetchone()
    if kinds is not None:
        raise VersionError(
            f"{kinds[0]} {kinds[1]}: versions of different kinds {sorted(kinds[2])}"
        )
    con.execute(
        """CREATE OR REPLACE TABLE winners AS
        WITH g AS (
            SELECT *, max(CASE WHEN version IS NULL THEN seq END)
                OVER (PARTITION BY tbl, key, writer) AS last_null
            FROM staged_parts
        )
        SELECT * EXCLUDE (last_null) FROM g
        WHERE last_null IS NULL OR seq >= last_null
        QUALIFY row_number() OVER (
            PARTITION BY tbl, key, writer
            ORDER BY version IS NOT NULL DESC, version DESC, seq DESC
        ) = 1"""
    )
    for root, writers in sorted(alternative_writers(aggregates).items()):
        both = con.execute(
            """SELECT key, list_sort(list(writer)) FROM winners
            WHERE NOT tombstone AND tbl = ? AND list_contains(?::VARCHAR[], writer)
            GROUP BY key HAVING count(*) > 1 ORDER BY key LIMIT 1""",
            [root, sorted(writers)],
        ).fetchone()
        if both is not None:
            raise AlternativeWriterError(root, both[0], *both[1][:2])
    return True


def _release(con: Any, aggregates: Mapping[str, ResourceAggregate]) -> None:
    """Drop a link writer's root winners that a tombstoned edge left with no edge."""
    for writer, block in aggregates.items():
        roots = set(block.root_types)
        for edge_root in block.edge_roots:
            source, target, _ = edge_id = edge_root.edge_id
            table = edge_table_name(edge_id)
            for end, column in ((source, "skey"), (target, "tkey")):
                if end not in roots:
                    continue
                live = _edges_touching(block, end)
                con.execute(
                    f"""DELETE FROM winners AS w
                    WHERE w.writer = ? AND w.tbl = ? AND NOT w.tombstone
                    AND w.key IN (
                        SELECT {column} FROM winners
                        WHERE writer = ? AND tbl = ? AND tombstone
                    )
                    AND NOT EXISTS (
                        SELECT 1 FROM winners AS e
                        WHERE e.writer = w.writer AND NOT e.tombstone AND ({live})
                    )""",
                    [writer, end, writer, table],
                )


def _edges_touching(block: ResourceAggregate, root: str) -> str:
    """SQL over ``e`` and ``w``: ``e`` is a live edge of *block*'s edge roots at ``w``'s key."""
    terms = []
    for edge_root in block.edge_roots:
        source, target, _ = edge_id = edge_root.edge_id
        table = _lit(edge_table_name(edge_id))
        if source == root:
            terms.append(f"(e.tbl = {table} AND e.skey = w.key)")
        if target == root:
            terms.append(f"(e.tbl = {table} AND e.tkey = w.key)")
    return " OR ".join(terms) or "FALSE"


# -- bulk: the winners into an empty version ----------------------------------------


def expand_parts(
    writer: VersionWriter,
    aggregates: Mapping[str, ResourceAggregate],
    *,
    chunk_size: int = 10_000,
) -> PartsReport:
    """Stage the folded winners of *writer*'s staged parts into its version.

    The version has no parent (an empty store, or a rebuild): each winning
    record is staged whole, with its part row; a winning tombstone stages
    nothing.
    """
    report = PartsReport()
    # The references go to a session of their own: a statement on *con* would
    # end the winners' read.
    with writer.database.session() as con, writer.database.session() as named:
        if not fold_parts(con, writer.staging_dir, aggregates):
            return report
        _release(con, aggregates)
        con.execute(
            """CREATE OR REPLACE TABLE labels AS
            SELECT tbl, key, list_sort(list_distinct(flatten(list(zones)))) AS label
            FROM winners WHERE NOT tombstone GROUP BY tbl, key"""
        )
        named.execute("CREATE TABLE refs (vertex VARCHAR, key VARCHAR)")
        cursor = con.execute(
            """SELECT w.tbl, w.key, w.writer, w.version, w.payload, l.label
            FROM winners AS w JOIN labels AS l USING (tbl, key)
            WHERE NOT w.tombstone ORDER BY w.tbl, w.key, w.writer"""
        )
        index = 0
        while rows := cursor.fetchmany(chunk_size):
            _stage_chunk(writer, rows, index, report, named)
            index += 1
        _label_references(writer, named, index, chunk_size)
    return report


def _label_references(
    writer: VersionWriter, con: Any, index: int, chunk_size: int
) -> None:
    """Stage the zones of each reference in table ``refs``, from the winners' edges.

    The references are labelled in key order, *chunk_size* at a time, over one
    view: a label touches no edge.
    """
    edges = None
    cursor = con.execute("SELECT DISTINCT vertex, key FROM refs ORDER BY vertex, key")
    while rows := cursor.fetchmany(chunk_size):
        chunk: dict[str, set[str]] = {}
        for vertex, key in rows:
            chunk.setdefault(vertex, set()).add(key)
        edges = edges or writer.view()
        labels = zone_labels(writer, chunk, edges)
        if labels.vertices:
            replace: dict[str | EdgeId, list[str]] = {
                name: _union(writer, name) for name in labels.vertices
            }
            writer.stager.stage(
                labels, (0, 0, index, 0), copy_reserved=True, replace=replace
            )
            index += 1


def _stage_chunk(
    writer: VersionWriter,
    rows: list[tuple[Any, ...]],
    index: int,
    report: PartsReport,
    named: Any,
) -> None:
    """Stage one chunk of winners; their references of zoned types go to table ``refs``.

    *named* is a session of the run's database holding table ``refs``.
    """
    refs: list[tuple[str, str]] = []
    gc = GraphContainer()
    references = GraphContainer()
    replace: dict[str | EdgeId, list[str]] = {}
    held: dict[str, list[Part]] = {}
    supports: dict[str, list[Support]] = {}
    for table, key, name, version, payload, label in rows:
        part = _part(json.loads(payload), version)
        held_supports = part_supports(writer, name, table, key, part)
        for support_table, found in held_supports.items():
            supports.setdefault(support_table, []).extend(found)
        for vertex, docs in part.references.items():
            references.vertices.setdefault(vertex, []).extend(docs)
            if _labelled(writer, vertex):
                refs.extend((vertex, writer.vertex_key(vertex, doc)) for doc in docs)
        if part.is_edge:
            root = part.root
            assert isinstance(root, tuple)
            gc.edges.setdefault(root, []).append(part.doc)  # type: ignore[arg-type]
            replace.setdefault(root, _union(writer, root))
            members: list[tuple[str, str]] = []
            member_edges: list[tuple[str, str]] = []
        else:
            root = part.root
            assert isinstance(root, str) and isinstance(part.doc, dict)
            doc = dict(part.doc)
            if _has_zones(writer, root):
                doc[ACCESS_ZONES] = zone_values(writer, root, label)
            gc.vertices.setdefault(root, []).append(doc)
            replace.setdefault(root, _union(writer, root))
            for member, docs in part.members.items():
                gc.vertices.setdefault(member, []).extend(docs)
                replace.setdefault(member, _union(writer, member))
            for edge_id, edge_rows in part.edges.items():
                gc.edges.setdefault(edge_id, []).extend(edge_rows)
                replace.setdefault(edge_id, _union(writer, edge_id))
            members = sorted(
                {
                    (member, writer.vertex_key(member, d))
                    for member, docs in part.members.items()
                    for d in docs
                }
            )
            member_edges = sorted(
                {
                    (serialize_edge_key(edge_id), writer.edge_key(edge_id, r))
                    for edge_id, edge_rows in part.edges.items()
                    for r in edge_rows
                }
            )
        held.setdefault(table, []).append(
            Part(
                key,
                name,
                part_hash(part),
                version=version,
                zones=part_zones(part),
                members=members,
                member_edges=member_edges,
                supports=[
                    (support_table, s.key)
                    for support_table, found in held_supports.items()
                    for s in found
                ],
            )
        )
        report.count("written", table)
    if refs:
        named.execute(
            "INSERT INTO refs SELECT unnest(?::VARCHAR[]), unnest(?::VARCHAR[])",
            [[v for v, _ in refs], [k for _, k in refs]],
        )
    # References first: the parts' rows, staged after them, win any field.
    writer.stager.stage(references, (0, 0, index, 0), copy_reserved=True)
    writer.stager.stage(gc, (0, 0, index, 1), copy_reserved=True, replace=replace)
    for table, parts in held.items():
        writer.aggregates.stage(table, parts, (0, 0, index, 0))
    for table, found in supports.items():
        writer.supports.stage(table, found, (0, 0, index, 0))


def _union(writer: VersionWriter, name: str | EdgeId) -> list[str]:
    if isinstance(name, tuple):
        edge = writer.schema.core_schema.edge_config.declared(name)
        assert edge is not None
        return writer.stager.edge_run(edge, name).union
    return writer.stager.vertex_run(name).union


def _labelled(writer: VersionWriter, vertex: str) -> bool:
    """Whether a reference of *vertex* takes its zones from its edges."""
    vc = writer.schema.core_schema.vertex_config
    return (
        vertex in vc.vertex_set
        and not vc[vertex].member_of
        and _has_zones(writer, vertex)
    )


def _has_zones(writer: VersionWriter, root: str) -> bool:
    return any(
        f.name == ACCESS_ZONES
        for f in writer.schema.core_schema.vertex_config.properties(root)
    )


# -- sync: the winners applied to the store's run -----------------------------------


def parts_chunks(
    con: Any, chunk_size: int
) -> Iterator[tuple[str, str, list[PartWrite], list[Tombstone]]]:
    """The folded winners in ``(chunk id, writer, writes, tombstones)`` chunks.

    Every writer's removed vertex roots come first, so a root passes from one
    alternative writer to another. Then, per writer, vertex roots written, edge
    roots written and edge roots removed, so a root a link writer's tombstones
    leave without an edge is released only once every edge of the run is written.
    """
    cursor = con.execute(
        """SELECT writer, tombstone, version, payload, tombstone AND NOT edge AS first,
            CASE WHEN NOT edge THEN 0 WHEN NOT tombstone THEN 1 ELSE 2 END AS phase
        FROM winners ORDER BY first DESC, writer, phase, tbl, key"""
    )
    held: tuple[bool, str] | None = None
    index = 0
    writes: list[PartWrite] = []
    tombstones: list[Tombstone] = []

    def flush() -> tuple[str, str, list[PartWrite], list[Tombstone]]:
        assert held is not None
        first, writer = held
        stage = "removed" if first else "parts"
        return f"{stage}:{writer}:{index}", writer, writes, tombstones

    while rows := cursor.fetchmany(chunk_size):
        for name, tombstone, version, payload, first, _ in rows:
            group = (first, name)
            if held is not None and (
                group != held or len(writes) + len(tombstones) >= chunk_size
            ):
                yield flush()
                index = 0 if group != held else index + 1
                writes, tombstones = [], []
            held = group
            data = json.loads(payload)
            if tombstone:
                tombstones.append(_tombstone(data, version))
            else:
                writes.append(_part(data, version))
    if held is not None and (writes or tombstones):
        yield flush()


def _lit(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


__all__ = [
    "PARTS_STAGE",
    "expand_parts",
    "fold_parts",
    "parts_chunks",
    "stage_parts",
]
