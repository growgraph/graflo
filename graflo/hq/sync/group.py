"""Group folded rows by owner, and give every owner vertex its sync hash.

Runs after the fold, on the staging directory. For each owned vertex type it
writes ``owners/<slot>.jsonl.zst``: one row per folded owner vertex, in key
order, with the owner's document, every edge it owns and every child vertex it
owns. A child belongs to the owner its ``via`` edge links it to, and an edge
owned through a child to that child's owner. A child whose ``via`` edge a later
delete of its owner dropped goes with that owner. The owner's sync hash is set on
that document and on the folded vertex row, so a bulk load writes it and a sync
run compares it.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from graflo.hq.bulk import _deps
from graflo.hq.bulk.encode import dumps, encode, read_rows, write_rows
from graflo.hq.bulk.fold import FOLDED, FoldCounts, RunCounts, folded_path
from graflo.hq.bulk.stage import DELETES_SUFFIX, STAGE
from graflo.hq.sync.hash import sync_hash

OWNERS = "owners"
RUNS = "runs.json"


class SyncChildError(ValueError):
    """A child vertex belongs to no owner, or to more than one."""


class OwnerRun(BaseModel):
    """One owned vertex type's grouped rows."""

    owner: str
    slot: str
    """The vertex run's slot; also names the owners file."""
    hash_field: str
    edges: list[RunCounts]
    """The edge runs the owner type owns."""
    children: list[str] = []
    """The child vertex types the owner type owns, in the order rows list them."""
    owners: int


def owners_path(staging_dir: Path, slot: str) -> Path:
    return Path(staging_dir) / OWNERS / f"{slot}.jsonl.zst"


def group_owners(
    staging_dir: Path,
    counts: FoldCounts,
    hash_fields: Mapping[str, str],
    children: Mapping[str, Sequence[str]] | None = None,
) -> list[OwnerRun]:
    """Group every owned type of *hash_fields* and set its owners' hashes.

    Args:
        staging_dir: A folded staging directory whose edge rows carry ``okey``.
        counts: Its fold counts.
        hash_fields: Owned vertex type -> its ``set_by: sync`` field.
        children: Owned vertex type -> the child vertex types it owns.

    Raises:
        SyncChildError: A child vertex is linked to no owner, or to several.
    """
    root = Path(staging_dir)
    out: list[OwnerRun] = []
    for owner, hash_field in sorted(hash_fields.items()):
        vertex = counts.vertex(owner)
        kids = sorted((children or {}).get(owner, ()))
        if vertex is None:
            for child in kids:
                run = counts.vertex(child)
                if run is not None and run.folded:
                    raise SyncChildError(
                        f"every {child!r} vertex is linked to its owner by its via "
                        f"edge, but no {owner!r} was ingested"
                    )
            continue
        edges = [
            r for r in counts.runs if r.type.kind == "edge" and r.type.owner == owner
        ]
        raw = owners_path(root, vertex.slot).with_suffix(".raw")
        _group(root, counts, vertex, edges, kids, raw)
        path = owners_path(root, vertex.slot)
        n = write_rows(path, _hashed(read_rows(raw), hash_field))
        raw.unlink()
        _rehash_vertices(folded_path(root, vertex.slot), path, hash_field)
        out.append(
            OwnerRun(
                owner=owner,
                slot=vertex.slot,
                hash_field=hash_field,
                edges=edges,
                children=kids,
                owners=n,
            )
        )
    (root / OWNERS).mkdir(parents=True, exist_ok=True)
    (root / OWNERS / RUNS).write_text(
        json.dumps([run.model_dump(mode="json") for run in out], indent=2)
    )
    return out


def grouped_owners(staging_dir: Path) -> list[OwnerRun]:
    """The owner runs :func:`group_owners` wrote, for a resumed run."""
    path = Path(staging_dir) / OWNERS / RUNS
    if not path.exists():
        return []
    return [OwnerRun.model_validate(run) for run in json.loads(path.read_text())]


def _group(
    root: Path,
    counts: FoldCounts,
    vertex: RunCounts,
    edges: list[RunCounts],
    children: list[str],
    raw: Path,
) -> None:
    duckdb = _deps.duckdb()
    con = duckdb.connect()
    try:
        con.execute(f"SET temp_directory = {_lit(str(root / 'duckdb.tmp'))}")
        _cut_off(con, root, vertex.slot, edges)
        _child_owners(con, root, counts, edges, children)
        parts = []
        for run in edges:
            files = _edge_files(root, run)
            if not files:
                continue
            edge = _lit(json.dumps(list(run.type.edge_id or ())))
            rows = f"""read_json({_files(files)}, format = 'newline_delimited',
                        compression = 'zstd', columns = {{'okey': 'VARCHAR',
                        'source': 'JSON', 'target': 'JSON', 'doc': 'JSON'}}) e"""
            entry = f"""json_object('edge', {edge}::JSON, 'source', e.source,
                           'target', e.target, 'doc', e.doc) AS entry"""
            if run.type.child is None:
                parts.append(f"SELECT e.okey, {entry} FROM {rows}")
            else:
                # Owned through a child: it belongs to the child's owner.
                parts.append(
                    f"""SELECT k.owner AS okey, {entry} FROM {rows}
                        JOIN kids k ON k.type = {_lit(run.type.child)}
                                   AND k.ckey = e.okey"""
                )
        _union(con, "ent", parts)
        kid_parts = []
        for child in children:
            run = counts.vertex(child)
            if run is None or not run.folded:
                continue
            kid_parts.append(
                f"""SELECT k.owner AS okey,
                           json_object('type', {_lit(child)}, 'doc', v.doc) AS entry
                    FROM {_vertices(folded_path(root, run.slot))} v
                    JOIN kids k ON k.type = {_lit(child)} AND k.ckey = v.key"""
            )
        _union(con, "kid", kid_parts)
        vertices = folded_path(root, vertex.slot)
        raw.parent.mkdir(parents=True, exist_ok=True)
        con.execute(
            f"""COPY (
                WITH vv AS (SELECT key, any_value(doc) AS doc
                            FROM {_vertices(vertices)} GROUP BY key),
                     ee AS (SELECT okey, list(entry) AS edges FROM ent GROUP BY okey),
                     kk AS (SELECT okey, list(entry) AS children FROM kid GROUP BY okey)
                SELECT vv.key, vv.doc, coalesce(ee.edges, []::JSON[]) AS edges,
                       coalesce(kk.children, []::JSON[]) AS children
                FROM vv LEFT JOIN ee ON ee.okey = vv.key
                        LEFT JOIN kk ON kk.okey = vv.key
                ORDER BY vv.key
            ) TO {_lit(str(raw))} (FORMAT JSON, COMPRESSION ZSTD)"""
        )
    finally:
        con.close()


def _cut_off(con: Any, root: Path, owner_slot: str, edges: list[RunCounts]) -> None:
    """Table ``cut`` (``type``, ``ckey``): children linked to an owner a later delete removed."""
    deletes = sorted((root / STAGE / owner_slot).glob(f"*{DELETES_SUFFIX}"))
    parts = []
    if deletes:
        con.execute(
            f"""CREATE OR REPLACE TABLE gone AS SELECT key, max(seq) AS t
                FROM read_json({_files(deletes)}, format = 'newline_delimited',
                    compression = 'zstd',
                    columns = {{'seq': 'BIGINT[]', 'key': 'VARCHAR'}})
                GROUP BY key"""
        )
    for run in edges if deletes else []:
        if run.type.via is None:
            continue
        staged = [
            p
            for p in sorted((root / STAGE / run.slot).glob("*.jsonl.zst"))
            if not p.name.endswith(DELETES_SUFFIX)
        ]
        if not staged:
            continue
        source, target, _ = run.type.edge_id or (None, None, None)
        child, column = (
            (source, "skey") if run.type.via == "source" else (target, "tkey")
        )
        parts.append(
            f"""SELECT DISTINCT {_lit(str(child))} AS type, e.{column} AS ckey
                FROM read_json({_files(staged)}, format = 'newline_delimited',
                    compression = 'zstd', columns = {{'seq': 'BIGINT[]',
                    'okey': 'VARCHAR', '{column}': 'VARCHAR'}}) e
                JOIN gone g ON g.key = e.okey AND e.seq < g.t"""
        )
    if parts:
        con.execute("CREATE OR REPLACE TABLE cut AS " + " UNION ALL ".join(parts))
    else:
        con.execute("CREATE OR REPLACE TABLE cut (type VARCHAR, ckey VARCHAR)")


def _child_owners(
    con: Any,
    root: Path,
    counts: FoldCounts,
    edges: list[RunCounts],
    children: list[str],
) -> None:
    """Table ``kids`` (``type``, ``ckey``, ``owner``): each child's owner, by its via edge.

    Raises:
        SyncChildError: A child vertex is linked to no owner, or to several.
    """
    parts = []
    for run in edges:
        if run.type.via is None:
            continue
        files = _edge_files(root, run)
        if not files:
            continue
        source, target, _ = run.type.edge_id or (None, None, None)
        child = source if run.type.via == "source" else target
        parts.append(
            f"""SELECT DISTINCT {_lit(str(child))} AS type, ckey, okey AS owner
                FROM read_json({_files(files)}, format = 'newline_delimited',
                    compression = 'zstd',
                    columns = {{'okey': 'VARCHAR', 'ckey': 'VARCHAR'}})"""
        )
    if parts:
        con.execute("CREATE OR REPLACE TABLE kids AS " + " UNION ALL ".join(parts))
    else:
        con.execute(
            "CREATE OR REPLACE TABLE kids (type VARCHAR, ckey VARCHAR, owner VARCHAR)"
        )
    shared = con.execute(
        """SELECT type, ckey, list(owner ORDER BY owner) FROM kids
           GROUP BY type, ckey HAVING count(*) > 1 ORDER BY type, ckey LIMIT 5"""
    ).fetchall()
    if shared:
        listed = "; ".join(
            f"{t} {_plain(k)} by {[_plain(x) for x in o]}" for t, k, o in shared
        )
        raise SyncChildError(f"a child vertex belongs to one owner, but: {listed}")
    for child in children:
        run = counts.vertex(child)
        if run is None or not run.folded:
            continue
        orphans = [
            _plain(key)
            for (key,) in con.execute(
                f"""SELECT v.key FROM {_vertices(folded_path(root, run.slot))} v
                    ANTI JOIN kids k ON k.type = {_lit(child)} AND k.ckey = v.key
                    ANTI JOIN cut c ON c.type = {_lit(child)} AND c.ckey = v.key
                    ORDER BY v.key LIMIT 5"""
            ).fetchall()
        ]
        if orphans:
            raise SyncChildError(
                f"every {child!r} vertex is linked to its owner by its via edge, "
                f"but these are not: {orphans}"
            )


def _plain(key: str) -> Any:
    """A typed key's identity values, for a message: one value, or a list."""
    values = [m[1] if m else None for m in json.loads(key)]
    return values[0] if len(values) == 1 else values


def _union(con: Any, table: str, parts: list[str]) -> None:
    """Table *table* (``okey``, ``entry``) of every query in *parts*."""
    query = (
        " UNION ALL ".join(parts)
        if parts
        else "SELECT NULL::VARCHAR AS okey, NULL::JSON AS entry WHERE false"
    )
    con.execute(f"CREATE OR REPLACE TABLE {table} AS {query}")


def _vertices(path: Path) -> str:
    return (
        f"read_json({_lit(str(path))}, format = 'newline_delimited', "
        "compression = 'zstd', columns = {'key': 'VARCHAR', 'doc': 'JSON'})"
    )


def _hashed(rows: Iterator[dict[str, Any]], hash_field: str) -> Iterator[bytes]:
    for row in rows:
        doc = row["doc"]
        doc[hash_field] = sync_hash(
            doc, row["edges"], skip=(hash_field,), children=row["children"]
        )
        yield dumps(encode(row))


def _rehash_vertices(vertices: Path, owners: Path, hash_field: str) -> None:
    """Set each folded vertex row's hash from the owners file; both are in key order."""

    def rows() -> Iterator[bytes]:
        for vertex, owner in zip(read_rows(vertices), read_rows(owners), strict=True):
            if vertex["key"] != owner["key"]:
                raise RuntimeError(
                    f"{vertices.name}: owner rows out of step at {vertex['key']}"
                )
            vertex["doc"][hash_field] = owner["doc"][hash_field]
            yield dumps(encode(vertex))

    tmp = vertices.with_name(vertices.name + ".hashed")
    write_rows(tmp, rows())
    tmp.replace(vertices)


def _edge_files(root: Path, run: RunCounts) -> list[Path]:
    """The folded files of an edge run: one file, or the files of its cells."""
    single = folded_path(root, run.slot)
    if single.exists():
        return [single]
    return sorted((root / FOLDED / run.slot).glob("**/*.json*"))


def _files(paths: list[Path]) -> str:
    return "[" + ", ".join(_lit(str(p)) for p in paths) + "]"


def _lit(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"
