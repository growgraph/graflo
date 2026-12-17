"""Fold staged runs by identity in DuckDB: one row per vertex and per edge.

The rules are the upsert's, applied once to the whole load:

- per field, the value of the latest row (largest ``seq``) that carries it; a
  field a later row lacks keeps its earlier value;
- ``merge: union`` fields take the members of every row in ``seq`` order, each
  once, nulls dropped, from the latest row whose ``replace`` names the field
  (the row's members replace the earlier ones), or from the first;
- an edge's endpoint documents fold the same way as its properties;
- a staged delete (``deleted``: ``key``, or ``pair`` for every edge between
  two endpoints) drops the rows it covers staged before it, and a deleted
  vertex drops its edges staged before it; rows staged after a delete stand.

Rows whose key occurs once pass through; only repeated keys are exploded into
one row per field and reduced. Edges whose endpoint is not a folded vertex are
rejected with their reason, as are edges owned through an ``owner_property`` whose
owner is not a folded vertex. DuckDB spills to the staging directory under the
memory limit it is given.

Output, in the staging directory: ``folded/<slot>.jsonl.zst`` sorted by key
(an edge run split into cells is a directory instead, see
:func:`folded_cell`), ``removed/<slot>.jsonl.zst`` with the keys of a vertex
run that a delete removed and no later row staged again, ``rejects/``, and
``counts.json``.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from graflo.hq.bulk.database import RunDatabase
from graflo.hq.bulk.stage import REJECTS, STAGE, RunType, staged_runs

FOLDED = "folded"
REMOVED = "removed"
COUNTS = "counts.json"


class RunCounts(BaseModel):
    """One run's rows: staged, after the fold, rejected, and its dense-id range."""

    slot: str
    type: RunType
    staged: int
    folded: int
    rejected: int
    deleted: int = 0
    """Rows a staged delete dropped, the deletes themselves included."""
    removed: int = 0
    """Vertex keys a staged delete removed and no later row staged again."""
    dense: tuple[int, int] | None = None
    buckets: int | None = None
    """Buckets per endpoint of an edge run split into cells."""


class FoldCounts(BaseModel):
    """Every run of a fold, vertices first."""

    runs: list[RunCounts]

    def vertex(self, name: str) -> RunCounts | None:
        return next(
            (r for r in self.runs if r.type.kind == "vertex" and r.type.name == name),
            None,
        )

    @classmethod
    def load(cls, staging_dir: Path) -> FoldCounts:
        return cls.model_validate_json((Path(staging_dir) / COUNTS).read_text())


def folded_path(staging_dir: Path, slot: str) -> Path:
    return Path(staging_dir) / FOLDED / f"{slot}.jsonl.zst"


def removed_path(staging_dir: Path, slot: str) -> Path:
    """The keys a vertex run's deletes removed, rows ``key``, ``doc`` (the identity), in key order."""
    return Path(staging_dir) / REMOVED / f"{slot}.jsonl.zst"


def folded_cell(staging_dir: Path, slot: str, cell: tuple[int, int]) -> list[Path]:
    """The files of one cell ``(source bucket, target bucket)`` of an edge run."""
    a, b = cell
    directory = Path(staging_dir) / FOLDED / slot / f"sb={a}" / f"tb={b}"
    return sorted(directory.glob("*.json*"))


def fold(
    staging_dir: Path,
    database: RunDatabase,
    *,
    dense_ids: bool = False,
    edge_buckets: int | None = None,
) -> FoldCounts:
    """Fold every staged run of *staging_dir*; write the folded runs and counts.

    Args:
        staging_dir: A directory a :class:`~graflo.hq.bulk.stage.Stager` wrote.
        database: The run's database; the fold works in a session of it.
        dense_ids: Number every folded vertex ``0..n-1`` across types, in type
            then key order, and carry the numbers onto edge endpoints.
        edge_buckets: Split each edge run into cells by a hash of its source
            and target keys into this many buckets each.
    """
    root = Path(staging_dir)
    (root / FOLDED).mkdir(parents=True, exist_ok=True)
    (root / REJECTS).mkdir(parents=True, exist_ok=True)
    with database.session() as con:
        runs = list(staged_runs(root))
        vertex_runs = [(s, t) for s, t in runs if t.kind == "vertex"]
        edge_runs = [(s, t) for s, t in runs if t.kind == "edge"]
        counts: list[RunCounts] = []
        key_tables: dict[str, str] = {}
        delete_tables: dict[str, str] = {}
        offset = 0
        for index, (slot, run) in enumerate(vertex_runs):
            table = f"vk{index}"
            result = _fold_vertices(
                con,
                root,
                slot,
                run,
                table,
                offset if dense_ids else None,
                deletes=f"vd{index}",
            )
            if dense_ids:
                offset += result.folded
            key_tables[str(run.name)] = table
            if result.deleted:
                delete_tables[str(run.name)] = f"vd{index}"
            counts.append(result)
        for slot, run in edge_runs:
            counts.append(
                _fold_edges(
                    con,
                    root,
                    slot,
                    run,
                    key_tables,
                    delete_tables,
                    dense_ids,
                    edge_buckets,
                )
            )
    out = FoldCounts(runs=counts)
    (root / COUNTS).write_text(out.model_dump_json(indent=2))
    return out


# -- vertices -----------------------------------------------------------------


def _fold_vertices(
    con: Any,
    root: Path,
    slot: str,
    run: RunType,
    table: str,
    dense_offset: int | None,
    *,
    deletes: str,
) -> RunCounts:
    staged = _load(
        con,
        root,
        slot,
        {
            "seq": "BIGINT[]",
            "key": "VARCHAR",
            "doc": "JSON",
            "deleted": "VARCHAR",
            "replace": "VARCHAR[]",
        },
    )
    con.execute(
        f"CREATE OR REPLACE TABLE {deletes} AS "
        "SELECT key, max(seq) AS t, arg_max(doc, seq) AS doc FROM r "
        "WHERE deleted = 'key' GROUP BY key"
    )
    con.execute(
        f"""CREATE OR REPLACE TABLE r AS SELECT r.* EXCLUDE (deleted) FROM r
        LEFT JOIN {deletes} d ON d.key = r.key
        WHERE r.deleted IS NULL AND (d.t IS NULL OR r.seq > d.t)"""
    )
    deleted = staged - _count(con, "r")
    con.execute(
        f"CREATE OR REPLACE TABLE removed AS SELECT d.key, d.doc FROM {deletes} d "
        "ANTI JOIN r ON r.key = d.key"
    )
    removed = _count(con, "removed")
    gone = removed_path(root, slot)
    if removed:
        _copy(con, "SELECT key, doc FROM removed ORDER BY key", gone)
    else:
        gone.unlink(missing_ok=True)
    _fold_table(con, ["doc"], run.union, extra=[])
    dense = (
        f", row_number() OVER (ORDER BY key) - 1 + {dense_offset} AS dense"
        if dense_offset is not None
        else ""
    )
    con.execute(
        f"CREATE OR REPLACE TABLE {table} AS SELECT key, doc{dense} FROM folded"
    )
    folded = _count(con, table)
    _copy(con, f"SELECT * FROM {table} ORDER BY key", folded_path(root, slot))
    if dense_offset is None:
        con.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT key FROM {table}")
    else:
        con.execute(
            f"CREATE OR REPLACE TABLE {table} AS SELECT key, dense FROM {table}"
        )
    return RunCounts(
        slot=slot,
        type=run,
        staged=staged,
        folded=folded,
        rejected=_staged_rejects(con, root, slot),
        deleted=deleted,
        removed=removed,
        dense=(dense_offset, dense_offset + folded)
        if dense_offset is not None
        else None,
    )


# -- edges --------------------------------------------------------------------


def _fold_edges(
    con: Any,
    root: Path,
    slot: str,
    run: RunType,
    key_tables: dict[str, str],
    delete_tables: dict[str, str],
    dense_ids: bool,
    edge_buckets: int | None,
) -> RunCounts:
    columns = {
        "seq": "BIGINT[]",
        "key": "VARCHAR",
        "skey": "VARCHAR",
        "tkey": "VARCHAR",
        "okey": "VARCHAR",
        "source": "JSON",
        "target": "JSON",
        "doc": "JSON",
        "deleted": "VARCHAR",
        "replace": "VARCHAR[]",
    }
    staged = _load(con, root, slot, columns)
    assert run.edge_id is not None
    deleted = staged - _drop_deleted_edges(con, run.edge_id, delete_tables)
    _fold_table(
        con, ["source", "target", "doc"], run.union, extra=["skey", "tkey", "okey"]
    )
    source_type, target_type, _ = run.edge_id
    src = key_tables.get(source_type)
    tgt = key_tables.get(target_type)
    own = (
        key_tables.get(run.owner)
        if run.owner_side == "property" and run.owner
        else None
    )
    src_join = f"LEFT JOIN {src} s ON s.key = f.skey" if src else ""
    tgt_join = f"LEFT JOIN {tgt} t ON t.key = f.tkey" if tgt else ""
    own_join = f"LEFT JOIN {own} o ON o.key = f.okey" if own else ""
    src_found = "s.key IS NOT NULL" if src else "false"
    tgt_found = "t.key IS NOT NULL" if tgt else "false"
    own_found = (
        "o.key IS NOT NULL"
        if own
        else "false"
        if run.owner_side == "property"
        else "true"
    )
    dense = (
        ", s.dense AS sdense, t.dense AS tdense" if dense_ids and src and tgt else ""
    )
    con.execute(
        f"""CREATE OR REPLACE TABLE checked AS
        SELECT f.*, {src_found} AS has_source, {tgt_found} AS has_target,
               {own_found} AS has_owner{dense}
        FROM folded f {src_join} {tgt_join} {own_join}"""
    )
    _copy(
        con,
        """SELECT
            CASE WHEN NOT has_source AND NOT has_target THEN 'missing source and target'
                 WHEN NOT has_source THEN 'missing source'
                 WHEN NOT has_target THEN 'missing target'
                 ELSE 'missing owner' END AS reason,
            key, source, target, doc
        FROM checked WHERE NOT (has_source AND has_target AND has_owner)
        ORDER BY key""",
        root / REJECTS / f"{slot}.endpoints.jsonl.zst",
    )
    # A child's via edge carries the child's key, for grouping children by owner.
    ckey = {"source": ", skey AS ckey", "target": ", tkey AS ckey"}.get(
        run.via or "", ""
    )
    kept = f"key, okey, source, target, doc{ckey}" + (
        ", sdense, tdense" if dense else ""
    )
    con.execute(
        f"CREATE OR REPLACE TABLE kept AS SELECT {kept}, skey, tkey FROM checked "
        "WHERE has_source AND has_target AND has_owner"
    )
    folded = _count(con, "kept")
    if edge_buckets:
        n = int(edge_buckets)
        _copy_cells(
            con,
            f"SELECT {kept}, hash(skey) % {n} AS sb, hash(tkey) % {n} AS tb FROM kept",
            root / FOLDED / slot,
        )
    else:
        _copy(con, f"SELECT {kept} FROM kept ORDER BY key", folded_path(root, slot))
    missing = _count(con, "checked") - folded
    return RunCounts(
        slot=slot,
        type=run,
        staged=staged,
        folded=folded,
        rejected=_staged_rejects(con, root, slot) + missing,
        deleted=deleted,
        buckets=edge_buckets or None,
    )


def _drop_deleted_edges(
    con: Any, edge_id: tuple[str, str, str | None], delete_tables: dict[str, str]
) -> int:
    """Drop the edge rows of table ``r`` a staged delete covers; the rows left.

    An edge delete covers the rows of its key (``key``) or of its endpoint
    pair (``pair``) staged before it; a vertex delete, the rows of its edges
    staged before it. The deletes themselves are dropped.
    """
    source_type, target_type, _ = edge_id
    by_key = (
        "LEFT JOIN (SELECT key, max(seq) AS t FROM r WHERE deleted = 'key' "
        "GROUP BY key) dk ON dk.key = r.key"
    )
    by_pair = (
        "LEFT JOIN (SELECT skey, tkey, max(seq) AS t FROM r WHERE deleted = 'pair' "
        "GROUP BY skey, tkey) dp ON dp.skey = r.skey AND dp.tkey = r.tkey"
    )
    joins = [by_key, by_pair]
    kept = [
        "r.deleted IS NULL",
        "(dk.t IS NULL OR r.seq > dk.t)",
        "(dp.t IS NULL OR r.seq > dp.t)",
    ]
    for alias, vertex, column in (
        ("ds", source_type, "skey"),
        ("dt", target_type, "tkey"),
    ):
        table = delete_tables.get(vertex)
        if table is not None:
            joins.append(f"LEFT JOIN {table} {alias} ON {alias}.key = r.{column}")
            kept.append(f"({alias}.t IS NULL OR r.seq > {alias}.t)")
    con.execute(
        f"""CREATE OR REPLACE TABLE r AS SELECT r.* EXCLUDE (deleted) FROM r
        {" ".join(joins)} WHERE {" AND ".join(kept)}"""
    )
    return _count(con, "r")


# -- the fold -----------------------------------------------------------------


def _fold_table(
    con: Any, parts: list[str], union: list[str], *, extra: list[str]
) -> None:
    """Fold table ``r`` into table ``folded`` (``key``, *extra*, *parts*).

    *parts* are JSON objects folded field by field; *union* names fields of the
    ``doc`` part. A row's ``replace`` names union fields its members replace:
    the union starts again from the latest such row. *extra* columns are
    functions of the key.
    """
    union_set = "[" + ", ".join(_lit(f) for f in union) + "]::VARCHAR[]"

    def is_union(at: str = "") -> str:
        """Whether a ``long`` row (aliased *at*) holds a union field of ``doc``."""
        return f"({at}part = 'doc' AND list_contains({union_set}, {at}field))"

    con.execute(
        "CREATE OR REPLACE TABLE g AS SELECT key, count(*) AS n FROM r GROUP BY key"
    )
    con.execute(
        "CREATE OR REPLACE TABLE m AS SELECT r.* FROM r "
        "SEMI JOIN (SELECT key FROM g WHERE n > 1) d ON r.key = d.key"
    )
    exploded = " UNION ALL ".join(
        f"""SELECT key, seq, {_lit(p)} AS part, e.key AS field,
               coalesce(e.value, 'null'::JSON) AS value, replace
            FROM (SELECT key, seq, replace,
                         unnest(map_entries({p}::MAP(VARCHAR, JSON))) AS e
                  FROM m)"""
        for p in parts
    )
    con.execute(f"CREATE OR REPLACE TABLE long AS {exploded}")
    con.execute(
        f"""CREATE OR REPLACE TABLE fields AS
        SELECT key, part, field, arg_max(value, seq) AS value
        FROM long WHERE NOT {is_union()} GROUP BY key, part, field"""
    )
    if union:
        con.execute(
            f"""INSERT INTO fields
            WITH present AS (
                SELECT DISTINCT key, field FROM long WHERE {is_union()}
            ), resets AS (
                SELECT key, field, max(seq) AS since FROM long
                WHERE {is_union()} AND list_contains(coalesce(replace, []), field)
                GROUP BY key, field
            ), exploded AS (
                SELECT key, field, seq, generate_subscripts(arr, 1) AS idx,
                       unnest(arr) AS member
                FROM (SELECT l.key, l.field, l.seq, l.value::JSON[] AS arr
                      FROM long l LEFT JOIN resets USING (key, field)
                      WHERE {is_union("l.")}
                        AND (resets.since IS NULL OR l.seq >= resets.since))
            ), firsts AS (
                SELECT key, field, member, min(list_append(seq, idx)) AS pos
                FROM exploded WHERE member IS NOT NULL
                GROUP BY key, field, member
            ), members AS (
                SELECT key, field, to_json(list(member ORDER BY pos)) AS value
                FROM firsts GROUP BY key, field
            )
            SELECT p.key, 'doc', p.field, coalesce(members.value, '[]'::JSON)
            FROM present p LEFT JOIN members USING (key, field)"""
        )
    keys = "SELECT key" + "".join(f", any_value({c}) AS {c}" for c in extra)
    ctes = [f"keys AS ({keys} FROM m GROUP BY key)"] + [
        f"""p_{p} AS (SELECT key, json_group_object(field, value) AS {p}
                FROM fields WHERE part = {_lit(p)} GROUP BY key)"""
        for p in parts
    ]
    columns = ", ".join(
        ["keys.key", *(f"keys.{c}" for c in extra)]
        + [f"coalesce(p_{p}.{p}, '{{}}'::JSON) AS {p}" for p in parts]
    )
    joins = " ".join(f"LEFT JOIN p_{p} ON p_{p}.key = keys.key" for p in parts)
    pick = ", ".join(["key", *extra, *parts])
    con.execute(
        f"""CREATE OR REPLACE TABLE folded AS
        WITH {", ".join(ctes)}
        SELECT {pick} FROM r SEMI JOIN (SELECT key FROM g WHERE n = 1) d ON r.key = d.key
        UNION ALL BY NAME
        SELECT {columns} FROM keys {joins}"""
    )


# -- helpers ------------------------------------------------------------------


def _load(con: Any, root: Path, slot: str, columns: dict[str, str]) -> int:
    pattern = root / STAGE / slot / "*.jsonl.zst"
    spec = "{" + ", ".join(f"{_lit(k)}: {_lit(v)}" for k, v in columns.items()) + "}"
    names = ", ".join(columns)
    if not any((root / STAGE / slot).glob("*.jsonl.zst")):
        cols = ", ".join(f"NULL::{t} AS {k}" for k, t in columns.items())
        con.execute(f"CREATE OR REPLACE TABLE r AS SELECT {cols} WHERE false")
        return 0
    con.execute(
        f"""CREATE OR REPLACE TABLE r AS SELECT {names} FROM read_json(
            {_lit(str(pattern))}, format = 'newline_delimited',
            compression = 'zstd', columns = {spec})"""
    )
    return _count(con, "r")


def _staged_rejects(con: Any, root: Path, slot: str) -> int:
    directory = root / REJECTS / STAGE / slot
    if not any(directory.glob("*.jsonl.zst")):
        return 0
    pattern = _lit(str(directory / "*.jsonl.zst"))
    return int(
        con.execute(
            f"SELECT count(*) FROM read_json({pattern}, format = 'newline_delimited', "
            "compression = 'zstd', columns = {'reason': 'VARCHAR'})"
        ).fetchone()[0]
    )


def _copy(con: Any, query: str, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    con.execute(f"COPY ({query}) TO {_lit(str(tmp))} (FORMAT JSON, COMPRESSION ZSTD)")
    tmp.replace(path)


def _copy_cells(con: Any, query: str, directory: Path) -> None:
    """Write *query*'s rows under *directory*, one subdirectory per ``sb``, ``tb``."""
    tmp = directory.with_name(directory.name + ".tmp")
    for path in (tmp, directory):
        if path.exists():
            shutil.rmtree(path)
    con.execute(
        f"COPY ({query}) TO {_lit(str(tmp))} "
        "(FORMAT JSON, COMPRESSION ZSTD, PARTITION_BY (sb, tb))"
    )
    tmp.mkdir(parents=True, exist_ok=True)
    tmp.replace(directory)


def _count(con: Any, table: str) -> int:
    return int(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0])


def _lit(text: str) -> str:
    """A SQL string literal."""
    return "'" + text.replace("'", "''") + "'"


def counts_json(staging_dir: Path) -> dict[str, Any]:
    """``counts.json`` as data."""
    return json.loads((Path(staging_dir) / COUNTS).read_text())
