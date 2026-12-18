"""Stage, read and write the aggregate tables of a graph-tables version.

A run stages parts and part deletions under its staging directory, one file
per call: ``aggregates/<Root>/<batch>.jsonl.zst``, named so that files sort
in the order they were staged. A read during the run sees the parent's table
with the staged parts over it. At the commit each root's staged rows are
merged with its parent's table, the last row of a part winning, and written
as Parquet sorted by root key and writer. A root the run staged nothing for
keeps its parent's table.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any

from suthing import file_hash

from graflo.architecture.tables.aggregates import (
    AGGREGATE_COLUMNS,
    KEY,
    WRITER,
    Part,
)
from graflo.architecture.tables.layout import TablesLayout, vertex_stem
from graflo.architecture.tables.manifest import AggregateTable, TableFile
from graflo.hq.bulk.encode import read_rows, write_rows
from graflo.hq.bulk.stage import batch_name
from graflo.hq.tables.read import parquet_source, sql_ident, sql_list, sql_literal
from graflo.hq.tables.store import TablesStore

AGGREGATES_STAGE = "aggregates"
ROOT_FILE = "root.txt"
#: Rows per Parquet row group: small, so that a lookup by root key reads little.
ROW_GROUP_SIZE = 100_000

_STAGED_COLUMNS = {
    "b": "BIGINT",
    "i": "BIGINT",
    "deleted": "BOOLEAN",
    **AGGREGATE_COLUMNS,
}

Address = tuple[str, str]


class AggregateStaging:
    """The parts a run staged, per root type, in its staging directory."""

    def __init__(self, staging_dir: Path) -> None:
        self.root = Path(staging_dir) / AGGREGATES_STAGE
        self._overlay: dict[str, dict[Address, Part | None]] | None = None

    def stage(self, root: str, parts: Iterable[Part], seq: Sequence[int]) -> None:
        """Stage *parts* of *root*, replacing each part the run or the parent holds."""
        self._write(root, [(p.address, p) for p in parts], seq)

    def delete(
        self, root: str, addresses: Iterable[Address], seq: Sequence[int]
    ) -> None:
        """Stage deleting the parts of *root* at *addresses* (root key, writer)."""
        self._write(root, [(a, None) for a in addresses], seq)

    def _write(
        self, root: str, rows: list[tuple[Address, Part | None]], seq: Sequence[int]
    ) -> None:
        if not rows:
            return
        directory = self._declare(root)
        batch = seq[2]
        write_rows(
            directory / batch_name(seq),
            (_staged_line(batch, i, a, p) for i, (a, p) in enumerate(rows)),
        )
        if self._overlay is not None:
            held = self._overlay.setdefault(root, {})
            for address, part in rows:
                held[address] = part

    def _declare(self, root: str) -> Path:
        directory = self.root / vertex_stem(root)
        name = directory / ROOT_FILE
        if not name.exists():
            directory.mkdir(parents=True, exist_ok=True)
            tmp = name.with_name(ROOT_FILE + ".tmp")
            tmp.write_text(root)
            tmp.replace(name)
        return directory

    def roots(self) -> dict[str, list[Path]]:
        """Per root type the run staged parts of, its staged files in order."""
        out: dict[str, list[Path]] = {}
        if not self.root.is_dir():
            return out
        for directory in sorted(self.root.iterdir()):
            name = directory / ROOT_FILE
            files = sorted(directory.glob("*.jsonl.zst"))
            if name.exists() and files:
                out[name.read_text()] = files
        return out

    def overlay(self, root: str) -> dict[Address, Part | None]:
        """The run's last word on each part of *root* it staged: the part, or ``None`` if deleted."""
        if self._overlay is None:
            self._overlay = {}
            for name, files in self.roots().items():
                held = self._overlay.setdefault(name, {})
                for path in files:
                    for row in read_rows(path):
                        held[(row[KEY], row[WRITER])] = (
                            None if row["deleted"] else Part.from_row(row)
                        )
        return self._overlay.get(root, {})

    def forget(self) -> None:
        """Drop the in-memory overlay: the files changed under it."""
        self._overlay = None


def _staged_line(batch: int, i: int, address: Address, part: Part | None) -> bytes:
    if part is None:
        row: dict[str, Any] = {KEY: address[0], WRITER: address[1], "hash": None}
    else:
        row = part.row()
    row.update(b=batch, i=i, deleted=part is None)
    return (json.dumps(row, separators=(",", ":"), ensure_ascii=False) + "\n").encode()


def read_parts(
    con: Any,
    store: TablesStore,
    table: AggregateTable | None,
    keys: Collection[str],
) -> Iterator[Part]:
    """The parts *table* holds for the root keys *keys*."""
    if table is None or not table.files or not keys:
        return
    names = ", ".join(sql_ident(c) for c in AGGREGATE_COLUMNS)
    cursor = con.execute(
        f"SELECT {names} FROM {parquet_source(store, table.files)} "
        f"WHERE {sql_ident(KEY)} IN (SELECT unnest(?::VARCHAR[]))",
        [sorted(keys)],
    )
    columns = list(AGGREGATE_COLUMNS)
    while batch := cursor.fetchmany(10_000):
        for values in batch:
            yield Part.from_row(dict(zip(columns, values, strict=True)))


def write_aggregate_table(
    con: Any,
    store: TablesStore,
    parent: AggregateTable | None,
    staged: list[Path],
    out: Path,
) -> None:
    """Write *parent*'s parts with the *staged* rows over them to the Parquet file *out*."""
    names = ", ".join(sql_ident(c) for c in AGGREGATE_COLUMNS)
    spec = (
        "{"
        + ", ".join(
            f"{sql_literal(c)}: {sql_literal(t)}" for c, t in _STAGED_COLUMNS.items()
        )
        + "}"
    )
    key, writer = sql_ident(KEY), sql_ident(WRITER)
    last = (
        f"SELECT * FROM read_json({sql_list([str(p) for p in staged])}, "
        f"format = 'newline_delimited', compression = 'zstd', columns = {spec}) "
        f"QUALIFY row_number() OVER (PARTITION BY {key}, {writer} "
        "ORDER BY b DESC, i DESC) = 1"
    )
    kept = ""
    if parent is not None and parent.files:
        kept = (
            f"SELECT {names} FROM {parquet_source(store, parent.files)} AS p "
            f"WHERE NOT EXISTS (SELECT 1 FROM staged AS s WHERE s.{key} = p.{key} "
            f"AND s.{writer} = p.{writer}) UNION ALL "
        )
    query = (
        f"WITH staged AS ({last}) {kept}"
        f"SELECT {names} FROM staged WHERE NOT deleted ORDER BY {key}, {writer}"
    )
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name(out.name + ".tmp")
    con.execute(
        f"COPY ({query}) TO {sql_literal(str(tmp))} (FORMAT PARQUET, "
        f"COMPRESSION ZSTD, ROW_GROUP_SIZE {ROW_GROUP_SIZE})"
    )
    tmp.replace(out)


def aggregate_entry(con: Any, local: Path, part: str) -> AggregateTable:
    """The manifest entry of the aggregate table written to *local*, served at *part*."""
    rows = int(
        con.execute(
            f"SELECT count(*) FROM read_parquet({sql_literal(str(local))})"
        ).fetchone()[0]
    )
    return AggregateTable(
        files=[TableFile(path=part, rows=rows, sha256=file_hash(local))], rows=rows
    )


def aggregate_part(snapshot_id: str, root: str) -> str:
    """The path of *root*'s aggregate table in version *snapshot_id*."""
    return TablesLayout.aggregate_part(snapshot_id, root, 0)


__all__ = [
    "AGGREGATES_STAGE",
    "AggregateStaging",
    "aggregate_entry",
    "aggregate_part",
    "read_parts",
    "write_aggregate_table",
]
