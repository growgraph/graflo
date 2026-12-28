"""Stage, read and write the store's own tables of a graph-tables version.

Two families (:class:`Book`): the aggregate tables, one row per part and one
table per root type, and the support tables, one row per support and one table
per derived type. A run stages rows and row deletions under its staging
directory, one file per call: ``<family>/<table>/<batch>.jsonl.zst``, named so
that files sort in the order they were staged. A read during the run sees the
parent's table with the staged rows over it. At the commit each table's staged
rows are merged with its parent's table, the last row of an address winning,
and written as Parquet sorted by its address. A table the run staged nothing
for keeps its parent's.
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
    ROOT,
    ROOT_KEY,
    SUPPORT_COLUMNS,
    WRITER,
    Part,
    Support,
)
from graflo.architecture.tables.layout import (
    AGGREGATES_DIR,
    SUPPORTS_DIR,
    TablesLayout,
    vertex_stem,
)
from graflo.architecture.tables.manifest import AggregateTable, TableFile
from graflo.hq.bulk.encode import RowBuffer, put_rows, read_rows
from graflo.hq.bulk.stage import batch_name
from graflo.hq.tables.read import parquet_source, sql_ident, sql_list, sql_literal
from graflo.hq.tables.store import TablesStore

AGGREGATES_STAGE = "aggregates"
SUPPORTS_STAGE = "supports"
ROOT_FILE = "root.txt"
#: Rows per Parquet row group: small, so that a lookup by root key reads little.
ROW_GROUP_SIZE = 100_000

Address = tuple[str, ...]
Row = Part | Support


class Book:
    """One family of the store's own tables: its columns, address and directories."""

    __slots__ = ("address", "columns", "directory", "row_type", "stage")

    def __init__(
        self,
        stage: str,
        directory: str,
        columns: dict[str, str],
        address: tuple[str, ...],
        row_type: type[Part | Support],
    ) -> None:
        self.stage = stage
        self.directory = directory
        self.columns = columns
        self.address = address
        self.row_type = row_type

    def staged_columns(self) -> dict[str, str]:
        return {"b": "BIGINT", "i": "BIGINT", "deleted": "BOOLEAN", **self.columns}

    def part(self, snapshot_id: str, name: str) -> str:
        """The path of table *name* of this family in version *snapshot_id*."""
        return TablesLayout.book_part(snapshot_id, self.directory, name, 0)


#: Per root type, one row per part.
PARTS = Book(AGGREGATES_STAGE, AGGREGATES_DIR, AGGREGATE_COLUMNS, (KEY, WRITER), Part)
#: Per derived type, one row per support.
SUPPORTS = Book(
    SUPPORTS_STAGE,
    SUPPORTS_DIR,
    SUPPORT_COLUMNS,
    (KEY, WRITER, ROOT, ROOT_KEY),
    Support,
)
BOOKS = (PARTS, SUPPORTS)


class AggregateStaging:
    """The rows a run staged of one family (*book*), per table, in its staging directory."""

    def __init__(self, staging_dir: Path, book: Book = PARTS) -> None:
        self.book = book
        self.root = Path(staging_dir) / book.stage
        # Per table, per first address column (the key), the row at each address.
        self._overlay: dict[str, dict[str, dict[Address, Any]]] | None = None
        #: When set, rows are held there instead of written (a run's group).
        self.buffer: RowBuffer | None = None

    def stage(self, root: str, rows: Iterable[Row], seq: Sequence[int]) -> None:
        """Stage *rows* of table *root*, replacing each row the run or the parent holds."""
        self._write(root, [(r.address, r) for r in rows], seq)

    def delete(
        self, root: str, addresses: Iterable[Address], seq: Sequence[int]
    ) -> None:
        """Stage deleting the rows of table *root* at *addresses*."""
        self._write(root, [(tuple(a), None) for a in addresses], seq)

    def _write(
        self, root: str, rows: list[tuple[Address, Row | None]], seq: Sequence[int]
    ) -> None:
        if not rows:
            return
        directory = self._declare(root)
        batch = seq[2]
        put_rows(
            directory / batch_name(seq),
            (_staged_line(self.book, batch, i, a, r) for i, (a, r) in enumerate(rows)),
            self.buffer,
        )
        if self._overlay is not None:
            held = self._overlay.setdefault(root, {})
            for address, part in rows:
                held.setdefault(address[0], {})[address] = part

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
        """Per table the run staged rows of, its staged files in order."""
        out: dict[str, list[Path]] = {}
        if not self.root.is_dir():
            return out
        for directory in sorted(self.root.iterdir()):
            name = directory / ROOT_FILE
            files = sorted(directory.glob("*.jsonl.zst"))
            if name.exists() and files:
                out[name.read_text()] = files
        return out

    def overlay(self, root: str) -> dict[Address, Any]:
        """The run's last word on each row of table *root* it staged: the row, or ``None`` if deleted."""
        return {
            address: row
            for by_address in self._held(root).values()
            for address, row in by_address.items()
        }

    def at(self, root: str, keys: Iterable[str]) -> Iterator[tuple[Address, Any]]:
        """As :meth:`overlay`, for the rows of table *root* keyed by *keys* only."""
        held = self._held(root)
        for key in keys:
            yield from held.get(key, {}).items()

    def load(self) -> None:
        """Read the staged rows into memory, so later writes held in a buffer are seen."""
        self._held("")

    def _held(self, root: str) -> dict[str, dict[Address, Any]]:
        if self._overlay is None:
            self._overlay = {}
            book = self.book
            for name, files in self.roots().items():
                held = self._overlay.setdefault(name, {})
                for path in files:
                    for row in read_rows(path):
                        address = tuple(row[c] for c in book.address)
                        held.setdefault(address[0], {})[address] = (
                            None if row["deleted"] else book.row_type.from_row(row)
                        )
        return self._overlay.get(root, {})

    def forget(self) -> None:
        """Drop the in-memory overlay: the files changed under it."""
        self._overlay = None


def _staged_line(
    book: Book, batch: int, i: int, address: Address, item: Row | None
) -> bytes:
    if item is None:
        row: dict[str, Any] = dict(zip(book.address, address, strict=True))
    else:
        row = item.row()
    row.update(b=batch, i=i, deleted=item is None)
    return (json.dumps(row, separators=(",", ":"), ensure_ascii=False) + "\n").encode()


def read_parts(
    con: Any,
    store: TablesStore,
    table: AggregateTable | None,
    keys: Collection[str] | None = None,
) -> Iterator[Part]:
    """The parts *table* holds for the root keys *keys*, or every part."""
    for row in _read(con, store, PARTS, table, keys):
        assert isinstance(row, Part)
        yield row


def read_supports(
    con: Any,
    store: TablesStore,
    table: AggregateTable | None,
    *,
    containing: str | None = None,
) -> Iterator[Support]:
    """Every support *table* holds, only those whose key has the text *containing*."""
    for row in _read(con, store, SUPPORTS, table, None, containing=containing):
        assert isinstance(row, Support)
        yield row


def _read(
    con: Any,
    store: TablesStore,
    book: Book,
    table: AggregateTable | None,
    keys: Collection[str] | None,
    *,
    containing: str | None = None,
) -> Iterator[Row]:
    """The rows *table* (of *book*) holds, only those keyed by *keys*, or whose key
    has the text *containing*, when given."""
    if table is None or not table.files or (keys is not None and not keys):
        return
    names = ", ".join(sql_ident(c) for c in book.columns)
    query = f"SELECT {names} FROM {parquet_source(store, table.files)}"
    params: list[Any] = []
    if keys is not None:
        query += f" WHERE {sql_ident(KEY)} IN (SELECT unnest(?::VARCHAR[]))"
        params.append(sorted(keys))
    elif containing is not None:
        query += f" WHERE contains({sql_ident(KEY)}, ?)"
        params.append(containing)
    cursor = con.execute(query, params)
    columns = list(book.columns)
    while batch := cursor.fetchmany(10_000):
        for values in batch:
            yield book.row_type.from_row(dict(zip(columns, values, strict=True)))


def write_aggregate_table(
    con: Any,
    store: TablesStore,
    parent: AggregateTable | None,
    staged: list[Path],
    out: Path,
    book: Book = PARTS,
) -> None:
    """Write *parent*'s rows with the *staged* rows over them to the Parquet file *out*."""
    names = ", ".join(sql_ident(c) for c in book.columns)
    spec = (
        "{"
        + ", ".join(
            f"{sql_literal(c)}: {sql_literal(t)}"
            for c, t in book.staged_columns().items()
        )
        + "}"
    )
    address = ", ".join(sql_ident(c) for c in book.address)
    same = " AND ".join(f"s.{sql_ident(c)} = p.{sql_ident(c)}" for c in book.address)
    last = (
        f"SELECT * FROM read_json({sql_list([str(p) for p in staged])}, "
        f"format = 'newline_delimited', compression = 'zstd', columns = {spec}) "
        f"QUALIFY row_number() OVER (PARTITION BY {address} "
        "ORDER BY b DESC, i DESC) = 1"
    )
    kept = ""
    if parent is not None and parent.files:
        kept = (
            f"SELECT {names} FROM {parquet_source(store, parent.files)} AS p "
            f"WHERE NOT EXISTS (SELECT 1 FROM staged AS s WHERE {same}) UNION ALL "
        )
    query = (
        f"WITH staged AS ({last}) {kept}"
        f"SELECT {names} FROM staged WHERE NOT deleted ORDER BY {address}"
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
    "BOOKS",
    "PARTS",
    "SUPPORTS",
    "SUPPORTS_STAGE",
    "AggregateStaging",
    "Book",
    "aggregate_entry",
    "aggregate_part",
    "read_parts",
    "read_supports",
    "write_aggregate_table",
]
