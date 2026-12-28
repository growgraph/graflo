"""Read a graph-tables version back: its rows, and the graph they hold as batches.

Values come back as their column types define them: a ``timestamp`` as an
aware UTC ``datetime``, a UUID as its text. :func:`iter_version` turns a
version into :class:`GraphContainer` batches of logical documents, every
vertex type first and then every edge, so a writer always finds an edge's
endpoints. A null field is left out of its document: a version row holds the
element's whole state, and null means the field is not set.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Collection, Iterator, Mapping
from typing import Any

from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.tables.contract import (
    HASH,
    KEY,
    SOURCE_PREFIX,
    TARGET_PREFIX,
)
from graflo.architecture.tables.manifest import TableFile
from graflo.architecture.tables.types import duckdb_type, parse_column_type
from graflo.hq.tables.store import TablesStore

_FETCH = 10_000
_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)


def read_table(
    con: Any,
    store: TablesStore,
    files: list[TableFile],
    columns: Mapping[str, str],
    keys: Collection[str] | None = None,
) -> Iterator[dict[str, Any]]:
    """The rows of a table's Parquet *files*, values as the column types define them.

    With *keys*, only the rows whose ``_key`` is one of them.
    """
    sql = f"SELECT {typed_select(columns)} FROM {parquet_source(store, files)}"
    params: list[Any] = []
    if keys is not None:
        sql += f" WHERE {sql_ident(KEY)} IN (SELECT unnest(?::VARCHAR[]))"
        params.append(sorted(keys))
    yield from query_rows(con, sql, columns, params=params)


def parquet_source(store: TablesStore, files: list[TableFile]) -> str:
    """A SQL table expression reading *files*."""
    return f"read_parquet({sql_list([store.url(f.path) for f in files])})"


def typed_select(columns: Mapping[str, str], alias: str | None = None) -> str:
    """A select list of *columns*, from table *alias* if given, as :func:`query_rows` reads them.

    A timestamp is selected as microseconds since the epoch, which every
    DuckDB client reads alike.
    """
    prefix = "" if alias is None else f"{alias}."
    select = []
    for name, type_text in columns.items():
        column = prefix + sql_ident(name)
        kind, is_list = parse_column_type(type_text)
        if kind.value == "timestamp":
            column = (
                f"list_transform({column}, lambda x: epoch_us(x))"
                if is_list
                else f"epoch_us({column})"
            )
        select.append(f"{column} AS {sql_ident(name)}")
    return ", ".join(select)


def project_columns(
    own: Mapping[str, str], columns: Mapping[str, str], alias: str
) -> str:
    """Select *columns* from a table holding *own*, as their types; a column it lacks is null."""

    def one(column: str, text: str) -> str:
        name = sql_ident(column)
        if column not in own:
            return f"NULL::{duckdb_type(text)} AS {name}"
        if own[column] == text:
            return f"{alias}.{name}"
        return f"CAST({alias}.{name} AS {duckdb_type(text)}) AS {name}"

    return ", ".join(one(c, t) for c, t in columns.items())


def query_rows(
    con: Any,
    sql: str,
    columns: Mapping[str, str],
    extra: tuple[str, ...] = (),
    *,
    params: list[Any] | None = None,
) -> Iterator[dict[str, Any]]:
    """The rows of *sql*, which selects *columns* by :func:`typed_select`, then *extra*.

    Values come back as the column types define them; *extra* columns as
    DuckDB gives them. *params* bind the query's ``?`` placeholders.
    """
    names = [*columns, *extra]
    timestamps = [
        name
        for name in columns
        if parse_column_type(columns[name])[0].value == "timestamp"
    ]
    cursor = con.execute(sql, params or [])
    while batch := cursor.fetchmany(_FETCH):
        for values in batch:
            row = dict(zip(names, values, strict=True))
            for name in timestamps:
                row[name] = _from_epoch(row[name])
            yield row


def row_fields(row: Mapping[str, Any]) -> dict[str, Any]:
    """A table row's non-null fields: what an upsert of it would set."""
    return {
        name: value
        for name, value in row.items()
        if value is not None
        and name not in (KEY, HASH)
        and not name.startswith((SOURCE_PREFIX, TARGET_PREFIX))
    }


def endpoints(row: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """An edge row's source and target identity documents, from its endpoint columns."""
    source = {
        name[len(SOURCE_PREFIX) :]: value
        for name, value in row.items()
        if name.startswith(SOURCE_PREFIX)
    }
    target = {
        name[len(TARGET_PREFIX) :]: value
        for name, value in row.items()
        if name.startswith(TARGET_PREFIX)
    }
    return source, target


def iter_version(
    store: TablesStore, snapshot_id: str, batch_size: int
) -> Iterator[GraphContainer]:
    """The graph version *snapshot_id* holds, as batches of at most *batch_size* rows.

    Every vertex table comes before any edge table; each batch holds rows of
    one table only.
    """
    snapshot = store.snapshot(snapshot_id)
    con = store.connect()
    try:
        for name, table in snapshot.vertices.items():
            if not table.files:
                continue
            batch: list[dict[str, Any]] = []
            for row in read_table(con, store, table.files, table.columns):
                batch.append(row_fields(row))
                if len(batch) == batch_size:
                    yield GraphContainer(vertices={name: batch})
                    batch = []
            if batch:
                yield GraphContainer(vertices={name: batch})
        for table in snapshot.edges.values():
            if not table.files:
                continue
            edge_id = (table.source, table.target, table.relation)
            rows: list[tuple[dict[str, Any], dict[str, Any], dict[str, Any]]] = []
            for row in read_table(con, store, table.files, table.columns):
                source, target = endpoints(row)
                rows.append((source, target, row_fields(row)))
                if len(rows) == batch_size:
                    yield GraphContainer(edges={edge_id: rows})
                    rows = []
            if rows:
                yield GraphContainer(edges={edge_id: rows})
    finally:
        con.close()


def sql_ident(name: str) -> str:
    """A SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def sql_literal(text: str) -> str:
    """A SQL string literal."""
    return "'" + text.replace("'", "''") + "'"


def sql_list(items: list[str]) -> str:
    """A SQL list of string literals."""
    return "[" + ", ".join(sql_literal(i) for i in items) + "]"


def _from_epoch(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, list):
        return [_from_epoch(v) for v in value]
    return _EPOCH + dt.timedelta(microseconds=int(value))
