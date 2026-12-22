"""A graph as a reader sees it: a version, and an open run's writes over it, read by DuckDB.

A committed version is read straight from its Parquet tables. A run's writes
are its *delta*: the run's staged rows folded with the parent rows of the
keys they touch (:func:`touched_keys`), written as small typed Parquet tables
the way a version's tables are written, plus what the run deleted. A table
of the view is the version's rows the delta does not replace or delete, then
the delta's rows, so a read after a write costs what the run wrote, not what
the version holds.

Every row is read through one decoder (:func:`~graflo.hq.tables.read.query_rows`)
and addressed by its ``_key``, the typed key of its identity
(:func:`~graflo.util.typed_values.typed_key`). An edge is found by an
endpoint's address through the endpoint's typed key columns (``_src_*``,
``_dst_*``): an edge table is sorted by its source's, so a lookup by source
reads only the row groups that hold it, and its index by target
(``EdgeTable.by_target``: ``_key``, ``_dst_*`` and the edge's zones, sorted by
``_dst_*``) serves a lookup by target in the same way (:meth:`VersionView.edge_ends`).
"""

from __future__ import annotations

import datetime as dt
import json
import shutil
from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass, field
from functools import cached_property
from pathlib import Path
from typing import Any

from graflo.architecture.evolution.aspects.access.plan import ACCESS_ZONES
from graflo.architecture.graph_types import EdgeId
from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.contract import (
    KEY,
    SOURCE_PREFIX,
    TARGET_PREFIX,
    TablesContract,
    is_reserved,
    tables_contract,
)
from graflo.architecture.tables.layout import edge_table_name, vertex_table_name
from graflo.architecture.tables.manifest import EdgeTable, TableEntry
from graflo.architecture.tables.types import duckdb_type
from graflo.hq.bulk.encode import read_rows
from graflo.hq.bulk.fold import FoldCounts
from graflo.hq.bulk.stage import STAGE, TYPE_FILE, staged_runs
from graflo.hq.tables.emit import PARENT_FILE, TouchedKeys, write_run_table
from graflo.hq.tables.read import (
    endpoints,
    parquet_source,
    query_rows,
    row_fields,
    sql_ident,
    sql_literal,
    typed_select,
)
from graflo.hq.tables.store import TablesStore
from graflo.util.typed_values import edge_ends

VIEW_DIR = "view"

#: A condition and its parameters, as :func:`~graflo.hq.tables.filters.render_filter` gives it.
Condition = tuple[str, list[Any]]


@dataclass
class Tombstones:
    """What a run deleted: vertex keys per type, edge keys and endpoint pairs per edge.

    Per ``merge: replace`` edge, also the sources it wrote: their parent rows
    to other targets went with the write.
    """

    vertices: dict[str, set[str]] = field(default_factory=dict)
    edge_keys: dict[EdgeId, set[str]] = field(default_factory=dict)
    pairs: dict[EdgeId, set[tuple[str, str]]] = field(default_factory=dict)
    replaced: dict[EdgeId, set[str]] = field(default_factory=dict)


@dataclass
class Delta:
    """A run's writes, as files under its staging directory's ``view/``.

    Per table, the folded rows of the keys the run touched and their columns;
    per vertex type and edge, the keys (and endpoint pairs) it deleted; per
    ``merge: replace`` edge, the sources whose parent rows it replaced.
    """

    vertices: dict[str, tuple[Path, dict[str, str]]] = field(default_factory=dict)
    edges: dict[EdgeId, tuple[Path, dict[str, str]]] = field(default_factory=dict)
    deleted: dict[str, Path] = field(default_factory=dict)
    deleted_edges: dict[EdgeId, Path] = field(default_factory=dict)
    deleted_pairs: dict[EdgeId, Path] = field(default_factory=dict)
    replaced_sources: dict[EdgeId, Path] = field(default_factory=dict)


def touched_keys(staging_dir: Path) -> tuple[TouchedKeys, Tombstones]:
    """The parent rows a fold of the run's staged rows needs, and what the run deleted.

    Read from the staged rows themselves, never the parent's: the cost is the
    run's.
    """
    touched = TouchedKeys()
    deleted = Tombstones()
    for slot, run in staged_runs(staging_dir):
        rows = _staged_rows(Path(staging_dir) / STAGE / slot)
        if run.kind == "vertex":
            name = str(run.name)
            keys = touched.vertices.setdefault(name, set())
            for row in rows:
                keys.add(row["key"])
                if row.get("deleted") == "key":
                    deleted.vertices.setdefault(name, set()).add(row["key"])
            continue
        assert run.edge_id is not None
        edge_id: EdgeId = tuple(run.edge_id)  # type: ignore[assignment]
        source, target, _ = edge_id
        keys = touched.edges.setdefault(edge_id, set())
        for row in rows:
            kind = row.get("deleted")
            if kind == "pair":
                deleted.pairs.setdefault(edge_id, set()).add((row["skey"], row["tkey"]))
                continue
            keys.add(row["key"])
            if kind == "key":
                deleted.edge_keys.setdefault(edge_id, set()).add(row["key"])
                continue
            if run.single_valued:
                deleted.replaced.setdefault(edge_id, set()).add(row["skey"])
            touched.vertices.setdefault(source, set()).add(row["skey"])
            touched.vertices.setdefault(target, set()).add(row["tkey"])
    return touched, deleted


def _staged_rows(slot_dir: Path) -> Iterator[dict[str, Any]]:
    for path in sorted(slot_dir.iterdir()):
        if path.name in (TYPE_FILE, PARENT_FILE) or not path.is_file():
            continue
        yield from read_rows(path)


def write_delta(
    store: TablesStore,
    schema: Schema,
    staging_dir: Path,
    counts: FoldCounts,
    deleted: Tombstones,
) -> Delta:
    """Write the folded tables of *counts* and the run's deletes under ``view/``.

    *schema* types every column, the run's inferred types included; *store*
    gives the connection.

    Raises:
        ValueError: A row does not fit the tables, as a commit would refuse it.
    """
    root = Path(staging_dir) / VIEW_DIR
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    contract = tables_contract(schema.model_copy(deep=True))
    delta = Delta()
    con = store.connect()
    try:
        for run in counts.runs:
            path = root / f"{run.slot}.parquet"
            columns = write_run_table(con, staging_dir, run, contract, path)
            if run.type.kind == "vertex":
                delta.vertices[str(run.type.name)] = (path, columns)
            else:
                assert run.type.edge_id is not None
                delta.edges[tuple(run.type.edge_id)] = (path, columns)  # type: ignore[index]
        for position, (name, keys) in enumerate(sorted(deleted.vertices.items())):
            delta.deleted[name] = _keys_file(
                con, root / f"del-v{position}.parquet", keys
            )
        for position, (edge_id, keys) in enumerate(deleted.edge_keys.items()):
            delta.deleted_edges[edge_id] = _keys_file(
                con, root / f"del-e{position}.parquet", keys
            )
        for position, (edge_id, sources) in enumerate(deleted.replaced.items()):
            delta.replaced_sources[edge_id] = _keys_file(
                con, root / f"rep-e{position}.parquet", sources
            )
        for position, (edge_id, pairs) in enumerate(deleted.pairs.items()):
            path = root / f"del-p{position}.parquet"
            ordered = sorted(pairs)
            con.execute(
                f"COPY (SELECT unnest(?::VARCHAR[]) AS s, unnest(?::VARCHAR[]) AS t) "
                f"TO {sql_literal(str(path))} (FORMAT PARQUET)",
                [[s for s, _ in ordered], [t for _, t in ordered]],
            )
            delta.deleted_pairs[edge_id] = path
    finally:
        con.close()
    return delta


def _keys_file(con: Any, path: Path, keys: Collection[str]) -> Path:
    con.execute(
        f"COPY (SELECT unnest(?::VARCHAR[]) AS key) TO {sql_literal(str(path))} "
        "(FORMAT PARQUET)",
        [sorted(keys)],
    )
    return path


@dataclass
class _Table:
    """One table of a view: its typed columns and the SQL relation of its rows."""

    columns: dict[str, str]
    sql: str

    @property
    def fields(self) -> dict[str, str]:
        """The columns a row's document holds: neither reserved nor an endpoint."""
        return {c: t for c, t in self.columns.items() if not is_reserved(c)}


class VersionView:
    """Version *snapshot_id* of *store* (none: an empty graph), with a run's *delta* over it.

    *schema* is the schema the rows are typed by; a reader may take it as the
    stored schema.
    """

    def __init__(
        self,
        store: TablesStore,
        snapshot_id: str | None,
        schema: Schema | None,
        delta: Delta | None = None,
    ) -> None:
        self.store = store
        self.snapshot = store.snapshot(snapshot_id) if snapshot_id else None
        self.schema = schema
        self.delta = delta or Delta()

    @cached_property
    def contract(self) -> TablesContract | None:
        """The tables the view's schema gives; none without a schema."""
        if self.schema is None:
            return None
        return tables_contract(self.schema.model_copy(deep=True))

    def identity(self, vertex: str) -> list[str] | None:
        """The identity properties whose typed key addresses a vertex of type *vertex*."""
        table = (
            self.contract.vertices.get(vertex_table_name(vertex))
            if self.contract is not None
            else None
        )
        return None if table is None else list(table.identity)

    # -- tables -------------------------------------------------------------

    def vertex_table(self, name: str) -> _Table | None:
        """The table of vertex type *name*; none when the view holds no rows of it."""
        entry = (
            self.snapshot.vertices.get(vertex_table_name(name))
            if self.snapshot
            else None
        )
        replaced = self.delta.vertices.get(name)
        excluded = []
        if replaced is not None:
            excluded.append(_not_in("b." + sql_ident(KEY), replaced[0], KEY))
        deleted = self.delta.deleted.get(name)
        if deleted is not None:
            excluded.append(_not_in("b." + sql_ident(KEY), deleted, "key"))
        return self._table(entry, replaced, excluded)

    def edge_table(self, edge_id: EdgeId, *, by_target: bool = False) -> _Table | None:
        """The table of the concrete edge *edge_id*; none when the view holds no rows of it.

        With *by_target*, the version's rows are read from the table's index by
        target where it has one, with only the index's columns.
        """
        entry: TableEntry | None = (
            self.snapshot.edges.get(edge_table_name(edge_id)) if self.snapshot else None
        )
        if by_target and isinstance(entry, EdgeTable) and entry.by_target:
            kept = (KEY, *entry.target_key, ACCESS_ZONES)
            entry = TableEntry(
                files=entry.by_target,
                rows=entry.rows,
                columns={c: t for c, t in entry.columns.items() if c in kept},
            )
        replaced = self.delta.edges.get(edge_id)
        key = "b." + sql_ident(KEY)
        excluded = []
        if replaced is not None:
            excluded.append(_not_in(key, replaced[0], KEY))
        if (path := self.delta.deleted_edges.get(edge_id)) is not None:
            excluded.append(_not_in(key, path, "key"))
        source, target, _ = edge_id
        ends = [
            (0, self.delta.deleted.get(source)),
            (1, self.delta.deleted.get(target)),
            # A replace edge's parent rows of a source the run wrote gave way to it.
            (0, self.delta.replaced_sources.get(edge_id)),
        ]
        for position, path in ends:
            if path is not None:
                excluded.append(
                    f"json_extract({key}, '$[{position}]') NOT IN "
                    f"(SELECT json(key) FROM read_parquet({sql_literal(str(path))}))"
                )
        if (path := self.delta.deleted_pairs.get(edge_id)) is not None:
            excluded.append(
                f"NOT EXISTS (SELECT 1 FROM read_parquet({sql_literal(str(path))}) p "
                f"WHERE json(p.s) = json_extract({key}, '$[0]') "
                f"AND json(p.t) = json_extract({key}, '$[1]'))"
            )
        return self._table(entry, replaced, excluded)

    def _table(
        self,
        entry: TableEntry | None,
        replaced: tuple[Path, dict[str, str]] | None,
        excluded: list[str],
    ) -> _Table | None:
        columns: dict[str, str] = {}
        if entry is not None:
            columns.update(entry.columns)
        if replaced is not None:
            columns.update(replaced[1])
        parts = []
        if entry is not None and entry.files:
            where = f" WHERE {' AND '.join(excluded)}" if excluded else ""
            parts.append(
                f"SELECT {_project(entry.columns, columns, 'b')} "
                f"FROM {parquet_source(self.store, entry.files)} b{where}"
            )
        if replaced is not None:
            parts.append(
                f"SELECT {_project(replaced[1], columns, 'd')} "
                f"FROM read_parquet({sql_literal(str(replaced[0]))}) d"
            )
        if not parts:
            return None
        return _Table(columns=columns, sql=" UNION ALL ".join(parts))

    def edge_ids(self) -> list[EdgeId]:
        """Every concrete edge the view holds a table of."""
        found: set[EdgeId] = set(self.delta.edges)
        if self.snapshot is not None:
            found |= {
                (e.source, e.target, e.relation) for e in self.snapshot.edges.values()
            }
        return sorted(found, key=lambda e: (e[0], e[1], e[2] or ""))

    # -- rows ---------------------------------------------------------------

    def vertex_records(
        self,
        name: str,
        *,
        where: Condition | None = None,
        keys: Collection[str] | None = None,
        limit: int | None = None,
    ) -> Iterator[dict[str, Any]]:
        """The documents of vertex type *name*.

        Args:
            where: A condition over the table's columns.
            keys: Only the vertices at these addresses.
            limit: At most this many.
        """
        table = self.vertex_table(name)
        if table is None:
            return
        conditions, params = _conditions(where)
        if keys is not None:
            conditions.append(f"{sql_ident(KEY)} IN (SELECT unnest(?::VARCHAR[]))")
            params.append(sorted(keys))
        for row in self._rows(table, conditions, params, limit):
            yield row_fields(row)

    def edge_records(
        self,
        edge_id: EdgeId,
        *,
        where: Condition | None = None,
        sources: Collection[str] | None = None,
        targets: Collection[str] | None = None,
        limit: int | None = None,
    ) -> Iterator[list[dict[str, Any]]]:
        """The edges of *edge_id* as ``[source, target, properties]``.

        Args:
            where: A condition over the table's columns.
            sources: Only edges from vertices at these addresses.
            targets: Only edges to vertices at these addresses.
            limit: At most this many.
        """
        table = self.edge_table(edge_id)
        if table is None:
            return
        conditions, params = _conditions(where)
        for position, prefix, wanted in (
            (0, SOURCE_PREFIX, sources),
            (1, TARGET_PREFIX, targets),
        ):
            if wanted is not None:
                condition, values = _endpoint_condition(
                    table.columns, prefix, position, wanted
                )
                conditions.append(condition)
                params.extend(values)
        for row in self._rows(table, conditions, params, limit):
            source, target = endpoints(row)
            yield [source, target, row_fields(row)]

    def edge_ends(
        self,
        edge_id: EdgeId,
        end: int,
        addresses: Collection[str],
        *,
        zones: bool = False,
    ) -> Iterator[tuple[str, str, list[str] | None]]:
        """``(edge key, end address, zones)`` of each edge of *edge_id* whose end *end* is at *addresses*.

        *end* is 0 for the source, 1 for the target. Only the key and zone
        columns are read: a source from the table, sorted by source; a target
        from the table's index by target. The zones are ``None`` unless *zones*
        and the edge declares them.
        """
        table = self.edge_table(edge_id, by_target=end == 1)
        if table is None or not addresses:
            return
        prefix = SOURCE_PREFIX if end == 0 else TARGET_PREFIX
        condition, params = _endpoint_condition(table.columns, prefix, end, addresses)
        zoned = zones and ACCESS_ZONES in table.columns
        selected = sql_ident(KEY) + (f", {sql_ident(ACCESS_ZONES)}" if zoned else "")
        sql = f"SELECT {selected} FROM ({table.sql}) t WHERE {condition}"
        con = self.store.connect()
        try:
            cursor = con.execute(sql, params)
            while batch := cursor.fetchmany(10_000):
                for row in batch:
                    key = row[0]
                    yield (
                        key,
                        edge_ends(key)[end],
                        (list(row[1] or []) if zoned else None),
                    )
        finally:
            con.close()

    def _rows(
        self,
        table: _Table,
        conditions: list[str],
        params: list[Any],
        limit: int | None,
    ) -> Iterator[dict[str, Any]]:
        sql = f"SELECT {typed_select(table.columns)} FROM ({table.sql}) t"
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        if limit is not None:
            sql += f" LIMIT {int(limit)}"
        con = self.store.connect()
        try:
            yield from query_rows(con, sql, table.columns, params=params)
        finally:
            con.close()


def _endpoint_condition(
    columns: Mapping[str, str], prefix: str, position: int, addresses: Collection[str]
) -> Condition:
    """Edges whose endpoint at *position* has one of *addresses*, by its key columns.

    The typed columns *prefix* names are compared, never the JSON of ``_key``,
    so the scan can skip row groups. An address with an absent member (a
    composite key upserted in part) is matched by ``_key`` instead, as a typed
    comparison never equals null.
    """
    names = [c for c in columns if c.startswith(prefix)]
    decoded = [json.loads(a) for a in sorted(addresses)]
    if not decoded:
        return "false", []
    if not names or any(
        len(members) != len(names) or any(m is None for m in members)
        for members in decoded
    ):
        by_key = (
            f"json_extract({sql_ident(KEY)}, '$[{position}]') IN "
            "(SELECT json(k) FROM (SELECT unnest(?::VARCHAR[]) AS k))"
        )
        return by_key, [sorted(addresses)]
    lists = [f"unnest(?::{duckdb_type(columns[name])}[])" for name in names]
    params = [
        [_member_value(members[i]) for members in decoded] for i in range(len(names))
    ]
    if len(names) == 1:
        return f"{sql_ident(names[0])} IN (SELECT {lists[0]})", params
    tuple_ = ", ".join(sql_ident(n) for n in names)
    return f"({tuple_}) IN (SELECT {', '.join(lists)})", params


def _member_value(member: list[Any]) -> Any:
    """The value a :func:`~graflo.util.typed_values.key_member` keys."""
    kind, value = member
    if kind == "t":
        return dt.datetime.fromisoformat(value)
    if kind == "d":
        return dt.date.fromisoformat(value)
    if kind == "h":
        return dt.time.fromisoformat(value)
    return value


def _conditions(where: Condition | None) -> tuple[list[str], list[Any]]:
    if where is None:
        return [], []
    condition, params = where
    return [condition], list(params)


def _not_in(column: str, path: Path, key: str) -> str:
    return (
        f"{column} NOT IN (SELECT {sql_ident(key)} FROM "
        f"read_parquet({sql_literal(str(path))}))"
    )


def _project(own: Mapping[str, str], columns: Mapping[str, str], alias: str) -> str:
    """Select *columns* from a table holding *own*; a column it lacks is null."""
    return ", ".join(
        f"{alias}.{sql_ident(c)}"
        if c in own
        else f"NULL::{duckdb_type(t)} AS {sql_ident(c)}"
        for c, t in columns.items()
    )


__all__ = [
    "VIEW_DIR",
    "Condition",
    "Delta",
    "Tombstones",
    "VersionView",
    "touched_keys",
    "write_delta",
]
