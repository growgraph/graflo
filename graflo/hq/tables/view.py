"""A graph as a reader sees it: a version, and an open run's writes over it, read by DuckDB.

A committed version is read straight from its Parquet tables. A run's writes
are a stack of *layers* (:class:`Delta`) over it. A layer holds rows staged
since the layer below it, folded with the rows the view held at the keys they
touch (:func:`touched_keys`, :func:`stage_base`), written as small typed
Parquet tables the way a version's tables are written, plus what those rows
deleted. A table of the view is the version's rows no layer replaces or
deletes, then each layer's rows no later layer replaces or deletes. Layers
merge (:func:`merge_layers`) so the stack stays short. A run's view
(:class:`RunView`) folds a table when it is read, so a read after a write
costs what the run wrote to that table since it was last read, not what the
run or the version holds.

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

import copy
import datetime as dt
import json
import os
import shutil
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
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
from graflo.hq.bulk.encode import decode, dumps, encode, read_rows
from graflo.hq.bulk.fold import FoldCounts, folded_path
from graflo.hq.bulk.stage import REJECTS, STAGE, TYPE_FILE, Stager, staged_runs
from graflo.hq.tables.emit import (
    PARENT_FILE,
    PARENT_SEQ,
    TouchedKeys,
    TypeInference,
    edge_base_line,
    vertex_base_line,
    write_run_table,
)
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
    """One layer of a run's writes, as files under its staging directory's ``view/``.

    Per table, the folded rows of the keys the layer touched and their
    columns, and the values of its untyped fields as staged (by ``_key``, so a
    later layer re-stages them unchanged); per vertex type and edge, the keys
    (and endpoint pairs) it deleted; per ``merge: replace`` edge, the sources
    whose earlier rows it replaced. Its deletes apply to the version and the
    layers below it.
    """

    vertices: dict[str, tuple[Path, dict[str, str]]] = field(default_factory=dict)
    edges: dict[EdgeId, tuple[Path, dict[str, str]]] = field(default_factory=dict)
    deleted: dict[str, Path] = field(default_factory=dict)
    deleted_edges: dict[EdgeId, Path] = field(default_factory=dict)
    deleted_pairs: dict[EdgeId, Path] = field(default_factory=dict)
    replaced_sources: dict[EdgeId, Path] = field(default_factory=dict)
    staged_vertices: dict[str, Path] = field(default_factory=dict)
    staged_edges: dict[EdgeId, Path] = field(default_factory=dict)
    rows: int = 0
    """The rows and deletes folded into it, the measure layers are merged by."""
    root: Path | None = None
    """The directory holding its files."""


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
    *,
    into: Path | None = None,
    inference: TypeInference | None = None,
    contract: TablesContract | None = None,
) -> Delta:
    """Write the folded tables of *counts* and the deletes as a layer in *into*.

    *into* is ``view/`` under *staging_dir* by default; it is emptied first.
    *schema* types every column, the run's inferred types included; *contract*
    is its tables, when known; *store* gives the connection. With *inference*, the values of each table's untyped
    fields are kept as staged beside it.

    Raises:
        ValueError: A row does not fit the tables, as a commit would refuse it.
    """
    root = into if into is not None else Path(staging_dir) / VIEW_DIR
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    contract = contract or tables_contract(schema.model_copy(deep=True))
    delta = Delta(root=root)
    con = store.connect()
    try:
        for run in counts.runs:
            path = root / f"{run.slot}.parquet"
            columns = write_run_table(con, staging_dir, run, contract, path)
            delta.rows += run.folded
            if run.type.kind == "vertex":
                name = str(run.type.name)
                delta.vertices[name] = (path, columns)
                untyped = inference.untyped_vertex(name) if inference else []
                if untyped:
                    delta.staged_vertices[name] = _staged_values(
                        con, staging_dir, run.slot, untyped, root
                    )
            else:
                assert run.type.edge_id is not None
                edge_id: EdgeId = tuple(run.type.edge_id)  # type: ignore[assignment]
                delta.edges[edge_id] = (path, columns)
                untyped = inference.untyped_edge(edge_id) if inference else []
                if untyped:
                    delta.staged_edges[edge_id] = _staged_values(
                        con, staging_dir, run.slot, untyped, root
                    )
        delta.rows += sum(len(keys) for keys in deleted.vertices.values())
        delta.rows += sum(len(keys) for keys in deleted.edge_keys.values())
        delta.rows += sum(len(pairs) for pairs in deleted.pairs.values())
        delta.rows += sum(len(keys) for keys in deleted.replaced.values())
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


def _staged_values(
    con: Any, staging_dir: Path, slot: str, fields: list[str], root: Path
) -> Path:
    """Write the values of *fields* each folded row of *slot* holds, as staged, by ``_key``."""
    keys: list[str] = []
    values: list[str] = []
    path = folded_path(staging_dir, slot)
    for row in read_rows(path) if path.exists() else ():
        doc = row["doc"]
        held = {f: doc[f] for f in fields if doc.get(f) is not None}
        if held:
            keys.append(row["key"])
            values.append(json.dumps(encode(held), separators=(",", ":")))
    out = root / f"{slot}.staged.parquet"
    con.execute(
        f"COPY (SELECT unnest(?::VARCHAR[]) AS {sql_ident(KEY)}, "
        f"unnest(?::VARCHAR[]) AS v) TO {sql_literal(str(out))} (FORMAT PARQUET)",
        [keys, values],
    )
    return out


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
    """Version *snapshot_id* of *store* (none: an empty graph), with a run's *layers* over it.

    *schema* is the schema the rows are typed by; a reader may take it as the
    stored schema. Every level's columns are read as its types.
    """

    def __init__(
        self,
        store: TablesStore,
        snapshot_id: str | None,
        schema: Schema | None,
        layers: Sequence[Delta] = (),
        *,
        contract: TablesContract | None = None,
    ) -> None:
        self.store = store
        self.snapshot = store.snapshot(snapshot_id) if snapshot_id else None
        self.schema = schema
        self.layers = list(layers)
        self._contract = contract

    def over(
        self, schema: Schema, contract: TablesContract, layers: Sequence[Delta]
    ) -> VersionView:
        """This view's version under *layers*, typed by *schema*, whose tables are *contract*."""
        out = copy.copy(self)
        out.schema, out._contract, out.layers = schema, contract, list(layers)
        return out

    @property
    def contract(self) -> TablesContract | None:
        """The tables the view's schema gives; none without a schema."""
        if self._contract is None and self.schema is not None:
            self._contract = tables_contract(self.schema.model_copy(deep=True))
        return self._contract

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
        return self._table(
            entry,
            [layer.vertices.get(name) for layer in self.layers],
            lambda key, newer: _vertex_exclusions(key, name, newer),
            self._types(self._vertex_contract(name)),
        )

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
        return self._table(
            entry,
            [layer.edges.get(edge_id) for layer in self.layers],
            lambda key, newer: _edge_exclusions(key, edge_id, newer),
            self._types(self._edge_contract(edge_id)),
        )

    def _vertex_contract(self, name: str) -> Any:
        if self.contract is None:
            return None
        return self.contract.vertices.get(vertex_table_name(name))

    def _edge_contract(self, edge_id: EdgeId) -> Any:
        if self.contract is None:
            return None
        try:
            return self.contract.edge(edge_id)
        except KeyError:
            return None

    @staticmethod
    def _types(table: Any) -> dict[str, str]:
        """The column types of a contract *table*; none without one."""
        if table is None:
            return {}
        return {c.name: c.type for c in table.columns if c.type is not None}

    def _table(
        self,
        entry: TableEntry | None,
        levels: list[tuple[Path, dict[str, str]] | None],
        exclusions: Callable[[str, Sequence[Delta]], list[str]],
        types: Mapping[str, str],
    ) -> _Table | None:
        """The version's rows of a table, then each layer's, each without what a later level replaces.

        *levels* holds each layer's rows of the table (none where it has none);
        *exclusions* gives the conditions that keep a row of a level out of the
        layers above it; *types* the column types every level is read as.
        """
        columns: dict[str, str] = {}
        if entry is not None:
            columns.update(entry.columns)
        for level in levels:
            if level is not None:
                columns.update(level[1])
        columns = {c: types.get(c, t) for c, t in columns.items()}
        parts = []
        if entry is not None and entry.files:
            parts.append(
                f"SELECT {_project(entry.columns, columns, 'b')} "
                f"FROM {parquet_source(self.store, entry.files)} b"
                + _where(exclusions("b." + sql_ident(KEY), self.layers))
            )
        for index, level in enumerate(levels):
            if level is None:
                continue
            alias = f"d{index}"
            parts.append(
                f"SELECT {_project(level[1], columns, alias)} "
                f"FROM read_parquet({sql_literal(str(level[0]))}) {alias}"
                + _where(
                    exclusions(f"{alias}.{sql_ident(KEY)}", self.layers[index + 1 :])
                )
            )
        if not parts:
            return None
        return _Table(columns=columns, sql=" UNION ALL ".join(parts))

    def staged_values(
        self, kind: str, name: Any, keys: Collection[str]
    ) -> dict[str, dict[str, Any]]:
        """The untyped fields' values, as staged, of the rows at *keys* of a vertex type or edge.

        *kind* is ``vertex`` or ``edge``; *name* a vertex type or a concrete
        edge id. Read from the layers that hold each row; the version holds no
        untyped values.
        """
        sql = self._staged_sql(kind, name)
        if sql is None or not keys:
            return {}
        con = self.store.connect()
        try:
            rows = con.execute(
                f"SELECT k, v FROM ({sql}) WHERE k IN (SELECT unnest(?::VARCHAR[]))",
                [sorted(keys)],
            ).fetchall()
        finally:
            con.close()
        return {key: decode(json.loads(value)) for key, value in rows}

    def _staged_sql(self, kind: str, name: Any) -> str | None:
        parts = []
        for index, layer in enumerate(self.layers):
            if kind == "vertex":
                path = layer.staged_vertices.get(name)
                newer = _vertex_exclusions
            else:
                path = layer.staged_edges.get(name)
                newer = _edge_exclusions
            if path is None:
                continue
            alias = f"s{index}"
            key = f"{alias}.{sql_ident(KEY)}"
            parts.append(
                f"SELECT {key} AS k, {alias}.v AS v "
                f"FROM read_parquet({sql_literal(str(path))}) {alias}"
                + _where(newer(key, name, self.layers[index + 1 :]))
            )
        return " UNION ALL ".join(parts) if parts else None

    def edge_ids(self) -> list[EdgeId]:
        """Every concrete edge the view holds a table of."""
        found: set[EdgeId] = {e for layer in self.layers for e in layer.edges}
        if self.snapshot is not None:
            found |= {
                (e.source, e.target, e.relation) for e in self.snapshot.edges.values()
            }
        return sorted(found, key=lambda e: (e[0], e[1], e[2] or ""))

    # -- rows ---------------------------------------------------------------

    def present(self, name: str, keys: Collection[str]) -> set[str]:
        """Those of *keys* a vertex of type *name* is at."""
        table = self.vertex_table(name)
        if table is None or not keys:
            return set()
        con = self.store.connect()
        try:
            rows = con.execute(
                f"SELECT {sql_ident(KEY)} FROM ({table.sql}) t "
                f"WHERE {sql_ident(KEY)} IN (SELECT unnest(?::VARCHAR[]))",
                [sorted(keys)],
            ).fetchall()
        finally:
            con.close()
        return {key for (key,) in rows}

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
        for row in self.edge_rows(
            edge_id, where=where, sources=sources, targets=targets, limit=limit
        ):
            source, target = endpoints(row)
            yield [source, target, row_fields(row)]

    def vertex_rows(self, name: str, keys: Collection[str]) -> Iterator[dict[str, Any]]:
        """The stored rows of vertex type *name* at *keys*, reserved columns included."""
        table = self.vertex_table(name)
        if table is None or not keys:
            return
        condition = f"{sql_ident(KEY)} IN (SELECT unnest(?::VARCHAR[]))"
        yield from self._rows(table, [condition], [sorted(keys)], None)

    def edge_rows(
        self,
        edge_id: EdgeId,
        *,
        where: Condition | None = None,
        keys: Collection[str] | None = None,
        sources: Collection[str] | None = None,
        targets: Collection[str] | None = None,
        limit: int | None = None,
    ) -> Iterator[dict[str, Any]]:
        """The stored rows of *edge_id*, reserved columns included, as :meth:`edge_records` selects them.

        Args:
            keys: Only the edges at these keys.
        """
        table = self.edge_table(edge_id)
        if table is None:
            return
        conditions, params = _conditions(where)
        if keys is not None:
            conditions.append(f"{sql_ident(KEY)} IN (SELECT unnest(?::VARCHAR[]))")
            params.append(sorted(keys))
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
        yield from self._rows(table, conditions, params, limit)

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


class RunView(VersionView):
    """The graph of an open run as of when the view was taken; each table is folded when read.

    A read folds the run's writes to the table it names, so a value that does
    not fit a table is refused when that table is read. *schema* is the run's:
    a field whose type the run infers is untyped in it.

    Args:
        base: The run's parent version, no layer over it.
        fold: Gives the view that holds a vertex type's or an edge's rows.
        staged_edges: Gives the edges the run wrote to.
    """

    def __init__(
        self,
        base: VersionView,
        fold: Callable[[str | EdgeId], VersionView],
        staged_edges: Callable[[], set[EdgeId]],
    ) -> None:
        super().__init__(base.store, None, base.schema, contract=base.contract)
        self.snapshot = base.snapshot
        self._fold = fold
        self._staged_edges = staged_edges

    def vertex_table(self, name: str) -> _Table | None:
        return self._fold(name).vertex_table(name)

    def edge_table(self, edge_id: EdgeId, *, by_target: bool = False) -> _Table | None:
        return self._fold(edge_id).edge_table(edge_id, by_target=by_target)

    def staged_values(
        self, kind: str, name: Any, keys: Collection[str]
    ) -> dict[str, dict[str, Any]]:
        return self._fold(name).staged_values(kind, name, keys)

    def edge_ids(self) -> list[EdgeId]:
        return list(self._edge_ids)

    @cached_property
    def _edge_ids(self) -> list[EdgeId]:
        found = self._staged_edges() | set(super().edge_ids())
        return sorted(found, key=lambda e: (e[0], e[1], e[2] or ""))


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
    """Select *columns* from a table holding *own*, as their types; a column it lacks is null."""

    def one(column: str, text: str) -> str:
        name = sql_ident(column)
        if column not in own:
            return f"NULL::{duckdb_type(text)} AS {name}"
        if own[column] == text:
            return f"{alias}.{name}"
        return f"CAST({alias}.{name} AS {duckdb_type(text)}) AS {name}"

    return ", ".join(one(c, t) for c, t in columns.items())


def _where(conditions: list[str]) -> str:
    return f" WHERE {' AND '.join(conditions)}" if conditions else ""


def _vertex_exclusions(key: str, name: str, newer: Sequence[Delta]) -> list[str]:
    """What keeps a row of vertex type *name*, keyed by *key*, out of the *newer* layers."""
    conditions = []
    for layer in newer:
        if (rows := layer.vertices.get(name)) is not None:
            conditions.append(_not_in(key, rows[0], KEY))
        if (path := layer.deleted.get(name)) is not None:
            conditions.append(_not_in(key, path, "key"))
    return conditions


def _edge_exclusions(key: str, edge_id: EdgeId, newer: Sequence[Delta]) -> list[str]:
    """What keeps a row of *edge_id*, keyed by *key*, out of the *newer* layers.

    Its key, a deleted endpoint, its source for a ``merge: replace`` edge the
    layer wrote, or its endpoint pair.
    """
    source, target, _ = edge_id
    conditions = []
    for layer in newer:
        if (rows := layer.edges.get(edge_id)) is not None:
            conditions.append(_not_in(key, rows[0], KEY))
        if (path := layer.deleted_edges.get(edge_id)) is not None:
            conditions.append(_not_in(key, path, "key"))
        ends = [
            (0, layer.deleted.get(source)),
            (1, layer.deleted.get(target)),
            (0, layer.replaced_sources.get(edge_id)),
        ]
        for position, path in ends:
            if path is not None:
                conditions.append(
                    f"json_extract({key}, '$[{position}]') NOT IN "
                    f"(SELECT json(key) FROM read_parquet({sql_literal(str(path))}))"
                )
        if (path := layer.deleted_pairs.get(edge_id)) is not None:
            conditions.append(
                f"NOT EXISTS (SELECT 1 FROM read_parquet({sql_literal(str(path))}) p "
                f"WHERE json(p.s) = json_extract({key}, '$[0]') "
                f"AND json(p.t) = json_extract({key}, '$[1]'))"
            )
    return conditions


# -- layers ---------------------------------------------------------------------


def _with_staged(
    doc: dict[str, Any], untyped: Collection[str], staged: Mapping[str, Any]
) -> dict[str, Any]:
    """*doc* with its untyped fields as they were staged, not as their column holds them."""
    if not untyped:
        return doc
    return {k: v for k, v in doc.items() if k not in untyped} | dict(staged)


def stage_base(
    stager: Stager,
    view: VersionView,
    keys: TouchedKeys,
    inference: TypeInference,
    dangling: Mapping[EdgeId, list[dict[str, Any]]] | None = None,
) -> int:
    """Stage the rows *view* holds at *keys* as the earliest rows of *stager*'s staging; their count.

    The base a layer folds its new rows over, as :func:`~graflo.hq.tables.emit.stage_parent`
    stages the parent's rows. Each row is taken back from *inference*: the
    fold gives it again, as it then is. *dangling* edges (folded rows an
    earlier fold left out for a missing endpoint, which no view holds) join
    the base of their edge.
    """
    dangling = dangling or {}
    contract = view.contract
    assert contract is not None
    count = 0
    for name, wanted in sorted(keys.vertices.items()):
        untyped = inference.untyped_vertex(name)
        staged = view.staged_values("vertex", name, wanted) if untyped else {}
        lines = []
        for position, row in enumerate(view.vertex_rows(name, wanted)):
            doc = _with_staged(row_fields(row), untyped, staged.get(row[KEY], {}))
            if untyped:
                inference.remove("vertex", name, doc)
            lines.append(vertex_base_line(row, doc, position))
        if lines:
            count += stager.write_run(stager.vertex_run(name), PARENT_FILE, lines)
    for edge_id in sorted(
        keys.edges.keys() | dangling.keys(), key=lambda e: (e[0], e[1], e[2] or "")
    ):
        wanted = keys.edges.get(edge_id, set())
        edge = stager.schema.core_schema.edge_config.declared(edge_id)
        if edge is None:
            continue
        table = contract.edge(edge_id)
        untyped = inference.untyped_edge(edge_id)
        staged = view.staged_values("edge", edge_id, wanted) if untyped else {}
        lines = []
        rows = view.edge_rows(edge_id, keys=wanted) if wanted else iter(())
        for position, row in enumerate(rows):
            doc = _with_staged(row_fields(row), untyped, staged.get(row[KEY], {}))
            if untyped:
                inference.remove("edge", edge_id, doc)
            lines.append(edge_base_line(row, doc, table, position))
        for row in dangling.get(edge_id, ()):
            lines.append(dangling_base_line(row, len(lines)))
        if lines:
            count += stager.write_run(
                stager.edge_run(edge, edge_id), PARENT_FILE, lines
            )
    return count


def dangling_base_line(row: Mapping[str, Any], position: int) -> bytes:
    """A dangling edge's folded *row* staged as an earliest row, as a stored edge is."""
    skey, tkey = edge_ends(row["key"])
    return dumps(
        {
            "seq": [*PARENT_SEQ, position],
            "key": row["key"],
            "skey": skey,
            "tkey": tkey,
            "source": encode(row["source"]),
            "target": encode(row["target"]),
            "doc": encode(row["doc"]),
        }
    )


def dangling_edges(
    staging_dir: Path, counts: FoldCounts
) -> dict[EdgeId, dict[str, dict[str, Any]]]:
    """The folded edges a fold of *staging_dir* left out for a missing endpoint, by edge and key.

    The commit keeps such an edge once a later batch stages its endpoint, so
    a run's view carries them until one does.
    """
    found: dict[EdgeId, dict[str, dict[str, Any]]] = {}
    for run in counts.runs:
        if run.type.kind != "edge" or run.type.edge_id is None:
            continue
        path = Path(staging_dir) / REJECTS / f"{run.slot}.endpoints.jsonl.zst"
        if not path.exists():
            continue
        edge_id: EdgeId = tuple(run.type.edge_id)  # type: ignore[assignment]
        for row in read_rows(path):
            found.setdefault(edge_id, {})[row["key"]] = {
                "key": row["key"],
                "source": row["source"],
                "target": row["target"],
                "doc": row["doc"],
            }
    return found


def take_dangling(
    dangling: dict[EdgeId, dict[str, dict[str, Any]]],
    touched: TouchedKeys,
    deleted: Tombstones,
) -> dict[EdgeId, list[dict[str, Any]]]:
    """Remove from *dangling* and return the edges a layer's rows bear on.

    Those at a key the layer touched, with an endpoint it touched, with an
    endpoint pair it deleted, or from a source it replaced. Their endpoints
    join *touched*, so the fold finds the ones the view holds.
    """
    taken: dict[EdgeId, list[dict[str, Any]]] = {}
    for edge_id, rows in dangling.items():
        source, target, _ = edge_id
        keys = touched.edges.get(edge_id, set())
        sources = touched.vertices.get(source, set())
        targets = touched.vertices.get(target, set())
        pairs = deleted.pairs.get(edge_id, set())
        replaced = deleted.replaced.get(edge_id, set())
        for key in list(rows):
            skey, tkey = edge_ends(key)
            if (
                key in keys
                or skey in sources
                or tkey in targets
                or (skey, tkey) in pairs
                or skey in replaced
            ):
                taken.setdefault(edge_id, []).append(rows.pop(key))
    for edge_id, rows in taken.items():
        source, target, _ = edge_id
        for row in rows:
            skey, tkey = edge_ends(row["key"])
            touched.vertices.setdefault(source, set()).add(skey)
            touched.vertices.setdefault(target, set()).add(tkey)
    return taken


def take_back_dropped_edges(
    view: VersionView,
    touched: TouchedKeys,
    deleted: Tombstones,
    inference: TypeInference,
) -> None:
    """Take back from *inference* the edges of *view* a layer drops without staging them.

    Those the reader drops: edges of a deleted vertex, of a deleted endpoint
    pair, and a replaced source's edges to other targets. Edges at keys the
    layer touched were staged as its base, and taken back then.
    """
    for edge_id in view.edge_ids():
        untyped = inference.untyped_edge(edge_id)
        if not untyped:
            continue
        source, target, _ = edge_id
        gone_sources = set(deleted.vertices.get(source, ())) | set(
            deleted.replaced.get(edge_id, ())
        )
        gone_targets = set(deleted.vertices.get(target, ()))
        pairs = deleted.pairs.get(edge_id, set())
        by_source = gone_sources | {s for s, _ in pairs}
        if not by_source and not gone_targets:
            continue
        staged_keys = touched.edges.get(edge_id, set())
        dropped: dict[str, dict[str, Any]] = {}
        reads = []
        if by_source:
            reads.append(view.edge_rows(edge_id, sources=by_source))
        if gone_targets:
            reads.append(view.edge_rows(edge_id, targets=gone_targets))
        for rows in reads:
            for row in rows:
                key = row[KEY]
                if key in staged_keys or key in dropped:
                    continue
                skey, tkey = edge_ends(key)
                if (
                    skey in gone_sources
                    or tkey in gone_targets
                    or (skey, tkey) in pairs
                ):
                    dropped[key] = row
        staged = view.staged_values("edge", edge_id, dropped)
        for key, row in dropped.items():
            doc = _with_staged(row_fields(row), untyped, staged.get(key, {}))
            inference.remove("edge", edge_id, doc)


def merge_layers(base: VersionView, older: Delta, newer: Delta, into: Path) -> Delta:
    """The layer *older* then *newer* make, written in *into*, typed by the schema of *base*.

    Its rows: *newer*'s, then *older*'s that *newer* neither replaces nor
    deletes. Its deletes: both layers', which still apply below it. A file only
    one layer bears on is linked, so the cost is that of what they share.
    """
    pair = VersionView(
        base.store, None, base.schema, [older, newer], contract=base.contract
    )
    shutil.rmtree(into, ignore_errors=True)
    into.mkdir(parents=True)
    merged = Delta(root=into, rows=older.rows + newer.rows)
    con = base.store.connect()

    def copy(sql: str, path: Path) -> Path:
        con.execute(f"COPY ({sql}) TO {sql_literal(str(path))} (FORMAT PARQUET)")
        return path

    def tables(
        kind: str,
        exclusions: Callable[[str, Any, Sequence[Delta]], list[str]],
        read: Callable[[Any], _Table | None],
        levels: tuple[dict[Any, tuple[Path, dict[str, str]]], ...],
        staged: tuple[dict[Any, Path], ...],
    ) -> None:
        below, above, out = levels
        staged_below, staged_above, staged_out = staged
        for position, name in enumerate(sorted(below.keys() | above.keys(), key=str)):
            path = into / f"{kind[0]}{position}.parquet"
            values = into / f"{kind[0]}{position}.staged.parquet"
            if name not in below or (
                name not in above and not exclusions("", name, [newer])
            ):
                held, columns = above[name] if name in above else below[name]
                out[name] = (link_file(held, path), columns)
                source = (staged_above if name in above else staged_below).get(name)
                if source is not None:
                    staged_out[name] = link_file(source, values)
                continue
            table = read(name)
            assert table is not None
            out[name] = (copy(table.sql, path), table.columns)
            if (sql := pair._staged_sql(kind, name)) is not None:
                staged_out[name] = copy(
                    f"SELECT k AS {sql_ident(KEY)}, v FROM ({sql})", values
                )

    def deletes(
        prefix: str,
        columns: str,
        below: dict[Any, Path],
        above: dict[Any, Path],
        out: dict[Any, Path],
    ) -> None:
        for position, name in enumerate(sorted(below.keys() | above.keys(), key=str)):
            path = into / f"{prefix}{position}.parquet"
            held = [level[name] for level in (below, above) if name in level]
            if len(held) == 1:
                out[name] = link_file(held[0], path)
                continue
            reads = [
                f"SELECT {columns} FROM read_parquet({sql_literal(str(p))})"
                for p in held
            ]
            out[name] = copy(" UNION ".join(reads), path)

    try:
        tables(
            "vertex",
            _vertex_exclusions,
            pair.vertex_table,
            (older.vertices, newer.vertices, merged.vertices),
            (older.staged_vertices, newer.staged_vertices, merged.staged_vertices),
        )
        tables(
            "edge",
            _edge_exclusions,
            pair.edge_table,
            (older.edges, newer.edges, merged.edges),
            (older.staged_edges, newer.staged_edges, merged.staged_edges),
        )
        for prefix, columns, attr in (
            ("dv", "key", "deleted"),
            ("de", "key", "deleted_edges"),
            ("re", "key", "replaced_sources"),
            ("dp", "s, t", "deleted_pairs"),
        ):
            deletes(
                prefix, columns, *(getattr(d, attr) for d in (older, newer, merged))
            )
    finally:
        con.close()
    return merged


def link_file(source: Path, target: Path) -> Path:
    """*target*, made a hard link to *source*, or a copy where links fail."""
    try:
        os.link(source, target)
    except OSError:
        shutil.copyfile(source, target)
    return target


__all__ = [
    "VIEW_DIR",
    "Condition",
    "Delta",
    "Tombstones",
    "VersionView",
    "dangling_edges",
    "link_file",
    "merge_layers",
    "stage_base",
    "take_back_dropped_edges",
    "take_dangling",
    "touched_keys",
    "write_delta",
]
