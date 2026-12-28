"""Emit a graph-tables version from a bulk run: stage, fold with the parent, write Parquet.

A version is the whole graph: its parent plus this run, merged by the fold's
upsert rules. The run stages under the neutral flavor with every typed property
coerced (:class:`~graflo.hq.bulk.stage.Stager`); then, before the fold, the
parent's rows of every table the run touches, and of the endpoint vertex types
of the edges it touches, are staged as the earliest rows. Tables the run does
not touch keep the parent's file entries.

After the fold, untyped fields get the type their values agree on, recorded
as their columns' types in ``snapshot.yaml`` (``schema.yaml`` keeps the schema
as authored); each folded table is projected into typed
columns with ``_key`` and ``_hash`` and copied to Parquet by DuckDB. The
version is committed by a catalog entry naming it, after its ``snapshot.yaml``
is written. Every step resumes: the plan (id, parent, inferred types) is kept
in the staging directory, and each table is recorded in the run ledger once
written; a recorded table the store no longer holds (a garbage collection
ran while the run was stopped) is written again.
"""

from __future__ import annotations

import datetime as dt
import json
import math
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel
from suthing import file_hash

from graflo.architecture.evolution.aspects.access.plan import ACCESS_ZONES
from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.contract import (
    HASH,
    KEY,
    NEUTRAL_FLAVOR,
    SOURCE_PREFIX,
    TARGET_PREFIX,
    Column,
    EdgeTableContract,
    TablesContract,
    VertexTableContract,
    pin_types,
    row_hash,
    tables_contract,
    version_schema_hash,
)
from graflo.architecture.tables.layout import (
    TablesLayout,
    new_snapshot_id,
    vertex_table_name,
)
from graflo.architecture.tables.manifest import (
    AggregateTable,
    EdgeTable,
    RunCounts,
    RunInfo,
    RunScope,
    SnapshotManifest,
    TableFile,
    VertexTable,
)
from graflo.architecture.tables.types import (
    ColumnInference,
    canonical_value,
    duckdb_type,
)
from graflo.hq.bulk.database import RunDatabase
from graflo.hq.bulk.encode import dumps, encode, read_rows, typed_key, write_rows
from graflo.hq.bulk.fold import FoldCounts, folded_path
from graflo.hq.bulk.fold import RunCounts as FoldRun
from graflo.hq.bulk.ledger import ChunkState, Phase, RunLedger
from graflo.hq.bulk.stage import Stager, has_deletes, staged_runs
from graflo.hq.tables import catalog
from graflo.hq.tables.aggregates import (
    BOOKS,
    PARTS,
    SUPPORTS,
    AggregateStaging,
    aggregate_entry,
    write_aggregate_table,
)
from graflo.hq.tables.read import (
    read_table,
    row_fields,
    sql_ident,
    sql_literal,
)
from graflo.hq.tables.store import TablesStore, graflo_version

PLAN_FILE = "tables.json"
TABLES_DIR = "tables"
PARENT_FILE = "parent.jsonl.zst"
#: The ``seq`` prefix of a parent's rows: before every row a run stages.
PARENT_SEQ = (-1, 0, 0, 0)
ROW_GROUP_SIZE = 1_000_000
#: Rows per row group of an index by target: small, so a lookup reads little.
INDEX_ROW_GROUP_SIZE = 100_000


class Pins(BaseModel):
    """Inferred column types, per vertex type and per declared edge."""

    vertices: dict[str, dict[str, str]] = {}
    edges: list[tuple[tuple[str, str, str | None], dict[str, str]]] = []

    def edge_map(self) -> dict[EdgeId, dict[str, str]]:
        return {(s, t, r): dict(types) for (s, t, r), types in self.edges}


class EmitPlan(BaseModel):
    """What a run writes, fixed when it first opens so a resumed run writes the same."""

    root: str
    snapshot_id: str
    parent: str | None
    rebuild: bool
    planned_on: str | None
    """The store's head when the run was planned; the commit needs it still the head."""
    created_at: dt.datetime
    parent_rows: int | None = None
    """Rows of the parent staged into the fold; set once they are."""
    shared: list[str] = []
    """Vertex types staged only as endpoints of touched edges: the fold gives
    their parent's rows unchanged, so the version keeps the parent's table."""
    inferred: Pins | None = None
    """The types this run inferred; set once inference is done."""


# -- plan ---------------------------------------------------------------------


def plan_emit(staging_dir: Path, store: TablesStore, *, rebuild: bool) -> EmitPlan:
    """The plan of the run in *staging_dir*: new, or the one a stopped run kept.

    The parent is the store's head, none with *rebuild*.

    Raises:
        ValueError: The staging directory holds a run for another store, or
            one started with the other *rebuild* choice.
    """
    path = Path(staging_dir) / PLAN_FILE
    if path.exists():
        plan = EmitPlan.model_validate_json(path.read_text())
        if plan.root != str(store.root):
            raise ValueError(
                f"staging directory {staging_dir} holds a run for the store "
                f"{plan.root}, not {store.root}"
            )
        if plan.rebuild != rebuild:
            raise ValueError(
                f"staging directory {staging_dir} holds a run started "
                f"{'with' if plan.rebuild else 'without'} --rebuild"
            )
        return plan
    head = store.latest()
    now = dt.datetime.now(dt.UTC).replace(microsecond=0)
    if head is not None:
        # Ids sort by their second first: a version is never older than the
        # one it is planned on, even when both start within the same second.
        committed = dt.datetime.strptime(head[:16], "%Y%m%dT%H%M%SZ").replace(
            tzinfo=dt.UTC
        )
        now = max(now, committed + dt.timedelta(seconds=1))
    plan = EmitPlan(
        root=str(store.root),
        snapshot_id=new_snapshot_id(now),
        parent=None if rebuild else head,
        rebuild=rebuild,
        planned_on=head,
        created_at=now,
    )
    _save_plan(staging_dir, plan)
    return plan


def _save_plan(staging_dir: Path, plan: EmitPlan) -> None:
    path = Path(staging_dir) / PLAN_FILE
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(plan.model_dump_json(indent=2))
    tmp.replace(path)


def written_schema(base: Schema) -> Schema:
    """*base* as a version's ``schema.yaml`` keeps it: as authored, under the neutral flavor."""
    written = base.model_copy(deep=True)
    written.db_profile.db_flavor = NEUTRAL_FLAVOR
    return written


def written_schema_hash(base: Schema) -> str:
    """The ``schema_hash`` of a version written under *base*."""
    return version_schema_hash(written_schema(base))


# -- the parent's rows ----------------------------------------------------------


class TouchedKeys(BaseModel):
    """The parent rows a fold of some staged rows needs, by ``_key``.

    Per vertex type: the keys staged or deleted, and the endpoint and owner
    keys of the staged edges. Per concrete edge: the keys staged or deleted.
    """

    vertices: dict[str, set[str]] = {}
    edges: dict[tuple[str, str, str | None], set[str]] = {}


def stage_parent(
    stager: Stager,
    store: TablesStore,
    plan: EmitPlan,
    staging_dir: Path,
    keys: TouchedKeys | None = None,
) -> None:
    """Stage the parent's rows of every table the run touches; count them in *plan*.

    Touched: every staged vertex type and concrete edge, every edge of the
    parent incident to a vertex type with staged deletes (so the fold drops
    the edges of deleted vertices), and the endpoint and owner vertex types of
    those edges, so the fold finds every endpoint and owner. Endpoint types the
    run staged nothing of are recorded in ``plan.shared``: the version keeps
    their parent's tables. Rewritten on every call, so a resumed run stages the
    same rows.

    With *keys*, only the parent rows they name: the fold then gives the
    touched rows alone, as a read during a run needs them. The edges of
    deleted vertices and of deleted pairs are left to the reader.
    """
    if plan.parent is None:
        plan.parent_rows = 0
        _save_plan(staging_dir, plan)
        return
    parent = store.snapshot(plan.parent)
    contract = tables_contract(stager.schema)
    if keys is not None:
        vertices = set(keys.vertices)
        edge_ids: set[EdgeId] = set(keys.edges)
    else:
        staged = list(staged_runs(staging_dir))
        runs = [run for _, run in staged]
        edge_ids = {run.edge_id for run in runs if run.kind == "edge" and run.edge_id}
        deleting = {
            str(run.name)
            for slot, run in staged
            if run.kind == "vertex" and has_deletes(staging_dir, slot)
        }
        edge_ids |= {
            (e.source, e.target, e.relation)
            for e in parent.edges.values()
            if e.source in deleting or e.target in deleting
        }
        vertices = {str(run.name) for run in runs if run.kind == "vertex"}
        endpoints = {v for s, t, _ in edge_ids for v in (s, t)}
        plan.shared = sorted(endpoints - vertices)
        vertices |= endpoints
    con = store.connect()
    count = 0
    try:
        for name in sorted(vertices):
            entry = parent.vertices.get(vertex_table_name(name))
            if entry is None or not entry.files:
                continue
            rows = _parent_vertex_rows(
                con,
                store,
                entry.files,
                entry.columns,
                None if keys is None else keys.vertices[name],
            )
            count += stager.write_run(stager.vertex_run(name), PARENT_FILE, rows)
        for edge_entry in parent.edges.values():
            edge_id = (edge_entry.source, edge_entry.target, edge_entry.relation)
            if edge_id not in edge_ids or not edge_entry.files:
                continue
            edge = stager.schema.core_schema.edge_config.declared(edge_id)
            if edge is None:
                continue
            table = contract.edge(edge_id)
            rows = _parent_edge_rows(
                con,
                store,
                edge_entry.files,
                edge_entry.columns,
                table,
                stager,
                edge,
                None if keys is None else keys.edges[edge_id],
            )
            count += stager.write_run(stager.edge_run(edge, edge_id), PARENT_FILE, rows)
    finally:
        con.close()
    plan.parent_rows = count
    _save_plan(staging_dir, plan)


def _parent_vertex_rows(
    con: Any,
    store: TablesStore,
    files: list[TableFile],
    columns: Mapping[str, str],
    keys: set[str] | None,
) -> Iterator[bytes]:
    for position, row in enumerate(read_table(con, store, files, columns, keys)):
        yield vertex_base_line(row, row_fields(row), position)


def vertex_base_line(
    row: Mapping[str, Any], doc: Mapping[str, Any], position: int
) -> bytes:
    """A stored vertex *row*, with fields *doc*, staged as an earliest row: a base the fold starts from."""
    return dumps({"seq": [*PARENT_SEQ, position], "key": row[KEY], "doc": encode(doc)})


def _parent_edge_rows(
    con: Any,
    store: TablesStore,
    files: list[TableFile],
    columns: Mapping[str, str],
    table: EdgeTableContract,
    stager: Stager,
    edge: Any,
    keys: set[str] | None,
) -> Iterator[bytes]:
    for position, row in enumerate(read_table(con, store, files, columns, keys)):
        yield edge_base_line(row, row_fields(row), table, position)


def edge_base_line(
    row: Mapping[str, Any],
    doc: Mapping[str, Any],
    table: EdgeTableContract,
    position: int,
) -> bytes:
    """A stored edge *row*, with fields *doc*, staged as an earliest row: a base the fold starts from."""
    source = {f: row[SOURCE_PREFIX + f] for f in table.source_identity}
    target = {f: row[TARGET_PREFIX + f] for f in table.target_identity}
    return dumps(
        {
            "seq": [*PARENT_SEQ, position],
            "key": row[KEY],
            "skey": typed_key(source[f] for f in table.source_identity),
            "tkey": typed_key(target[f] for f in table.target_identity),
            "source": encode(source),
            "target": encode(target),
            "doc": encode(doc),
        }
    )


# -- inference ------------------------------------------------------------------


def infer_types(
    schema: Schema, staging_dir: Path, counts: FoldCounts
) -> tuple[Pins, Schema]:
    """Infer the type of every untyped field the folded tables hold values for.

    Returns the types inferred and *schema* with them pinned. A field with no
    value yet stays untyped, and its column is left out.

    Raises:
        ColumnTypeConflict: A field's values agree on no type, naming it.
    """
    inference = TypeInference(schema)
    inference.add_folded(staging_dir, counts)
    return inference.pinned(schema)


class TypeInference:
    """The inferred types of a schema's untyped fields, following rows added and taken back.

    One :class:`~graflo.architecture.tables.types.ColumnInference` per untyped
    field of each vertex type and declared edge, so a run's view can type the
    rows it holds after each write without reading the rows it did not change.
    """

    def __init__(self, schema: Schema) -> None:
        self.contract = tables_contract(schema)
        self._edges = schema.core_schema.edge_config
        self.vertices: dict[str, dict[str, ColumnInference]] = {}
        self.edges: dict[EdgeId, dict[str, ColumnInference]] = {}
        self._pinned: tuple[Schema, Pins, Schema] | None = None

    def untyped_vertex(self, name: str) -> list[str]:
        """The untyped fields of vertex type *name*."""
        return _untyped(self.contract.vertices[vertex_table_name(name)].columns)

    def untyped_edge(self, edge_id: EdgeId) -> list[str]:
        """The untyped fields of the concrete edge *edge_id*."""
        return _untyped(self.contract.edge(edge_id).columns)

    def _accumulators(self, kind: str, name: Any) -> dict[str, ColumnInference]:
        if kind == "vertex":
            untyped = self.untyped_vertex(str(name))
            acc = self.vertices.setdefault(str(name), {})
        else:
            declared = self._edges.declared(name)
            assert declared is not None, name
            untyped = self.untyped_edge(name)
            acc = self.edges.setdefault(declared.edge_id, {})
        for field in untyped:
            acc.setdefault(field, ColumnInference(field))
        return acc

    def add(self, kind: str, name: Any, doc: Mapping[str, Any]) -> None:
        """Take the untyped fields of *doc*, a row of vertex type or edge *name*."""
        for field, inference in self._accumulators(kind, name).items():
            inference.add(doc.get(field))

    def remove(self, kind: str, name: Any, doc: Mapping[str, Any]) -> None:
        """Take back what :meth:`add` took of *doc*."""
        for field, inference in self._accumulators(kind, name).items():
            inference.remove(doc.get(field))

    def add_folded(self, staging_dir: Path, counts: FoldCounts) -> None:
        """Take every folded row of *counts*' runs."""
        for run in counts.runs:
            kind = run.type.kind
            name = run.type.name if kind == "vertex" else run.type.edge_id
            if not self._accumulators(kind, name):
                continue
            for row in _folded(staging_dir, run.slot):
                self.add(kind, name, row["doc"])

    def keys_hold_timestamps(self) -> bool:
        """Whether an untyped identity field holds timestamps.

        A timestamp is stored in UTC, so the key of its stored row may differ
        from the key it was staged under; every other inferred type keys alike.
        """
        for table in self.contract.vertices.values():
            acc = self.vertices.get(table.vertex, {})
            if _infers_timestamp(table.columns, acc):
                return True
        for table in self.contract.edges.values():
            declared = self._edges.declared(table.edge_id)
            acc = self.edges.get(declared.edge_id, {}) if declared else {}
            if _infers_timestamp(table.columns, acc):
                return True
        return False

    def pinned(self, schema: Schema) -> tuple[Pins, Schema]:
        """The types inferred, and *schema* with them pinned.

        While neither changes, the schema returned is the same object: do not
        change it.

        Raises:
            ColumnTypeConflict: A field's values agree on no type, naming it.
        """
        pins = Pins(
            vertices={
                name: types
                for name, acc in self.vertices.items()
                if (types := _results(acc))
            },
            edges=[
                (edge_id, types)
                for edge_id, acc in self.edges.items()
                if (types := _results(acc))
            ],
        )
        if self._pinned is not None:
            of, held, pinned = self._pinned
            if of is schema and held == pins:
                return pins, pinned
        pinned = pin_types(schema, pins.vertices, pins.edge_map())
        pinned.finish_init()
        self._pinned = (schema, pins, pinned)
        return pins, pinned


def _infers_timestamp(
    columns: list[Column], acc: Mapping[str, ColumnInference]
) -> bool:
    return any(
        c.type is None
        and c.role == "identity"
        and c.name in acc
        and acc[c.name].result() == "timestamp"
        for c in columns
    )


def _untyped(columns: list[Column]) -> list[str]:
    return [
        c.name for c in columns if c.type is None and c.role in ("identity", "property")
    ]


def _results(acc: Mapping[str, ColumnInference]) -> dict[str, str]:
    out: dict[str, str] = {}
    for field, inference in acc.items():
        found = inference.result()
        if found is not None:
            out[field] = found
    return out


def _folded(staging_dir: Path, slot: str) -> Iterator[dict[str, Any]]:
    path = folded_path(staging_dir, slot)
    if path.exists():
        yield from read_rows(path)


# -- tables -----------------------------------------------------------------------


def write_tables(
    schema: Schema,
    staging_dir: Path,
    ledger: RunLedger,
    store: TablesStore,
    plan: EmitPlan,
    counts: FoldCounts,
    database: RunDatabase,
) -> None:
    """Write every folded table of the run as Parquet into the version's directory.

    The tables are written in a session of the run's *database*.

    A table already recorded in *ledger* is skipped unless the store lost its
    file; one started but not recorded is written again.

    Raises:
        ValueError: A row carries a field the schema does not declare, or two
            rows of a table share a ``_key``.
    """
    contract = tables_contract(schema)
    with database.session() as con:
        for run in counts.runs:
            chunk = f"table:{run.slot}"
            if _shared(run, plan):
                continue
            index = None
            if run.type.kind == "vertex":
                part = TablesLayout.vertex_part(plan.snapshot_id, str(run.type.name), 0)
            else:
                assert run.type.edge_id is not None
                part = TablesLayout.edge_part(plan.snapshot_id, run.type.edge_id, 0)
                index = TablesLayout.edge_index_part(
                    plan.snapshot_id, run.type.edge_id, 0
                )
            if (
                ledger.chunk(chunk) is ChunkState.COMMITTED
                and store.files.exists(part)
                and (index is None or store.files.exists(index))
            ):
                continue
            ledger.started(chunk)
            local = store.staged_path(part, staging_dir)
            write_run_table(con, staging_dir, run, contract, local)
            store.publish(local, part)
            if index is not None:
                assert run.type.edge_id is not None
                local_index = store.staged_path(index, staging_dir)
                write_edge_index(
                    con, local, local_index, contract.edge(run.type.edge_id)
                )
                store.publish(local_index, index)
            ledger.committed(chunk)


def index_columns(edge: EdgeTableContract) -> dict[str, str]:
    """The columns of *edge*'s index by target: ``_key``, the target's key, its zones.

    Each only if the table holds it: an untyped column with no value yet is
    left out of both.
    """
    columns = _typed_columns(edge.columns)
    names = [KEY, *(c.name for c in edge.columns if c.role == "target"), ACCESS_ZONES]
    return {name: columns[name] for name in names if name in columns}


def write_edge_index(
    con: Any, table: Path, index: Path, edge: EdgeTableContract
) -> None:
    """Write the index by target of the edge table *table* (of *edge*) to *index*."""
    columns = index_columns(edge)
    names = ", ".join(sql_ident(c) for c in columns)
    order = [c.name for c in edge.columns if c.role == "target" and c.name in columns]
    order.append(KEY)
    index.parent.mkdir(parents=True, exist_ok=True)
    tmp = index.with_name(index.name + ".tmp")
    con.execute(
        f"COPY (SELECT {names} FROM read_parquet({sql_literal(str(table))}) "
        f"ORDER BY {', '.join(sql_ident(c) for c in order)}) "
        f"TO {sql_literal(str(tmp))} (FORMAT PARQUET, COMPRESSION ZSTD, "
        f"ROW_GROUP_SIZE {INDEX_ROW_GROUP_SIZE})"
    )
    tmp.replace(index)


def write_aggregates(
    staging_dir: Path,
    ledger: RunLedger,
    store: TablesStore,
    plan: EmitPlan,
    database: RunDatabase,
) -> None:
    """Write every table of the store's own the run staged rows of: parts and supports.

    Each is its parent's table with the staged rows over it. Skipped, like
    :func:`write_tables`, when *ledger* records it and the store holds it.
    """
    parent = store.snapshot(plan.parent) if plan.parent else None
    for book in BOOKS:
        staged = AggregateStaging(staging_dir, book).roots()
        if not staged:
            continue
        held_tables = (
            {}
            if parent is None
            else parent.aggregates
            if book is PARTS
            else parent.supports
        )
        with database.session() as con:
            # The parent's tables are read from the store: on object storage
            # the run's database needs the store's credentials.
            store.files.configure(con)
            for root, files in staged.items():
                chunk = f"{book.directory}:{root}"
                part = book.part(plan.snapshot_id, root)
                if ledger.chunk(chunk) is ChunkState.COMMITTED and store.files.exists(
                    part
                ):
                    continue
                ledger.started(chunk)
                local = store.staged_path(part, staging_dir)
                held = held_tables.get(root)
                write_aggregate_table(con, store, held, files, local, book)
                store.publish(local, part)
                ledger.committed(chunk)


def _shared(run: FoldRun, plan: EmitPlan) -> bool:
    """Whether *run* folded a vertex table the version keeps from its parent."""
    return run.type.kind == "vertex" and str(run.type.name) in plan.shared


def write_run_table(
    con: Any,
    staging_dir: Path,
    run: FoldRun,
    contract: TablesContract,
    path: Path,
) -> dict[str, str]:
    """Write the folded rows of *run* as the typed Parquet table *path*; its columns.

    Raises:
        ValueError: A row carries a field the schema does not declare, or two
            rows share a ``_key``.
    """
    if run.type.kind == "vertex":
        name = str(run.type.name)
        vertex = contract.vertices[vertex_table_name(name)]
        rows = (_vertex_row(vertex, row) for row in _folded(staging_dir, run.slot))
        order = [KEY]
        columns = _typed_columns(vertex.columns)
        label = f"vertex {name!r}"
    else:
        assert run.type.edge_id is not None
        edge = contract.edge(run.type.edge_id)
        rows = (_edge_row(edge, row) for row in _folded(staging_dir, run.slot))
        order = [c.name for c in edge.columns if c.role == "source"] + [KEY]
        columns = _typed_columns(edge.columns)
        label = f"edge {edge.edge_id}"
    _write_table(con, staging_dir, run.slot, path, columns, rows, order, label)
    return columns


def _typed_columns(columns: list[Column]) -> dict[str, str]:
    """Column name to type; an untyped field with no value yet is left out."""
    return {c.name: c.type for c in columns if c.type is not None}


def _vertex_row(
    table: VertexTableContract, folded: Mapping[str, Any]
) -> dict[str, Any]:
    columns = _typed_columns(table.columns)
    doc = folded["doc"]
    _refuse_undeclared(f"vertex {table.vertex!r}", doc, columns)
    row = {
        name: canonical_value(doc.get(name), text)
        for name, text in columns.items()
        if name not in (KEY, HASH)
    }
    return _keyed(row, table.key(row), columns)


def _edge_row(table: EdgeTableContract, folded: Mapping[str, Any]) -> dict[str, Any]:
    columns = _typed_columns(table.columns)
    doc = folded["doc"]
    _refuse_undeclared(f"edge {table.edge_id}", doc, columns)
    row: dict[str, Any] = {}
    for column in table.columns:
        text = columns.get(column.name)
        if text is None or column.role in ("key", "hash"):
            continue
        if column.role == "source":
            value = folded["source"].get(column.field)
        elif column.role == "target":
            value = folded["target"].get(column.field)
        else:
            value = doc.get(column.name)
        row[column.name] = canonical_value(value, text)
    return _keyed(row, table.key(row), columns)


def _keyed(row: dict[str, Any], key: str, columns: Mapping[str, str]) -> dict[str, Any]:
    row[KEY] = key
    row[HASH] = row_hash(row, columns)
    return row


def _refuse_undeclared(
    owner: str, doc: Mapping[str, Any], columns: Mapping[str, str]
) -> None:
    extra = sorted(k for k, v in doc.items() if v is not None and k not in columns)
    if extra:
        raise ValueError(
            f"{owner} carries fields {extra} its schema does not declare; graph "
            "tables write declared properties only"
        )


def _write_table(
    con: Any,
    staging_dir: Path,
    slot: str,
    part: Path,
    columns: Mapping[str, str],
    rows: Iterator[dict[str, Any]],
    order: list[str],
    label: str,
) -> None:
    """Copy *rows* to the Parquet file *part*, typed by *columns*, sorted by *order*."""
    typed = Path(staging_dir) / TABLES_DIR / f"{slot}.jsonl.zst"
    written = write_rows(typed, (_json_line(row) for row in rows))
    names = ", ".join(sql_ident(c) for c in columns)
    if written:
        spec = (
            "{"
            + ", ".join(
                f"{sql_literal(c)}: {sql_literal(duckdb_type(t))}"
                for c, t in columns.items()
            )
            + "}"
        )
        source = (
            f"read_json({sql_literal(str(typed))}, format = 'newline_delimited', "
            f"compression = 'zstd', columns = {spec})"
        )
        query = (
            f"SELECT {names} FROM {source} "
            f"ORDER BY {', '.join(sql_ident(c) for c in order)}"
        )
    else:
        nulls = ", ".join(
            f"NULL::{duckdb_type(t)} AS {sql_ident(c)}" for c, t in columns.items()
        )
        query = f"SELECT {nulls} WHERE false"
    part.parent.mkdir(parents=True, exist_ok=True)
    tmp = part.with_name(part.name + ".tmp")
    con.execute(
        f"COPY ({query}) TO {sql_literal(str(tmp))} (FORMAT PARQUET, COMPRESSION ZSTD, "
        f"ROW_GROUP_SIZE {ROW_GROUP_SIZE})"
    )
    total, distinct = con.execute(
        f"SELECT count(*), count(DISTINCT {sql_ident(KEY)}) FROM read_parquet({sql_literal(str(tmp))})"
    ).fetchone()
    if total != distinct:
        tmp.unlink()
        raise ValueError(
            f"{label}: {total - distinct} rows share a _key with another once "
            "their values are stored as typed; declare the identity properties' types"
        )
    tmp.replace(part)
    typed.unlink()


def _json_line(row: Mapping[str, Any]) -> bytes:
    return (
        json.dumps(
            {name: _json_value(value) for name, value in row.items()},
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode()


def _json_value(value: Any) -> Any:
    if isinstance(value, dt.datetime):
        return value.isoformat()
    if isinstance(value, list):
        return [_json_value(v) for v in value]
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"{value!r} has no place in a graph table; declare the field")
    return value


# -- commit -------------------------------------------------------------------------


def commit_version(
    base: Schema,
    schema: Schema,
    store: TablesStore,
    plan: EmitPlan,
    counts: FoldCounts,
    scope: RunScope,
    staging_dir: Path,
    *,
    checked_at: int,
    kind: Literal["bulk", "export", "upsert"] = "bulk",
    maintained: bool | None = None,
) -> SnapshotManifest:
    """Write ``schema.yaml`` and ``snapshot.yaml``, then commit the version to the catalog.

    Each part's rows and digest are read from the copy :func:`write_tables`
    left at :meth:`~graflo.hq.tables.store.TablesStore.staged_path`.

    Args:
        base: The run's schema as authored, never resolved for a database: the
            version's ``schema.yaml``, under the neutral flavor.
        schema: The schema the tables were written under, every type pinned.
        checked_at: The catalog entry after which :func:`write_tables` found
            every part of the run in the store.
        maintained: The kind of manifest that claimed the run, if one did.

    Raises:
        ValueError: The run no longer holds the lease.
        MovedOnError: The head moved on, or a garbage collection ran since
            *checked_at*.
    """
    contract = tables_contract(schema)
    parent = store.snapshot(plan.parent) if plan.parent else None
    vertices: dict[str, VertexTable] = dict(parent.vertices) if parent else {}
    edges: dict[str, EdgeTable] = dict(parent.edges) if parent else {}
    aggregates: dict[str, AggregateTable] = dict(parent.aggregates) if parent else {}
    supports: dict[str, AggregateTable] = dict(parent.supports) if parent else {}
    con = store.connect()
    try:
        for book, entries in ((PARTS, aggregates), (SUPPORTS, supports)):
            for root in AggregateStaging(staging_dir, book).roots():
                part = book.part(plan.snapshot_id, root)
                entries[root] = aggregate_entry(
                    con, store.staged_path(part, staging_dir), part
                )
        for run in counts.runs:
            if _shared(run, plan):
                continue
            if run.type.kind == "vertex":
                name = vertex_table_name(str(run.type.name))
                table = contract.vertices[name]
                part = TablesLayout.vertex_part(plan.snapshot_id, table.vertex, 0)
                vertices[name] = VertexTable(
                    identity=table.identity_mode,
                    key=list(table.identity),
                    **_entry(
                        con,
                        store.staged_path(part, staging_dir),
                        part,
                        table.columns,
                    ),
                )
            else:
                assert run.type.edge_id is not None
                edge = contract.edge(run.type.edge_id)
                part = TablesLayout.edge_part(plan.snapshot_id, edge.edge_id, 0)
                index = TablesLayout.edge_index_part(plan.snapshot_id, edge.edge_id, 0)
                source_key = [SOURCE_PREFIX + f for f in edge.source_identity]
                target_key = [TARGET_PREFIX + f for f in edge.target_identity]
                edges[edge.name] = EdgeTable(
                    source=edge.source,
                    target=edge.target,
                    relation=edge.relation,
                    source_key=source_key,
                    target_key=target_key,
                    key=[*source_key, *target_key, *edge.identity],
                    by_target=_entry(
                        con,
                        store.staged_path(index, staging_dir),
                        index,
                        edge.columns,
                    )["files"],
                    **_entry(
                        con,
                        store.staged_path(part, staging_dir),
                        part,
                        edge.columns,
                    ),
                )
    finally:
        con.close()
    vertices = dict(sorted(vertices.items()))
    edges = dict(sorted(edges.items()))
    written = written_schema(base)
    manifest = SnapshotManifest(
        id=plan.snapshot_id,
        parent=plan.parent,
        created_at=plan.created_at,
        graflo_version=graflo_version(),
        schema_hash=version_schema_hash(written),
        run=RunInfo(kind=kind, scope=scope),
        vertices=vertices,
        edges=edges,
        aggregates=dict(sorted(aggregates.items())),
        supports=dict(sorted(supports.items())),
        maintained=maintained,
        counts=RunCounts(
            staged=sum(r.staged for r in counts.runs) - (plan.parent_rows or 0),
            folded=sum(r.folded for r in counts.runs),
            rejected=sum(r.rejected for r in counts.runs),
        ),
    )
    _check_lease(store, plan)
    store.write_text(TablesLayout.schema_file(plan.snapshot_id), written.to_yaml_str())
    store.write_text(TablesLayout.snapshot_file(plan.snapshot_id), manifest.dumps())
    catalog.commit(
        store, plan.snapshot_id, planned_on=plan.planned_on, checked_at=checked_at
    )
    return manifest


def _check_lease(store: TablesStore, plan: EmitPlan) -> None:
    """Refuse to commit unless the run still holds an unexpired lease.

    A lease taken over or cleared by ``graflo tables unlock`` while its run was
    alive means another run, or a garbage collection, may be at work.

    Raises:
        ValueError: The run lost its lease.
    """
    from graflo.hq.tables.lock import holder

    held = holder(store)
    if held is None or held.run != plan.snapshot_id or held.expired():
        state = (
            "none is held"
            if held is None
            else f"run {held.run} holds it"
            if held.run != plan.snapshot_id
            else "it expired"
        )
        raise ValueError(
            f"run {plan.snapshot_id} no longer holds the lease of graph-tables store "
            f"{store.root} ({state}); its version is not committed"
        )


def _entry(
    con: Any,
    path: Path,
    part: str,
    columns: list[Column],
) -> dict[str, Any]:
    rows = int(
        con.execute(
            f"SELECT count(*) FROM read_parquet({sql_literal(str(path))})"
        ).fetchone()[0]
    )
    return {
        "files": [TableFile(path=part, rows=rows, sha256=file_hash(path))],
        "rows": rows,
        "columns": _typed_columns(columns),
    }


# -- the run ----------------------------------------------------------------------


def emit_version(
    base: Schema,
    staging_dir: Path,
    ledger: RunLedger,
    store: TablesStore,
    plan: EmitPlan,
    counts: FoldCounts,
    scope: RunScope,
    schema: Schema,
    database: RunDatabase,
    *,
    kind: Literal["bulk", "export", "upsert"] = "bulk",
    maintained: bool | None = None,
) -> SnapshotManifest:
    """Infer, write the tables and commit the version of a folded run.

    *schema* is the schema the run staged under (the parent's types pinned);
    the tables are written in the run's *database*. *kind* names the run, a
    bulk ingestion or a database export; *maintained* the kind of manifest that
    claimed it, if one did. A finished run returns the version it committed.
    """
    current = store.catalog()
    if plan.snapshot_id in current.versions:
        # Committed already: a run resumed after its commit.
        ledger.mark(Phase.TABLED)
        return store.snapshot(plan.snapshot_id)
    if plan.inferred is None:
        pins, pinned = infer_types(schema, staging_dir, counts)
        plan.inferred = pins
        _save_plan(staging_dir, plan)
    else:
        pinned = pin_types(schema, plan.inferred.vertices, plan.inferred.edge_map())
        pinned.finish_init()
    write_tables(pinned, staging_dir, ledger, store, plan, counts, database)
    write_aggregates(staging_dir, ledger, store, plan, database)
    manifest = commit_version(
        base,
        pinned,
        store,
        plan,
        counts,
        scope,
        staging_dir,
        checked_at=current.seq,
        kind=kind,
        maintained=maintained,
    )
    ledger.mark(Phase.TABLED)
    return manifest


__all__ = [
    "EmitPlan",
    "Pins",
    "TouchedKeys",
    "commit_version",
    "emit_version",
    "infer_types",
    "plan_emit",
    "stage_parent",
    "write_aggregates",
    "write_run_table",
    "write_tables",
    "written_schema",
    "written_schema_hash",
]
