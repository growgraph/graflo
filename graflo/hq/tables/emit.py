"""Emit a graph-tables version from a bulk run: stage, fold with the parent, write Parquet.

A version is the whole graph: its parent plus this run, merged by the fold's
upsert rules. The run stages under the neutral flavor with every typed field
coerced (:class:`~graflo.hq.bulk.stage.Stager`); then, before the fold, the
parent's rows of every table the run touches, and of the endpoint vertex types
of the edges it touches, are staged as the earliest rows. Tables the run does
not touch keep the parent's file entries.

After the fold, untyped fields get the type their values agree on, pinned in
the version's ``schema.yaml``; each folded table is projected into typed
columns with ``_key`` and ``_hash`` and copied to Parquet by DuckDB. The
version is committed by writing ``snapshot.yaml`` last. Every step resumes: the
plan (id, parent, inferred types) is kept in the staging directory, and each
table is recorded in the run ledger once written.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel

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
    contract_differences,
    pin_types,
    row_hash,
    tables_contract,
    typed_like,
    version_schema_hash,
)
from graflo.architecture.tables.layout import (
    TablesLayout,
    new_snapshot_id,
    vertex_table_name,
)
from graflo.architecture.tables.manifest import (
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
from graflo.hq.bulk import _deps
from graflo.hq.bulk.encode import dumps, encode, read_rows, typed_key, write_rows
from graflo.hq.bulk.fold import FoldCounts, folded_path
from graflo.hq.bulk.ledger import ChunkState, Phase, RunLedger
from graflo.hq.bulk.stage import Stager, has_deletes, staged_runs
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
    created_at: dt.datetime
    parent_rows: int | None = None
    """Rows of the parent staged into the fold; set once they are."""
    inferred: Pins | None = None
    """The types this run inferred; set once inference is done."""


# -- plan ---------------------------------------------------------------------


def plan_emit(staging_dir: Path, store: TablesStore, *, rebuild: bool) -> EmitPlan:
    """The plan of the run in *staging_dir*: new, or the one a stopped run kept.

    The parent is the store's latest version, none with *rebuild*.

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
    parent = None if rebuild else store.latest()
    now = dt.datetime.now(dt.UTC).replace(microsecond=0)
    latest = store.latest()
    if latest is not None:
        # Ids sort by their second first: a version is never older than one
        # already committed, even when both start within the same second.
        committed = dt.datetime.strptime(latest[:16], "%Y%m%dT%H%M%SZ").replace(
            tzinfo=dt.UTC
        )
        now = max(now, committed + dt.timedelta(seconds=1))
    plan = EmitPlan(
        root=str(store.root),
        snapshot_id=new_snapshot_id(now),
        parent=parent,
        rebuild=rebuild,
        created_at=now,
    )
    _save_plan(staging_dir, plan)
    return plan


def _save_plan(staging_dir: Path, plan: EmitPlan) -> None:
    path = Path(staging_dir) / PLAN_FILE
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(plan.model_dump_json(indent=2))
    tmp.replace(path)


def version_schema(schema: Schema, store: TablesStore, plan: EmitPlan) -> Schema:
    """*schema* with the types its parent inferred pinned, ready to stage under.

    The parent's tables must be the ones *schema* gives (:func:`same_tables`);
    a change to how a database stores them (the ``db_profile``) does not count.

    Raises:
        ValueError: *schema* gives other tables than the parent's, so the run
            needs ``--rebuild``.
    """
    if plan.parent is None:
        pinned = schema.model_copy(deep=True)
        pinned.finish_init()
        return pinned
    try:
        return same_tables(schema, store, plan.parent)
    except ValueError as exc:
        raise _schema_differs(plan.parent, str(exc)) from None


def same_tables(schema: Schema, store: TablesStore, snapshot_id: str) -> Schema:
    """*schema* with the types version *snapshot_id* inferred pinned, its tables checked.

    The version's column types are pinned onto fields *schema* leaves untyped;
    then *schema*'s tables (:func:`tables_contract`) must equal the version's.

    Raises:
        ValueError: The tables differ, listing how.
    """
    pins = parent_pins(store.snapshot(snapshot_id), schema)
    pinned = pin_types(schema, pins.vertices, pins.edge_map(), strict=False)
    pinned.finish_init()
    found = tables_contract(pinned.model_copy(deep=True))
    expected = typed_like(tables_contract(store.schema(snapshot_id)), found)
    differences = contract_differences(found, expected)
    if differences:
        raise ValueError("; ".join(differences))
    return pinned


def version_differences(store: TablesStore, a: str, b: str) -> list[str]:
    """How versions *a* and *b* give other tables; empty when they give the same.

    A field one version leaves untyped takes the type the other holds it
    under, as a run pins its parent's types (:func:`same_tables`): a version
    whose rows never set a field has no type for it, and that is no
    difference.
    """

    def pinned(own: str, other: str) -> TablesContract:
        schema = store.schema(own)
        pins = parent_pins(store.snapshot(other), schema)
        out = pin_types(schema, pins.vertices, pins.edge_map(), strict=False)
        out.finish_init()
        return tables_contract(out)

    return contract_differences(pinned(b, a), pinned(a, b))


def declared_schema(
    base: Schema,
    vertices: Mapping[str, VertexTable],
    edges: Mapping[str, EdgeTable],
) -> Schema:
    """A version's ``schema.yaml``: *base* as authored, the tables' inferred types pinned.

    The flavor is set to the neutral one.
    """
    pins = table_pins(vertices, edges, base)
    written = pin_types(base, pins.vertices, pins.edge_map(), strict=False)
    written.db_profile.db_flavor = NEUTRAL_FLAVOR
    return written


def _schema_differs(parent: str, why: str) -> ValueError:
    return ValueError(
        f"the schema is not the one parent version {parent} was written under "
        f"({why}); give --rebuild to write a version with no parent"
    )


def parent_pins(parent: SnapshotManifest, schema: Schema) -> Pins:
    """The types of *parent*'s columns, as fields of *schema* to pin.

    Every type counts, declared or inferred: a field a run leaves untyped
    takes the type the store holds it under. Fields *schema* types keep theirs.
    """
    return table_pins(parent.vertices, parent.edges, schema, inferred_only=False)


def table_pins(
    tables: Mapping[str, VertexTable],
    edge_tables: Mapping[str, EdgeTable],
    schema: Schema,
    *,
    inferred_only: bool = True,
) -> Pins:
    """The types these tables inferred (all their types, without *inferred_only*).

    As fields of *schema* to pin.
    """

    def named(table: VertexTable | EdgeTable) -> list[str]:
        return list(table.inferred) if inferred_only else list(table.columns)

    vertices: dict[str, dict[str, str]] = {}
    for name, table in tables.items():
        types = {c: table.columns[c] for c in named(table)}
        if types:
            vertices[name] = types
    edges: dict[EdgeId, dict[str, str]] = {}
    ec = schema.core_schema.edge_config
    for table in edge_tables.values():
        declared = ec.declared((table.source, table.target, table.relation))
        if declared is None:
            continue
        types = {
            c: table.columns[c]
            for c in named(table)
            if not c.startswith((SOURCE_PREFIX, TARGET_PREFIX))
        }
        if types:
            edges.setdefault(declared.edge_id, {}).update(types)
    return Pins(
        vertices=vertices,
        edges=[(edge_id, types) for edge_id, types in edges.items()],
    )


# -- the parent's rows ----------------------------------------------------------


def stage_parent(
    stager: Stager, store: TablesStore, plan: EmitPlan, staging_dir: Path
) -> None:
    """Stage the parent's rows of every table the run touches; count them in *plan*.

    Touched: every staged vertex type and concrete edge, every edge of the
    parent incident to a vertex type with staged deletes (so the fold drops
    the edges of deleted vertices), and the endpoint vertex types of those
    edges, so the fold finds every endpoint. Rewritten on every call, so a
    resumed run stages the same rows.
    """
    if plan.parent is None:
        plan.parent_rows = 0
        _save_plan(staging_dir, plan)
        return
    parent = store.snapshot(plan.parent)
    contract = tables_contract(stager.schema)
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
    vertices |= {v for s, t, _ in edge_ids for v in (s, t)}
    con = store.connect()
    count = 0
    try:
        for name in sorted(vertices):
            entry = parent.vertices.get(vertex_table_name(name))
            if entry is None or not entry.files:
                continue
            rows = _parent_vertex_rows(con, store, entry.files, entry.columns)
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
                con, store, edge_entry.files, edge_entry.columns, table, stager, edge
            )
            count += stager.write_run(stager.edge_run(edge, edge_id), PARENT_FILE, rows)
    finally:
        con.close()
    plan.parent_rows = count
    _save_plan(staging_dir, plan)


def _parent_vertex_rows(
    con: Any, store: TablesStore, files: list[TableFile], columns: Mapping[str, str]
) -> Iterator[bytes]:
    for position, row in enumerate(read_table(con, store, files, columns)):
        yield dumps(
            {
                "seq": [*PARENT_SEQ, position],
                "key": row[KEY],
                "doc": encode(row_fields(row)),
            }
        )


def _parent_edge_rows(
    con: Any,
    store: TablesStore,
    files: list[TableFile],
    columns: Mapping[str, str],
    table: EdgeTableContract,
    stager: Stager,
    edge: Any,
) -> Iterator[bytes]:
    for position, row in enumerate(read_table(con, store, files, columns)):
        source = {f: row[SOURCE_PREFIX + f] for f in table.source_identity}
        target = {f: row[TARGET_PREFIX + f] for f in table.target_identity}
        doc = row_fields(row)
        skey = typed_key(source[f] for f in table.source_identity)
        tkey = typed_key(target[f] for f in table.target_identity)
        yield dumps(
            {
                "seq": [*PARENT_SEQ, position],
                "key": row[KEY],
                "skey": skey,
                "tkey": tkey,
                "okey": stager.owner_key(edge, skey, tkey, doc),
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
    contract = tables_contract(schema)
    ec = schema.core_schema.edge_config
    vertex_acc: dict[str, dict[str, ColumnInference]] = {}
    edge_acc: dict[EdgeId, dict[str, ColumnInference]] = {}
    for run in counts.runs:
        if run.type.kind == "vertex":
            name = str(run.type.name)
            untyped = _untyped(contract.vertices[vertex_table_name(name)].columns)
            acc = vertex_acc.setdefault(name, {})
        else:
            assert run.type.edge_id is not None
            edge_id: EdgeId = run.type.edge_id
            declared = ec.declared(edge_id)
            assert declared is not None, edge_id
            untyped = _untyped(contract.edge(edge_id).columns)
            acc = edge_acc.setdefault(declared.edge_id, {})
        if not untyped:
            continue
        for field in untyped:
            acc.setdefault(field, ColumnInference(field))
        for row in _folded(staging_dir, run.slot):
            doc = row["doc"]
            for field in untyped:
                acc[field].add(doc.get(field))
    pins = Pins(
        vertices={
            name: types for name, acc in vertex_acc.items() if (types := _results(acc))
        },
        edges=[
            (edge_id, types)
            for edge_id, acc in edge_acc.items()
            if (types := _results(acc))
        ],
    )
    pinned = pin_types(schema, pins.vertices, pins.edge_map())
    pinned.finish_init()
    return pins, pinned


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
) -> None:
    """Write every folded table of the run as Parquet into the version's directory.

    A table already recorded in *ledger* is skipped; one started but not
    recorded is written again.

    Raises:
        ValueError: A row carries a field the schema does not declare, or two
            rows of a table share a ``_key``.
    """
    contract = tables_contract(schema)
    duckdb = _deps.duckdb()
    con = duckdb.connect()
    try:
        con.execute(
            f"SET temp_directory = {sql_literal(str(staging_dir / 'duckdb.tmp'))}"
        )
        for run in counts.runs:
            chunk = f"table:{run.slot}"
            if ledger.chunk(chunk) is ChunkState.COMMITTED:
                continue
            ledger.started(chunk)
            if run.type.kind == "vertex":
                name = str(run.type.name)
                vertex = contract.vertices[vertex_table_name(name)]
                part = TablesLayout.vertex_part(plan.snapshot_id, name, 0)
                rows = (
                    _vertex_row(vertex, row) for row in _folded(staging_dir, run.slot)
                )
                order = [KEY]
                columns = _typed_columns(vertex.columns)
                label = f"vertex {name!r}"
            else:
                assert run.type.edge_id is not None
                edge = contract.edge(run.type.edge_id)
                part = TablesLayout.edge_part(plan.snapshot_id, edge.edge_id, 0)
                rows = (_edge_row(edge, row) for row in _folded(staging_dir, run.slot))
                order = [c.name for c in edge.columns if c.role == "source"] + [KEY]
                columns = _typed_columns(edge.columns)
                label = f"edge {edge.edge_id}"
            local = store.staged_path(part, staging_dir)
            _write_table(con, staging_dir, run.slot, local, columns, rows, order, label)
            store.publish(local, part)
            ledger.committed(chunk)
    finally:
        con.close()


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
            "tables write declared fields only"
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
            "their values are stored as typed; declare the identity fields' types"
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
    kind: Literal["bulk", "export", "upsert"] = "bulk",
) -> SnapshotManifest:
    """Write ``schema.yaml``, then ``snapshot.yaml``: the version exists from then on.

    Each part's rows and digest are read from the copy :func:`write_tables`
    left at :meth:`~graflo.hq.tables.store.TablesStore.staged_path`.

    Args:
        base: The run's schema as authored, never resolved for a database: it
            tells inferred columns, and with its types pinned it is the
            version's ``schema.yaml``.
        schema: The schema the tables were written under, every type pinned.
    """
    contract = tables_contract(schema)
    base_contract = tables_contract(base)
    parent = store.snapshot(plan.parent) if plan.parent else None
    vertices: dict[str, VertexTable] = dict(parent.vertices) if parent else {}
    edges: dict[str, EdgeTable] = dict(parent.edges) if parent else {}
    duckdb = _deps.duckdb()
    con = duckdb.connect()
    try:
        for run in counts.runs:
            if run.type.kind == "vertex":
                name = vertex_table_name(str(run.type.name))
                table = contract.vertices[name]
                part = TablesLayout.vertex_part(plan.snapshot_id, table.vertex, 0)
                vertices[name] = VertexTable(
                    identity=table.identity_mode,
                    **_entry(
                        con,
                        store.staged_path(part, staging_dir),
                        part,
                        table.columns,
                        base_contract.vertices[name].columns,
                    ),
                )
            else:
                assert run.type.edge_id is not None
                edge = contract.edge(run.type.edge_id)
                part = TablesLayout.edge_part(plan.snapshot_id, edge.edge_id, 0)
                edges[edge.name] = EdgeTable(
                    source=edge.source,
                    target=edge.target,
                    relation=edge.relation,
                    **_entry(
                        con,
                        store.staged_path(part, staging_dir),
                        part,
                        edge.columns,
                        base_contract.edge(edge.edge_id).columns,
                    ),
                )
    finally:
        con.close()
    vertices = dict(sorted(vertices.items()))
    edges = dict(sorted(edges.items()))
    written = declared_schema(base, vertices, edges)
    manifest = SnapshotManifest(
        id=plan.snapshot_id,
        parent=plan.parent,
        created_at=plan.created_at,
        graflo_version=graflo_version(),
        schema_hash=version_schema_hash(written),
        run=RunInfo(kind=kind, scope=scope),
        vertices=vertices,
        edges=edges,
        counts=RunCounts(
            staged=sum(r.staged for r in counts.runs) - (plan.parent_rows or 0),
            folded=sum(r.folded for r in counts.runs),
            rejected=sum(r.rejected for r in counts.runs),
        ),
    )
    store.write_text(TablesLayout.schema_file(plan.snapshot_id), written.to_yaml_str())
    store.write_text(TablesLayout.snapshot_file(plan.snapshot_id), manifest.dumps())
    return manifest


def _entry(
    con: Any,
    path: Path,
    part: str,
    columns: list[Column],
    base_columns: list[Column],
) -> dict[str, Any]:
    rows = int(
        con.execute(
            f"SELECT count(*) FROM read_parquet({sql_literal(str(path))})"
        ).fetchone()[0]
    )
    typed = _typed_columns(columns)
    untyped = {c.name for c in base_columns if c.type is None}
    return {
        "files": [TableFile(path=part, rows=rows, sha256=_sha256(path))],
        "rows": rows,
        "columns": typed,
        "inferred": [c for c in typed if c in untyped],
    }


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as source:
        while block := source.read(1 << 20):
            digest.update(block)
    return digest.hexdigest()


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
    *,
    kind: Literal["bulk", "export", "upsert"] = "bulk",
) -> SnapshotManifest:
    """Infer, write the tables and commit the version of a folded run.

    *schema* is the schema the run staged under (the parent's types pinned);
    *kind* names the run, a bulk ingestion or a database export. A finished
    run returns the version it committed.
    """
    if ledger.has(Phase.TABLED):
        return store.snapshot(plan.snapshot_id)
    if plan.inferred is None:
        pins, pinned = infer_types(schema, staging_dir, counts)
        plan.inferred = pins
        _save_plan(staging_dir, plan)
    else:
        pinned = pin_types(schema, plan.inferred.vertices, plan.inferred.edge_map())
        pinned.finish_init()
    write_tables(pinned, staging_dir, ledger, store, plan, counts)
    manifest = commit_version(
        base, pinned, store, plan, counts, scope, staging_dir, kind=kind
    )
    ledger.mark(Phase.TABLED)
    return manifest


__all__ = [
    "EmitPlan",
    "Pins",
    "commit_version",
    "declared_schema",
    "emit_version",
    "infer_types",
    "parent_pins",
    "plan_emit",
    "same_tables",
    "stage_parent",
    "version_schema",
    "write_tables",
]
