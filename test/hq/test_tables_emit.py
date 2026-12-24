"""Emitting graph-tables versions from bulk runs (``ingest --bulk --tables``).

The oracle is the bulk contract: the version a run writes holds the graph an
upsert ingestion of the same input holds, and a version built on a parent
holds what one run over both inputs holds.
"""

from __future__ import annotations

import copy
import gzip
import json
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.tables.contract import (
    HASH,
    KEY,
    NEUTRAL_FLAVOR,
    row_hash,
)
from graflo.architecture.tables.types import ColumnTypeConflict
from graflo.connections.grafeo import GrafeoConfig
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables import emit as emit_module
from graflo.hq.tables.store import TablesStore
from graflo.hq.write_prepare import WriteContext
from graflo.onto import DBType
from test.bulk.contract import MANIFEST, ROWS, export, ingest

EXAMPLES = Path(__file__).resolve().parents[2] / "examples"
EDGE = "Person__lives_in__City"


def _manifest(config: dict[str, Any] = MANIFEST) -> GraphManifest:
    out = GraphManifest.from_config(json.loads(json.dumps(config)))
    out.finish_init()
    return out


def _registry(rows: list[dict[str, Any]]) -> DataSourceRegistry:
    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source(data=[dict(r) for r in rows]),
        resource_name="people",
    )
    return registry


def _emit(
    store: Path,
    staging: Path,
    rows: list[dict[str, Any]] = ROWS,
    *,
    config: dict[str, Any] = MANIFEST,
    rebuild: bool = False,
) -> str:
    """Write *rows* as a new version of *store*; return its id."""
    params = IngestionParams(
        mode="bulk",
        staging_dir=staging,
        rebuild=rebuild,
        batch_size=2,
    )
    GraphEngine(target_db_flavor=DBType.GRAPH_TABLES).ingest(
        _manifest(config),
        GraphTablesConfig(root=store),
        params,
        data_source_registry=_registry(rows),
    )
    latest = TablesStore(store).latest()
    assert latest is not None
    return latest


def _table(store: Path, snapshot_id: str, kind: str, name: str) -> list[dict]:
    """A table's rows, read with DuckDB alone, sorted by ``_key``."""
    snapshot = TablesStore(store).snapshot(snapshot_id)
    entry = (snapshot.vertices if kind == "vertices" else snapshot.edges)[name]
    paths = [str(store / f.path) for f in entry.files]
    relation = duckdb.sql(f"SELECT * FROM read_parquet({paths}) ORDER BY _key")
    assert relation is not None
    return [
        dict(zip(relation.columns, row, strict=True)) for row in relation.fetchall()
    ]


def _graph(store: Path, snapshot_id: str) -> dict[str, list[dict]]:
    snapshot = TablesStore(store).snapshot(snapshot_id)
    out = {
        name: _table(store, snapshot_id, "vertices", name) for name in snapshot.vertices
    }
    out |= {name: _table(store, snapshot_id, "edges", name) for name in snapshot.edges}
    return out


def _non_null(row: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if v is not None and k not in (KEY, HASH)}


# -- the contract -----------------------------------------------------------------


def test_a_version_holds_the_graph_an_upsert_holds(tmp_path: Path) -> None:
    upsert = GraphTablesConfig(root=tmp_path / "upsert")
    ingest(upsert, IngestionParams(batch_size=2))
    expected = export(upsert)

    version = _emit(tmp_path / "store", tmp_path / "staging")
    graph = _graph(tmp_path / "store", version)

    for vertex in ("Person", "City"):
        docs = [_non_null(json.loads(d)) for d in expected[vertex]]
        rows = [_non_null(r) for r in graph[vertex]]
        assert sorted(map(_dumps, rows)) == sorted(map(_dumps, docs))
    edges = sorted(
        _dumps([[r["_src_pid"]], [r["_dst_cid"]], _non_null(_props(r))])
        for r in graph[EDGE]
    )
    upserted = sorted(
        _dumps([s, t, _non_null(p)])
        for s, t, p in map(json.loads, expected[str(("Person", "City", "lives_in"))])
    )
    assert edges == upserted


def _props(row: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if not k.startswith(("_src_", "_dst_"))}


def _dumps(value: Any) -> str:
    return json.dumps(value, sort_keys=True, default=str)


def test_keys_and_hashes_read_back_as_the_contract_defines_them(tmp_path: Path) -> None:
    store = tmp_path / "store"
    version = _emit(store, tmp_path / "staging")
    snapshot = TablesStore(store).snapshot(version)
    contract = TablesStore(store).version_schema(version).contract

    for name, entry in snapshot.vertices.items():
        for row in _table(store, version, "vertices", name):
            assert row[KEY] == contract.vertices[name].key(row)
            assert row[HASH] == row_hash(row, entry.columns)
    for name, entry in snapshot.edges.items():
        table = contract.edge((entry.source, entry.target, entry.relation))
        rows = _table(store, version, "edges", name)
        for row in rows:
            assert row[KEY] == table.key(row)
            assert row[HASH] == row_hash(row, entry.columns)
        # Edge parts are sorted by their source key.
        assert [r["_src_pid"] for r in rows] == sorted(r["_src_pid"] for r in rows)


def test_untyped_fields_are_inferred_into_the_columns_and_the_schema_stays_authored(
    tmp_path: Path,
) -> None:
    store = tmp_path / "store"
    version = _emit(store, tmp_path / "staging")
    snapshot = TablesStore(store).snapshot(version)
    held = TablesStore(store).version_schema(version)

    edge = snapshot.edges[EDGE]
    assert edge.columns["since"] == "int64"
    inferred = held.inferred()
    assert "since" in inferred[EDGE] and "role" in inferred[EDGE]
    assert snapshot.vertices["Person"].columns["tags"] == "list<string>"
    assert "tags" not in inferred.get("Person", [])
    (authored,) = held.authored.core_schema.edge_config.edges
    assert {f.name: f.type for f in authored.properties}["since"] is None
    (pinned,) = held.pinned().core_schema.edge_config.edges
    assert {f.name: f.type for f in pinned.properties}["since"] == "INT"


# -- versions ----------------------------------------------------------------------


def _rows_of(graph: dict[str, list[dict]]) -> dict[str, list[str]]:
    return {name: sorted(map(_dumps, rows)) for name, rows in graph.items()}


def test_a_version_on_a_parent_equals_a_rebuild_over_both_inputs(
    tmp_path: Path,
) -> None:
    first = _emit(tmp_path / "chain", tmp_path / "s1", ROWS[:4])
    second = _emit(tmp_path / "chain", tmp_path / "s2", ROWS[4:])
    rebuilt = _emit(tmp_path / "whole", tmp_path / "s3", ROWS)

    store = TablesStore(tmp_path / "chain")
    assert store.snapshot(second).parent == first
    assert store.versions() == [first, second]
    assert _rows_of(_graph(tmp_path / "chain", second)) == _rows_of(
        _graph(tmp_path / "whole", rebuilt)
    )


def test_a_table_the_run_does_not_touch_keeps_its_parent_files(tmp_path: Path) -> None:
    config = copy.deepcopy(MANIFEST)
    config["ingestion_model"]["resources"].append(
        {"name": "cities", "pipeline": [{"vertex": "City", "from": {"cid": "cid"}}]}
    )
    store = tmp_path / "store"
    first = _emit(store, tmp_path / "s1", config=config)

    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source(data=[{"cid": "c9"}]),
        resource_name="cities",
    )
    params = IngestionParams(
        mode="bulk",
        staging_dir=tmp_path / "s2",
        resources=["cities"],
    )
    GraphEngine(target_db_flavor=DBType.GRAPH_TABLES).ingest(
        _manifest(config),
        GraphTablesConfig(root=store),
        params,
        data_source_registry=registry,
    )
    tables = TablesStore(store)
    second = tables.latest()
    assert second is not None and second != first
    before, after = tables.snapshot(first), tables.snapshot(second)
    assert after.vertices["Person"] == before.vertices["Person"]
    assert after.edges[EDGE] == before.edges[EDGE]
    assert after.vertices["City"].rows == before.vertices["City"].rows + 1


def test_a_pinned_type_coerces_the_next_run(tmp_path: Path) -> None:
    store = tmp_path / "store"
    _emit(store, tmp_path / "s1", ROWS[:2])
    later = [{"pid": "p9", "cid": "c9", "role": "home", "since": "2024"}]
    version = _emit(store, tmp_path / "s2", later)

    rows = _table(store, version, "edges", EDGE)
    assert {r["since"] for r in rows if r["_src_pid"] == "p9"} == {2024}


def test_a_retyped_property_needs_a_rebuild(tmp_path: Path) -> None:
    store = tmp_path / "store"
    first = _emit(store, tmp_path / "s1")
    changed = copy.deepcopy(MANIFEST)
    (edge,) = changed["schema"]["core_schema"]["edge_config"]["edges"]
    edge["properties"] = ["role", {"name": "since", "type": "STRING"}]

    with pytest.raises(ValueError, match="--rebuild") as refused:
        _emit(store, tmp_path / "s2", config=changed)
    assert "tables extend" not in str(refused.value)
    rebuilt = _emit(store, tmp_path / "s3", config=changed, rebuild=True)
    assert TablesStore(store).snapshot(rebuilt).parent is None
    assert rebuilt != first


def test_values_agreeing_on_no_type_refuse_the_version(tmp_path: Path) -> None:
    rows = [*ROWS, {"pid": "p8", "cid": "c8", "role": "home", "since": "long ago"}]
    with pytest.raises(ColumnTypeConflict, match="since"):
        _emit(tmp_path / "store", tmp_path / "staging", rows)
    assert TablesStore(tmp_path / "store").versions() == []


def test_a_record_whose_value_does_not_fit_its_declared_type_is_refused_whole(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The cast refuses the record, as on every write path; none of it is written."""
    config = copy.deepcopy(MANIFEST)
    edge = config["schema"]["core_schema"]["edge_config"]["edges"][0]
    edge["properties"] = ["role", {"name": "since", "type": "INT"}]
    rows = [*ROWS, {"pid": "p8", "cid": "c8", "role": "home", "since": "long ago"}]
    with caplog.at_level("ERROR"):
        version = _emit(tmp_path / "store", tmp_path / "staging", rows, config=config)

    assert "property 'since'" in caplog.text and "'long ago'" in caplog.text
    edges = _table(tmp_path / "store", version, "edges", EDGE)
    assert "p8" not in {r["_src_pid"] for r in edges}
    persons = _table(tmp_path / "store", version, "vertices", "Person")
    assert "p8" not in {r["pid"] for r in persons}


# -- resume and commit ------------------------------------------------------------


def test_an_interrupted_emit_resumes_to_the_same_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = emit_module._write_table
    calls: list[str] = []

    def _crash(*args: Any, **kwargs: Any) -> None:
        calls.append(args[2])
        real(*args, **kwargs)
        if len(calls) == 2:
            raise RuntimeError("disk full")

    monkeypatch.setattr(emit_module, "_write_table", _crash)
    with pytest.raises(RuntimeError, match="disk full"):
        _emit(tmp_path / "store", tmp_path / "staging")
    assert TablesStore(tmp_path / "store").versions() == []
    resumed = _emit(tmp_path / "store", tmp_path / "staging")
    # The first table is kept; the one in doubt is written again, then the rest.
    assert calls[2] == calls[1] and calls[0] not in calls[2:]
    assert len(calls) == 4

    monkeypatch.setattr(emit_module, "_write_table", real)
    whole = _emit(tmp_path / "other", tmp_path / "staging2")
    assert _rows_of(_graph(tmp_path / "store", resumed)) == _rows_of(
        _graph(tmp_path / "other", whole)
    )


def test_a_version_without_its_snapshot_file_does_not_exist(tmp_path: Path) -> None:
    store = tmp_path / "store"
    first = _emit(store, tmp_path / "s1")
    orphan = store / "snapshots" / "29990101T000000Z-0000"
    (orphan / "vertices").mkdir(parents=True)
    assert TablesStore(store).versions() == [first]
    assert TablesStore(store).latest() == first


# -- refusals ---------------------------------------------------------------------


def test_a_rebuild_is_refused_into_a_database(tmp_path: Path) -> None:
    """Only a graph-tables run writes a version on no parent; nothing is read first."""
    params = IngestionParams(
        mode="bulk", staging_dir=tmp_path / "staging", rebuild=True
    )
    with pytest.raises(ValueError, match="rebuild is for a graph-tables target"):
        GraphEngine(target_db_flavor=DBType.GRAFEO).ingest(
            _manifest(),
            GrafeoConfig(database="never_written"),
            params,
            data_source_registry=_registry(ROWS),
        )
    assert not (tmp_path / "staging").exists()
    with pytest.raises(ValueError, match="commit_every"):
        IngestionParams(
            mode="bulk", staging_dir=tmp_path / "staging", commit_every_batches=2
        )


def test_blank_vertices_get_the_same_key_in_every_version(tmp_path: Path) -> None:
    """A blank key is derived from its record, so two runs agree on it."""
    config = copy.deepcopy(MANIFEST)
    vertices = config["schema"]["core_schema"]["vertex_config"]["vertices"]
    vertices[1] = {
        "name": "City",
        "properties": [{"name": "label", "type": "STRING"}],
        "blank": True,
    }
    config["ingestion_model"]["resources"][0]["pipeline"][1] = {
        "vertex": "City",
        "from": {"label": "label"},
    }
    first = _emit(tmp_path / "a", tmp_path / "s1", config=config)
    second = _emit(tmp_path / "b", tmp_path / "s2", config=config)
    cities = _table(tmp_path / "a", first, "vertices", "City")
    assert len(cities) == len({r["id"] for r in cities}) > 0
    assert len(_table(tmp_path / "a", first, "edges", EDGE)) > 0
    assert _rows_of(_graph(tmp_path / "a", first)) == _rows_of(
        _graph(tmp_path / "b", second)
    )
    assert (
        TablesStore(tmp_path / "a").snapshot(first).vertices["City"].identity == "blank"
    )


def _assigned_city() -> dict[str, Any]:
    config = copy.deepcopy(MANIFEST)
    vertices = config["schema"]["core_schema"]["vertex_config"]["vertices"]
    vertices[1] = {"name": "City", "properties": ["id", "label"], "assigned": True}
    config["ingestion_model"]["resources"][0]["pipeline"][1] = {
        "vertex": "City",
        "from": {"id": "cid", "label": "label"},
    }
    return config


def test_a_record_whose_assigned_vertex_has_no_uuid_is_refused(
    tmp_path: Path,
) -> None:
    """A version mints no assigned UUID: only the source's enter, so runs agree."""
    paris, lyon = (
        "0b5e7a1c-6f43-4d4e-9a55-0d6b3c2f9e01",
        "5d0c2a8e-1b7f-4c39-8e2a-7f4b6a9d1c02",
    )
    rows = [
        {"pid": "p1", "cid": paris, "label": "Paris", "role": "home"},
        {"pid": "p2", "cid": lyon, "label": "Lyon", "role": "work"},
        {"pid": "p9", "label": "Nowhere", "role": "home"},
    ]
    config = _assigned_city()
    sink = tmp_path / "errors.jsonl"
    params = IngestionParams(
        mode="bulk",
        staging_dir=tmp_path / "staging",
        doc_error_sink_path=sink,
    )
    GraphEngine(target_db_flavor=DBType.GRAPH_TABLES).ingest(
        _manifest(config),
        GraphTablesConfig(root=tmp_path / "store"),
        params,
        data_source_registry=_registry(rows),
    )
    store = tmp_path / "store"
    first = TablesStore(store).latest()
    assert first is not None

    # The whole record is refused: its Person and its edge too.
    assert {r["id"] for r in _table(store, first, "vertices", "City")} == {paris, lyon}
    assert {r["pid"] for r in _table(store, first, "vertices", "Person")} == {
        "p1",
        "p2",
    }
    assert len(_table(store, first, "edges", EDGE)) == 2
    errors = [
        json.loads(line) for line in gzip.decompress(sink.read_bytes()).splitlines()
    ]
    assert len(errors) == 1 and "does not mint" in json.dumps(errors[0])
    assert TablesStore(store).snapshot(first).vertices["City"].identity == "assigned"

    # The same input gives the same keys: a rebuild diffs as unchanged.
    again = _emit(store, tmp_path / "staging2", rows, config=config, rebuild=True)
    assert _rows_of(_graph(store, again)) == _rows_of(_graph(store, first))


def test_a_store_root_that_holds_other_files_is_refused(tmp_path: Path) -> None:
    (tmp_path / "store").mkdir()
    (tmp_path / "store" / "notes.txt").write_text("mine")
    with pytest.raises(ValueError, match="no store.yaml"):
        _emit(tmp_path / "store", tmp_path / "staging")


# -- vertex weights (example 05) ----------------------------------------------------


def test_a_weighted_edge_writes_its_weight_column(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    example = EXAMPLES / "05-vertex-filters-and-weights"
    monkeypatch.chdir(example)
    manifest = GraphManifest.from_config(
        yaml.safe_load((example / "manifest.yaml").read_text())
    )
    manifest.finish_init()
    params = IngestionParams(
        mode="bulk",
        staging_dir=tmp_path / "staging",
    )
    GraphEngine(target_db_flavor=DBType.GRAPH_TABLES).ingest(
        manifest, GraphTablesConfig(root=tmp_path / "store"), params
    )

    store = TablesStore(tmp_path / "store")
    snapshot = store.snapshot(str(store.latest()))
    (edge,) = snapshot.edges.values()
    assert "metric@name" in edge.columns and edge.rows > 0


# -- the neutral flavor ---------------------------------------------------------------


def _example_manifests_with_a_schema() -> list[Path]:
    """The shipped manifests that hold a schema; a bindings-only one has none to stage."""
    return sorted(
        p
        for p in EXAMPLES.glob("*/manifest*.yaml")
        if GraphManifest.from_config(yaml.safe_load(p.read_text())).graph_schema
        is not None
    )


@pytest.mark.parametrize(
    "path", _example_manifests_with_a_schema(), ids=lambda p: p.parent.name
)
def test_the_neutral_flavor_keeps_every_logical_name(path: Path) -> None:
    """A version is database-neutral: staging under its flavor renames nothing."""
    schema = GraphManifest.from_config(
        yaml.safe_load(path.read_text())
    ).require_schema()
    schema.db_profile.db_flavor = NEUTRAL_FLAVOR
    schema.finish_init()
    ctx = WriteContext.for_flavor(schema, NEUTRAL_FLAVOR)
    logical = schema.core_schema.vertex_config
    vc = ctx.db_aware.vertex_config
    for vertex in logical.vertex_set:
        assert vc.vertex_dbname(vertex) == vertex
        assert vc.identity_properties(vertex) == logical.identity_properties(vertex)
        assert [f.name for f in vc.properties(vertex)] == logical.property_names(vertex)
    ec = ctx.db_aware.edge_config
    for edge in schema.core_schema.edge_config.edges:
        tokens = [
            t for key in edge.identities for t in key if t not in ("source", "target")
        ]
        assert set(ec.relationship_merge_property_names(edge)) <= {"relation", *tokens}


def test_a_run_stopped_after_its_commit_resumes_to_that_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = emit_module.commit_version

    def _commit_then_crash(*args: Any, **kwargs: Any) -> Any:
        real(*args, **kwargs)
        raise RuntimeError("power cut")

    monkeypatch.setattr(emit_module, "commit_version", _commit_then_crash)
    with pytest.raises(RuntimeError, match="power cut"):
        _emit(tmp_path / "store", tmp_path / "staging")
    (committed,) = TablesStore(tmp_path / "store").versions()
    monkeypatch.setattr(emit_module, "commit_version", real)

    assert _emit(tmp_path / "store", tmp_path / "staging") == committed
    assert TablesStore(tmp_path / "store").versions() == [committed]


def test_the_cli_writes_a_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from click.testing import CliRunner

    from graflo.cli.ingest import ingest as ingest_cli

    example = EXAMPLES / "05-vertex-filters-and-weights"
    monkeypatch.chdir(example)
    target = tmp_path / "store.yaml"
    target.write_text(
        yaml.safe_dump({"db_type": "graph_tables", "root": str(tmp_path / "store")})
    )
    args = [
        "--schema-path",
        str(example / "manifest.yaml"),
        "--db-config-path",
        str(target),
        "--bulk",
        "--staging-dir",
        str(tmp_path / "staging"),
    ]
    result = CliRunner().invoke(ingest_cli, args)
    assert result.exit_code == 0, result.output
    assert len(TablesStore(tmp_path / "store").versions()) == 1

    upsert = CliRunner().invoke(
        ingest_cli,
        [
            "--schema-path",
            str(example / "manifest.yaml"),
            "--db-config-path",
            str(target),
        ],
    )
    assert upsert.exit_code == 0, upsert.output
    assert len(TablesStore(tmp_path / "store").versions()) == 2
