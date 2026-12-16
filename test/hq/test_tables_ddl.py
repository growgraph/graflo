"""SQL/PGQ statements that mount a graph-tables version as a property graph.

The graph has a composite identity (``Flight``), a self-edge (``knows``), two
edges between one pair (``booked``, ``flew``) and one relation joining two
pairs with different properties (``located_in``), so its label is padded.
"""

from __future__ import annotations

import copy
import os
import re
from pathlib import Path
from typing import Any

import duckdb
import pytest
from click.testing import CliRunner

from graflo.architecture.contract.manifest import GraphManifest
from graflo.cli.main import graflo as graflo_cli
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.ddl import version_ddl
from graflo.hq.tables.store import TablesStore
from graflo.onto import DBType

GOLDENS = Path(__file__).parent / "goldens"
WRITE_GOLDENS = os.environ.get("GRAFLO_WRITE_DDL_GOLDENS") == "1"

MANIFEST: dict[str, Any] = {
    "schema": {
        "metadata": {"name": "travel", "version": "1.0.0"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {"name": "Person", "properties": ["pid", "name"], "identity": ["pid"]},
                    {"name": "City", "properties": ["cid"], "identity": ["cid"]},
                    {
                        "name": "Flight",
                        "properties": ["carrier", {"name": "number", "type": "INT"}],
                        "identity": ["carrier", "number"],
                    },
                ]
            },
            "edge_config": {
                "edges": [
                    {"source": "Person", "target": "Person", "relation": "knows",
                     "properties": [{"name": "since", "type": "INT"}]},
                    {"source": "Person", "target": "Flight", "relation": "booked",
                     "properties": ["seat"]},
                    {"source": "Person", "target": "Flight", "relation": "flew",
                     "properties": [{"name": "miles", "type": "INT"}]},
                    {"source": "Person", "target": "City", "relation": "located_in",
                     "properties": [{"name": "since", "type": "INT"}]},
                    {"source": "Flight", "target": "City", "relation": "located_in",
                     "properties": ["gate"]},
                ]
            },
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "trips",
                "pipeline": [
                    {"vertex": "Person", "from": {"pid": "pid", "name": "name"},
                     "role": "self"},
                    {"vertex": "Person", "from": {"pid": "friend"}, "role": "friend"},
                    {"vertex": "City", "from": {"cid": "cid"}},
                    {"vertex": "Flight", "from": {"carrier": "carrier", "number": "number"}},
                    {"edge": {"from": "Person", "to": "Person", "relation": "knows",
                              "match_source": "self", "match_target": "friend",
                              "properties": ["since"]}},
                    {"edge": {"from": "Person", "to": "Flight", "relation": "booked",
                              "match_source": "self", "properties": ["seat"]}},
                    {"edge": {"from": "Person", "to": "Flight", "relation": "flew",
                              "match_source": "self", "properties": ["miles"]}},
                    {"edge": {"from": "Person", "to": "City", "relation": "located_in",
                              "match_source": "self", "properties": ["since"]}},
                    {"edge": {"from": "Flight", "to": "City", "relation": "located_in",
                              "properties": ["gate"]}},
                ],
            }
        ]
    },
}  # fmt: skip

ROWS = [
    {"pid": "p1", "name": "Ann", "friend": "p2", "cid": "c1", "carrier": "LH",
     "number": 100, "seat": "1A", "miles": 500, "since": 2001, "gate": "B2"},
    {"pid": "p2", "name": "Bo", "friend": "p1", "cid": "c2", "carrier": "AF",
     "number": 7, "seat": "3C", "miles": 900, "since": 2010, "gate": "K1"},
]  # fmt: skip


@pytest.fixture(scope="module")
def version(tmp_path_factory: pytest.TempPathFactory) -> tuple[TablesStore, str]:
    return _emit(tmp_path_factory.mktemp("ddl"), MANIFEST)


def _emit(work: Path, config: dict[str, Any], rows: list[dict[str, Any]] = ROWS):
    manifest = GraphManifest.from_config(copy.deepcopy(config))
    manifest.finish_init()
    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source(data=[dict(r) for r in rows]),
        resource_name="trips",
    )
    params = IngestionParams(
        mode="bulk",
        staging_dir=work / "staging",
    )
    GraphEngine(target_db_flavor=DBType.GRAPH_TABLES).ingest(
        manifest,
        GraphTablesConfig(root=work / "store"),
        params,
        data_source_registry=registry,
    )
    store = TablesStore(work / "store")
    latest = store.latest()
    assert latest is not None
    return store, latest


def _golden(name: str, text: str, snapshot_id: str) -> None:
    text = text.replace(snapshot_id, "<ID>")
    path = GOLDENS / name
    if WRITE_GOLDENS:
        path.write_text(text)
    assert text == path.read_text()


def _statements(text: str) -> list[str]:
    body = "\n".join(line for line in text.splitlines() if not line.startswith("--"))
    return [s.strip() for s in body.split(";") if s.strip()]


def _mount(con: Any, text: str) -> None:
    """Run every statement but the graph's, which needs DuckPGQ."""
    for statement in _statements(text):
        if not statement.startswith("CREATE OR REPLACE PROPERTY GRAPH"):
            con.execute(statement)


# -- goldens ----------------------------------------------------------------------


def test_the_duckpgq_statements_are_the_golden_ones(version) -> None:
    store, snapshot_id = version
    text = version_ddl(store, snapshot_id, "duckpgq", location="/data/graph")
    _golden("ddl_duckpgq.sql", text, snapshot_id)


def test_the_bigquery_statements_are_the_golden_ones(version) -> None:
    store, snapshot_id = version
    text = version_ddl(
        store, snapshot_id, "bigquery", location="gs://bucket/graph", dataset="ds"
    )
    _golden("ddl_bigquery.sql", text, snapshot_id)


# -- mounting ---------------------------------------------------------------------


def test_plain_duckdb_mounts_every_table_of_the_version(version) -> None:
    store, snapshot_id = version
    con = duckdb.connect()
    _mount(con, version_ddl(store, snapshot_id, "duckpgq"))
    snapshot = store.snapshot(snapshot_id)
    for name, table in {**snapshot.vertices, **snapshot.edges}.items():
        (rows,) = con.execute(f'SELECT count(*) FROM "{name}"').fetchone() or (None,)
        assert rows == table.rows, name
    (joined,) = con.execute(
        'SELECT count(*) FROM "Person__flew__Flight" e JOIN "Flight" f '
        'ON (e."_dst_carrier", e."_dst_number") = (f."carrier", f."number")'
    ).fetchone() or (None,)
    assert joined == snapshot.edges["Person__flew__Flight"].rows


def test_a_declared_table_no_run_wrote_is_mounted_empty(tmp_path: Path) -> None:
    store, snapshot_id = _emit(tmp_path, MANIFEST)
    snapshot = store.snapshot(snapshot_id)
    del snapshot.edges["Person__knows__Person"]
    store.write_text(store.layout.snapshot_file(snapshot_id), snapshot.dumps())
    text = version_ddl(store, snapshot_id, "duckpgq")
    assert 'LABEL "Person__knows__Person"' in text
    con = duckdb.connect()
    _mount(con, text)
    (rows,) = con.execute(
        'SELECT count(*) FROM "Person__knows__Person"'
    ).fetchone() or (None,)
    assert rows == 0
    columns = [c[0] for c in con.execute('DESCRIBE "Person__knows__Person"').fetchall()]
    assert {"_src_pid", "_dst_pid", "since"} <= set(columns)


def test_duckpgq_answers_a_one_hop_query_per_label(version) -> None:
    con = duckdb.connect()
    try:
        con.execute("LOAD duckpgq")
    except duckdb.Error:
        pytest.skip(
            "the DuckPGQ extension is not installed (INSTALL duckpgq FROM community)"
        )
    try:
        con.execute("SET active_grammar_extensions = ['duckpgq']")
    except duckdb.Error:
        pass  # DuckDB before 2 enables an extension's grammar on LOAD
    store, snapshot_id = version
    for statement in _statements(version_ddl(store, snapshot_id, "duckpgq")):
        con.execute(statement)
    snapshot = store.snapshot(snapshot_id)
    for name, table in snapshot.edges.items():
        query = (
            f"FROM GRAPH_TABLE (travel MATCH (a:{table.source})-[e:{name}]->"
            f"(b:{table.target}) COLUMNS (a.{_first_identity(table.source)}))"
        )
        (rows,) = con.execute(f"SELECT count(*) FROM ({query})").fetchone() or (None,)
        assert rows == table.rows, name


def _first_identity(vertex: str) -> str:
    return {"Person": "pid", "City": "cid", "Flight": "carrier"}[vertex]


# -- refusals ---------------------------------------------------------------------


def test_bigquery_needs_a_dataset_and_a_cloud_storage_location(version) -> None:
    store, snapshot_id = version
    with pytest.raises(ValueError, match="dataset"):
        version_ddl(store, snapshot_id, "bigquery", location="gs://b/g")
    with pytest.raises(ValueError, match="gs://"):
        version_ddl(store, snapshot_id, "bigquery", dataset="ds")


def test_a_label_giving_one_property_two_types_is_refused(tmp_path: Path) -> None:
    config = copy.deepcopy(MANIFEST)
    edges = config["schema"]["core_schema"]["edge_config"]["edges"]
    edges[4]["properties"] = ["gate", {"name": "since", "type": "STRING"}]
    steps = config["ingestion_model"]["resources"][0]["pipeline"]
    steps[-1]["edge"]["properties"] = ["gate", "since"]
    store, snapshot_id = _emit(tmp_path, config)
    with pytest.raises(ValueError, match=r"label 'located_in': property 'since'"):
        version_ddl(store, snapshot_id, "bigquery", location="gs://b/g", dataset="ds")
    # DuckPGQ labels each edge table by its own name, so no label is shared.
    assert 'LABEL "Flight__located_in__City"' in version_ddl(
        store, snapshot_id, "duckpgq"
    )


def test_duckpgq_refuses_tables_whose_names_differ_only_in_case(
    tmp_path: Path,
) -> None:
    config = copy.deepcopy(MANIFEST)
    vertices = config["schema"]["core_schema"]["vertex_config"]["vertices"]
    vertices.append({"name": "city", "properties": ["cid"], "identity": ["cid"]})
    store, snapshot_id = _emit(tmp_path, config)
    with pytest.raises(ValueError, match="'City' and 'city' differ only in case"):
        version_ddl(store, snapshot_id, "duckpgq")


def test_a_column_name_bigquery_reserves_is_refused(tmp_path: Path) -> None:
    config = copy.deepcopy(MANIFEST)
    city = config["schema"]["core_schema"]["vertex_config"]["vertices"][1]
    city["properties"].append("_FILE_NAME")
    steps = config["ingestion_model"]["resources"][0]["pipeline"]
    steps[2]["from"]["_FILE_NAME"] = "gate"
    store, snapshot_id = _emit(tmp_path, config)
    with pytest.raises(ValueError, match="reserves the column name '_FILE_NAME'"):
        version_ddl(store, snapshot_id, "bigquery", location="gs://b/g", dataset="ds")


# -- the CLI ----------------------------------------------------------------------


def test_the_cli_prints_the_statements(version) -> None:
    store, snapshot_id = version
    result = CliRunner().invoke(
        graflo_cli,
        ["tables", "ddl", str(store.root), "--dialect", "duckpgq", "--graph", "g"],
    )
    assert result.exit_code == 0, result.output
    assert 'CREATE OR REPLACE PROPERTY GRAPH "g"' in result.output
    assert re.search(
        rf"{re.escape(str(store.root))}/snapshots/{snapshot_id}/", result.output
    )
    refused = CliRunner().invoke(
        graflo_cli, ["tables", "ddl", str(store.root), "--dialect", "bigquery"]
    )
    assert refused.exit_code != 0 and "dataset" in refused.output
