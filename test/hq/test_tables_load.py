"""Loading graph-tables versions into a database (``graflo tables load``).

The oracle is the bulk contract: a version of the contract input, loaded in
bulk or by upsert, holds the graph a direct bulk load of the input holds,
null fields aside (a version keeps no absent field).
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from click.testing import CliRunner

from graflo.architecture.contract.manifest import GraphManifest
from graflo.cli.main import graflo as graflo_cli
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.db.graph_tables.connection import GraphTablesConnection
from graflo.db.manager import ConnectionManager
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.store import TablesStore, target_identity
from graflo.onto import DBType
from test.bulk import contract
from test.bulk.contract import (
    MANIFEST,
    assert_version_loads_equal_bulk,
    emit_version,
    export,
    without_nulls,
)


def _fresh(tmp_path: Path):
    def fresh(label: str) -> GraphTablesConfig:
        return GraphTablesConfig(root=tmp_path / "db" / label)

    return fresh


def _schema(config: dict[str, Any] = MANIFEST):
    manifest = GraphManifest.from_config(json.loads(json.dumps(config)))
    manifest.finish_init()
    return manifest.require_schema()


# -- the contract -----------------------------------------------------------------


def test_a_loaded_version_holds_the_graph_a_bulk_load_holds(tmp_path: Path) -> None:
    graph = assert_version_loads_equal_bulk(_fresh(tmp_path), tmp_path / "work")
    assert len(graph[str(("Person", "City", "lives_in"))]) == 5


def test_an_interrupted_bulk_load_resumes_to_the_same_graph(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = tmp_path / "store"
    version = emit_version(store, tmp_path / "emit")
    conf = GraphTablesConfig(root=tmp_path / "db")
    real = GraphTablesConnection.bulk_write_edges

    def _fail(self, schema, chunk) -> None:
        real(self, schema, chunk)
        raise RuntimeError("connection lost")

    monkeypatch.setattr(GraphTablesConnection, "bulk_write_edges", _fail)
    with pytest.raises(RuntimeError, match="connection lost"):
        GraphEngine().load_version(
            store, conf, mode="bulk", staging_dir=tmp_path / "load"
        )
    assert TablesStore(store).watermark(target_identity(conf)) is None
    monkeypatch.setattr(GraphTablesConnection, "bulk_write_edges", real)
    GraphEngine().load_version(store, conf, mode="bulk", staging_dir=tmp_path / "load")

    whole = GraphTablesConfig(root=tmp_path / "whole")
    GraphEngine().load_version(
        store, whole, version, mode="bulk", staging_dir=tmp_path / "load2"
    )
    assert without_nulls(export(conf)) == without_nulls(export(whole))


# -- the schema -------------------------------------------------------------------


def test_a_version_schema_holds_no_index_a_flavor_generated(tmp_path: Path) -> None:
    """``schema.yaml`` is the schema as declared, so each target compiles its own.

    Resolved for the neutral flavor, an edge identity compiles to a unique index
    on its properties alone; saved as declared, ArangoDB would enforce it over
    the whole edge collection instead of per endpoint pair.
    """
    from graflo.hq.tables.load import load_schema

    store = tmp_path / "store"
    version = emit_version(store, tmp_path / "emit")
    assert (
        TablesStore(store).version_schema(version).authored.db_profile.edge_specs == []
    )

    schema = load_schema(TablesStore(store), version, DBType.ARANGO)
    resolved = schema.resolve_db_aware(DBType.ARANGO).db_profile
    indexes = [
        index.fields
        for spec in resolved.edge_specs
        for index in spec.indexes
        if index.unique
    ]
    assert indexes and all(fields[:2] == ["_from", "_to"] for fields in indexes)
    assert schema.db_profile.edge_specs == []


def test_a_schema_that_stores_the_same_tables_differently_is_accepted(
    tmp_path: Path,
) -> None:
    store = tmp_path / "store"
    version = emit_version(store, tmp_path / "emit")
    config = copy.deepcopy(MANIFEST)
    config["schema"]["db_profile"] = {
        "vertex_indexes": {"Person": [{"fields": ["name"]}]}
    }
    conf = GraphTablesConfig(root=tmp_path / "db")
    GraphEngine().load_version(
        store,
        conf,
        version,
        schema=_schema(config),
        mode="bulk",
        staging_dir=tmp_path / "load",
    )
    assert export(conf)["Person"]


def test_a_schema_that_gives_other_tables_is_refused(tmp_path: Path) -> None:
    store = tmp_path / "store"
    version = emit_version(store, tmp_path / "emit")
    config = copy.deepcopy(MANIFEST)
    person = config["schema"]["core_schema"]["vertex_config"]["vertices"][0]
    person["properties"].append({"name": "age", "type": "INT"})
    conf = GraphTablesConfig(root=tmp_path / "db")
    with pytest.raises(ValueError, match="column 'age' is new"):
        GraphEngine().load_version(
            store,
            conf,
            version,
            schema=_schema(config),
            mode="bulk",
            staging_dir=tmp_path / "load",
        )


def test_a_profile_change_needs_no_rebuild_to_emit(tmp_path: Path) -> None:
    """Only a change to what the tables hold makes a run start a new chain."""
    store = tmp_path / "store"
    first = emit_version(store, tmp_path / "emit1")
    config = copy.deepcopy(MANIFEST)
    config["schema"]["db_profile"] = {
        "vertex_indexes": {"Person": [{"fields": ["name"]}]}
    }
    params = IngestionParams(mode="bulk", staging_dir=tmp_path / "emit2", batch_size=2)
    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source(
            data=[dict(r) for r in contract.ROWS]
        ),
        resource_name="people",
    )
    manifest = GraphManifest.from_config(json.loads(json.dumps(config)))
    manifest.finish_init()
    GraphEngine(target_db_flavor=DBType.GRAPH_TABLES).ingest(
        manifest, GraphTablesConfig(root=store), params, data_source_registry=registry
    )
    second = TablesStore(store).latest()
    assert second is not None and second != first
    assert TablesStore(store).snapshot(second).parent == first
    assert (
        TablesStore(store)
        .version_schema(second)
        .authored.db_profile.vertex_indexes["Person"]
    )


# -- the watermark and the staging directory --------------------------------------------


def test_a_completed_load_records_the_version_the_target_holds(tmp_path: Path) -> None:
    store = tmp_path / "store"
    version = emit_version(store, tmp_path / "emit")
    conf = GraphTablesConfig(root=tmp_path / "db")
    GraphEngine().load_version(store, conf, mode="bulk", staging_dir=tmp_path / "load")

    mark = TablesStore(store).watermark(target_identity(conf))
    assert mark is not None
    assert (mark.snapshot, mark.mode) == (version, "bulk")
    assert mark.target.path == str((tmp_path / "db").resolve())
    files = list((store / "targets").iterdir())
    assert [f.name for f in files] == [f"{mark.target.target_id()}.yaml"]


def test_a_target_identity_carries_no_credentials() -> None:
    from graflo.connections.onto import Neo4jConfig

    conf = Neo4jConfig(
        uri="bolt://ann:secret@db.example:7687/x?token=t", password="secret"
    )
    identity = target_identity(conf)
    assert identity.uri == "bolt://db.example:7687/x"
    assert "secret" not in yaml.safe_dump(identity.model_dump())
    other = target_identity(
        Neo4jConfig(uri="bolt://bo:other@db.example:7687/x", password="other")
    )
    assert other.target_id() == identity.target_id()


def test_a_staging_directory_loads_one_version(tmp_path: Path) -> None:
    store = tmp_path / "store"
    first = emit_version(store, tmp_path / "emit1")
    second = emit_version(store, tmp_path / "emit2")
    conf = GraphTablesConfig(root=tmp_path / "db")
    GraphEngine().load_version(
        store, conf, first, mode="bulk", staging_dir=tmp_path / "load"
    )
    with pytest.raises(ValueError, match="needs its own directory"):
        GraphEngine().load_version(
            store,
            GraphTablesConfig(root=tmp_path / "db2"),
            second,
            mode="bulk",
            staging_dir=tmp_path / "load",
        )


def test_mode_options_are_checked(tmp_path: Path) -> None:
    store = tmp_path / "store"
    emit_version(store, tmp_path / "emit")
    conf = GraphTablesConfig(root=tmp_path / "db")
    with pytest.raises(ValueError, match="staging directory"):
        GraphEngine().load_version(store, conf, mode="bulk")
    with pytest.raises(ValueError, match="for a bulk load"):
        GraphEngine().load_version(store, conf, staging_dir=tmp_path / "s")
    with pytest.raises(FileNotFoundError, match="holds no graph-tables store"):
        GraphEngine().load_version(tmp_path / "empty", conf)


# -- reserved fields ------------------------------------------------------------


ZONE = {
    "name": "access_zones",
    "type": "LIST",
    "item_type": "INT",
    "reserved": True,
    "merge": "replace",
}
STAMPED: dict[str, Any] = {
    "schema": {
        "metadata": {"name": "chat"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {"name": "Message", "properties": ["id", "text", ZONE], "identity": ["id"]},
                    {"name": "Channel", "properties": ["id", ZONE], "identity": ["id"]},
                ]
            },
            "edge_config": {
                "edges": [
                    {"source": "Message", "target": "Channel", "relation": "in", "properties": [ZONE]}
                ]
            },
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "messages",
                "pipeline": [
                    {"vertex": "Message", "from": {"id": "id", "text": "text"}},
                    {"vertex": "Channel", "from": {"id": "channel"}},
                    {"edge": {"from": "Message", "to": "Channel", "relation": "in"}},
                ],
            }
        ]
    },
}  # fmt: skip


@pytest.mark.parametrize("mode", ["bulk", "upsert"])
def test_reserved_fields_are_loaded_as_the_version_holds_them(
    tmp_path: Path, mode: str
) -> None:
    """Each record kept the stamp it was emitted with; a load stamps nothing."""
    records = [
        {"id": "m1", "text": "hi", "channel": "C1"},
        {"id": "m2", "text": "yo", "channel": "C2"},
    ]
    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source(data=records),
        resource_name="messages",
    )
    zone = {"C1": 1, "C2": 2}
    params = IngestionParams(
        mode="bulk",
        staging_dir=tmp_path / "emit",
        stamp_for=lambda _, record: {"access_zones": [zone[record["channel"]]]},
    )
    manifest = GraphManifest.from_config(json.loads(json.dumps(STAMPED)))
    manifest.finish_init()
    GraphEngine(target_db_flavor=DBType.GRAPH_TABLES).ingest(
        manifest,
        GraphTablesConfig(root=tmp_path / "store"),
        params,
        data_source_registry=registry,
    )

    conf = GraphTablesConfig(root=tmp_path / "db")
    engine = GraphEngine()
    if mode == "upsert":
        engine.define_schema(manifest, conf)
        engine.load_version(tmp_path / "store", conf)
    else:
        engine.load_version(
            tmp_path / "store", conf, mode="bulk", staging_dir=tmp_path / "load"
        )
    with ConnectionManager(connection_config=conf) as db:
        messages = {d["id"]: d["access_zones"] for d in db.fetch_all_docs("Message")}
    assert messages == {"m1": [1], "m2": [2]}


# -- the CLI ------------------------------------------------------------------------


def test_the_cli_loads_a_version(tmp_path: Path) -> None:
    store = tmp_path / "store"
    version = emit_version(store, tmp_path / "emit")
    db = tmp_path / "db"
    conn = tmp_path / "conn.yaml"
    conn.write_text(yaml.safe_dump({"db_type": "graph_tables", "root": str(db)}))
    result = CliRunner().invoke(
        graflo_cli,
        [
            "tables",
            "load",
            str(store),
            "--target-path",
            str(conn),
            "--bulk",
            "--staging-dir",
            str(tmp_path / "load"),
        ],
    )
    assert result.exit_code == 0, result.output
    assert version in result.output
    # The load resolved the target's namespace from the schema before recording it.
    mark = TablesStore(store).watermark(
        target_identity(GraphTablesConfig(root=db, database="bulk_contract"))
    )
    assert mark is not None and mark.snapshot == version

    result = CliRunner().invoke(
        graflo_cli,
        ["tables", "load", str(store), "--target-path", str(conn), "--recreate"],
    )
    assert result.exit_code != 0 and "--bulk" in result.output


@pytest.mark.parametrize("operation", ["load", "apply"])
def test_a_read_of_a_root_that_holds_no_store_leaves_it_empty(
    tmp_path: Path, operation: str
) -> None:
    root = tmp_path / "mistyped"
    root.mkdir()
    engine = GraphEngine()
    target = GraphTablesConfig(root=tmp_path / "db")
    with pytest.raises(FileNotFoundError, match="holds no graph-tables store"):
        if operation == "load":
            engine.load_version(root, target, mode="upsert")
        else:
            engine.apply_version(root, target)
    assert list(root.iterdir()) == []
