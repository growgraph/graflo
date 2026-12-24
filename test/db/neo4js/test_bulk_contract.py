"""The bulk contract on Neo4j, resume after an interrupted edge write, and bundles.

Neo4j Community has one database, so every target is that database, emptied.
A bundle is imported by neo4j-admin into a throwaway container of the same
image, since a full import needs a stopped or new database.
"""

from __future__ import annotations

import os
import socket
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from graflo.connections.env import docker_env
from graflo.connections.onto import DBConfig, Neo4jConfig
from graflo.db.manager import ConnectionManager
from graflo.db.neo4j.conn import Neo4jConnection
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.bundles import write_bundle
from graflo.hq.tables.store import TablesStore
from test.bulk.contract import (
    assert_apply_equals_load,
    assert_apply_reaches_a_grown_version,
    assert_bulk_equals_upsert,
    assert_bundle_equals_load,
    assert_data_relation_export_diffs_empty,
    assert_export_diffs_empty,
    assert_typed_paths_agree,
    assert_version_loads_equal_bulk,
    export,
    ingest,
)


def _fresh(label: str) -> Neo4jConfig:
    conf = Neo4jConfig.from_docker_env()
    with ConnectionManager(connection_config=conf) as db:
        db.delete_graph_structure(delete_all=True)
    return conf


def test_a_bulk_load_holds_the_graph_an_upsert_holds(tmp_path) -> None:
    assert_bulk_equals_upsert(_fresh, tmp_path / "staging")


def test_an_interrupted_bulk_write_resumes_to_the_same_graph(
    tmp_path, monkeypatch
) -> None:
    conf = _fresh("upsert")
    ingest(conf, IngestionParams(batch_size=2))
    upserted = export(conf)
    conf = _fresh("bulk")
    params = IngestionParams(
        mode="bulk", staging_dir=tmp_path / "staging", batch_size=2
    )
    real = Neo4jConnection.bulk_write_edges

    def _fail(self, schema, chunk) -> None:
        real(self, schema, chunk)
        raise RuntimeError("connection lost")

    monkeypatch.setattr(Neo4jConnection, "bulk_write_edges", _fail)
    with pytest.raises(RuntimeError, match="connection lost"):
        ingest(conf, params)
    monkeypatch.setattr(Neo4jConnection, "bulk_write_edges", real)
    ingest(conf, params)

    assert export(conf) == upserted


def test_a_loaded_version_holds_the_graph_a_bulk_load_holds(tmp_path) -> None:
    assert_version_loads_equal_bulk(_fresh, tmp_path / "version")


def test_an_applied_diff_gives_the_graph_a_load_gives(tmp_path) -> None:
    assert_apply_equals_load(_fresh, tmp_path / "apply")


def test_an_apply_reaches_a_version_whose_schema_grew(tmp_path) -> None:
    assert_apply_reaches_a_grown_version(_fresh, tmp_path / "grown")


def test_an_exported_version_diffs_empty_against_the_loaded_one(tmp_path) -> None:
    assert_export_diffs_empty(_fresh, tmp_path / "export")


def _docker(*args: str) -> str:
    done = subprocess.run(["docker", *args], check=True, capture_output=True, text=True)
    return done.stdout


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _schema_rules(conf: DBConfig) -> set[tuple[str, str, str]]:
    """``(kind, name, definition)`` of every index and constraint but the built-in lookups."""
    with ConnectionManager(connection_config=conf) as db:
        db.execute("CALL db.awaitIndexes(300)")
        rules = {
            ("index", r["name"], f"{r['labelsOrTypes']}{r['properties']}")
            for r in db.execute(
                "SHOW INDEXES YIELD name, type, labelsOrTypes, properties "
                "WHERE type <> 'LOOKUP' RETURN *"
            ).data()
        }
        rules |= {
            ("constraint", r["name"], f"{r['labelsOrTypes']}{r['properties']}")
            for r in db.execute(
                "SHOW CONSTRAINTS YIELD name, labelsOrTypes, properties RETURN *"
            ).data()
        }
    return rules


@pytest.fixture
def neo4j_import() -> Iterator[Callable[[TablesStore, str, Path], Neo4jConfig]]:
    """Writes a bundle, imports it with neo4j-admin into a throwaway container, starts it.

    The container runs as the current user over a bind-mounted data
    directory, so it reads the bundle and its files can be removed.
    """
    env = docker_env("neo4j")
    image = env["IMAGE_VERSION"]
    base = Neo4jConfig.from_docker_env()
    name = f"graflo-bundle-{uuid.uuid4().hex[:8]}"
    user = f"{os.getuid()}:{os.getgid()}"
    started: list[str] = []

    def run(store: TablesStore, version: str, out: Path) -> Neo4jConfig:
        write_bundle(store, version, "neo4j", out, database="neo4j")
        data = out.parent / "neo4j-data"
        data.mkdir()
        _docker(
            "run", "--rm", "--user", user, "--entrypoint", "sh",
            "-v", f"{out}:/bundle:ro", "-v", f"{data}:/data", image,
            "/bundle/import.sh", "--report-file=/data/import.report",
        )  # fmt: skip
        port = _free_port()
        _docker(
            "run", "-d", "--name", name, "--user", user,
            "-v", f"{out}:/bundle:ro", "-v", f"{data}:/data",
            "-p", f"127.0.0.1:{port}:7687",
            "-e", f"NEO4J_AUTH={base.username}/{base.password}", image,
        )  # fmt: skip
        started.append(name)
        conf = base.model_copy(
            update={"uri": f"bolt://localhost:{port}", "bolt_port": port}
        )
        deadline = time.monotonic() + 180
        while True:
            try:
                with ConnectionManager(connection_config=conf) as db:
                    db.execute("RETURN 1")
                break
            except Exception:
                if time.monotonic() > deadline:
                    raise
                time.sleep(2)
        _docker(
            "exec", name, "cypher-shell", "-u", str(base.username),
            "-p", str(base.password), "-d", "neo4j", "-f", "/bundle/indexes.cypher",
        )  # fmt: skip
        return conf

    yield run
    for container in started:
        subprocess.run(
            ["docker", "rm", "-f", container], capture_output=True, check=False
        )


def test_an_imported_bundle_holds_the_graph_a_bulk_load_holds(
    tmp_path, neo4j_import
) -> None:
    loaded, imported = assert_bundle_equals_load(
        _fresh, tmp_path / "bundle", neo4j_import
    )
    assert _schema_rules(imported) == _schema_rules(loaded)


def test_an_edge_whose_relation_comes_from_the_data_exports_a_table_per_relation(
    tmp_path,
) -> None:
    assert_data_relation_export_diffs_empty(_fresh, tmp_path / "data_relation")


def test_upsert_bulk_and_a_version_store_typed_values_alike(tmp_path) -> None:
    assert_typed_paths_agree(_fresh, tmp_path / "typed")
