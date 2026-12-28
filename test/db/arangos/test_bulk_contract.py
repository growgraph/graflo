"""The bulk contract on ArangoDB, resume after an interrupted write, refusal, and bundles.

ArangoDB writes no ``merge: union`` field, so the contract manifest is run
without the union.
"""

from __future__ import annotations

import subprocess
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from graflo.connections.env import docker_env
from graflo.connections.onto import ArangoConfig, DBConfig
from graflo.db.arango.conn import ArangoConnection
from graflo.db.arango.keys import edge_key
from graflo.db.manager import ConnectionManager
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.bundles import write_bundle
from graflo.hq.tables.store import TablesStore
from test.bulk import contract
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
from test.db.backends import config_for


@pytest.fixture
def arango_contract(monkeypatch) -> None:
    monkeypatch.setattr(contract, "MANIFEST", contract.without_union(contract.MANIFEST))


@pytest.fixture
def fresh_target() -> Iterator[Callable[[str], ArangoConfig]]:
    """New ArangoDB databases, one per label, dropped after the test."""
    made: list[ArangoConfig] = []
    run = uuid.uuid4().hex[:8]

    def fresh(label: str) -> ArangoConfig:
        conf = config_for("arango", space=f"bulk_{label}_{run}")
        made.append(conf)
        return conf

    yield fresh
    for conf in made:
        assert conf.database is not None
        ArangoConnection(conf).delete_database(conf.database)


def test_a_bulk_load_holds_the_graph_an_upsert_holds(
    arango_contract, fresh_target, tmp_path
) -> None:
    graph = assert_bulk_equals_upsert(fresh_target, tmp_path / "staging")

    assert len(graph[str(("Person", "City", "lives_in"))]) == 5


def test_both_paths_key_documents_alike_so_an_upsert_adds_nothing(
    arango_contract, fresh_target, tmp_path
) -> None:
    conf = fresh_target("keys")
    ingest(conf, IngestionParams(mode="bulk", staging_dir=tmp_path / "staging"))
    loaded = export(conf)

    # Upserted onto the load, not into a new schema: every key must be found.
    GraphEngine(target_db_flavor=conf.connection_type).ingest(
        contract.manifest(),
        conf,
        IngestionParams(batch_size=2),
        data_source_registry=contract._registry(),
    )

    assert export(conf) == loaded
    with ConnectionManager(connection_config=conf) as db:
        keys = sorted(db.execute("FOR p IN Person RETURN p._key"))
        edge = next(
            iter(
                db.execute(
                    "FOR e IN Person_City_edges FILTER e._from == 'Person/p1' "
                    "AND e._to == 'City/c1' RETURN e"
                )
            )
        )
    assert keys == ["p1", "p2", "p3"]
    assert edge["_key"] == edge_key("Person/p1", "City/c1", "lives_in", ["home"])


@pytest.mark.parametrize("phase", ["bulk_write_vertices", "bulk_write_edges"])
def test_an_interrupted_bulk_write_resumes_to_the_same_graph(
    arango_contract, fresh_target, tmp_path, monkeypatch, phase
) -> None:
    upsert_conf = fresh_target("upsert")
    ingest(upsert_conf, IngestionParams(batch_size=2))
    bulk_conf = fresh_target("bulk")
    params = IngestionParams(
        mode="bulk", staging_dir=tmp_path / "staging", batch_size=2
    )
    real = getattr(ArangoConnection, phase)

    def _fail(self, schema, chunk) -> None:
        real(self, schema, chunk)
        raise RuntimeError("connection lost")

    monkeypatch.setattr(ArangoConnection, phase, _fail)
    with pytest.raises(RuntimeError, match="connection lost"):
        ingest(bulk_conf, params)
    monkeypatch.setattr(ArangoConnection, phase, real)
    ingest(bulk_conf, params)

    assert export(bulk_conf) == export(upsert_conf)


def test_a_bulk_load_refuses_a_target_that_holds_a_schema(
    arango_contract, fresh_target, tmp_path
) -> None:
    conf = fresh_target("held")
    ingest(conf, IngestionParams())
    with pytest.raises(Exception, match="already exist"):
        ingest(conf, IngestionParams(mode="bulk", staging_dir=tmp_path / "staging"))


def test_a_loaded_version_holds_the_graph_a_bulk_load_holds(
    arango_contract, fresh_target, tmp_path
) -> None:
    assert_version_loads_equal_bulk(fresh_target, tmp_path / "version")


def test_an_applied_diff_gives_the_graph_a_load_gives(
    arango_contract, fresh_target, tmp_path
) -> None:
    assert_apply_equals_load(fresh_target, tmp_path / "apply")


def test_an_apply_reaches_a_version_whose_schema_grew(
    arango_contract, fresh_target, tmp_path
) -> None:
    assert_apply_reaches_a_grown_version(fresh_target, tmp_path / "grown")


def test_an_exported_version_diffs_empty_against_the_loaded_one(
    arango_contract, fresh_target, tmp_path
) -> None:
    assert_export_diffs_empty(fresh_target, tmp_path / "export")


def _indexes(conf: DBConfig) -> dict[str, set[tuple[str, tuple[str, ...], bool]]]:
    """``(type, fields, unique)`` of every index, per collection."""
    with ConnectionManager(connection_config=conf) as db:
        return {
            c["name"]: {
                (ix["type"], tuple(ix["fields"]), bool(ix.get("unique")))
                for ix in db.conn.collection(c["name"]).indexes()
            }
            for c in db.conn.collections()
            if not c["system"]
        }


def test_an_imported_bundle_holds_the_graph_a_bulk_load_holds(
    arango_contract, fresh_target, tmp_path
) -> None:
    container = docker_env("arango")["CONTAINER_NAME"]

    def import_bundle(store: TablesStore, version: str, out: Path) -> ArangoConfig:
        conf = fresh_target("bundle")
        write_bundle(store, version, "arango", out, database=conf.database)
        dest = f"/tmp/graflo-bundle-{uuid.uuid4().hex[:8]}"
        subprocess.run(["docker", "cp", str(out), f"{container}:{dest}"], check=True)
        try:
            subprocess.run(
                [
                    "docker", "exec", container, "sh", f"{dest}/import.sh",
                    "--server.endpoint", "tcp://127.0.0.1:8529",
                    "--server.username", str(conf.username or "root"),
                    "--server.password", str(conf.password or ""),
                ],
                check=True,
            )  # fmt: skip
        finally:
            subprocess.run(
                ["docker", "exec", container, "rm", "-rf", dest], check=False
            )
        return conf

    loaded, imported = assert_bundle_equals_load(
        fresh_target, tmp_path / "bundle", import_bundle
    )
    assert _indexes(imported) == _indexes(loaded)


def test_an_edge_whose_relation_comes_from_the_data_exports_a_table_per_relation(
    arango_contract, fresh_target, tmp_path
) -> None:
    assert_data_relation_export_diffs_empty(fresh_target, tmp_path / "data_relation")


def test_upsert_bulk_and_a_version_store_typed_values_alike(
    arango_contract, fresh_target, tmp_path
) -> None:
    assert_typed_paths_agree(fresh_target, tmp_path / "typed")
