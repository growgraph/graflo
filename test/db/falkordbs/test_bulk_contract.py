"""The bulk contract on FalkorDB (GRAPH.BULK), and resume after an interrupted write."""

from __future__ import annotations

import pytest

from graflo.connections.onto import FalkordbConfig
from graflo.db.falkordb.conn import FalkordbConnection
from graflo.hq.ingestion_parameters import IngestionParams
from test.bulk.contract import (
    assert_apply_equals_load,
    assert_apply_reaches_a_grown_version,
    assert_bulk_equals_upsert,
    assert_data_relation_export_diffs_empty,
    assert_export_diffs_empty,
    assert_typed_paths_agree,
    assert_version_loads_equal_bulk,
    export,
    ingest,
)


def _fresh(label: str) -> FalkordbConfig:
    conf = FalkordbConfig.from_docker_env()
    conf.database = f"gf_bulk_{label}"
    conn = FalkordbConnection(conf)
    try:
        if conn._graph_exists(conf.database):
            conn.delete_database(conf.database)
    finally:
        conn.close()
    return conf


def test_a_bulk_load_holds_the_graph_an_upsert_holds(tmp_path) -> None:
    assert_bulk_equals_upsert(_fresh, tmp_path / "staging")


@pytest.mark.parametrize("phase", ["bulk_write_vertices", "bulk_write_edges"])
def test_an_interrupted_bulk_write_resumes_to_the_same_graph(
    tmp_path, monkeypatch, phase
) -> None:
    upsert_conf = _fresh("upsert")
    ingest(upsert_conf, IngestionParams(batch_size=2))
    bulk_conf = _fresh("bulk")
    params = IngestionParams(
        mode="bulk", staging_dir=tmp_path / "staging", batch_size=2
    )
    real = getattr(FalkordbConnection, phase)

    def _fail(self, schema, chunk) -> None:
        real(self, schema, chunk)
        raise RuntimeError("connection lost")

    monkeypatch.setattr(FalkordbConnection, phase, _fail)
    with pytest.raises(RuntimeError, match="connection lost"):
        ingest(bulk_conf, params)
    monkeypatch.setattr(FalkordbConnection, phase, real)
    ingest(bulk_conf, params)

    assert export(bulk_conf) == export(upsert_conf)


def test_a_loaded_version_holds_the_graph_a_bulk_load_holds(tmp_path) -> None:
    assert_version_loads_equal_bulk(_fresh, tmp_path / "version")


def test_an_applied_diff_gives_the_graph_a_load_gives(tmp_path) -> None:
    assert_apply_equals_load(_fresh, tmp_path / "apply")


def test_an_apply_reaches_a_version_whose_schema_grew(tmp_path) -> None:
    assert_apply_reaches_a_grown_version(_fresh, tmp_path / "grown")


def test_an_exported_version_diffs_empty_against_the_loaded_one(tmp_path) -> None:
    assert_export_diffs_empty(_fresh, tmp_path / "export")


def test_an_edge_whose_relation_comes_from_the_data_exports_a_table_per_relation(
    tmp_path,
) -> None:
    assert_data_relation_export_diffs_empty(_fresh, tmp_path / "data_relation")


def test_upsert_bulk_and_a_version_store_typed_values_alike(tmp_path) -> None:
    assert_typed_paths_agree(_fresh, tmp_path / "typed")
