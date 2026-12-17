"""Record sync of tombstones on the in-memory graph: the cast, the refusals, end to end."""

from __future__ import annotations

import pytest

from graflo.connections.onto import Neo4jConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.db.manager import ConnectionManager
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.onto import DBType
from test.sync.memory_graph import MemoryGraph
from test.sync.tombstones import (
    assert_a_tombstone_deletes_the_children,
    assert_the_later_of_a_record_and_its_tombstone_wins,
    assert_tombstones_delete_what_their_records_wrote,
    records_manifest,
)


@pytest.fixture
def memory(monkeypatch) -> None:
    MemoryGraph.graphs.clear()
    MemoryGraph.writes.clear()
    monkeypatch.setitem(
        ConnectionManager.target_conn_mapping, DBType.NEO4J, MemoryGraph
    )


def _fresh(label: str) -> Neo4jConfig:
    MemoryGraph.graphs.pop(f"bolt://{label}:7687", None)
    return Neo4jConfig(uri=f"bolt://{label}:7687")


def test_tombstones_delete_what_their_records_wrote(memory, tmp_path) -> None:
    assert_tombstones_delete_what_their_records_wrote(_fresh, tmp_path)


def test_a_tombstone_deletes_the_children(memory, tmp_path) -> None:
    assert_a_tombstone_deletes_the_children(_fresh, tmp_path)


def test_the_later_of_a_record_and_its_tombstone_wins(memory, tmp_path) -> None:
    assert_the_later_of_a_record_and_its_tombstone_wins(_fresh, tmp_path)


def _ingest(records: list[dict], mode, tmp_path=None, **params) -> None:
    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source(data=records),
        resource_name="records",
    )
    manifest = records_manifest()
    engine = GraphEngine(target_db_flavor=DBType.NEO4J)
    conf = Neo4jConfig(uri="bolt://g:7687")
    engine.ingest(
        manifest,
        conf,
        IngestionParams(
            mode=mode, staging_dir=tmp_path / "s" if tmp_path else None, **params
        ),
        data_source_registry=registry,
    )


def test_a_tombstone_yielding_no_owner_is_a_document_failure(memory, tmp_path) -> None:
    with pytest.raises(ValueError, match=r"yields one 'Record' vertex.*yields 0"):
        _ingest([{"gone": True}], "sync", tmp_path, on_doc_error="fail")


def test_an_upsert_of_a_resource_with_tombstones_is_refused(memory) -> None:
    with pytest.raises(ValueError, match=r"upsert mode cannot delete.*\['records'\]"):
        _ingest([{"rid": "r1"}], "upsert")


def test_a_bulk_load_fails_at_its_first_tombstone(memory, tmp_path) -> None:
    with pytest.raises(ValueError, match="bulk mode writes no tombstone.*sync it"):
        _ingest([{"rid": "r1", "gone": True}], "bulk", tmp_path)
