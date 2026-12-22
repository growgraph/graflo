"""The bulk contract on a graph-tables store: a bulk run and an upsert run agree."""

from __future__ import annotations

import json
from pathlib import Path

from graflo.connections.graph_tables import GraphTablesConfig
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.store import TablesStore
from test.bulk.contract import (
    REPLACE_MANIFEST,
    ROWS_B,
    _registry,
    assert_apply_equals_load,
    assert_bulk_equals_upsert,
    export,
    ingest,
    manifest,
)

REGISTERED = str(("Person", "City", "registered_in"))


def _targets(tmp_path: Path):
    def fresh(label: str) -> GraphTablesConfig:
        return GraphTablesConfig(root=tmp_path / label)

    return fresh


def test_a_bulk_load_holds_the_graph_an_upsert_holds(tmp_path) -> None:
    graph = assert_bulk_equals_upsert(_targets(tmp_path), tmp_path / "staging")

    people = [json.loads(d) for d in graph["Person"]]
    ann = next(p for p in people if p["pid"] == "p1")
    # The last row of p1 maps no name: a version holds no null field.
    assert "name" not in ann and "nick" not in ann
    assert ann["tags"] == ["x", "z"]
    assert len(graph[str(("Person", "City", "lives_in"))]) == 5


def _registered(graph: dict[str, list[str]]) -> list[tuple[str, str]]:
    return sorted((s[0], t[0]) for s, t, _ in map(json.loads, graph[REGISTERED]))


def test_a_bulk_load_keeps_one_target_per_source_of_a_replace_edge(tmp_path) -> None:
    graph = assert_bulk_equals_upsert(
        _targets(tmp_path), tmp_path / "staging", config=REPLACE_MANIFEST
    )

    assert _registered(graph) == [("p1", "c1"), ("p2", "c3"), ("p3", "c2")]


def test_a_bulk_run_replaces_the_parent_s_target_as_an_upsert_does(tmp_path) -> None:
    upserted = GraphTablesConfig(root=tmp_path / "upsert")
    bulk = GraphTablesConfig(root=tmp_path / "bulk")
    for conf in (upserted, bulk):
        ingest(conf, IngestionParams(batch_size=2), config=REPLACE_MANIFEST)
    GraphEngine(target_db_flavor=upserted.connection_type).ingest(
        manifest(REPLACE_MANIFEST),
        upserted,
        IngestionParams(batch_size=2),
        data_source_registry=_registry(ROWS_B),
    )
    ingest(
        bulk,
        IngestionParams(mode="bulk", staging_dir=tmp_path / "staging", batch_size=2),
        rows=ROWS_B,
        config=REPLACE_MANIFEST,
    )

    graph = export(upserted, REPLACE_MANIFEST)
    assert export(bulk, REPLACE_MANIFEST) == graph
    assert _registered(graph) == [
        ("p1", "c1"),
        ("p2", "c1"),
        ("p3", "c2"),
        ("p4", "c3"),
    ]


def test_a_bulk_run_into_a_store_with_versions_writes_on_the_latest(tmp_path) -> None:
    conf = GraphTablesConfig(root=tmp_path / "db")
    ingest(conf, IngestionParams())
    upserted = export(conf)

    ingest(conf, IngestionParams(mode="bulk", staging_dir=tmp_path / "staging"))

    store = TablesStore(tmp_path / "db")
    *_, before, after = store.versions()
    assert store.snapshot(after).parent == before
    assert export(conf) == upserted


def test_an_applied_diff_gives_the_graph_a_load_gives(tmp_path) -> None:
    """Into a store, too: an apply writes union lists whole, as a version holds them."""
    assert_apply_equals_load(_targets(tmp_path), tmp_path / "work")
