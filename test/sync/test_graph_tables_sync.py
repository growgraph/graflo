"""Record sync on a graph-tables store: the shared scenarios, each run one version."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from graflo.connections.graph_tables import GraphTablesConfig
from graflo.db.graph_tables.connection import GraphTablesConnection
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.store import TablesStore
from test.sync.children import assert_children_are_replaced
from test.sync.live import assert_update_equals_rebuild, ingest
from test.sync.tombstones import (
    LOADED,
    TOMBSTONES,
    assert_a_tombstone_deletes_the_children,
    assert_the_later_of_a_record_and_its_tombstone_wins,
    assert_tombstones_delete_what_their_records_wrote,
    works_manifest,
)


@pytest.fixture
def fresh(tmp_path: Path) -> Callable[[str], GraphTablesConfig]:
    def make(label: str) -> GraphTablesConfig:
        return GraphTablesConfig(root=tmp_path / "stores" / label)

    return make


def test_update_equals_rebuild_and_a_second_sync_writes_nothing(
    fresh, tmp_path, monkeypatch
) -> None:
    assert_update_equals_rebuild(fresh, tmp_path, GraphTablesConnection, monkeypatch)


def test_a_sync_replaces_a_changed_records_children(
    fresh, tmp_path, monkeypatch
) -> None:
    assert_children_are_replaced(fresh, tmp_path, GraphTablesConnection, monkeypatch)


def test_tombstones_delete_what_their_records_wrote(fresh, tmp_path) -> None:
    assert_tombstones_delete_what_their_records_wrote(fresh, tmp_path)


def test_a_tombstone_deletes_the_children(fresh, tmp_path) -> None:
    assert_a_tombstone_deletes_the_children(fresh, tmp_path)


def test_the_later_of_a_record_and_its_tombstone_wins(fresh, tmp_path) -> None:
    assert_the_later_of_a_record_and_its_tombstone_wins(fresh, tmp_path)


def test_a_sync_run_commits_one_version_on_its_parent(fresh, tmp_path) -> None:
    manifest = works_manifest()
    conf = fresh("one")
    params = IngestionParams(mode="bulk", staging_dir=tmp_path / "load", batch_size=2)
    ingest(conf, LOADED, params, manifest)
    store = TablesStore(conf.root).open()
    loaded = store.versions()

    params = IngestionParams(mode="sync", staging_dir=tmp_path / "sync", batch_size=1)
    ingest(conf, TOMBSTONES, params, manifest)

    versions = store.versions()
    assert versions[: len(loaded)] == loaded and len(versions) == len(loaded) + 1
    assert store.snapshot(versions[-1]).parent == loaded[-1]
