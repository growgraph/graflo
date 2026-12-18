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


def test_a_stopped_sync_resumes_to_the_version_an_uninterrupted_one_commits(
    fresh, tmp_path, monkeypatch
) -> None:
    from test.sync.live import export
    from test.sync.test_update_equals_rebuild import (
        RELEASE_A,
        _manifest,
        derive_release_b,
    )

    manifest = _manifest()
    b = derive_release_b(RELEASE_A)
    whole, stopped = fresh("whole"), fresh("stopped")
    for conf, label in ((whole, "whole"), (stopped, "stopped")):
        load = IngestionParams(mode="bulk", staging_dir=tmp_path / f"load-{label}")
        ingest(conf, RELEASE_A, load, manifest)
    ingest(
        whole,
        b,
        IngestionParams(mode="sync", staging_dir=tmp_path / "sync-whole", batch_size=1),
        manifest,
    )

    real = GraphTablesConnection._write_owners
    calls: list[str] = []

    def stop_at_the_second_chunk(self, run, chunk):
        calls.append(chunk.chunk_id)
        written = real(self, run, chunk)
        if len(calls) == 2:
            raise RuntimeError("stopped")
        return written

    sync = IngestionParams(mode="sync", staging_dir=tmp_path / "sync", batch_size=1)
    monkeypatch.setattr(
        GraphTablesConnection, "_write_owners", stop_at_the_second_chunk
    )
    with pytest.raises(RuntimeError, match="stopped"):
        ingest(stopped, b, sync, manifest)
    first = len(calls)
    store = TablesStore(stopped.root).open()
    before = store.versions()
    ingest(stopped, b, sync, manifest)

    # The chunk the stop cut short is written again; the one before it is kept.
    assert calls[first:] == [calls[1]]
    assert export(stopped, manifest) == export(whole, manifest)
    versions = store.versions()
    assert versions[: len(before)] == before and len(versions) == len(before) + 1
