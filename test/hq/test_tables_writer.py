"""One writer for every graph-tables write path: filling, resuming, segments."""

from __future__ import annotations

from pathlib import Path

import pytest

from graflo.architecture.graph_types import GraphContainer
from graflo.hq.bulk.stage import Stager
from graflo.hq.tables.lock import holder
from graflo.hq.tables.read import iter_version
from graflo.hq.tables.store import TablesStore
from graflo.hq.tables.writer import VersionWriter
from test.bulk.contract import manifest


class _People:
    """A source of two people, counting how often it is read."""

    def __init__(self, fail: bool = False) -> None:
        self.reads = 0
        self.fail = fail

    def stage_into(self, stager: Stager) -> None:
        self.reads += 1
        people = [{"pid": 1, "name": "Ann"}, {"pid": 2, "name": "Bob"}]
        stager.stage(GraphContainer(vertices={"Person": people}), (0, 0, 0, 0))
        if self.fail:
            raise RuntimeError("source stopped")


def _writer(store: TablesStore, staging: Path) -> VersionWriter:
    return VersionWriter(
        store,
        manifest().require_schema(),
        staging_dir=staging,
        resumable=True,
        rebuild=True,
        kind="bulk",
    )


def _people(store: TablesStore, version: str) -> list[str]:
    return sorted(
        doc["name"]
        for gc in iter_version(store, version, 100)
        for doc in gc.vertices.get("Person", [])
    )


def test_a_resumed_writer_reads_no_source_its_staging_holds(tmp_path: Path) -> None:
    store = TablesStore(tmp_path / "store").open(create=True)
    staging = tmp_path / "staging"
    source = _People()
    first = _writer(store, staging)
    first.fill(source)
    first.abort()

    again = _writer(store, staging)
    again.fill(source)
    version = again.commit()

    assert source.reads == 1
    assert version.id == first.id
    assert _people(store, version.id) == ["Ann", "Bob"]


def test_a_source_stopped_midway_is_read_again_from_the_start(tmp_path: Path) -> None:
    store = TablesStore(tmp_path / "store").open(create=True)
    staging = tmp_path / "staging"
    with (
        pytest.raises(RuntimeError, match="source stopped"),
        _writer(store, staging) as w,
    ):
        w.fill(_People(fail=True))
    assert holder(store) is None

    source = _People()
    with _writer(store, staging) as writer:
        writer.fill(source)
        version = writer.commit()

    assert source.reads == 1
    assert _people(store, version.id) == ["Ann", "Bob"]


def test_a_writer_resumed_after_its_commit_returns_the_version(tmp_path: Path) -> None:
    store = TablesStore(tmp_path / "store").open(create=True)
    staging = tmp_path / "staging"
    with _writer(store, staging) as writer:
        writer.fill(_People())
        committed = writer.commit()

    with _writer(store, staging) as writer:
        writer.fill(_People())
        again = writer.commit()

    assert again.id == committed.id
    assert store.versions() == [committed.id]


def test_a_resumable_writer_writes_one_version_and_has_no_checkpoint(
    tmp_path: Path,
) -> None:
    store = TablesStore(tmp_path / "store").open(create=True)
    writer = _writer(store, tmp_path / "staging")
    with pytest.raises(ValueError, match="no checkpoint"):
        writer.checkpoint()
    writer.abort()


def test_a_segment_writer_drops_its_staging_however_it_ends(tmp_path: Path) -> None:
    store = TablesStore(tmp_path / "store").open(create=True)
    base = tmp_path / "segments"
    schema = manifest().require_schema()

    failed = VersionWriter(store, schema, staging_dir=base, rebuild=True)
    failed.stage(GraphContainer(vertices={"Person": [{"pid": 1, "name": "Ann"}]}))
    failed.abort()
    writer = VersionWriter(store, schema, staging_dir=base, rebuild=True)
    writer.stage(GraphContainer(vertices={"Person": [{"pid": 2, "name": "Bob"}]}))
    first = writer.checkpoint()
    writer.stage(GraphContainer(vertices={"Person": [{"pid": 3, "name": "Cy"}]}))
    second = writer.commit()

    assert list(base.iterdir()) == []
    assert holder(store) is None
    assert second.parent == first.id
    assert _people(store, second.id) == ["Bob", "Cy"]


def test_a_store_opens_one_database_and_hands_out_its_own_connections(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import duckdb

    opened: list[object] = []
    connect = duckdb.connect

    def counting() -> duckdb.DuckDBPyConnection:
        db = connect()
        opened.append(db)
        return db

    monkeypatch.setattr(duckdb, "connect", counting)
    store = TablesStore(tmp_path / "store").open(create=True)
    first, second = store.connect(), store.connect()
    first.close()
    assert second.execute("SELECT 42").fetchone() == (42,)
    second.close()
    assert store.connect().execute("SELECT 1").fetchone() == (1,)
    assert len(opened) == 1


def _staged_files(staging: Path) -> list[Path]:
    return sorted((staging / "stage").rglob("r*.jsonl.zst"))


def test_a_group_stages_one_file_per_table_and_kind(tmp_path: Path) -> None:
    store = TablesStore(tmp_path / "store").open(create=True)
    staging = tmp_path / "staging"
    run = _writer(store, staging)
    try:
        with run.group():
            for pid in range(1, 21):
                run.stage(GraphContainer(vertices={"Person": [{"pid": pid}]}))
                run.delete_vertex_keys("City", [run.vertex_key("City", {"cid": pid})])
            # A read inside the group writes what it holds first.
            names = {doc["pid"] for doc in run.view().vertex_records("Person")}
            run.stage(GraphContainer(vertices={"Person": [{"pid": 21}]}))

        assert names == set(range(1, 21))
        files = _staged_files(staging)
        assert (
            len(files) == 3
        )  # people and city deletes, then the person after the read
        version = run.commit()
    finally:
        run.abort()
    assert (
        len(
            [
                d
                for gc in iter_version(store, version.id, 100)
                for d in gc.vertices.get("Person", [])
            ]
        )
        == 21
    )


def test_a_group_that_raises_stages_nothing(tmp_path: Path) -> None:
    store = TablesStore(tmp_path / "store").open(create=True)
    staging = tmp_path / "staging"
    run = _writer(store, staging)
    try:
        with pytest.raises(RuntimeError, match="stopped"), run.group():
            run.stage(GraphContainer(vertices={"Person": [{"pid": 1}]}))
            run.view()
            run.stage(GraphContainer(vertices={"Person": [{"pid": 2}]}))
            raise RuntimeError("stopped")

        assert _staged_files(staging) == []
    finally:
        run.abort()
