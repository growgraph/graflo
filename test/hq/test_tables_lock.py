"""One writer at a time: the lease of a graph-tables store.

A run holds ``runs/lock.yaml`` while it writes a version; a second run is
refused naming the holder, a run whose parent is no longer the head starts
again, and a lease that expired is taken over. The lock is taken by an
exclusive create, locally and on ``s3://`` (a conditional put).
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from click.testing import CliRunner

from graflo.architecture.graph_types import GraphContainer
from graflo.cli.main import graflo as graflo_cli
from graflo.connections.sources import FilesConnConfig
from graflo.hq.tables.lock import (
    LOCK_FILE,
    Lease,
    StoreLockedError,
    acquire,
    holder,
    release,
    unlock,
)
from graflo.hq.tables.store import TablesStore
from graflo.hq.tables.writer import VersionWriter
from test.bulk.contract import emit_version, manifest
from test.hq.test_tables_s3 import endpoint, root  # noqa: F401  (fixtures)


def _store(tmp_path: Path) -> TablesStore:
    return TablesStore(tmp_path / "store").open(create=True)


def test_a_second_run_is_refused_naming_the_holder(tmp_path: Path) -> None:
    store = _store(tmp_path)
    acquire(store, "run-a")

    with pytest.raises(StoreLockedError, match="locked by run run-a") as refused:
        acquire(store, "run-b")

    assert refused.value.holder.run == "run-a"
    assert "graflo tables unlock" in str(refused.value)
    acquire(store, "run-a")  # the holder keeps it
    release(store, "run-b")  # not the holder: nothing
    assert holder(store) is not None
    release(store, "run-a")
    assert holder(store) is None
    acquire(store, "run-b")


def test_an_emit_is_refused_while_another_run_holds_the_store(tmp_path: Path) -> None:
    store_path = tmp_path / "store"
    emit_version(store_path, tmp_path / "first")
    store = TablesStore(store_path)
    acquire(store, "someone-else")

    with pytest.raises(StoreLockedError):
        emit_version(store_path, tmp_path / "second")

    release(store, "someone-else")
    emit_version(store_path, tmp_path / "second")
    assert len(store.versions()) == 2
    assert holder(store) is None


def _stopped(store: TablesStore, staging: Path, *, rebuild: bool = False) -> str:
    """Plan a resumable run in *staging* and stop it; the id it planned."""
    writer = VersionWriter(
        store,
        manifest().require_schema(),
        staging_dir=staging,
        resumable=True,
        rebuild=rebuild,
        kind="bulk",
    )
    writer.abort()
    return writer.id


def test_a_resumed_run_whose_parent_is_no_longer_the_latest_starts_again(
    tmp_path: Path,
) -> None:
    store_path = tmp_path / "store"
    emit_version(store_path, tmp_path / "first")
    store = TablesStore(store_path)
    _stopped(store, tmp_path / "late")
    emit_version(store_path, tmp_path / "meanwhile")

    with pytest.raises(ValueError, match="moved on.*new staging directory"):
        VersionWriter(
            store,
            manifest().require_schema(),
            staging_dir=tmp_path / "late",
            resumable=True,
            kind="bulk",
        )

    assert holder(store) is None


def test_the_lock_is_released_and_the_staging_kept_when_a_resumable_run_fails(
    tmp_path: Path,
) -> None:
    store = _store(tmp_path)
    staging = tmp_path / "staging"

    with (
        pytest.raises(RuntimeError, match="boom"),
        VersionWriter(
            store,
            manifest().require_schema(),
            staging_dir=staging,
            resumable=True,
            rebuild=True,
            kind="bulk",
        ),
    ):
        raise RuntimeError("boom")

    assert holder(store) is None
    assert (staging / "tables.json").exists()


def test_unlock_clears_only_the_named_run(tmp_path: Path) -> None:
    store = _store(tmp_path)
    acquire(store, "dead-run")
    runner = CliRunner()

    wrong = runner.invoke(
        graflo_cli, ["tables", "unlock", store.root, "--run", "other-run"]
    )
    assert wrong.exit_code != 0 and "locked by run dead-run" in wrong.output
    cleared = runner.invoke(
        graflo_cli, ["tables", "unlock", store.root, "--run", "dead-run"]
    )
    assert cleared.exit_code == 0, cleared.output
    assert holder(store) is None
    again = runner.invoke(
        graflo_cli, ["tables", "unlock", store.root, "--run", "dead-run"]
    )
    assert again.exit_code != 0 and "not locked" in again.output


def test_the_lock_is_exclusive_on_object_storage(root: FilesConnConfig) -> None:  # noqa: F811
    store = TablesStore(root).open(create=True)
    acquire(store, "run-a")

    with pytest.raises(StoreLockedError):
        acquire(store, "run-b")

    release(store, "run-a")
    acquire(store, "run-b")
    held = holder(store)
    assert held is not None and held.run == "run-b"


def test_a_rebuild_planned_before_a_newer_version_starts_again(
    tmp_path: Path,
) -> None:
    """It was planned on a head that is no longer the head."""
    store_path = tmp_path / "store"
    emit_version(store_path, tmp_path / "first")
    store = TablesStore(store_path)
    _stopped(store, tmp_path / "rebuild", rebuild=True)
    emit_version(store_path, tmp_path / "meanwhile")

    with pytest.raises(ValueError, match="moved on"):
        VersionWriter(
            store,
            manifest().require_schema(),
            staging_dir=tmp_path / "rebuild",
            resumable=True,
            rebuild=True,
            kind="bulk",
        )

    assert holder(store) is None


def test_a_run_whose_lock_was_cleared_does_not_commit(tmp_path: Path) -> None:
    """An unlock while the run was alive, and another run took the store."""
    store_path = tmp_path / "store"
    emit_version(store_path, tmp_path / "first")
    store = TablesStore(store_path)
    before = store.versions()
    run = VersionWriter(store, manifest().require_schema())
    run.stage(GraphContainer(vertices={"Person": [{"pid": 9}]}))
    unlock(store, run.id)
    acquire(store, "next-run")

    with pytest.raises(ValueError, match="no longer holds the lease"):
        run.commit()

    assert store.versions() == before
    held = holder(store)
    assert held is not None and held.run == "next-run"


def _expire(store: TablesStore) -> None:
    held = holder(store)
    assert held is not None
    past = datetime.now(UTC) - timedelta(seconds=1)
    store.files.write_text(
        LOCK_FILE, held.model_copy(update={"expires_at": past}).dumps()
    )


def test_an_expired_lease_is_taken_over(tmp_path: Path) -> None:
    store = _store(tmp_path)
    acquire(store, "dead-run", lease_seconds=60)
    _expire(store)

    taken = acquire(store, "next-run")

    assert taken.run == "next-run" and not taken.expired()
    assert holder(store) == taken


def _dead_pid() -> int:
    """The pid of a process that ran on this host and was reaped."""
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    child.wait()
    return child.pid


def _held_by(store: TablesStore, run: str, pid: int) -> None:
    acquire(store, run, lease_seconds=3600)
    held = holder(store)
    assert held is not None
    store.files.write_text(LOCK_FILE, held.model_copy(update={"pid": pid}).dumps())


@pytest.mark.skipif(os.name != "posix", reason="a dead pid is known on POSIX only")
def test_a_resumed_run_takes_over_its_lease_from_a_dead_process(
    tmp_path: Path,
) -> None:
    store = _store(tmp_path)
    _held_by(store, "run-a", _dead_pid())

    taken = acquire(store, "run-a")

    assert taken.pid == os.getpid() and holder(store) == taken


@pytest.mark.skipif(os.name != "posix", reason="a dead pid is known on POSIX only")
def test_a_dead_process_s_lease_of_another_run_waits_for_expiry(
    tmp_path: Path,
) -> None:
    store = _store(tmp_path)
    _held_by(store, "run-a", _dead_pid())

    with pytest.raises(StoreLockedError, match="locked by run run-a"):
        acquire(store, "run-b")


def test_a_live_process_s_lease_of_the_same_run_waits_for_expiry(
    tmp_path: Path,
) -> None:
    store = _store(tmp_path)
    with subprocess.Popen(
        [sys.executable, "-c", "input()"], stdin=subprocess.PIPE
    ) as live:
        _held_by(store, "run-a", live.pid)
        try:
            with pytest.raises(StoreLockedError, match="locked by run run-a"):
                acquire(store, "run-a")
        finally:
            live.communicate(b"\n")


def test_a_run_whose_lease_expired_and_was_taken_does_not_commit(
    tmp_path: Path,
) -> None:
    store_path = tmp_path / "store"
    emit_version(store_path, tmp_path / "first")
    store = TablesStore(store_path)
    before = store.versions()
    run = VersionWriter(store, manifest().require_schema(), lease_seconds=3600)
    run.stage(GraphContainer(vertices={"Person": [{"pid": 9}]}))
    _expire(store)
    acquire(store, "next-run")

    with pytest.raises(ValueError, match="no longer holds the lease"):
        run.commit()

    assert store.versions() == before


def test_a_live_run_renews_its_lease(tmp_path: Path) -> None:
    store = _store(tmp_path)
    with Lease(store, "busy-run", lease_seconds=0.6) as lease:
        first = holder(store)
        assert first is not None
        time.sleep(1.0)  # past the first term: renewed twice by now
        renewed = holder(store)
        assert renewed is not None and renewed.expires_at > first.expires_at
        assert lease.held()
    assert holder(store) is None


def test_a_lease_taken_over_is_known_lost(tmp_path: Path) -> None:
    store = _store(tmp_path)
    lease = Lease(store, "slow-run", lease_seconds=0.6)
    try:
        unlock(store, "slow-run")
        acquire(store, "next-run")
        time.sleep(0.5)  # a beat finds another run holding it
        assert lease.lost and not lease.held()
    finally:
        lease.release()
    held = holder(store)
    assert held is not None and held.run == "next-run"
