"""One writer at a time: the lock of a graph-tables store.

A run holds ``runs/lock.yaml`` while it writes a version; a second run is
refused naming the holder, and a run whose parent is no longer the latest
version starts again. The lock is taken by an exclusive create, locally and
on ``s3://`` (a conditional put).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from click.testing import CliRunner

from graflo.cli.main import graflo as graflo_cli
from graflo.connections.sources import FilesConnConfig
from graflo.hq.tables.lock import (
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
    """Its id would sort below the latest, so no reader would ever see it."""
    store_path = tmp_path / "store"
    emit_version(store_path, tmp_path / "first")
    store = TablesStore(store_path)
    _stopped(store, tmp_path / "rebuild", rebuild=True)
    # Planned in an earlier second than the version committed since.
    plan = tmp_path / "rebuild" / "tables.json"
    kept = json.loads(plan.read_text())
    plan.write_text(json.dumps({**kept, "snapshot_id": "20000101T000000Z-0000"}))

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
    unlock(store, run.id)
    acquire(store, "next-run")

    with pytest.raises(ValueError, match="no longer holds the lock"):
        run.commit()

    assert store.versions() == before
    held = holder(store)
    assert held is not None and held.run == "next-run"
