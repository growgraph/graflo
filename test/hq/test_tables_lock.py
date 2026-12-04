"""One writer at a time: the lock of a graph-tables store.

A run holds ``runs/lock.yaml`` while it writes a version; a second run is
refused naming the holder, and a run whose parent is no longer the latest
version starts again. The lock is taken by an exclusive create, locally and
on ``s3://`` (a conditional put).
"""

from __future__ import annotations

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
    writing,
)
from graflo.hq.tables.store import TablesStore
from test.bulk.contract import emit_version
from test.hq.test_tables_s3 import endpoint, root  # noqa: F401  (fixtures)


def _store(tmp_path: Path) -> TablesStore:
    return TablesStore(tmp_path / "store").open()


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


def test_a_run_whose_parent_is_no_longer_the_latest_starts_again(
    tmp_path: Path,
) -> None:
    store_path = tmp_path / "store"
    parent = emit_version(store_path, tmp_path / "first")
    emit_version(store_path, tmp_path / "meanwhile")
    store = TablesStore(store_path)

    with (
        pytest.raises(ValueError, match="moved on"),
        writing(store, "late-run", parent, rebuild=False),
    ):
        pass

    assert holder(store) is None
    with writing(store, "rebuild-run", parent, rebuild=True):
        assert holder(store) is not None
    assert holder(store) is None


def test_the_lock_is_released_when_the_run_fails(tmp_path: Path) -> None:
    store = _store(tmp_path)

    with (
        pytest.raises(RuntimeError, match="boom"),
        writing(store, "failing", None, rebuild=True),
    ):
        raise RuntimeError("boom")

    assert holder(store) is None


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
    store = TablesStore(root).open()
    acquire(store, "run-a")

    with pytest.raises(StoreLockedError):
        acquire(store, "run-b")

    release(store, "run-a")
    acquire(store, "run-b")
    held = holder(store)
    assert held is not None and held.run == "run-b"
