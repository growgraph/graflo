"""The one-writer lock of a graph-tables store.

A run that writes a version holds ``runs/lock.yaml`` while it reads its parent
and commits, so a version's parent is exactly the version the run read. The
lock is created exclusively (an exclusive create locally, a conditional put on
``s3://``), so of two runs exactly one holds it.

A run releases the lock when it finishes or fails; resumed, it takes the lock
again and refuses if another version was committed meanwhile. The lock of a
process that died holding it is cleared with ``graflo tables unlock ROOT --run ID``.
"""

from __future__ import annotations

import os
import socket
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime

import yaml
from pydantic import Field as PydanticField

from graflo.architecture.base import ConfigBaseModel
from graflo.hq.tables.store import TablesStore

LOCK_FILE = "runs/lock.yaml"


class StoreLock(ConfigBaseModel):
    """Who holds a store's lock."""

    run: str = PydanticField(description="The id of the run holding the lock.")
    host: str
    pid: int
    started_at: datetime


class StoreLockedError(RuntimeError):
    """The store is locked by another run."""

    def __init__(self, root: str, holder: StoreLock) -> None:
        super().__init__(
            f"graph-tables store {root} is locked by run {holder.run} "
            f"(host {holder.host}, pid {holder.pid}, since "
            f"{holder.started_at.isoformat()}); resume or finish that run, or "
            f"clear a stale lock with `graflo tables unlock {root} --run {holder.run}`"
        )
        self.holder = holder


def holder(store: TablesStore) -> StoreLock | None:
    """The run holding *store*'s lock, if any."""
    text = store.files.read_text(LOCK_FILE)
    if text is None:
        return None
    return StoreLock.model_validate(yaml.safe_load(text))


def acquire(store: TablesStore, run: str) -> StoreLock:
    """Take *store*'s lock for *run*; a run that already holds it keeps it.

    Raises:
        StoreLockedError: Another run holds the lock.
    """
    mine = StoreLock(
        run=run,
        host=socket.gethostname(),
        pid=os.getpid(),
        started_at=datetime.now(UTC),
    )
    text = yaml.safe_dump(mine.model_dump(mode="json"), sort_keys=False)
    if store.files.create_text(LOCK_FILE, text):
        return mine
    held = holder(store)
    if held is None:
        # Released between the create and the read: try once more.
        if store.files.create_text(LOCK_FILE, text):
            return mine
        held = holder(store)
    if held is not None and held.run == run:
        return held
    assert held is not None
    raise StoreLockedError(store.root, held)


def transfer(store: TablesStore, run: str, to: str) -> None:
    """Hand *store*'s lock from *run*, which holds it, to the run *to*, with no gap.

    Raises:
        ValueError: *run* does not hold the lock.
    """
    held = holder(store)
    if held is None or held.run != run:
        raise ValueError(f"run {run} does not hold the lock of {store.root}")
    mine = held.model_copy(update={"run": to})
    store.files.write_text(
        LOCK_FILE, yaml.safe_dump(mine.model_dump(mode="json"), sort_keys=False)
    )


def release(store: TablesStore, run: str) -> None:
    """Release *store*'s lock if *run* holds it."""
    held = holder(store)
    if held is not None and held.run == run:
        store.files.delete(LOCK_FILE)


def unlock(store: TablesStore, run: str) -> StoreLock:
    """Clear a stale lock held by *run*; the lock that was cleared.

    Raises:
        ValueError: The store is not locked, or another run holds the lock.
    """
    held = holder(store)
    if held is None:
        raise ValueError(f"graph-tables store {store.root} is not locked")
    if held.run != run:
        raise ValueError(
            f"graph-tables store {store.root} is locked by run {held.run}, not {run}"
        )
    store.files.delete(LOCK_FILE)
    return held


@contextmanager
def writing(
    store: TablesStore, run: str, parent: str | None, *, rebuild: bool
) -> Generator[None]:
    """Hold *store*'s lock while *run* writes the version *run* on *parent*.

    The lock is released when the block ends, however it ends. A run resumed
    after it committed finds its own version the latest.

    Raises:
        StoreLockedError: Another run holds the lock.
        ValueError: A version was committed on the store after *run* chose
            *parent* (a rebuild has none to keep); the run must start again.
    """
    acquire(store, run)
    latest = store.latest()
    if not rebuild and latest not in (parent, run):
        release(store, run)
        raise ValueError(
            f"graph-tables store {store.root} moved on since run {run} chose its "
            f"parent {parent} (the latest version is now {latest}); start the run "
            "again with a new staging directory"
        )
    try:
        yield
    finally:
        release(store, run)


__all__ = [
    "LOCK_FILE",
    "StoreLock",
    "StoreLockedError",
    "acquire",
    "holder",
    "release",
    "transfer",
    "unlock",
    "writing",
]
