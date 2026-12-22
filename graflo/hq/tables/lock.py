"""The writer's lease on a graph-tables store.

A run that writes a version holds ``runs/lock.yaml`` while it plans on the
head, writes its tables and commits, so at most one run writes at a time. The
lock is a lease: it names when it expires, and the run renews it while it
works (:class:`Lease` does so from a thread). A run may take a lease that has
expired, so the lock of a process that died frees itself. A run resumed in
another process waits for its own earlier lease to expire too, unless that
process ran on the same host and is gone: elsewhere a process that stalled
cannot be told from one that died, and two must never write one staging
directory. A lost lease costs
no data: the commit goes through the catalog, which refuses a run whose head
moved on (:func:`graflo.hq.tables.catalog.commit`), and the run checks it
still holds the lease just before.

The lock is created exclusively (an exclusive create locally, a conditional
put on ``s3://``); taking over an expired lease is not, so two runs racing for
it may both start, and the catalog lets only one commit. ``graflo tables
unlock ROOT --run ID`` clears a lease by hand.
"""

from __future__ import annotations

import logging
import os
import socket
import threading
from datetime import UTC, datetime, timedelta
from types import TracebackType
from typing import Self

import yaml
from pydantic import Field as PydanticField
from suthing import yaml_dumper, yaml_loader

from graflo.architecture.base import ConfigBaseModel
from graflo.hq.tables.store import TablesStore

logger = logging.getLogger(__name__)

LOCK_FILE = "runs/lock.yaml"
#: How long a lease lasts unless renewed, in seconds.
LEASE_SECONDS = 300.0


class StoreLock(ConfigBaseModel):
    """Who holds a store's lease, and until when."""

    run: str = PydanticField(description="The id of the run holding the lease.")
    host: str
    pid: int
    started_at: datetime
    expires_at: datetime

    def expired(self, now: datetime | None = None) -> bool:
        return self.expires_at <= (now or datetime.now(UTC))

    def dumps(self) -> str:
        return yaml.dump(
            self.model_dump(mode="json"), Dumper=yaml_dumper, sort_keys=False
        )


class StoreLockedError(RuntimeError):
    """The store is locked by another run."""

    def __init__(self, root: str, holder: StoreLock) -> None:
        super().__init__(
            f"graph-tables store {root} is locked by run {holder.run} "
            f"(host {holder.host}, pid {holder.pid}, since "
            f"{holder.started_at.isoformat()}, until {holder.expires_at.isoformat()} "
            "unless renewed); wait for that run, or clear the lock of a run that "
            f"died with `graflo tables unlock {root} --run {holder.run}`"
        )
        self.holder = holder


def holder(store: TablesStore) -> StoreLock | None:
    """The run holding *store*'s lease, if any, expired or not."""
    text = store.files.read_text(LOCK_FILE)
    if text is None:
        return None
    return StoreLock.model_validate(yaml.load(text, Loader=yaml_loader))


def holds(store: TablesStore, run: str) -> bool:
    """Whether *run* holds an unexpired lease on *store*."""
    held = holder(store)
    return held is not None and held.run == run and not held.expired()


def acquire(
    store: TablesStore, run: str, *, lease_seconds: float = LEASE_SECONDS
) -> StoreLock:
    """Take *store*'s lease for *run*, or renew it if *run* holds it in this process.

    A lease that expired is taken over. One *run* holds from another process
    (a run resumed after a stop) is not, until it expires, unless that process
    ran on this host and is gone.

    Raises:
        StoreLockedError: Another run holds an unexpired lease.
    """
    now = datetime.now(UTC)
    mine = StoreLock(
        run=run,
        host=socket.gethostname(),
        pid=os.getpid(),
        started_at=now,
        expires_at=now + timedelta(seconds=lease_seconds),
    )
    for _ in range(3):
        if store.files.create_text(LOCK_FILE, mine.dumps()):
            return mine
        held = holder(store)
        if held is None:
            continue  # released between the create and the read
        if held.run == run and (held.host, held.pid) == (mine.host, mine.pid):
            return renew(store, run, lease_seconds=lease_seconds) or held
        dead = held.run == run and held.host == mine.host and _gone(held.pid)
        if not dead and not held.expired(now):
            raise StoreLockedError(store.root, held)
        logger.warning(
            "Taking over the %s lease of run %s on graph-tables store %s",
            "dead process's" if dead else "expired",
            held.run,
            store.root,
        )
        store.files.delete(LOCK_FILE)
    held = holder(store)
    assert held is not None
    raise StoreLockedError(store.root, held)


def _gone(pid: int) -> bool:
    """Whether no process of *pid* runs on this host (always ``False`` off POSIX)."""
    if os.name != "posix":
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


def renew(
    store: TablesStore, run: str, *, lease_seconds: float = LEASE_SECONDS
) -> StoreLock | None:
    """Extend *run*'s lease; ``None`` when *run* no longer holds it."""
    held = holder(store)
    if held is None or held.run != run:
        return None
    renewed = held.model_copy(
        update={"expires_at": datetime.now(UTC) + timedelta(seconds=lease_seconds)}
    )
    store.files.write_text(LOCK_FILE, renewed.dumps())
    return renewed


def transfer(store: TablesStore, run: str, to: str) -> None:
    """Hand *store*'s lease from *run*, which holds it, to the run *to*, with no gap.

    Raises:
        ValueError: *run* does not hold the lease.
    """
    held = holder(store)
    if held is None or held.run != run:
        raise ValueError(f"run {run} does not hold the lock of {store.root}")
    store.files.write_text(LOCK_FILE, held.model_copy(update={"run": to}).dumps())


def release(store: TablesStore, run: str) -> None:
    """Release *store*'s lease if *run* holds it."""
    held = holder(store)
    if held is not None and held.run == run:
        store.files.delete(LOCK_FILE)


def unlock(store: TablesStore, run: str) -> StoreLock:
    """Clear the lease *run* holds, expired or not; the lease that was cleared.

    Raises:
        ValueError: The store is not locked, or another run holds the lease.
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


class Lease:
    """*run*'s lease on *store*, renewed from a thread every third of its term.

    Taken on construction; released by :meth:`release` or on leaving a
    ``with`` block. :meth:`transfer` hands it to another run id with no gap.

    Raises:
        StoreLockedError: Another run holds an unexpired lease.
    """

    def __init__(
        self, store: TablesStore, run: str, *, lease_seconds: float = LEASE_SECONDS
    ) -> None:
        self.store = store
        self.run = run
        self.lease_seconds = lease_seconds
        self.lost = False
        self._guard = threading.Lock()
        self._stop = threading.Event()
        acquire(store, run, lease_seconds=lease_seconds)
        self._thread = threading.Thread(
            target=self._heartbeat, name=f"graflo-lease-{run}", daemon=True
        )
        self._thread.start()

    def _heartbeat(self) -> None:
        while not self._stop.wait(self.lease_seconds / 3):
            with self._guard:
                if self._stop.is_set():
                    return
                try:
                    renewed = renew(
                        self.store, self.run, lease_seconds=self.lease_seconds
                    )
                except Exception:  # a transient storage error: try next beat
                    logger.warning("Renewing the lease of run %s failed", self.run)
                    continue
                if renewed is None:
                    self.lost = True
                    logger.warning(
                        "Run %s lost its lease on graph-tables store %s",
                        self.run,
                        self.store.root,
                    )
                    return

    def held(self) -> bool:
        """Whether the run still holds an unexpired lease."""
        return not self.lost and holds(self.store, self.run)

    def transfer(self, to: str) -> None:
        """Hand the lease to the run *to*.

        Raises:
            ValueError: The lease is no longer held.
        """
        with self._guard:
            transfer(self.store, self.run, to)
            self.run = to

    def release(self, *also: str) -> None:
        """Stop renewing and release the lease, held under the run's id or one of *also*."""
        with self._guard:
            self._stop.set()
        for run in {self.run, *also}:
            release(self.store, run)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.release()


__all__ = [
    "LEASE_SECONDS",
    "LOCK_FILE",
    "Lease",
    "StoreLock",
    "StoreLockedError",
    "acquire",
    "holder",
    "holds",
    "release",
    "renew",
    "transfer",
    "unlock",
]
