"""The catalog of a graph-tables store: which versions exist, changed one entry at a time.

Each change to the store's versions creates the next entry
``catalog/<seq>.yaml`` by an exclusive create, so of two changes made on the
same entry exactly one lands; the other reads the new entry and decides
again. A version exists once an entry lists it: a ``snapshot.yaml`` no entry
lists is left over from a run that never committed, and garbage collection
removes it.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from graflo.architecture.tables.layout import CATALOG_DIR, TablesLayout
from graflo.architecture.tables.manifest import CatalogChange, CatalogEntry
from graflo.hq.tables.store import TablesStore


class MovedOnError(ValueError):
    """The store's head is no longer the version a run was planned on."""


def entry(
    previous: CatalogEntry | None,
    change: CatalogChange,
    versions: list[str],
    subject: list[str],
) -> CatalogEntry:
    """The entry after *previous* that leaves *versions* live."""
    seq = 0 if previous is None else previous.seq + 1
    last_gc = None if previous is None else previous.last_gc
    return CatalogEntry(
        seq=seq,
        change=change,
        subject=subject,
        versions=versions,
        head=versions[-1] if versions else None,
        last_gc=seq if change == "gc" else last_gc,
        at=datetime.now(UTC).replace(microsecond=0),
    )


def append(
    store: TablesStore,
    decide: Callable[[CatalogEntry], CatalogEntry | None],
) -> CatalogEntry:
    """Create the entry *decide* makes of the current one; the entry the store ends on.

    *decide* is called again on the newer entry whenever another change lands
    first. It returns ``None`` when there is nothing to change, and raises to
    refuse.
    """
    while True:
        current = store.catalog()
        following = decide(current)
        if following is None:
            return current
        if following.seq != current.seq + 1:
            raise ValueError(f"entry {following.seq} does not follow {current.seq}")
        store.upgrade_format()
        if store.files.create_text(
            TablesLayout.catalog_file(following.seq), following.dumps()
        ):
            return following


def commit(
    store: TablesStore,
    snapshot_id: str,
    *,
    planned_on: str | None,
    checked_at: int,
) -> CatalogEntry:
    """Make *snapshot_id* the head, if the head is still *planned_on*.

    *checked_at* is the entry after which the run checked its files were all
    in the store; a garbage collection since then may have removed some.

    Raises:
        MovedOnError: Another version became the head, or a garbage
            collection ran since the run checked its files.
    """

    def decide(current: CatalogEntry) -> CatalogEntry | None:
        if snapshot_id in current.versions:
            return None
        if current.head != planned_on:
            raise MovedOnError(
                f"graph-tables store {store.root} moved on since run {snapshot_id} "
                f"was planned on {planned_on} (the head is now {current.head}); "
                "its version is not committed"
            )
        if current.last_gc is not None and current.last_gc > checked_at:
            raise MovedOnError(
                f"a garbage collection of graph-tables store {store.root} ran "
                f"while run {snapshot_id} was not holding the lock; its version "
                "is not committed"
            )
        return entry(current, "commit", [*current.versions, snapshot_id], [snapshot_id])

    return append(store, decide)


def moved_on(current: CatalogEntry, snapshot_id: str, planned_on: str | None) -> bool:
    """Whether a run planned on *planned_on* can no longer commit *snapshot_id*.

    A run that already committed has not moved on: it resumes to return its
    version.
    """
    return snapshot_id not in current.versions and current.head != planned_on


__all__ = ["CATALOG_DIR", "MovedOnError", "append", "commit", "entry", "moved_on"]
