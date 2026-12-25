"""The runs open on graph-tables stores in this process: one per store, shared.

A store's run is shared by every connection to the store in the process: a
writer opens a connection per batch, and the batches make one version. A run
begun with :meth:`RunRegistry.begin` is explicit; a nested begin joins it, and
the outermost end finishes it. Writes made outside one open an *implicit*
run owned by the connection that made the first; it commits when that
connection closes, and is dropped instead after a block that raised
(:meth:`RunRegistry.abandon`).

An explicit run begun in a staging directory of its own is resumable: begun
again on it after a stop, it goes on from what it staged, unless the store
moved on since, in which case it starts over there.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from pathlib import Path

from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.contract import tables_contract
from graflo.architecture.tables.manifest import RunScope
from graflo.connections.bulk import BulkConfig
from graflo.hq.tables.lock import LEASE_SECONDS
from graflo.hq.tables.store import TablesStore
from graflo.hq.tables.writer import VersionWriter, discard_moved_on


class RunDroppedError(RuntimeError):
    """A run was to be kept, but a run nested in it failed, so nothing was committed."""

    def __init__(self, root: str) -> None:
        super().__init__(
            f"the run on graph-tables store {root} wrote no version: a nested run "
            "on it failed, and its writes cannot be told apart from the others"
        )


@dataclass
class _Active:
    """The open run of one store."""

    writer: VersionWriter
    depth: int = 1
    failed: bool = False
    owner: int | None = None
    """The connection that began it implicitly, which commits it on close."""
    bulk: bool = False
    """A bulk load's run, which a stopped load leaves behind."""


class RunRegistry:
    """The open run of each store, by store root."""

    def __init__(self) -> None:
        self._runs: dict[str, _Active] = {}
        self._lock = threading.Lock()

    def current(self, root: str) -> VersionWriter | None:
        """The run open on the store at *root*, if any."""
        with self._lock:
            active = self._runs.get(root)
        return None if active is None else active.writer

    def begin(
        self,
        store: TablesStore,
        schema: Schema,
        *,
        rebuild: bool = False,
        maintained: bool | None = None,
        scope: RunScope | None = None,
        staging_dir: Path | None = None,
        bulk: BulkConfig | None = None,
        bulk_load: bool = False,
        resumable: bool = False,
        lease_seconds: float = LEASE_SECONDS,
    ) -> None:
        """Begin an explicit run on *store*, or join the one open.

        With *resumable*, the run stages in *staging_dir* and keeps it, so a
        run begun again on it after a stop resumes there.

        Raises:
            ValueError: The open run cannot be joined (:func:`_check_joins`), or
                the other kind of manifest writes the graph
                (:meth:`VersionWriter.claim`).
        """
        with self._lock:
            active = self._runs.get(store.root)
            if active is not None:
                _check_joins(active.writer, schema, rebuild=rebuild, scope=scope)
                active.writer.claim(maintained)
                active.depth += 1
                return
            if resumable:
                assert staging_dir is not None
                discard_moved_on(store, staging_dir)
            writer = VersionWriter(
                store,
                schema,
                rebuild=rebuild,
                maintained=maintained,
                staging_dir=staging_dir,
                resumable=resumable,
                scope=scope,
                bulk=bulk,
                lease_seconds=lease_seconds,
            )
            self._runs[store.root] = _Active(writer=writer, bulk=bulk_load)

    def end(self, root: str, *, commit: bool) -> str | None:
        """End one level of the run on *root*; the outermost commits it or drops it.

        The version that holds the run's writes: the one committed, or the one
        the run started from when it wrote nothing. ``None`` when it is dropped,
        as a run any level of which failed is, or when a level remains open.

        Raises:
            RunDroppedError: The outermost level was to commit a run that a
                nested one failed.
        """
        with self._lock:
            active = self._runs.get(root)
            if active is None:
                return None
            active.depth -= 1
            active.failed |= not commit
            if active.depth > 0:
                return None
            del self._runs[root]
        version = _finish(active)
        if commit and active.failed:
            raise RunDroppedError(root)
        return version

    def checkpoint(self, root: str) -> str | None:
        """Commit the open run's writes so far and go on; the version committed.

        Raises:
            RunDroppedError: A run nested in it failed.
        """
        with self._lock:
            active = self._runs.get(root)
        if active is None:
            return None
        if active.failed:
            raise RunDroppedError(root)
        return active.writer.checkpoint().id

    def writer(
        self,
        store: TablesStore,
        owner: int,
        *,
        staging_dir: Path | None = None,
        bulk: BulkConfig | None = None,
        lease_seconds: float = LEASE_SECONDS,
    ) -> VersionWriter:
        """The run open on *store*; one implicit run of *owner*'s when none is.

        Raises:
            ValueError: The store holds no version, so no schema to write under.
        """
        with self._lock:
            active = self._runs.get(store.root)
            if active is not None:
                return active.writer
            try:
                latest = store.open().latest()
            except FileNotFoundError:
                latest = None
            if latest is None:
                raise ValueError(
                    f"graph-tables store {store.root} holds no version: define "
                    "the schema first (init_db or define_schema)"
                )
            writer = VersionWriter(
                store,
                store.version_schema(latest).authored,
                staging_dir=staging_dir,
                bulk=bulk,
                lease_seconds=lease_seconds,
            )
            self._runs[store.root] = _Active(writer=writer, owner=owner)
            return writer

    def abandon(self, root: str) -> None:
        """Mark the implicit run on *root* failed: it is dropped, not committed.

        An explicit run is ended by its holder, which drops it on an error.
        """
        with self._lock:
            active = self._runs.get(root)
            if active is not None and active.owner is not None:
                active.failed = True

    def close(self, root: str, owner: int) -> None:
        """End the implicit run on *root* if *owner* began it."""
        with self._lock:
            active = self._runs.get(root)
            if active is None or active.owner != owner:
                return
            del self._runs[root]
        _finish(active)

    def end_implicit(self, root: str) -> None:
        """End the implicit run on *root*, as its own version, before a schema change.

        On a database, writes made before a recreate or a clear are applied
        and then wiped; the store's history keeps the same order.

        Raises:
            ValueError: An explicit run is open: a schema change in its middle
                would leave its version inconsistent.
        """
        with self._lock:
            active = self._runs.get(root)
            if active is None:
                return
            if active.owner is None:
                raise ValueError(
                    f"a run is open on graph-tables store {root}; define, clear "
                    "or recreate the schema before begin_run or after end_run"
                )
            del self._runs[root]
        _finish(active)

    def define_in_run(self, root: str, schema: Schema) -> bool:
        """Whether *schema* is defined by the explicit run open on *root*, by joining it.

        A run whose version has no parent (on an empty store, or a rebuild)
        writes its schema with it, so defining that schema in its middle
        changes nothing. An implicit run, or none, leaves the definition to a
        version of its own.

        Raises:
            ValueError: The open run's version has a parent, so a schema
                change in its middle would leave it inconsistent; or *schema*
                gives other tables than the run's.
        """
        with self._lock:
            active = self._runs.get(root)
            if active is None or active.owner is not None:
                return False
            if active.writer.plan.parent is not None:
                raise ValueError(
                    f"a run is open on graph-tables store {root}, on version "
                    f"{active.writer.plan.parent}; define, clear or recreate the "
                    "schema before begin_run or after end_run"
                )
            _check_joins(active.writer, schema, rebuild=False, scope=None)
            return True

    def drop_stopped_load(self, root: str) -> None:
        """Drop the run a stopped bulk load left open on *root*, before a load begins.

        A run does not outlive its process, so a resumed load writes every
        chunk again, in a new run.

        Raises:
            ValueError: Another run, not a stopped load's, is open on the store.
        """
        with self._lock:
            active = self._runs.get(root)
            if active is None:
                return
            if not active.bulk:
                raise ValueError(
                    f"a run is open on graph-tables store {root}; a bulk load "
                    "into it starts when that run ends"
                )
            del self._runs[root]
        active.writer.abort()

    def commit_empty(
        self,
        store: TablesStore,
        schema: Schema,
        *,
        staging_dir: Path | None = None,
        lease_seconds: float = LEASE_SECONDS,
    ) -> str:
        """Commit a version holding no rows under *schema*, on no parent."""
        self.end_implicit(store.root)
        writer = VersionWriter(
            store,
            schema,
            rebuild=True,
            staging_dir=staging_dir,
            lease_seconds=lease_seconds,
        )
        return writer.commit().id

    def extend(
        self,
        store: TablesStore,
        schema: Schema,
        *,
        staging_dir: Path | None = None,
        lease_seconds: float = LEASE_SECONDS,
    ) -> str:
        """Commit the head's rows again under *schema*, which adds to its tables.

        The version keeps the head's files. The head is returned when its
        schema is *schema* already.

        Raises:
            ValueError: An explicit run is open; *schema* does more than add
                tables and properties; or it adds a reserved property to a
                type the head has, whose rows no run stamped with it.
        """
        self.end_implicit(store.root)
        writer = VersionWriter(
            store,
            schema,
            extend=True,
            staging_dir=staging_dir,
            lease_seconds=lease_seconds,
        )
        return writer.commit().id


def _finish(active: _Active) -> str | None:
    if active.failed:
        active.writer.abort()
        return None
    return active.writer.commit().id


def _check_joins(
    writer: VersionWriter, schema: Schema, *, rebuild: bool, scope: RunScope | None
) -> None:
    """Refuse a ``begin`` that cannot join *writer*, the run open on the store.

    A nested run writes into the open one, so it must ask for nothing the
    open run does not give: the same tables and no rebuild of its own. Its
    scope widens the open run's: a run that ingests one resource, then
    another, covers both.

    Raises:
        ValueError: The nested run asks for other tables or a rebuild.
    """
    if rebuild and not writer.plan.rebuild:
        raise ValueError(
            "a run is open on the store; a rebuild cannot join it, as its version "
            "keeps a parent"
        )
    if tables_contract(schema.model_copy(deep=True)) != tables_contract(
        writer.authored.model_copy(deep=True)
    ):
        raise ValueError(
            "a run is open on the store under another schema; a run joining it "
            "must write the same tables"
        )
    if scope is not None:
        writer.scope = scope if writer.scope is None else _widen(writer.scope, scope)


def _widen(held: RunScope, joined: RunScope) -> RunScope:
    """*held* covering *joined* too: the union of their resources and sources."""

    def union(a: list[str], b: list[str]) -> list[str]:
        return [*a, *(item for item in b if item not in a)]

    sources = {
        name: union(held.sources.get(name, []), joined.sources.get(name, []))
        for name in union(list(held.sources), list(joined.sources))
    }
    return RunScope(
        resources=sorted(set(held.resources) | set(joined.resources)),
        sources=sources,
    )


#: The runs of this process.
RUNS = RunRegistry()

__all__ = ["RUNS", "RunDroppedError", "RunRegistry"]
