"""One surface for a graph-tables store: :class:`GraphTables`.

Everything done with a store goes through it: listing, dropping and
verifying versions, reading one as columns, collecting garbage, diffs, SQL/PGQ
statements, import bundles, and loading a version into a database, applying a
diff to one or to several, or exporting one. ``GraphEngine.tables(root)`` gives
one, and every ``graflo tables`` command uses it.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Literal, Self

from pydantic import BaseModel

from graflo.architecture.tables.manifest import VersionDiff
from graflo.hq.tables.lock import LEASE_SECONDS, StoreLock, StoreLockedError
from graflo.hq.tables.ops import (
    DropResult,
    Finding,
    GcResult,
    collect_garbage,
    drop_versions,
    verify_store,
)
from graflo.hq.tables.store import TablesStore, target_identity

if TYPE_CHECKING:
    from graflo.architecture.schema.document import Schema
    from graflo.architecture.tables.manifest import SnapshotManifest
    from graflo.connections.onto import DBConfig
    from graflo.connections.sources import FilesConnConfig
    from graflo.hq.tables.bundles import BundleTarget
    from graflo.hq.tables.bundles.base import BundleManifest
    from graflo.hq.tables.ddl import Dialect
    from graflo.hq.tables.reader import VersionReader

logger = logging.getLogger(__name__)


class VersionInfo(BaseModel):
    """One live version, as ``graflo tables list`` shows it."""

    id: str
    parent: str | None
    created_at: datetime
    kind: str
    vertices: int
    """Vertex rows."""
    edges: int
    """Edge rows."""
    head: bool
    targets: list[str]
    """Ids of the targets whose watermark names the version."""


class TargetApply(BaseModel):
    """What :meth:`GraphTables.apply_all` did to one target."""

    target: str
    """The target's identity, without credentials."""
    diff: VersionDiff | None = None
    """The diff applied; None when the apply failed."""
    error: str | None = None
    """Why the apply failed; the target then keeps the version it held."""


class TargetsNotApplied(ExceptionGroup):
    """Raised by :meth:`GraphTables.apply_all` after every target was tried and some failed.

    Carries one exception per failed target and, in :attr:`results`, one
    result per target in the order given, so the applied ones are reported too.
    """

    results: list[TargetApply]

    def __new__(
        cls, message: str, excs: Sequence[Exception], results: list[TargetApply]
    ) -> Self:
        return super().__new__(cls, message, excs)

    def __init__(
        self, message: str, excs: Sequence[Exception], results: list[TargetApply]
    ) -> None:
        super().__init__(message, excs)
        self.results = results

    def derive(self, excs: Sequence[Exception]) -> TargetsNotApplied:
        return TargetsNotApplied(self.message, excs, self.results)


class GraphTables:
    """The graph-tables store at *root*: a local directory, an ``s3://`` URL or a files connection.

    An ``s3://`` URL takes its endpoint and credentials from boto3's standard
    chain; a :class:`~graflo.connections.sources.FilesConnConfig` names them.

    Args:
        root: The store.
        lease_seconds: The term of the lease an export or a garbage
            collection holds on the store.
    """

    def __init__(
        self,
        root: str | Path | FilesConnConfig,
        *,
        lease_seconds: float = LEASE_SECONDS,
    ) -> None:
        self.store = TablesStore(root)
        self.root = self.store.root
        self.lease_seconds = lease_seconds

    def _existing(self) -> TablesStore:
        """The store, which must exist."""
        return self.store.open(create=False)

    def _version(self, snapshot_id: str | None) -> str:
        """*snapshot_id*, or the head when None.

        Raises:
            ValueError: The store holds no version.
        """
        found = snapshot_id or self._existing().latest()
        if found is None:
            raise ValueError(f"the store {self.root} holds no version")
        return found

    # -- versions ---------------------------------------------------------------

    def exists(self) -> bool:
        """Whether the root holds a store."""
        try:
            self._existing()
        except FileNotFoundError:
            return False
        return True

    def head(self) -> str | None:
        """The latest committed version, if any."""
        return self._existing().latest()

    def snapshot(self, snapshot_id: str | None = None) -> SnapshotManifest:
        """The ``snapshot.yaml`` of a live version, the head by default."""
        return self._existing().snapshot(self._version(snapshot_id))

    def versions(self) -> list[VersionInfo]:
        """Every live version, in the order they were committed."""
        store = self._existing()
        current = store.catalog()
        held: dict[str, list[str]] = {}
        for mark in store.watermarks():
            for version in mark.versions:
                held.setdefault(version, []).append(mark.target.target_id())
        out = []
        for snapshot_id in current.versions:
            snapshot = store.read_snapshot(snapshot_id)
            out.append(
                VersionInfo(
                    id=snapshot_id,
                    parent=snapshot.parent,
                    created_at=snapshot.created_at,
                    kind=snapshot.run.kind,
                    vertices=sum(t.rows for t in snapshot.vertices.values()),
                    edges=sum(t.rows for t in snapshot.edges.values()),
                    head=snapshot_id == current.head,
                    targets=sorted(held.get(snapshot_id, [])),
                )
            )
        return out

    def extend(self, schema: Schema) -> str:
        """Commit the head's rows as a version under *schema*, which adds to its tables; its id.

        *schema* may add vertex types, edges and properties; the rows held
        keep their files and are null in an added property. A run under
        *schema* then writes on that version. The head is returned when its
        schema is *schema* already.

        Raises:
            ValueError: The store holds no version; *schema* does more than
                add (a table or property is gone, retyped or keyed otherwise),
                which needs a rebuild; or it adds a reserved property to a
                type the store holds.
        """
        from graflo.hq.tables.runs import RUNS

        self._version(None)
        return RUNS.extend(self.store, schema, lease_seconds=self.lease_seconds)

    def drop(
        self,
        versions: list[str] | None = None,
        *,
        keep: int | None = None,
        forget_targets: bool = False,
    ) -> DropResult:
        """Drop *versions*, or all but the newest *keep*, from the catalog; no file is deleted.

        See :func:`~graflo.hq.tables.ops.drop_versions`.
        """
        return drop_versions(
            self._existing(), versions, keep=keep, forget_targets=forget_targets
        )

    def gc(self, *, dry_run: bool = False) -> GcResult:
        """Delete the files no live version references.

        See :func:`~graflo.hq.tables.ops.collect_garbage`.
        """
        return collect_garbage(
            self._existing(), dry_run=dry_run, lease_seconds=self.lease_seconds
        )

    def verify(self, *, digests: bool = False) -> list[Finding]:
        """What is wrong with the store; empty when nothing is.

        See :func:`~graflo.hq.tables.ops.verify_store`.
        """
        return verify_store(self.store, digests=digests)

    def unlock(self, run: str) -> StoreLock:
        """Clear the lease of *run*, a run that died holding it; the lease cleared.

        Raises:
            ValueError: The store is not locked, or another run holds it.
        """
        from graflo.hq.tables.lock import unlock

        return unlock(self._existing(), run)

    # -- reading versions ---------------------------------------------------------

    def read(self, snapshot_id: str | None = None) -> VersionReader:
        """A version (the head by default) to read as columns, in a ``with`` block.

        See :class:`~graflo.hq.tables.reader.VersionReader`.
        """
        from graflo.hq.tables.reader import VersionReader

        return VersionReader(self._existing(), self._version(snapshot_id))

    def diff(
        self, a: str, b: str | None = None, *, out: Path | None = None
    ) -> VersionDiff:
        """What changed from version *a* to *b* (the head by default), table by table.

        With *out*, a new or empty directory, the changed rows are written
        there as Parquet, with ``diff.yaml``.
        """
        from graflo.hq.tables.diff import diff_versions

        return diff_versions(self._existing(), a, self._version(b), out=out)

    def ddl(
        self,
        snapshot_id: str | None = None,
        *,
        dialect: Dialect,
        location: str | None = None,
        graph: str | None = None,
        dataset: str | None = None,
    ) -> str:
        """The statements that mount a version (the head by default) as a property graph."""
        from graflo.hq.tables.ddl import version_ddl

        return version_ddl(
            self._existing(),
            self._version(snapshot_id),
            dialect,
            location=location,
            graph=graph,
            dataset=dataset,
        )

    def bundle(
        self,
        target: BundleTarget,
        out: Path,
        snapshot_id: str | None = None,
        *,
        schema: Schema | None = None,
        database: str | None = None,
        staging_dir: Path | None = None,
    ) -> BundleManifest:
        """Write a version (the head by default) as files *target*'s importer reads."""
        from graflo.hq.tables.bundles import write_bundle

        return write_bundle(
            self._existing(),
            self._version(snapshot_id),
            target,
            out,
            schema=schema,
            database=database,
            staging_dir=staging_dir,
        )

    # -- databases ----------------------------------------------------------------

    def load(
        self,
        target_db_config: DBConfig,
        snapshot_id: str | None = None,
        *,
        schema: Schema | None = None,
        mode: Literal["upsert", "bulk"] = "upsert",
        staging_dir: str | Path | None = None,
        batch_size: int = 10_000,
        recreate_schema: bool = False,
        graph_target_namespace: str | None = None,
    ) -> str:
        """Load a version (the head by default) into a database; the version's id.

        ``bulk`` writes into an empty target through its bulk writer and
        defines the schema itself; it needs a *staging_dir*, and the same one
        again resumes a stopped load. ``upsert`` writes into a target that may
        already hold a graph, whose schema the caller has defined. Reserved
        fields are written as the version holds them. Once the load completes,
        the store records that the target holds the version
        (``targets/<target-id>.yaml``); an upsert into a target that already
        held a graph records none, since the target then holds both. An upsert
        into an empty target that stopped is finished by another, or by
        :meth:`apply`.

        Args:
            target_db_config: The database to write.
            snapshot_id: The version; the head when None.
            schema: A schema to write under instead of the version's own,
                for example to store the tables differently; it must give the
                version's tables.
            mode: ``bulk`` or ``upsert``.
            staging_dir: Bulk only: a new or resumable staging directory.
            batch_size: Upsert only: rows per write.
            recreate_schema: Bulk only: drop the target's schema first
                instead of refusing an existing one.
            graph_target_namespace: The target's database or graph name, when
                its connection names none; the schema's by default.

        Raises:
            ValueError: The store holds no such version; *schema* gives other
                tables; or the mode's options do not fit.
        """
        from graflo.hq.graph_engine import ensure_graph_target_namespace
        from graflo.hq.tables.load import (
            holds_a_graph,
            load_bulk,
            load_schema,
            load_upsert,
        )

        if mode == "bulk" and staging_dir is None:
            raise ValueError("a bulk load needs a staging directory")
        if mode == "upsert" and (staging_dir is not None or recreate_schema):
            raise ValueError(
                "staging_dir and recreate_schema are for a bulk load; for an "
                "upsert load, define the target's schema first"
            )
        store = self._existing()
        found = self._version(snapshot_id)
        chosen = load_schema(store, found, target_db_config.connection_type, schema)
        ensure_graph_target_namespace(chosen, target_db_config, graph_target_namespace)
        target = target_identity(target_db_config)
        if mode == "bulk":
            assert staging_dir is not None
            load_bulk(
                chosen,
                store,
                found,
                target_db_config,
                Path(staging_dir),
                recreate=recreate_schema,
            )
            store.record_holds(target, found, mode, chosen)
            return found
        mark = store.watermark(target)
        filling = mark is not None and mark.snapshot is None and mark.applying == found
        held_a_graph = not filling and holds_a_graph(chosen, target_db_config)
        if held_a_graph:
            # The target will hold the version and what it held before: no
            # version of the store, so an apply has nothing to start from.
            store.forget_holds(target)
        else:
            store.record_holds(target, None, mode, chosen, applying=found)
        load_upsert(chosen, store, found, target_db_config, batch_size=batch_size)
        if held_a_graph:
            logger.warning(
                "%s held a graph before this load, so the store records no "
                "version for it; export it to a version before applying to it",
                target.target_id(),
            )
        else:
            store.record_holds(target, found, mode, chosen)
        return found

    def apply(
        self,
        target_db_config: DBConfig,
        snapshot_id: str | None = None,
        *,
        base: str | None = None,
        assume_holds: bool = False,
        schema: Schema | None = None,
        batch_size: int = 10_000,
        graph_target_namespace: str | None = None,
    ) -> VersionDiff:
        """Bring a database from the version it holds, or from empty, to *snapshot_id* (the head by default).

        Only what changed between the two versions is written: inserted and
        updated rows are upserted as the new version holds them, then removed
        edges and vertices are deleted. The version the target holds is the
        one its watermark names, which a completed load or apply records. A
        target with no watermark must hold no graph; its schema is defined if
        it has none, and every row is written. Where the new version adds
        types or properties, the target's schema is extended first.

        Once the apply completes, the watermark names *snapshot_id*. An
        interrupted apply is safe to run again; asked for another version, it
        first finishes the one it was writing.

        Args:
            target_db_config: The database; it must support deleting
                vertices and edges, unless it is empty, and extending its
                schema, where the version adds to it.
            snapshot_id: The version to bring it to; the head when None.
            base: The version the target holds; it must be the one the
                watermark names, unless *assume_holds*.
            assume_holds: Take *base* as held whatever the watermark says,
                for a target written outside the store's loads and applies.
            schema: A schema to write under instead of the version's own; it
                must give the version's tables.
            batch_size: Rows per write.
            graph_target_namespace: As for :meth:`load`.

        Returns:
            The diff that was applied, with counts per table; its ``a`` is
            None for a target that was empty.

        Raises:
            ValueError: The target holds a graph and no watermark names it, or
                one names another version than *base*; the new version does
                more than add to the tables of the one held; or the target
                cannot delete, or extend its schema, where the apply must.
        """
        from graflo.hq.graph_engine import ensure_graph_target_namespace
        from graflo.hq.tables.apply import apply_to_target
        from graflo.hq.tables.load import load_schema

        store = self._existing()
        found = self._version(snapshot_id)
        chosen = load_schema(store, found, target_db_config.connection_type, schema)
        ensure_graph_target_namespace(chosen, target_db_config, graph_target_namespace)
        return apply_to_target(
            chosen,
            store,
            found,
            target_db_config,
            base=base,
            assume_holds=assume_holds,
            batch_size=batch_size,
        )

    def apply_all(
        self,
        targets: Sequence[DBConfig],
        snapshot_id: str | None = None,
        *,
        schema: Schema | None = None,
        batch_size: int = 10_000,
        graph_target_namespace: str | None = None,
    ) -> list[TargetApply]:
        """Bring every target in *targets* to *snapshot_id* (the head by default), each from its own watermark.

        The version is resolved once, so every target is brought to the same
        one. A target whose apply fails keeps the version it held; the others
        go on, and a later call catches it up.

        Args:
            targets: The databases, in the order they are applied.
            snapshot_id: The version to bring them to; the head when None.
            schema: As for :meth:`apply`.
            batch_size: Rows per write.
            graph_target_namespace: As for :meth:`load`.

        Returns:
            One result per target, in the order of *targets*, when every
            target was applied.

        Raises:
            ValueError: The store holds no version.
            TargetsNotApplied: One or more targets failed, after every target
                was tried; it holds their exceptions and every result.
        """
        found = self._version(snapshot_id)
        results: list[TargetApply] = []
        failures: list[Exception] = []
        for conn_conf in targets:
            name = target_identity(conn_conf).target_id()
            try:
                diff = self.apply(
                    conn_conf,
                    found,
                    schema=schema,
                    batch_size=batch_size,
                    graph_target_namespace=graph_target_namespace,
                )
            except Exception as exc:  # one target's failure must not stop the others
                exc.add_note(f"target: {name}")
                failures.append(exc)
                results.append(
                    TargetApply(target=name, error=f"{type(exc).__name__}: {exc}")
                )
                continue
            results.append(TargetApply(target=name, diff=diff))
        if failures:
            raise TargetsNotApplied(
                f"{len(failures)} of {len(results)} targets not applied to "
                f"version {found}; they keep the version they held",
                failures,
                results,
            )
        return results

    def export(
        self,
        source_db_config: DBConfig,
        staging_dir: str | Path,
        *,
        schema: Schema | None = None,
        page_size: int = 10_000,
        graph_target_namespace: str | None = None,
    ) -> str:
        """Write what a database holds as a new version; its id.

        The database is read type by type, a page at a time, and its rows are
        written as an emit writes them, so the version diffs against emitted
        ones. The store then records that the database holds the version. A
        stopped export resumes from the same *staging_dir*. The store is
        created if it does not exist.

        Args:
            source_db_config: The database; it must support graph export.
            staging_dir: A new or resumable staging directory.
            schema: The schema the database was written under; by default the
                schema of the version the store records the database holds.
            page_size: Rows read per page.
            graph_target_namespace: As for :meth:`load`.

        Raises:
            ValueError: No schema is given and no version is recorded for the
                database; the database cannot export; or an edge takes its
                relation from the data.
            UndeclaredPropertiesError: The database holds fields the schema does
                not declare.
        """
        from graflo.hq.graph_engine import ensure_graph_target_namespace
        from graflo.hq.tables.export import export_schema, export_version

        store = self.store.open(create=True)
        chosen = export_schema(store, source_db_config, schema)
        ensure_graph_target_namespace(chosen, source_db_config, graph_target_namespace)
        return export_version(
            chosen,
            store,
            source_db_config,
            Path(staging_dir),
            page_size=page_size,
            lease_seconds=self.lease_seconds,
        ).id


__all__ = [
    "DropResult",
    "Finding",
    "GcResult",
    "GraphTables",
    "StoreLockedError",
    "TargetApply",
    "TargetsNotApplied",
    "VersionInfo",
]
