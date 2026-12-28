"""Store operations of a graph-tables store: drop versions, collect garbage, verify.

Dropping a version removes it from the catalog and deletes no file, since a
later version may reference its tables. Garbage collection then deletes every
file under ``snapshots/`` that no live version references. Verification reads
the catalog, every live version's ``snapshot.yaml`` and ``schema.yaml``, and
each part's Parquet footer; it re-hashes the parts' bytes only when asked.
"""

from __future__ import annotations

import logging
from typing import Any
from uuid import uuid4

import yaml
from pydantic import BaseModel
from suthing import yaml_loader

from graflo.architecture.evolution.aspects.access.plan import ACCESS_ZONES
from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.aggregates import AGGREGATE_COLUMNS, SUPPORT_COLUMNS
from graflo.architecture.tables.contract import KEY
from graflo.architecture.tables.layout import SNAPSHOTS_DIR, TablesLayout
from graflo.architecture.tables.manifest import (
    AggregateTable,
    CatalogEntry,
    SnapshotManifest,
    TableEntry,
)
from graflo.architecture.tables.types import duckdb_type
from graflo.hq.tables import catalog
from graflo.hq.tables.lock import LEASE_SECONDS, Lease
from graflo.hq.tables.read import sql_literal
from graflo.hq.tables.store import TablesStore

logger = logging.getLogger(__name__)


class DropResult(BaseModel):
    """What a drop did: the versions it dropped, and those it kept for a target."""

    dropped: list[str] = []
    kept_for_targets: dict[str, list[str]] = {}
    """Versions ``--keep`` left live because a watermark names them, with their targets."""
    forgotten_targets: list[str] = []
    """Targets whose watermark named a dropped version; their watermarks are deleted."""


def drop_versions(
    store: TablesStore,
    versions: list[str] | None = None,
    *,
    keep: int | None = None,
    forget_targets: bool = False,
) -> DropResult:
    """Drop *versions*, or every version but the newest *keep*, from the catalog.

    No file is deleted; :func:`collect_garbage` deletes the ones no live
    version references. Retention by *keep* leaves a version live while a
    watermark names it; a version named in *versions* that a watermark names
    is refused unless *forget_targets*, which deletes those watermarks.

    Raises:
        ValueError: Neither or both of *versions* and *keep* given; a named
            version is not live, is the head, or a watermark names it.
    """
    if (versions is None) == (keep is None):
        raise ValueError("give the versions to drop, or how many to keep")
    if keep is not None and keep < 1:
        raise ValueError("keep at least one version, the head")
    store.open()
    marks = store.watermarks()
    held: dict[str, list[str]] = {}
    for mark in marks:
        for version in mark.versions:
            held.setdefault(version, []).append(mark.target.target_id())
    result = DropResult()

    def decide(current: CatalogEntry) -> CatalogEntry | None:
        result.kept_for_targets = {}
        if versions is not None:
            named = list(dict.fromkeys(versions))
            missing = [v for v in named if v not in current.versions]
            if missing:
                raise ValueError(
                    f"no live version {', '.join(missing)} in {store.root}"
                )
            if current.head in named:
                raise ValueError(
                    f"version {current.head} is the head of {store.root}; a later "
                    "version must be committed before it is dropped"
                )
            targeted = [v for v in named if v in held]
            if targeted and not forget_targets:
                raise ValueError(
                    "a watermark names "
                    + ", ".join(f"{v} (targets {', '.join(held[v])})" for v in targeted)
                    + "; give forget_targets (--forget-targets) to drop them and "
                    "forget what those targets hold"
                )
            gone = named
        else:
            assert keep is not None
            older = current.versions[:-keep]
            gone = [v for v in older if v not in held]
            result.kept_for_targets = {v: held[v] for v in older if v in held}
        result.dropped = gone
        if not gone:
            return None
        live = [v for v in current.versions if v not in gone]
        return catalog.entry(current, "drop", live, gone)

    catalog.append(store, decide)
    if forget_targets:
        for mark in marks:
            if set(mark.versions) & set(result.dropped):
                store.forget_holds(mark.target)
                result.forgotten_targets.append(mark.target.target_id())
    return result


class GcResult(BaseModel):
    """What a garbage collection deleted, or would delete."""

    deleted: list[str] = []
    live_files: int = 0
    dry_run: bool = False


def collect_garbage(
    store: TablesStore,
    *,
    dry_run: bool = False,
    lease_seconds: float = LEASE_SECONDS,
) -> GcResult:
    """Delete every file under ``snapshots/`` that no live version references.

    The collection takes the store's lease, so no run writes meanwhile, and
    records itself in the catalog before deleting anything: a run that lost
    its lease and checked its files before then is refused at its commit. A
    stopped resumable run whose parts are deleted writes them again when it
    resumes. A dry run takes no lease and deletes nothing.

    Raises:
        StoreLockedError: A run holds the store's lease.
    """
    store.open()
    if dry_run:
        return _sweep(store, store.catalog(), dry_run=True)
    with Lease(store, f"gc-{uuid4().hex[:12]}", lease_seconds=lease_seconds):
        current = catalog.append(
            store,
            lambda current: catalog.entry(current, "gc", list(current.versions), []),
        )
        return _sweep(store, current, dry_run=False)


def _sweep(store: TablesStore, current: CatalogEntry, *, dry_run: bool) -> GcResult:
    live: set[str] = set()
    for snapshot_id in current.versions:
        live.add(TablesLayout.snapshot_file(snapshot_id))
        live.add(TablesLayout.schema_file(snapshot_id))
        live.update(f.path for f in store.read_snapshot(snapshot_id).files())
    doomed = [p for p in store.files.list_files(SNAPSHOTS_DIR) if p not in live]
    if not dry_run:
        for path in doomed:
            store.files.delete(path)
        logger.info("Deleted %d unreferenced files from %s", len(doomed), store.root)
    return GcResult(deleted=doomed, live_files=len(live), dry_run=dry_run)


class Finding(BaseModel):
    """One thing :func:`verify_store` found wrong."""

    where: str
    problem: str

    def __str__(self) -> str:
        return f"{self.where}: {self.problem}"


def verify_store(store: TablesStore, *, digests: bool = False) -> list[Finding]:
    """Check every live version of *store*; what is wrong, empty when nothing is.

    Checked: the catalog's latest entry and the head; each version's
    ``snapshot.yaml`` and ``schema.yaml``; each part's existence, and from its
    Parquet footer its row count and column types; each table's row count;
    that every watermark names a live version. With *digests*, each part's
    bytes are hashed and compared with ``snapshot.yaml``, which reads the
    whole store.
    """
    findings: list[Finding] = []
    try:
        store.open()
        current = store.catalog()
    except (ValueError, FileNotFoundError) as exc:
        return [Finding(where=store.root, problem=str(exc))]
    checked: set[str] = set()
    con = store.connect()
    try:
        for snapshot_id in current.versions:
            try:
                snapshot = store.read_snapshot(snapshot_id)
            except (FileNotFoundError, ValueError) as exc:
                findings.append(Finding(where=snapshot_id, problem=str(exc)))
                continue
            if snapshot.id != snapshot_id:
                findings.append(
                    Finding(
                        where=snapshot_id, problem=f"snapshot.yaml says {snapshot.id}"
                    )
                )
            findings.extend(_check_schema(store, snapshot_id))
            findings.extend(
                _check_tables(store, con, snapshot, checked, digests=digests)
            )
    finally:
        con.close()
    live = set(current.versions)
    for mark in store.watermarks():
        findings += [
            Finding(
                where=f"targets/{mark.target.target_id()}.yaml",
                problem=f"names version {version}, which is not live",
            )
            for version in mark.versions
            if version not in live
        ]
    return findings


def _check_schema(store: TablesStore, snapshot_id: str) -> list[Finding]:
    relative = TablesLayout.schema_file(snapshot_id)
    text = store.files.read_text(relative)
    if text is None:
        return [Finding(where=relative, problem="missing")]
    try:
        Schema.from_dict(yaml.load(text, Loader=yaml_loader))
    except Exception as exc:  # any parse or validation error is the finding
        return [Finding(where=relative, problem=f"does not parse: {exc}")]
    return []


def _check_tables(
    store: TablesStore,
    con: Any,
    snapshot: SnapshotManifest,
    checked: set[str],
    *,
    digests: bool,
) -> list[Finding]:
    findings: list[Finding] = []
    tables: list[tuple[str, TableEntry | AggregateTable, dict[str, str]]] = [
        (
            f"{snapshot.id} vertex table {name}",
            table,
            {c: duckdb_type(t) for c, t in table.columns.items()},
        )
        for name, table in snapshot.vertices.items()
    ] + [
        (
            f"{snapshot.id} edge table {name}",
            table,
            {c: duckdb_type(t) for c, t in table.columns.items()},
        )
        for name, table in snapshot.edges.items()
    ]
    tables += [
        (
            f"{snapshot.id} edge index {name}",
            TableEntry(files=table.by_target, rows=table.rows, columns={}),
            {
                c: duckdb_type(table.columns[c])
                for c in (KEY, *table.target_key, ACCESS_ZONES)
                if c in table.columns
            },
        )
        for name, table in snapshot.edges.items()
        if table.by_target
    ]
    tables += [
        (f"{snapshot.id} aggregate table {name}", table, AGGREGATE_COLUMNS)
        for name, table in snapshot.aggregates.items()
    ]
    tables += [
        (f"{snapshot.id} support table {name}", table, SUPPORT_COLUMNS)
        for name, table in snapshot.supports.items()
    ]
    for where, table, columns in tables:
        if sum(f.rows for f in table.files) != table.rows:
            findings.append(
                Finding(where=where, problem="rows differ from the sum of its parts")
            )
        expected = {name: _normal_type(con, text) for name, text in columns.items()}
        for part in table.files:
            if part.path in checked:
                continue
            checked.add(part.path)
            findings.extend(_check_part(store, con, part, expected, digests=digests))
    return findings


def _check_part(
    store: TablesStore,
    con: Any,
    part: Any,
    expected: dict[str, str],
    *,
    digests: bool,
) -> list[Finding]:
    if not store.files.exists(part.path):
        return [Finding(where=part.path, problem="missing")]
    url = sql_literal(store.url(part.path))
    findings: list[Finding] = []
    try:
        rows = con.execute(
            f"SELECT coalesce(sum(num_rows), 0) FROM parquet_file_metadata({url})"
        ).fetchone()[0]
        found = {
            name: kind
            for name, kind, *_ in con.execute(
                f"DESCRIBE SELECT * FROM read_parquet({url})"
            ).fetchall()
        }
    except Exception as exc:  # an unreadable footer is the finding
        return [Finding(where=part.path, problem=f"unreadable: {exc}")]
    if int(rows) != part.rows:
        findings.append(
            Finding(
                where=part.path,
                problem=f"holds {rows} rows, snapshot.yaml says {part.rows}",
            )
        )
    if found != expected:
        differing = sorted(
            name
            for name in set(found) | set(expected)
            if found.get(name) != expected.get(name)
        )
        findings.append(
            Finding(
                where=part.path,
                problem="columns differ from snapshot.yaml: "
                + ", ".join(
                    f"{n} ({found.get(n, 'absent')} in the file, "
                    f"{expected.get(n, 'absent')} recorded)"
                    for n in differing
                ),
            )
        )
    if digests and store.files.digest(part.path) != part.sha256:
        findings.append(
            Finding(where=part.path, problem="bytes differ from the recorded digest")
        )
    return findings


def _normal_type(con: Any, sql_type: str) -> str:
    """*sql_type* as DuckDB names it when describing a Parquet file."""
    return con.execute(f"DESCRIBE SELECT CAST(NULL AS {sql_type}) AS c").fetchone()[1]


__all__ = [
    "DropResult",
    "Finding",
    "GcResult",
    "collect_garbage",
    "drop_versions",
    "verify_store",
]
