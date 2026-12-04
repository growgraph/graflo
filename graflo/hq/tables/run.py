"""A run that writes one version of a graph-tables store through upserts and deletes.

Writes are staged as a bulk run stages them, a batch at a time; deletes are
staged too (:meth:`~graflo.hq.bulk.stage.Stager.stage_vertex_deletes`). The run
commits one version: the parent's rows of every table it touched, then its own,
folded by the upsert rules, with what its deletes cover left out. Tables it did
not touch are the parent's.

A run holds the store's lock from start to commit or abort, so its parent is
the version it read (:mod:`graflo.hq.tables.lock`). Reads during the run see
the latest version with the run's staged rows folded over it (:class:`TablesView`).
"""

from __future__ import annotations

import itertools
import logging
import shutil
import tempfile
import threading
from collections.abc import Collection, Iterator, Mapping
from pathlib import Path
from typing import Any
from uuid import uuid4

from graflo.architecture.graph_types import EdgeId, GraphContainer
from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.contract import NEUTRAL_FLAVOR
from graflo.architecture.tables.layout import edge_table_name, vertex_table_name
from graflo.architecture.tables.manifest import RunScope, SnapshotManifest
from graflo.hq.bulk.encode import read_rows
from graflo.hq.bulk.fold import FoldCounts, fold, folded_path
from graflo.hq.bulk.run import fold_staged, open_staging
from graflo.hq.bulk.stage import Stager
from graflo.hq.tables.emit import emit_version, plan_emit, stage_parent, version_schema
from graflo.hq.tables.lock import acquire, release, transfer
from graflo.hq.tables.read import endpoints, read_table, row_fields
from graflo.hq.tables.store import TablesStore
from graflo.hq.write_prepare import WriteContext

logger = logging.getLogger(__name__)

RUNS_DIR = "runs"


class TablesView:
    """A graph as a run reads it: a version, with folded rows over some of its tables.

    *folded* maps vertex names and edge ids to the folded files that replace
    the version's table for them; the rest are read from the version.
    """

    def __init__(
        self,
        store: TablesStore,
        snapshot_id: str | None,
        schema: Schema | None,
        folded: Mapping[str | EdgeId, Path] | None = None,
    ) -> None:
        self.store = store
        self.snapshot = store.snapshot(snapshot_id) if snapshot_id else None
        self.schema = schema
        self.folded = dict(folded or {})

    def vertex_records(self, name: str) -> Iterator[dict[str, Any]]:
        """The documents of vertex type *name*."""
        path = self.folded.get(name)
        if path is not None:
            if path.exists():
                for row in read_rows(path):
                    yield row["doc"]
            return
        if self.snapshot is None:
            return
        table = self.snapshot.vertices.get(vertex_table_name(name))
        if table is None or not table.files:
            return
        con = self.store.connect()
        try:
            for row in read_table(con, self.store, table.files, table.columns):
                yield row_fields(row)
        finally:
            con.close()

    def edge_records(self, edge_id: EdgeId) -> Iterator[list[dict[str, Any]]]:
        """The edges of *edge_id* as ``[source, target, properties]``."""
        path = self.folded.get(edge_id)
        if path is not None:
            if path.exists():
                for row in read_rows(path):
                    yield [row["source"], row["target"], row["doc"]]
            return
        if self.snapshot is None:
            return
        table = self.snapshot.edges.get(edge_table_name(edge_id))
        if table is None or not table.files:
            return
        con = self.store.connect()
        try:
            for row in read_table(con, self.store, table.files, table.columns):
                source, target = endpoints(row)
                yield [source, target, row_fields(row)]
        finally:
            con.close()

    def edge_ids(self) -> list[EdgeId]:
        """Every concrete edge the view holds rows of."""
        found: set[EdgeId] = {k for k in self.folded if isinstance(k, tuple)}
        if self.snapshot is not None:
            found |= {
                (e.source, e.target, e.relation) for e in self.snapshot.edges.values()
            }
        return sorted(found, key=lambda e: (e[0], e[1], e[2] or ""))


class TablesRun:
    """One run writing versions of *store* under *schema*: one per commit or checkpoint.

    Each segment of the run (up to a :meth:`checkpoint`, or the end) stages in
    its own directory under *staging_dir*: by default ``runs/`` under a local
    root, and a temporary directory for an ``s3://`` root. Thread-safe: batches
    may be staged and read from several threads.

    Raises:
        StoreLockedError: Another run holds the store's lock.
        ValueError: The schema is not the one the latest version was written
            under and *rebuild* is off.
    """

    def __init__(
        self,
        store: TablesStore,
        schema: Schema,
        *,
        rebuild: bool = False,
        staging_dir: Path | None = None,
        scope: RunScope | None = None,
    ) -> None:
        self.store = store.open()
        self.scope = scope
        if staging_dir is not None:
            self._base = Path(staging_dir)
        elif store.remote:
            self._base = Path(tempfile.mkdtemp(prefix="graflo-run-"))
        else:
            self._base = Path(store.root) / RUNS_DIR
        self.authored = schema.model_copy(deep=True)
        self._lock = threading.RLock()
        self._view: TablesView | None = None
        self.closed = False
        self._open_segment(rebuild=rebuild)
        acquire(self.store, self.id)
        try:
            latest = self.store.latest()
            if not rebuild and latest != self.plan.parent:
                raise ValueError(
                    f"graph-tables store {self.store.root} moved on since run "
                    f"{self.id} chose its parent {self.plan.parent} (the latest "
                    f"version is now {latest})"
                )
            self._pin_schema()
        except BaseException:
            release(self.store, self.id)
            shutil.rmtree(self.staging_dir, ignore_errors=True)
            raise

    def _open_segment(self, *, rebuild: bool) -> None:
        """A new staging directory and plan, on the latest version (none: *rebuild*)."""
        self.staging_dir = self._base / uuid4().hex
        self.ledger = open_staging(self.staging_dir, "tables")
        self.plan = plan_emit(self.staging_dir, self.store, rebuild=rebuild)
        self.id = self.plan.snapshot_id
        self._batches = itertools.count()

    def _pin_schema(self) -> None:
        self.schema = version_schema(self.authored, self.store, self.plan)
        self.stager = Stager(
            self.schema,
            WriteContext.for_flavor(self.schema, NEUTRAL_FLAVOR),
            self.staging_dir,
            version=True,
        )

    # -- writes -------------------------------------------------------------

    def _seq(self) -> tuple[int, int, int, int]:
        return (0, 0, next(self._batches), 0)

    def stage(
        self,
        gc: GraphContainer,
        *,
        unioned: Mapping[str | EdgeId, Collection[str]] | None = None,
    ) -> None:
        """Stage the vertices and edges of *gc*, as they are stored.

        *unioned* names, per vertex type or edge id, the ``merge: union``
        fields this write joins to what is stored; the type's other union
        fields replace it, as an upsert's ``union_fields`` says. Without it,
        every union field joins.
        """
        with self._lock:
            self._check_open()
            replace = (
                None
                if unioned is None
                else {
                    name: [f for f in self._union_of(name) if f not in fields]
                    for name, fields in unioned.items()
                }
            )
            self.stager.stage(gc, self._seq(), copy_reserved=True, replace=replace)
            self._view = None

    def _union_of(self, name: str | EdgeId) -> list[str]:
        """The ``merge: union`` fields of a vertex type or an edge id."""
        if isinstance(name, tuple):
            return self.stager.edge_run(self._edge(name), name).union
        return self.stager.vertex_run(name).union

    def delete_vertices(self, name: str, key_docs: list[dict[str, Any]]) -> None:
        """Stage deleting the vertices of *name* that *key_docs* identify, with their edges."""
        with self._lock:
            self._check_open()
            self.stager.stage_vertex_deletes(name, key_docs, self._seq())
            self._view = None

    def delete_edges(
        self, edge_id: EdgeId, pairs: list[tuple[dict[str, Any], dict[str, Any]]]
    ) -> None:
        """Stage deleting every edge *edge_id* between each ``(source, target)`` pair."""
        with self._lock:
            self._check_open()
            edge = self._edge(edge_id)
            self.stager.stage_edge_deletes(edge, edge_id, pairs, self._seq())
            self._view = None

    def delete_edge_rows(self, edge_id: EdgeId, triples: list[Any]) -> None:
        """Stage deleting the edges *triples* (``source, target, properties``) are."""
        with self._lock:
            self._check_open()
            edge = self._edge(edge_id)
            self.stager.stage_edge_key_deletes(edge, edge_id, triples, self._seq())
            self._view = None

    def _edge(self, edge_id: EdgeId) -> Any:
        edge = self.schema.core_schema.edge_config.declared(edge_id)
        if edge is None:
            raise ValueError(f"edge {edge_id} is not declared by the run's schema")
        return edge

    # -- reads --------------------------------------------------------------

    def view(self) -> TablesView:
        """The latest version with the run's staged rows folded over it."""
        with self._lock:
            self._check_open()
            if self._view is None:
                self._view = self._fold_view()
            return self._view

    def _fold_view(self) -> TablesView:
        stage_parent(self.stager, self.store, self.plan, self.staging_dir)
        counts = fold(self.staging_dir)
        folded: dict[str | EdgeId, Path] = {}
        for run in counts.runs:
            if run.type.kind == "vertex" and run.type.name is not None:
                folded[str(run.type.name)] = folded_path(self.staging_dir, run.slot)
            elif run.type.edge_id is not None:
                folded[tuple(run.type.edge_id)] = folded_path(
                    self.staging_dir, run.slot
                )
        return TablesView(self.store, self.plan.parent, self.schema, folded)

    # -- versions -------------------------------------------------------------

    def _write_version(self, scope: RunScope | None) -> SnapshotManifest:
        stage_parent(self.stager, self.store, self.plan, self.staging_dir)
        counts: FoldCounts = fold_staged(
            self.staging_dir, self.ledger, _bulk_config(), dense_ids=False
        )
        manifest = emit_version(
            self.authored,
            self.staging_dir,
            self.ledger,
            self.store,
            self.plan,
            counts,
            scope or self.scope or RunScope(),
            self.schema,
            kind="upsert",
        )
        logger.info(
            "Wrote graph-tables version %s (parent %s) to %s",
            manifest.id,
            manifest.parent,
            self.store.root,
        )
        return manifest

    def checkpoint(self, scope: RunScope | None = None) -> SnapshotManifest:
        """Commit what the run staged so far and go on, on the version committed.

        The lock passes to the run's next segment with no gap, so no other run
        writes in between.
        """
        with self._lock:
            self._check_open()
            manifest = self._write_version(scope)
            committed = self.id
            shutil.rmtree(self.staging_dir, ignore_errors=True)
            self._open_segment(rebuild=False)
            transfer(self.store, committed, self.id)
            self._pin_schema()
            self._view = None
            return manifest

    def commit(self, scope: RunScope | None = None) -> SnapshotManifest:
        """Write the run's version, release the lock and drop the staging directory."""
        with self._lock:
            self._check_open()
            manifest = self._write_version(scope)
            self._close()
            return manifest

    def abort(self) -> None:
        """Drop what the run staged and release the lock; nothing is committed."""
        with self._lock:
            if not self.closed:
                self._close()

    def _close(self) -> None:
        self.closed = True
        self._view = None
        release(self.store, self.id)
        shutil.rmtree(self.staging_dir, ignore_errors=True)

    def _check_open(self) -> None:
        if self.closed:
            raise RuntimeError(f"graph-tables run {self.id} has ended")


def _bulk_config() -> Any:
    from graflo.connections.bulk import BulkConfig

    return BulkConfig()


__all__ = ["RUNS_DIR", "TablesRun", "TablesView"]
