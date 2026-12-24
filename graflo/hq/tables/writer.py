"""Write one version of a graph-tables store: every write path's one pipeline.

A writer plans a version on the store's head (none for a rebuild), takes the
store's lease (:class:`~graflo.hq.tables.lock.Lease`, renewed while the run
works), pins its parent's column types onto the schema, stages what it is
given, and commits: the parent's rows of every touched table are staged as
the earliest rows, the staging is folded by the upsert rules, typed, written as
Parquet and committed by a catalog entry, which refuses the version if the
head moved on. Tables it did not touch are the parent's.

What fills a writer is pluggable: a bulk ingestion's cast, a database export,
or a connection's writes and deletes, staged one call at a time.

A *resumable* writer works in the staging directory it is given and keeps it:
opened again on it after a stop, it resumes the plan kept there and refills
nothing its ledger records as staged. Writes made one call at a time are kept
whole per call, or per :meth:`~VersionWriter.group`: a group the stop cut short
is dropped, so the caller writes it again. A failure releases the lease and
keeps the staging. Any other writer stages in a directory of its own, one per
segment (up to a :meth:`~VersionWriter.checkpoint`, or the end), and drops it
when the segment ends however it ends.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import tempfile
import threading
from collections.abc import Collection, Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal, Protocol, Self
from uuid import uuid4

from graflo.architecture.graph_types import EdgeId, GraphContainer
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.aggregates import Part, Support
from graflo.architecture.tables.contract import NEUTRAL_FLAVOR
from graflo.architecture.tables.manifest import RunScope, SnapshotManifest
from graflo.architecture.tables.version import OtherTablesError, VersionSchema
from graflo.connections.bulk import BulkConfig
from graflo.hq.bulk.database import RunDatabase
from graflo.hq.bulk.encode import RowBuffer
from graflo.hq.bulk.fold import FoldCounts, fold
from graflo.hq.bulk.ledger import Phase
from graflo.hq.bulk.run import fold_staged, open_staging
from graflo.hq.bulk.stage import REJECTS, STAGE, TYPE_FILE, Stager
from graflo.hq.tables.aggregates import (
    AGGREGATES_STAGE,
    SUPPORTS,
    SUPPORTS_STAGE,
    AggregateStaging,
    read_parts,
    read_supports,
)
from graflo.hq.tables.catalog import moved_on
from graflo.hq.tables.emit import (
    PLAN_FILE,
    EmitPlan,
    TypeInference,
    emit_version,
    plan_emit,
    stage_parent,
    written_schema_hash,
)
from graflo.hq.tables.lock import LEASE_SECONDS, Lease
from graflo.hq.tables.store import TablesStore
from graflo.hq.tables.view import (
    VIEW_DIR,
    Delta,
    VersionView,
    dangling_edges,
    merge_layers,
    stage_base,
    take_back_dropped_edges,
    take_dangling,
    touched_keys,
    write_delta,
)
from graflo.hq.write_prepare import WriteContext

logger = logging.getLogger(__name__)

RUNS_DIR = "runs"
#: The first batch a resumable writer has not finished, in its staging directory.
BATCHES_FILE = "batches.json"
#: The file of one batch the writer staged by call: ``seq = (0, 0, batch, 0)``.
_CALL_BATCH_RE = re.compile(r"^r00000-s0000000-b(\d{10})-p\d{5}(?:\.del)?\.jsonl\.zst$")
#: The files of call batch ``n``, by slot.
_CALL_BATCH_GLOB = "r00000-s0000000-b{:010d}-p*.jsonl.zst"

RunKind = Literal["bulk", "export", "upsert"]


class VersionSource(Protocol):
    """What fills a writer: stages its whole content with the writer's stager."""

    def stage_into(self, stager: Stager) -> None:
        """Stage every row of the source; a call starts over from the first."""
        ...


class VersionWriter:
    """Writes one version of *store* from *schema*, a segment at a time.

    Args:
        store: The store; created if it does not exist.
        schema: The schema rows are staged under; the parent's column types
            are pinned onto the fields it leaves untyped.
        authored: The schema as authored, the version's ``schema.yaml``;
            *schema* when not given.
        staging_dir: A resumable writer's staging directory; otherwise where
            its segments stage (by default ``runs/`` under a local root, a
            temporary directory for an ``s3://`` root).
        resumable: Resume the run kept in *staging_dir*, and keep it.
        rebuild: Write a version with no parent.
        kind: The run, as ``snapshot.yaml`` records it.
        scope: What the run covers, unless :meth:`commit` is given one.
        bulk: Fold settings.
        extend: Let *schema* add tables and properties to the parent's; the
            version is then written even when the run stages nothing.
        types_from: The version whose column types the run stages under,
            when it is not the parent (an export of a database that a version
            was loaded into); its tables must be the ones *schema* gives.
        lease_seconds: The term of the run's lease on the store, renewed
            every third of it while the run is open.

    Raises:
        StoreLockedError: Another run holds the store's lease.
        ValueError: The store moved on since a resumed run chose its parent;
            or *schema* gives other tables than the parent's, so the run needs
            *rebuild*, or *extend* where it only adds.
    """

    def __init__(
        self,
        store: TablesStore,
        schema: Schema,
        *,
        authored: Schema | None = None,
        staging_dir: Path | None = None,
        resumable: bool = False,
        rebuild: bool = False,
        kind: RunKind = "upsert",
        scope: RunScope | None = None,
        bulk: BulkConfig | None = None,
        extend: bool = False,
        types_from: str | None = None,
        lease_seconds: float = LEASE_SECONDS,
    ) -> None:
        if resumable and staging_dir is None:
            raise ValueError("a resumable writer needs its staging directory")
        self.store = store.open(create=True)
        self.source_schema = schema
        self.authored = (authored or schema).model_copy(deep=True)
        self.resumable = resumable
        self.kind: RunKind = kind
        self.scope = scope
        self.bulk = bulk or BulkConfig()
        self._extend = extend
        self._types_from = types_from
        if resumable:
            assert staging_dir is not None
            self._base = Path(staging_dir)
        elif staging_dir is not None:
            self._base = Path(staging_dir)
        elif self.store.remote:
            self._base = Path(tempfile.mkdtemp(prefix="graflo-run-"))
        else:
            self._base = Path(self.store.root) / RUNS_DIR
        self._lock = threading.RLock()
        self._view: VersionView | None = None
        self._buffer: RowBuffer | None = None
        self.closed = False
        # One database for every fold and table write of the run, segments too.
        self.database = RunDatabase(
            self._base / f"{uuid4().hex}.duckdb.tmp",
            memory_limit=self.bulk.memory_limit,
            threads=self.bulk.fold_threads,
        )
        try:
            self._open_segment(rebuild=rebuild)
            self.lease = Lease(self.store, self.id, lease_seconds=lease_seconds)
        except BaseException:
            self.database.close()
            raise
        try:
            current = self.store.catalog()
            if moved_on(current, self.id, self.plan.planned_on):
                raise ValueError(
                    f"graph-tables store {self.store.root} moved on since run "
                    f"{self.id} was planned on {self.plan.planned_on} (the head "
                    f"is now {current.head}); start the run again"
                    + (" with a new staging directory" if resumable else "")
                )
            self._pin_schema()
        except BaseException:
            self._close()
            raise

    # -- segments ---------------------------------------------------------------

    def _open_segment(self, *, rebuild: bool) -> None:
        """The staging directory and plan of the next segment, on the latest version."""
        self.staging_dir = self._base if self.resumable else self._base / uuid4().hex
        self.resumed = (self.staging_dir / PLAN_FILE).exists()
        # Writes staged by call record which finished, so a stop keeps them.
        by_call = (self.staging_dir / BATCHES_FILE).exists()
        self.ledger = open_staging(
            self.staging_dir,
            "export" if self.kind == "export" else "tables",
            keep_staged=by_call,
        )
        if not by_call and not self.ledger.has(Phase.STAGED):
            shutil.rmtree(self.staging_dir / AGGREGATES_STAGE, ignore_errors=True)
            shutil.rmtree(self.staging_dir / SUPPORTS_STAGE, ignore_errors=True)
        self.plan = plan_emit(self.staging_dir, self.store, rebuild=rebuild)
        self.id = self.plan.snapshot_id
        self.aggregates = AggregateStaging(self.staging_dir)
        self.supports = AggregateStaging(self.staging_dir, SUPPORTS)
        finished = _finished_batches(self.staging_dir)
        if finished is not None:
            _drop_batches(self.staging_dir, finished)
        self._next_batch = finished or 0
        self._recorded = finished is not None
        self._group_depth = 0
        self._reset_view()

    def _pin_schema(self) -> None:
        self.schema = self._run_schema()
        self.stager = Stager(
            self.schema,
            WriteContext.for_flavor(self.schema, NEUTRAL_FLAVOR),
            self.staging_dir,
            version=True,
        )
        self._layered = True

    def _run_schema(self) -> Schema:
        """The source schema with the column types of the version it stages on pinned."""
        on = self._types_from if self._types_from is not None else self.plan.parent
        if on is None:
            return VersionSchema(self.source_schema).pinned()
        held = self.store.version_schema(on)
        try:
            read = held.read_with(self.source_schema, extend=self._extend)
        except OtherTablesError as exc:
            if self._types_from is not None:
                raise
            raise ValueError(
                f"the schema is not the one parent version {on} was written "
                f"under ({exc}); "
                + (
                    "extend the store to it first (GraphTables.extend, `graflo "
                    "tables extend`), or "
                    if exc.only_adds
                    else ""
                )
                + "give --rebuild to write a version with no parent"
            ) from None
        if self._extend:
            _refuse_unstamped(held.authored, self.source_schema)
        return read.pinned()

    # -- filling ----------------------------------------------------------------

    def fill(self, source: VersionSource) -> None:
        """Stage *source* whole, unless the staging already holds it (a resumed run)."""
        with self._lock:
            self._check_open()
            # A source stages files of its own naming: every later view folds whole.
            self._layered = False
            self._reset_view()
            if self.ledger.has(Phase.STAGED):
                return
            source.stage_into(self.stager)
            self.ledger.mark(Phase.STAGED)

    def _seq(self) -> tuple[int, int, int, int]:
        batch = self._next_batch
        if self.resumable and not self._recorded:
            # Before the first file: a stop that cuts it short leaves a record to drop it by.
            _write_finished(self.staging_dir, batch)
            self._recorded = True
        self._next_batch += 1
        return (0, 0, batch, 0)

    def _settle(self) -> None:
        """Record every batch staged so far as finished, outside a group."""
        if self._group_depth == 0 and self.resumable:
            _write_finished(self.staging_dir, self._next_batch)

    @contextmanager
    def group(self) -> Generator[None]:
        """Stage the writes made inside as one: kept whole, or dropped whole.

        A group that raises drops what it staged; one a stop cuts short is
        dropped when a resumable writer opens again. Groups nest; the
        outermost decides. The outermost holds its rows and writes them as one
        file per table and kind, at its end or before a read of the staging.
        """
        with self._lock:
            self._check_open()
            first = self._next_batch
            self._group_depth += 1
            if self._group_depth == 1:
                self._hold()
            try:
                yield
            except BaseException:
                self._group_depth -= 1
                if self._group_depth == 0:
                    self._release_buffer(write=False)
                    _drop_batches(self.staging_dir, first)
                    self._next_batch = first
                    self.aggregates.forget()
                    self.supports.forget()
                    if (
                        self._viewed_through is not None
                        and first < self._viewed_through
                    ):
                        self._reset_view()  # the layers hold batches just dropped
                    self._view = None
                raise
            self._group_depth -= 1
            if self._group_depth == 0:
                self._release_buffer(write=True)
            self._settle()

    def _hold(self) -> None:
        """Hold the rows staged from now on in one buffer, the books read first."""
        self.aggregates.load()
        self.supports.load()
        self._buffer = RowBuffer()
        for staging in (self.stager, self.aggregates, self.supports):
            staging.buffer = self._buffer

    def _release_buffer(self, *, write: bool) -> None:
        buffer, self._buffer = self._buffer, None
        for staging in (self.stager, self.aggregates, self.supports):
            staging.buffer = None
        if buffer is not None:
            if write:
                buffer.flush()
            else:
                buffer.clear()

    @contextmanager
    def _unbuffered(self) -> Generator[None]:
        """Write the rows a group holds, then stage straight to files: a fold reads them."""
        buffer = self._buffer
        if buffer is None:
            yield
            return
        buffer.flush()
        for staging in (self.stager, self.aggregates, self.supports):
            staging.buffer = None
        try:
            yield
        finally:
            for staging in (self.stager, self.aggregates, self.supports):
                staging.buffer = buffer

    def stage(
        self,
        gc: GraphContainer,
        *,
        unioned: Mapping[str | EdgeId, Collection[str]] | None = None,
    ) -> None:
        """Stage the vertices and edges of *gc*, as they are stored.

        *unioned* names, per vertex type or edge id, the ``merge: union``
        fields this write joins to what is stored; the type's other union
        fields replace it, as an upsert's ``union_properties`` says. Without it,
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
            self._settle()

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
            self._settle()

    def delete_edges(
        self, edge_id: EdgeId, pairs: list[tuple[dict[str, Any], dict[str, Any]]]
    ) -> None:
        """Stage deleting every edge *edge_id* between each ``(source, target)`` pair."""
        with self._lock:
            self._check_open()
            edge = self._edge(edge_id)
            self.stager.stage_edge_deletes(edge, edge_id, pairs, self._seq())
            self._view = None
            self._settle()

    def delete_edge_rows(self, edge_id: EdgeId, triples: list[Any]) -> None:
        """Stage deleting the edges *triples* (``source, target, properties``) are."""
        with self._lock:
            self._check_open()
            edge = self._edge(edge_id)
            self.stager.stage_edge_key_deletes(edge, edge_id, triples, self._seq())
            self._view = None
            self._settle()

    def delete_vertex_keys(self, name: str, keys: Collection[str]) -> None:
        """Stage deleting the vertices of *name* at the typed *keys*, with their edges."""
        if not keys:
            return
        with self._lock:
            self._check_open()
            self.stager.stage_vertex_key_deletes(name, keys, self._seq())
            self._view = None
            self._settle()

    def delete_edge_keys(self, edge_id: EdgeId, keys: Collection[str]) -> None:
        """Stage deleting the edges of *edge_id* at the *keys* :meth:`edge_key` gives."""
        if not keys:
            return
        with self._lock:
            self._check_open()
            self.stager.stage_edge_keys_deletes(
                self._edge(edge_id), edge_id, keys, self._seq()
            )
            self._view = None
            self._settle()

    def vertex_key(self, name: str, doc: Mapping[str, Any]) -> str:
        """The ``_key`` a vertex of *name* staged from *doc* takes."""
        return self.stager.vertex_key(name, doc)

    def edge_key(self, edge_id: EdgeId, row: Sequence[Any]) -> str:
        """The ``_key`` an edge of *edge_id* staged from *row* takes."""
        return self.stager.edge_key(self._edge(edge_id), row)

    def stage_parts(self, root: str, parts: Iterable[Part]) -> None:
        """Stage *parts* of the root type *root*, each replacing the part it addresses."""
        with self._lock:
            self._check_open()
            self.aggregates.stage(root, parts, self._seq())
            self._settle()

    def delete_parts(self, root: str, addresses: Iterable[tuple[str, str]]) -> None:
        """Stage deleting the parts of *root* at *addresses*, each ``(root key, writer)``."""
        with self._lock:
            self._check_open()
            self.aggregates.delete(root, addresses, self._seq())
            self._settle()

    def stage_supports(self, table: str, supports: Iterable[Support]) -> None:
        """Stage *supports* of the support table *table*, each replacing the one it addresses."""
        with self._lock:
            self._check_open()
            self.supports.stage(table, supports, self._seq())
            self._settle()

    def delete_supports(
        self, table: str, addresses: Iterable[tuple[str, str, str, str]]
    ) -> None:
        """Stage deleting the supports of *table* at *addresses* (key, writer, root, root key)."""
        with self._lock:
            self._check_open()
            self.supports.delete(table, addresses, self._seq())
            self._settle()

    def read_supports(self, table: str) -> list[Support]:
        """Every support of *table*: the parent's, with the run's over them."""
        with self._lock:
            self._check_open()
            found: dict[tuple[str, ...], Support] = {}
            if self.plan.parent is not None:
                held = self.store.snapshot(self.plan.parent).supports.get(table)
                con = self.store.connect()
                try:
                    for support in read_supports(con, self.store, held):
                        found[support.address] = support
                finally:
                    con.close()
            for address, support in self.supports.overlay(table).items():
                if support is None:
                    found.pop(address, None)
                else:
                    found[address] = support
            return list(found.values())

    def parts(self, root: str, keys: Collection[str]) -> dict[tuple[str, str], Part]:
        """The parts of *root* for the root keys *keys*: the parent's, with the run's over them.

        Keyed by ``(root key, writer)``. A lookup reads only the row groups of
        the parent's aggregate table that hold *keys*.
        """
        with self._lock:
            self._check_open()
            wanted = set(keys)
            found: dict[tuple[str, str], Part] = {}
            if self.plan.parent is not None:
                table = self.store.snapshot(self.plan.parent).aggregates.get(root)
                con = self.store.connect()
                try:
                    for part in read_parts(con, self.store, table, wanted):
                        found[part.address] = part
                finally:
                    con.close()
            for address, part in self.aggregates.at(root, wanted):
                if part is None:
                    found.pop((address[0], address[1]), None)
                else:
                    found[address[0], address[1]] = part
            return found

    def _edge(self, edge_id: EdgeId) -> Any:
        edge = self.schema.core_schema.edge_config.declared(edge_id)
        if edge is None:
            raise ValueError(f"edge {edge_id} is not declared by the run's schema")
        return edge

    # -- reads ------------------------------------------------------------------

    def view(self) -> VersionView:
        """The parent version with the run's writes over it.

        The batches staged since the previous view are folded over it, at the
        keys they touch (:func:`~graflo.hq.tables.view.touched_keys`), into a
        new layer (:func:`~graflo.hq.tables.view.stage_base`), so a read after
        a write costs what was staged since the last read. The first view
        folds every staged batch with the parent rows they touch; the commit
        still folds whole tables.

        Raises:
            ValueError: A staged row does not fit the tables, as the commit
                would refuse it.
        """
        with self._lock:
            self._check_open()
            if self._view is None:
                self._view = self._fold_view()
            return self._view

    def _reset_view(self) -> None:
        """Forget the view's layers: the next view folds every staged batch."""
        self._view = None
        self._layers: list[Delta] = []
        self._inference: TypeInference | None = None
        self._typed: Schema | None = None
        self._viewed_through: int | None = None
        self._layer_seq = 0
        # Folded edges the view leaves out for a missing endpoint, by edge and key.
        self._dangling: dict[EdgeId, dict[str, dict[str, Any]]] = {}
        #: Rows the last view folded: the batches staged since the view before it, and their base.
        self.view_fold_rows = 0

    def _fold_view(self) -> VersionView:
        with self._unbuffered():
            try:
                if self._viewed_through is None:
                    return self._full_view()
                return self._layer_view()
            except BaseException:
                self._reset_view()
                raise

    def _full_view(self) -> VersionView:
        """Fold every staged batch with the parent rows they touch, as the view's one layer."""
        shutil.rmtree(self.staging_dir / VIEW_DIR, ignore_errors=True)
        self._layer_seq = 0
        touched, deleted = touched_keys(self.staging_dir)
        stage_parent(self.stager, self.store, self.plan, self.staging_dir, touched)
        counts = fold(self.staging_dir, self.database)
        inference = TypeInference(self.schema)
        inference.add_folded(self.staging_dir, counts)
        _, typed = inference.pinned(self.schema)
        layer = write_delta(
            self.store,
            typed,
            self.staging_dir,
            counts,
            deleted,
            into=self._layer_dir(),
            inference=inference,
        )
        self._layers = [layer]
        self._inference = inference
        self._typed = typed
        self._dangling = dangling_edges(self.staging_dir, counts)
        # A layer finds its base by the keys its rows were staged under.
        layered = self._layered and not inference.keys_hold_timestamps()
        self._viewed_through = self._next_batch if layered else None
        self.view_fold_rows = sum(run.staged for run in counts.runs)
        return VersionView(self.store, self.plan.parent, typed, self._layers)

    def _layer_view(self) -> VersionView:
        """Fold the batches staged since the last view over it, as a new layer."""
        assert self._inference is not None and self._typed is not None
        previous = VersionView(self.store, self.plan.parent, self._typed, self._layers)
        new = self._batches_since(self._viewed_through or 0)
        self._viewed_through = self._next_batch
        if not new:
            self.view_fold_rows = 0
            return previous
        stage_dir = self.staging_dir / VIEW_DIR / "stage"
        shutil.rmtree(stage_dir, ignore_errors=True)
        for path in new:
            slot_dir = stage_dir / STAGE / path.parent.name
            if not slot_dir.is_dir():
                slot_dir.mkdir(parents=True)
                shutil.copyfile(path.parent / TYPE_FILE, slot_dir / TYPE_FILE)
            _link(path, slot_dir / path.name)
        touched, deleted = touched_keys(stage_dir)
        stager = Stager(self.schema, self.stager.ctx, stage_dir, version=True)
        inference = self._inference
        take_back_dropped_edges(previous, touched, deleted, inference)
        dangling = take_dangling(self._dangling, touched, deleted)
        stage_base(stager, previous, touched, inference, dangling)
        counts = fold(stage_dir, self.database)
        for edge_id, rows in dangling_edges(stage_dir, counts).items():
            self._dangling.setdefault(edge_id, {}).update(rows)
        inference.add_folded(stage_dir, counts)
        _, typed = inference.pinned(self.schema)
        if inference.keys_hold_timestamps():
            # Keys staged and stored may now differ: fold whole from here on.
            shutil.rmtree(stage_dir, ignore_errors=True)
            self._reset_view()
            return self._full_view()
        layer = write_delta(
            self.store,
            typed,
            stage_dir,
            counts,
            deleted,
            into=self._layer_dir(),
            inference=inference,
        )
        shutil.rmtree(stage_dir, ignore_errors=True)
        self._layers.append(layer)
        self._merge_layers(typed)
        self._typed = typed
        self.view_fold_rows = sum(run.staged for run in counts.runs)
        return VersionView(self.store, self.plan.parent, typed, self._layers)

    def _merge_layers(self, typed: Schema) -> None:
        """Merge the top two layers while the upper is at least as large: the stack stays logarithmic."""
        layers = self._layers
        while len(layers) >= 2 and layers[-1].rows >= layers[-2].rows:
            newer = layers.pop()
            older = layers.pop()
            layers.append(
                merge_layers(self.store, typed, older, newer, self._layer_dir())
            )
            for done in (older, newer):
                if done.root is not None:
                    shutil.rmtree(done.root, ignore_errors=True)

    def _layer_dir(self) -> Path:
        path = self.staging_dir / VIEW_DIR / f"L{self._layer_seq}"
        self._layer_seq += 1
        return path

    def _batches_since(self, first: int) -> list[Path]:
        """The files of the batches staged by call from *first* on."""
        root = self.staging_dir / STAGE
        if not root.is_dir():
            return []
        slots = sorted(p for p in root.iterdir() if p.is_dir())
        return [
            path
            for batch in range(first, self._next_batch)
            for slot in slots
            for path in sorted(slot.glob(_CALL_BATCH_GLOB.format(batch)))
        ]

    # -- versions ---------------------------------------------------------------

    def fold(self) -> FoldCounts:
        """Stage the parent's rows of the touched tables, then fold; kept by the ledger.

        :meth:`commit` folds no more.
        """
        with self._lock:
            self._check_open()
            with self._unbuffered():
                if not self.ledger.has(Phase.FOLDED):
                    stage_parent(self.stager, self.store, self.plan, self.staging_dir)
                return fold_staged(
                    self.staging_dir, self.ledger, self.database, dense_ids=False
                )

    def _write_version(self, scope: RunScope | None) -> SnapshotManifest:
        manifest = emit_version(
            self.authored,
            self.staging_dir,
            self.ledger,
            self.store,
            self.plan,
            self.fold(),
            scope or self.scope or RunScope(),
            self.schema,
            self.database,
            kind=self.kind,
        )
        logger.info(
            "Wrote graph-tables version %s (parent %s) to %s",
            manifest.id,
            manifest.parent,
            self.store.root,
        )
        return manifest

    def _unchanged(self) -> SnapshotManifest | None:
        """The parent version, when the run staged nothing over it; else ``None``."""
        if self.plan.parent is None or self.ledger.has(Phase.STAGED):
            return None
        parent = self.store.snapshot(self.plan.parent)
        if self._extend and parent.schema_hash != written_schema_hash(self.authored):
            return None
        staged = (STAGE, AGGREGATES_STAGE, SUPPORTS_STAGE)
        if any(any((self.staging_dir / d).glob("*/*.jsonl.zst")) for d in staged):
            return None
        return parent

    def checkpoint(self, scope: RunScope | None = None) -> SnapshotManifest:
        """Commit what the run staged so far and go on, on the version committed.

        With nothing staged since the last version, that version is returned.

        The lease passes to the run's next segment with no gap, so no other run
        writes in between. A checkpoint that fails ends the run.

        Raises:
            ValueError: The writer is resumable: its one staging directory
                holds one version.
        """
        with self._lock:
            self._check_open()
            if self.resumable:
                raise ValueError(
                    "a resumable run writes one version; it has no checkpoint"
                )
            unchanged = self._unchanged()
            if unchanged is not None:
                return unchanged
            committed = self.id
            try:
                manifest = self._write_version(scope)
                shutil.rmtree(self.staging_dir, ignore_errors=True)
                self._open_segment(rebuild=False)
                self.lease.transfer(self.id)
                self._pin_schema()
            except BaseException:
                self._close(also=committed)
                raise
            self._view = None
            return manifest

    def commit(self, scope: RunScope | None = None) -> SnapshotManifest:
        """Write the run's version and end the run; a resumed run already committed returns its version.

        A run that staged nothing over its parent writes no version and
        returns the parent. The run ends whether or not the version is written.
        """
        with self._lock:
            self._check_open()
            try:
                return self._unchanged() or self._write_version(scope)
            finally:
                self._close()

    def abort(self) -> None:
        """End the run with nothing committed."""
        with self._lock:
            if not self.closed:
                self._close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.abort()

    def _close(self, *, also: str | None = None) -> None:
        """Release the lease, held under the run's id or *also*; drop a segment's staging."""
        self.closed = True
        self._view = None
        self.database.close()
        self.lease.release(*([also] if also else []))
        if not self.resumable:
            shutil.rmtree(self.staging_dir, ignore_errors=True)

    def _check_open(self) -> None:
        if self.closed:
            raise RuntimeError(f"graph-tables run {self.id} has ended")


def _refuse_unstamped(held: Schema, schema: Schema) -> None:
    """Refuse a reserved property *schema* adds to a type or edge *held* declares.

    A reserved property is stamped by the run that writes a row; the rows
    held would carry none.
    """

    def reserved(core: CoreSchema) -> dict[str, set[str]]:
        elements = [
            *((v.name, v) for v in core.vertex_config.vertices),
            *((str(e.edge_id), e) for e in core.edge_config.values()),
        ]
        return {
            name: {f.name for f in element.properties if f.reserved}
            for name, element in elements
        }

    before = reserved(held.core_schema)
    added = [
        f"{name}.{field}"
        for name, fields in reserved(schema.core_schema).items()
        if name in before
        for field in sorted(fields - before[name])
    ]
    if added:
        raise ValueError(
            f"the schema adds reserved properties to types the store holds "
            f"({', '.join(added)}), which the rows held were not stamped with; "
            "write the graph again with a rebuild"
        )


def discard_moved_on(store: TablesStore, staging_dir: Path) -> bool:
    """Empty *staging_dir* if the run it holds can no longer commit; whether it did.

    A run planned on a head the store has since left would be refused at its
    commit, so a resumable run starts over instead of staging on.
    """
    path = Path(staging_dir) / PLAN_FILE
    if not path.exists():
        return False
    plan = EmitPlan.model_validate_json(path.read_text())
    try:
        current = store.open().catalog()
    except FileNotFoundError:
        current = None
    if current is not None and not moved_on(current, plan.snapshot_id, plan.planned_on):
        return False
    logger.warning(
        "Graph-tables store %s moved on since run %s was planned on %s; starting it over",
        store.root,
        plan.snapshot_id,
        plan.planned_on,
    )
    shutil.rmtree(staging_dir)
    return True


def _link(source: Path, target: Path) -> None:
    """*target* as a hard link to *source*, or a copy where links fail."""
    try:
        os.link(source, target)
    except OSError:
        shutil.copyfile(source, target)


def _finished_batches(staging_dir: Path) -> int | None:
    """The first batch staged by call that a stop may have cut short; ``None`` when none was staged."""
    path = Path(staging_dir) / BATCHES_FILE
    if not path.exists():
        return None
    return int(json.loads(path.read_text())["finished"])


def _write_finished(staging_dir: Path, finished: int) -> None:
    path = Path(staging_dir) / BATCHES_FILE
    tmp = path.with_name(BATCHES_FILE + ".tmp")
    tmp.write_text(json.dumps({"finished": finished}))
    tmp.replace(path)


def _drop_batches(staging_dir: Path, first: int) -> None:
    """Delete the files of every batch staged by call from *first* on."""
    root = Path(staging_dir)
    for base in (
        root / STAGE,
        root / REJECTS / STAGE,
        root / AGGREGATES_STAGE,
        root / SUPPORTS_STAGE,
    ):
        if not base.is_dir():
            continue
        for path in base.glob("*/*.jsonl.zst"):
            match = _CALL_BATCH_RE.fullmatch(path.name)
            if match is not None and int(match.group(1)) >= first:
                path.unlink()


__all__ = ["RUNS_DIR", "RunKind", "VersionSource", "VersionWriter", "discard_moved_on"]
