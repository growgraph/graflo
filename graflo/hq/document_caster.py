"""Stateless document-to-graph casting (no I/O)."""

from __future__ import annotations

import asyncio
import json
import logging
import multiprocessing
import threading
import traceback
from collections import OrderedDict
from collections.abc import Hashable, Iterable, Sequence
from concurrent.futures import ProcessPoolExecutor
from typing import TYPE_CHECKING, Any, Literal

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.graph_types import (
    GraphContainer,
    ResourceCastResult,
    TransformCastFailure,
)
from graflo.architecture.graph_types.part import PartWrite
from graflo.architecture.pipeline.runtime.resource import (
    ResourceRuntime,
    resolve_effective_vertex_names,
)
from graflo.architecture.pipeline.runtime.tombstone import (
    Tombstone,
    TombstoneCast,
)
from graflo.architecture.schema.derive import derive_properties
from graflo.architecture.schema.vertex import VertexConfig
from graflo.hq.cast_pool import (
    CastSpec,
    WorkerCastError,
    cast_chunk,
    default_worker_count,
    init_worker,
)
from graflo.hq.ingestion_parameters import (
    CastBatchResult,
    DocCastFailure,
    IngestionParams,
)

if TYPE_CHECKING:
    from graflo.hq.bulk.stage import Stager

logger = logging.getLogger(__name__)

_DOC_CAST_ERROR_TRACEBACK_MAX_CHARS = 16_384

# Cast pools are built lazily, mid-run, on the event-loop thread -- while
# `asyncio.to_thread` workers are concurrently casting and writing. Under the
# platform default on Linux (`fork`) a child inherits a snapshot of every lock
# held at that instant, permanently locked: `_VERTEX_ACTOR_CREATE_LOCK` in the
# vertex-router actor, or any `logging` handler lock. The child then deadlocks on
# its first log call inside `init_worker`, and the parent blocks forever in the
# `asyncio.gather` over the executor futures -- and again in `close()`.
#
# `spawn` starts each worker from a clean interpreter, so no lock crosses the
# boundary. Nothing else is needed to support it: `init_worker`/`cast_chunk` are
# module-level in `cast_pool`, `CastSpec` is a frozen model of plain dicts (and
# `initargs` was already pickled under fork), and `_build_runtime` re-imports
# what it needs child-side. The extra cost is one graflo import per worker, which
# is exactly what the `_MAX_LIVE_POOLS` cache below exists to amortize.
_MP_CONTEXT = multiprocessing.get_context("spawn")


def filter_graph_container_by_vertices_inplace(
    gc: GraphContainer, *, allowed_vertex_names: set[str] | None
) -> None:
    """Restrict persistence to a subset of vertex types (in-place)."""
    if allowed_vertex_names is None:
        return
    gc.vertices = {
        vcol: items
        for vcol, items in gc.vertices.items()
        if vcol in allowed_vertex_names
    }
    gc.attached = {
        vcol: items
        for vcol, items in gc.attached.items()
        if vcol in allowed_vertex_names
    }
    gc.edges = {
        (vfrom, vto, rel): items
        for (vfrom, vto, rel), items in gc.edges.items()
        if vfrom in allowed_vertex_names and vto in allowed_vertex_names
    }


def _identity_value_is_empty(value: Any) -> bool:
    return value is None or value == ""


def _vertex_doc_has_empty_identity(
    doc: dict[str, Any], identity_properties: list[str]
) -> bool:
    if not identity_properties:
        return False
    return all(
        _identity_value_is_empty(doc.get(field)) for field in identity_properties
    )


def filter_graph_container_drop_empty_identity_inplace(
    gc: GraphContainer,
    *,
    vertex_config: VertexConfig,
    edge_derivation: Any | None = None,
) -> None:
    """Remove vertex docs and edge tuples with no usable schema identity.

    An endpoint declared by a secondary identity is judged on *that* field-set:
    it carries no primary key by construction, so checking the primary identity
    would discard exactly the edges this resolution path exists to write. An
    attached document (a ``find`` step) is judged on the fields it is found by,
    for the same reason.

    Whatever is removed is logged: a keyless document usually means a
    resource references the vertex rather than owning it, and dropping its
    records without a word hides exactly that.
    """
    # An assigned key may still be minted by the writer; a blank one the cast
    # has already derived, so a blank document without it is checked too.
    skip_minted = set(vertex_config.assigned_vertices)
    vertex_set = vertex_config.vertex_set

    for vcol, docs in list(gc.vertices.items()):
        if vcol in skip_minted or vcol not in vertex_set:
            continue
        id_fields = vertex_config.identity_properties(vcol)
        vertex = vertex_config[vcol]
        if vertex.derived_properties and set(id_fields) & {
            f.name for f in vertex.derived_properties
        }:
            # A key on a derived property exists only once it is derived; the
            # writer derives again, which changes nothing (derive_properties is
            # idempotent).
            for doc in docs:
                derive_properties(vertex, doc)
        kept_docs = [
            d for d in docs if not _vertex_doc_has_empty_identity(d, id_fields)
        ]
        if len(kept_docs) < len(docs):
            logger.warning(
                "Cast dropped %s '%s' document(s) with no value for its identity "
                "%s. Mark the step lookup_only if the resource only references "
                "this vertex, or give it find to write onto the vertex a "
                "secondary identity finds.",
                len(docs) - len(kept_docs),
                vcol,
                id_fields,
            )
        gc.vertices[vcol] = kept_docs

    for vcol, docs in list(gc.attached.items()):
        selector = gc.attached_by.get(vcol)
        if vcol not in vertex_set or selector is None:
            continue
        find_properties = vertex_config.match_properties(vcol, selector)
        kept_docs = [
            d for d in docs if not _vertex_doc_has_empty_identity(d, find_properties)
        ]
        if len(kept_docs) < len(docs):
            logger.warning(
                "Cast dropped %s attached '%s' document(s) with no value for the "
                "fields find %r locates them by (%s).",
                len(docs) - len(kept_docs),
                vcol,
                selector,
                find_properties,
            )
        gc.attached[vcol] = kept_docs

    for edge_id, docs in list(gc.edges.items()):
        vfrom, vto, _rel = edge_id
        if vfrom not in vertex_set or vto not in vertex_set:
            continue
        match = (
            edge_derivation.endpoint_match_for(edge_id)
            if edge_derivation is not None
            else None
        )
        if match is not None:
            src_ids = vertex_config.match_properties(vfrom, match.source)
            tgt_ids = vertex_config.match_properties(vto, match.target)
        else:
            src_ids = vertex_config.identity_properties(vfrom)
            tgt_ids = vertex_config.identity_properties(vto)
        # An assigned endpoint may still be minted; the other is checked.
        check_src = vfrom not in skip_minted
        check_tgt = vto not in skip_minted
        if not (check_src or check_tgt):
            continue
        kept = [
            t
            for t in docs
            if not (check_src and _vertex_doc_has_empty_identity(t[0], src_ids))
            and not (check_tgt and _vertex_doc_has_empty_identity(t[1], tgt_ids))
        ]
        if len(kept) < len(docs):
            logger.warning(
                "Cast dropped %s %s edge(s) whose endpoint has no value for the "
                "fields it is matched on (%s / %s)",
                len(docs) - len(kept),
                edge_id,
                src_ids,
                tgt_ids,
            )
        if kept:
            gc.edges[edge_id] = kept
        else:
            del gc.edges[edge_id]


def _format_traceback(exc: BaseException) -> str:
    tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    if len(tb) > _DOC_CAST_ERROR_TRACEBACK_MAX_CHARS:
        return tb[:_DOC_CAST_ERROR_TRACEBACK_MAX_CHARS] + "\n...(traceback truncated)"
    return tb


def _build_doc_preview(
    doc: dict[str, Any],
    keys: tuple[str, ...] | None,
    max_bytes: int,
) -> Any:
    if keys is not None:
        preview_obj: Any = {k: doc[k] for k in keys if k in doc}
    else:
        preview_obj = doc
    raw = json.dumps(preview_obj, default=str, sort_keys=True)
    encoded = raw.encode("utf-8")
    if len(encoded) <= max_bytes:
        return json.loads(raw)
    cut = raw.encode("utf-8")[:max_bytes].decode("utf-8", errors="replace")
    return f"{cut}...(doc preview truncated)"


def _doc_failure_from_exception(
    *,
    resource_name: str,
    doc_index: int,
    doc: dict[str, Any],
    exc: BaseException,
    doc_keys: tuple[str, ...] | None,
    doc_preview_max_bytes: int,
) -> DocCastFailure:
    # A failure from a worker process carries the original type name and traceback as
    # data; reporting it as WorkerCastError would hide what actually went wrong.
    if isinstance(exc, WorkerCastError):
        exception_type = exc.exception_type
        formatted = exc.worker_traceback[:_DOC_CAST_ERROR_TRACEBACK_MAX_CHARS]
    else:
        exception_type = type(exc).__name__
        formatted = _format_traceback(exc)

    return DocCastFailure(
        resource_name=resource_name,
        doc_index=doc_index,
        exception_type=exception_type,
        message=str(exc),
        traceback=formatted,
        doc_preview=_build_doc_preview(doc, doc_keys, doc_preview_max_bytes),
    )


def _doc_failure_from_transform(
    *,
    resource_name: str,
    doc_index: int,
    doc: dict[str, Any],
    fail: TransformCastFailure,
    doc_keys: tuple[str, ...] | None,
    doc_preview_max_bytes: int,
) -> DocCastFailure:
    tb = fail.traceback
    if len(tb) > _DOC_CAST_ERROR_TRACEBACK_MAX_CHARS:
        tb = tb[:_DOC_CAST_ERROR_TRACEBACK_MAX_CHARS] + "\n...(traceback truncated)"
    return DocCastFailure(
        resource_name=resource_name,
        doc_index=doc_index,
        failure_kind="transform",
        exception_type=fail.exception_type,
        message=fail.message,
        traceback=tb,
        doc_preview=_build_doc_preview(doc, doc_keys, doc_preview_max_bytes),
        location_path=fail.location.path,
        transform_label=fail.transform_label,
        nulled_fields=fail.nulled_fields,
    )


def _transform_failures_to_doc_cast_failures(
    *,
    resource_name: str,
    doc_index: int,
    doc: dict[str, Any],
    transform_failures: list[TransformCastFailure],
    doc_keys: tuple[str, ...] | None,
    doc_preview_max_bytes: int,
) -> list[DocCastFailure]:
    return [
        _doc_failure_from_transform(
            resource_name=resource_name,
            doc_index=doc_index,
            doc=doc,
            fail=fail,
            doc_keys=doc_keys,
            doc_preview_max_bytes=doc_preview_max_bytes,
        )
        for fail in transform_failures
    ]


def _flavor_value(flavor: Any) -> str | None:
    """Target flavor as a plain string.

    Reached with either a ``DBType`` or the bare string it was built from, depending
    on how the schema was assembled.
    """
    if flavor is None:
        return None
    return flavor.value if hasattr(flavor, "value") else str(flavor)


def _coerce_doc(doc_raw: Any) -> dict[str, Any]:
    if isinstance(doc_raw, dict):
        return doc_raw
    return {"_source_repr": repr(doc_raw)}


# Casting is pure Python and never releases the GIL, so a thread hop per document
# costs more than the cast itself. Work is handed to a worker one contiguous slice
# at a time; the slice floor keeps a small batch from being split into hops that
# cost more than they save.
_MIN_DOCS_PER_CAST_CHUNK = 64


def _reads_as_tombstone(cast: TombstoneCast, doc: dict[str, Any]) -> bool:
    """Whether *doc* is a tombstone; a record whose ``deleted`` field cannot be
    read stays live, so that its own cast reports the same failure."""
    try:
        return cast.is_tombstone(doc)
    except Exception:
        return False


def _record_parts(raw: list[ResourceCastResult | Exception]) -> list[PartWrite]:
    """The parts of each cast record, marked with its position in the batch."""
    out: list[PartWrite] = []
    for i, item in enumerate(raw):
        if isinstance(item, ResourceCastResult) and item.parts:
            for part in item.parts:
                part.record = i
                out.append(part)
    return out


def _merge_failures(
    live_failures: list[DocCastFailure],
    live: list[int],
    others: list[DocCastFailure],
) -> list[DocCastFailure]:
    """Failures of the *live* records (indexed among them) and *others*, by index in the batch."""
    moved = [
        f.model_copy(update={"doc_index": live[f.doc_index]}) for f in live_failures
    ]
    return sorted([*moved, *others], key=lambda f: f.doc_index)


def _cast_chunk(
    runtime: ResourceRuntime, docs: list[dict[str, Any]]
) -> list[ResourceCastResult | Exception]:
    """Cast a contiguous slice of documents, capturing per-document failures.

    Only :class:`Exception` is captured. ``CancelledError`` / ``KeyboardInterrupt`` /
    ``SystemExit`` propagate so they still abort the batch.
    """
    out: list[ResourceCastResult | Exception] = []
    for doc in docs:
        try:
            out.append(runtime.cast_document(doc))
        except Exception as exc:
            out.append(exc)
    return out


class DocumentCaster:
    """Cast source documents to :class:`GraphContainer` via ingestion resources."""

    # Concurrent sources may interleave batches of different resources; keeping a
    # small set of pools alive avoids tearing one down (and re-importing graflo in
    # every worker) each time the resource changes.
    _MAX_LIVE_POOLS = 4

    def __init__(self, ingestion_model: IngestionModel) -> None:
        self.ingestion_model = ingestion_model
        # Worker startup is dominated by importing graflo and rebuilding the runtime,
        # which costs far more than casting a batch. Pools are therefore kept alive
        # across batches, one per (resource, workers), LRU-bounded.
        self._pools: OrderedDict[tuple[str, int, str | None], ProcessPoolExecutor] = (
            OrderedDict()
        )
        # Serializing a resource + its schema is not free, and it is identical for
        # every batch of that resource.
        self._spec_cache: dict[str, CastSpec | None] = {}
        # The same, with a stager's spec, per resource and staging directory.
        self._staging_spec_cache: dict[tuple[str, str], CastSpec] = {}
        self._cache_lock = threading.Lock()

    def close(self) -> None:
        """Shut down all cast worker pools, if any were started."""
        with self._cache_lock:
            pools = list(self._pools.values())
            self._pools.clear()
        for pool in pools:
            pool.shutdown(wait=True)

    def _get_pool(
        self, spec: CastSpec, workers: int, *, resource_name: str
    ) -> ProcessPoolExecutor:
        # A pool that stages is primed with a stager for one directory; it is
        # never reused for a run that writes, or stages elsewhere.
        staging = spec.stage["staging_dir"] if spec.stage is not None else None
        key = (resource_name, workers, staging)
        evicted: ProcessPoolExecutor | None = None
        with self._cache_lock:
            pool = self._pools.get(key)
            if pool is not None:
                self._pools.move_to_end(key)
                return pool
            pool = ProcessPoolExecutor(
                max_workers=workers,
                mp_context=_MP_CONTEXT,
                initializer=init_worker,
                initargs=(spec,),
            )
            self._pools[key] = pool
            if len(self._pools) > self._MAX_LIVE_POOLS:
                _, evicted = self._pools.popitem(last=False)
        if evicted is not None:
            evicted.shutdown(wait=True)
        return pool

    async def cast_batch(
        self,
        data: Iterable[Any],
        resource_name: str | None,
        *,
        params: IngestionParams,
        allowed_vertex_names: set[str] | None = None,
        stager: Stager | None = None,
        batch_seq: tuple[int, int, int] | None = None,
    ) -> CastBatchResult:
        """Cast *data* through resource *resource_name*.

        With *stager* and *batch_seq* ``(resource, source, batch)``, a batch cast
        in worker processes is staged there, chunk *k* as part *k* of the
        batch, and the result is ``staged`` with an empty graph. Cast in this
        process, the batch comes back as a graph for the caller to stage.
        """
        runtime = self.ingestion_model.fetch_resource(resource_name)
        resolved_name = runtime.name
        vertex_filter = resolve_effective_vertex_names(
            runtime.collect_vertex_names(),
            allowed_vertex_names=allowed_vertex_names,
        )

        docs = [_coerce_doc(doc) for doc in data]
        split = await self._split_tombstones(runtime, docs, params=params)
        if split is not None:
            live, deleted, tombstones, failures = split
            result = await self.cast_batch(
                [docs[i] for i in live],
                resource_name,
                params=params,
                allowed_vertex_names=allowed_vertex_names,
                stager=stager,
                batch_seq=batch_seq,
            )
            if result.parts is not None:
                for part in result.parts:
                    part.record = live[part.record]
            return result.model_copy(
                update={
                    "failures": _merge_failures(result.failures, live, failures),
                    "deleted": deleted,
                    "tombstones": tombstones,
                }
            )
        mode = self._resolve_cast_mode(params, n_docs=len(docs))
        workers = max(1, params.n_cores)

        if mode == "process":
            spec = self._cast_spec(runtime, params=params)
            staging = stager is not None and batch_seq is not None
            if spec is not None and staging:
                assert stager is not None
                spec = self._staging_spec(spec, runtime.name, stager)
            if spec is None:
                mode = "thread"
            else:
                try:
                    return await self._cast_batch_in_processes(
                        spec,
                        docs,
                        attached_by=runtime.attached_selectors,
                        workers=workers,
                        resolved_name=resolved_name,
                        vertex_filter=vertex_filter,
                        params=params,
                        stage_seq=batch_seq if staging else None,
                        maintained=runtime.part_split is not None,
                    )
                except WorkerCastError:
                    # on_doc_error="fail": a document failed, not the pool.
                    raise
                except Exception as exc:
                    if staging:
                        # Workers may have staged parts of the batch already;
                        # staging it again here would stage them twice.
                        raise

                    logger.warning(
                        "Process-pool casting unavailable (%s: %s); falling back to "
                        "in-process casting for resource %r.",
                        type(exc).__name__,
                        exc,
                        runtime.name,
                    )
                    mode = "thread"

        # Dynamic edge feedback mutates the shared edge_config *during* casting;
        # spreading documents over threads would race those registrations, so the
        # fallback for that configuration is single-threaded, not "thread".
        if mode == "thread" and params.dynamic_edges:
            mode = "inline"

        raw = await self._cast_documents(
            runtime, docs, n_cores=workers if mode == "thread" else 1
        )
        cast_results, failures = self._collect_cast_results(
            raw,
            docs,
            on_doc_error=params.on_doc_error,
            resolved_name=resolved_name,
            params=params,
        )

        if runtime.part_split is not None:
            return CastBatchResult(
                graph=GraphContainer(), failures=failures, parts=_record_parts(raw)
            )
        done = [r for r in cast_results if isinstance(r, ResourceCastResult)]
        graph = self._assemble(
            runtime, done, vertex_filter=vertex_filter, params=params
        )
        return CastBatchResult(graph=graph, failures=failures)

    async def cast_batch_by_key(
        self,
        data: Sequence[Any],
        keys: Sequence[Hashable],
        resource_name: str | None,
        *,
        params: IngestionParams,
        allowed_vertex_names: set[str] | None = None,
    ) -> tuple[
        list[tuple[Hashable, GraphContainer]],
        list[DocCastFailure],
        list[dict[str, Any]],
    ]:
        """Cast *data* into one container per distinct key of its records.

        ``keys[i]`` is the key of ``data[i]``. Each container holds only what
        records of its key cast to; containers come in the order their key is
        first seen. Failures carry their record's index in *data*. The third
        item holds the owner identity of each tombstone of a sync block, which
        no container holds. A maintained resource is cast by :meth:`cast_batch`.
        """
        runtime = self.ingestion_model.fetch_resource(resource_name)
        docs = [_coerce_doc(doc) for doc in data]
        split = await self._split_tombstones(runtime, docs, params=params)
        if split is not None:
            live, deleted, _, dead_failures = split
            parts, failures, _ = await self.cast_batch_by_key(
                [docs[i] for i in live],
                [keys[i] for i in live],
                resource_name,
                params=params,
                allowed_vertex_names=allowed_vertex_names,
            )
            return (
                parts,
                _merge_failures(failures, live, dead_failures),
                deleted,
            )
        positions: dict[Hashable, list[int]] = {}
        for index, key in enumerate(keys):
            positions.setdefault(key, []).append(index)
        if len(positions) <= 1:
            result = await self.cast_batch(
                docs,
                resource_name,
                params=params,
                allowed_vertex_names=allowed_vertex_names,
            )
            return [(key, result.graph) for key in positions], result.failures, []

        mode = self._resolve_cast_mode(params, n_docs=len(docs))
        if mode == "process" and self._cast_spec(runtime, params=params) is None:
            mode = "thread"
        if mode == "process":
            # A worker-cast resource has no order-dependent steps, so each key's
            # records cast as a batch of their own.
            parts: list[tuple[Hashable, GraphContainer]] = []
            failures: list[DocCastFailure] = []
            for key, indices in positions.items():
                result = await self.cast_batch(
                    [docs[i] for i in indices],
                    resource_name,
                    params=params,
                    allowed_vertex_names=allowed_vertex_names,
                )
                parts.append((key, result.graph))
                failures.extend(
                    f.model_copy(update={"doc_index": indices[f.doc_index]})
                    for f in result.failures
                )
            return parts, failures, []

        # In process, records cast once in source order (dynamic edges depend
        # on it), and the results are split by key afterwards.
        if mode == "thread" and params.dynamic_edges:
            mode = "inline"
        workers = max(1, params.n_cores)
        raw = await self._cast_documents(
            runtime, docs, n_cores=workers if mode == "thread" else 1
        )
        cast_results, failures = self._collect_cast_results(
            raw,
            docs,
            on_doc_error=params.on_doc_error,
            resolved_name=runtime.name,
            params=params,
        )
        cast_at = dict(
            zip(
                (
                    i
                    for i, item in enumerate(raw)
                    if not isinstance(item, BaseException)
                ),
                cast_results,
            )
        )
        vertex_filter = resolve_effective_vertex_names(
            runtime.collect_vertex_names(),
            allowed_vertex_names=allowed_vertex_names,
        )
        parts = []
        for key, indices in positions.items():
            done = [
                result
                for i in indices
                if isinstance(result := cast_at.get(i), ResourceCastResult)
            ]
            parts.append(
                (
                    key,
                    self._assemble(
                        runtime, done, vertex_filter=vertex_filter, params=params
                    ),
                )
            )
        return parts, failures, []

    async def _split_tombstones(
        self,
        runtime: ResourceRuntime,
        docs: list[dict[str, Any]],
        *,
        params: IngestionParams,
    ) -> (
        tuple[list[int], list[dict[str, Any]], list[Tombstone], list[DocCastFailure]]
        | None
    ):
        """Cast the tombstones of *docs*; ``None`` when there are none.

        A tombstone of a sync block is a record whose ``sync.deleted`` field is
        ``true``; it is cast like any record, and its owner is the one vertex
        of the owned type it yields. A tombstone of a maintained resource is a
        record whose ``aggregate.deleted`` field is ``true`` after the top-level
        transforms; it is cast through its roots' steps alone
        (:class:`~graflo.architecture.pipeline.runtime.tombstone.TombstoneCast`).
        A tombstone that yields none of what it removes is a document failure.

        Returns:
            The positions of the other records, the owner identity of each
            sync tombstone, the roots of each maintained one, and the
            tombstones' failures.
        """
        config = self.ingestion_model.fetch_resource_config(runtime.name)
        sync = config.sync
        cast = runtime.tombstones
        if cast is not None:
            dead = [i for i, doc in enumerate(docs) if _reads_as_tombstone(cast, doc)]
        elif sync is not None and sync.deleted is not None:
            field = sync.deleted
            dead = [i for i, doc in enumerate(docs) if doc.get(field) is True]
        else:
            return None
        if not dead:
            return None
        deleted: list[dict[str, Any]] = []
        tombstones: list[Tombstone] = []
        failures: list[DocCastFailure] = []

        def fail(i: int, exc: BaseException) -> None:
            if params.on_doc_error == "fail":
                raise exc
            failures.append(
                _doc_failure_from_exception(
                    resource_name=runtime.name,
                    doc_index=i,
                    doc=docs[i],
                    exc=exc,
                    doc_keys=params.doc_error_preview_keys,
                    doc_preview_max_bytes=params.doc_error_preview_max_bytes,
                )
            )

        if cast is not None:
            for i in dead:
                try:
                    tombstone = cast.cast(docs[i])
                except Exception as exc:
                    fail(i, exc)
                    continue
                tombstone.record = i
                tombstones.append(tombstone)
        else:
            assert sync is not None
            identity = runtime.vertex_config.identity_properties(sync.owns)
            raw = await self._cast_documents(
                runtime, [docs[i] for i in dead], n_cores=1
            )
            for i, item in zip(dead, raw, strict=True):
                if not isinstance(item, BaseException):
                    graph = self._assemble(
                        runtime, [item], vertex_filter=None, params=params
                    )
                    owners = {
                        tuple(doc.get(f) for f in identity): {
                            f: doc.get(f) for f in identity
                        }
                        for doc in graph.vertices.get(sync.owns, [])
                    }
                    if len(owners) == 1:
                        deleted.extend(owners.values())
                        continue
                    item = ValueError(
                        f"resource {runtime.name!r}: a tombstone ({sync.deleted!r} "
                        f"true) yields one {sync.owns!r} vertex, its owner; this "
                        f"one yields {len(owners)}"
                    )
                fail(i, item)
        dead_set = set(dead)
        live = [i for i in range(len(docs)) if i not in dead_set]
        return live, deleted, tombstones, failures

    @staticmethod
    def _assemble(
        runtime: ResourceRuntime,
        done: list[ResourceCastResult],
        *,
        vertex_filter: set[str] | None,
        params: IngestionParams,
    ) -> GraphContainer:
        """Fold cast records into one container, filtered as the params ask."""
        graph = GraphContainer.from_docs_list(
            [r.entities for r in done],
            attached=[r.attached for r in done],
            attached_by=runtime.attached_selectors,
            linear=runtime.keeps_linear,
        )
        filter_graph_container_by_vertices_inplace(
            graph, allowed_vertex_names=vertex_filter
        )
        if params.drop_empty_identity_docs:
            filter_graph_container_drop_empty_identity_inplace(
                graph,
                vertex_config=runtime.vertex_config,
                edge_derivation=runtime.edge_derivation,
            )
        return graph

    def _resolve_cast_mode(
        self, params: IngestionParams, *, n_docs: int
    ) -> Literal["inline", "thread", "process"]:
        """Resolve ``auto`` to a concrete executor for this batch.

        ``auto`` reaches for processes only when there is real CPU work to win
        back: more than one core requested, no dynamic-edge feedback (which
        cannot cross a process boundary), and enough documents that each worker
        gets at least a full chunk to amortize pickling documents out and the
        folded entities back. Workers fold and filter their own chunks, so the
        parent-side serial cost that used to cancel out the process-pool gain
        (~3x on casting over 8 workers) no longer applies.
        """
        mode = params.cast_executor
        if mode != "auto":
            return mode
        if (
            params.n_cores > 1
            and not params.dynamic_edges
            and n_docs >= params.n_cores * _MIN_DOCS_PER_CAST_CHUNK
        ):
            return "process"
        return "inline"

    def _collect_cast_results(
        self,
        raw: list[ResourceCastResult | Exception],
        docs: list[dict[str, Any]],
        *,
        on_doc_error: Literal["fail", "skip"],
        resolved_name: str,
        params: IngestionParams,
    ) -> tuple[list[ResourceCastResult | BaseException], list[DocCastFailure]]:
        if on_doc_error == "fail":
            # Preserve "the first failing document aborts the batch", by document
            # order rather than by whichever worker happened to fail first.
            for item in raw:
                if isinstance(item, BaseException):
                    raise item

        cast_results: list[ResourceCastResult | BaseException] = []
        failures: list[DocCastFailure] = []
        for i, item in enumerate(raw):
            doc = docs[i]
            if isinstance(item, BaseException):
                failures.append(
                    _doc_failure_from_exception(
                        resource_name=resolved_name,
                        doc_index=i,
                        doc=doc,
                        exc=item,
                        doc_keys=params.doc_error_preview_keys,
                        doc_preview_max_bytes=params.doc_error_preview_max_bytes,
                    )
                )
                continue
            failures.extend(
                _transform_failures_to_doc_cast_failures(
                    resource_name=resolved_name,
                    doc_index=i,
                    doc=doc,
                    transform_failures=item.transform_failures,
                    doc_keys=params.doc_error_preview_keys,
                    doc_preview_max_bytes=params.doc_error_preview_max_bytes,
                )
            )
            cast_results.append(item)
        return cast_results, failures

    def _cast_spec(
        self, runtime: ResourceRuntime, *, params: IngestionParams
    ) -> CastSpec | None:
        """Serializable description of *runtime*, or ``None`` if it cannot cross.

        Dynamic edge feedback registers new edges on the shared ``edge_config``
        *during* casting. In a worker process those registrations would be invisible
        to the parent's db-aware projection, so that configuration stays in-process.
        So does a resource with a step that names its edges per document: each
        worker would register them on its own copy of the runtime.
        """
        if params.dynamic_edges or runtime.has_dynamic_edge_steps:
            return None
        with self._cache_lock:
            if runtime.name in self._spec_cache:
                return self._spec_cache[runtime.name]
        spec = self._build_cast_spec(runtime, params=params)
        with self._cache_lock:
            return self._spec_cache.setdefault(runtime.name, spec)

    def _staging_spec(
        self, spec: CastSpec, resource_name: str, stager: Stager
    ) -> CastSpec:
        """*spec* with *stager*'s spec, built once per resource and directory."""
        key = (resource_name, str(stager.root))
        with self._cache_lock:
            found = self._staging_spec_cache.get(key)
        if found is None:
            found = spec.model_copy(update={"stage": stager.spec()})
            with self._cache_lock:
                found = self._staging_spec_cache.setdefault(key, found)
        return found

    def _build_cast_spec(
        self, runtime: ResourceRuntime, *, params: IngestionParams
    ) -> CastSpec | None:
        try:
            return CastSpec(
                resource=runtime.config.to_dict(skip_defaults=False),
                vertex_config=runtime.vertex_config.to_dict(skip_defaults=False),
                edge_config=runtime.edge_config.to_dict(skip_defaults=False),
                transforms=[
                    proto.to_dict(skip_defaults=False)
                    for proto in self.ingestion_model.transforms
                ],
                strict_references=params.strict_references,
                target_db_flavor=_flavor_value(runtime.target_db_flavor),
                mint_assigned=runtime.mint_assigned,
            )
        except Exception as exc:
            logger.warning(
                "Resource %r cannot be described for worker processes (%s: %s); "
                "casting it in process instead.",
                runtime.name,
                type(exc).__name__,
                exc,
            )
            return None

    async def _cast_batch_in_processes(
        self,
        spec: CastSpec,
        docs: list[dict[str, Any]],
        *,
        attached_by: dict[str, str],
        workers: int,
        resolved_name: str,
        vertex_filter: set[str] | None,
        params: IngestionParams,
        stage_seq: tuple[int, int, int] | None = None,
        maintained: bool = False,
    ) -> CastBatchResult:
        """Cast *docs* across worker processes, preserving document order.

        Workers fold and filter their own contiguous chunks; the parent only
        concatenates the partial containers in chunk order, which yields the
        identical graph to a serial fold over the whole batch. With
        *stage_seq*, each worker stages its chunk *k* as part *k* of that
        batch instead, which keeps document order, and nothing is concatenated.
        A *maintained* resource's workers return its records' parts instead.
        """
        n_workers = default_worker_count(workers)
        size = -(-len(docs) // n_workers)
        chunks = [docs[i : i + size] for i in range(0, len(docs), size)]
        offsets = list(range(0, len(docs), size))
        filter_names = sorted(vertex_filter) if vertex_filter is not None else None

        loop = asyncio.get_running_loop()
        pool = self._get_pool(spec, n_workers, resource_name=resolved_name)
        # Only documents cross here: the workers were primed with the spec.
        parts = await asyncio.gather(
            *[
                loop.run_in_executor(
                    pool,
                    cast_chunk,
                    chunk,
                    filter_names,
                    params.drop_empty_identity_docs,
                    (*stage_seq, part) if stage_seq is not None else None,
                )
                for part, chunk in enumerate(chunks)
            ]
        )

        if params.on_doc_error == "fail":
            # Chunks are contiguous and in order, so the first chunk reporting an
            # error holds the failing document with the smallest global index.
            for part in parts:
                errors = part[4]
                if errors:
                    _, error = min(errors, key=lambda e: e[0])
                    raise WorkerCastError(error)

        vertices: dict[str, list] = {}
        edges: dict[Any, list] = {}
        linear: list[Any] = []
        attached: dict[str, list] = {}
        failures: list[DocCastFailure] = []
        record_parts: list[PartWrite] = []
        for offset, part in zip(offsets, parts):
            (
                part_vertices,
                part_edges,
                part_linear,
                transform_failures,
                errors,
                part_attached,
                cast_parts,
            ) = part
            for local_idx, writes in cast_parts:
                for write in writes:
                    write.record = offset + local_idx
                    record_parts.append(write)
            for k, v in part_vertices.items():
                vertices.setdefault(k, []).extend(v)
            for k, v in part_attached.items():
                attached.setdefault(k, []).extend(v)
            for k, v in part_edges.items():
                edges.setdefault(k, []).extend(v)
            linear.extend(part_linear)
            # A document either failed outright or carries transform failures,
            # never both; merging by local index restores document order.
            per_doc: list[tuple[int, tuple[str, str, str] | None, list]] = [
                (i, error, []) for i, error in errors
            ] + [(i, None, tfails) for i, tfails in transform_failures]
            for local_idx, error, tfails in sorted(per_doc, key=lambda t: t[0]):
                doc = docs[offset + local_idx]
                if error is not None:
                    failures.append(
                        _doc_failure_from_exception(
                            resource_name=resolved_name,
                            doc_index=offset + local_idx,
                            doc=doc,
                            exc=WorkerCastError(error),
                            doc_keys=params.doc_error_preview_keys,
                            doc_preview_max_bytes=params.doc_error_preview_max_bytes,
                        )
                    )
                    continue
                failures.extend(
                    _transform_failures_to_doc_cast_failures(
                        resource_name=resolved_name,
                        doc_index=offset + local_idx,
                        doc=doc,
                        transform_failures=tfails,
                        doc_keys=params.doc_error_preview_keys,
                        doc_preview_max_bytes=params.doc_error_preview_max_bytes,
                    )
                )

        graph = GraphContainer(
            vertices=vertices,
            edges=edges,
            linear=linear,
            attached=attached,
            attached_by=dict(attached_by),
        )
        return CastBatchResult(
            graph=graph,
            failures=failures,
            staged=stage_seq is not None,
            parts=record_parts if maintained else None,
        )

    async def _cast_documents(
        self,
        runtime: ResourceRuntime,
        docs: list[dict[str, Any]],
        *,
        n_cores: int,
    ) -> list[ResourceCastResult | Exception]:
        """Cast *docs* in document order, spreading contiguous slices over workers.

        A slice per worker rather than a task per document: ``cast_document`` is
        GIL-bound, so the dispatch was costing more than the work. Anything beyond
        a trivially small batch still crosses into a worker thread once, to keep
        the event loop free for batch prefetch.
        """
        if not docs:
            return []

        workers = max(1, n_cores)
        if workers == 1 and len(docs) <= _MIN_DOCS_PER_CAST_CHUNK:
            return _cast_chunk(runtime, docs)

        max_useful = -(-len(docs) // _MIN_DOCS_PER_CAST_CHUNK)
        n_chunks = max(1, min(workers, max_useful))
        size = -(-len(docs) // n_chunks)
        chunks = [docs[i : i + size] for i in range(0, len(docs), size)]

        parts = await asyncio.gather(
            *[asyncio.to_thread(_cast_chunk, runtime, chunk) for chunk in chunks],
            return_exceptions=True,
        )
        out: list[ResourceCastResult | Exception] = []
        for part in parts:
            if isinstance(part, BaseException):
                # A chunk raised outside per-document capture (cancellation, exit):
                # abort the batch rather than reporting it against one document.
                raise part
            out.extend(part)
        return out
