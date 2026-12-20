"""Ingestion parameters and per-document cast-failure models for the caster.

This module exists to keep `graflo/hq/caster.py` focused on casting logic, while
keeping ingestion-policy types stable and importable.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator
from pydantic.json_schema import SkipJsonSchema

from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.graph_types.part import PartWrite
from graflo.architecture.pipeline.runtime.tombstone import Tombstone
from graflo.filter.onto import FilterExpression

StampFor = Callable[[str, dict[str, Any]], Mapping[str, Any] | None]
"""``(resource name, record) -> stamp``: reserved-property values for what *record* casts to."""

GuardFor = Callable[[str, dict[str, Any]], FilterExpression | None]
"""``(resource name, record) -> guard``: the read guard of *record*'s write-time lookups."""


class DocErrorBudgetExceeded(RuntimeError):
    """Raised when total document cast failures exceed ``IngestionParams.max_doc_errors``."""

    def __init__(
        self,
        *,
        total_failures: int,
        limit: int,
        doc_error_sink_path: Path | None,
    ) -> None:
        self.total_failures = total_failures
        self.limit = limit
        self.doc_error_sink_path = doc_error_sink_path
        sink = str(doc_error_sink_path) if doc_error_sink_path else "(not configured)"
        super().__init__(
            f"Document error budget exceeded: {total_failures} total failures "
            f"(limit {limit}). Doc error sink (jsonl.gz): {sink}"
        )


class DocCastFailure(BaseModel):
    """Structured record for one source document that failed during resource casting."""

    resource_name: str
    doc_index: int
    exception_type: str
    message: str
    failure_kind: Literal["document", "transform"] = "document"
    traceback: str = Field(
        default="",
        description="Formatted traceback, truncated to the configured max length.",
    )
    doc_preview: Any = Field(
        default=None,
        description="Subset or truncated JSON of the source document for debugging.",
    )
    location_path: tuple[str | int | None, ...] | None = Field(
        default=None,
        description="Extraction location path when failure_kind is transform.",
    )
    transform_label: str | None = Field(
        default=None,
        description="Transform name or function when failure_kind is transform.",
    )
    nulled_fields: tuple[str, ...] | None = Field(
        default=None,
        description="Output fields set to None when failure_kind is transform.",
    )


class CastBatchResult(BaseModel):
    """Outcome of casting a batch through a resource (possibly with skipped documents)."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    graph: GraphContainer
    failures: list[DocCastFailure] = Field(default_factory=list)
    staged: bool = False
    """The cast workers staged the batch themselves; ``graph`` is then empty."""
    deleted: list[dict[str, Any]] = Field(default_factory=list)
    """The owner identity of each tombstone in the batch (its resource's ``sync.deleted``)."""
    tombstones: list[Tombstone] = Field(default_factory=list)
    """The roots each tombstone of a maintained resource removes, in batch order."""
    parts: list[PartWrite] | None = None
    """The parts the batch's records write, in batch order, on a maintained
    manifest; ``graph`` is then empty."""


class IngestionParams(BaseModel):
    """Parameters for controlling the ingestion process.

    ``max_items`` caps how many **source items** (rows, JSON objects, grouped
    RDF subjects, …) are read per resource run. It maps to
    ``AbstractDataSource.iter_batches(..., limit=...)``. ``batch_size`` is only
    the maximum number of items per yielded batch, not a cap on total volume.

    ``stamp_for`` and ``guard_for`` are caller callables, never serialized.
    When either is set, every record of a batch is cast on its own and its
    output is written with the stamp and guard computed from that record, in
    one ``DBWriter.write`` per distinct pair; a record's stamp never reaches
    another record's elements.
    """

    mode: Literal["upsert", "bulk", "sync"] = Field(
        default="upsert",
        description=(
            "``upsert`` merges each batch into the target. ``bulk`` loads an empty "
            "target: the whole input is staged in ``staging_dir``, folded by "
            "identity, then written once (needs the ``bulk`` extra). ``sync`` "
            "stages and folds the same way, then replaces what changed owner "
            "records wrote in a loaded target (Neo4j, FalkorDB)."
        ),
    )
    staging_dir: Path | None = Field(
        default=None,
        description=(
            "Where a bulk or sync run keeps its staged and folded rows and its "
            "ledger; required for ``bulk`` and ``sync``. Giving it again resumes a "
            "stopped run."
        ),
    )
    rebuild: bool = Field(
        default=False,
        description=(
            "Into a graph-tables store: write a version with no parent, holding "
            "this run alone, as needed after the schema changed."
        ),
    )
    commit_every_batches: int | None = Field(
        default=None,
        ge=1,
        description=(
            "Into a graph-tables store, upsert or sync: also commit a version "
            "every this many batches, for a run that does not end (a stream)."
        ),
    )
    commit_every_seconds: float | None = Field(
        default=None,
        gt=0,
        description=(
            "Into a graph-tables store, upsert or sync: also commit a version "
            "when this many seconds have passed since the last one."
        ),
    )
    clear_data: bool = False
    n_cores: int = Field(
        default=1,
        ge=1,
        description=(
            "Number of cast worker processes. With cast_executor='auto' (default), "
            "n_cores > 1 routes large batches to worker processes (workers fold and "
            "filter their own chunks, so the parallelism is real end to end); "
            "1 keeps casting in-process."
        ),
    )
    cast_executor: Literal["auto", "inline", "thread", "process"] = Field(
        default="auto",
        description=(
            "How documents are cast. Leave on 'auto': with n_cores=1 casting "
            "runs in-process; with n_cores > 1 large batches are spread over "
            "worker processes automatically. 'inline' pins casting in-process "
            "regardless of n_cores; 'process' always uses worker processes; "
            "'thread' casts in threads of the main process (GIL-bound). "
            "With dynamic_edges=True this setting is effectively ignored — "
            "edge discovery is order-dependent, so casting always runs "
            "sequentially in-process; no action needed on your side. See the "
            "'Parallelism' concept page for the full picture."
        ),
    )
    max_concurrent_sources: int | None = Field(
        default=None,
        ge=1,
        description=(
            "How many data sources of one resource are processed concurrently "
            "(sources of a resource are independent shards, e.g. one file "
            "each). Defaults to min(4, sources in the resource). Resources "
            "themselves always run in declaration order — later resources may "
            "depend on earlier ones' database state."
        ),
    )
    max_items: int | None = Field(
        default=None,
        ge=1,
        description=(
            "Maximum number of source items (rows / JSON objects / grouped "
            "RDF subjects) to read from each data source; a resource fed by several "
            "files or tables reads up to this many from each. Not a batch count."
        ),
    )
    batch_size: int = Field(
        default=10000,
        ge=1,
        description="Number of source items to group per batch for casting and writes.",
    )
    batch_prefetch: int = Field(
        default=2,
        ge=1,
        description=(
            "How many batches to prefetch ahead while processing current batch. "
            "Keeps ingestion lazy with bounded memory."
        ),
    )
    max_in_flight_batches: int = Field(
        default=2,
        ge=1,
        description=(
            "How many batches of one data source may be in flight at once, so "
            "casting batch N+1 overlaps writing batch N; writes run in batch order, "
            "so a later row of an element wins. Configurations where "
            "batch order is semantic are forced to 1 automatically and logged at "
            "INFO — see the 'Parallelism' concept page for the full list "
            "(dynamic_edges, blank vertices, extra_weights, secondary-identity "
            "endpoints). Set to 1 to "
            "disable overlap entirely."
        ),
    )
    dry: bool = False
    init_only: bool = False
    limit_files: int | None = None
    resources: list[str] | None = None
    connectors: list[str] | None = Field(
        default=None,
        description=(
            "Optional subset of connectors to ingest, by connector name or hash "
            "(same refs as bindings.resource_connector.connector). When set, only "
            "matching connectors are registered as data sources. Intersects with "
            "resources when both are set."
        ),
    )
    vertices: list[str] | None = None
    max_concurrent_db_ops: int = Field(
        default=8,
        ge=1,
        description=(
            "Upper bound on concurrent DB operations per batch. Writes are I/O-bound, "
            "so this is where concurrency pays."
        ),
    )
    datetime_after: str | None = None
    datetime_before: str | None = None
    datetime_column: str | None = None

    # Strict contract checks for major-release style validation workflows.
    strict_references: bool = True
    strict_registry: bool = True
    dynamic_edges: bool = Field(
        default=False,
        description=(
            "Discover edges from the data during casting: a document may "
            "register an edge type the schema does not declare, and later "
            "documents can then infer over it. Because that feedback is "
            "order-dependent, the resource runs fully serial — casting stays "
            "in-process single-threaded, and batches and sources are processed "
            "one at a time (automatic; logged at INFO). Per-batch DB writes and "
            "batch prefetch stay concurrent. The run declares the edges its "
            "pipelines emit on its own copy of the schema; the caller's is "
            "unchanged. For throughput, declare them in the schema instead "
            "(GraphManifest.undeclared_pipeline_edges, applied with an add_edges "
            "op) and ingest with dynamic_edges off and full parallelism."
        ),
    )
    on_doc_error: Literal["skip", "fail"] = "skip"
    doc_error_sink_path: Path | None = Field(
        default=None,
        description=(
            "Append gzip-compressed JSONL cast-failure records (typical suffix .jsonl.gz)."
        ),
    )
    max_doc_errors: int | None = None
    doc_error_preview_max_bytes: int = 4096
    doc_error_preview_keys: tuple[str, ...] | None = None
    drop_empty_identity_docs: bool = Field(
        default=True,
        description=(
            "After casting, remove vertex docs and edge tuples where all schema "
            "identity properties for that vertex type are missing, null, or empty string."
        ),
    )
    stamp_for: SkipJsonSchema[StampFor | None] = Field(
        default=None,
        exclude=True,
        description=(
            "Called with the resource name and each source record; returns the "
            "stamp (reserved-property values, as for DBWriter.write) for what the "
            "record casts to. A lifted type cast from a record without a stamp "
            "is refused."
        ),
    )
    guard_for: SkipJsonSchema[GuardFor | None] = Field(
        default=None,
        exclude=True,
        description=(
            "Called with the resource name and each source record; returns the "
            "trusted read guard for that record's write-time lookups (secondary-"
            "identity endpoints, attached records, extra weights). Refused by a "
            "backend without read guards."
        ),
    )

    @model_validator(mode="after")
    def _staging_only_for_bulk_and_sync(self) -> IngestionParams:
        staged = self.mode in ("bulk", "sync")
        if staged and self.staging_dir is None:
            raise ValueError(f"mode {self.mode!r} needs a staging_dir")
        if not staged and self.staging_dir is not None:
            raise ValueError("staging_dir is only used by modes 'bulk' and 'sync'")
        cadence = self.commit_every_batches or self.commit_every_seconds
        if cadence is not None and self.mode == "bulk":
            raise ValueError(
                "a bulk run writes one version; commit_every_* is for upsert and sync"
            )
        if staged:
            unusable = [
                name
                for name in ("clear_data", "dry", "init_only")
                if getattr(self, name)
            ]
            if unusable:
                hint = (
                    "; to replace an existing schema, ingest with recreate_schema"
                    if self.mode == "bulk"
                    else ""
                )
                raise ValueError(f"mode {self.mode!r} does not take {unusable}{hint}")
        return self
