"""Load a graph-tables version into a database.

A version holds neutral rows. A load reads them back as logical documents
(:func:`~graflo.hq.tables.read.iter_version`) and writes them through the
paths ingestion already has, under the target's flavor, so every
database-specific value is derived there as it is for a cast:

- **bulk**, into an empty target: the rows are staged
  (:class:`~graflo.hq.bulk.stage.Stager`), folded and written by the target's
  bulk writer (:func:`~graflo.hq.bulk.run.write_folded`), with its resume and
  count checks. Folding gives the dense ids and edge partitions a writer asks
  for. Staging must keep every row: a version is already folded.
- **upsert**, into a target that may hold a graph: the rows are written as a
  copy (``DBWriter``), vertices first.

Reserved properties are written as the version holds them, never stamped anew: a
version is GraFlo's own output, stamped when each run was emitted.

The schema is the version's own, or a given one whose tables equal the
version's (:meth:`~graflo.architecture.tables.version.VersionSchema.read_with`),
which may store them differently. Either takes the version's column types and
is initialized for the target's flavor.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import BaseModel

from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.layout import edge_table_name, vertex_table_name
from graflo.hq.bulk.database import RunDatabase
from graflo.hq.bulk.fold import FoldCounts
from graflo.hq.bulk.ledger import Phase
from graflo.hq.bulk.run import (
    dense_ids_for,
    edge_buckets_for,
    fold_staged,
    open_staging,
    write_folded,
)
from graflo.hq.bulk.stage import Stager
from graflo.hq.tables.read import iter_version
from graflo.hq.tables.store import TablesStore
from graflo.hq.write_prepare import WriteContext

if TYPE_CHECKING:
    from graflo.connections.bulk import BulkConfig
    from graflo.connections.onto import DBConfig
    from graflo.db.bulk import BulkCounts
    from graflo.hq.bulk.ledger import RunLedger
    from graflo.onto import DBType

PLAN_FILE = "load.json"


class LoadPlan(BaseModel):
    """The version a bulk load in a staging directory writes, kept to resume it."""

    root: str
    snapshot_id: str


def load_schema(
    store: TablesStore,
    snapshot_id: str,
    flavor: DBType,
    schema: Schema | None = None,
) -> Schema:
    """The schema a load of version *snapshot_id* writes under, for *flavor*.

    The version's own schema when *schema* is None; otherwise *schema*, once
    its tables are checked equal to the version's. Either has the version's
    column types pinned.

    Raises:
        ValueError: *schema* gives other tables than the version holds.
    """
    version = store.version_schema(snapshot_id)
    if schema is not None:
        try:
            version = version.read_with(schema)
        except ValueError as exc:
            raise ValueError(
                f"the schema does not give the tables of version {snapshot_id}: {exc}"
            ) from None
    return version.pinned(flavor)


def load_bulk(
    schema: Schema,
    store: TablesStore,
    snapshot_id: str,
    conn_conf: DBConfig,
    staging_dir: Path,
    *,
    recreate: bool = False,
) -> BulkCounts:
    """Write version *snapshot_id* into the empty target *conn_conf* in bulk.

    Resumable: given the same *staging_dir* again, a stopped load writes only
    what it had not committed.

    Raises:
        ValueError: The staging directory holds another run or another
            version's load; staging dropped rows of the version; or, from the
            writer, the target has no bulk writer or already holds a schema.
        BulkVerifyError: The target's counts differ from the version's.
    """
    from graflo.connections.bulk import BulkConfig

    staging_dir = Path(staging_dir)
    ledger = open_staging(staging_dir, "load")
    _check_plan(staging_dir, store, snapshot_id)
    cfg = conn_conf.bulk or BulkConfig()
    stage_version(
        schema,
        store,
        snapshot_id,
        conn_conf.connection_type,
        staging_dir,
        ledger,
        cfg,
        dense_ids=dense_ids_for(conn_conf),
        edge_buckets=edge_buckets_for(conn_conf, cfg),
    )
    return write_folded(schema, conn_conf, staging_dir, ledger, cfg, recreate=recreate)


def stage_version(
    schema: Schema,
    store: TablesStore,
    snapshot_id: str,
    flavor: DBType,
    staging_dir: Path,
    ledger: RunLedger,
    cfg: BulkConfig,
    *,
    dense_ids: bool,
    edge_buckets: int | None,
) -> FoldCounts:
    """Stage version *snapshot_id* under *flavor* and fold it, as a bulk load writes it.

    Staging derives every value the flavor stores (keys, names, relation
    attributes); the fold must keep every row, since a version is folded.
    A resumed run reuses what was staged and folded.

    Raises:
        ValueError: Staging dropped or merged rows of the version.
    """
    if not ledger.has(Phase.STAGED):
        stager = Stager(schema, WriteContext.for_flavor(schema, flavor), staging_dir)
        for batch, gc in enumerate(iter_version(store, snapshot_id, cfg.chunk_size)):
            stager.stage(gc, (0, 0, batch, 0), copy_reserved=True)
        ledger.mark(Phase.STAGED)
    with RunDatabase.for_staging(staging_dir, cfg) as database:
        counts = fold_staged(
            staging_dir,
            ledger,
            database,
            dense_ids=dense_ids,
            edge_buckets=edge_buckets,
        )
    _check_kept(store, snapshot_id, counts, staging_dir)
    return counts


def load_upsert(
    schema: Schema,
    store: TablesStore,
    snapshot_id: str,
    conn_conf: DBConfig,
    *,
    batch_size: int,
) -> None:
    """Upsert version *snapshot_id* into *conn_conf*, every vertex table first.

    A field null in the version is not written, so a value the target holds
    for it stays.
    """
    from graflo.architecture.contract.ingestion.model import IngestionModel
    from graflo.db.manager import write_run
    from graflo.hq.db_writer import DBWriter

    ingestion_model = IngestionModel(resources=[])
    ingestion_model.finish_init(schema.core_schema)
    writer = DBWriter(schema=schema, ingestion_model=ingestion_model)

    async def write_all() -> None:
        for gc in iter_version(store, snapshot_id, batch_size):
            await writer._write_trusted_copy(gc, conn_conf)

    with write_run(conn_conf, schema):
        try:
            asyncio.run(write_all())
        finally:
            writer.close()


def holds_a_graph(schema: Schema, conn_conf: DBConfig) -> bool:
    """Whether *conn_conf* holds a vertex of one of *schema*'s types.

    An upsert load into such a target leaves it holding the version and what
    it held before, which is no version of the store.
    """
    from graflo.db.manager import ConnectionManager

    vc = WriteContext.for_flavor(
        schema, conn_conf.connection_type
    ).db_aware.vertex_config
    with ConnectionManager(connection_config=conn_conf) as db:
        return any(
            db.fetch_docs(vc.vertex_dbname(vertex), limit=1)
            for vertex in schema.core_schema.vertex_config.vertex_set
        )


def _check_plan(staging_dir: Path, store: TablesStore, snapshot_id: str) -> None:
    """Keep the version this load writes; refuse a resume that names another."""
    path = staging_dir / PLAN_FILE
    plan = LoadPlan(root=str(store.root), snapshot_id=snapshot_id)
    if path.exists():
        kept = LoadPlan.model_validate_json(path.read_text())
        if kept != plan:
            raise ValueError(
                f"staging directory {staging_dir} holds a load of version "
                f"{kept.snapshot_id} from {kept.root}; a load of another "
                "version needs its own directory"
            )
        return
    path.write_text(plan.model_dump_json())


def _check_kept(
    store: TablesStore, snapshot_id: str, counts: FoldCounts, staging_dir: Path
) -> None:
    """Refuse a load whose staging dropped or merged rows of the version."""
    snapshot = store.snapshot(snapshot_id)
    expected = {
        **{("vertex", name): t.rows for name, t in snapshot.vertices.items()},
        **{("edge", name): t.rows for name, t in snapshot.edges.items()},
    }
    found: dict[tuple[str, str], int] = {}
    for run in counts.runs:
        if run.type.kind == "vertex":
            key = ("vertex", vertex_table_name(str(run.type.name)))
        else:
            assert run.type.edge_id is not None
            key = ("edge", edge_table_name(run.type.edge_id))
        found[key] = found.get(key, 0) + run.folded
    lost = [
        f"{kind} {name}: {rows} in the version, {found.get((kind, name), 0)} staged"
        for (kind, name), rows in sorted(expected.items())
        if found.get((kind, name), 0) != rows
    ]
    if lost:
        raise ValueError(
            f"staging version {snapshot_id} did not keep every row ("
            + "; ".join(lost)
            + f"); the rejects are under {staging_dir}"
        )


__all__ = [
    "LoadPlan",
    "holds_a_graph",
    "load_bulk",
    "load_schema",
    "load_upsert",
    "stage_version",
]
