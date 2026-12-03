"""Import bundles: a graph-tables version as files a database's own importer reads.

A bundle is written by the path a bulk load takes (:mod:`graflo.hq.tables.load`):
the version is staged under the target's flavor and folded, and the chunks the
target's online bulk writer would receive are written to files instead. So a
bundle holds the graph the online bulk load writes, with the same names, keys
and derived values, plus the scripts that create its schema and indexes.
GraFlo never runs the importer.

Targets: ``neo4j`` (``neo4j-admin database import full``), ``arango``
(``arangoimport``) and ``tigergraph`` (loading jobs over local files).
"""

from __future__ import annotations

import shutil
from contextlib import nullcontext
from pathlib import Path
from typing import Literal, get_args

from graflo.architecture.schema import Schema
from graflo.connections.bulk import BulkConfig
from graflo.hq.bulk.run import open_staging, write_folded_to
from graflo.hq.tables.bundles.arango import ArangoBundle
from graflo.hq.tables.bundles.base import (
    BUNDLE_FILE,
    BundleManifest,
    BundleWriter,
    edge_label,
)
from graflo.hq.tables.bundles.neo4j import Neo4jBundle
from graflo.hq.tables.bundles.tigergraph import TigerGraphBundle
from graflo.hq.tables.load import load_schema, stage_version
from graflo.hq.tables.store import TablesStore, graflo_version

BundleTarget = Literal["neo4j", "arango", "tigergraph"]
TARGETS: tuple[BundleTarget, ...] = get_args(BundleTarget)

_WRITERS: dict[str, type[BundleWriter]] = {
    "neo4j": Neo4jBundle,
    "arango": ArangoBundle,
    "tigergraph": TigerGraphBundle,
}


def _empty(directory: Path, what: str) -> None:
    if directory.exists() and any(directory.iterdir()):
        raise ValueError(
            f"{what} {directory} holds files; give a new or empty directory"
        )


def write_bundle(
    store: TablesStore,
    snapshot_id: str,
    target: BundleTarget,
    out: Path,
    *,
    schema: Schema | None = None,
    database: str | None = None,
    staging_dir: Path | None = None,
    cfg: BulkConfig | None = None,
) -> BundleManifest:
    """Write version *snapshot_id* under *out* as a bundle for *target*.

    Args:
        store: The graph-tables store.
        snapshot_id: The version.
        target: The importer the bundle is for.
        out: A new or empty directory.
        schema: Stores the version's tables differently (``load_schema``);
            the version's own schema by default.
        database: The database or graph the bundle creates; the schema's
            namespace for the target by default, as the online load resolves it.
        staging_dir: A new or empty directory to stage in, kept afterwards;
            by default one inside *out*, removed once the bundle is written.
        cfg: Chunk size of the staging pass.

    Returns:
        What ``bundle.yaml`` holds, written last.

    Raises:
        ValueError: *out* or *staging_dir* holds files, *target* is unknown,
            *schema* gives other tables, or a value or name cannot be carried
            by the target's import format.
    """
    writer_cls = _WRITERS.get(target)
    if writer_cls is None:
        raise ValueError(f"no bundle for {target!r}; one of {list(TARGETS)}")
    out = Path(out)
    _empty(out, "bundle directory")
    store.snapshot(snapshot_id)
    flavor = writer_cls.flavor
    chosen = load_schema(store, snapshot_id, flavor, schema)
    name = database or chosen.effective_namespace(flavor)
    cfg = cfg or BulkConfig()

    own_staging = staging_dir is None
    staging = out / ".staging" if staging_dir is None else Path(staging_dir)
    _empty(staging, "staging directory")
    out.mkdir(parents=True, exist_ok=True)
    ledger = open_staging(staging, "bundle")
    stage_version(
        chosen,
        store,
        snapshot_id,
        flavor,
        staging,
        ledger,
        cfg,
        dense_ids=False,
        edge_buckets=None,
    )
    writer = writer_cls(out, name)
    counts = write_folded_to(
        chosen, flavor, staging, ledger, cfg, lambda: nullcontext(writer)
    )
    if own_staging:
        shutil.rmtree(staging)
    manifest = BundleManifest(
        target=target,
        snapshot_id=snapshot_id,
        database=name,
        graflo=graflo_version(),
        vertices=dict(counts.vertices),
        edges={edge_label(e): n for e, n in counts.edges.items()},
        files=list(writer.files),
        steps=writer.steps(),
    )
    (out / BUNDLE_FILE).write_text(manifest.dumps())
    return manifest


__all__ = ["TARGETS", "BundleManifest", "BundleTarget", "write_bundle"]
