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

from pydantic import BaseModel

from graflo.architecture.evolution.hashing import schema_hash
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


#: The bundle a staging directory stages, kept to resume it.
PLAN_FILE = "bundle-plan.json"


class BundlePlan(BaseModel):
    """What a staging directory stages: one version, for one target, under one schema."""

    root: str
    snapshot_id: str
    target: str
    schema_hash: str


def _empty(directory: Path, what: str) -> None:
    if directory.exists() and any(directory.iterdir()):
        raise ValueError(
            f"{what} {directory} holds files; give a new or empty directory, "
            "or the staging directory of a stopped bundle to resume it"
        )


def _start(out: Path, staging: Path, plan: BundlePlan) -> None:
    """Begin a bundle in *out*, or resume the one *staging* holds.

    A resumed bundle keeps what was staged and folded, and writes its files
    again: what the stopped run wrote under *out* is removed first.

    Raises:
        ValueError: *staging* holds another bundle, or a new bundle's
            directories hold files.
    """
    path = staging / PLAN_FILE
    if path.exists():
        kept = BundlePlan.model_validate_json(path.read_text())
        if kept != plan:
            raise ValueError(
                f"staging directory {staging} holds a bundle of version "
                f"{kept.snapshot_id} for {kept.target} from {kept.root} under "
                "another schema or of another version; a new bundle needs its "
                "own directory"
            )
        if out.exists():
            for child in out.iterdir():
                if staging.resolve().is_relative_to(child.resolve()):
                    continue
                if child.is_dir():
                    shutil.rmtree(child)
                else:
                    child.unlink()
        return
    _empty(out, "bundle directory")
    _empty(staging, "staging directory")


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
        out: A new or empty directory, or the one of a stopped bundle.
        schema: Stores the version's tables differently (``load_schema``);
            the version's own schema by default.
        database: The database or graph the bundle creates; the schema's
            namespace for the target by default, as the online load resolves it.
        staging_dir: A new or empty directory to stage in, kept afterwards,
            or the one of a stopped bundle to resume it; by default one inside
            *out*, removed once the bundle is written.
        cfg: Chunk size of the staging pass.

    Returns:
        What ``bundle.yaml`` holds, written last.

    Raises:
        ValueError: *out* or *staging_dir* holds files but no stopped bundle
            of this version, target and schema, *target* is unknown,
            *schema* gives other tables, or a value or name cannot be carried
            by the target's import format.
    """
    writer_cls = _WRITERS.get(target)
    if writer_cls is None:
        raise ValueError(f"no bundle for {target!r}; one of {list(TARGETS)}")
    out = Path(out)
    store.snapshot(snapshot_id)
    flavor = writer_cls.flavor
    chosen = load_schema(store, snapshot_id, flavor, schema)
    name = database or chosen.effective_namespace(flavor)
    cfg = cfg or BulkConfig()

    own_staging = staging_dir is None
    staging = out / ".staging" if staging_dir is None else Path(staging_dir)
    plan = BundlePlan(
        root=str(store.root),
        snapshot_id=snapshot_id,
        target=target,
        schema_hash=schema_hash(chosen),
    )
    _start(out, staging, plan)
    out.mkdir(parents=True, exist_ok=True)
    ledger = open_staging(staging, "bundle")
    # Written once the ledger is: a staging directory holds a run first.
    (staging / PLAN_FILE).write_text(plan.model_dump_json())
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
