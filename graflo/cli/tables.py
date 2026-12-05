"""``graflo tables``: work with a graph-tables store.

``load`` writes a version into a database: by upsert by default, or with
``--bulk`` into an empty target through its bulk writer. ``diff`` counts what
changed between two versions. ``apply`` brings a database from the version it
holds to another, writing only what changed. ``ddl`` prints the SQL/PGQ
statements that mount a version as a property graph in DuckDB or BigQuery.

ROOT is a local directory or an ``s3://bucket/prefix`` URL; ``--storage-path``
names the endpoint and credentials of an ``s3://`` root, which otherwise come
from boto3's standard chain (``AWS_*`` variables, profiles, roles).
"""

from __future__ import annotations

import logging
import pathlib
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

import click
from suthing import FileHandle

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema.document import Schema
from graflo.connections.onto import DBConfig

if TYPE_CHECKING:
    from graflo.connections.sources import FilesConnConfig
    from graflo.hq.tables.store import TablesStore


def _store_argument(command: Callable[..., Any]) -> Callable[..., Any]:
    """ROOT and ``--storage-path``, which together name a graph-tables store."""
    command = click.option(
        "--storage-path",
        type=click.Path(exists=True, dir_okay=False, path_type=pathlib.Path),
        default=None,
        help=(
            "A files connection (YAML: endpoint_url, region, access_key_id, "
            "secret_access_key) for an s3:// ROOT."
        ),
    )(command)
    return click.argument("root")(command)


@click.group()
def tables() -> None:
    """Graph tables: the graph kept as versioned Parquet tables."""


@tables.command()
@_store_argument
@click.argument("snapshot_id", required=False)
@click.option(
    "--target-path",
    type=click.Path(exists=True, path_type=pathlib.Path),
    required=True,
    help="The database to load into.",
)
@click.option(
    "--schema-path",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default=None,
    help=(
        "A manifest to load under instead of the version's own schema; it must "
        "give the version's tables, and may store them differently."
    ),
)
@click.option(
    "--bulk",
    is_flag=True,
    help="Load an empty target through its bulk writer; needs --staging-dir.",
)
@click.option(
    "--staging-dir",
    type=click.Path(path_type=pathlib.Path),
    default=None,
    help="Bulk only: a new directory, or the one of a stopped load to resume it.",
)
@click.option(
    "--recreate",
    is_flag=True,
    help="Bulk only: drop the target's schema first instead of refusing it.",
)
@click.option(
    "--batch-size", type=int, default=10_000, help="Upsert only: rows per write."
)
def load(
    root: str,
    snapshot_id: str | None,
    target_path: pathlib.Path,
    schema_path: pathlib.Path | None,
    bulk: bool,
    staging_dir: pathlib.Path | None,
    recreate: bool,
    batch_size: int,
    storage_path: pathlib.Path | None,
) -> None:
    """Load version SNAPSHOT_ID (the latest when omitted) of the store ROOT.

    By upsert, the target's schema must be defined already. The store records
    which version the target then holds.

    Example:
        graflo tables load /data/graph --target-path neo4j.yaml \\
            --bulk --staging-dir /data/staging/load-1
    """
    from graflo.hq.graph_engine import GraphEngine

    logging.basicConfig(level=logging.INFO)
    if not bulk and (staging_dir is not None or recreate):
        raise click.UsageError("--staging-dir and --recreate need --bulk")
    if bulk and staging_dir is None:
        raise click.UsageError("--bulk needs --staging-dir")
    conn_conf = _target(target_path)
    schema = _schema(schema_path)
    try:
        loaded = GraphEngine().load_version(
            store_root(root, storage_path),
            conn_conf,
            snapshot_id,
            schema=schema,
            mode="bulk" if bulk else "upsert",
            staging_dir=staging_dir,
            batch_size=batch_size,
            recreate_schema=recreate,
        )
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(f"loaded version {loaded}")


@tables.command()
@_store_argument
@click.option(
    "--source-path",
    type=click.Path(exists=True, path_type=pathlib.Path),
    required=True,
    help="The database to export.",
)
@click.option(
    "--staging-dir",
    type=click.Path(path_type=pathlib.Path),
    required=True,
    help="A new directory, or the one of a stopped export to resume it.",
)
@click.option(
    "--schema-path",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default=None,
    help=(
        "The manifest the database was written under; by default the schema "
        "of the version the store records the database holds."
    ),
)
@click.option("--page-size", type=int, default=10_000, help="Rows read per page.")
def export(
    root: str,
    source_path: pathlib.Path,
    staging_dir: pathlib.Path,
    schema_path: pathlib.Path | None,
    page_size: int,
    storage_path: pathlib.Path | None,
) -> None:
    """Write what a database holds as a new version of the store ROOT.

    The store then records that the database holds the version, so a later
    `graflo tables apply` brings it up to date from there.

    Example:
        graflo tables export /data/graph --source-path neo4j.yaml \\
            --staging-dir /data/staging/export-1
    """
    from graflo.hq.graph_engine import GraphEngine

    logging.basicConfig(level=logging.INFO)
    conn_conf = DBConfig.from_dict(FileHandle.load(source_path))
    try:
        exported = GraphEngine().export_version(
            store_root(root, storage_path),
            conn_conf,
            staging_dir,
            schema=_schema(schema_path),
            page_size=page_size,
        )
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(f"exported version {exported}")


@tables.command()
@_store_argument
@click.argument("a")
@click.argument("b", required=False)
@click.option(
    "--out",
    type=click.Path(file_okay=False, path_type=pathlib.Path),
    default=None,
    help=(
        "A new or empty directory: write the inserted, updated and deleted "
        "rows there as Parquet, with diff.yaml."
    ),
)
def diff(
    root: str,
    a: str,
    b: str | None,
    out: pathlib.Path | None,
    storage_path: pathlib.Path | None,
) -> None:
    """Count what changed from version A to version B (the latest when omitted).

    Prints diff.yaml: per table, the rows inserted, updated and deleted.

    Example:
        graflo tables diff /data/graph 20261201T101500Z-3f9a --out /tmp/changes
    """
    from graflo.hq.tables.diff import diff_versions

    store = _existing_store(root, storage_path)
    found = b or store.latest()
    if found is None:
        raise click.ClickException(f"the store {store.root} holds no version")
    try:
        result = diff_versions(store, a, found, out=out)
    except (ValueError, FileNotFoundError) as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(result.dumps(), nl=False)


@tables.command()
@_store_argument
@click.argument("snapshot_id", required=False)
@click.option(
    "--target-path",
    type=click.Path(exists=True, path_type=pathlib.Path),
    required=True,
    help="The database to bring up to date.",
)
@click.option(
    "--from",
    "base",
    default=None,
    help="The version the target holds; checked against the store's record.",
)
@click.option(
    "--assume-holds",
    default=None,
    help=(
        "The version the target holds, taken without checking the store's "
        "record: for a target written outside its loads and applies."
    ),
)
@click.option(
    "--schema-path",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default=None,
    help=(
        "A manifest to write under instead of the version's own schema; it "
        "must give the version's tables."
    ),
)
@click.option("--batch-size", type=int, default=10_000, help="Rows per write.")
def apply(
    root: str,
    snapshot_id: str | None,
    target_path: pathlib.Path,
    base: str | None,
    assume_holds: str | None,
    schema_path: pathlib.Path | None,
    batch_size: int,
    storage_path: pathlib.Path | None,
) -> None:
    """Bring the target from the version it holds to SNAPSHOT_ID (the latest when omitted).

    Writes only what changed between the two versions, then records that the
    target holds SNAPSHOT_ID. The version it holds is the one the store
    recorded at its last load or apply into it.

    Example:
        graflo tables apply /data/graph --target-path neo4j.yaml
    """
    from graflo.hq.graph_engine import GraphEngine

    logging.basicConfig(level=logging.INFO)
    if base is not None and assume_holds is not None:
        raise click.UsageError("--from and --assume-holds are exclusive")
    conn_conf = _target(target_path)
    try:
        result = GraphEngine().apply_version(
            store_root(root, storage_path),
            conn_conf,
            snapshot_id,
            base=assume_holds or base,
            assume_holds=assume_holds is not None,
            schema=_schema(schema_path),
            batch_size=batch_size,
        )
    except (ValueError, FileNotFoundError) as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(result.dumps(), nl=False)
    click.echo(f"applied version {result.a} -> {result.b}")


@tables.command()
@_store_argument
@click.argument("snapshot_id", required=False)
@click.option(
    "--dialect",
    type=click.Choice(["duckpgq", "bigquery"]),
    required=True,
    help="duckpgq: views over the Parquet files; bigquery: external tables.",
)
@click.option(
    "--location",
    default=None,
    help=(
        "Where the store's root is read from, if not its local directory: for "
        "BigQuery the gs:// prefix the store was copied to."
    ),
)
@click.option(
    "--dataset", default=None, help="BigQuery only: the dataset to create in."
)
@click.option(
    "--graph", default=None, help="The graph's name; the schema's by default."
)
def ddl(
    root: str,
    snapshot_id: str | None,
    dialect: str,
    location: str | None,
    dataset: str | None,
    graph: str | None,
    storage_path: pathlib.Path | None,
) -> None:
    """Print the statements that mount version SNAPSHOT_ID (the latest when omitted) as a graph.

    Example:
        graflo tables ddl /data/graph --dialect duckpgq | duckdb graph.db
    """
    from graflo.hq.tables.ddl import version_ddl

    store = _existing_store(root, storage_path)
    found = snapshot_id or store.latest()
    if found is None:
        raise click.ClickException(f"the store {store.root} holds no version")
    try:
        text = version_ddl(
            store,
            found,
            "bigquery" if dialect == "bigquery" else "duckpgq",
            location=location,
            graph=graph,
            dataset=dataset,
        )
    except (ValueError, FileNotFoundError) as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(text, nl=False)


@tables.command()
@_store_argument
@click.argument("snapshot_id", required=False)
@click.option(
    "--target",
    type=click.Choice(["neo4j", "arango", "tigergraph"]),
    required=True,
    help=(
        "neo4j: neo4j-admin full import; arango: arangoimport; "
        "tigergraph: loading jobs over local files."
    ),
)
@click.option(
    "--out",
    type=click.Path(path_type=pathlib.Path),
    required=True,
    help="A new or empty directory for the bundle.",
)
@click.option(
    "--database",
    default=None,
    help="The database or graph to create; the schema's namespace by default.",
)
@click.option(
    "--schema-path",
    type=click.Path(exists=True, path_type=pathlib.Path),
    default=None,
    help="A manifest whose schema stores the version's tables differently.",
)
@click.option(
    "--staging-dir",
    type=click.Path(path_type=pathlib.Path),
    default=None,
    help=(
        "A new directory to stage in, kept, or the one of a stopped bundle to "
        "resume it; one inside --out by default."
    ),
)
def bundle(
    root: str,
    snapshot_id: str | None,
    target: str,
    out: pathlib.Path,
    database: str | None,
    schema_path: pathlib.Path | None,
    staging_dir: pathlib.Path | None,
    storage_path: pathlib.Path | None,
) -> None:
    """Write version SNAPSHOT_ID (the latest when omitted) as files a database's importer reads.

    The bundle holds the graph a bulk load writes, with the scripts that
    create its schema and indexes; bundle.yaml lists the steps to run.

    Example:
        graflo tables bundle /data/graph --target neo4j --out /data/bundle-neo4j
    """
    from graflo.hq.tables.bundles import BundleTarget, write_bundle

    store = _existing_store(root, storage_path)
    found = snapshot_id or store.latest()
    if found is None:
        raise click.ClickException(f"the store {store.root} holds no version")
    try:
        manifest = write_bundle(
            store,
            found,
            cast("BundleTarget", target),
            out,
            schema=_schema(schema_path),
            database=database,
            staging_dir=staging_dir,
        )
    except (ValueError, FileNotFoundError) as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(f"Wrote a {target} bundle of version {found} to {out}; then run:")
    for step in manifest.steps:
        click.echo(f"  {step}")


@tables.command()
@_store_argument
@click.option(
    "--run",
    "run",
    required=True,
    help="The run holding the lock, as the refusal names it.",
)
def unlock(root: str, run: str, storage_path: pathlib.Path | None) -> None:
    """Clear the lock of a run that died holding it.

    A run holds the store's lock while it writes a version and releases it
    when it ends; a process killed mid-run leaves it behind, and the next run
    is refused naming it. Clear it only when that run is no longer running.

    Example:
        graflo tables unlock /data/graph --run 20261204T101500Z-3f9a
    """
    from graflo.hq.tables.lock import unlock as clear

    store = _existing_store(root, storage_path)
    try:
        cleared = clear(store, run)
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(
        f"cleared the lock of run {cleared.run} (host {cleared.host}, pid {cleared.pid})"
    )


def _target(path: pathlib.Path) -> DBConfig:
    conn_conf = DBConfig.from_dict(FileHandle.load(path))
    if not conn_conf.can_be_target():
        raise click.UsageError(
            f"--target-path names a {conn_conf.connection_type.value} connection, "
            "which cannot be a target."
        )
    return conn_conf


def _schema(path: pathlib.Path | None) -> Schema | None:
    if path is None:
        return None
    manifest = GraphManifest.from_config(FileHandle.load(path))
    manifest.finish_init()
    return manifest.require_schema()


def store_root(root: str, storage_path: pathlib.Path | None) -> str | FilesConnConfig:
    """A store ROOT, with the endpoint and credentials of ``--storage-path`` when given."""
    if storage_path is None:
        return root
    from graflo.connections.sources import FilesConnConfig

    settings = dict(FileHandle.load(storage_path) or {})
    named = settings.pop("root", None)
    if named is not None and str(named).rstrip("/") != root.rstrip("/"):
        raise click.UsageError(f"--storage-path names the root {named}, not {root}")
    try:
        conf = FilesConnConfig(root=root, **settings)
    except ValueError as exc:
        raise click.UsageError(f"--storage-path: {exc}") from exc
    if not conf.is_s3:
        raise click.UsageError("--storage-path applies to an s3:// ROOT only")
    return conf


def _existing_store(root: str, storage_path: pathlib.Path | None) -> TablesStore:
    from graflo.hq.tables.store import TablesStore

    try:
        return TablesStore(store_root(root, storage_path)).open(create=False)
    except (ValueError, FileNotFoundError) as exc:
        raise click.ClickException(str(exc)) from exc
