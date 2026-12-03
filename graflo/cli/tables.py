"""``graflo tables``: work with a graph-tables store.

``load`` writes a version into a database: by upsert by default, or with
``--bulk`` into an empty target through its bulk writer. ``diff`` counts what
changed between two versions. ``apply`` brings a database from the version it
holds to another, writing only what changed. ``ddl`` prints the SQL/PGQ
statements that mount a version as a property graph in DuckDB or BigQuery.
"""

from __future__ import annotations

import logging
import pathlib

import click
from suthing import FileHandle

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema.document import Schema
from graflo.connections.onto import DBConfig


@click.group()
def tables() -> None:
    """Graph tables: the graph kept as versioned Parquet tables."""


@tables.command()
@click.argument("root", type=click.Path(path_type=pathlib.Path))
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
    root: pathlib.Path,
    snapshot_id: str | None,
    target_path: pathlib.Path,
    schema_path: pathlib.Path | None,
    bulk: bool,
    staging_dir: pathlib.Path | None,
    recreate: bool,
    batch_size: int,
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
            root,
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
@click.argument("root", type=click.Path(exists=True, path_type=pathlib.Path))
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
def diff(root: pathlib.Path, a: str, b: str | None, out: pathlib.Path | None) -> None:
    """Count what changed from version A to version B (the latest when omitted).

    Prints diff.yaml: per table, the rows inserted, updated and deleted.

    Example:
        graflo tables diff /data/graph 20261201T101500Z-3f9a --out /tmp/changes
    """
    from graflo.hq.tables.diff import diff_versions
    from graflo.hq.tables.store import TablesStore

    store = TablesStore(root).open()
    found = b or store.latest()
    if found is None:
        raise click.ClickException(f"the store {store.root} holds no version")
    try:
        result = diff_versions(store, a, found, out=out)
    except (ValueError, FileNotFoundError) as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(result.dumps(), nl=False)


@tables.command()
@click.argument("root", type=click.Path(exists=True, path_type=pathlib.Path))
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
    root: pathlib.Path,
    snapshot_id: str | None,
    target_path: pathlib.Path,
    base: str | None,
    assume_holds: str | None,
    schema_path: pathlib.Path | None,
    batch_size: int,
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
            root,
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
@click.argument("root", type=click.Path(exists=True, path_type=pathlib.Path))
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
    root: pathlib.Path,
    snapshot_id: str | None,
    dialect: str,
    location: str | None,
    dataset: str | None,
    graph: str | None,
) -> None:
    """Print the statements that mount version SNAPSHOT_ID (the latest when omitted) as a graph.

    Example:
        graflo tables ddl /data/graph --dialect duckpgq | duckdb graph.db
    """
    from graflo.hq.tables.ddl import version_ddl
    from graflo.hq.tables.store import TablesStore

    store = TablesStore(root).open()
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
