"""``graflo tables``: work with a graph-tables store.

``list`` shows the live versions; ``drop`` removes versions from the catalog,
``gc`` deletes the files no live version references, and ``verify`` checks
the store. ``load`` writes a version into a database: by upsert by default,
or with ``--bulk`` into an empty target through its bulk writer. ``diff``
counts what changed between two versions. ``apply`` brings databases from
the versions they hold to another, writing only what changed. ``extend``
adds types and properties to the store's schema. ``export`` writes
what a database holds as a version. ``ddl`` prints the SQL/PGQ statements
that mount a version as a property graph in DuckDB or BigQuery; ``bundle``
writes a version as files a database's importer reads.

Every command goes through :class:`~graflo.hq.tables.api.GraphTables`.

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

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema.document import Schema
from graflo.cli.io import load_document
from graflo.connections.abilities import ConnectionAbility
from graflo.connections.onto import DBConfig

if TYPE_CHECKING:
    from graflo.architecture.tables.manifest import VersionDiff
    from graflo.connections.sources import FilesConnConfig
    from graflo.hq.tables.api import GraphTables
    from graflo.hq.tables.bundles import BundleTarget

#: What a store operation raises for a refusal the user can act on.
_REFUSED = (ValueError, FileNotFoundError)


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


@tables.command(name="list")
@_store_argument
def list_versions(root: str, storage_path: pathlib.Path | None) -> None:
    """List the live versions of the store ROOT, oldest first; * marks the head.

    Example:
        graflo tables list /data/graph
    """
    try:
        found = _tables(root, storage_path).versions()
    except _REFUSED as exc:
        raise click.ClickException(str(exc)) from exc
    for info in found:
        held = f"  held by {', '.join(info.targets)}" if info.targets else ""
        click.echo(
            f"{'*' if info.head else ' '} {info.id}  {info.kind:<6}  "
            f"parent {info.parent or '-':<21}  {info.vertices} vertices, "
            f"{info.edges} edges{held}"
        )


@tables.command()
@_store_argument
@click.argument("snapshot_ids", nargs=-1)
@click.option(
    "--keep",
    type=click.IntRange(min=1),
    default=None,
    help=(
        "Drop every version but the newest N instead of naming them; a version "
        "a target holds is kept."
    ),
)
@click.option(
    "--forget-targets",
    is_flag=True,
    help="Drop a named version a target holds, and forget what the target holds.",
)
def drop(
    root: str,
    snapshot_ids: tuple[str, ...],
    keep: int | None,
    forget_targets: bool,
    storage_path: pathlib.Path | None,
) -> None:
    """Drop versions SNAPSHOT_IDS of the store ROOT from its catalog.

    No file is deleted: a later version may reference a dropped one's tables.
    `graflo tables gc` deletes the files no live version references. The head
    is never dropped.

    Example:
        graflo tables drop /data/graph --keep 5
    """
    if bool(snapshot_ids) == (keep is not None):
        raise click.UsageError("name the versions to drop, or give --keep")
    try:
        result = _tables(root, storage_path).drop(
            list(snapshot_ids) or None, keep=keep, forget_targets=forget_targets
        )
    except _REFUSED as exc:
        raise click.ClickException(str(exc)) from exc
    for snapshot_id in result.dropped:
        click.echo(f"dropped {snapshot_id}")
    for snapshot_id, targets in result.kept_for_targets.items():
        click.echo(f"kept {snapshot_id}: held by {', '.join(targets)}")
    for target in result.forgotten_targets:
        click.echo(f"forgot what target {target} holds")


@tables.command()
@_store_argument
@click.option(
    "--schema-path",
    type=click.Path(exists=True, path_type=pathlib.Path),
    required=True,
    help="The manifest whose schema the store is extended to.",
)
def extend(
    root: str, schema_path: pathlib.Path, storage_path: pathlib.Path | None
) -> None:
    """Add types and properties to the store ROOT, keeping its rows.

    Commits the latest version's rows under the schema of --schema-path, which
    may only add vertex types, edges and properties. A run under that schema
    then writes on the new version, and `graflo tables apply` extends each
    target's schema before it writes.

    Example:
        graflo tables extend /data/graph --schema-path manifest.yaml
    """
    schema = _schema(schema_path)
    assert schema is not None
    try:
        version = _tables(root, storage_path).extend(schema)
    except _REFUSED as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(version)


@tables.command()
@_store_argument
@click.option(
    "--dry-run", is_flag=True, help="List the files that would go; delete none."
)
def gc(root: str, dry_run: bool, storage_path: pathlib.Path | None) -> None:
    """Delete the files under ROOT that no live version references.

    Takes the store's lease, so it waits for no run: one that holds the store
    makes it refuse. A stopped run whose files it deletes writes them again
    when it resumes.

    Example:
        graflo tables gc /data/graph --dry-run
    """
    from graflo.hq.tables.api import StoreLockedError

    try:
        result = _tables(root, storage_path).gc(dry_run=dry_run)
    except (*_REFUSED, StoreLockedError) as exc:
        raise click.ClickException(str(exc)) from exc
    for path in result.deleted:
        click.echo(f"{'would delete' if dry_run else 'deleted'} {path}")
    click.echo(
        f"{len(result.deleted)} files {'unreferenced' if dry_run else 'deleted'}, "
        f"{result.live_files} referenced by live versions"
    )


@tables.command()
@_store_argument
@click.option(
    "--digests",
    is_flag=True,
    help="Also hash every part and compare with snapshot.yaml; reads the whole store.",
)
def verify(root: str, digests: bool, storage_path: pathlib.Path | None) -> None:
    """Check the store ROOT; exit 1 listing what is wrong.

    Checks the catalog, every live version's snapshot.yaml and schema.yaml,
    each part's row count and column types from its Parquet footer, and that
    every watermark names a live version.

    Example:
        graflo tables verify /data/graph --digests
    """
    findings = _tables(root, storage_path).verify(digests=digests)
    for finding in findings:
        click.echo(str(finding))
    if findings:
        raise click.exceptions.Exit(1)
    click.echo("ok")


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
    logging.basicConfig(level=logging.INFO)
    if not bulk and (staging_dir is not None or recreate):
        raise click.UsageError("--staging-dir and --recreate need --bulk")
    if bulk and staging_dir is None:
        raise click.UsageError("--bulk needs --staging-dir")
    conn_conf = _target(target_path)
    schema = _schema(schema_path)
    try:
        loaded = _tables(root, storage_path).load(
            conn_conf,
            snapshot_id,
            schema=schema,
            mode="bulk" if bulk else "upsert",
            staging_dir=staging_dir,
            batch_size=batch_size,
            recreate_schema=recreate,
        )
    except _REFUSED as exc:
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
    logging.basicConfig(level=logging.INFO)
    conn_conf = DBConfig.from_dict(load_document(source_path))
    try:
        exported = _tables(root, storage_path).export(
            conn_conf,
            staging_dir,
            schema=_schema(schema_path),
            page_size=page_size,
        )
    except _REFUSED as exc:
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
    try:
        result = _tables(root, storage_path).diff(a, b, out=out)
    except _REFUSED as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(result.dumps(), nl=False)


@tables.command()
@_store_argument
@click.argument("snapshot_id", required=False)
@click.option(
    "--target-path",
    "target_paths",
    type=click.Path(exists=True, path_type=pathlib.Path),
    required=True,
    multiple=True,
    help="A database to bring up to date; repeat it for several.",
)
@click.option(
    "--from",
    "base",
    default=None,
    help=(
        "The version the target holds; checked against the store's record. "
        "One target only."
    ),
)
@click.option(
    "--assume-holds",
    default=None,
    help=(
        "The version the target holds, taken without checking the store's "
        "record: for a target written outside its loads and applies. One "
        "target only."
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
    target_paths: tuple[pathlib.Path, ...],
    base: str | None,
    assume_holds: str | None,
    schema_path: pathlib.Path | None,
    batch_size: int,
    storage_path: pathlib.Path | None,
) -> None:
    """Bring each target from the version it holds to SNAPSHOT_ID (the latest when omitted).

    Writes only what changed between the two versions, then records that the
    target holds SNAPSHOT_ID. The version a target holds is the one the store
    recorded at its last load or apply into it; an empty target is filled. With several targets, one
    that fails keeps its version and is reported, the others go on, and the
    command exits with an error.

    Example:
        graflo tables apply /data/graph --target-path neo4j.yaml --target-path falkordb.yaml
    """
    from graflo.hq.tables.api import TargetsNotApplied

    logging.basicConfig(level=logging.INFO)
    if base is not None and assume_holds is not None:
        raise click.UsageError("--from and --assume-holds are exclusive")
    if len(target_paths) > 1 and (base is not None or assume_holds is not None):
        raise click.UsageError(
            "--from and --assume-holds name what one target holds; give one "
            "--target-path with them"
        )
    store = _tables(root, storage_path)
    targets = [_target(path) for path in target_paths]
    if base is not None or assume_holds is not None:
        try:
            result = store.apply(
                targets[0],
                snapshot_id,
                base=assume_holds or base,
                assume_holds=assume_holds is not None,
                schema=_schema(schema_path),
                batch_size=batch_size,
            )
        except _REFUSED as exc:
            raise click.ClickException(str(exc)) from exc
        click.echo(result.dumps(), nl=False)
        click.echo(_applied(result))
        return
    failed: TargetsNotApplied | None = None
    try:
        results = store.apply_all(
            targets, snapshot_id, schema=_schema(schema_path), batch_size=batch_size
        )
    except TargetsNotApplied as exc:
        failed, results = exc, exc.results
    except _REFUSED as exc:
        raise click.ClickException(str(exc)) from exc
    for path, applied in zip(target_paths, results, strict=True):
        if applied.diff is None:
            click.echo(f"{path}: not applied: {applied.error}", err=True)
            continue
        click.echo(applied.diff.dumps(), nl=False)
        click.echo(f"{path}: {_applied(applied.diff)}")
    if failed is not None:
        raise click.ClickException(failed.message) from failed


@tables.command()
@_store_argument
@click.argument("snapshot_id", required=False)
@click.option(
    "--dialect",
    type=click.Choice(["duckpgq", "bigquery"]),
    required=True,
    help="duckpgq: DuckDB tables read from the Parquet files; bigquery: external tables.",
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
    try:
        text = _tables(root, storage_path).ddl(
            snapshot_id,
            dialect="bigquery" if dialect == "bigquery" else "duckpgq",
            location=location,
            graph=graph,
            dataset=dataset,
        )
    except _REFUSED as exc:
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
    store = _tables(root, storage_path)
    try:
        found = store.snapshot(snapshot_id).id
        manifest = store.bundle(
            cast("BundleTarget", target),
            out,
            found,
            schema=_schema(schema_path),
            database=database,
            staging_dir=staging_dir,
        )
    except _REFUSED as exc:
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
    help="The run holding the lease, as the refusal names it.",
)
def unlock(root: str, run: str, storage_path: pathlib.Path | None) -> None:
    """Clear the lease of a run that died holding it.

    A run holds the store's lease while it writes a version, renews it while
    it works and releases it when it ends; the lease of a process killed
    mid-run expires by itself. Clear it sooner only when that run is no
    longer running.

    Example:
        graflo tables unlock /data/graph --run 20261204T101500Z-3f9a
    """
    try:
        cleared = _tables(root, storage_path).unlock(run)
    except _REFUSED as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(
        f"cleared the lease of run {cleared.run} (host {cleared.host}, pid {cleared.pid})"
    )


def _applied(diff: VersionDiff) -> str:
    if diff.a is None:
        return f"filled with version {diff.b}"
    return f"applied version {diff.a} -> {diff.b}"


def _target(path: pathlib.Path) -> DBConfig:
    conn_conf = DBConfig.from_dict(load_document(path))
    if ConnectionAbility.WRITE_GRAPH not in conn_conf.abilities:
        raise click.UsageError(
            f"--target-path names a {conn_conf.connection_type.value} connection, "
            "which cannot be a target: it does not declare write_graph."
        )
    return conn_conf


def _schema(path: pathlib.Path | None) -> Schema | None:
    if path is None:
        return None
    manifest = GraphManifest.from_config(load_document(path))
    manifest.finish_init()
    return manifest.require_schema()


def store_root(root: str, storage_path: pathlib.Path | None) -> str | FilesConnConfig:
    """A store ROOT, with the endpoint and credentials of ``--storage-path`` when given."""
    if storage_path is None:
        return root
    from graflo.connections.sources import FilesConnConfig

    settings = dict(load_document(storage_path) or {})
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


def _tables(root: str, storage_path: pathlib.Path | None) -> GraphTables:
    from graflo.hq.graph_engine import GraphEngine

    try:
        return GraphEngine().tables(store_root(root, storage_path))
    except _REFUSED as exc:
        raise click.ClickException(str(exc)) from exc
