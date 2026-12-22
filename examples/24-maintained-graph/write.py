"""How do I keep a graph up to date from its sources?

Writes one file of article records into the graph-tables store
``artifacts/graph`` with the maintained manifest ``artifacts/manifest.yaml``,
then prints each article and its attachments as the new version holds them.
The first run defines the schema. Run it from this directory:

    uv run python write.py data/01-first.json
"""

from pathlib import Path

import click
import duckdb
import yaml
from suthing import FileHandle

from graflo import DataSourceFactory, DataSourceRegistry, GraphManifest
from graflo.connections import GraphTablesConfig
from graflo.hq import GraphEngine

STORE = Path("artifacts/graph")


@click.command()
@click.argument("records", type=click.Path(exists=True, dir_okay=False, path_type=Path))
def main(records: Path) -> None:
    """Write the article records in RECORDS as the next version of the store."""
    manifest = GraphManifest.from_config(FileHandle.load("artifacts/manifest.yaml"))
    manifest.finish_init()

    store = GraphTablesConfig(root=STORE)
    engine = GraphEngine(target_db_flavor=store.connection_type)
    tables = engine.tables(store.root)
    if not tables.exists() or tables.head() is None:
        engine.define_schema(manifest=manifest, target_db_config=store)

    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_file_data_source(path=records),
        resource_name="articles",
    )
    engine.ingest(
        manifest=manifest, target_db_config=store, data_source_registry=registry
    )
    click.echo(f"{records.name}: version {tables.head()}")
    show(tables.head())


def show(head: str | None) -> None:
    """Print each article of version *head* with the attachments it links to."""
    snapshot = yaml.safe_load(
        (STORE / "snapshots" / f"{head}" / "snapshot.yaml").read_text()
    )
    con = duckdb.connect()
    for kind in ("vertices", "edges"):
        for name, table in snapshot[kind].items():
            files = ", ".join(f"'{STORE / f['path']}'" for f in table["files"])
            con.execute(f'CREATE VIEW "{name}" AS FROM read_parquet([{files}])')
    if "Article" not in snapshot["vertices"]:
        return
    rows = con.sql(
        "SELECT a.article_id, a.title, list(t.url ORDER BY t.url)"
        " FILTER (WHERE t.url IS NOT NULL)"
        " FROM Article a"
        " LEFT JOIN Article__has_attachment__Attachment e"
        " ON e._src_article_id = a.article_id"
        " LEFT JOIN Attachment t ON t.id = e._dst_id"
        " GROUP BY ALL ORDER BY a.article_id"
    ).fetchall()
    for article_id, title, urls in rows:
        click.echo(f"  {article_id}  {title!r}  {', '.join(urls)}")
    [(stored,)] = con.sql("SELECT count(*) FROM Attachment").fetchall()
    click.echo(f"  attachments stored: {stored}")


if __name__ == "__main__":
    main()
