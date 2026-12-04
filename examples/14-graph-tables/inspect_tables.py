"""Show the versions of a graph-tables store, and query the latest with plain DuckDB.

GraFlo lists the versions; the tables themselves are read with DuckDB alone,
from the file paths ``snapshot.yaml`` names, as any Parquet reader could. Run
it from this directory, after ``ingest.py`` or ``export.py``:

    uv run python inspect_tables.py
    uv run python inspect_tables.py artifacts/neo4j
"""

from pathlib import Path

import click
import duckdb
import yaml

from graflo.hq.tables.store import TablesStore


@click.command()
@click.argument(
    "root",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    default="artifacts/graph",
)
def main(root: Path) -> None:
    """Print each version of the store at ROOT, then the latest one's tables."""
    store = TablesStore(root)
    click.echo(f"{root}: versions, oldest first")
    for version in store.versions():
        snapshot = store.snapshot(version)
        rows = sum(
            t.rows for t in [*snapshot.vertices.values(), *snapshot.edges.values()]
        )
        click.echo(f"  {version}  parent {snapshot.parent}  {rows} rows")

    latest = store.latest()
    if latest is None:
        return
    # From here on, no GraFlo: snapshot.yaml names each table's Parquet files.
    snapshot = yaml.safe_load(
        (root / "snapshots" / latest / "snapshot.yaml").read_text()
    )
    con = duckdb.connect()
    for kind, label in (("vertices", "vertex"), ("edges", "edge")):
        for name, table in snapshot[kind].items():
            files = ", ".join(
                "'" + str(root / f["path"]).replace("'", "''") + "'"
                for f in table["files"]
            )
            con.execute(f"CREATE VIEW {name} AS FROM read_parquet([{files}])")
            rows = con.sql(f"SELECT * EXCLUDE (_key, _hash) FROM {name}")
            click.echo(f"\n{label} table {name}: {', '.join(rows.columns)}")
            for row in rows.fetchall():
                click.echo(f"  {row}")
    if "person____department" in snapshot["edges"]:
        click.echo("\nwho works where, joined in SQL:")
        joined = con.sql(
            "SELECT p.name, d.name FROM person p"
            " JOIN person____department e ON e._src_id = p.id"
            " JOIN department d ON d.name = e._dst_name ORDER BY p.name"
        )
        for person, department in joined.fetchall():
            click.echo(f"  {person:<16}{department}")


if __name__ == "__main__":
    main()
