"""Show the versions of a graph-tables store, and query the head with plain DuckDB.

GraFlo lists the versions; the head is then found, and its tables read, with
YAML and DuckDB alone: the last catalog entry names the head, and its
``snapshot.yaml`` names the Parquet files, as any reader could find them. Run
it from this directory, after ``ingest.py`` or ``export.py``:

    uv run python inspect_tables.py
    uv run python inspect_tables.py artifacts/neo4j
"""

from pathlib import Path

import click
import duckdb
import yaml

from graflo.hq import GraphEngine


@click.command()
@click.argument(
    "root",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    default="artifacts/graph",
)
def main(root: Path) -> None:
    """Print each version of the store at ROOT, then the head's tables."""
    click.echo(f"{root}: versions, oldest first")
    for info in GraphEngine().tables(root).versions():
        rows = info.vertices + info.edges
        click.echo(f"  {info.id}  parent {info.parent}  {rows} rows")

    # From here on, no GraFlo: the last catalog entry names the head, and the
    # head's snapshot.yaml names each table's Parquet files.
    entry = yaml.safe_load(max((root / "catalog").glob("*.yaml")).read_text())
    if entry["head"] is None:
        return
    snapshot = yaml.safe_load(
        (root / "snapshots" / entry["head"] / "snapshot.yaml").read_text()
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
