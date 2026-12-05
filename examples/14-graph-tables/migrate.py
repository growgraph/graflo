"""Load the latest version of a graph-tables store into ArangoDB.

Reads a store (``artifacts/graph`` unless you name another) and writes its
latest version to the ArangoDB container started from ``docker/arango``,
replacing the graph there. Run it from this directory:

    uv run python migrate.py
    uv run python migrate.py artifacts/neo4j
"""

import tempfile
from pathlib import Path

import click

from graflo.connections import ArangoConfig
from graflo.hq import GraphEngine


@click.command()
@click.argument(
    "root",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    default="artifacts/graph",
)
def main(root: Path) -> None:
    """Replace the graph in ArangoDB with the latest version stored in ROOT."""
    target = ArangoConfig.from_docker_env()
    with tempfile.TemporaryDirectory() as staging:
        version = (
            GraphEngine()
            .tables(root)
            .load(target, mode="bulk", staging_dir=staging, recreate_schema=True)
        )
    click.echo(f"Loaded version {version} of {root} into ArangoDB")


if __name__ == "__main__":
    main()
