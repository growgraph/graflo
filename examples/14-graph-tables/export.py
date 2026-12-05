"""Take a version of the graph in a Neo4j database.

Reads every vertex and edge from the Neo4j container started from
``docker/neo4j``, under the schema of ``manifest.yaml``, and writes them as a
new version of the store ``artifacts/neo4j``. Run it from this directory:

    uv run python export.py
"""

import tempfile
from pathlib import Path

from suthing import FileHandle

from graflo import GraphManifest
from graflo.connections import Neo4jConfig
from graflo.hq import GraphEngine

manifest = GraphManifest.from_config(FileHandle.load("manifest.yaml"))
manifest.finish_init()
source = Neo4jConfig.from_docker_env()

with tempfile.TemporaryDirectory() as staging:
    version = (
        GraphEngine()
        .tables(Path("artifacts/neo4j"))
        .export(
            source,
            staging,
            schema=manifest.require_schema(),
        )
    )
print(f"Wrote version {version} of artifacts/neo4j")
