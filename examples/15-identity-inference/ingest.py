"""Ingest the products and suppliers with the identities that infer.py proposed.

Reads ``artifacts/manifest-inferred.yaml``, writes the graph as graph tables
in ``artifacts/graph`` and prints, per vertex type, how many vertices were
written and the fields that identify them. Run it from this directory, after
``infer.py``:

    uv run python ingest.py
"""

from pathlib import Path

from suthing import FileHandle

from graflo import GraphManifest
from graflo.connections import GraphTablesConfig
from graflo.db import ConnectionManager
from graflo.hq import GraphEngine

manifest = GraphManifest.from_config(
    FileHandle.load("artifacts/manifest-inferred.yaml")
)
manifest.finish_init()

store = GraphTablesConfig(root=Path("artifacts/graph"))
engine = GraphEngine(target_db_flavor=store.connection_type)
engine.define_and_ingest(
    manifest=manifest, target_db_config=store, recreate_schema=True
)

vertex_config = manifest.require_schema().core_schema.vertex_config
with ConnectionManager(connection_config=store) as db:
    for vertex in vertex_config.vertices:
        docs = db.fetch_all_docs(vertex.name)
        print(f"{vertex.name:<9} {len(docs)} vertices ({', '.join(vertex.identity)})")
