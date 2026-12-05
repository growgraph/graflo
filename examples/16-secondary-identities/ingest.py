"""How do I link to a record when the source only knows its alternative identifier?

Reads ``manifest.yaml`` and loads instruments, issuers, and then a file that
links them by ISIN and LEI, as graph tables in ``artifacts/graph``. Run it
from this directory:

    uv run python ingest.py
    uv run python inspect_graph.py
"""

from pathlib import Path

from suthing import FileHandle

from graflo import GraphManifest
from graflo.connections import GraphTablesConfig
from graflo.hq import GraphEngine

manifest = GraphManifest.from_config(FileHandle.load("manifest.yaml"))
manifest.finish_init()

store = GraphTablesConfig(root=Path("artifacts/graph"))
engine = GraphEngine(target_db_flavor=store.connection_type)
engine.define_and_ingest(
    manifest=manifest, target_db_config=store, recreate_schema=True
)
print(f"Wrote {store.root}")
