"""Records arrive with different identifiers filled in. How do I still get one vertex per thing?

Reads ``manifest.yaml``, loads the CRM and billing files as graph tables in
``artifacts/graph``, and prints how many ``party`` vertices were written. Run
it from this directory:

    uv run python ingest.py
"""

from pathlib import Path

from suthing import FileHandle

from graflo import GraphManifest
from graflo.connections import GraphTablesConfig
from graflo.db import ConnectionManager
from graflo.hq import GraphEngine

manifest = GraphManifest.from_config(FileHandle.load("manifest.yaml"))
manifest.finish_init()

store = GraphTablesConfig(root=Path("artifacts/graph"))
engine = GraphEngine(target_db_flavor=store.connection_type)
engine.define_and_ingest(
    manifest=manifest, target_db_config=store, recreate_schema=True
)

# A version holds one row per identity, as a database holds one vertex.
with ConnectionManager(connection_config=store) as db:
    parties = db.fetch_all_docs("party")
print(f"party: {len(parties)} vertices")
