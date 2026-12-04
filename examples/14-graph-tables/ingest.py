"""How do I try GraFlo without a database, and keep a graph as versioned tables?

Reads ``manifest.yaml`` (the manifest of example 01) and writes the graph built
from the two CSV files in ``data/`` as a new version of the graph-tables store
``artifacts/graph``, instead of into a database. The first run defines the
schema; every run then writes one version on the one before. Run it from this
directory:

    uv run python ingest.py
"""

from pathlib import Path

from suthing import FileHandle

from graflo import GraphManifest
from graflo.connections import GraphTablesConfig
from graflo.hq import GraphEngine
from graflo.hq.tables.store import TablesStore

manifest = GraphManifest.from_config(FileHandle.load("manifest.yaml"))
manifest.finish_init()

# The target is a store of Parquet tables: the only change from example 01.
store = GraphTablesConfig(root=Path("artifacts/graph"))

engine = GraphEngine(target_db_flavor=store.connection_type)
if TablesStore(store.root).open().latest() is None:
    engine.define_schema(manifest=manifest, target_db_config=store)
engine.ingest(manifest=manifest, target_db_config=store)
print(f"Wrote version {TablesStore(store.root).latest()} of {store.root}")
