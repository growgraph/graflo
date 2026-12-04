"""Show the vertices and the issuedBy edges that ingest.py wrote.

Reads the graph tables in ``artifacts/graph``. Each edge endpoint is printed
by its identity (``sid``, ``iid``), although ``links.csv`` names it by ISIN
and LEI. Run it from this directory, after ``ingest.py``:

    uv run python inspect_graph.py
"""

from pathlib import Path

from graflo.connections import GraphTablesConfig
from graflo.db import ConnectionManager

store = GraphTablesConfig(root=Path("artifacts/graph"))
with ConnectionManager(connection_config=store) as db:
    instruments = db.fetch_all_docs("instrument")
    issuers = db.fetch_all_docs("issuer")
    edges = db.fetch_all_edges("instrument", "issuer", "issuedBy")

print(f"instruments: {len(instruments)}")
for doc in sorted(instruments, key=lambda d: d["sid"]):
    print(f"  {doc['sid']}  isin={doc['isin']}  {doc['name']}")
print(f"issuers: {len(issuers)}")
for doc in sorted(issuers, key=lambda d: d["iid"]):
    print(f"  {doc['iid']}  lei={doc['lei']}  {doc['name']}")
print(f"issuedBy edges: {len(edges)}")
# An edge is [source endpoint, target endpoint, edge properties].
for source, target, properties in sorted(edges, key=lambda e: e[0]["sid"]):
    print(f"  {source['sid']} -> {target['iid']}  share={properties['share']}")
