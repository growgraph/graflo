# Graph export and replay

You want a copy of a graph on disk: to keep it, to move it between machines,
or to load it into several databases from one export. GraFlo writes a graph as
a version of a graph-tables store, typed Parquet tables in a directory or
under `s3://`, and loads a version back into any database. This guide saves a
graph to a store, looks at what was written, and loads it back. No database is
needed until the last step.

To move a graph straight from one database to another, read
[Graph DB migration](graph_db_migration.md). For everything a store does
(versions, diffs, applies, bundles), read [Graph tables](graph_tables.md).

## What you need

- GraFlo installed with the `bulk` extra and the source database's extra, such
  as `pip install "graflo[bulk,neo4j]"`.
- A graph to export: Neo4j, ArangoDB, FalkorDB, Grafeo, or PostgreSQL holding
  a graph that GraFlo wrote. If you have source files and a manifest instead,
  go to [step 4](#4-build-the-store-from-source-data-instead).
- A directory for the store and one for staging.

## Steps

### 1. Save the graph to a store

```python
from graflo import GraphEngine
from graflo.connections import Neo4jConfig

engine = GraphEngine()
version = engine.export_version(
    "artifacts/plant-graph", Neo4jConfig.from_env(), "artifacts/staging/export-1"
)
```

This reads the schema and then each type a page at a time, and writes them as
a new version of the store. The store records that Neo4j holds this version,
so `graflo tables apply` can bring Neo4j up to a later one.

`export_graph` is a different call for a different task: it returns the
schema and the data as Python objects and writes nothing.

```python
output = engine.export_graph(Neo4jConfig.from_env())
output.graph_schema  # Schema
output.data  # GraphContainer: vertices and edges in memory
```

Use it when you want to inspect or transform the graph in code.

### 2. Look at what was written

```python
from graflo.hq.tables.store import TablesStore

store = TablesStore("artifacts/plant-graph")
store.versions()  # oldest first; the last is the latest
```

A version is a set of Parquet files named by its `snapshot.yaml`, so any
engine that reads Parquet reads it without GraFlo. The export wrote every
table, so all of them are under the new version's directory:

```python
import duckdb

duckdb.sql(
    f"SELECT * FROM 'artifacts/plant-graph/snapshots/{version}/vertices/machine/*.parquet'"
)
```

A later version keeps the files of the tables its run did not touch where its
parent wrote them; `snapshot.yaml` lists every table's files, wherever they
are.
`graflo tables ddl` writes the views that mount a whole version, as tables or
as a property graph.

A vertex table holds the vertex's fields, `_key` and `_hash`; an edge table
holds `_src_<field>` and `_dst_<field>` columns for its endpoints' identities,
then its own fields. See [which columns a table
has](graph_tables.md#which-columns-does-a-table-have).

### 3. Load it back into a database

```python
from graflo.connections import ArangoConfig, PostgresConfig

engine.load_version(
    "artifacts/plant-graph",
    ArangoConfig.from_env(),
    mode="bulk",
    staging_dir="artifacts/staging/load-arango",
)
engine.load_version(
    "artifacts/plant-graph",
    PostgresConfig.from_env(),
    mode="bulk",
    staging_dir="artifacts/staging/load-postgres",
)
```

The same version can be loaded into as many targets as you like. Each load
reads the version's `schema.yaml` and tables, adapts the names to the target
and writes. `mode="bulk"` loads an empty target; the default, `upsert`, writes
into one whose schema is defined.

### 4. Build the store from source data instead

If the graph does not exist yet, ingest the manifest into the store the way
you would into a database. Only the target config differs:

```python
from suthing import FileHandle

from graflo import GraphManifest
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.hq import IngestionParams

manifest = GraphManifest.from_config(FileHandle.load("manifest.yaml"))
manifest.finish_init()

engine.define_and_ingest(
    manifest=manifest,
    target_db_config=GraphTablesConfig(root="artifacts/plant-graph"),
    ingestion_params=IngestionParams(),
)
```

Use this to test a manifest without a database, and to get a graph out of a
source that GraFlo cannot read as a graph: build the store from the original
data, then load it where you want it.

## What you should see

After step 1 or step 4 the store looks like this:

```text
artifacts/plant-graph/
├── store.yaml
├── targets/                  which version each database holds
└── snapshots/
    └── 20261202T101500Z-3f9a/
        ├── snapshot.yaml
        ├── schema.yaml
        ├── vertices/machine/part-00000.parquet
        └── edges/work_order__services__machine/part-00000.parquet
```

Each run writes one version, which holds the whole graph: an ingestion into a
store that already holds data merges into it, as it would in a database. After
step 3 the target database holds the same types and records.

## What to read next

- [Graph tables](graph_tables.md): versions, diffs, applies, bundles and object storage.
- [Graph export and migration](../concepts/operations/graph_export_migration.md): what can be read as a graph, and the limits.
- [Graph DB migration](graph_db_migration.md): the direct database-to-database move.
- [A graph as versioned tables, without a database (14)](../examples/graph-tables/index.md): runnable scripts.
