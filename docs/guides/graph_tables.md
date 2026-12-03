# How do I keep the graph as Parquet tables?

Run a bulk ingestion with `--tables` instead of a target database. GraFlo
writes the graph as a new **version** of a graph-tables store: one Parquet
table per vertex type and one per edge, plus a `snapshot.yaml` that names them.
Any engine that reads Parquet can query the tables without GraFlo.

It needs the `bulk` extra:

```bash
uv add 'graflo[bulk]'
```

## Run it

```bash
uv run ingest --schema-path manifest.yaml \
    --bulk --staging-dir /data/staging/run-1 --tables /data/graph
```

From Python, set `tables` on the ingestion parameters and pass no target:

```python
from graflo import GraphEngine, IngestionParams

GraphEngine().ingest(
    manifest,
    None,
    IngestionParams(
        mode="bulk", staging_dir="/data/staging/run-1", tables="/data/graph"
    ),
)
```

Each run needs its own staging directory; giving the same one again resumes a
stopped run, which writes the same version.

## What is in a version?

A version is the whole graph: the store's latest version plus this run, merged
as an upsert merges them (the latest value per field wins, `merge: union`
fields accumulate). Tables the run does not touch keep the previous version's
files. `--rebuild` (`rebuild=True`) writes a version with no parent, holding
this run alone. A run whose schema gives other tables than the latest
version's (another field, type or identity) needs it; a change to how a
database stores them, such as an index, does not.

```
/data/graph/
  store.yaml
  snapshots/20261202T101500Z-3f9a/
    snapshot.yaml        # written last: a version without it does not exist
    schema.yaml          # the schema the tables were written under
    vertices/Person/part-00000.parquet
    edges/Person__lives_in__City/part-00000.parquet
```

`snapshot.yaml` lists each table's files, row count and column types, the
parent version, and what the run covered.

## How do I load a version into a database?

```bash
uv run graflo tables load /data/graph --target-path neo4j.yaml \
    --bulk --staging-dir /data/staging/load-1
```

`--bulk` loads an empty target through its bulk writer, which defines the
schema; giving the same staging directory again resumes a stopped load.
Without `--bulk` the rows are upserted into a target whose schema is already
defined. The latest version is loaded unless you name one after the root.

From Python:

```python
GraphEngine().load_version(
    "/data/graph", neo4j_config, mode="bulk", staging_dir="/data/staging/load-1"
)
```

The load writes under the version's own `schema.yaml`. To store the tables
differently in this database (other indexes or stored names), pass a manifest
with `--schema-path` (`schema=`); its schema must describe the same tables,
or the load is refused. Stamped (reserved) fields are written as the version
holds them. A field that is null in the version is not written, so an upsert
load leaves the target's value for it; apply (below) clears it.

When a load completes, the store records which version the database holds in
`targets/<target-id>.yaml`, naming the database by its connection without
credentials.

## How do I bring a database up to a newer version?

```bash
uv run graflo tables apply /data/graph --target-path neo4j.yaml
```

Apply writes only what changed between the version the store records the
database holds and the one you name (the latest by default): it upserts the
inserted and updated rows as the new version holds them, then deletes the
edges and vertices the new version lacks. A field the new version clears is
cleared in the database, and a `merge: union` list is written whole. The store
then records the new version as held. An interrupted apply is safe to run
again.

The target must support deleting vertices and edges, and both versions must
give the same tables. If the database was written outside GraFlo's loads and
applies, name the version it holds with `--assume-holds ID`; `--from ID`
instead checks that the store's record agrees.

From Python:

```python
GraphEngine().apply_version("/data/graph", neo4j_config)
```

An ingestion can write a version and apply it in one run, once the target
holds an earlier version of the store:

```bash
uv run ingest --schema-path manifest.yaml --db-config-path neo4j.yaml \
    --bulk --staging-dir /data/staging/run-2 --tables /data/graph
```

## How do I see what changed between two versions?

```bash
uv run graflo tables diff /data/graph 20261201T101500Z-3f9a 20261202T101500Z-0b1c
```

It prints, per table, the rows inserted, updated (same key, other values) and
deleted. `--out DIR` also writes them as Parquet under
`DIR/vertices/<type>/` and `DIR/edges/<edge>/` (`inserted.parquet`,
`updated.parquet`, `deleted.parquet`), with the counts in `DIR/diff.yaml`. A
table the two versions share unchanged is not read.

## How do I query a version as a graph without GraFlo?

`graflo tables ddl` prints the SQL/PGQ statements that mount a version as a
property graph. For DuckDB with the DuckPGQ extension:

```bash
uv run graflo tables ddl /data/graph --dialect duckpgq > mount.sql
```

`mount.sql` creates one view per table over its Parquet files, then
`CREATE PROPERTY GRAPH`. Load the extension first (`INSTALL duckpgq FROM
community; LOAD duckpgq;`), run the file, and query:

```sql
FROM GRAPH_TABLE (mygraph
  MATCH (p:Person)-[e:lives_in]->(c:City)
  COLUMNS (p.name, c.label));
```

For BigQuery, copy the store to Cloud Storage and name the dataset:

```bash
uv run graflo tables ddl /data/graph --dialect bigquery \
    --location gs://bucket/graph --dataset analytics
```

It creates one external table per table over the copied files, then the
graph. In both dialects:

- the graph is named after the schema unless you give `--graph`;
- a vertex type's label is its name, and an edge's label is its relation (its
  table name when it has none);
- properties are the declared fields, while `_key`, `_hash` and the endpoint
  columns stay plain columns;
- tables that share a label list the same properties, with a typed null where
  a table lacks one, and a label whose tables give one property two types is
  refused;
- a type the schema declares but no run wrote is mounted as an empty table.

`--location` also points DuckDB at a copied store.

## Which columns does a table have?

A vertex table has the identity fields, the other declared properties, then
`_key` (the typed identity key) and `_hash` (a digest of the row's values). An
edge table has `_src_<field>` for each identity field of its source,
`_dst_<field>` for each of its target, the edge's own fields, `_key` and
`_hash`. Only declared fields are written.

Every column is typed. A declared field is stored as its type: a value is
coerced (`"12"` for an `INT` becomes `12`, a blank string is null), and a row
whose value does not fit goes to the run's rejects. An untyped field takes the
type its values agree on, which `schema.yaml` then declares for every later
version; values that agree on no type stop the run, naming the field.

## What can it not hold?

What bulk mode cannot load (see [bulk load](bulk_load.md)): steps that look up
stored vertices. The store root is a local directory.

An `assigned` vertex needs its UUID from the source. A run that writes a
version mints none, so that two runs over the same input give the same
version; a record whose assigned vertex has no UUID is refused whole and goes
to the document-error sink.
