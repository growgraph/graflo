# How do I try GraFlo without a database, and keep a graph as versioned tables?

You want to see the graph GraFlo builds from your data before you set up a
database. Or you want the graph kept as files in your data lake, readable by
any tool that reads Parquet, and loaded into a database only when you need one.

GraFlo can write a graph into a graph-tables store instead of a database: one
Parquet table per vertex type and one per edge, plus a `snapshot.yaml` that
names them. Each run writes a new **version** of the store, on top of the one
before. This example uses the data and the manifest of
[the CSV example (01)](../01-csv-two-resources/README.md); only the target
changes.

```mermaid
flowchart LR
    csv[CSV files] -- ingest.py --> store[(artifacts/graph)]
    neo4j[(Neo4j)] -- export.py --> copy[(artifacts/neo4j)]
    store -- migrate.py --> arango[(ArangoDB)]
    copy -- migrate.py --> arango
```

## What you need

- GraFlo with the `bulk` extra (`pip install 'graflo[bulk]'`), which brings
  DuckDB.
- No database for step 1. Step 2 reads from Neo4j and step 3 writes to
  ArangoDB; the repository ships containers for both, see
  [`docker/README.md`](../../docker/README.md).

## The data

The two files of example 01, unchanged: [`data/people.csv`](data/people.csv)
lists three people with their age, and
[`data/departments.csv`](data/departments.csv) says which department each of
them works in. [`manifest.yaml`](manifest.yaml) is example 01's manifest:
`person` is identified by `id`, `department` by `name`, and each person has an
edge to their department.

## Steps

### 1. Write the graph as tables

[`ingest.py`](ingest.py) is example 01's script with another target: a
`GraphTablesConfig` that names a directory, instead of an `ArangoConfig`. The
first run defines the schema, which writes an empty version.

```python
store = GraphTablesConfig(root=Path("artifacts/graph"))

engine = GraphEngine(target_db_flavor=store.connection_type)
tables = engine.tables(store.root)
if not tables.exists() or tables.head() is None:
    engine.define_schema(manifest=manifest, target_db_config=store)
engine.ingest(manifest=manifest, target_db_config=store)
```

```bash
cd examples/14-graph-tables
uv run python ingest.py
uv run python ingest.py   # a second version, on the first
```

### 2. Take a version of a database

[`export.py`](export.py) reads whatever graph the Neo4j container holds and
writes it as a version of another store, `artifacts/neo4j`. To have something
to read, load example 01 into Neo4j first; its README shows the two lines to
change.

```python
version = (
    GraphEngine()
    .tables(Path("artifacts/neo4j"))
    .export(source, staging, schema=manifest.require_schema())
)
```

```bash
uv run python export.py
uv run python inspect_tables.py artifacts/neo4j
```

### 3. Load a version into a database

[`migrate.py`](migrate.py) loads a store's head, its latest version, into ArangoDB,
replacing the graph that is there:

```python
GraphEngine().tables(root).load(
    target, mode="bulk", staging_dir=staging, recreate_schema=True
)
```

```bash
uv run python migrate.py                    # artifacts/graph
uv run python migrate.py artifacts/neo4j
```

## What you should see

After step 1, run twice, the store holds three versions: the empty one the
schema was defined with, then one per run.

```text
artifacts/graph/
├── store.yaml
├── catalog/                            one entry per commit: the live versions
└── snapshots/
    ├── 20261204T124952Z-5160/          the schema, no rows
    ├── 20261204T124953Z-ce90/          the first run
    └── 20261204T124954Z-d63f/          the second run
        ├── snapshot.yaml               files, rows, keys and column types per table
        ├── schema.yaml
        ├── vertices/person/part-00000.parquet
        ├── vertices/department/part-00000.parquet
        └── edges/person____department/part-00000.parquet
```

[`inspect_tables.py`](inspect_tables.py) lists the versions, then reads the
head with YAML and DuckDB alone: the last catalog entry names the head, and
its `snapshot.yaml` names the Parquet files:

```bash
uv run python inspect_tables.py
```

```text
artifacts/graph: versions, oldest first
  20261204T124952Z-5160  parent None  0 rows
  20261204T124953Z-ce90  parent 20261204T124952Z-5160  9 rows
  20261204T124954Z-d63f  parent 20261204T124953Z-ce90  9 rows
...
vertex table person: id, name, age
  ('1', 'John Hancock', '27')
  ('2', 'Mary Arpe', '33')
  ('3', 'Sid Mei', '45')

edge table person____department: _src_id, _dst_name
  ('1', 'Sales')
  ('2', 'R&D')
  ('3', 'Customer Service')

who works where, joined in SQL:
  John Hancock    Sales
  Mary Arpe       R&D
  Sid Mei         Customer Service
```

Both files mention each person, and a version holds one row per identity:
`person` has three rows, merged as a database merges them. The second run
changes nothing, so its tables hold the same rows as the first's. An edge
table names its endpoints by their identity properties (`_src_id`, `_dst_name`).
After `migrate.py`, ArangoDB holds three `person` vertices, three
`department` vertices and three edges, as after example 01.

## Also possible

- `graflo tables diff` shows what changed between two versions, and
  `graflo tables apply` brings a database up to a newer one by writing only
  that.
- `graflo tables ddl` prints the SQL/PGQ statements that mount a version as a
  property graph in DuckDB or BigQuery.
- `graflo tables list`, `drop`, `gc` and `verify` show the versions, drop
  old ones, delete the files no version uses, and check the store.
- The store can live on `s3://`.

## What to read next

- [My data has no obvious key](../15-identity-inference/README.md): find what
  identifies a record, and write the result as graph tables.
- [Graph tables](../../docs/guides/graph_tables.md): versions, loads, diffs and
  the SQL/PGQ mount, for your own graph.
