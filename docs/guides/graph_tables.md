# How do I keep the graph as Parquet tables?

Point an ingestion at a graph-tables store as its target. GraFlo writes the
graph as a new **version** of the store: one Parquet table per vertex type and
one per edge, plus a `snapshot.yaml` that names them and their key columns.
Any engine that reads Parquet can query the tables without GraFlo.

It needs the `bulk` extra:

```bash
uv add 'graflo[bulk]'
```

## Run it

The store is a target like a database. Its connection file names the root:

```yaml
# graph.yaml
db_type: graph_tables
root: /data/graph
```

```bash
uv run ingest --schema-path manifest.yaml --db-config-path graph.yaml
```

From Python, pass a `GraphTablesConfig`:

```python
from graflo import GraphEngine, IngestionParams
from graflo.connections.graph_tables import GraphTablesConfig

store = GraphTablesConfig(root="/data/graph")
GraphEngine().define_and_ingest(
    manifest=manifest, target_db_config=store, ingestion_params=IngestionParams()
)
```

Defining the schema writes an empty version; each ingestion after it writes
one version on the head, the latest version. Upsert and bulk write the same
version:

- **Upsert** (the default) stages each batch as it is cast. Reads made during
  the run, such as lookups of stored vertices, see the head with the run's own
  writes over it. A write that names a `merge: union` field in its
  `union_fields` joins its members to what the store holds; one that leaves it
  out, such as a relabel, replaces them.
- **Bulk** (`--bulk --staging-dir DIR`, `mode="bulk"`) casts first and folds
  once, for a large input. Giving the same staging directory again resumes a
  stopped run, which writes the same version.
- **Sync** (`--sync --staging-dir DIR`, `mode="sync"`), for a maintained
  manifest, applies in one version the latest record of each root per resource
  and deletes what tombstones name; see
  [keeping a graph up to date](maintained_graph.md).

The version is written when the run ends; a run that fails writes none. A run
that does not end, such as one reading a Kafka topic, also writes a version
every N batches or T seconds: `--commit-every-batches N` and
`--commit-every-seconds T` (`commit_every_batches`, `commit_every_seconds`).

Deletes (`GraphEngine.delete_vertices`, `delete_edges`, `delete_scoped`) are
runs too: the next version lacks what they removed, and a deleted vertex's
edges go with it.

To make several writes one version, hold a run around them. Every write inside
the block joins it, from any connection to the store: container writes,
statements, `resolve`, `reconcile`. Each read sees the writes made before it.
The block commits one version, and an exception drops it. An exception caught
inside the block that left a nested run also drops it, and the block then raises
`RunDroppedError`. A run that writes nothing commits no version:

```python
from graflo.db.manager import write_run

with write_run(store, schema):
    await write_container(manifest, statements, store)
    await reconcile(manifest, store)
```

On an empty store, a schema defined inside the run (as `write_container`
does) is the run's: it joins the run's version. On a store that holds a
version, define, clear or recreate the schema before the run: a schema change
in its middle is refused.

## What is in a version?

A version is the whole graph: its parent plus the run, merged as an upsert
merges them (the latest value per field wins, `merge: union` fields
accumulate). Tables the run does not touch keep the parent's files, and so
do the vertex tables a run read only to find the endpoints of the edges it
wrote. `--rebuild` (`rebuild=True`) writes a version with no parent, holding
this run alone. A run whose schema gives other tables than the head's
(another field, type or identity) is refused: [extend the
store](#how-do-i-add-a-type-or-a-property) if the schema only adds, or rebuild.
A change to how a database stores the tables, such as an index, needs neither.

```
/data/graph/
  store.yaml
  catalog/00000000000000000003.yaml   # the live versions and the head
  runs/lock.yaml                      # the lease of the run writing
  snapshots/20261202T101500Z-3f9a/
    snapshot.yaml        # tables, files, rows, key columns and column types
    schema.yaml          # the schema the tables were written under, as authored
    vertices/Person/part-00000.parquet
    edges/Person__lives_in__City/part-00000.parquet
    edges/Person__lives_in__City/by_target/part-00000.parquet  # the same edges by target
    aggregates/Work/part-00000.parquet   # a maintained manifest's parts of each Work
    supports/Topic/part-00000.parquet    # the supports of a derived type
```

A version exists once a catalog entry lists it. Every change to the store's
versions (a commit, a drop, a garbage collection) adds the next entry, which
lists the live versions in the order they were committed; the last is the
head. A `snapshot.yaml` no entry lists was left by a run that never committed.

`snapshot.yaml` lists each table's files, row count and column types, its key
columns, the parent version, what the run covered, and whether a maintained
manifest wrote it. A vertex table's `key`
names its identity columns; an edge table's `source_key` and `target_key`
name the columns that hold its endpoints' keys, in the order of their
tables' `key`, and its `key` adds the edge's own identity properties; its
`by_target` files hold `_key`, the target's key columns and the edge's
`access_zones`, sorted by target, to find edges by their target. Its column
types are the version's only record of types: a field `schema.yaml` leaves
untyped has its inferred type there.

A maintained manifest's store also keeps an aggregate table per root type:
for each writer of each root, the hash, version and zones of what it wrote,
its members, member edges and supports. A support table per derived type holds
the elements of that type the records cast, each with the part that holds it.
Both are the store's own bookkeeping, outside the graph: diff, apply, load and
export do not read them, so a database never receives them. How a
maintained manifest writes them: [keeping a graph up to date](maintained_graph.md).

A GraFlo reads a store whose files carry fields it does not know, as a later
GraFlo of the same format may add, and refuses another format, naming it. This
GraFlo writes `graflo-tables/2` and reads `graflo-tables/1` as well; a store
written in format 1 is marked format 2 by the first change made to it, after
which a GraFlo that reads only format 1 refuses it.

## Can two runs write at once?

No. A run holds a lease on the store, `runs/lock.yaml`, while it writes, and
another run into the same store is refused, naming the run, host and process
that hold it and when the lease ends. The run renews its lease every third of
its term (`lease_seconds` of the connection, five minutes by default), so the
lease of a process that died ends by itself and the next run takes the store.
A stopped run resumed in another process waits for its own lease to end too,
since a stalled process cannot be told from one that died.

A run commits by adding a catalog entry, which is refused if the head is no
longer the version the run was planned on: run it again to write on the new
head. A run that lost its lease is refused too. A run that fails releases the
lease. To free a store sooner than the lease ends, once the process holding it
is gone, clear it with the run id the refusal names:

```bash
uv run graflo tables unlock /data/graph --run 20261202T101500Z-3f9a
```

## How do I list, drop and clean up versions?

```bash
uv run graflo tables list /data/graph            # live versions; * marks the head
uv run graflo tables drop /data/graph --keep 5   # or name the versions to drop
uv run graflo tables gc /data/graph              # --dry-run lists first
uv run graflo tables verify /data/graph          # --digests also hashes every part
```

- `drop` removes versions from the catalog and deletes no file, since a later
  version may use a dropped one's tables. It never drops the head. A version
  a database holds (its watermark names it) is refused unless you give
  `--forget-targets`, which forgets what that database holds; `--keep N`
  keeps such versions besides the newest N.
- `gc` deletes the files under `snapshots/` that no live version uses. It
  takes the store's lease, so it is refused while a run writes. A stopped run
  whose files it deleted writes them again when it resumes.
- `verify` checks the catalog, every live version's `snapshot.yaml` and
  `schema.yaml`, each part's row count and column types from its Parquet
  footer, and that every watermark names a live version. It exits 1, listing
  what is wrong. `--digests` hashes every part as well, which reads the whole
  store.

Nothing expires by itself: versions go only when you drop them.

A store written by an earlier GraFlo as a directory of JSON Lines chunks
(with an `INDEX.json`) is refused; ingest the source again into a new store.

## How do I add a type or a property?

```bash
uv run graflo tables extend /data/graph --schema-path manifest.yaml
```

Extend commits the head's rows again under the manifest's schema, which may add
vertex types, edges and properties. No file is rewritten, and an added property
is null in the rows held. Runs under that manifest then write on the new
version, and `graflo tables apply` extends each database before it writes to it.
From Python: `GraphEngine().tables("/data/graph").extend(schema)`.

Any other change (a type or property removed, retyped or keyed otherwise) is
refused by name and needs a rebuild. So does a reserved property on a type the
store holds, since only a run stamps one.

## How do I load a version into a database?

```bash
uv run graflo tables load /data/graph --target-path neo4j.yaml \
    --bulk --staging-dir /data/staging/load-1
```

`--bulk` loads an empty target through its bulk writer, which defines the
schema; giving the same staging directory again resumes a stopped load.
Without `--bulk` the rows are upserted into a target whose schema is already
defined. The head is loaded unless you name a version after the root.

From Python, every command has a method on `GraphEngine().tables(root)`:

```python
tables = GraphEngine().tables("/data/graph")
tables.load(neo4j_config, mode="bulk", staging_dir="/data/staging/load-1")
```

The load writes under the version's own schema, with its column types. To store the tables
differently in this database (other indexes or stored names), pass a manifest
with `--schema-path` (`schema=`); its schema must describe the same tables,
or the load is refused. Stamped (reserved) fields are written as the version
holds them. A field that is null in the version is not written, so an upsert
load leaves the target's value for it; apply (below) clears it.

When a load completes, the store records which version the database holds in
`targets/<target-id>.yaml`, naming the database by its connection without
credentials, with the database profile it was written under. An upsert load
into a database that already held a graph records no version: the database
then holds the version and its earlier graph together. An upsert load that
stopped is finished by running it again, or by an apply. A load or an apply
reads an existing store and never creates one at a mistyped root.

## How do I bring a database up to a newer version?

```bash
uv run graflo tables apply /data/graph --target-path neo4j.yaml
```

Apply writes only what changed between the version the store records the
database holds and the one you name (the head by default): it upserts the
inserted and updated rows as the new version holds them, then deletes the
edges and vertices the new version lacks. A field the new version clears is
cleared in the database, and a `merge: union` list is written whole. The store
then records the new version as held. An interrupted apply is safe to run
again; asked for another version, it first finishes the one it was writing.

An empty database is filled with the whole version, after its schema is defined
if it has none. One that holds a graph the store has no record of is refused.

Where the new version [adds types or
properties](#how-do-i-add-a-type-or-a-property), the database's schema is extended
first; TigerGraph and NebulaGraph cannot do that, so the apply is refused there.
Versions whose tables differ in another way are refused: apply the new one to an
empty database.

A target that holds a version must support deleting vertices and edges. The
apply's schema must keep the database profile the database was loaded with, or
it would write other names; what the profile says of added types and properties
is free. If the database was
written outside GraFlo's loads and applies, name the version it holds with
`--assume-holds ID`; `--from ID` instead checks that the store's record
agrees. A database written outside them is not detected: export it to a new
version to bring the store back in step.

From Python:

```python
GraphEngine().tables("/data/graph").apply(neo4j_config)
```

To keep a database in step with a store, ingest into the store, then apply
the new version.

## How do I bring several databases up to the same version?

```bash
uv run graflo tables apply /data/graph --target-path neo4j.yaml --target-path falkordb.yaml
```

Each database is brought from the version the store records it holding to
the one you name, resolved once, so all end at the same version. A database
whose apply fails keeps the version it held and is reported; the others go on,
and the command exits with an error. Running the command again catches it up.
`--from` and `--assume-holds` name what one database holds, so they take one
`--target-path`.

From Python, `apply_all` returns one result per database, with its diff.
If any failed, it raises `TargetsNotApplied` once every database was tried: an
`ExceptionGroup` of the failures, each noted with its database, whose
`results` hold every database's diff or error:

```python
from graflo.hq.tables.api import TargetsNotApplied

try:
    results = GraphEngine().tables("/data/graph").apply_all([neo4j_config, falkordb_config])
except TargetsNotApplied as exc:
    failed = [r.target for r in exc.results if r.error is not None]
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

## How do I read a version's tables from Python?

`read` opens a version, the head by default. `table` gives one of its tables as
a [DuckDB relation](https://duckdb.org/docs/stable/clients/python/relational_api),
with the columns you name or all of them:

```python
with GraphEngine().tables("/data/graph").read() as version:
    people = version.table("Person", ["id", "name"])
    lives = version.table(("Person", "City", "lives_in"), ["_src_id", "_dst_id"])
    homes = version.connection.sql(
        "SELECT name, _dst_id AS city FROM people JOIN lives ON id = _src_id"
    ).fetchnumpy()
```

- Name a vertex table by its type and an edge table by
  `(source, target, relation)`. A type the version's schema does not declare is
  refused; one that no run wrote is an empty table.
- Relations are read when you fetch them, and only the columns they use. They
  end with the `with` block, so fetch inside it.
- `version.files("Person")` lists the Parquet parts that hold a table's rows. A
  table whose parts have the same `sha256` in two versions holds the same rows
  in both.

## How do I take a version of what a database holds?

```bash
uv run graflo tables export /data/graph --source-path neo4j.yaml \
    --staging-dir /data/staging/export-1
```

The database is read type by type, a page at a time (`--page-size`, 10 000
rows by default), and written as a new version the way an ingestion writes
one, so it diffs against the versions the store already holds. The store then
records that the database holds the new version, and `graflo tables apply`
brings it up to date from there.

- The database is read with the schema of the version the store records it
  holding. Give `--schema-path` for a database the store has not loaded.
- A field the database holds and the schema does not declare stops the
  export, naming the table and field. Declare the field to export it.
- ArangoDB, Neo4j, FalkorDB, PostgreSQL, Grafeo and another graph-tables
  store export. All but a graph-tables store read in pages, which keeps memory
  to one page; a store reads each type whole.
- An edge whose relation is read from the data is read as a table per relation
  the database holds, leaving out the relations other edges between the same
  types declare.
- A stopped export resumes from the same `--staging-dir`.

## How do I query a version as a graph without GraFlo?

`graflo tables ddl` prints the SQL/PGQ statements that mount a version as a
property graph. For DuckDB with the DuckPGQ extension:

```bash
uv run graflo tables ddl /data/graph --dialect duckpgq > mount.sql
```

`mount.sql` creates one DuckDB table per table from its Parquet files, then
`CREATE PROPERTY GRAPH`. DuckPGQ builds a graph over tables, not views, so the
rows are copied into DuckDB: for a large version, run the file into a database
file (`duckdb graph.db < mount.sql`). Load the extension first (`INSTALL
duckpgq FROM community; LOAD duckpgq;`), run the file, and query:

```sql
FROM GRAPH_TABLE (mygraph
  MATCH (p:Person)-[e:Person__lives_in__City]->(c:City)
  COLUMNS (p.name, c.label));
```

DuckPGQ requires every label to be unique, so an edge's label there is its
table name.

For BigQuery, copy the store to Cloud Storage and name the dataset:

```bash
uv run graflo tables ddl /data/graph --dialect bigquery \
    --location gs://bucket/graph --dataset analytics
```

It creates one external table per table over the copied files, then the
graph. An edge's label there is its relation (its table name when it has
none), so edge tables of one relation share a label. They list the same
properties, with a typed null where a table lacks one, and a label whose
tables give one property two types is refused.

In both dialects:

- the graph is named after the schema unless you give `--graph`;
- a vertex type's label is its name;
- properties are the declared properties, while `_key`, `_hash` and the endpoint
  columns stay plain columns;
- a type the schema declares but no run wrote is mounted as an empty table.

`--location` also points DuckDB at a copied store.

## How do I load a version with the database's own importer?

`graflo tables bundle` writes a version as files the database's offline or
bulk importer reads, for an operator to run where the database is:

```bash
uv run graflo tables bundle /data/graph --target neo4j --out /data/bundle-neo4j
```

The bundle holds the graph `graflo tables load --bulk` writes: the same names,
keys and values, built by the same code. `bundle.yaml` names the version, the
database and the steps to run, and is written last.

| `--target` | Files | Run |
|---|---|---|
| `neo4j` | a header file and a gzipped CSV per label and per relationship, `indexes.cypher` | `./import.sh` with the database stopped or new (`neo4j-admin database import full`), then `cypher-shell -d <db> -f indexes.cypher` once it is started |
| `arango` | JSON Lines per collection, `schema.js`, `indexes.js` | `./import.sh --server.endpoint … --server.username … --server.password …`: the collections and graphs, `arangoimport` per collection, then the indexes |
| `tigergraph` | a data file per loading-job file, `schema.gsql`, `jobs.gsql`, `upserts/*.json` | `./load.sh` on a server of the cluster: the graph and its types, the vertex job, the edge job |

- The database is the schema's namespace unless you give `--database`.
- Every node in the Neo4j files has an `:ID(<label>)` column that is not
  stored: the canonical text of its identity, which relationships use. A
  composite identity gets an index in `indexes.cypher`, with its uniqueness
  constraint commented for Enterprise edition.
- A TigerGraph row the loader cannot read (text with a newline, a control
  character or the separator) goes to `upserts/`, which `load.sh` posts to
  REST++ (`RESTPP_URL`, `RESTPP_TOKEN`) after the job.
- A value the target's format cannot carry stops the bundle, naming it: in
  Neo4j's files, a list mixing types or a member holding the array delimiter
  (the unit separator, `\x1f`).
- `--staging-dir` stages elsewhere than inside `--out`; `--schema-path` stores
  the tables differently, as for `load`.
- A stopped bundle resumes from its staging directory: run the same command
  again. What was staged is kept, and the bundle's files are written again.

## How do I keep the store on object storage?

Give an `s3://bucket/prefix` root wherever a store root goes. It needs the
`s3` extra as well as `bulk`:

```bash
uv add 'graflo[bulk,s3]'
uv run graflo tables load s3://lake/graph --target-path neo4j.yaml \
    --bulk --staging-dir /data/staging/load-1
```

- The endpoint and credentials come from boto3's standard chain: `AWS_*`
  variables, profiles, instance roles, and `AWS_ENDPOINT_URL` for an
  S3-compatible service. To name them instead, give the store's root as a
  files connection (`root:` in the connection file), or pass one with
  `--storage-path` to `graflo tables`:

  ```yaml
  endpoint_url: http://127.0.0.1:8333
  region: us-east-1
  access_key_id: '...'
  secret_access_key: '...'
  ```

  From Python, pass a `FilesConnConfig` as `GraphTablesConfig(root=...)`.
- Nothing the store, a version or a watermark holds names the credentials.
- DuckDB reads the Parquet files in place through its `httpfs` extension,
  which it downloads on first use; on a host without network access, install
  it beforehand (`INSTALL httpfs`).
- A run writes each Parquet file in its staging directory, uploads it whole
  and keeps the local copy; a catalog entry, created by a conditional put,
  commits the version. The store needs an S3 service that honours
  `If-None-Match` on a put.
- Staging directories, `diff --out` and `bundle --out` stay local
  directories. An upsert run into an `s3://` store stages in a temporary
  directory unless the connection names a `staging_dir`.

## Which columns does a table have?

A vertex table has the identity properties, the other declared properties, then
`_key` (the typed identity key) and `_hash` (a digest of the row's values). An
edge table has `_src_<field>` for each identity property of its source,
`_dst_<field>` for each of its target, the edge's own fields, `_key` and
`_hash`. Only declared properties are written.

Every column is typed. A declared property is stored as its type, in the form
every write path stores it (see [supported property types](../concepts/architecture/core_components.md#supported-property-types)):
`"12"` for an `INT` becomes `12`, a blank string is null, and a record whose
value does not fit is refused whole, into the document-error sink. `FLOAT` and
`DOUBLE` are both stored as `double`. An untyped field takes the
type its values agree on, which its column in `snapshot.yaml` then records for
every later version; values that agree on no type stop the run, naming the field.

## What can it not hold?

What bulk mode cannot load (see [bulk load](bulk_load.md)): steps that look up
stored vertices.

An `assigned` vertex needs its UUID from the source. A run that writes a
version mints none, so that two runs over the same input give the same
version; a record whose assigned vertex has no UUID is refused whole and goes
to the document-error sink.

The store has no index and no query language. Reads run in DuckDB: a vertex
is looked up by its identity, an edge by an endpoint's, and a filter runs in
SQL unless one of its values does not fit its field's type, when it is matched
row by row. A read during a run sees the run's writes, at a cost that grows
with what the run wrote to the table read rather than with the store.
