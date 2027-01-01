# Graph export and migration

You have a labeled property graph in a database and you want it somewhere
else: in another database, in a graph-tables store, or in memory as Python
objects. GraFlo reads the graph without a [manifest](../glossary.md#manifest),
recovers its schema, and writes it to any backend it supports. This page
explains the three operations behind that and where the limits are. Two
guides do the tasks:
[move a graph from one database to another](../../guides/graph_db_migration.md)
and [save a graph to files and load it back](../../guides/graph_export_and_replay.md).

## Three operations

All three are methods of `GraphEngine`. Each takes the connection config of
the database to read.

| You want | Call | Returns |
|---|---|---|
| The schema of an existing graph | `infer_schema_from_graph(source)` | a `Schema` |
| Schema and data in memory | `export_graph(source)` | a `GraFloOutput`: `graph_schema` plus `data`, a `GraphContainer` (the graph held in memory before it is written) |
| Schema and data in another backend | `migrate_graph(source, target)` | nothing; the target holds the graph |

`infer_schema_from_graph` reads the schema and adapts its names to the
engine's `target_db_flavor`. `export_graph` reads the schema, then every
vertex and edge, and keeps the source's names. `migrate_graph` does what `export_graph`
does, then creates the schema on the target and writes the data. None of the
three needs a manifest: the schema comes from the source.

```python
from graflo import DBType, GraphEngine
from graflo.connections import ArangoConfig, Neo4jConfig

engine = GraphEngine(target_db_flavor=DBType.ARANGO)
engine.migrate_graph(
    Neo4jConfig.from_env(),
    ArangoConfig.from_env(),
    recreate_schema=True,
)
```

## Which backends can do what

Reading a schema and reading a whole graph are two different capabilities,
and not every backend has both.

| Backend | Schema can be introspected | Can be read as a graph (source of `export_graph` and `migrate_graph`) | Migration target |
|---|---|---|---|
| ArangoDB | yes | yes | yes |
| Neo4j | yes | yes | yes |
| FalkorDB | yes | yes | yes |
| PostgreSQL | yes | yes, in the table layout GraFlo writes | yes, as tables |
| Grafeo | yes | yes | yes |
| Graph tables | yes | yes, the latest version | yes, as a new version |
| TigerGraph | yes | no | yes |
| Memgraph | yes | no | yes |
| NebulaGraph | yes | no | yes |

`infer_schema_from_graph` works on every row. `export_graph` and
`migrate_graph` need a source that can be read as a graph, so a source in the
last three rows raises `ValueError` before anything is read. To move a graph
out of one of those, ingest the data it was built from into a graph-tables
store and migrate from there. For what else each backend supports, see
[Choosing a backend](../backends.md).

PostgreSQL is a graph source only when its tables have the layout GraFlo
writes to a PostgreSQL target (described [below](#what-a-migration-does)).
To build a graph from an ordinary relational database, infer a manifest from
it instead; see [A graph from a PostgreSQL database (09)](../../examples/infer-from-postgres/index.md).

The lists come from the connection classes, so code can ask:

```python
from graflo.db.conn import ConnectionCapability
from graflo.db.manager import ConnectionManager

ConnectionManager.graph_export_flavors()
# [DBType.ARANGO, DBType.NEO4J, DBType.FALKORDB, DBType.POSTGRES, DBType.GRAFEO,
#  DBType.GRAPH_TABLES, DBType.HYDRADB]
ConnectionManager.flavors_supporting(ConnectionCapability.SCHEMA_INTROSPECTION)
# all ten
```

## What a migration does

`migrate_graph(source, target)` runs these steps in order:

1. Opens one connection to the source and reads its schema. Neo4j, FalkorDB,
   ArangoDB and Grafeo have no schema catalog, so the schema is recovered by sampling
   `sample_limit` records per type (default 100); a property that appears in
   none of the sampled records is missed. PostgreSQL reads its catalog and a
   graph-tables store reads the `schema.yaml` of its latest version; neither
   samples.
2. Reads every vertex and every edge into a `GraphContainer`. `data_limit`
   caps the number of records per vertex type and per edge type; use it for a
   trial run.
3. Adapts the schema to the target, which comes from the target config, not
   from the engine. A name the target cannot store, such as a reserved word,
   gets a stored name, and the source name stays the logical one. A
   graph-tables store keeps the schema as it is.
4. Creates the target namespace (the database, graph or space) unless
   `create_namespace=False`, then the vertex and edge types.
   `recreate_schema` (default `True`) drops existing types first;
   `graph_target_namespace` overrides the namespace name. See
   [Graph namespace and schema](../../guides/graph_namespace_and_schema.md).
5. Removes existing records if `clear_data=True`, then writes vertices and
   edges.

On a PostgreSQL target each vertex type becomes a table. Each edge type
becomes a table named `{source}_{target}_{relation}_edges` (`relates` when the
edge has no relation) with the endpoint columns, one column per edge property,
and an `id` key so that parallel edges can coexist. An endpoint whose vertex
type has one identity property is stored in `source_id` or `target_id`. One with
a composite identity is stored in a column per field, `source__<field>` or
`target__<field>`; edge queries (`graph_neighbors`) refuse such a table,
because they address a vertex by one value.

## Graph tables

A graph-tables store keeps a graph as typed Parquet tables, one version per
run, in a directory or under `s3://`. As a migration target it receives the
graph as one new version; as a source it is read at its latest version. It is
not a database to serve a graph from: it has no index and no query language,
and every read scans the tables it reads. For streaming a database into a
store page by page, diffs between versions and loading a version back, see
[Graph tables](../../guides/graph_tables.md).

```python
from graflo.connections.graph_tables import GraphTablesConfig

store = GraphTablesConfig(root="artifacts/plant-graph")
```

## Limits

- `export_graph` and `migrate_graph` hold the whole graph in memory between
  reading and writing. `data_limit` bounds a trial run. To copy a large
  database without holding it, export it to a graph-tables store page by page
  (`graflo tables export`).
- Only ArangoDB, Neo4j, FalkorDB, PostgreSQL, Grafeo, HydraDB and a graph-tables store
  can be read as a graph.
- A sampled schema is a lower bound: it lists what the sample showed. Raise
  `sample_limit` when types have rare properties, or check the result of
  `infer_schema_from_graph` before you migrate.
- `GraphTablesConfig.from_docker_env()` raises `NotImplementedError`: a
  store has no container, so give it a `root`.
- Edge keys are tuples `(source, target, relation)` in Python. In JSON output
  a key becomes a JSON array string such as `["work_order","machine","services"]`.

## What to read next

- [Graph DB migration](../../guides/graph_db_migration.md): move a graph from one database to another.
- [Graph export and replay](../../guides/graph_export_and_replay.md): save a graph to files and load it back.
- [Graph tables](../../guides/graph_tables.md): versions, diffs, loads and exports of a store.
- [A graph as versioned tables, without a database (14)](../../examples/graph-tables/index.md): runnable scripts.
