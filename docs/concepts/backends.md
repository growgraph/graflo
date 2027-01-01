# Which graph database should I use with GraFlo?

One manifest loads into ten targets, but they do not all offer the same
features. This page is for anyone choosing where to put a graph. Start with the
tree: it leads to a target from what you need. The tables behind it show what
GraFlo does on each target, and what each server's free edition allows, so you
can rule out a database before you install it.

## Which target fits what you need?

If you already run one of these databases, keep it and check the tables for what
it lacks. Otherwise, answer from the top. The first `yes` decides, so check the
target you reach against the tables for anything else you need.

```mermaid
flowchart TD
    DUMP(["Should the graph be versioned<br/>Parquet tables, not a server?"])
    EMBEDDED(["Should the database run inside your<br/>Python process, with no server?"])
    POSTGRES(["Must the graph live in PostgreSQL?"])
    SPAN(["Must one graph span servers,<br/>on a free licence?"])
    FULLTEXT(["Do you need a fulltext index?"])
    TYPES(["Should the database enforce<br/>declared property types?"])
    FREE(["Do you need several graphs on one server,<br/>or a replica on a free licence?"])
    GUARD(["Do you need union merge<br/>or several graphs?"])

    FILE_LEAF["<b>Graph tables</b><br/>a version per run;<br/>reads scan the tables"]
    EMBEDDED_LEAF["<b>Grafeo</b><br/>in memory, one process per file;<br/>alpha"]
    POSTGRES_LEAF["<b>PostgreSQL</b><br/>scalars stored as TEXT"]
    SPAN_LEAF["<b>NebulaGraph</b><br/>no parallel edges or<br/>list properties"]
    FULLTEXT_LEAF["<b>ArangoDB</b><br/>free edition: 100 GiB,<br/>no commercial production"]
    TYPES_LEAF["<b>TigerGraph</b> or <b>NebulaGraph</b><br/>TigerGraph free edition:<br/>one server, 300 GB"]
    DEFAULT_LEAF["<b>Neo4j</b><br/>free edition: one graph<br/>per server, no cluster"]
    GUARD_LEAF["<b>FalkorDB</b><br/>all data in memory;<br/>read the licence file"]
    REPLICA_LEAF["<b>Memgraph</b> or <b>HydraDB</b><br/>Memgraph: one graph per server,<br/>in memory by default; BSL 1.1<br/>HydraDB: object storage, ELv2"]

    DUMP -- yes --> FILE_LEAF
    DUMP -- no --> EMBEDDED
    EMBEDDED -- yes --> EMBEDDED_LEAF
    EMBEDDED -- no --> POSTGRES
    POSTGRES -- yes --> POSTGRES_LEAF
    POSTGRES -- no --> SPAN
    SPAN -- yes --> SPAN_LEAF
    SPAN -- no --> FULLTEXT
    FULLTEXT -- yes --> FULLTEXT_LEAF
    FULLTEXT -- no --> TYPES
    TYPES -- yes --> TYPES_LEAF
    TYPES -- no --> FREE
    FREE -- no --> DEFAULT_LEAF
    FREE -- yes --> GUARD
    GUARD -- yes --> GUARD_LEAF
    GUARD -- no --> REPLICA_LEAF

    classDef target stroke:#E67E22,stroke-width:2px
    class FILE_LEAF,EMBEDDED_LEAF,POSTGRES_LEAF,SPAN_LEAF,FULLTEXT_LEAF,TYPES_LEAF,DEFAULT_LEAF,GUARD_LEAF,REPLICA_LEAF target
```

- **Graph tables:** a store of typed Parquet tables, one version per run, on a
  local path or `s3://`. It has no index and no query language, and every read
  scans the tables it reads. Keep the graph there, read it with any engine that
  reads Parquet, and load a version into a database to serve it. See
  [graph tables](../guides/graph_tables.md).
- **Grafeo:** an embedded database: it runs inside the Python process that
  loads the graph, from a file or from memory, with no server to install.
  [Its graph data stays in memory](https://github.com/GrafeoDB/grafeo), one
  process at a time opens a file, and the project calls itself alpha. Use it for
  notebooks, tests and graphs that fit in memory.
- **One graph per server:** Neo4j Community and Memgraph hold one database for
  your data, so one server holds one schema. Neo4j Enterprise holds one per
  namespace. See
  [Neo4j and Memgraph](../guides/graph_namespace_and_schema.md#neo4j-and-memgraph).
- **HydraDB:** a graph database on object storage. A local node serves one
  graph id over Bolt. GraFlo hashes each identity to the integer node id
  HydraDB requires, stores the original identity on the node, and builds no
  index. Nested objects are refused. See
  [HydraDB](https://github.com/hydra-db/hydradb).
- **Memory:** FalkorDB [keeps its data in memory](https://docs.falkordb.com/design/),
  and Memgraph [does by default](https://memgraph.com/docs/fundamentals/storage-memory-usage);
  its on-disk mode is experimental. Size the server for the whole graph.
- **Size:** Neo4j Community's [store format](https://neo4j.com/docs/operations-manual/current/database-internals/store-formats/)
  holds up to 2^35, about 34 billion, nodes and as many relationships.
- **Read guard** and **union merge:** see [aspects](schema/aspects.md).
- **Licences:** the [free edition table](#what-the-free-editions-allow) says what
  each licence allows. Read it before you offer a graph database to others as a
  service.

The tree weighs features and licence terms, not speed. In the tables below,
`refused` means GraFlo raises an error when the schema is applied, naming what it
cannot build. `no` means the target does not have the feature.

## Indexes

| Backend | Composite on vertices | Composite on edges | Unique on vertices | Unique on edges | Edge index | Fulltext |
|---|---|---|---|---|---|---|
| ArangoDB | yes | yes | yes | yes | yes | yes |
| Neo4j | yes | yes | yes | yes | yes | refused |
| Memgraph | yes | refused | yes | refused | yes | refused |
| FalkorDB | per field | per field | yes | yes | yes | refused |
| TigerGraph | refused | refused | refused | refused | refused | refused |
| NebulaGraph | yes | yes | refused | refused | yes | refused |
| PostgreSQL | yes | yes | yes | yes | yes | refused |
| Grafeo | per field | refused | refused | refused | refused | refused |
| HydraDB | no | no | no | no | no | no |
| Graph tables | no | no | no | no | no | no |

- `refused` applies to an index you declare. One GraFlo derives itself, for an
  identity or a secondary identity, is skipped with a warning instead.
- `per field`: FalkorDB keeps one index per label, so each field is indexed
  separately. A `unique` index is still one constraint over the fields together.
- Grafeo has no index on edge properties. Its uniqueness constraints are shared
  by every graph in a database file, so GraFlo builds none there: identity is a
  plain index, kept unique because GraFlo writes with `MERGE`, one query at a
  time.
- HydraDB builds no schema index. GraFlo records the schema and writes no
  `CREATE INDEX` or `CREATE CONSTRAINT`.
- GraFlo builds no vector index on any target.

[Backend indexes](schema/backend_indexes.md) has the statements behind each cell.

## Types and constraints

| Backend | Declared types reach the schema | List properties | Vertex identity enforced by | Parallel edges | Undirected edge type | Reverse read |
|---|---|---|---|---|---|---|
| ArangoDB | no | yes | unique index or `_key` | yes | no | same as forward |
| Neo4j | no | yes | uniqueness constraint | yes | no | little cost |
| Memgraph | no | yes | index and uniqueness constraint | yes | no | little cost |
| FalkorDB | no | yes | uniqueness constraint | yes | no | little cost |
| TigerGraph | yes | yes | primary key | yes | yes | needs a declared inverse |
| NebulaGraph | yes | refused | vertex ID built from the identity | no | no | reverse clause |
| PostgreSQL | lists only | yes | primary key | yes | no | same as forward |
| Grafeo | no | yes | `MERGE` on the identity | yes | no | little cost |
| HydraDB | no | yes | hashed integer node id; original identity stored on the node | yes | no | little cost |
| Graph tables | yes | yes | one row per identity in a version | yes | no | index built on read |

- **Declared types reach the schema:** where it says `no`, a value is stored as
  it arrives. PostgreSQL stores every scalar as `TEXT`. See
  [supported property types](architecture/core_components.md#supported-property-types).
- **Parallel edges:** several edges between the same two vertices, told apart by
  the properties in the edge's `identities`. NebulaGraph writes every edge at
  rank 0 and keeps the first.
- **Reverse read:** on TigerGraph, an undirected edge type also reads both ways.
  See [directed, undirected, and bidirectional
  edges](architecture/core_components.md#directed-undirected-and-bidirectional-edges).
- **Datetimes on Grafeo:** stored as instants in UTC. A value with a time zone
  is converted to UTC, and every datetime reads back in UTC.
- **HydraDB values:** integers, floats, booleans, strings, and lists of those.
  Dates become ISO-8601 strings. Nested objects are refused. Node ids are
  non-negative integers, so GraFlo hashes each vertex type plus its identity
  and stores the original identity on the node. Batches are at most 1024 rows.
  See the HydraDB notes below.
- **Multiple labels:** each vertex type writes one label on every target.
- **Existence constraints:** GraFlo creates none on a graph database. PostgreSQL
  edge tables declare their endpoint columns `NOT NULL`.

## Reading and changing a graph

| Backend | Read back whole | Schema introspection | Migration DDL | Extend schema | Delete | Delete a scope | Read guard | Union merge | Bulk load |
|---|---|---|---|---|---|---|---|---|---|
| ArangoDB | yes | sampled | yes | yes | yes | no | yes | no | yes |
| Neo4j | yes | sampled | yes | yes | yes | yes | yes | yes | yes |
| Memgraph | no | sampled | no | yes | yes | no | yes | no | yes |
| FalkorDB | yes | sampled | no | yes | yes | yes | yes | yes | yes |
| TigerGraph | no | catalog | no | no | yes | no | yes | no | yes |
| NebulaGraph | no | sampled | no | no | yes | no | no | no | yes |
| PostgreSQL | yes | catalog | no | yes | yes | no | yes | no | yes |
| Grafeo | yes | sampled | no | yes | yes | yes | yes | yes | yes |
| HydraDB | yes | sampled | no | yes | yes | yes | no | no | no |
| Graph tables | yes | catalog | no | yes | yes | yes | yes | yes | yes |

- **Read back whole:** the target can be the source of `export_graph` and
  `migrate_graph`. See
  [graph export and migration](operations/graph_export_migration.md).
- **Schema introspection:** `sampled` recovers a schema from sampled records, so
  a property that appears in none of them is missed.
- **Migration DDL:** see [schema migration](operations/migration_and_practices.md),
  including how it treats a database that already holds a graph.
- **Extend schema:** `graflo tables apply` can add types, edges and properties to a
  database that holds a graph. See
  [adding a type or a property](../guides/graph_tables.md#how-do-i-add-a-type-or-a-property).
- **Delete** and **Delete a scope:** see
  [removing vertices and edges](operations/deleting_instances.md).
- **Read guard** and **Union merge:** see [aspects](schema/aspects.md).
- **Bulk load:** loads an empty target without lookups. See
  [bulk load](../guides/bulk_load.md).

## What the free editions allow

These are the vendors' published terms for the version named, not GraFlo's. They
change, so read the linked page and the licence before you rely on a row.

| Server | Free edition and licence | Limits in the terms | Clustering or replication | Multiple databases | Checked against |
|---|---|---|---|---|---|
| ArangoDB | Community Edition, [ArangoDB Community License](https://docs.arango.ai/arangodb/stable/features/) | 100 GiB dataset; no commercial use in production | all Enterprise features included since 3.12.5 | [yes](https://docs.arango.ai/arangodb/stable/concepts/data-structure/databases/) | 3.12.13 |
| Neo4j | [Community Edition](https://neo4j.com/docs/operations-manual/current/introduction/), GPLv3 | [key, existence and property type constraints](https://neo4j.com/docs/cypher-manual/current/schema/constraints/create-constraints/) are Enterprise | no | no, one beside `system` | 2026.10 |
| Memgraph | Community Edition, [Business Source License 1.1](https://raw.githubusercontent.com/memgraph/memgraph/master/licenses/BSL.txt) | internal business purposes; no embedding or distribution to third parties, database-as-a-service or competing product | [replication with manual failover](https://memgraph.com/docs/clustering/replication); automatic failover is Enterprise | [Enterprise only](https://memgraph.com/docs/database-management/multi-tenancy) | 3.14 |
| FalkorDB | no separate edition; [SSPLv1 or AGPLv3](https://docs.falkordb.com/references/license), at your choice; earlier releases differ | under SSPLv1, offering it as a service means releasing that service's source; under AGPLv3, users of a modified version over a network must be offered its source | [replication](https://docs.falkordb.com/operations/replication.html); [clustering](https://docs.falkordb.com/operations/cluster.html) places whole graphs on shards | [yes](https://docs.falkordb.com/commands/graph.list.html) | 6.4.1 |
| TigerGraph | Community Edition, [free proprietary licence](https://www.tigergraph.com/license-agreement/) | 300 GB of graph and vector data; the licence covers internal use and bars running or publishing benchmarks | [single server only](https://www.tigergraph.com/docs/tigergraph-server/4.2/intro/comparison-of-editions) | not stated for this edition | 4.2.5 |
| NebulaGraph | Community Edition, [Apache-2.0](https://docs.nebula-graph.io/3.8.0/1.introduction/1.what-is-nebula-graph/) | none in the licence | [yes](https://docs.nebula-graph.io/3.8.0/4.deployment-and-installation/2.compile-and-install-nebula-graph/deploy-nebula-graph-cluster/) | [yes, graph spaces](https://docs.nebula-graph.io/3.8.0/3.ngql-guide/9.space-statements/1.create-space/) | 3.8.0 |
| PostgreSQL | [PostgreSQL License](https://www.postgresql.org/about/licence/) | none in the licence | [streaming replication](https://www.postgresql.org/docs/current/warm-standby.html) | [yes](https://www.postgresql.org/docs/current/managing-databases.html) | 18.6 |
| Grafeo | one edition, [Apache-2.0](https://github.com/GrafeoDB/grafeo/blob/main/LICENSE) | none in the licence | no; embedded, one process per file | yes, named graphs in one file | 0.6.3 |
| HydraDB | one edition, [Elastic License 2.0](https://github.com/hydra-db/hydradb/blob/main/LICENSE) | source-available; not an OSI licence | query nodes share object storage | one graph id per local node | 0.6.0 |

The `Multiple databases` column is what the server allows. On Memgraph, GraFlo
does not use more than one, whatever the edition allows.

**Missing identity properties:** on [Neo4j](https://neo4j.com/docs/cypher-manual/current/schema/constraints/create-constraints/)
and [FalkorDB](https://docs.falkordb.com/commands/graph.constraint-create.html),
a uniqueness constraint does not apply to a vertex that lacks one of its fields.
GraFlo's identity constraint there does not catch a missing field.

## What to read next

- [Database connections](../guides/database_connections.md): point GraFlo at the
  database you chose.
- [Backend indexes](schema/backend_indexes.md): which indexes to declare.
- [Graph DB migration](../guides/graph_db_migration.md): move a graph if you
  change your mind.
