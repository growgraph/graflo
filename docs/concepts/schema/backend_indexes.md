# Backend indexes

Every upsert looks up the stored vertex with the same identity, and without an
index on the identity properties each lookup scans the whole vertex type. This page
is for anyone who writes to a graph database with GraFlo: it says which indexes
GraFlo creates on each backend when it defines the schema, which ones you
declare yourself, and how Neo4j, Memgraph, FalkorDB and Grafeo match edges. After
reading it you know what to put in the `db_profile` block and what to leave to
GraFlo.

## Identity indexes and secondary indexes

GraFlo distinguishes two kinds of vertex index:

- The **identity index** covers the properties a vertex type upserts on: its
  natural key, or `id` for hash, funnel, blank and assigned vertices (see
  [Vertex identity](vertex_identity.md)). GraFlo creates it on every database
  backend. You do not declare it.
- **Secondary indexes** speed up other lookups. You declare them in the
  database profile of the manifest, `schema.db_profile`: per vertex type under
  `vertex_indexes`, per edge under `edge_specs[*].indexes`.

```yaml
schema:
    db_profile:
        vertex_indexes:
            machine:
            -   properties: [plant, model]
        edge_specs:
        -   source: work_order
            target: machine
            relation: targets
            indexes:
            -   properties: [opened_at]
```

An index entry takes `properties` and, optionally, `unique` (default `false`),
`type` (`persistent`, the default, `hash`, `skiplist` or `fulltext`) and
`name`. Every backend builds `persistent`, `hash` and `skiplist` as a plain
index. Only ArangoDB builds `fulltext`; on any other database a `fulltext`
index is refused when the schema is applied, with the vertex or edge it is
declared on. Graph tables build no index and ignore it. With
`unique: true`, the index is a uniqueness constraint over its properties together,
and a write that repeats their values is rejected.

An index over several properties is one index over them, in the order you list
them; put the property your lookups filter on most first. Some backends cannot
build every index: TigerGraph builds no edge index, no index over several
properties, no uniqueness constraint, and an index only on a `STRING`, `INT`,
`UINT` or `DATETIME` property (one stored as `STRING` counts), Memgraph builds edge indexes over one
property and without uniqueness, and NebulaGraph builds no uniqueness
constraint. An index you declare that the backend cannot build is refused
when the schema is applied, naming the vertex or edge and the properties. An index
GraFlo derives itself, for an identity or a secondary identity, is skipped
there with a warning instead.

`sparse` and `deduplicate` are ArangoDB index options; the other backends
ignore them.

An `edge_specs` entry can also set `relation_name`, the name the database
stores the relation under. TigerGraph native inverses are set per relation in
`db_profile.native_inverses`, not on a spec; see [Directed, undirected, and
bidirectional edges](../architecture/core_components.md#directed-undirected-and-bidirectional-edges).

## Indexes from secondary identities

Every [secondary identity](../glossary.md#secondary-identity) on a vertex adds
one non-unique index over its properties to `db_profile.vertex_indexes` when the
schema is loaded. You do not declare it. If `vertex_indexes` already has an
index on the same properties, GraFlo keeps yours and adds nothing.

The index is more than an optimization. Endpoint lookups filter on those
properties, and on NebulaGraph a filtered lookup cannot run without a tag index.

The index is non-unique because a secondary identity is only softly unique: a
unique index would reject exactly the duplicate values that the
[ambiguity policy](vertex_identity.md#when-a-lookup-matches-several-vertices)
exists to handle. An index you declare yourself on the same properties keeps the
`unique` setting you gave it.

TigerGraph accepts indexes on a single property only. A composite secondary
identity logs a warning and gets no index there; the lookup does not depend on
it, because GraFlo finds TigerGraph endpoints with an interpreted GSQL query.

NebulaGraph refuses a tag index on a string column unless the index gives a
length. GraFlo gives every string column in a tag index a length of 256. That
includes untyped properties and `DATETIME`, `DATE` and `UUID` properties, which
NebulaGraph stores as strings. When NebulaGraph rejects an index anyway, GraFlo
logs a warning, because every filtered read on that tag then fails with
`IndexNotFound`.

## The key property on each backend

A generated key (a hash or funnel digest, an assigned UUID, a blank id) is
stored in the vertex's first identity property. That property is `id` unless you name
it: `identity: [reading_key]` on the vertex, or `digest_property` on a merge. Any
name works on every backend, and the identity index follows the identity
properties whatever they are called.

| Backend | The database keys a vertex on |
|---|---|
| ArangoDB | `_key`, which GraFlo derives from the identity properties; `_id` is `<collection>/<_key>` |
| Neo4j, Memgraph, FalkorDB, Grafeo | nothing native: GraFlo finds a vertex by its identity property |
| HydraDB | a non-negative integer node id, hashed from the vertex type and identity; the original identity stays on the node |
| TigerGraph | the primary key, named after the identity properties |
| PostgreSQL | the table's primary key, over the identity properties |
| NebulaGraph | the vertex ID, built from the identity values; it has no name |

Off ArangoDB, a generated key stored under another name is copied into `id`
only when the vertex declares a property `id`: GraFlo writes no property the
schema does not declare. On Neo4j,
Memgraph, FalkorDB and Grafeo, a direct `fetch_edges` call names the property each end
is matched on with `from_key` and `to_key`, which default to `id`.

## Per backend

For the same limits at a glance, beside the other features of each backend, see
[Choosing a backend](../backends.md).

| Backend | Identity index | Declared vertex indexes | Declared edge indexes |
|---|---|---|---|
| Neo4j | A uniqueness constraint over the identity properties, created with the other indexes. If the server refuses a composite constraint, a plain index with a warning | `CREATE INDEX`, or a uniqueness constraint when `unique: true`; a constraint the server refuses is an error | A relationship index, or a uniqueness constraint when `unique: true` |
| Memgraph (3.2 or later) | One index over the identity properties and a uniqueness constraint over them, created with the other indexes | One index over the properties, plus a uniqueness constraint when `unique: true` | `CREATE EDGE INDEX ON :<relation>(<field>)`, one property only, never unique |
| FalkorDB | Each identity property indexed and a uniqueness constraint over them, created with the other indexes | Each property indexed (FalkorDB keeps one index per label), plus a uniqueness constraint when `unique: true` | The same, on the relationship type |
| Grafeo | Each identity property indexed, in the graph alone; no uniqueness constraint, since Grafeo's constraints are shared by every graph in a database file. `MERGE`, run one query at a time, keeps the identity unique | Each property indexed; `unique: true` is refused | None: Grafeo has no index on edge properties, so a declared one is refused |
| HydraDB | None. The hashed node id is the lookup key | None | None |
| NebulaGraph | A tag index over the identity properties, always created, because `LOOKUP` and filtered `MATCH` need it | A tag index; never unique | An edge index; never unique |
| ArangoDB | A unique persistent index over the identity properties, created with the collection; none when the identity is `_key`, which ArangoDB indexes itself | As declared, with `unique` and `type` applied | As declared, on each edge collection |
| TigerGraph | The primary key (`PRIMARY_ID`, or `PRIMARY KEY` for a composite identity), which TigerGraph indexes itself | One property only, never unique, on a string, integer or datetime. An index the server refuses is an error | None |
| PostgreSQL | The vertex table's `PRIMARY KEY` | `CREATE INDEX`, or `CREATE UNIQUE INDEX` when `unique: true` | The same, over the edge's property columns. Every edge table also gets an index on its target columns, and a unique index over its endpoint columns and the edge's identity properties, which covers its `identities` |
| Graph tables | None | None | None |

On ArangoDB, TigerGraph and PostgreSQL the identity is covered when the
collection, vertex type or table is created. On Neo4j, Memgraph, FalkorDB, Grafeo
and NebulaGraph, GraFlo creates the identity index together with the declared
indexes when it defines the schema.

On PostgreSQL an index name longer than 63 bytes, the identifier limit, is
shortened to a head and an 8-hex digest of the whole name, so two long names
sharing a prefix stay two indexes.

## Defining indexes without a schema

The low-level `define_vertex_indexes` call takes the schema as an optional
argument, and only the schema says which properties form each identity. Called
without it, Neo4j, Memgraph, FalkorDB and Grafeo get no identity index and GraFlo logs
a warning; NebulaGraph gets one anyway, and PostgreSQL gets no secondary
indexes. `GraphEngine.define_schema` and `define_and_ingest` always pass the
schema. Pass it yourself when you call `define_vertex_indexes` or
`define_indexes` directly.

Writing never creates an index, on any backend. Upserting into a database whose
schema was not defined is still correct, but each lookup scans.

## Edge upserts and `MERGE` (Cypher backends)

An edge is identified by its endpoints and its relation. On the Cypher
backends it is written with `MERGE`: the endpoints are matched on their vertex
identities, and the relationship on its type. Without `identities` there is one
edge per pair of endpoints and relation, and the last record's properties
overwrite the stored ones. Properties are written, never matched on.

To keep several edges between the same two vertices, declare which properties
tell them apart: `identities: [[source, target, since]]` merges on `since` as
well. GraFlo takes those names from the first entry of `identities`, leaving
out the `source` and `target` tokens and turning a `relation` token into the
relationship's `relation` property. A record that lacks one of them matches an
edge that lacks it too.

PostgreSQL keys every edge table on the same properties, less a `relation`
token, since each relation has its own table: a unique index over the endpoint
columns and the identity properties, `NULLS NOT DISTINCT`, so it needs
PostgreSQL 15 or later. An edge write that finds its key taken updates the
edge's other properties.
An edge table whose key is missing or covers other columns, as one created by
an earlier version, gets its key at schema definition or on its first ingest.
That fails with a clear error if the table holds rows the key would merge,
such as parallel edges told apart by a property no identity names.

An edge's `identities` also feed edge indexes, which are defined with the
schema. The `MERGE` key is chosen separately, when the graph is written. Keep
both in line with the uniqueness you intend for the edge.

## What to read next

- [Vertex identity](vertex_identity.md): what the identity properties are for each
  identity mode.
- [Directed, undirected, and bidirectional
  edges](../architecture/core_components.md#directed-undirected-and-bidirectional-edges):
  how edge direction and inverses are stored on each backend.
