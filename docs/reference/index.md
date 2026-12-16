# API Reference

This section provides detailed API documentation for all graflo components and modules.

The per-module pages below are **generated at build time** from the source tree
by `docs/_build/gen_pages.py`, which walks `graflo/**/*.py` and renders an
`mkdocstrings` page for each module. Nothing under `reference/` needs to be
written by hand, and a hand-written page at a module's path is inert -- the
generator replaces it before anything renders. To document a module, add
docstrings to it.

This page and the two section overviews (`data_source/`, `rdf/`) are the
exceptions. An overview at `reference/<pkg>/index.md` shares a URL with the
generated package page, so the generator skips any package whose overview
exists on disk — which means an overview must carry its own `::: graflo.<pkg>`
block to document the package itself.

## Architecture

Core architectural components that define the graflo framework:

- **[Schema](architecture/schema.md)**: Graph schema definition and management
- **[GraphManifest](architecture/contract/manifest.md)**: Canonical top-level config contract
- **[Vertex](architecture/schema/vertex.md)**: Vertex configuration and properties
- **[Edge](architecture/schema/edge.md)**: Edge configuration and relationship management
- **[Resource](architecture/contract/ingestion/resource.md)**: Data source mapping and transformation
- **[Actor](architecture/pipeline/runtime/actor.md)**: Document processing pipeline (runtime)
- **[Transform](architecture/contract/ingestion/transform.md)**: Transform definitions (`Transform`, `ProtoTransform`)
- **[Pipeline runtime](architecture/pipeline/runtime.md)**: Executor and assembly
- **[Graph types](architecture/graph_types.md)**: Runtime graph structures (contexts, containers, indexes)
- **[Evolution](architecture/evolution.md)**: Typed operations on a manifest, their inverses, diffs, merges and history
- **[Conformance profiles](architecture/profile.md)**: Rules a manifest is checked against (`graflo check`)
- **[Graph tables layout](architecture/tables.md)**: The column contract and layout of a graph-tables store
- **[Utilities](architecture/util.md)**: Common utility functions

## Database Operations

Database connection and management components:

- **[Connection Manager](db/manager.md)**: Database connection lifecycle management
- **[ArangoDB](db/arango.md)**:
  - [Connection](db/arango/conn.md): ArangoDB-specific connection implementation
  - [Query](db/arango/query.md): AQL query execution and utilities
  - [Utilities](db/arango/util.md): ArangoDB-specific utility functions
- **[Neo4j](db/neo4j.md)**:
  - [Connection](db/neo4j/conn.md): Neo4j-specific connection implementation
- **[Cypher helpers](db/cypher.md)** — Shared Cypher utilities ([escape](db/cypher/escape.md), [relationship MERGE](db/cypher/rel_merge.md))
- **[FalkorDB](db/falkordb.md)**:
  - [Connection](db/falkordb/conn.md): FalkorDB-specific connection implementation
- **[Memgraph](db/memgraph.md)**:
  - [Connection](db/memgraph/conn.md): Memgraph-specific connection implementation
- **[Grafeo](db/grafeo.md)**:
  - [Connection](db/grafeo/conn.md): Grafeo connection, an embedded database in the Python process
- **[TigerGraph](db/tigergraph.md)**:
  - [Connection](db/tigergraph/conn.md): TigerGraph-specific connection implementation with REST++ API and GSQL support
- **[NebulaGraph](db/nebula.md)**:
  - [Connection](db/nebula/conn.md): NebulaGraph connection implementation with dual v3.x/v5.x support
  - [Adapter](db/nebula/adapter.md): Version-agnostic client adapter layer (v3 Thrift, v5 gRPC)
  - [Query](db/nebula/query.md): nGQL and GQL query builders
  - [Utilities](db/nebula/util.md): Type mapping, value serialization, VID generation, filter rendering
- **[PostgreSQL](db/postgres.md)**:
  - [Connection](db/postgres/conn.md): PostgreSQL connection, SQL schema introspection (3NF source), and **graph target** writes (vertex + junction edge tables)
  - [Schema Inference](db/postgres/schema_inference.md): Automatic schema generation from PostgreSQL 3NF databases
  - [Resource Mapping](db/postgres/resource_mapping.md): Mapping PostgreSQL tables to graflo Resources
  - [Type Mapping](db/postgres/types.md): PostgreSQL to graflo type conversion

## RDF

Manifest serialization and domain ontology inference:

- **[Manifest ↔ RDF (`graflo.rdf`)](rdf/index.md)**: `ManifestRdfSerializer`, `ManifestRdfDeserializer`, GraFlo meta-ontology
- **[RDF inference (`RdfInferenceManager`)](hq/rdf_inferencer.md)**: User OWL/RDFS TBox → GraFlo `Schema` + ingestion
- **[Domain ontology (`graflo.rdf.tbox`)](rdf/tbox.md)**: a schema as an OWL 2 RL ontology and as SHACL shapes

## Other formats

Schemas and manifests in formats a reader without GraFlo can use:

- **[GSTL JSON Schema](architecture/contract/json_schema.md)**: `manifest_json_schema()` and `normal_json_schema()`, a manifest's shape in authoring and normal form
- **[Compact notation](interop/compact.md)**: `from_compact`, `to_compact`
- **[neo4j-graphrag `GraphSchema`](interop/neo4j_graphrag.md)**: a schema as a `GraphSchema` document and back
- **[Apache Ossie](interop/ossie.md)**: a manifest as an Ossie ontology, semantic model and mapping (experimental)

## Core Components

Main graflo functionality:

- **[Caster](hq/caster.md)**: Main data ingestion and transformation engine
- **[Ingestion parameters](hq/ingestion_parameters.md)**: `IngestionParams`, row-error policy types, and batch cast results (`CastBatchResult`, …) — see also the **[Parallelism](../concepts/ingestion/parallelism.md)** concept page for how the concurrency knobs interact
- **[Data Sources](data_source/index.md)**: Data source abstraction layer (files, APIs, SQL, Kafka, in-memory)
- **[Graph tables](hq/tables.md)**: Versioned Parquet graph tables: export, diff, apply and load
- **[Linking](link.md)**: Linking records to stored vertices over the key contract
- **[Ontology](onto.md)**: Core data types and enums

## Utilities

Helper modules and utilities:

- **[Chunker](data_source/chunker.md)**: Data chunking and batching utilities
- **[Merge](architecture/graph_types/merge.md)**: Data merging and deduplication
- **[Transform](util/transform.md)**: Data transformation utilities
- **[Miscellaneous](util/misc.md)**: Other utility functions

## Filtering

Data filtering and query capabilities:

- **[Ontology](filter/onto.md)**: Filter expression system and operators

## Visualization

Graph visualization and plotting:

- **[Plotter](plot/plotter.md)**: Graph visualization and schema plotting utilities

## Command Line Interface

The `graflo` command groups every verb; each is also installed as its own
console script, so `graflo ingest ...` and `ingest ...` are the same code.

- **[`graflo`](cli/main.md)**: the umbrella group
- **[Version control](cli/commit.md)**: `commit`, `log`, `verify`, `checkout`, `merge`, `revert`, `stamp` (see [Version control](../concepts/schema/versioning.md#cli))
- **[Ingest](cli/ingest.md)**: Data ingestion commands
- **[Schema migration](cli/migrate_schema.md)**: plan and execute changes against a database
- **Manifest ↔ RDF**: `manifest-to-rdf`, `rdf-to-manifest` (see [GraFlo ontology](../concepts/schema/ontology.md#cli))
- **[Other formats](cli/export.md)**: `json-schema`, `schema-to-owl`, `schema-to-shacl`, `schema-to-ossie` (see [Exporting without GraFlo](../guides/exporting_without_graflo.md)); `schema-to-compact`, `schema-from-compact`, `schema-to-neo4j-graphrag`, `schema-from-neo4j-graphrag` (see [Writing a short schema](../guides/short_schema.md))
- **[Database Management](cli/manage_dbs.md)**: Database administration commands
- **[Schema Visualization](cli/plot.md)**: Schema visualization commands
- **[XML to JSON](cli/xml2json.md)**: XML data conversion utilities

## Getting Started

- [Installation](../getting_started/installation.md)
- [Quick Start Guide](../getting_started/quickstart.md)
- [Concepts](../concepts/index.md)
- [Examples](../examples/index.md)

## Contributing

For information on contributing to graflo, see the [Contributing Guide](../contributing.md).
