# Guides

A guide takes you through one task from start to finish: what you need, the
steps, and what you should see at the end. Find your task in the table below.
If you are new to GraFlo, start with the [Quick start](../getting_started/quickstart.md)
and [Creating a manifest](../getting_started/creating_manifest.md); the guides
assume you have a manifest or a graph to work with.

## I want to...

| I want to... | Guide | Runnable example |
|---|---|---|
| Connect GraFlo to my database, with settings from environment variables, code or a YAML file | [Database connections](database_connections.md) | [Credentials outside the manifest (11)](../examples/connection-proxy/index.md) |
| Choose which database, graph or namespace my data is written to, or use one an administrator created | [Graph namespace and schema](graph_namespace_and_schema.md) | — |
| Find which fields identify my records before I write the manifest | [Identity inference](identity_inference.md) | [Find what identifies a record (15)](../examples/identity-inference/index.md) |
| Join classes from two manifests into one, step by step from a shared key to one declared for the join | [Joining classes by identity](identity_joins/index.md) | [Combine two manifests (20)](../examples/manifest-union/index.md) |
| Get a first manifest from a SQL database I already have | [SQL schema inference](sql_schema_inference.md) | [A graph from a PostgreSQL database (09)](../examples/infer-from-postgres/index.md) |
| Change my manifest: rename, add, re-key or remove a type or a property | [Evolving a manifest](evolving_a_manifest.md) | [Version control for a manifest (22)](../examples/version-control/index.md) |
| Keep manifests in one order so `git diff` shows only real changes, and see a change as operations | [Reviewing manifest changes](reviewing_manifest_changes.md) | — |
| Read REST API addresses and credentials from environment variables | [API env wiring](api_env_wiring.md) | [API sources from environment variables (12)](../examples/api-env-config/index.md) |
| Move a graph from one database to another | [Graph DB migration](graph_db_migration.md) | [A graph as versioned tables, without a database (14)](../examples/graph-tables/index.md) |
| Save a graph to files and load it back | [Graph export and replay](graph_export_and_replay.md) | [A graph as versioned tables, without a database (14)](../examples/graph-tables/index.md) |
| Keep a graph up to date as source records change, are deleted or arrive out of order | [Keeping a graph up to date](maintained_graph.md) | [Records that change, disappear and arrive late (24)](../examples/maintained-graph/index.md) |
| Keep raw payloads (API records, files, texts) once, with an index of which run wrote each | [Keeping payloads in a lake](lake.md) | — |
| Load a large graph into an empty database | [Bulk load](bulk_load.md) | [Load a large graph in bulk (13)](../examples/bulk-load/index.md) |
| See my manifest as a picture: which types connect, what identifies each, which resource writes what | [Drawing a manifest](drawing_a_manifest.md) | [CSV files into a graph (01)](../examples/csv-two-resources/index.md) |
| Hand my model to a tool that does not use GraFlo: a JSON Schema, OWL and SHACL, or Apache Ossie | [Exporting without GraFlo](exporting_without_graflo.md) | — |
| Write a schema in a few lines of YAML, or bring one from neo4j-graphrag | [Writing a short schema](short_schema.md) | — |
| Import only the parts of GraFlo I use, and know which layer my code belongs to | [Importing and layering](importing.md) | — |
| Add support for a new database | [Adding a database backend](adding_a_backend.md) | — |

## Tasks without a guide

These tasks are covered by a concept page or an example instead.

| I want to... | Read |
|---|---|
| Ingest messages from Kafka topics | [Kafka connector](../concepts/connectors/kafka_connector.md) |
| Look at a source before writing a manifest | [Sampling and profiling](../concepts/schema/sampling_and_profiling.md) |
| Link records that carry only an alternative identifier, such as a serial number | [Vertex identity](../concepts/schema/vertex_identity.md#a-source-that-knows-only-another-identifier), [Link by an alternative identifier (16)](../examples/secondary-identities/index.md) |
| Change the schema of a database that already holds data | [Schema migration](../concepts/operations/migration_and_practices.md) |
| Keep the history of a manifest and merge branches | [Version control](../concepts/schema/versioning.md), [Version control for a manifest (22)](../examples/version-control/index.md) |
| Build a graph from an ontology and RDF data | [A graph from an ontology and RDF data (10)](../examples/infer-from-rdf/index.md) |

## What to read next

- [Examples](../examples/index.md): runnable scripts, one question each.
- [Concepts overview](../concepts/index.md): the manifest and how ingestion works.
- [Glossary](../concepts/glossary.md): the terms used across these pages.
