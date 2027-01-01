# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- HydraDB is a target backend. GraFlo writes and reads a graph on a HydraDB
  node over Bolt (`graflo[hydradb]`). Node ids are hashed integers, original
  identities stay on the nodes, and indexes are not built.

## [2.3.1] - 2026-12-28

### Fixed

- A three-way merge reports a conflict when one side sets a type's `derived` mark (`set_type_marks`)
  and the other edits a resource that writes the type. It used to depend on which side was left.
- A three-way merge of maintained manifests gives one result whichever side is left when one side
  adds edges or properties to a resource and the other edits its aggregate block or gives it a vertex
  root. It used to raise `MergeError`, or place the edge differently, on one of the two orders.
- A run over a graph-tables store on object storage reads its parent's aggregate and support tables
  with the store's credentials. It used to fail with HTTP 404 once the parent held aggregates.
- A three-way merge runs the resources both sides add in one order, whichever side is left: each
  side's own order holds, and names decide the rest. Two sides that add the same resources in
  opposite orders now conflict on `resource-order`.
- On a maintained manifest, a branch that adds a property and an edge that needs it can be diffed and
  merged; both were refused.
- On a maintained manifest, an op may remove the last edge a resource defines as a root; it was refused.
- On a maintained manifest, a branch that removes a type or replaces a resource, and adds an edge its
  aggregate block can place only then, can be diffed and merged; both were refused. A change set is now
  refused for declarations that cannot follow its resources where it ends, not after each op.
- A migration (`MigrationExecutor.execute_plan`) runs on a database that holds data; it was refused.
- A large FalkorDB bulk load no longer fails while counting what it wrote, nor an export of a large
  FalkorDB graph on the server's default query time limit.
- A FalkorDB read of more rows than the server's `RESULTSET_SIZE` (10,000 by default) returns them all;
  it was cut without an error, and an export with a larger page size stopped early.
- On FalkorDB and Grafeo, reading or deleting edges by their endpoint keys uses the key index; each chunk
  used to scan the whole source type.
- A TigerGraph bulk load states its time limit with each request, instead of the server's default.
- TigerGraph builds the declared vertex indexes, in one schema change. The server refused every one and
  no error was reported; now a refusal is an error, and an index on a type TigerGraph cannot index is
  refused by name.
- Clearing a TigerGraph graph's data sends one delete per vertex type, no longer after a query the server
  could not parse, and a refused delete is no longer taken for a cleared type.
- Loading a manifest no longer scans every vertex type for each resource.

### Changed

- Defining a schema on TigerGraph runs one schema-change job for vertex and edge types together, when it
  fits in `max_job_size`; it ran at least two.
- The docker test services move to PostgreSQL 18.7, ArangoDB 3.12.15, Neo4j 2026.11.0, SeaweedFS 4.59
  and FalkorDB 6.4.1. FalkorDB's image now runs Valkey, which cannot read the old volume: run
  `./cleanup-all.sh falkordb` before the first start, or migrate it (`docker/README.md`).

## [2.3.0] - 2026-12-28

### Added

- Container writers (`ingestion_model.container_writers`, each a `name` and an aggregate block): a
  root type may have resources and container writers as writers. `write_container_parts(manifest,
  container, store, writer=…, removed={type: [keys]})` writes a writer's parts.
- The aggregate lift completes a container writer from its roots (spec `container_writers`).
- Evolution op `set_container_writers`; `set_maintained` carries `container_writers`. Both create the
  ingestion block when it is absent.
- `Assertion` gains `subject_type`, `subject_key`, `object_type` and `record_hash`; a relation's
  `value` is its target's key. The aggregate lift makes it a member of `SourceRecord`.
- `Assertion -wasGeneratedBy-> Activity` names the cast that read a statement; `Statement` gains
  `record_hash` and `activity`.
- `Assertion -wasAttributedTo-> Agent` names who confirmed a statement; `Statement` gains `agent`,
  the agent's key.
- `aspect_members` reports `Activity`, the `wasGeneratedBy` edges and the assertion's
  `wasAttributedTo`.
- `vocabulary.TYPE` (`rdf:type`): the predicate of a statement that its subject exists.
- Ontology 2.3.0: `gf:ContainerWriter`, `gf:hasContainerWriter` and `gf:aggregatePayload`; a
  container writer round-trips through RDF.
- `graflo tables extend` (`GraphTables.extend`) adds types, edges and properties to a graph-tables
  store and keeps its rows.
- `Connection.extend_schema` and `ConnectionCapability.SCHEMA_EXTEND`: `graflo tables apply` adds what
  a version's schema adds to a populated database first (not on TigerGraph or NebulaGraph).
- `graflo tables apply` fills an empty database, defining its schema when it has none.
- `graflo.lake.text`: `read_text` and `read_texts` resolve a `SourceRecord`'s `lake_key` and
  `lake_pointer` and check its `content_hash`.
- `IngestionModel.writers()`: every resource and container writer with an aggregate block, by name.
- A maintained writer's edge may end at a `derived` type: it names the vertex by its key, and
  reconcile alone writes the vertex. Such an edge was refused at load.
- `graflo.link.reconcile.reconcile_derived` writes the `derived` types of a maintained manifest, their
  entities, properties and edges, from the graph's statements and its records' supports, and deletes
  those nothing gives any more. `labels` computes their reserved properties
  (`graflo.link.labels.Labels`), `prefer` orders resources that disagree, and `check` reports what
  would change without writing. It returns a `DerivedReport`.
- `graflo.link.facts`: `rows_about` reads the rows' supports about one vertex
  (`GraphTablesConnection.supports(about=)`), and `weigh` resolves them with statements as reconcile
  does, naming the rows behind each fact.
- `GraphTablesConnection.derived_hashes(type)` reads the derived vertices reconcile wrote.
- Alternative writers: writers that mark a root type `alternative: true` in their aggregate block may
  write the same properties, members and edges of it, each for its own roots. A write of a root
  another one holds raises `AlternativeWriterError`. The aggregate lift takes the marks from its spec.
- The lift spec's `derived` section names the vertex and edge types the aggregate lift marks `derived`.
- The aggregate lift turns a `lookup_only` step that maps the whole primary key into a key-only
  reference, and refuses every other lookup by name.
- `GraphTables.read` opens a version whose tables are DuckDB relations of the columns asked for, and
  names the files behind each.
- `Aspect.member_via`: an aspect can fix the edge that makes one of its types a member.

### Changed

- **Breaking:** `write_container`, `write_record_graphs` and `reconcile` take the manifest instead of
  its schema. `write_container` refuses a maintained one and loses `defines` and `removed`; use
  `write_container_parts`. `reconcile` refuses one too; use `reconcile_derived`.
- **Breaking:** `contract_differences` and `VersionSchema.differences` return `TableDifference`
  objects; `TargetWatermark.snapshot` and `VersionDiff.a` may be `None`.
- **Breaking:** `Assertion` has a hash identity stored in `assertion_id`, and `Statement.id` is that
  hash, so every assertion id changes. The provenance aspect is version 3. Remove `Assertion` from
  a manifest lifted before and lift it again, then write its statements again.
- **Breaking:** `read_statements` leaves out a relation whose target cannot be read, instead of
  returning it as a property without a value.
- **Breaking:** a lift refuses a type whose hash identity is stored in another field than the
  aspect's.
- **Breaking:** `stored_edges` returns `(source, target, properties)` for each edge.
- On a maintained manifest a statement about a type or edge that is not `derived` is counted by
  reconcile, no longer refused.
- A list property of a `derived` type may declare `merge: union` on a maintained manifest. A `derived`
  edge that declares `identities` is refused.
- An element given by a source without reserved properties and one with them takes those of the
  second, on a maintained manifest; it was left unwritten.
- **Breaking:** `EdgeOrigin.writers` (a list) replaces `EdgeOrigin.writer`; `VertexOrigin` gains
  `alternatives`.
- An aggregate block that lists one root type twice is refused.
- A maintained manifest accepts an edge whose relation is read through a closed `relation_map`
  (`relation_map_only: true`).
- A vertex a maintained resource writes by key beside a `derived` edge is a reference, no longer a
  root without properties.
- An edge between a member and another root of the same writer belongs to the member's root; such a
  container writer was refused.
- A graph-tables store holds the graph of one kind of manifest: a plain write of a maintained graph,
  or a maintained write of a plain one, is refused in every mode. `begin_run` and `write_run` take
  `maintained`; `snapshot.yaml` records it and `VersionSchema.maintained` tells it.
- A derived vertex reconcile wrote holds a part in the graph-tables store. One written by an earlier
  release holds none and goes with its last edge; write it again with `write_derived`.
- The aggregate lift refuses a hash type that several edges join to its container writers' roots.
- Graph tables: a version read again is no longer parsed again.
- Graph tables: a read during a run folds only the writes to the table it reads. A row that does not
  fit its table is refused when that table is read, no longer by a read of another one.
- The lake index declares its own columns instead of taking them from the provenance aspect.

### Removed

- **Breaking:** the vertex mark `writer: container`, `VertexMarks.writer` and the ontology term
  `gf:vertexWriter`; declare a container writer instead.

### Fixed

- The `world-model` profile recognises the `rdf:` namespace and reports an IRI declared both as `iri`
  and `exact_match` once.
- A graph-tables run or checkpoint that wrote nothing no longer commits a version.
- An apply asked for a newer version after one that stopped finishes the stopped one first; rows only
  that version held used to stay.
- A stopped upsert load into an empty database can be finished by another load or an apply.
- A maintained manifest without aggregate marks is refused by `write_container`.
- A `write_run` block that catches an exception from a nested run raises `RunDroppedError`; it used
  to end without an error and without a version.
- A maintained root with two writers takes `access_zones` of integers, as the access aspect declares
  them; the second write failed.
- Clearing a property clears the ones computed from it; a cleared `label` used to keep its normal form.
- `resolve` tells apart the targets of one relation that share a key but not a type.
- Writing a derived vertex with a computed property again, unchanged, no longer changes its part.
- On a maintained manifest reconcile deletes a `derived` edge once no statement gives it, and
  writes it again when its statements' reserved properties change.
- `graflo schema-to-owl`: a term shared by several vertices or edges (one `semantics.iri`) had several
  `rdfs:domain` or `rdfs:range` axioms, which hold together. Such a side is now written with
  `schema:domainIncludes` or `schema:rangeIncludes`, which RDF inference reads too.

## [2.2.1] - 2026-12-22

### Fixed

- Graph tables: a read during a run folds only what was staged since the previous read.

## [2.2.0] - 2026-12-21

### Added

- Maintained manifests (`maintained: true`, made by `graflo lift --aspect aggregate`): each resource
  owns a part of a root (property group, members, member edges, supports); a write replaces a
  record's part, applies its tombstone and skips an older `version`. Guide "Keeping a graph up to
  date", example 24.
- An aggregate block may define an edge root (`defines: [{edge: …}]`), alone or beside a vertex root
  for a link table named in the lift spec's `edge_roots`.
- A member's key digests its root's key with its own identity fields (rule `gstl/member@1`);
  `compute_vertex_identity` and `digest_payload` take `root`.
- A maintained manifest runs in `upsert`, `sync` (resumable) and `bulk` (empty store or `rebuild`)
  modes on graph tables, with one result; a tombstone needs only the identity.
- On a maintained manifest a vertex that holds no part is deleted once no edge touches it; until
  then its zones are the union of its edges' zones.
- `write_container(..., defines=X, removed=[...])` writes the parts of a root marked
  `writer: container`.
- Derived output is staged as supports of the record's part (`GraphTablesConnection.supports`);
  `write_derived_groups` writes several groups, and `reconcile` its edges, in one version.
- `origins(manifest)` reads each type's origin (root, member, derived or reference) and writers.
- Evolution ops `set_maintained`, `set_resource_aggregates` and `set_type_marks`, emitted by
  `diff_manifests`; `merge_manifests` merges two maintained manifests. On a maintained manifest
  every op keeps the aggregate declarations in step with the resources.
- `AbstractDataSource.bounded` and `bound_to_present()`: a maintained run reads a Kafka topic to the
  offsets present at assignment, or to each partition's end.
- `GraphTables.apply_all(targets)` and repeated `graflo tables apply --target-path`: bring several
  databases to one version; `TargetsNotApplied` is raised after every database was tried.
- Graph tables: a stopped sync resumes with the chunks it wrote; a schema defined inside an open run
  on an empty store joins the run's version.
- Ontology 2.2.0: maintained manifests round-trip through RDF (`gf:maintained`, the member, derived
  and writer marks); `gf:refersTo` is the super-property of links to a node held elsewhere.
- `ConnectionCapability.FOLDED_REPLACE` (`supports_folded_replace`): the target's fold keeps one
  target per source of a `merge: replace` edge; graph tables declare it.
- `run-tests.sh --offline` runs every test that needs no service and logs the output; `--quick`
  skips tests marked `heavy`.

### Changed

- `graflo json-schema`: each description is written for the language: a class's summary
  paragraph only, Markdown code spans, GSTL names, and no module paths or implementation detail.
- Graph-tables stores are written in format `graflo-tables/2` (aggregate tables, an edge index by
  target); format 1 is still read, and a store is marked format 2 by its first change.
- Graph tables: an edge is found by its source through typed key columns and by its target through
  the table's index (`EdgeTable.by_target`).
- Graph tables: a resumed run waits for its own lease to expire, or for `graflo tables unlock`,
  unless the process that held it ran on the same host and is gone.
- A maintained manifest is refused at load when its declarations differ from what its ingestion
  model writes, and refuses `merge: union` properties; a maintained run refuses lookups,
  `extra_weights`, `dynamic_edges`, attached records and a vertex filter.
- A maintained record with two vertices of root types carrying its resource's group is a document
  failure.
- A maintained manifest's hash covers `maintained: true`; a plain manifest's hash is unchanged.
- A maintained resource is cast by `DocumentCaster.cast_batch`, whose result carries its parts.
- **Breaking:** `strict_references` defaults to `True` at every library entry point (`finish_init`,
  `validate`, `merge_manifests`, `apply_evolution`, resource runtimes) and in `graflo merge`
  (`--loose-references` to opt out); a loose reference is refused at load, with no `FutureWarning`.
- Under `strict_references`, an edge step on fixed endpoints whose relation comes from the data is
  checked for the relations its `relation_map` names, as a routed step is; the data's other relations
  are not references.
- `ensure_extracted_properties` refuses a property its vertex does not declare (`unknown-property`).
- `add_resources` and `replace_resources` refuse a step, at any depth, whose `call.use` names a
  transform neither the manifest nor the op registers (`unknown-transform`).
- **Breaking:** `graflo.hq.db_writer.single_valued` is renamed `reads_targets`; it is false for a non-exclusive
  `merge: replace` edge on a target that folds it.
- The `state_core` deprecations name graflo 3.0, not 2.0.

### Removed

- **Breaking:** record sync; a resource's `sync` block is refused at load. Gone: `ResourceSync`,
  `SyncVertex`, `SyncEdge`, the `sync` aspect (`plan_sync`, `sync_property`, `SYNC_HASH`, `SYNC`),
  `graflo.db.sync` (`SyncEdgeType`, `SyncChildType`, `SyncOwner`, `SyncOwnerChunk`, `SyncWritten`),
  `graflo.hq.sync`, the backends' `sync_*` methods, `supports_sync`, `ConnectionCapability.SYNC`
  and the record sync guide. Lift the manifest with the aggregate aspect instead.
- **Breaking:** `Property.set_by` and the ontology term `gf:propertySetBy`: the stamp sets every
  reserved property.

### Fixed

- Graph tables: an upsert of a `merge: replace` edge no longer rebuilds the run's view for each batch.
- Bulk keeps one target per source of a `merge: replace` edge, as an upsert does, and refuses
  `exclusive` edges.
- The JSON-LD context maps `Property`, `hasProperty`, `propertyType` and `indexProperty`, the terms
  ontology 2.0.0 renamed, in place of the `Field` terms it removed.

## [2.1.1] - 2026-12-16

### Fixed

- Graph tables: a store keeps one DuckDB database for its reads, and a run one for its folds and
  table writes, so a small commit or an ingest into an open run no longer opens several databases.
- `rename_vertex_properties` adds the old name to `from` only in steps that read the property by
  name, so a step that read it only through `from` no longer starts writing it.
- `rename_edge_properties` renames an aggregate block's `owner_property` with the edge property.

## [2.1.0] - 2026-12-16

### Added

- `graflo.lake`: payloads stored once in content-addressed zstd segments (`FileLake`, `MemoryLake`,
  `S3Lake`), read back by opaque address; `Lake.rewrite` drops payloads and returns where the
  rest moved. Needs the `bulk` extra (`s3` for `S3Lake`).
- `graflo.lake.index`: a graph-tables index of what a lake holds, in the provenance aspect's
  types (`open_index`, `LakeIndex.held`/`record`/`remap`, `index_manifest` for a writer's own
  columns).
- The provenance aspect's `SourceRecord` has `lake_key` and `lake_pointer`; lifting a manifest
  lifted before adds them.

### Changed

- The JSON Schemas' `$id` is `https://w3id.org/gstl/1.0/schema.json` (`schema-normal.json` for
  normal form), the GSTL specification's permanent identifier.

## [2.0.0] - 2026-12-16

GraFlo 2.0 implements the GSTL specification's canonical form and identity keys. To upgrade:
declare a `type` on every property a hash, funnel or blank key reads; run
`graflo rehash --base <manifest>` on a stored history; re-ingest vertices keyed by a hash, a
funnel or a blank key.

### Added

- `graflo json-schema` describes every operation as `$defs/Operation`, and every authoring spelling
  the normal-form rules accept.
- `graflo json-schema --normal` and `normal_json_schema()`: the schema of a manifest in normal form,
  which refuses every short spelling and wants `type` on every step.
- `Vertex.blank_key_properties`, the properties a blank key reads; `INT_RANGE`, the range of `INT`
  and `UINT`.
- `rehash_ids(commits)`: each commit id recomputed, parents remapped, a collision refused;
  `graflo rehash` uses it.

### Changed

- **Breaking:** content hashes and commit ids follow the canonical form `gstl/canon@1`: RFC 8785
  bytes, members equal to their constant default left out. Every tree and commit id changes; run
  `graflo rehash --base <manifest>`.
- **Breaking:** a commit id is one formula over tree, base, ops, parents and scope
  (`compute_commit_id(tree=…, …)`); `compute_root_commit_id` is removed.
- **Breaking:** a commit store recorded by an earlier release is refused on read; `graflo rehash`
  translates it, and `lift_recorded_commit` does the same for one stored payload.
- **Breaking:** a hash or funnel key digests each value converted to its declared type, as text
  (GSTL §6.8); every such key changes. Each property the key reads must declare a scalar `type`; a
  value that does not fit fails its record.
- **Breaking:** a blank key follows GSTL §6.10 (rule `gstl/blank@1`); every blank key changes. Each
  property it reads must declare a `type`.
- **Breaking:** `compute_vertex_identity` and `digest_payload` take only the record and the vertex;
  `DigestPlan` keys many records of one vertex. `blank_key` takes the vertex.
  `compute_derived_hash_identity` is removed.
- **Breaking:** a value converted to its declared type reads only the digits `0`–`9` and integer
  text exactly; `INT` and `UINT` are 64-bit, signed and unsigned; a number converted to `STRING` is
  its RFC 8785 text (`7.0` → `"7"`).
- **Breaking:** a manifest or op holding `NaN`, an infinity, an integer beyond ±(2^53 − 1) or an
  unpaired surrogate is refused when it is read, in free-form members too.
- **Breaking:** `declare_edge_inverses` and a canonical map's `inverses`/`symmetric` are read in
  normal form: each pair once, keyed by its code-point-lesser name; symmetric names sorted, unique.
- **Breaking:** a property rename that folds two properties (`{a: c, b: c}`) makes them one by the
  manifest-merge rule and refuses with `definition-conflict` when they disagree.
- **Breaking:** a member naming a vertex or edge property says `property`, and `field` names a key
  of a source record: `fields` → `properties` on indexes, weights and the ops' edge entries; `field`
  → `property` on property targets and vertex filter leaves; `keep_fields`, `owner_field`,
  `ensure_extracted_fields` and the `*-field-*` check kinds follow. An old name is refused with the
  new one; `graflo rehash` translates a stored history.
- **Breaking:** Python names follow: `Index.properties`, `Weight.properties`,
  `Weight.edge_property()` (`ABCFields` is folded into `Weight`), `FilterExpression.property`,
  `rename_properties()`, `property_names()`, `EnsureExtractedPropertiesOp`, `ExtractedProperties`,
  footprint `PROPERTY` / `PROPERTY_NAMES`.
- **Breaking:** migration operation types `*_VERTEX_FIELD*` / `*_EDGE_FIELD*` are
  `*_VERTEX_PROPERTY*` / `*_EDGE_PROPERTY*`, with targets `vertex:<v>:property:<p>`.
- **Breaking:** schema comparison rows list `properties`, and `CompareFocus.property_row_id`
  replaces `field_row_id`.
- **Breaking:** the `fields` figure of `graflo plot` is `properties` (`plot_properties()`,
  `*.properties.*`).
- **Breaking:** the JSON Schema's `$defs` carry the GSTL names (`Resource`, `TransformStep`,
  `EdgePattern`, …); each operation is named by its kind (`RenameVertices`).
- **Breaking:** a transform, a `call` and a merge derivation name their function in `function`: a
  GSTL built-in or `python:<module>.<name>`; `module` and `foo` are refused. RDF drops
  `gf:transformModule`.
- **Breaking:** the operations' `EdgeSelector` is `EdgeRef`, its `edge_id` a property; the two
  `KeySelectionConfig` classes are one.
- Every built-in function except `coalesce_fields` reads a number or boolean argument as text
  (`7.0` → `"7"`); an array or an object fails the transform.
- Recorded ops are stored in canonical form.
- `add_vertex_properties` and `add_edge_properties` take a property by name.
- Written edge steps use `source`/`target`; `from`/`to` are still read.
- Two definitions of a property combine independently of their order: descriptions keep each
  paragraph once, sorted; a disagreeing `strict` is refused.
- Sample inference types integers `INT`, then `UINT`, then `STRING`, by the range they need.
- An invalid vertex, descend or vertex_router step reports the rule it broke.
- A filter over source records (`TableConnector.filters`, a view's `where`) names its operand
  `field`; a vertex filter names it `property`. Each refuses the other.
- An RDF property node's IRI ends in `/property/<name>` instead of `/field/<name>`.

### Removed

- **Breaking:** the `create_edge` step; write `{edge: {...}}`.
- **Breaking:** retired spellings are refused on read, with the spelling to write: resource `apply`
  (`pipeline`), `source_type_field`/`target_type_field` (`source_role`/`target_role`),
  `rename_resources.resources` and `replace_identity.vertices` (`renames`, `replacements`),
  `EdgePropertyDefaults.properties` (`values`), `TableConnector.table`/`schema`
  (`table_name`/`schema_name`), a bare edge in `extra_weights`, a secondary identity as an array or
  string, a flat `identities` array, `keys` as a string or array, `null` for an array member, a
  filter leaf's `operator` (`cmp_operator`), Kafka topic names with surrounding white space,
  property types not in upper case, and `from_doc` (`from`) and `values` (`in`).

## [1.32.1] - 2026-12-15

### Added

- The provenance aspect adds `Activity` (`prov:Activity`: `activity_id`, `activity_kind`,
  `started_at`, `ended_at`) and `SourceRecord -wasGeneratedBy-> Activity` (`merge: replace`): the
  run that produced a record's current version. Every provenance lift now emits them.

### Fixed

- `CITATION.cff` and the README badge cite the Zenodo concept DOI that collects every release,
  `10.5281/zenodo.20601697`; the citation names the current release, and a test keeps it in step
  with the changelog.
- `retarget_edges` refuses to leave an `emit_inverse` step without a declared inverse edge, instead
  of producing a manifest that does not load.
- A two-way merge no longer reorders two resources one side declares with the referrer first, so
  merging a manifest with itself returns it unchanged.
- Merged descriptions keep each paragraph (or ` / ` part) once, so two-way merges associate.
- A graph-tables run that ingests one resource and then another inside one `write_run` is no longer
  refused for "another scope": the run's scope covers both.

## [1.32.0] - 2026-12-14

### Added

- Record sync owns child vertices: `sync.vertices: [{type, via}]` names child types linked to the
  owned type by an owned edge; a changed record's children are deleted with their edges and created
  again, and count towards its `sync_hash`. An owner without children keeps its hash.
- Guide *Joining classes by identity*: nine runnable steps, from the key of one class to two
  manifests' classes joined on a key declared for the join.
- *Vertex identity* documents secondary identities: what the name is for, where it is used, and the
  ones GraFlo declares when it infers a schema.

### Changed

- **Breaking:** A secondary identity and a funnel branch list their properties under `properties`,
  not `fields` (`{name: by_tag, properties: [asset_tag]}`); `fields` is refused. Content hashes move
  to `graflo/canon@9`; run `graflo rehash --base`.

### Fixed

- Merging a class onto a declared identity drops its members' digest key fields instead of refusing
  a funnel stored under the same name.
- Merging onto a declared funnel refuses a digest-keyed member whose real column the digest would
  overwrite.

## [1.31.1] - 2026-12-10

### Added

- `PropertyType.DATE`: a calendar date known to the year, month or day (`2010`, `2010-03`,
  `2010-03-15`), stored as ISO 8601 text on every backend; `date` in the compact notation. RDF
  export ranges it over `xsd:date`, `xsd:gYearMonth` and `xsd:gYear`; Ossie and GraphSchema export
  write it as a string.

### Changed

- `GraphEngine.ingest` and `Caster.ingest` return the run's `WriteStats` (`refused`, `unmatched`);
  it is empty for bulk, sync and graph-tables runs.

### Fixed

- A null or blank member of a typed `LIST` is dropped instead of stored as null, which Neo4j and
  Memgraph refuse; a property with `strict: true` refuses such a list instead.
- `coerce_value` refuses a partial date (`YYYY`, `YYYY-MM`) for a `DATETIME` property, as the write
  path does, instead of passing it to a write that then fails.

## [1.31.0] - 2026-12-10

### Added

- Connection configs declare `abilities` (`ConnectionAbility`: read or write records, read or write
  a graph); `roles()` derives from them, and a files connection is writable.
- `GraphManifest.undeclared_pipeline_edges()` and `IngestionModel.undeclared_pipeline_edges()`.
- `TableConnector.build_statement` returns the connector's query with bound parameters;
  `BoundParams` takes a `placeholder` format.
- `sample_resources`, `ResourceSampler.sample_bindings` and `sample_connector` take a `manifest`, so
  a table sample reads only the rows ingestion reads.
- The op `set_property_descriptions` sets or clears property descriptions; `diff_manifests` emits
  it.
- A generated docs page of each op's laws.

### Changed

- **Breaking:** `Field` is renamed `Property` and `FieldType` `PropertyType`, with no alias, and so
  is every name for a declared property: `PropertySemantics`, `PropertyMatch`, `PropertyMerge`,
  `UnsupportedPropertyTypeError`, `identity_properties`, `match_properties`, `property_type_value`,
  …. A field is now only a key in a document.
- **Breaking:** The modules `graflo.db.field_type_support` and
  `graflo.architecture.evolution.ops.field_types` are `graflo.db.property_type_support` and
  `graflo.architecture.evolution.ops.property_types`.
- **Breaking:** The ops `change_field_types` and `set_field_semantics` are `change_property_types`
  and `set_property_semantics`; the op keys `field_types` and `digest_field` are `property_types`
  and `digest_property`.
- **Breaking:** Ontology 2.0.0 renames `gf:Field`, `gf:FieldType`, `gf:FieldMatch`, `gf:hasField`
  and `gf:indexField` to `gf:Property`, `gf:PropertyType`, `gf:PropertyMatch`, `gf:hasProperty` and
  `gf:indexProperty`; an RDF export written before does not read back.
- **Breaking:** The merge preview calls a class's property a property: node kind `property`, `graflo
  merge --view properties` (figures `*.properties.svg`), `PropertyScope`, `LandingLayer` and
  `MergePreview.properties_of`.
- **Breaking:** `graflo.link`: `AttributeCheck` is `PropertyCheck`, its `field` is `name`, and
  `EntityCandidate.attributes` is `EntityCandidate.properties`.
- **Breaking:** A vertex equivalence's `identity` holds only names and composites: declare a derived
  key under `derive` and name it in `identity`. `DerivedBranch` is `DerivedKey`. Recorded merge
  recipes are translated on read.
- **Breaking:** `DBWriter.write` returns the refusals it met (`exclusive-conflict`, `zone-relabel`)
  and adds them to `writer.stats` instead of raising `WriteRefusal`; `write_container` reports them
  in `ContainerWriteReport.refused`.
- **Breaking:** `canonicalize` refuses to merge types keyed differently (`key-union`) unless its
  `accept` lists `key-union`.
- **Breaking:** An undirected edge between one type is written with its lesser end (by identity) as
  source, so `(a, b)` and `(b, a)` are one edge and it can no longer be `merge: replace`; reload
  such edges.
- **Breaking:** `finish_init` no longer takes `dynamic_edge_feedback`: list what the pipelines emit
  with `GraphManifest.undeclared_pipeline_edges()` and declare it with an `add_edges` op.
- **Breaking:** `extraction_scope` defaults to unset: a vertex step or router whose `from` names an
  identity or lookup-key property takes only what `from` names, not also the row's same-named
  columns, unless it is the first non-lookup vertex step of its level. Content hashes move to
  `graflo/canon@8`; run `graflo rehash --base`.
- **Breaking:** An edge step's `properties` load as `Property` objects and its `vertex_weights` as
  `Weight`s, and a name-only property hashes as `{name: …}` (`graflo/canon@8`).
- **Breaking:** An empty ingestion block loads as no block, and removing the last resource drops the
  block; the differ spells this `remove_resources`.
- **Breaking:** `VertexConfig.vertices` and `EdgeConfig.edges` are tuples, and `Vertex.name`,
  `Edge.source`, `Edge.target` and `Edge.relation` are frozen: use `with_vertices`,
  `without_vertices`, `with_edges`, or build a new element. Dumps still hold lists.
- **Breaking:** `VertexConfig.remove_vertices`, `update_vertex`, `__setitem__` and
  `numeric_fields_list` are removed.
- **Breaking:** One `EdgeRef` (`graflo.architecture.schema.edge`) replaces the two; its `edge_id` is
  a property.
- **Breaking:** `graflo` no longer exports `Resource` or `GraphModel`; it exports `ResourceConfig`,
  `Property`, `EdgeInverse` and `GraphContainer`.
- **Breaking:** `Connection.insert_return_batch` is removed; `execute`, `fetch_present_documents`
  and `keep_absent_documents` are no longer abstract (the presence reads default to `fetch_docs`).
- **Breaking:** `graflo.architecture.evolution` no longer exports the per-op `apply_*` functions
  (use `apply_evolution`); it exports `preview_merge`, `plan_lift`, `SetBindingsOp`,
  `SetDbProfileOp` and the other ops.
- **Breaking:** Each op's apply, footprint and inverse live in
  `graflo.architecture.evolution.laws.<family>`; `evolution.semantics` and `evolution.structure` are
  removed. `apply_evolution`, `op_slots`, `op_reads`, `invert_op` and the op registries keep their
  paths.
- **Breaking:** The rewrites in `graflo.architecture.evolution.rewrite` take and return typed steps;
  `evolution.pipeline_dicts`, `router_payload`, `edge_payloads`, `cast_step` and
  `rewrite_vertex_names_in_value` are removed.
- **Breaking:** `SOURCE_DATABASES`, `TARGET_DATABASES`, `DBConfig.can_be_source()` and
  `can_be_target()` are removed: use a config's `abilities`, `flavors_with(ability)` or
  `roles(conn)`.
- **Breaking:** `graflo.filter.sql.datetime_range_where_sql` is removed; render
  `datetime_range_filter`.
- **Breaking:** A connector's `time_filter.interval` is an ISO 8601 duration or `<number><unit>`
  terms (`7D`, `2h`, `90min`); other spellings and non-positive intervals are refused.
- **Breaking:** `ExtractionContext.vertex_observations` and `transform_observations`,
  `EdgeIntent.provenance`, `VertexObservation`, `TransformObservation` and `ProvenancePath` are
  removed; `record_transform_observation` is `record_transformed`.
- **Breaking:** `GraphContainer.linear` is empty unless the resource has an `extra_weights` rule.
- **Breaking:** `LocationIndex` is a tuple of its path steps, and `VertexRep`, `TransformPayload`
  and `EdgeIntent` are slotted dataclasses, not pydantic models.
- `strict_references` defaults to unset at every entry point (`finish_init`, `validate`,
  `apply_evolution`, `merge_manifests`, `ResourceRuntime`): a loose reference is accepted with a
  `FutureWarning`, and refused in graflo 2.0. Pass `False` to silence it.
- A run with `dynamic_edges` declares the emitted edges before casting, so every resource sees them.
- Applying, inverting, footprinting and three-way merging read each op's laws from
  `graflo.architecture.evolution.laws`.
- Loading a manifest no longer imports pandas.
- ArangoDB writes pass their documents as a bind variable.
- A write sends at most `Connection.elements_per_statement` elements (10,000 by default) per
  statement.
- `pandas-stubs` moves to the `dev` extra; `strenum` is no longer a dependency.
- Bulk and sync runs (graph tables included) stage batches in the cast worker processes;
  `CastBatchResult.staged` marks such a batch.
- A record casts in time linear in its items: endpoints are fused once per vertex type, and an edge
  step inside a list reads only its own item.
- The cast computes once what depends only on the resource and schema, builds no pydantic model per
  element, and leaves no reference cycles.
- `BulkVertexChunk` and `BulkEdgeChunk` take `rows` and `dense` without validating or copying; a
  TigerGraph loading job picks each column's encoder once.
- A TigerGraph connection reuses one HTTP session; `close()` closes it.
- `run-tests.sh`: `--only-<backend>` runs one backend's suite, `--run-all` turns on every opt-in
  suite, arguments after `--` go to pytest, and skipped tests are listed only with `--show-skipped`.

### Fixed

- FalkorDB retries a query refused with "Max pending queries exceeded", with jittered backoff, up to
  `FalkordbConnection.OVERLOAD_ATTEMPTS` calls.
- The local Kafka broker (`docker/kafka`) advertises `127.0.0.1`; `run-tests.sh` runs performance
  suites last, one at a time.
- Neo4j, Memgraph, FalkorDB and Grafeo no longer drop silently an edge row whose endpoint matches no
  stored vertex: the writer logs it and counts it in `WriteStats.unmatched`.
- Fusing documents whose identity value is a list or a mapping no longer raises `TypeError`.
- A step model refused while its resource initialises names the resource.
- Postgres fuses `True` and `"true"` as one key.
- After a merge, a resource whose open router is `lookup_only: true` runs after the resources
  writing the classes it looks up.
- A failed vertex or attached-record write raises only once the batch's other writes have ended.
- The merge preview names the members' unnamed secondary identities as the merge does.
- `build_merge_recipe` records the `canonical_maps` the merge was given.
- A walk raises when an edge or endpoint read fails, instead of answering an empty hop.
- SQL table sources bind their filter values (declared filters, a view's `where`, the date range,
  routed values) instead of writing them as literals.
- A traversal reaches an endpoint with a composite identity on NebulaGraph, TigerGraph and
  PostgreSQL, and keeps an endpoint id holding `/` (an IRI) whole.
- NebulaGraph 3 reads and TigerGraph's interpreted GSQL reads bind their filter values as query
  parameters.
- Introspection that drops edge types with a missing endpoint says so in one warning.
- A PostgreSQL `ANY_IN` filter casts bound values with `CAST(... AS ...)`.
- A derivation `input` naming a canonical property is refused with the source column it renames.
- A table sample reads the connector's query (filters, view, joins), not the whole table.
- A `vertex_router` in a `descend` with no `key` narrows a table read; a closed router below a keyed
  `descend` is reported when its connector reads every record.
- An ArangoDB cursor that fails partway raises instead of returning a partial result.
- A PostgreSQL edge filter on a column the edge table lacks reads it as NULL instead of failing.
- NebulaGraph refuses a name holding a backtick instead of writing it into the statement.
- ArangoDB builds a `skiplist` or `hash` index as a persistent index; a `skiplist` index no longer
  raises `AttributeError`.
- An edge with a stored `relation_name` has its indexes (and on NebulaGraph its edge type) created
  under that name on FalkorDB, Memgraph and NebulaGraph.
- A NebulaGraph edge index gives a length only to string properties.
- A `VertexEquivalence` that declares `identity` merges members keyed differently instead of
  refusing their keys; the merge preview agrees.
- A Postgres read that opened the transaction ends it, so its `statement_timeout` does not carry
  over.
- `Evidence.truncated` says when a step of a `read_statements(about=…)` read reached its `limit`.
- An edge step naming an endpoint by role writes the edge's properties, keeps its own `match_*` /
  `exclude_*`, and finds a role filled in a nested `descend`.
- `merge_manifests` with `union_right` keeps once a resource or connector both sides carry alike,
  and a merge that adds no class leaves an open router open.
- `remove_vertex_properties` keeps a rename another step still reads; `project_manifest` drops
  transforms no kept step reads.
- Removing a vertex drops an edge link, in a `descend`, to a role no step fills any more.
- A vertex renamed or added in place leaves a schema that reloads.
- Neo4j `fetch_edges` with `return_keys` returns those keys.
- TigerGraph read guards write `ANY_IN` as `member IN list`; `fetch_docs` sends a filter REST++
  cannot read as GSQL, and `fetch_edges` applies its `filters`.
- A refused TigerGraph GSQL query or statement reports the server's message.
- `merge_vertices` keeps one copy of an index both types carry and refuses an index stated two ways.
- `remove_vertices` drops the edge specs of the edges its cascade removes.
- Removing a vertex property keeps edge-index properties of the same name and drops its default
  value.
- `merge_manifests` keeps both sides' `vertex_property_names` and refuses two sides naming one
  property differently.
- Renaming a vertex or a relation renames it in a resource's `sync` block and an indirect edge's
  `by`.
- `retarget_edges` also repoints an edge named by a link of an edge step.
- `diff_manifests` replays dropping a lookup key a kept resource still selects.
- `replace_identity` and `remove_secondary_identities` refuse (`still-referenced`) leaving a `find`
  or edge selector on a removed lookup key.
- `set_inverse_emission` refuses a step that takes its relation or endpoints from the data and
  matches an endpoint by a lookup key; merging or canonicalizing vertices refuses
  (`pipeline-conflict`) a resource left producing one class both by `find` and without.
- A vertex step whose `from` maps identity or lookup-key properties that are all null yields no
  vertex.
- A three-way merge no longer splits an op into pieces that cannot apply alone, and keeps one op per
  re-parented chain of `set_vertex_subclass_of` and `set_edge_subproperty_of`; `split_by_slot` takes
  the base.
- A three-way merge raises `FootprintError` when an op changes a resource or the bindings outside
  its declared footprint, or rewrites a step that reads nothing it writes.
- A three-way merge reports as a conflict, instead of merging in an order-dependent way:
  - a native inverse beside the removal of its relation's edges or the change that lapses it;
  - `canonicalize` beside the removal of a relation it maps;
  - adding, renaming or removing a property beside a resource that casts its type or a pipeline that
    reads it;
  - re-keying a vertex beside a new edge step onto it, an added index or lookup key, or the removal
    or retype of one of its properties;
  - removing an index or secondary identity beside removing a property it is on;
  - a type or edge removal beside a bindings edit for a resource it prunes;
  - a data-driven relation beside any relation change;
  - declaring a relation symmetric beside changing an edge's direction;
  - a cascade reaching an open router or relation map beside a change to the names it may reach;
  - `set_bindings` beside a change to the ingestion block;
  - `retract_edge_inverses` beside removing either relation's edges.

## [1.30.0] - 2026-12-05

### Added

- **Graph tables** (`bulk` extra): a target that writes one typed Parquet table per vertex type and
  per edge, as versions of a store (`GraphTablesConfig(root=…)`, local or `s3://`). Each run commits
  one version on the head; a failed run writes nothing.
- `GraphEngine.tables(root)` (`GraphTables`) and `graflo tables`: `list`, `diff`, `load`, `apply`,
  `export`, `ddl` (DuckPGQ, BigQuery), `bundle` (neo4j-admin, arangoimport, TigerGraph), `drop`,
  `gc`, `verify` and `unlock`.
- A run holds the store's lease, renewed while it works (`GraphTablesConfig.lease_seconds`);
  `--commit-every-batches` / `--commit-every-seconds` commit during a run that does not end.
- `Connection.begin_run` / `checkpoint_run` / `end_run`, `abandon`, `fetch_vertices_at`, `iter_docs`
  / `iter_edges` (paged reads) and `edge_relations`.
- `write_folded_to`, `stage_version` and `Stager.stage(..., copy_reserved=True)`.
- `DBWriter.delete_edges` takes a relation read from the data; `delete_vertices` derives keys the
  target computes.
- `RefusalRule` for every refusal and inverse-finding kind (`graflo.architecture.refusal`), and a
  generated *Refusal kinds* docs page.
- `graflo plot`: `--only relations`, `--only hierarchy` (by `subclass_of`), `--engine
  dot|sfdp|neato|twopi`, `--output-format html` and `--unflatten`; `graflo.plot.FIGURES`.

### Changed

- **Breaking:** The JSON Lines file backend is removed (`GraFloBackendConfig`,
  `DBType.GRAFLO_BACKEND`, `graflo.architecture.backend`, `GraFloIndex`); write to graph tables
  instead.
- **Breaking:** Declared field types are enforced on every write path: a value is stored in one
  typed form (numbers parsed, strings stripped, blanks null, `DATETIME` as aware UTC), and a record
  that does not fit is refused into the document-error sink (`FieldValueError`).
- **Breaking:** Blank vertices are keyed at the cast by a digest of their record, not a random UUID,
  so re-ingesting no longer duplicates them; clear or rebuild blank types stored earlier.
- **Breaking:** PostgreSQL keeps an edge whose relation is read from the data in one table,
  `<source>_<target>_relates_edges`, keyed with `relation`; recreate schemas defined earlier.
- **Breaking:** One `accept` list replaces every acknowledgement and override key (`allow`,
  `allow_merges`, `allow_dangling_entries`, `allow_self_relations`, `allow_observation_fusion`,
  `override_relation_semantics`; `plan_relation_vocabulary(override=)` is `accept=`). An old key in
  an authored document is refused; recorded commits and merge recipes are translated on load.
- **Breaking:** Inverse-finding kinds are hyphenated (`same-side-pair`, `unfed-inverse`, …), so
  finding ids change: review again under the ids `graflo inverses audit` prints.
- **Breaking:** `plot_manifest` is `graflo plot MANIFEST -o DIR`. Figures are renamed (`vc2vc` →
  `vertices`, `vc2fields` → `fields`, `source2vc` → `sources`, `source2vc_detailed` →
  `sources_detailed`) and files are named `<schema>-v<version>.<figure>[.<part>].<ext>`.
- **Breaking:** `supports_single_valued_fold` and `ConnectionCapability.SINGLE_VALUED_FOLD` are
  removed; `single_valued_mode` is `single_valued(edge, conn_conf) -> bool`.
- **Breaking:** Content hashes (`CANON_VERSION` `graflo/canon@7`): manifests with vertex weights
  hash differently; run `graflo rehash --base` on histories recorded earlier.
- **Breaking:** A YAML document that states a key twice in one mapping is refused, with the line,
  instead of keeping the last value; the CLI reports `<file>: duplicate key '<key>' at line L,
  column C` and exits 2.
- Examples 14–17 write graph tables; example 14 is `examples/14-graph-tables`.
- Edges to blank vertices are built by the cast; bulk and sync runs accept blank vertices.
- The world-model profile warns on a blank vertex instead of failing it.
- Relabelling a `merge: union` field needs `supports_union_replace` (Neo4j, FalkorDB, Grafeo, graph
  tables).
- A name both sides of a merge hold is refused as `exact-collision`.
- Figures share one palette and font; the vertex figure draws one edge per pair of vertex types, and
  large layouts are bounded (`render.DOT_BOUNDS`). `--output-dpi` defaults to 150.
- The `bulk` extra needs `duckdb>=1.3`.
- Each resource's runtime copies only the edges between vertices it can produce, so `finish_init`
  grows with what each resource touches rather than with resources × schema size.
- Pipeline steps no longer validate an empty placeholder schema each, and a resource builds its step
  tree once, so `finish_init` does less work per step.
- YAML is read and written through libyaml when PyYAML has it (`suthing>=0.7`). Output is the same,
  except that a long double-quoted string may wrap at other points; it loads the same.
- Batching, slugs, file and text hashes, table-store text writes, dotted paths and the Memgraph and
  NebulaGraph retry loops use suthing's helpers; hashes and keys are unchanged. A dotted path also
  indexes into a tuple, and a NebulaGraph readiness check no longer waits after its last attempt.

### Fixed

- A Parquet file source ends, yields each row once as a dict, and streams in batches through DuckDB,
  the new `parquet` extra (also in `all`): nulls are `None`, lists and structs stay lists and dicts.
  It used to repeat rows, never end, and need an engine no extra installed.
- The document-error sink appends each batch as one gzip member and removes it again if the write
  fails, so a failed batch no longer makes the rest of the file unreadable.
- A bulk or sync run resumes past a ledger line torn by a crash; the torn event counts as not
  recorded.
- `Schema.resolve_db_aware` and `GraphEngine` runs no longer change the schema or manifest they are
  given.
- Batches of one source are written in the order the source yields them, so a repeated element keeps
  its later values.
- Neo4j, FalkorDB, Grafeo and Memgraph refuse an edge row with a null relation
  (`UnnamedRelationError`) before writing.
- ArangoDB's `fetch_all_edges` returns only edges of the relation asked for.
- The schema declares the edge fields a vertex weight writes.
- Figures are byte-identical from one run to the next.
- `remove_edges`, `remove_vertices` and `project_manifest` drop a link resource once all its edges
  are removed.

## [1.29.1] - 2026-12-01

### Added

- `plan_relation_vocabulary` and `graflo vocabulary apply`: the ops that bring a manifest into a
  vocabulary.
- `CanonicalMap.inverses` and `CanonicalMap.symmetric`; a disagreement in a merge is refused as
  `semantics-conflict`.
- Stable inverse-finding ids (`InverseFinding.id`), `apply_evolution(reviewed=)` and `graflo
  inverses audit --reviewed FILE`.
- `DBWriter.relabel`: sets the reserved fields of stored elements, so a `union` label can shrink.
- `graflo.link.restamp.restamp_derived`: brings derived elements in line with re-stamped records.

### Changed

- `render_type_sheet` lists key fields first, then the other properties by name; prompts built on it
  change once.

### Fixed

- `plan_withdraw_realization` and `plan_switch_realization` keep a resource's own step that writes
  the inverse, folded into the kept relation, reversed.

## [1.29.0] - 2026-11-30

### Added

- `reorder_resources` op: puts the named resources in the given order, in the positions they hold;
  `diff_manifests` emits it when the resource order changes, including where a merge places an added
  resource.
- `graflo fmt`: rewrites manifest files in the order graflo writes manifests, without changing their
  content; `--check` for CI, `--stdout` for a git `textconv`. YAML `#` comments are dropped, with a
  warning.
- `graflo diff BASE TARGET`: the change between two manifests as evolution ops (`--format json`,
  `--hints`); exit 0 when only the order differs, 1 when they differ, 2 on bad input.
- `graflo.architecture.evolution.layout`: `layout_payload` and `format_manifest`.
- `Connection.check_guard_coverage(schema, guard)` and `graflo.db.guard`.
- `graflo.architecture.schema.identity_only`: `identity_only_vertex`, `identity_only_edge`.
- Memgraph applies a read guard (`supports_read_guard`) on every node and relationship of a walk and
  on document reads.
- ArangoDB applies a read guard: on the anchor, and through `PRUNE` and `FILTER` on every vertex and
  edge of a walk, so nothing is reached through a hidden element; document reads conjoin it.
- PostgreSQL applies a read guard: rendered in SQL on document reads, and on every edge row and
  endpoint of the default walk.
- TigerGraph applies a read guard: a guarded document read or lookup runs as interpreted GSQL, and
  the default walk checks every edge row and endpoint; unguarded reads stay on REST++.
- `Connection.nodes(vertex_type, schema=, filters=, guard=, limit=)`: the vertices of one type
  matching a filter, in logical names, on every backend.
- `Connection.aggregate(..., guard=)`: counts, groups and aggregates only what the guard admits.
- TigerGraph answers a filtered ungrouped COUNT, as interpreted GSQL.
- `FilterExpression.uses(operator)`.
- `ANY_IN` renders in GSQL as `contains` tests (integers only); a REST++ filter refuses it.
- `ANY_IN` renders in AQL (`(doc.f || []) ANY IN @p`) and SQL (`"f" && %(p)s::bigint[]`, or `text[]`
  for strings).

### Changed

- **Breaking:** **Content hashes** (`CANON_VERSION` `graflo/canon@6`): the order of
  `ingestion_model.resources` is part of the hash, since resources run in declaration order. Re-run
  **`graflo rehash --base`** on histories recorded before this release.
- **Breaking:** **The access lift is total.** `graflo lift --aspect access` labels every vertex type
  and every edge, edges without a relation included, with `replace`; `access_for` / `access_edges`
  name only the types and relations whose zones merge by `union`. A spec naming the aspect with
  neither is no longer refused. Re-lift partly lifted manifests.
- **Breaking:** **A guarded read refuses a schema with a type the guard cannot apply to**
  (`graflo.db.guard.GuardCoverageError`, a `ValueError`): `graph_neighbors`, `traverse`, `identify`,
  `resolve_records`, `gather_candidates`, `lookup_candidates`, the statement reads, `DBWriter.write`
  and `write_container`. A type that does not declare every field the guard names is no longer read
  unguarded. `graph_neighbors` with a guard needs `schema=`.
- **Breaking:** The access lift refuses `union` on a type that is not identity-only (a field outside
  its keys would be written last-writer-wins under a label every writer adds to).
- **Breaking:** An evolution op that adds a property the profile's backend cannot store is refused,
  as a retype already was; so is the access lift on NebulaGraph, which has no list properties.
- **Breaking:** PostgreSQL stores a `LIST` of `INT` or `UINT` as `BIGINT[]`, not `INTEGER[]`.
  Existing tables keep their column type.
- **Breaking:** Under a stamp, an attached record whose vertex holds another `replace` label than
  the stamp's is not written; the write raises `WriteRefusal` (`zone-relabel`) after the rest of the
  batch.
- **Breaking:** `write_container` refuses a container with `attached` or `linear` rows instead of
  dropping them.
- **Breaking:** `migrate_graph` refuses a sampled source schema with an `access_zones` or
  `sync_hash` field not marked reserved; pass the governed schema as `schema=`.
- **Breaking:** A `Connection` subclass implements `_aggregate`; `aggregate` is now the base
  class's, and adds the guard.
- **Breaking:** TigerGraph: a batch the server rejects raises `TigerGraphWriteError`; it was logged
  and the ingest went on without it. The per-edge fallback, which 4.2 answered with 404, is removed.
- **Breaking:** TigerGraph: a null attribute is written as its type's default (`""`, `0`, `false`,
  epoch, `[]`), so it replaces the stored value as on other backends; it was left out and the old
  value kept.
- **Breaking:** TigerGraph: the identity token `relation` is a `DISCRIMINATOR` only for an edge
  whose relation comes from the data. Graphs created before keep the discriminator; recreate them to
  upsert their edges.
- **Breaking:** `LocationIndex.congruence_measure` is removed; nothing in graflo used it.
- Generated manifests are written in one order: lists that are sets (vertices, edges, properties,
  indexes, connectors, external terms) sorted by name, ordered lists (identity, pipelines,
  resources) as they are, identifying keys first. Applies to `GraphManifest.to_yaml_str`, every
  `graflo` verb that writes a manifest, `Schema.dump`, `rdf-to-manifest` and the compact notation.
- `to_yaml_str`, `to_yaml`, `Schema.dump` and `rdf-to-manifest` write text outside ASCII as is
  (UTF-8), not escaped (`café`, not `"caf\xE9"`).

### Fixed

- TigerGraph bulk load: rows are delimited by printable separators, since the loader rejects any
  line holding a control character; a row whose values hold a newline or a separator is upserted
  create-only instead. A load response counter of any other name than `validLine` and `validObject`
  fails the chunk.
- TigerGraph upsert: values are sent as the server declares their attributes (an int into a `STRING`
  is `"2001"`), falsy edge values are kept, and null list items are dropped.
- TigerGraph: `delete_database` drops the graph's loading jobs first and raises when the graph
  cannot be dropped; a bulk load's vertex counts are exact right after the load, and
  `aggregate(COUNT)` with no filter no longer returns 0.
- Validate numeric parameters in raw FalkorDB queries and turn server parameter parsing errors into
  `ValueError`.
- FalkorDB batch writes check each parameter value once instead of twice.
- `to_compact` compares its round trip by content, so a schema whose sets are in another order is no
  longer refused.
- `snake_to_camel` is idempotent and keeps casing inside a part: `customerID`, `zipCode` and
  `already_camelCase` no longer come out lowercased (`customerid`, `zipcode`, `alreadyCamelcase`).
  Manifests that rename keys with it can produce different key names from before.
- Naming conventions split a leading acronym into its own word: `HTTPServer` renders as `httpServer`
  / `http_server`, not `httpserver`, and matches `http_server` as the same concept. A lone `s` after
  an acronym is its plural: `userIDs` is `user_ids`, `URLs` is `urls`.
- A guarded traversal through an edge that was not lifted no longer finds nothing silently; the read
  is refused instead.
- ArangoDB: a walk applies its edge filters to every edge of a path; they were accepted and dropped.
- `migrate_graph` copies reserved fields as each element stores them, and keeps them reserved on the
  target; a lifted graph no longer fails to migrate for want of a stamp.
- Schema cards and `subschema()` leave reserved fields out: not counted, not in a slice, not in its
  elision report. `build_subschema(..., drop_reserved=)`.
- PostgreSQL: a failed read rolls its transaction back, so later reads on the connection no longer
  fail with it; an edge table no write has created reads as no edges.
- ArangoDB: a walk follows each edge in its own direction (an undirected edge both ways) and reads a
  declared inverse name from the other end, reporting it under that name, as the other backends do.
- Neo4j, Memgraph and FalkorDB: a walk that goes hop by hop no longer sends a pattern for a directed
  edge reached at the end it cannot be followed from; direction is read from each hop's vertex, as
  the default walk reads it.

## [1.28.0] - 2026-11-25

### Added

- Grafeo backend (`graflo[grafeo]`): an embedded graph database in this process, from a file or
  memory, one named graph per namespace; `GrafeoConfig`, `GrafeoConnection`,
  `graflo.db.grafeo.close_database`. Supports export, introspection, deletes, read guards, union
  merge, bulk load and sync; no edge or unique indexes.
- `graflo.util.extras`: `require` and `lazy_module` import an optional dependency on first use.
- `merge_commits` merges two commits of a `History`, reading each side's renames from its commits;
  `CommitMerge` holds the states, the hints and the result. `build_multi_parent_commit` takes
  `hints`, and `first_parent_hints` gives them after a `merge_three_way` of bare manifests.

### Changed

- **Breaking:** Python 3.12 or newer is required.
- **Breaking:** Database clients and source integrations are optional extras: `arango`, `neo4j`,
  `falkordb`, `memgraph`, `nebula`, `postgres`, `grafeo`, `sql`, `kafka`, `s3`, `sparql`;
  `graflo[all]` installs what `graflo` used to. Connecting without the extra raises
  `MissingExtraError` (an `ImportError`) naming it; a missing `bulk` extra raises it too, instead of
  `RuntimeError`.

### Fixed

- `graflo merge3`: two branches renaming one field differently conflict on that field instead of
  merging into both names, and a rename taken from the right side is recorded in the merge commit as
  a rename, not as a removal plus an addition.
- NebulaGraph: indexes defined with the schema are built in one job, submitted again until storaged
  knows them; before, each one waited 30 s and could be left unbuilt. Tags and edge types share one
  propagation wait, and `recreate_schema` no longer drops and recreates a space that holds no
  schema.

## [1.27.6] - 2026-11-25

### Added

- `graflo.architecture.evolution.op_laws`: one `OpLaws` record per op (apply, writes, reads, inverse
  or irreversible reason); `inverse._HANDLERS` is public as `INVERTERS`.
- `graflo.architecture.evolution.slot_projection`: `slot_contents` (a manifest as slots) and
  `changes_outside` (the changes an op's declared writes do not account for).
- `normalize()` and `validate()` on `GraphManifest`, `Schema`, `CoreSchema`, `VertexConfig`,
  `EdgeConfig`, `Edge`, `DatabaseProfile` and `IngestionModel`: `normalize` is the only mutator and
  is idempotent, `validate` is a pure check; `finish_init` runs both, then builds runtimes.

### Changed

- **Breaking:** with an ingestion block, `GraphManifest.validate()` and `finish_init()` refuse
  bindings (a `resource_connector` row or a connector's `resource_name`) that name a resource the
  ingestion model does not declare; `set_bindings`, and `add_resources` creating the ingestion
  block, refuse them as `unknown-resource`.
- **Breaking:** `Connection.aggregate` returns one shape on every backend (`graflo.db.aggregation`):
  COUNT an `int`, MAX/MIN a value or `None`, AVERAGE a `float` or `None`, SORTED_UNIQUE a sorted
  list; with a `discriminant`, `{group value: that result}` for every function. ArangoDB, PostgreSQL
  and TigerGraph no longer return `[{"_value": ...}]` rows; TigerGraph raises `NotImplementedError`
  for anything but an unfiltered, ungrouped COUNT instead of returning `[]`.
- A refused evolution op raises `OpRefusal` (still a `ValueError`) with a stable `check` kind and
  the `subjects` it is about; a manifest that fails validation while an op is applied is refused as
  `invalid-result`. New kind: `unknown-step`.
- Op footprints live in `graflo.architecture.evolution.footprint`: `op_slots`, `op_reads`,
  `ops_independent`, `describe_slot` and `Slot` move there from `merge3`. An op with no footprint
  raises `TypeError` instead of being treated as touching the whole manifest.
- An `extra_weights` edge declares its identity tokens as properties when the manifest is loaded,
  not when ingestion runtimes are built, so a loaded manifest is already in normal form and
  `finish_init` no longer moves its hash.
- Removing resources or vertex types prunes only the bindings of the resources removed.
- The rename ops and `RenameHints` refuse an entry that renames a name onto itself, unless another
  entry folds into it.
- `op_slots(op, base)` takes the manifest the op applies to: a type, relation or property removal,
  rename or merge also writes the resources its cascade rewrites and their bindings.
- A three-way merge now reports as conflicts what it used to merge into a result that did not apply
  or depended on the side order: two cascades trimming one pipeline, a database profile or
  `sanitize` beside a change to what they name or an index added, `set_bindings` beside the removal
  of a resource it wires, a new pipeline beside a property rename of what it produces,
  `set_edge_directed` or `declare_edge_inverses` beside an edge added to their relation, an edge
  property grounded beside its creation.
- The merge splits the resource ops per resource and `set_edge_directed` per relation.
- A side's op held by several merge conflicts is applied only when every one of their decisions
  takes it.
- `MergeConflict.cascaded` lists the ops a conflict holds only through their cascade (a removal or
  rename that rewrites the slot without naming it); such a conflict says so in `reason`.
- `add_edge_indexes` creates an edge's physical spec when it has none, and `remove_edge_indexes`
  drops a spec it leaves empty.
- `diff_manifests` emits its ops in phases, each derived from the manifest the earlier phases
  produce: removals before additions, indexes and the profile last.

### Fixed

- The equivalence identity figure draws its branches as one column in funnel order, `#1` on top, and
  draws the member key each own-key branch reads.
- A commit that clears a field's declared type records: the op payload keeps `type: null`.
- `build_revert_commit` raises `CommitError` when the inverses are refused at the head, so `graflo
  revert` reports it instead of a traceback.
- `remove_edges` by relation clears `emit_inverse` on steps that mirrored into a removed relation.
- `diff_manifests` output replays where it was refused partway: a property a lookup key names, an
  index the property removal pruned, a relation changing direction or endpoints, an edge parent
  dropped beside a direction change, an `emit_inverse` flag on a resource the target drops or edits
  beside a retracted inverse pair.
- `remove_edges` refuses a relation the manifest does not declare instead of ignoring it.
- `ops_independent` no longer calls `project_manifest`, or `add_inverse_edges` with no relations
  named, independent of other ops; `add_inverse_edges` with relations named depends on the inverse
  relation's edges.
- `retarget_edges` declares the edge it creates as well as the one it moves, so `ops_independent`
  sees it collide with the same edge added elsewhere.
- Three-way merge reports a conflict when one side edits a property on every edge of a relation and
  the other side adds an edge to it; the result no longer depends on which side is left.
- A vertex without an explicit identity takes its declared properties as identity; secondary
  identity fields no longer join it. A secondary identity equal to the implied primary, or with no
  primary at all, is refused on a standalone `Vertex` and in a `VertexConfig` alike.
- `aggregate` with a `discriminant` groups MAX, MIN, AVERAGE and SORTED_UNIQUE on Neo4j, Memgraph,
  FalkorDB and NebulaGraph instead of ignoring the grouping; PostgreSQL serves SORTED_UNIQUE.
- `graph_time` reads the newest value as a scalar on ArangoDB and PostgreSQL.
- `sorted_dicts` returns a list that is not made of flat dicts unchanged instead of raising.

## [1.27.5] - 2026-11-23

### Added

- `graflo json-schema` and `manifest_json_schema()`: the GSTL JSON Schema of a manifest as graflo
  writes it.
- `graflo schema-to-owl` / `schema-to-shacl` (`graflo.rdf.tbox`): a schema as an OWL 2 RL ontology
  and as SHACL shapes for instance data.
- `graflo schema-to-ossie` (`graflo.interop.ossie`, experimental): a manifest as an Apache Ossie
  `0.3.0.dev0` ontology, semantic model and mapping, with a list of what Ossie cannot express.
- Ontology 1.13.0 adds the annotation properties `gf:elementName` and `gf:edgeExtension`.
- `graflo schema-to-compact` / `schema-from-compact` (`graflo.interop.compact`): the compact schema
  notation, a short YAML form read as the schema it stands for.
- `graflo schema-to-neo4j-graphrag` / `schema-from-neo4j-graphrag`
  (`graflo.interop.neo4j_graphrag`): a schema as a neo4j-graphrag `GraphSchema` document and back,
  with a list of what each direction leaves out.
- `fetch_edges` on Neo4j, Memgraph and FalkorDB takes `from_key` / `to_key`, the property each end
  is matched on (default `id`), so it reads the edges of a vertex keyed on another field.

### Fixed

- A generated key (hash or funnel digest, assigned UUID, blank id) stored under a name other than
  `id` is copied into `id` only when the vertex declares `id`. It used to be copied always, so
  TigerGraph rejected every such vertex and other backends stored an undeclared `id`.

## [1.27.4] - 2026-11-18

### Changed

- The development database containers under `docker/` publish their ports on `127.0.0.1` only.
  Recreate a running container (`docker compose up -d`) to apply it.
- A key-renaming transform (`target: keys`) refuses to rename a key onto another key of the record,
  which it used to replace silently.
- A table connector whose `view` names its columns but not a router's source column is refused when
  ingestion starts.
- An empty string in a hash identity field counts as no value, as a missing field does. Vertices
  stored from records with `""` in such a field get a new key on re-ingest.
- `merge_vertices` refuses types keyed differently (two natural keys, or a natural key and a hash),
  as `merge_manifests` does without a declared `identity`; `merge_manifests` now also refuses a
  natural key beside a hash.
- Merging edges refuses two declarations that differ in `merge`, `exclusive` or `identities`.
- A `merge_manifests` identity that replaces a funnel of several branches without restating each of
  them or setting `fallback: own_key` is refused (`identity-coverage`).
- The `local_key` identity branch of a vertex equivalence is replaced by `fallback: own_key`: after
  the declared branches, each member's own key, kept on the merged type as `<key space>__<field>`,
  is one more branch. No `local_key` property or `tagged_key` step is added, and a merged type
  merges again with the same rule. A member's key space is its side's origin unless the new
  `key_spaces` names it; a `local_key` entry is refused with the replacement named. Records keyed
  through the old fallback get a new key on re-ingest.
- A member a merge used to key automatically on a tagged own key (`auto_local_key`) is refused
  (`identity-coverage`); the repair sets `fallback: own_key`. Two members of one side that would
  share a fallback branch are refused (`key-space`) until `key_spaces` names both.

### Fixed

- Merging vertices or edges keeps one copy of an identical description instead of joining it to
  itself with ` / `.
- A table connector stays narrowed by its resource's routers when a transform renames keys (`target:
  keys`) or a `rename` maps a column onto the `type_field`: the condition goes on the source column,
  through views and joins. Connector pruning in projections follows the same rule.
- A `rename` that maps a field onto its own name no longer removes that field from the record.
- A merged edge keeps `merge: replace` and `exclusive`; it used to come out `union`.
- A type keyed by a hash or a one-branch funnel, merged under a declared `identity`, keeps its hash
  fields as a lookup-only secondary identity, as a natural key does.
- A step's `find` or endpoint selector naming an unnamed secondary identity (`secondary_<n>`) keeps
  its field set through a merge.
- A natural `identity` on a `derived` field is derived before the cast checks it; every record used
  to be dropped.
- `identify` and `graflo.link` read a secondary identity over a derived field from its source; they
  used to raise `KeyError`.

## [1.27.3] - 2026-11-17

### Added

- `match.parts.elide`: a less specific form may keep any of a value's parts, in order, cutting each
  but the last to its first word ("East bay 3" of "Northfield, East depot, bay 3"). Keys derived
  from the field include those forms, and the comparator grades them `compatible`.
- `Edge.merge` (`union` by default, or `replace`: one target per source) and `Edge.exclusive` (a
  different target is a conflict). Ontology 1.12.0 adds `gf:edgeMergeMode` and `gf:edgeExclusive`.
- The writer keeps `merge: replace` edges to one target per source (databases delete the old target;
  the file backend folds on read) and refuses an `exclusive` edge's second target with
  `WriteRefusal` (`exclusive-conflict`); NebulaGraph and TigerGraph refuse `replace` edges.
- The provenance aspect adds `Assertion`, one statement a record makes as one triple (`subject`
  edge, `predicate`, a property's `value` or an `object` edge), with its quote, stated time,
  modality, polarity and `basis`, when `mentions_for` names a type.
- The state aspect's `stateful` accepts single-valued relations; their past targets go on
  `<Type>State`.
- `graflo.link.statements.resolve`: the facts that hold at a time, from statements with polarity,
  modality, stated and said times and basis (`extracted` < `confirmed` < `recorded`), with history,
  conflicts and withdrawals; a missing time is unknown, never the oldest. `slot_rules` reads the
  slots from a schema.
- `graflo.link.assertions`: `statement_container` writes statements as `Assertion`s,
  `read_statements` reads them back (about one entity or all, under an optional read guard) and
  `graph_time` is the newest `SourceRecord.written_at`. `graflo.link.reconcile.reconcile` deletes
  stated edges that do not hold and writes those that do but are missing, reporting refused
  exclusive edges.

### Changed

- The PyPI homepage, the README and the docs footer link to the project page on growgraph.dev.
- Docs: the ontology explorer uses the project palette (blue classes, orange enumerations, slate
  external terms, muted group colours) in both light and dark.

### Fixed

- The file backend's walks match each edge's endpoint types, so a relation name shared by several
  pairs of types (`note -about-> person`, `note -about-> team`) no longer reports every row under
  every pair.

## [1.27.2] - 2026-11-16

### Fixed

- File backend: a read no longer rewrites `INDEX.json` when nothing new was written, so a connection
  keeps its parsed schema between reads instead of re-reading it on each one.

## [1.27.1] - 2026-11-16

### Added

- `aspect_members(schema)` (`graflo.architecture.evolution.aspects`): the types, relations and
  lifted-onto types a schema owes to the provenance and state aspects, matched by the shape each
  aspect builds.
- Bounded reads (`fetch_docs`, `fetch_edges`, `fetch_all_docs`, `aggregate`, `resolve_vertices`,
  `graph_neighbors`, `lookup_candidates`, `identify`) take `timeout_s`; `traverse` uses its query's
  `timeout_s`. A read made of several queries spends one deadline. The database cancels the read and
  `QueryTimeoutError` is raised on backends declaring `supports_query_timeout` (ArangoDB, Neo4j,
  FalkorDB, PostgreSQL); elsewhere the limit is ignored.

### Changed

- The provenance aspect's `SourceRecord` gains `written_at` (`DATETIME`), when the record was
  written, grounded as `prov:generatedAtTime`. `retrieved_at` no longer carries that grounding.
- On those backends `traverse` now stops at its query's `timeout_s` (10 s unless set), and a walk
  that times out raises `QueryTimeoutError` instead of returning an empty hop.
- `resolve_records`: only a record with `may_create` creates its entity, keyed or minted. A keyed
  record without it links to the entity a record of the batch defines or one in the graph, and
  otherwise stages as `unmatched` (`hidden` when the guard hides it) instead of creating it.

## [1.27.0] - 2026-11-10

### Changed

- **Breaking:** `ResourceConfig.pipeline` is a list of actor configs (`VertexActorConfig`,
  `EdgeActorConfig`, `TransformActorConfig`, `DescendActorConfig`, `VertexRouterActorConfig`), not
  dicts. Input still takes every step spelling; a step that is not valid on its own is refused at
  load, among them legacy `map` transforms.
- A manifest's pipeline is written in compact shorthand (`{vertex: …}`, `{edge: {from, to}}`,
  `{transform: …}`, `{vertex_router: …}`, `{descend: {key, pipeline}}`), not as authored. Content
  hashes do not change.
- Pipeline helpers take typed steps: `step_produces_vertices`, `step_finds`, `step_looks_up`,
  `role_reach`, `find_vertex_producing_levels`, `iter_edge_steps`, `with_emit_inverse` and the
  evolution `*_in_pipeline` rewriters. Router rules are methods of `VertexRouterActorConfig`
  (`route`, `reach`, `routed_values`). `pipeline_level` reads a nested level.
- `AddResourceTransformsOp.additions` holds `TransformActorConfig` steps. Commit ids of ops that
  carry resources or steps move; run `graflo rehash <store>`.
- Routed reads are named `routed_record_filter` (`graflo.architecture.contract.ingestion.routing`),
  returning the routed values or the step that blocks them; log lines say "records".

### Fixed

- A table connector is narrowed by its resource's routers when a transform at the router's level
  calls a named transform (`call.use`), uses `dress` or groups, or reads the routed field only
  through `when`: a transform's writes are resolved the way the runtime resolves them. When the read
  cannot be narrowed, the log names the step that prevents it.
- `IngestionModel.prune_to_graph` removes the steps naming a disconnected vertex; it used to prune a
  copy and keep them.

## [1.26.0] - 2026-11-08

### Added

- Bulk mode: `IngestionParams(mode="bulk", staging_dir=...)` / `ingest --bulk --staging-dir` stages
  the whole input, folds it by identity in DuckDB and writes it once into an empty target;
  resumable. Needs the `bulk` extra. ArangoDB, Neo4j, FalkorDB, Memgraph, NebulaGraph, PostgreSQL,
  TigerGraph and the file backend support it. A resource whose steps read the target (a `vertex` or
  `vertex_router` step with `lookup_only` or `find`) is refused, and so is a `merge: union` field
  where the target's upsert refuses one.
- `DBConfig.bulk` (`chunk_size`, `parallelism`, `memory_limit`, `fold_threads`);
  `Connection.bulk_begin` … `bulk_finish` and `supports_bulk_load`.
- Bulk load on Neo4j: nodes created without lookups over parallel sessions, then identity indexes,
  then edges in rounds of writers that share no node.
- Bulk load on FalkorDB: `GRAPH.BULK` into a new graph; an existing empty graph is dropped first.
- Bulk load on Memgraph: identity indexes first, nodes created without lookups, edges in rounds of
  writers that share no node; conflicting transactions are retried.
- Bulk load on PostgreSQL: `COPY` into keyless tables, then primary keys, unique edge keys and
  validated foreign keys.
- Bulk load on TigerGraph: a loading job fed over REST++ (`POST /ddl`), one file per vertex type and
  per edge; rejected lines fail the load. Nothing is read from the server's disk.
- Bulk load on ArangoDB: JSON Lines through `/_api/import`, keys and `_from`/`_to` computed on the
  client, identity indexes built after the load.
- Bulk load on NebulaGraph: `INSERT` batches kept under the statement limit, indexes built after the
  load, counts read from a STATS job.
- `ResourceConfig.sync`: the vertex type (`owns`) and the edges a resource's records replace in sync
  mode; ownership is checked when the ingestion model initialises.
- Sync mode: `IngestionParams(mode="sync", staging_dir=...)` / `ingest --sync` stages and folds the
  input as bulk does, then rewrites only the owner records whose `sync_hash` changed: their
  properties and the edges they own (Neo4j, FalkorDB). A bulk load writes the hashes; resumable. A
  run that writes an edge no `sync` block owns, or an owned type without a sync-set field, is
  refused.
- `Connection.sync_begin` / `sync_ensure_vertices` / `sync_write_owners`, `supports_sync`.
- `Field.set_by: stamp | sync` and the `sync` aspect (`graflo lift --aspect sync`), which adds a
  reserved `sync_hash` to every owned type; an upsert writes it as null. Ontology 1.11.0 adds
  `gf:fieldSetBy`.
- `fetch_all_docs` / `fetch_all_edges` on TigerGraph, NebulaGraph and Memgraph.
- `NebulaConfig.vid_string_length`, `storage_disks` and `max_statement_bytes`.

### Changed

- **Breaking: ArangoDB `_key` is derived from the whole identity**: a single-field identity's value
  when it is a valid key, otherwise a SHA-256 digest; an edge's from its endpoints, relation and
  identity fields. Reload data written by an earlier version before writing to it again.
- ArangoDB edges are written by `_key` (`overwriteMode: "update"`) without looking up their
  endpoints, and writes no longer take `exclusive`.
- NebulaGraph spaces graflo creates get 20 partitions per storage disk, 3 replicas when at least 3
  storage hosts are online, and a `FIXED_STRING` VID sized to the schema's identities;
  `NebulaConfig.vid_type`, `partition_num` and `replica_factor` are derived when unset.
- NebulaGraph writes a vertex or edge that carries every field with `INSERT` instead of `UPSERT`. An
  edge whose identity has fields besides its endpoints is stored at a rank derived from them;
  `delete_edges` removes every rank.
- The docker test services and `from_docker_env()` read `docker/<service>/.env.example`;
  `start-all.sh`, `stop-all.sh` and `cleanup-all.sh` take service names. Images move to Neo4j
  2026.10.1 (without the APOC and GDS plugins), FalkorDB 6.0.4, ArangoDB 3.12.13, Kafka 4.4.0 and
  SeaweedFS 4.52; run `./cleanup-all.sh neo4j` before the first start.

### Removed

- **Breaking: `IngestionModel.edges_on_duplicate` and `Bindings.staging_proxy`** (with
  `StagingProxyBinding`). An edge write always updates the stored edge with the same identity. A
  manifest that sets either field is refused, including a dump from an earlier release, which
  carries `edges_on_duplicate: ignore` and `staging_proxy: []`: delete both lines.
- The TigerGraph-only bulk path: `Connection.bulk_load_*`, `TigergraphBulkLoadConfig`,
  `TigergraphConfig.bulk_load`, `UnsupportedBulkLoad`, `upload_staged_csvs`, `loader_endpoint_url`,
  `DBWriter.write(bulk_session_id=...)` and the `bulk_e2e` test marker.
- `Caster.ingest_data_sources` no longer takes `bindings` or `connection_provider`;
  `effective_in_flight` takes `(runtime, params)`.
- `MinioConfig`, `boto3_s3_client_from_minio` and `parse_dotenv_file`: use `S3EndpointConfig` and
  `boto3_s3_client_from_endpoint`. The `docker/minio` service is gone; SeaweedFS is the S3 service.

### Fixed

- ArangoDB, PostgreSQL and NebulaGraph edge writes update an existing edge's non-identity
  properties; ArangoDB no longer writes a second copy of an edge that declares no `identities`.
- NebulaGraph no longer merges edges that differ only in an identity field into one.
- A NebulaGraph edge type shared by several edges is created with all of their properties.
- FalkorDB writes raise `ValueError` for an integer outside the 64-bit range or a subnormal float,
  which the server cannot parse, instead of failing the batch with a server error.
- In-batch fusion of `merge: union` fields drops nulls and keeps earlier members, as the backends
  do.
- The cast drops an edge whose endpoint has no key even when its other endpoint is blank or
  assigned.
- Neo4j writes to the database named in its config, or the schema's namespace once it exists;
  before, every session used the home database.
- PostgreSQL: an edge table whose foreign keys cannot be created is created without them, instead of
  failing with `InFailedSqlTransaction`.
- FalkorDB `ensure_target_namespace(create=False)` refuses a missing graph, and the first-write
  guard no longer reads a failed count as an empty graph.

## [1.25.1] - 2026-11-07

### Changed

- A table connector of a resource that only routes reads only the rows its `vertex_router` steps
  keep; a connector that cannot be narrowed under a closed or bounded router is reported.

### Fixed

- The projection's connector pruning counts every transform of a level, wherever it is listed, as
  able to rewrite a router's `type_field`.
- A batch that casts to no documents is not written and opens no connection; a class with no
  documents in a batch is skipped the same way.
- Ingestion no longer opens a connection per batch to check for native bulk loading on targets
  without it.
- A `select` view is a set of named columns: `all_base` already holds a base column named beside it,
  and a repeated entry is one column, so the query no longer returns a column twice (a limited read
  failed with "ambiguous column name"). Two different columns under one name are refused at load.
- A SQL source whose result names two columns alike raises an error naming them, instead of keeping
  the last value or failing under a row limit.
- Automatic edge-table joins only filter; joined-table columns no longer overwrite the edge table's
  own.

## [1.25.0] - 2026-11-05

### Added

- **Connection kinds**: every connection config carries `kind` (`database`, `api`, `stream`,
  `files`) and a database its `db_type`; `parse_connection` reads any stored one back,
  `CONNECTION_ADAPTER` validates the union, and `roles()` says whether it is read from, written to
  or both.
- **`FilesConnConfig`**: files under a local directory or an `s3://` prefix. A `FileConnector` wired
  to one reads `sub_path` relative to its root, for sampling and ingest.
- **Discovery**: `GraphEngine.discover(connection)` lists what a connection offers as connectors
  (PostgreSQL tables, SPARQL classes, Kafka topics, files); `Discovery.bindings()` (or
  `bindings_for(conn_proxy, resources)`) turns a pick into a bindings block. Files in one directory
  whose names differ only in digits are one candidate, read by a `regex`, locally and on S3 alike.
- Sampling reads SPARQL and Kafka connectors too; a Kafka sample uses a consumer group of its own
  and commits nothing.
- A SPARQL connector without `endpoint_url` reads the endpoint of its connection.
- `resolve_secrets_from_env` fills Kafka SASL credentials and S3 keys as well.
- **`values`** on API and SPARQL connectors: one request per value, filled into `{name}`
  placeholders, each record carrying the value it was fetched with.
- **`APIConnector.body`**: a JSON or text request body, with `{name}` placeholders filled from
  `values` or `parent.fields`; other braces in it are sent as written.
- Every `plot-manifest` figure carries a legend of its colours and shapes; a colour means the same
  thing in every figure, and level colours (`--color-vc-by-level`) are named per level and never
  reuse a type colour. New guide: *Drawing a manifest*.
- **`FileConnector.recursive`** searches the directories under `sub_path`, and
  **`FileConnector.file_type`** names the format of files whose names don't show it. Matched files
  are now always read in path order.
- **Vocabulary layer.** `semantics` gains `label` (`rdfs:label`), `close_match` (`skos:closeMatch`)
  and `broader` (`skos:broader`); schema metadata gains `base_iri`, the namespace the schema mints
  IRIs in, and `namespaces`, its vocabulary prefixes.
- **Class and relation hierarchies**: `Vertex.subclass_of` (`{vertex: …}` or `{iri: …}`) and
  `Edge.subproperty_of` (`{edge: {source, target, relation}}` or `{iri: …}`). Logical assertions,
  checked by the schema: declared, acyclic, an edge's endpoints under its parent's, an undirected
  edge under an undirected parent. Nothing is inherited.
- **`graflo.architecture.schema.hierarchy`**: `Hierarchy` (transitive super/subclasses and
  properties, external parents reached), `new_subsumptions(base, candidate)` and `vertex_iri`.
- Renames, merges and retargets carry hierarchy references along; removing a parent splices it out,
  so what was under it moves under its parents. A schema slice keeps the parents of what it keeps.
- **`set_vertex_subclass_of`** and **`set_edge_subproperty_of`** ops, emitted by `diff_manifests`
  and reversible.
- **Ontology 1.10.0**: `gf:subclassOf`, `gf:subpropertyOf`, `gf:baseIri`, `gf:NamespaceBinding`
  (`gf:hasNamespace`, `gf:namespacePrefix`, `gf:namespaceIri`), `gf:FieldMatch`, `gf:fieldMatch`,
  `gf:matchNormalizer`, `gf:matchSplit`, `gf:matchOrder`, `gf:matchExclusive`, `gf:derivedSource`
  and `gf:derivedForm`; `rdfs:label`, `skos:closeMatch` and `skos:broader` on grounded elements.
- **`notation_fields(vertex)`** and `NOTATION_IRIS` (`graflo.hq.lookup`): the fields grounded as a
  vertex's short code (`skos:notation`, `dcterms:identifier`, `schema:identifier`), beside
  `label_fields`.
- **Union merge on edges**: an edge field declared `merge: union` is written as the union of the
  stored list and the written one, on FalkorDB, Neo4j and the file backend; other backends refuse
  the write.
- **`Field.match`** (`normalizer`, `parts: {split, order}`, `exclusive`) declares how a field's
  values compare, and `graflo.architecture.schema.compare.compare_value` grades a stated value
  against a stored one: `exact`, `compatible`, `differs`, `conflict` or `unknown`.
- **`Field.derived`** (`{source, form: normal | keys}`): a field GraFlo computes from another before
  every write and digest, overwriting a stated value and hidden from type sheets. A derived identity
  field names its source in `identity_label` and its normalizer in the digest.
- **`NORMALIZERS`** (`graflo.util.transform`) with `label_v1`.
- **Lookup lane `compatible`**: a derived keys field read by `ANY_IN` (`supports_membership_read`:
  Neo4j, FalkorDB, the file backend). An `alias` hit carries `targets`.
- **`graflo.link`**: lane `context` (neighbours one hop from entities a source resolved by key or
  the `subjects` passed to `gather_candidates`), `EntityCandidate.support` and `support(candidate)
  -> accept | propose`.
- **Provenance aspect**: `LiftSpec.mentions_for` adds `SourceRecord -mentions-> <Type>`
  (`schema:mentions`), for the records that name an entity.
- **`SourceSample.combine({prefix: sample, …})`** merges samples from several sources; with two or
  more, resource, connector and foreign-key target names are prefixed `<prefix>_`.
- **Choosing a backend** (docs): one page of what GraFlo does on each backend, and what each
  server's free edition allows.
- **Lift commits**: `graflo lift -m LABEL` records a lift as a `lift` commit carrying a `LiftRecipe`
  (aspects, their versions, the spec), and stamps the written manifest with it.
- `build_lift_recipe`, `build_lift_commit`, `lift_recipe_of`, `plan_relift` (plan a recorded lift
  again) and `recipe_drift` (aspects whose version moved); `Aspect.version`.

### Changed

- A `.txt` file is no longer guessed to be a table; set `file_type: table` on its `FileConnector`.
- `GraphEngine.sample_resources(bindings, connection_provider=...)` is the only way to sample; the
  PostgreSQL-config and file-path forms are gone, as are `ResourceSampler.sample_file`,
  `sample_files` and `sample_postgres`. Use `GraphEngine.discover` for a connection no model reads
  yet.
- The bindings' default `conn_proxy` no longer applies to file and push connectors.
- TigerGraph S3 staging resolves a files connection with an `s3://` root instead of an
  `S3ConnConfig`; `MinioConfig.to_s3_conn_config()` is now `to_files_conn_config()`.
- `SOURCE_DATABASES` holds only what a connector reads (PostgreSQL, SPARQL, GraphDB); graph
  databases are targets.
- **Connection provider is a `conn_proxy` → config map.** `InMemoryConnectionProvider({"shop_db":
  PostgresConfig(...), "crm_api": RestApiConnConfig(...)})`; which connector uses which label is
  read from the bindings at run time, so a provider built before a connector patch still serves it.
  `ConnectionProvider.get_config(conn_proxy)` replaces the connector-keyed lookups.
- `InMemoryConnectionProvider.from_env(bindings)` loads every label the bindings use, of any kind,
  from `{LABEL}_<FIELD>` variables; `DBConfig.from_proxy_env(conn_proxy)` and
  `S3ConnConfig.from_env(prefix)` follow the same rule.
- The `*GeneralizedConnConfig` wrappers are gone: a provider holds `PostgresConfig`,
  `SparqlEndpointConfig`, `RestApiConnConfig`, `KafkaConnConfig` or `S3ConnConfig` (renamed from
  `S3GeneralizedConnConfig`) directly, typed `ConnConfig`.
- Removed: `register_generalized_config`, `bind_from_bindings`, `bind_single_config_for_bindings`,
  `bind_connector_to_conn_proxy` on the provider, the `register_*_from_env` helpers,
  `get_postgres_config`, `get_sparql_auth`, the per-resource maps; `to_s3_generalized_conn_config` →
  `to_s3_conn_config`, `boto3_s3_client_from_generalized` → `boto3_s3_client`.
  `RegistryBuilder.api_source`, `api_config` and `sparql_source` take the bindings.
- An undeclared `{name}` in an API connector's `path` or `params` is refused when the bindings load;
  without a `parent` it used to be sent as written.
- **Access aspect**: `LiftSpec.access_edges` maps each relation to the merge mode of its zones
  (`{about: union}`), as `access_for` does for vertex types; the list form is refused.
- **`graflo.link`** is stable. `AttributeCheck` is `{field, level, exclusive}`; `verdict`, `compare`
  and `AttributeVerdict` are removed. A candidate is left out only when a key field is in
  `conflict`.
- **`LookupSpec.normalized_fields`** is removed: the `normalized` lane reads the schema's `derived:
  {form: normal}` fields.
- **`support()`** also accepts a candidate found by a `compatible` form no other entity of its type
  holds in the reader's view (`SupportFeatures.unique_compatible`); a `compatible` hit carries
  `targets`, as an alias hit does.
- **`writable=`** (`resolve_records`, `write_record_graphs`) maps each vertex type to its filter; a
  guarded type the mapping leaves out is link-only when found.
- **`resolve_records`** under a guard: a stated key of a type whose guarded fields merge by union
  joins an entity the guard hides, instead of staging as `hidden`.
- IRIs in `semantics`, parents, `base_iri` and `namespaces` must be absolute: a non-IRI or a
  prefixed name (`foaf:Agent`, or one using a declared prefix) is refused. A local vertex or edge
  named by IRI as a parent is refused too; write the local reference.
- **Provenance aspect**: `Agent.label` is grounded in `rdfs:label`; a lift adds the grounding to an
  existing `Agent` that has none.
- `MergeRecipeRef` is `RecipeRef` and its `kind` is required; `Commit.merge_recipe`,
  `Provenance.merge_recipe` and `stamp_provenance(merge_recipe=)` are `recipe`. A stored commit
  under the old key still loads; in a manifest, rename `metadata.provenance.merge_recipe` to
  `recipe`.
- A commit's recipe must match its kind (a merge recipe on `merge`/`merge3`, a lift recipe on a
  single-parent `lift`); any other commit carries none.

### Fixed

- A PostgreSQL table introspected without a schema named records the schema the catalog lists it in;
  a sample that fails to read a table no longer leaves the connection in an aborted transaction.
- `connection_type` reports the right flavour for a config built by `from_env` or `from_proxy_env`,
  and for `GraphDBConfig` (new `DBType.GRAPHDB`); these used to report `arango`.
- A `key` or `any_key` step that reaches a null now writes nothing; with a transform inside it used
  to fail the whole record.
- `to_yaml` and `to_yaml_str` write a manifest that has edges; they used to raise on the edge type,
  after emptying the target file.
- Neo4j vertex upserts run in a managed transaction, so a deadlock with a concurrent write is
  retried instead of stopping the ingest.
- Plot rendering gives Graphviz a larger WebAssembly stack, so larger schemas draw. A graph still
  too large to lay out raises `StackExhausted` (a `RuntimeError`) naming its size, instead of a raw
  `wasm trap: call stack exhausted`.
- `plot-manifest` draws the remaining figures when one cannot be drawn, then exits 1 naming it.
- `remove_vertices` and `project_manifest` drop a connector, or a value of its `values`, whose
  records a router sent only to removed classes; such connectors used to survive with their shared
  resource.

## [1.24.1] - 2026-10-29

### Added

- **FalkorDB**: applies a read guard (`supports_read_guard`) on every node and relationship of
  `graph_neighbors` and `traverse` and to `resolve_vertices`, exports the graph
  (`supports_graph_export`), and writes `merge: union` list fields (`supports_union_merge`).
- **`GraphEngine.delete_scoped`** / **`DBWriter.delete_scoped`**: remove the vertices and edges of
  the given types whose scope field equals a value (`supports_scoped_delete`; Neo4j and FalkorDB).
- **`merge_manifests`**: `renames.<side>.connectors` renames a side's connectors; references to them
  (`resource_connector`, `connector_connection`, an API connector's `parent`) follow.

### Changed

- **Push connectors**: the name is part of a push connector's identity, so a manifest can hold
  several; their hashes change.
- **Lifts** (`provenance`, `state`, `access`): a type, edge or property of the aspect's vocabulary
  that the manifest already declares is kept and gains its missing properties and IRIs, instead of
  being refused; only another key, IRI, property type, `reserved`, `merge` or `directed` is refused,
  every difference in one `LiftError`. Lifting twice is lifting once.
- **`plan_access`**: `minted_vertices` and `minted_relations` are removed; it plans against the
  manifest as the earlier aspects of the same lift leave it.
- **Indexes**: a multi-field index is one index over its fields, in declared order, on every
  backend. A declared index the backend cannot build (several fields, unique, or any edge index on
  TigerGraph) is refused when the schema is applied; one derived from an identity is skipped.
- **Memgraph** builds a multi-field vertex index or identity as one composite index (Memgraph 3.2 or
  later) and no longer creates indexes while writing. The Docker default is 3.14.0.
- **FalkorDB** enforces identities and `unique: true` indexes with uniqueness constraints.
- **PostgreSQL** builds declared edge indexes.
- **Neo4j**: a declared uniqueness constraint the server refuses is an error; only the identity
  falls back to a plain index.
- **File backend**: applies a read guard (`supports_read_guard`) to `fetch_docs`,
  `resolve_vertices`, `graph_neighbors` and `traverse`, and unions `merge: union` fields
  (`supports_union_merge`).
- **File backend**: reads fold records by identity, so an upsert written twice reads as one vertex
  or edge, as on a database. Every read scans the whole collection it reads.
- **`lookup_candidates`** and **`gather_candidates`**: candidates that tie on lane are ordered by
  type and key, never by the database's row order.

### Fixed

- **`merge_manifests`**: a connector renamed by `prefix_right` takes an API connector's `parent`
  reference with it.
- **File backend**: a connection sees writes published after its first read, its own or another
  connection's; `fetch_edges` applies `filters` before `limit`.
- **Neo4j**: reads return Neo4j dates, times and datetimes as Python `date`, `time` and `datetime`,
  not the driver's `neo4j.time` types.
- **`graph_neighbors`** on Neo4j, Memgraph, FalkorDB and ArangoDB returns the walked edges as well
  as the reached vertices, in the same rows as other backends, and `limit` caps the edges as
  documented. On ArangoDB, `limit` counts distinct reached vertices.

## [1.24.0] - 2026-10-25

### Changed

- **Neo4j**: notifications about labels, properties and relation types nothing has written yet are
  turned off at the driver. Neo4j 5.7 or later is required.
- **`lookup_candidates`** (breaking): `Candidate.lane` and `.mention` are replaced by `hits`
  (`LaneHit {lane, matched}`), the best hit of every lane that found the vertex, best first.
- **`gather_candidates`** (`graflo.link`, breaking):
  - `EntityCandidate.lane`, `.matched`, `.relation`, `.anchor` and `.role` are replaced by `lanes`
    (`CandidateHit`, every lane that found the entity; each lane carries only its own fields).
  - New `attributes` (`AttributeCheck {field, verdict, compare}`) check the record's other stated
    properties against stored values, which are never returned.
  - Key comparison is literal, as the field's declared type.
  - New `comparable=` limits which stated fields are read; reserved fields never are.
  - `max_candidates` counts entities after the key check.

## [1.23.0] - 2026-10-25

### Added

- **Equivalence views** (`graflo.plot.plot_equivalences`, `plot_equivalence`,
  `build_equivalence_view`; `graflo merge --plot-dir`): each equivalence as four small figures --
  members, attributes, identity, lookups -- with no text on them; `summary.md` and `index.json`
  carry the declaration, the identity in words, the lookups and the findings. `--plot-format`,
  `--plot-dpi`, `--unit`, `--view`.
- **`graflo merge --declared`** and `declared_preview(op)`: the same figures from the op alone,
  without the manifests.
- **`MergePreview.focus(target)` / `focus_targets()`**: the part of a preview one cluster, merged
  attribute, `rest`, or position in `vertex_equivalences` is about.
- **`PreviewCluster`** gains `declarations`, `declared_left`, `declared_right` and `allow`;
  `PreviewBranch` gains `sep`.

### Changed

- **`--plot`**: every edge kind has a style, an overridden edge is drawn muted, and a class-level
  edge attaches at the type's header.
- **Merge preview**: a declared property equivalence that keeps the name is a `property_equivalence`
  edge, not a `fusion`.

### Fixed

- **`--plot`**: a row past `--max-rows` that an edge reaches is drawn, so the edge has a port.
- **A relation between two records is never a self-loop** (`graflo.link`): `gather_candidates` no
  longer offers a record the entity a related record of the same source resolved to, and a relation
  whose two records resolve to one entity is not written but listed in `Resolution.dropped`
  (`DroppedRelation`, reason `same_entity`; `dropped_relations()` recomputes it).

## [1.22.0] - 2026-10-22

### Added

- **`metadata.gstl`**: a manifest states the GSTL version it is written in (`MAJOR.MINOR`); an
  unsupported major is refused. Every manifest the `graflo` CLI writes is stamped `1.0`, and graflo
  ≤1.21 rejects a stamped manifest (unknown field). Outside the content hash.
- **Refusal kinds** (`graflo.architecture.refusal.REFUSAL_KINDS`): a registry of stable refusal ids;
  `Refusal.check` is typed by it.
- **`compare_schemas`** (`graflo.architecture.evolution`): two versions' schemas side by side —
  vertex, edge and field rows aligned through renames against their common ancestor, before/after
  values, which side changed what, and `locate(slot)` for a merge conflict's row.
- **`identity_optional`** on a vertex step: a record with no value for the step's key emits no
  vertex and no edge to it, and is not reported as a keyless document.

### Changed

- `Refusal.check` holds a kebab-case registry id (`key-space`, `near-collision`, …) instead of a
  phrase, and merge-preview finding kinds a refusal produces use the same ids (`near_collision` →
  `near-collision`, `dangling` → `dangling-entry`, `type_conflict` → `field-type-conflict`, …).
  Refusal messages are unchanged.
- **Traversal anchors are complete keys** (`graph_neighbors`, `traverse` seeds): the value of a
  one-field primary identity, or a mapping naming exactly the primary identity, a derived key's
  source fields, or one secondary identity (looked up, under the guard). Any other mapping, a whole
  row included, is refused with `AnchorKeyError` (`code`: `anchor_not_a_key`, `anchor_incomplete`,
  `anchor_ambiguous`, `anchor_unmatched`; `seed` names a failed traversal seed). Every backend
  applies the same rule; the Cypher backends now anchor and walk composite identities in full.

## [1.21.0] - 2026-10-21

### Added

- **`identify`** (`graflo.hq.identify`): what a set of property values identifies under a type's key
  contract — `identified`, `ambiguous`, `unmatched` or `incomplete` with the missing fields;
  secondary identities are looked up under an optional guard. `identify_many` batches one type.
- **Candidate gathering** (`graflo.link.candidates.gather_candidates`): the entities each staged
  record may be, by lane (`alternate`, the `lookup_candidates` lanes, `relation`), capped per record
  and guarded like `resolve_records`. Candidates never close a record.
- **Per-record stamp and guard on ingest:** `IngestionParams(stamp_for=, guard_for=)` take callables
  of `(resource name, record)`; each record's output is written with its own stamp and guard, one
  `DBWriter.write` per distinct pair. Never serialized.
- **Writer guard:** `DBWriter.write(..., guard=)` limits the write's own lookups (secondary-identity
  edge endpoints, attached records, extra weights) to what the guard shows; refused, before anything
  is written, by a backend without read guards. `write_container` passes its guard too.

### Changed

- **Mention resolution moved** to the provisional `graflo.link` package and renamed:
  `graflo.link.records` (`Mention` → `PartialRecord`, `MentionGraph` → `RecordGraph`, `Relation` →
  `RecordRelation`, `StagedMention` → `StagedRecord`, `introduces` → `may_create`, fields
  `mentions`/`mention` → `records`/`record`) and `graflo.link.resolve` (`resolve_mentions` →
  `resolve_records`, `write_mention_graphs` → `write_record_graphs`). Every keyed decision goes
  through `identify`. No aliases remain.
- **Content hashes** (`CANON_VERSION` `graflo/canon@5`): identity digest inputs
  (`hash_identity_properties`, a funnel branch's `fields` and `when_all_present`) and weight
  `fields` hash as sets, and reordering them diffs to no op and needs no rekey. Re-run **`graflo
  rehash --base`** on histories recorded before this release.
- **Text spans and quotes removed:** `TextSpan`, `UnmappedText` and every `quote`/`span` field are
  gone; records, stated properties and relations carry an opaque `evidence` dict instead, and
  `gather_candidates(..., lookup_text=)` supplies the words a staged record is looked up by.

### Fixed

- Under `strict_references`, an edge step with role endpoints is refused at load when a
  `relation_map` value (or its fixed fallback `relation`) is declared between none of the classes
  its roles can hold; it was only skipped at cast time.

## [1.20.1] - 2026-10-21

### Fixed

- `write_container` no longer changes the caller's edge attribute dicts when it stamps them.
- **Stamped container writes:** `write_container(..., stamp=)` and `write_mention_graphs(...,
  stamp=)` pass the writer stamp, so a container or a cast can be written into a schema with
  reserved fields.
- **Guarded mentions:** `resolve_mentions(..., guard=)` limits its graph lookups to what the guard
  shows, and `write_mention_graphs(..., guard=)` passes that guard through. A stated key naming an
  entity the guard hides stages the mention as `hidden` (`StageReason`) instead of writing onto it;
  `writable=` leaves an entity the guard shows but the write may not change as an edge endpoint only
  (`Resolved.link_only`). The guard applies only to types that declare the fields it names.

### Security

- `write_container(..., guard=)` and `resolve_edge_endpoints(..., guard=)` limit pending-edge
  lookups to what the guard shows; refused by a backend without read guards.
- A schema refuses a field name that is reserved on one type and readable on another.
- `DBWriter.write` refuses an edge attribute that copies a reserved field (`f` or `V@f`) unless the
  edge declares it reserved.
- **Cypher names are one token.** Neo4j, Memgraph and FalkorDB write every label, relationship type
  and property key through `cypher_name` (backtick-quoted, backticks doubled, unless an identifier
  that is not a reserved word) and `cypher_map_key` (backticks doubled, not dropped), so a schema
  name can no longer inject query text into reads, writes, DDL, deletes or traversals.

## [1.20.0] - 2026-10-19

### Added

- **Reserved fields:** `Field.reserved` marks a field only the writer sets, never part of an
  identity. It is left out of type sheets, element text and instance schemas; traversals refuse a
  filter or anchor key naming it, and `GraphQuery.refuse_reserved(Schema.reserved_fields())` refuses
  any other query (`ReservedFieldError`).
- **Writer stamp:** `DBWriter.write(..., stamp={...})` sets every reserved field of what it writes
  (blank-resolved edges and extra weights included) and refuses, before writing, a type with a
  reserved field and no stamp value of the right shape (`check_stamp`, `apply_stamp`).
- **Union-merged lists:** `Field.merge: union` keeps every member of a stored and a written list on
  vertex upserts, and in-batch fusion unions too (`fuse_doc_basis(..., union_fields)`). Neo4j writes
  it; a write to another backend, or with a union field on an edge, is refused before anything is
  written.
- **`access` aspect:** `graflo lift --aspect access` adds a reserved `access_zones` label to the
  vertex types in `LiftSpec.access_for` (each `replace` or `union`) and the relations in
  `access_edges`. Not lifted by default.
- **`gf:` ontology** (1.9.0) declares `gf:fieldReserved` and `gf:fieldMergeMode`.
- **Read guard:** a trusted `guard` filter on `graph_neighbors`, `traverse`, `resolve_vertices` and
  `lookup_candidates`, applied to every node and relationship of a path. Neo4j applies it
  (`supports_read_guard`); other backends refuse it.
- **`ANY_IN`**: a list field shares a member with the given values. Rendered for Cypher and
  evaluated in Python; other flavors refuse it. `conjoin()` ANDs filters.
- **Mention resolution:** a `MentionGraph` (`graflo.architecture.graph_types.mention`) holds what a
  text names before its entities are known. `resolve_mentions` identifies mentions by keys only (a
  complete primary key, or one secondary-identity match in the batch, then the graph) and stages the
  rest with a reason; `promote` builds the container and `write_mention_graphs` does both against a
  target. Partial keys never identify; connector-owned types are linked, never written.
- **Key contract:** `key_contract(vertex)` states how a type is identified (`stated`, `derived`,
  `minted`; key sets; alternates) and `key_status` which key a set of values completes.
- **`connector_owned_types(manifest)`**: the vertex types a connector-fed resource writes.
- **`mint_uuid`**: the deterministic key of a keyless entity a source introduces.
- **Secondary identities from keys:** SQL inference maps UNIQUE constraints (single- and
  multi-column) to `secondary_identities`; RDF inference maps `owl:hasKey` and inverse-functional
  datatype properties to them. `SqlMetadataProvider` gains `get_unique_constraints`.
- **Watermark format:** `watermark.format` renders the stored mark with a strftime pattern in UTC
  before the template (ISO 8601 with any offset, or epoch seconds, in).
- **Dot paths** in a vertex step's `from` (`{status: fields.status.name}`) and in `relation_field`
  (`type.outward`); a key of the record, dots and all, still reads as that key. `graflo.util.paths`
  holds the one reader (`get_at_path`, `lookup_field`).
- **`container_write.define_schema`** is public.
- **Per-edge property ops:** `add_edge_properties`, `remove_edge_properties`,
  `rename_edge_properties` and `change_field_types` take `per_edge` entries naming one edge triple
  (`EdgePropertyAdditions`, `EdgePropertyRemovals`, `EdgePropertyRenames`, `EdgeFieldTypes`). The
  diff uses them where sibling edges differ or the edge has no relation, and the inverses fall back
  to them, so both are exact where they refused or warned before.

### Changed

- **Projection allow-list:** a query that names no projection is narrowed to the allow-list instead
  of returning every property.
- **Type sheet legend** documents a property's description and other names (`name TYPE [unit]
  "description"  ~ other names`), as property lines already render them.

### Removed

- **`GraFloOutput.schema`**, an alias of `graph_schema` that shadowed pydantic's
  `BaseModel.schema()`; read `graph_schema`.

### Fixed

- **Traversals apply edge filters.** Neo4j, Memgraph and FalkorDB apply them (they were accepted and
  dropped); a traversal with a filter or guard raises a database error instead of answering less.
- **Filter field names are quoted or refused.** A name that is not an identifier is quoted (Cypher,
  nGQL, AQL) or refused (GSQL), so it can no longer add a condition of its own.
- **Fixed endpoints apply `relation_map`.** An edge step with fixed endpoints applies `relation_map`
  and `relation_map_only` (they applied only to role endpoints), and strict references check that
  step's mapped relations instead of refusing it as an undeclared relation-less edge.
- **Ingest checks references before it writes.** `GraphEngine.ingest` and `define_and_ingest` check
  them before `clear_data` or `define_schema` touch the target, so a refused manifest leaves the
  database as it was (`Caster.validate_run`).
- **`diff_manifests` keeps a new edge's own properties.** It no longer gives a relation-wide
  property change to an edge the same diff adds to that relation, nor retypes a sibling edge that
  keeps its type.
- **A merge op depends on the edges it addresses.** Three-way merge treats an op addressed by
  relation, or by edge, as depending on those edges: removing the last edge of a relation no longer
  merges cleanly with an edit to it.

## [1.19.0] - 2026-10-18

### Added

- **Body-level API errors:** `response.ok_path` and `response.error_path` on an API connector's
  pagination. A status-200 body whose flag is not `true`, or whose error code is set, raises
  `APIBodyError` with that code instead of reading as an empty page.
- **Dependent API requests:** `APIConnector.parent: {connector, fields}` makes one request per
  record of another API connector, filling `{field}` in `path` and `params`; child records carry
  those fields. The child uses the parent's connection and request settings unless it sets its own.
  `RegistryBuilder.api_source` builds the source; `ResourceSampler.sample_connector` takes
  `bindings`.
- **`lookup_candidates`** (`graflo.hq.lookup`): the vertices a short text may name, by exact label,
  key pattern, normalised label or alias edge; keys and labels only. `normalize_label`
  (`graflo.util.transform`) gives the label normal form, usable as a transform.
- **Aspects** (`graflo.architecture.evolution.aspects`): an aspect is a domain-free vocabulary a
  manifest is lifted with. `state-core` is now two of them, each liftable on its own: `provenance`
  (`SourceRecord`, `Agent`, `wasDerivedFrom`, `wasAttributedTo`; needs no spec) and `state`
  (`<Type>State`, `<Type>Observation`; needs a spec). `graflo lift --aspect NAME` and
  `plan_lift(..., aspects=[...])` pick them, both by default; `ASPECTS` lists them.
  `LiftSpec.provenance_for` names the types that gain `wasDerivedFrom`.
- **`PushConnector`** (`kind: push`, `BoundSourceKind.PUSH`): a resource source with no address;
  `RegistryBuilder.build(pushed=...)` hands it records at run time.
- **`APIConnector.watermark`**: `APIDataSource.high_water` holds the largest value of a declared
  field over a run, and `WatermarkConfig.render` gives the query parameters that resume from it.
- **`ResourceSampler`** samples API connectors through the connection provider.
- **`gf:` ontology** (1.8.0) declares `gf:PushConnector` and `gf:PushSource`.

### Changed

- **Object storage:** the repository's S3 service is SeaweedFS (`docker/seaweedfs`, S3 API on port
  8333) instead of MinIO, whose images no longer pull anonymously. `MinioConfig.from_docker_env()`
  reads `docker/seaweedfs`, takes `S3_*` settings (`S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`,
  `S3_BUCKET`, `S3_LOADER_ENDPOINT`, …) and works without a settings file.
- **Provenance aspect:** the vertex it mints is **`SourceRecord`** (was `Evidence`), keyed on
  `source_record_id`, with `content_hash`; `wasAttributedTo` carries a `role` property. A lifted
  manifest that used `Evidence` keeps it; a new lift mints `SourceRecord`.
- **Tests:** database-free backend tests moved from `test/db` to `test/backends`, so CI runs them;
  CI runs the suite in parallel with a reduced Hypothesis budget (`HYPOTHESIS_PROFILE=full` for the
  full one), and a weekly run tests against the newest dependency versions.

### Deprecated

- **`graflo.architecture.evolution.state_core`**: import `plan_lift`, `LiftSpec`, `Grounding`,
  `EdgeGrounding` and `LiftError` from `graflo.architecture.evolution.aspects`; the `plan`, `spec`
  and `vocabulary` submodules forward to the aspects too (`EVIDENCE` and `evidence_vertex` to
  `SOURCE_RECORD` and `source_record_vertex`). Removed in 2.0.

## [1.18.2] - 2026-10-14

### Added

- **`set_edge_descriptions`** sets or clears the description of existing edges, with its inverse;
  `diff_manifests` emits it, so a changed edge description no longer leaves a replay residual.
- `resolve_db_secrets_from_env`: fills any database config's missing username and password from
  `{PROXY}_USERNAME` / `_PASSWORD`, a graph target included.
- **`graflo.db.sql.table_shape`** says what a table's keys decide: `relation`, `entity`, or `either`
  (two foreign keys and a key of its own, which the schema cannot settle). `own_key` and
  `referenced_tables` come with it.

### Changed

- **SQL inference keeps a link table's own key.** An edge inferred from a table with a primary key
  outside its foreign keys carries that key as a property and as its identity, so two rows between
  the same pair stay two edges. A key column named like an endpoint's identity field is renamed
  after the table (`purchases.id` → `purchases_id`).
- **SQL inference makes a table another table refers to a vertex**, even with two foreign keys.

### Fixed

- **A three-way merge decision reaches only its own slot.** Each side's change set is split one op
  per slot before reconciling, so taking one side no longer drops the other side's unrelated edits,
  and different choices on conflicts from one kind of change no longer refuse the merge.
- **An edge to a looked-up vertex is no longer dropped** when an earlier vertex step took the
  transform output its `from` names; an explicit `from` reads it regardless of step order.
- An edge step naming an end by both type and role now says `source_role` / `target_role` in its
  error, not only `source_type_field`.
- **`diff_manifests` emits `replace_edge_identities`** when an edge's keys change; the change was
  previously reported as not expressible.

## [1.18.1] - 2026-10-13

### Added

- **Deprecation helpers** (`graflo._compat`): `deprecated`, `warn_deprecated` and `rename_key` name
  the deprecating and removing versions. CI fails on a public-API break against the last release
  unless the version is a new major.
- **`merge3.keep_both`**: a conflict resolution that keeps both sides when one side renames — the
  other side's edits are applied first and carried by the rename.

### Changed

- **`ResourceSample.description` is `None` unless the source declares one**; file samples and
  uncommented tables no longer get a "Sampled from …" placeholder.

### Fixed

- **Sampling through a `TableConnector` binding** carries the table and column comments, the primary
  and foreign keys and the row estimate, as `sample_postgres` does.

## [1.18.0] - 2026-10-12

### Added

- **`write_container`** (`graflo.hq.container_write`): defines a schema on the target (reusing an
  existing definition) and upserts a `GraphContainer` by identity, without an ingestion resource;
  `PendingEdge` endpoints known only by a secondary identity are looked up once the container is
  written, so an endpoint the container carries is found (an ambiguous match is skipped by default).
  Returns a `ContainerWriteReport`.
- **`PendingEdge`, `EdgeEndpoint`** (`graflo.architecture.graph_types`): an edge waiting for a
  secondary-identity lookup at write time.

### Fixed

- **`subschema()`** admits the edges between its seeds before any non-seed vertex, and admits a
  non-seed vertex only together with the edges joining it to what is already in the slice; trimming
  to the token ceiling drops non-seed vertices (with their edges) before the edges between seeds. A
  tight budget no longer elides how the seeds relate, or admits a type the slice cannot connect.

## [1.17.1] - 2026-10-12

### Changed

- **Breaking: a PostgreSQL edge table name longer than 63 bytes** is shortened with a hash before
  `_edges`, and every edge table carries a comment naming its source, target and relation. Edge
  tables with such names written by earlier releases must be recreated.
- **`DBWriter`** keeps its connections for the run, reusing them across batches, instead of opening
  one per vertex type and edge per batch; `close()` releases them, and ingestion calls it.
- **Neo4j** edge writes run in a managed write transaction, which retries transient errors such as
  deadlocks; vertex and edge writes return only once committed.
- **NebulaGraph** describes a tag on first use instead of reading the whole tag catalogue on every
  connection; **Memgraph** creates its MERGE index once per connection, not per batch.
- **PostgreSQL** creates, truncates and drops each table in its own transaction.
- **Neo4j** creates a vertex identity, and any vertex index declared `unique: true`, as a uniqueness
  constraint; a composite constraint the server refuses falls back to an index with a warning.
  **Memgraph** adds a uniqueness constraint over the identity and drops unique constraints with the
  vertices they cover.
- **`Caster.close()`**, also on leaving a `with` block, releases the cast pools and the writer's
  connections for callers driving `process_batch` or `process_resource` themselves.
- Edge inference and blank-edge joins visit only the edges between the vertex types a document or
  batch carries, not every declared edge.

### Fixed

- **Neo4j, FalkorDB and file-backend edge writes** lock per edge type, as documented, instead of
  serializing every edge type on one lock; Memgraph still writes one edge type at a time. A write
  waiting on a lock no longer holds a `max_concurrent` slot.
- **ArangoDB edge upserts** (`edges_on_duplicate: upsert`) keep distinct relations and
  weight-distinguished edges between the same two vertices instead of keeping only the first, and
  store `relation` on the edge.
- **An ingestion run whose bulk finalize fails** still closes its cast pool and connections.
- **PostgreSQL live drift** no longer reports every edge type as both missing and undeclared.
- **PostgreSQL `clear_data`** truncates the remaining tables after one that does not exist.
- **Neo4j, Memgraph and FalkorDB edge writes** use the relation name a `DatabaseProfile` edge spec
  sets, as reads and index definitions already did.
- **PostgreSQL** defines an edge table another role owns, with a warning, instead of failing on its
  comment; a table already carrying its comment is not commented again.
- **NebulaGraph** warns once per connection about a tag it cannot describe, not on every batch.

## [1.17.0] - 2026-10-10

### Added

- **`RenameHints.to_ops`**: the rename ops a set of hints stands for.
- **`land_rdf_facts`** (`graflo.hq.rdf_landing`): binds the classes of an RDF facts file to the
  resources of a manifest, or infers schema, resources and bindings from the ontology when it has
  none.
- **`RdfInferenceManager.create_bindings(data_file=…)`**: connectors read the data from a file other
  than the ontology.
- **`render_type_sheet`** (`graflo.architecture.schema.context`): a schema as a byte-deterministic,
  closed-world type sheet for a language-model prompt.
- **`instance_json_schema`**: the flat JSON Schema of one extraction (vertices, edges, unmapped;
  enums from the schema), valid as an OpenAI strict, `json_object` or Ollama output format.
- **`iter_elements`** / **`ElementText`**: one retrieval text per vertex, edge and property, with
  synonyms, IRIs and units; versioned by `ELEMENT_TEXT_VERSION`.
- **`coerce_value`** (`graflo.architecture.schema.coerce`): a raw value coerced to its field's
  `FieldType`, stripping the declared unit; failures raise a typed `CoercionError`.
- **`subschema`** accepts an edge id as a seed and admits the edge with both endpoints.

### Changed

- **Breaking: an edge is keyed by its endpoints and relation**, plus only the properties its first
  `identities` entry names; its other properties are written, never matched on. An edge without
  `identities` no longer merges on all its declared properties, so parallel edges told apart by a
  property need `identities: [[source, target, <property>]]`. A PostgreSQL edge key over other
  columns is rebuilt at schema definition or on the first write.
- Value inference reads `YYYY-MM-DDTHH:MM` (no seconds) as `DATETIME`.

### Fixed

- **`DBWriter.write(..., resource_name=None)`** no longer adds edges between every blank vertex and
  every document of an adjoining type; a resource-less container (`migrate_graph` included) keeps
  exactly the edges it carries.
- **A Neo4j password given without a username** authenticates as `neo4j` instead of being dropped,
  which connected unauthenticated and was refused by the server.
- **Neo4j, Memgraph and FalkorDB edge writes** no longer fail when a record lacks a property its
  edge's identity names. As on PostgreSQL, absence is part of the key: the edge matches an existing
  one lacking the same properties.

## [1.16.5] - 2026-10-08

### Added

- **`RenameHints.from_ops`**: the renames an op list performs on a base, chained, as diff hints.
- **`merge_three_way` / `re_merge`** take `left_hints` and `right_hints`, so a rename one side made
  is seen as a rename on that side only.
- **`History.ops_between`**: the ops from an ancestor commit to a descendant along first parents.
- **`inverse_per_op`**: each op's inverse, aligned with the ops.

### Fixed

- **PostgreSQL introspection** marks a column unique only for a single-column `UNIQUE` constraint,
  as the SQLAlchemy provider does; a composite constraint marks none of its columns.

## [1.16.4] - 2026-10-07

### Added

- **`find`** on vertex steps (`find: maintenance`) and routers (`find: {Machine: maintenance}`):
  write onto the vertex a secondary identity finds, never creating one; with `lookup_only`, a
  reference by it.
- **`merge_manifests_with_report`**: the merged manifest and a `MergeReport` of owners, attached
  resources, pinned references, shared key spaces and unmet resource order.
- **`graflo merge --dry-run`** prints a routing table: each resource producing a merged class, its
  role and its key.
- **`DBWriter.stats`**: attached, unmatched and ambiguous records per class, logged after ingest.
- **Merge report types** `KeyOwner`, `PinnedReference`, `SharedKeySpace`, `OrderCycle` and
  `DemotedKey` are exported from `graflo.architecture.evolution`.

### Changed

- **Breaking:** **Merge** names each demoted member key by its side's origin: property
  `maintenance__asset_id`, lookup identity `maintenance`. `origins` on the op sets the origins
  (default: each schema's name); `local_key.tag` is optional and defaults to the origin. A property
  rename of a demoted key is refused.
- **Breaking:** **PostgreSQL** now requires version 15 or later. Every edge table carries a unique
  key over its endpoints and merge properties (`NULLS NOT DISTINCT`); an existing edge table gains
  it at schema definition or on its first ingest, which fails with a clear error if it holds
  duplicate edges.
- **Breaking:** **Merge** refuses two key spaces of one side whose demoted key is one
  property-branch field.
- **Breaking:** **`build_naming`, `resolve_naming`, `resolve_clusters`** no longer take `origins=`;
  the origins are always the op's (`merge_origins`).
- **Evolution ops** `graflo.architecture.evolution.ops` is a package split by what each op touches
  (`vertices`, `edges`, `identities`, `merge`, …); every name still imports from `ops`.
- **Merge** attaches resources that cannot compute a merged class's key (`find` by the demoted key)
  instead of dropping their records, and orders the union's resources owners first.
- **Merge preview** notes `attached`, `shared_key_space` and `attach_order` replace
  `reference_conversion`.
- **Merge preview** names demoted keys exactly as the merge does.
- **Merge** refusals of an invalid origin or key-space name say which rule the name breaks, and name
  only the affected merged classes.
- **Blank-identity vertices** mirror an identity value they already carry into `_key` (ArangoDB) or
  `id`, as hash-identity vertices do.
- **Merge** on a PostgreSQL target refuses a demoted-key property name longer than 63 bytes
  (`identifier`).
- **Merge recipes** record the resolved `origins` when the union names keys by origin.

### Fixed

- **Vertex writes** fuse records sharing an identity within a batch (later values win) before
  writing, so no backend loses or rejects a property.
- **PostgreSQL** vertex upserts leave columns a record lacks untouched, and skip, with a warning,
  records with an incomplete key instead of failing the batch.
- **PostgreSQL** edge writes honour `edges_on_duplicate: upsert` and no longer duplicate an edge
  without properties on re-ingest, including in edge tables an earlier version created.
- **Merge** keeps the declared order only among the resources in a resource-order cycle, not the
  whole union; owners constrain only attached resources of their own side. Under `router_scope:
  union` an open router counts only for the classes it names, so its own `find`/`lookup_only` steps
  are ordered after their writers.
- **`find`** steps attach records keyed by positional transform outputs, keep their properties
  beside a `lookup_only` step for the same class, name the resource in their errors, and no longer
  serialize ingestion when their class is excluded from the run.
- **`endpoints_on_ambiguous: error`**: an ambiguous attached record or edge endpoint now stops the
  batch's attach upserts and edge inserts for every class and edge, not just its own.
- **PostgreSQL** index names longer than 63 bytes are shortened with a digest instead of being
  truncated into collisions.

## [1.16.3] - 2026-10-07

### Added

- **`VertexEquivalence.derive`**: attributes each source derives, keyed on by name or by a composite
  branch such as `[machine_key, group_key]`, which fires only when every part is derived.

### Fixed

- **Merge** no longer makes a closed router refuse to load where the open one only skipped a
  router-level `from` target a pass-through class does not declare.
- **Merge** keys merged classes by member keys, not router paths through vocabulary joins
  (`reference_only`). Derivations that produce a class via routers in several roles are refused with
  a named repair.
- **Docker fixtures**: Postgres mounts its volume at `/var/lib/postgresql`, as 18+ images require;
  Fuseki's volume holds only `/fuseki/run`, so it starts on a fresh volume and picks up image
  upgrades. Neo4j has a healthcheck, and `start-all.sh` waits for health checks before returning.

## [1.16.2] - 2026-10-06

### Added

- **`vertex_router.vertex_types`**: caps which classes a router may emit; evolution keeps it aligned
  and closes routers when a merge would admit previously skipped values.

### Changed

- **Plotting** (`plot` extra): WebAssembly Graphviz (no pygraphviz); SVG→PDF→PNG with bundled fonts
  (Latin, Greek, Cyrillic). Alpine needs `libgcc`.
- **Merge and three-way merge previews**: record-style layout — `(key)` identity rows, findings on
  affected rows, boxed severity legend.
- **Merge** refuses lookup-only vs write class pairs instead of demoting writes to lookups.
- **Class removal** drops empty routers and edge steps whose roles have no producer.
- **Role `source_match` / `target_match`** limited to classes that role can hold.
- **Router merge** splits differing projections into separate closed routers (same `type_field` /
  `role`) instead of unioning maps or refusing.
- **Pipeline resolve**: routers are not implicit producers via `vertex_from_map`; only `type_map`
  and `vertex_types` declare production.

### Fixed

- **Class rename** updates shorthand router `vertex_from_map`.
- **Router table entry removal** no longer treats raw values as class names.
- **Derived-identity guards** allow open-router pass-through values as class names.
- **`merge_vertices` fusion** counts open-router pass-through targets.
- **`ensure_extracted_fields`** widens only routers that can produce the class.
- **RDF export** links shorthand routers and `vertex_from_map` classes to vertices.
- **Vertex property rename/remove** updates per-class `vertex_from_map` on shared routers.
- **`merge_vertices` / `canonicalize` / `remove_vertices`** propagate to edge-step `links`; steps
  with all links removed are dropped.

## [1.16.1] - 2026-10-04

### Added

- **`MergeManifestsOp.field_types`**: per-name property type overrides on vertices and edges;
  members are retyped before fold (merge, commit, preview).
- **`VertexEquivalence.digest_field` / `FunnelIdentityTarget.digest_field`**: property holding the
  funnel digest (default `id`).

### Changed

- **Breaking:** **Filter leaves** require `operator: __gt__` (etc.); legacy comparison keys are
  refused with repair text.
- **Breaking:** **`strict_references`** (default at ingest): undeclared edges and property mappings
  refused at load; undeclared relations in data skipped with warning; relation-less edges between
  the same endpoints declare every relation seen in data.
- **Funnel** refused when the identity field is also a branch field (vertex, funnel target,
  `VertexEquivalence`).
- **Merge property type clash** refused before fold, with members per type and applicable
  `field_types`.
- **`change_field_types` on an edge relation** retypes declaring edges; refuses properties none
  declare.

### Fixed

- **Merge preview `lookup_demotion`**: only branches derived by the member's own resources.
- **File-backend schema drift** uses full `schema.yaml` catalogue, not sampled introspection.
- **World-model assertion 6**: warns when no resource writes provenance; `not_applicable` when
  relation comes from data.
- **TigerGraph bulk load** stages data-read relations under the declaring relation-less edge.
- **Hash/funnel-keyed vertices** always key on digest; source `id` values are discarded at cast.

## [1.16.0] - 2026-10-04

### Added

- **`renames: {left, right}`** on `MergeManifestsOp` for types, relations, properties, and resources
  outside equivalences.
- **Funnel merge keys**: unmapped types without resource keys keep `side:Type`; property-only keys
  refuse unmappable types with `local_key` hint.
- **`MergeOutcome.kinds`**, **`build_naming`**, **`naming_table`**, **`suggest_merge_op`**;
  **`graflo merge`**: naming table on refusal, `--dry-run`, **`--suggest FILE`**.

### Changed

- **Breaking:** **Union naming**: one pass per manifest; equivalence groups include all canonically
  merged types; member keys may name any group type; **`into`** is not rewritten by canonical maps.
- **Breaking:** **`MergeManifestsOp`**: removed `allow_merges`, self-relation/fusion flags,
  `resource_renames`, and legacy aliases — use member lists, equivalence `allow`, canonical maps,
  and `renames.right.resources`; old recipes translate on read.
- **Breaking:** **`allow` / `name_conflict`** scoped per group; `union_right` unions identical names
  only.
- **Breaking:** **Merge naming** consolidated in **`MergeNamingError`** with typed findings; legacy
  helpers removed.

## [1.15.1] - 2026-10-01

### Added

- **`graflo rehash --base`** recomputes commit trees and ids; **`rehash_trees`** in Python;
  **`graflo verify`** points here when replay fails.

### Changed

- **Content hashes** (`CANON_VERSION` `graflo/canon@4`): re-run **`graflo rehash --base`** on
  histories recorded before this release (1.15.0 index default moved manifest hashes).

### Fixed

- Non-unique edge indexes no longer replace the unique identity index on an edge.
- **`graflo rehash`** preserves distinct ids per naming root.

## [1.15.0] - 2026-10-01

### Added

- **`GraphEngine.delete_vertices` / `delete_edges`** by identity (all backends except file).
- **Filters:** **`BoundParams`**, **`FilterExpression.matches`**, SQL **`extra_filters`** and
  **`datetime_range_filter`**, **`SelectSpec.effective_base_alias()`**.
- **Ingest:** optional **`data_source_registry`**, source **`acknowledge`** / **`close`**.
- **RDF/SQL inference:** **`SparqlConnector.same_as`**, **`typed_objects`**, **`entity_tables`**,
  skipped tables and reference edges on introspection.
- **Manifest/evolution:** **`replace_resources`**, **`ProjectManifestOp.partial_resources`**,
  **`checkout_parent`**; file-backend **`aggregate`**; **`export_graph_container`** and document
  presence helpers.
- Warning when the writer drops edges not declared in the schema; CI workflow for no-DB test suites.

### Changed

- **Breaking:** **`Index.unique`** defaults to `false` (identity indexes stay unique).
- **Breaking:** **NebulaGraph VIDs** are `<tag>::<identity values>` — re-write existing spaces.
- **Breaking:** **PostgreSQL composite edge endpoints** use `source__*` / `target__*` columns —
  migrate tables (single-field identities keep `source_id` / `target_id`).
- **Breaking:** **`KafkaDataSource`:** commit only after **`acknowledge(batch_index)`**; call
  **`close()`**.
- **Breaking:** **Stricter manifest validation** at load (filters, SQL/file connectors, edge steps,
  indexes, TigerGraph run mode, hash/funnel keys without identity).
- **Breaking:** **`strict_registry` (default):** runs fail when a connector cannot be built; SQL/API
  errors propagate instead of stopping the source quietly.
- **Breaking:** **`<PREFIX>SCHEMA_NAME` only** — unprefixed `SCHEMA` / `SCHEMA_NAME` are ignored.
- **Breaking:** **`graflo ingest`:** `--source-path` removed; **`build_revert_commit`** takes
  **`before=`**.
- **File backend:** concurrent writers with locked **`INDEX.json`**; **`.tsv`** default tab
  separator.
- **Inference and casting:** SQL FK → edges with skip logging; RDF roles and class rules; default
  single relation on edge steps; vertex weights on all edges from the step; role-based edge casting
  in-process; resource removal drops orphan connectors.
- **Merge/evolution:** three-way merge conflicts on pipeline field usage; **`graflo log`** labels
  **`merge3`** vs **`merge`**; **`MigrationRecord.operations`**.
- **Backends:** batch **`fetch_present_documents`** / **`insert_return_batch`** on Neo4j, Memgraph,
  FalkorDB; traversal endpoint field names; API connector retries **`429`**.
- **`plot` extra:** `pygraphviz>=2.0,<3`; docs built with **ProperDocs** and module-titled API
  pages.

### Fixed

- **Filters and SQL:** parenthesised **`OR`**, correct **`IN`** rendering, join alias qualification,
  date-range and **`max_items`** on queries, CSV quoting/separators, **`Resource.encoding`**, safe
  operator and literal rendering.
- **Backend queries:** ArangoDB edge filters, Nebula VID escaping, documents with a **`kind`**
  field, Neo4j URI default port, empty API **`Authorization`** header.
- **Ingest and Kafka:** startup and flavor with **`--data-source-config-path`**; at-least-once Kafka
  commits after write.
- **Casting and RDF:** vertex weights and threaded edge registration; multi-valued RDF properties,
  blank-node keys, **`target_flavor_hint`** file reads, Memgraph edge indexes, PostgreSQL composite
  endpoints.
- **Evolution CLI:** **`graflo revert`**, **`diff_manifests`** resource/identity ordering, edge
  removal coverage, clearer invalid step errors; docs edit links and CI test selection.

### Security

- Filter values bind as parameters on ArangoDB, Neo4j, Memgraph, FalkorDB, and PostgreSQL; Nebula
  and TigerGraph use literals and refuse unsafe values.

## [1.14.1] - 2026-09-30

### Added

- **`vertex_router` `lookup_only` and `type_map_only`.** `lookup_only` is `true` for every class the
  router emits, or a list of classes. `type_map_only` skips a value the `type_map` does not name
  instead of routing it as a class of that name.
- **`source_match` / `target_match` per endpoint class.** `{Class: selector}` selects the field an
  endpoint a router role fills matches on; classes not named match on their primary identity.
- **`MergeManifestsOp.router_scope`** (`side` | `union`). `side` closes each side's routers over
  that side's classes after merge; `union` leaves them open.
- **`DerivationSpec.when` and `LocalKeySource.when`.** An explicit `{field, in}` guard on a
  derivation, replacing the guard merge used to derive from the resource's router. Not allowed on a
  source keyed by member.
- **`VertexEquivalence.derive_at`.** The per-resource pipeline level at which a merged class's
  derivations run when a resource produces the class at more than one level.
- **Preview note `lookup_demotion`.** Emitted for each member key demoted beside a funnel whose
  branches that member's records can complete in more than one way — the key no longer deduplicates
  them.
- **Docs:** a glossary, a guide to database connections, a guide to evolving a manifest, and a page
  on merging manifests.

### Changed

- **Examples are renumbered into a learning path** and named after what they teach. Each opens with
  the question it answers, and its docs page is generated from its `README.md` at build time
  (`docs/_build/gen_examples.py`), under `examples/<slug>/` instead of `examples/example-<N>/`.

  | New | Old | New | Old |
  | --- | --- | --- | --- |
  | `01-csv-two-resources` | 1 | `13-tigergraph-bulk-s3` | 10 |
  | `02-json-self-edges` | 2 | `14-file-backend-export` | 13 |
  | `03-csv-relation-field` | 3 | `15-identity-inference` | 15 |
  | `04-json-relation-from-key` | 4 | `16-secondary-identities` | 16 |
  | `05-vertex-filters-and-weights` | 8 | `17-identity-funnel` | 17 |
  | `06-vertex-roles-edge-links` | 12 | `18-cross-resource-identity` | 18 |
  | `07-vertex-router-type-map` | 7 | `19-edge-inverses` | 23 |
  | `08-vertex-router-flat-rows` | 11 | `20-manifest-union` | 19 |
  | `09-infer-from-postgres` | 5 | `21-router-union-alignment` | 21 |
  | `10-infer-from-rdf` | 6 | `22-version-control` | 20 |
  | `11-connection-proxy` | 9 | `23-state-core-lift` | 22 |
  | `12-api-env-config` | 14 | | |
- Examples 01-11 write to ArangoDB, so the basic examples need one database; 12 and 14-23 need none.
  Example input data lives under each example's `data/`.
- The descriptions `graflo lift` writes for derived state and observation types name the subject
  without an article: "Mutable facts about `Machine`, ..." and "A measurement of `Machine` at a
  time."
- **Docs:** the quick start is one walkthrough; the manifest evolution page is split into evolution,
  merging, and a guide; code snippets import configs from `graflo.connections`.
- **The merged key is declared once, as `identity` on the `VertexEquivalence`: ordered funnel
  branches.** A branch is a property the members carry (`serial_number`, or a composite `[plant,
  tag]`), a derived branch `{name, sources}` each resource computes from its own columns, or
  `{local_key: {...}}`, always last. One property branch is a natural key; any other list is a
  funnel. This replaces `identity_alignments`, `SideIdentity`, an `IdentityFunnel` on the
  equivalence, and `PropertyEquivalence(identity=True)`, which declared the same key four ways and
  let a declared `identity` be silently overwritten by an alignment.

  ```yaml
  vertex_equivalences:
  -   left: Asset
      right: Device
      identity:
      -   name: match_key
          sources: {assets: {input: [serial_number]}, devices: {input: [serial]}}
      -   local_key:
              assets: {field: asset_id, tag: maintenance}
              devices: {field: device_id, tag: sensors}
  ```

  - **`identity: [a, b]` now means two branches**, one key per member; a composite natural key is
    `[[a, b]]`. The lowering is `identity_to_ops(IdentityPlan(...))` and `validate_identity`, in
    place of `alignment_to_ops` and `validate_alignment`.
- **`DerivationSpec.foo` defaults to `normalized_key`.** One input instead of `gated_normalized_key`
  (a gate and a value), so `{input: [serial]}` needs no `foo`.
- **A merge commit whose recorded declaration no longer loads raises `CommitError`**, naming the
  cause, not a raw validation error.
- **Merge turns a branch-incomplete upsert resource into a reference.** A resource that upserts a
  merged class but can fill none of its branches becomes a lookup on the member's demoted key with
  pinned edges, a warning, and a `reference_conversion` preview note that those records are no
  longer written. A resource whose members carry a property branch keeps upserting. It was refused,
  and still is when no member key was demoted (`retire: keep`). Called directly, `validate_identity`
  refuses all such resources in one error.
- **The cast logs dropped documents.** Vertex and edge records dropped for want of an identity value
  are logged.
- **Merge closes each side's routers over that side's classes** when `router_scope` is `side`:
  renamed classes keep their `{old: new}` entries, the rest are listed as themselves, and
  `type_map_only` is set. A value naming only the other side's class is skipped, as before the
  merge, where it used to write that class.

### Removed

- **`identity_alignments` and related merge types.** `MergeManifestsOp.identity_alignments`,
  `IdentityAlignment`, `AlignmentAttribute`, `AlignmentRow`, `LocalKeySpec`, `SideIdentity`,
  `side_identity_to_funnel`, and `PropertyEquivalence.identity` — declare the key as `identity` on
  the `VertexEquivalence`. Secondary identities are no longer named on the declaration: each
  member's own key is demoted as `by_<fields>`; add others with `add_secondary_identities`. An
  identity for a class no equivalence declares is `replace_identity` plus `add_resource_transforms`,
  not a merge declaration.
- **`SharedDerivation` and the list form of `sources`.** Scratch fields plus `coalesce_fields` — key
  the sources by member instead.
- **`LocalKeySource.gate` / `gate_prefix` and `graflo.util.transform.gated_tagged_key`.** Use
  `when`.

### Fixed

- **Edge steps from a router role or data relation ignored endpoint selectors** and lost their edges
  at cast time (`source_match` / `target_match`).
- **The derived-attribute collision check compares names with the members' own keys**, so a member's
  own key no longer slips past it.
- **The warning for a member with no member-keyed derivation** covers missed members a pass-through
  router produces.
- **A merged class keyed on a funnel is refused when a member declares a property `id`, the funnel's
  own key** (`identity collision`): those records kept their `id` and bypassed the funnel.
- **A funnel branch no member declares is refused** (`identity coverage`); it could never fire.
- **An `IdentityPlan` built directly checks its branches as an equivalence does:** a `local_key`
  ahead of another branch, which would shadow it, is refused.

## [1.14.0] - 2026-09-28

### Added

- **Contributor License Agreement.** Outside contributors accept `CLA.md` once, by commenting on a
  pull request. A `cla` status check (`.github/workflows/cla.yml`) tracks acceptances; people with
  write access and bots are exempt. The contributing guide and a pull request template explain it.
- `graflo.util.transform.normalized_key`: ungated counterpart of `gated_normalized_key`, whose
  `prefix` now defaults to `""`.
- Example 19: a class renamed by the canonical map alone, a `lookup_only` reference resource, and
  `--flag-identity-demo` / `--uncovered-producer-demo`.

### Changed

- Re-keying a merged class (declared `identity`, identity flags, or an identity alignment) demotes
  each member's own key to a secondary identity, against the final identity; `retire: keep` opts
  out. Alignments previously demoted nothing.
- Edge steps of `lookup_only` resources referencing a re-keyed member now match on its demoted key.
- **Sanitizing records physical names; it no longer renames the logical model.** A name a database
  cannot store (reserved word, invalid character, forbidden prefix) is a physical fact, so
  `SanitizeOp` / `Sanitizer` now write it to `DatabaseProfile` only: vertex storage names and
  relation names as before, plus the new `vertex_property_names` and `edge_specs[].property_names`.
  The core schema and the ingestion model are left untouched — no more `_attr` property renames,
  injected `from:` maps or rewritten `transform.rename`s. Documents stay keyed by logical names;
  `DBWriter` translates them to stored names at every backend call and translates back what it
  reads, and DDL is generated from the schema with the stored names folded in
  (`graflo.architecture.evolution.sanitize.physical_schema`). Manifests sanitized by earlier
  versions keep working: their logical names are already storable.
- **TigerGraph identity normalization is gone.** Sanitizing no longer renames vertex identity fields
  so that every vertex on a relation shares one identity tuple. Edge DDL names no identity field and
  the writer passes each edge's own endpoint keys, so nothing depended on it; and for identities of
  different lengths it added untyped fields no document fills.
- **Stored names are filled in at write time.** `define_schema`, ingestion, migration and live drift
  checks complete the profile with any stored name it lacks (`with_physical_names`), so a manifest
  with a reserved property name deploys to TigerGraph without being sanitized first. Names already
  in the profile win; sanitize to record them.
- **Sanitized names never collide.** A sanitized name that lands on a declared one gets a `_N`
  suffix (`user-id` next to a declared `user__id` is stored as `user__id_1`), two vertex types or
  two relations can no longer be stored under one name, and edge properties are sanitized too. Edges
  sharing a stored relation share stored attribute names.
- **`SanitizeOp` touches only the profile slot in three-way merges**, instead of conflicting with
  every other change.
- **TigerGraph edge types declare the union of their edges' attributes.** Edges stored as one type
  used to be declared with the first edge's attributes only. Edges that would give one type two
  discriminators (different edge identities) are now refused at define time.
- `Sanitizer` takes an optional `reserved_words` override and sets `db_profile.db_flavor` to its
  target; `Sanitizer.build_ops` no longer takes `reserved_words`.
- **Schema-aware reads speak logical names.** `Connection.graph_neighbors` and `Connection.traverse`
  translate the anchor key and edge filters to stored names and translate the vertex documents and
  edge rows they return back to logical ones — also for an edge read through its declared inverse —
  and use the storage names the target was deployed with. **Backends now override
  `_graph_neighbors`**, not `graph_neighbors`: the public method is the translating wrapper, and the
  hook sees stored names only. `traverse` resolves the stored view once for all seeds. `fetch_docs`,
  `fetch_edges` and `fetch_all_*` stay storage-addressed.
- **Renaming a vertex property keeps the edge attributes copied from it.** A `vertex_weights` entry
  of `fields` writes an edge attribute named after the vertex field; renaming the field used to
  rename that attribute too, while the edge's declared properties kept the old name. The entry now
  moves to `map` as `{new_field: old_attribute}`. For the same reason
  `apply_field_rename_to_db_profile` no longer applies vertex renames to edge-spec indexes (and
  drops its `edge_vertex_lookup` parameter); edge attributes are renamed by
  `rename_edge_properties`.
- **Physical naming is cheap on the hot paths.** `with_physical_names` copies the profile only and
  shares the core schema, returns the schema itself for a flavor with no naming rules, indexes edge
  specs once instead of scanning them per edge, and sanitizes each distinct name once. Reserved
  words are read from disk once per flavor. Documents are re-keyed by moving only the renamed keys.

### Fixed

- PostgreSQL engines work under SQLAlchemy 2.1, which maps a bare `postgresql://` to `psycopg` (v3)
  rather than the `psycopg2` graflo ships. `PostgresConfig.to_sqlalchemy_connection_string()` now
  returns `postgresql+psycopg2://…`, and `SQLDataSource` pins that driver for a bare `postgresql://`
  connection string; an explicitly named driver is left alone.
- Merge refuses a merged key some member cannot complete (`MergeIdentityError`, check `identity
  coverage`) instead of dropping that member's records. Example 19's `boundary_op.yaml` had this
  defect.
- `PropertyEquivalence(identity=True)` over members with different keys re-keys on the flagged
  fields instead of appending them to the union of the keys.
- Identity alignment: a resource reading its own column is no longer refused when the other side
  renames a field to the same name; a resource that upserts the class without deriving its key, a
  derivation whose function cannot take its inputs, and two alignments for one class are refused.
- Edge-step rewrites (`pin_to_retired`, retargeting, selector collection, edge properties) now
  handle flat `{source, target}` steps.
- **`migrate_graph` writes its data.** `DBWriter.write` looked up a resource even when the container
  came from no resource, and the migration path writes through an empty ingestion model, so every
  migration failed with "Empty resource container" after defining the target.
- **Migrated data lands on the target's stored attributes.** The target schema was sanitized while
  the exported documents kept the source's keys, so a renamed property was never written and a
  renamed identity could not be read off the documents.
- **Extra-weight enrichment reads `Weight.fields` and `Weight.map`.** It asked for a `properties`
  attribute `Weight` does not have, and raised whenever it fetched; it now projects a weight exactly
  as the pipeline's edge render does.
- `rename_vertex_properties` now rewrites the fields a vertex's `filters` compare on.
- TigerGraph edge DDL no longer appends discriminator attributes to the caller's `Edge`.
- **A bindings source can be sampled through its connections.** `GraphEngine.sample_resources`
  passed no connection when sampling a `Bindings` block, so every `TableConnector` was skipped with
  a log line and only file connectors were sampled — a bindings source made of tables failed with
  "No resources could be sampled". `sample_resources` and `ResourceSampler.sample_bindings` now take
  a `connection_provider`, and each table connector samples through the connection that provider
  resolves for it, the way ingestion does. When nothing can be sampled, the error names each skipped
  resource and why.

## [1.13.5] - 2026-09-22

### Added

- **Evolution law tests** (`test/test_evolution_laws.py`). Manifests and ops are generated from a
  closed vocabulary; per op kind the suite checks that an applied op leaves a loadable manifest, an
  offered inverse restores the pre-state by content hash, a sequence inverts in reverse, and a diff
  replays to its target. Laws not yet satisfied are strict expected failures that name the
  mechanism. `hypothesis` joins the `dev` extra.

### Changed

- **Unknown names in a change set are refused.** `remove_vertex_properties`,
  `remove_edge_properties` and `rename_edge_properties` used to skip a property the type never had,
  and the two edge ops an unknown relation; `rename_vertex_properties` skipped an unknown source.
  All now raise, as `remove_vertices` and `remove_edges` already did for unknown names. A change set
  relying on the skip needs the stale entry removed.
- **A property rename onto a taken name is refused** (`rename_vertex_properties`,
  `rename_edge_properties`). It folded two properties into one — silently turning a key `[a, b]`
  into `[b]` — and no rename back restores them. A fold the map spells out (`{a: c, b: c}`, or `{a:
  b, b: b}` onto an existing `b`) is still applied.
- **`merge_three_way` raises `MergeError`** when a side changed something no operation expresses
  (one sibling edge gaining a property, an edited pipeline). The merge is assembled from each side's
  ops, so such a change was dropped from a result reported as clean, with a warning as the only
  trace. Both diffs are now verified by replay before they are reconciled.
- **`bump_semver_minor` no longer rewrites a non-semver string to `0.1.0`.** A version that is not
  `MAJOR.MINOR.PATCH` is left as written, which used to move it backwards; a leading `v` is accepted
  and kept (`v2.0.0` → `v2.1.0`).
- **Requires `suthing>=0.6.1,<0.7`.** Canonical-JSON hashes (commit ids, root ids, merge-recipe
  addresses, connector ids, schema hashes), filename/URI slugs and resolve-lookup chunking now use
  `suthing.stable_hash`, `suthing.slugify` and `suthing.batched`; outputs are byte-identical, so
  stored ids stay valid.

### Removed

- **`graflo.db.resolve.chunked`**, in favour of `suthing.batched`.

### Fixed

- **Three-way merge did not see what an op depends on.** Slots recorded writes only: `add_edges`
  does not write its endpoint vertices, so a `remove_vertices` on the other side — which cascades
  over that vertex's edges — was not a conflict. With the removal on the right the merge was clean
  and the added edge was gone; with it on the left the merged ops did not apply. Ops now carry a
  read set (`op_reads`): edge ops read their endpoints, ops addressed by relation read what that
  relation connects in the base, identity and index ops read the fields they key on. A read
  conflicts with a write at or above it, never beneath — an edge onto `company` still merges with a
  new field on `company` — and an op both sides made is agreement, not a dependency. The dependent
  op is held back and reported with the conflict. `ops_independent(a, b, base)` is the shared test,
  and the laws for commutation, side symmetry and "a clean merge loses neither side" now hold.
- **`manage_dbs` and `plot_manifest` broke with suthing 0.6.** Both loaded their config with
  `FileHandle.load(fpath=...)`, a keyword suthing 0.6 removed; they now pass the path positionally.
  `manage_dbs` also read `Timer.mins` / `Timer.secs`, which suthing 0.6 dropped; it now logs
  `Timer.elapsed_str`.
- **`import graflo` failed with suthing 0.6.** `graflo.onto` imports `strenum`, which was only
  installed as a dependency of `suthing`; suthing 0.6 dropped it. `strenum` is now a declared
  dependency.
- **`diff_manifests` removed a whole relation to drop one edge.** A removed edge was expressed as
  `remove_edges` by relation name, which drops every edge on that relation — including edges the
  target still declares and, because removals run last, an edge the same diff had just added.
  Three-way merge inherited the loss. Edges are now removed by triple, and by name only when the
  target keeps no edge on the relation. Relation-less edges that disappeared were never removed;
  they are now.
- **`invert_op` offered inverses that did not restore the manifest.** The candidate is now replayed
  and withheld unless it lands back on the pre-state by content hash — closing: `remove_vertices`
  whose cascade dropped incident edges (the inverse only re-added the vertex);
  `remove_vertex_properties` / `remove_edge_properties` on a missing field (the inverse added it);
  `remove_edge_properties` when sibling edges disagreed; and a property rename onto a name already
  taken.
- **Removed properties came back untyped.** Inverses of `remove_vertex_properties` and
  `remove_edge_properties` re-added bare names; they now restore declared fields with type,
  description, and grounding.

## [1.13.4] - 2026-09-21

### Added

- **Example 23, *Edge inverses: audit, repair, realize*.** Assemble two sources, audit declared
  pairs, repair omissions as ops, and preview writes without a database.
- **RDF schema inference** carries `owl:inverseOf` into `edge_config.inverses` and
  `owl:SymmetricProperty` (or a self-`owl:inverseOf`) into `edge_config.symmetric` with `directed:
  false`. Only relations that label an inferred edge are kept; statements the inverse table cannot
  hold are logged and dropped.
- **TigerGraph introspection** recovers `WITH REVERSE_EDGE` as `db_profile.native_inverses` instead
  of a second logical edge. The type listed first is taken as the forward type.
- **Inverse planners:** `plan_realize_inverses`, `plan_repair_inverses`, `plan_switch_realization`,
  `plan_withdraw_realization`, `plan_declare_symmetric`. Each returns an `InversePlan` (ops, skipped
  relations, audit before/after) and applies nothing. `realize` takes `native`, `materialized`, or
  `auto`.
- **`graflo inverses audit | realize | repair | switch | withdraw`.** Shell for the audit and
  planners (`-o`, `--emit-ops`, `--dry-run`). Exit 1 if conflicts remain, 2 if the file is not a
  manifest.
- **`set_inverse_emission`.** Set or clear `emit_inverse` on edge steps by `{resource: [{at, step,
  link}]}`. Refused on a step that names exactly one unpaired, symmetric, or undeclared-inverse
  relation.
- **`project_manifest.keep_inverse_edges`.** With `keep_edges`, also keeps the declared mirror of
  each kept edge. Off by default.
- **`audit_inverses(manifest)`.** How a manifest realizes declared inverses (schema, profile,
  pipelines). Findings split repairable vs conflict. `InverseReport.introduced_since` /
  `to_lines()`. `manifest_for_audit` builds a manifest that fails `finish_init` so it can still be
  audited.
- **`graflo check --profile inverses`.** The audit as a conformance profile: contradictions fail,
  omissions warn.
- **`graflo.architecture.contract.ingestion.steps.ref`.** `iter_edge_steps` yields `EdgeStepRef`
  (`at` / `step` / `link`); `with_emit_inverse` flips the flag without rewriting the step's
  spelling.
- **`emit_inverse` on an edge step (or one `links` entry).** Writes the declared materialized
  inverse from the same row, after the relation is resolved — including `relation_field`,
  `relation_map`, and `relation_from_key`. Defaults off; does not change the hash of a manifest that
  does not set it.
- **Declared inverses are queryable.** `graph_neighbors(edge_types=[...])` resolves names through
  `resolve_relation`: a stored name selects stored edges; a name that is only a declared inverse is
  read from the target. Results report the asked-for name and endpoint order.
- **Edge cards and relation vocabulary** carry the inverse table. `build_edge_card(edge,
  schema=...)` adds `inverse`, `inverse_state`, `symmetric`; `SchemaGraph.relation_vocabulary()`
  lists declared inverse names beside stored ones.
- **`graflo.architecture.schema.inverse_realization`.** Typed findings: `pair_realizations`,
  `edge_inverse_findings`, `schema_inverse_findings` (`repairable` / `conflict` / `note`). Works on
  a schema that has not been through `finish_init`. `EdgeConfig.inverse_advisories()` renders them.
- **`native_inverse_violations(...)`.** Pre-check for native-inverse eligibility without changing
  the profile. Same rules as `DatabaseProfile.validate_native_inverses`.
- **`set_vertex_descriptions`.** Change or clear `{vertex: text | null}` on an existing vertex type.
  `diff_manifests` emits it when descriptions differ.
- **`add_resources.transforms`.** Register named transforms the added resources call (`call.use`);
  same-named transforms combine as in `add_resource_transforms`. `diff_manifests` fills the field.
- **Merge commits record left-side renames** as the first steps of the commit. `graflo merge -m`
  passes the right side; `left_relabel_ops` returns the rename steps; `build_multi_parent_commit`
  accepts `lead_ops`.
- **`GraphEngine.diff_live_schema(conn_conf, schema)`.** Live vs declared vertex types, edge types,
  and property names (`graflo.migrate.compare_live_schema` → `LiveSchemaDrift`). Types, identities,
  and indexes are not compared.
- **PostgreSQL table and column comments** reach samples and profiles: table comment as
  `ResourceSample.description`, column comments as `field_descriptions` /
  `FieldProfile.description`. `RawTableInfo.description` holds the table comment.
- **`canonical_actor_step` and `ResourceConfig.canonical_field_payload`.** Write a pipeline step in
  one standard form so equivalent spellings hash and compare equal.

### Changed

- **Content hashes (`CANON_VERSION` is now `graflo/canon@3`).** Pipeline steps are canonicalized
  before hashing (`{vertex: v}` vs `{vertex: v, type: vertex}`, `from`/`to` vs `source`/`target`,
  wrapped vs flat `edge`). List order inside a step still matters. Commits recorded under `canon@2`
  have outdated hashes; regenerate them.
- **`add_inverse_edges` sets `emit_inverse` instead of appending reversed steps.** A resource that
  already writes the inverse is left alone. Earlier generated steps keep working; a stored revision
  containing this op replays to a different manifest — regenerate it.
- **`remove_edges` / `project_manifest` clear `emit_inverse`** on steps that mirrored into a removed
  inverse. `retract_edge_inverses` is refused while a step naming exactly one edge of the pair still
  sets the flag.
- **Refused edge steps name the rule** (`Invalid edge step:` …) instead of a generic *Invalid actor
  step configuration*.
- **Edges of one relation must agree on `directed`.** Mixed directed / undirected no longer loads.
  **Migration:** give every edge of such a relation the same `directed` value.
- **Direction helpers moved to `graflo.architecture.schema.edge_direction`**
  (`ReverseTraversalCost`, `reverse_traversal_cost`, `supports_native_undirected`,
  `default_direction_for_edge`). PostgreSQL reverse reads are recorded as free (target-column index
  already exists).
- DOI badge cites the all-versions Zenodo DOI `10.5281/zenodo.15446131`.

### Fixed

- **SQL junction-table edges could come out backwards.** Foreign keys are now read in
  column-declaration order (`foreign_keys_in_column_order`).
- **`diff_manifests` can re-derive a revision that used `add_inverse_edges`.** It emits
  `set_inverse_emission` (clear first, set last).
- **Undo of `add_inverse_edges` left generated steps writing undeclared relations.** Undo now clears
  the flags that fed the removed edges.
- **`graph_neighbors` on TigerGraph** dropped undirected edges and ignored native inverses; both now
  travel with every `fetch_edges` request. A direction the backend cannot follow is raised, not
  swallowed.
- **`graph_neighbors` followed a two-type edge from the wrong end.** `OUT` leaves the anchor, `IN`
  arrives at it; `ANY` from one end of a two-type edge narrows to the orientation that can exist.
- **TigerGraph reverse reads swapped endpoints.** Inbound rows are restated in the declared edge's
  orientation.
- **Cypher `graph_neighbors` followed undirected edges one way.** Direction is now decided per edge;
  mixed-direction walks go hop by hop.
- **A merge that renamed or folded a class can be saved as a merge commit.** Renames are recorded
  first; equivalent pipeline spellings no longer look like edits; `add_resources` /
  `add_resource_transforms` cover new transforms; secondary-identity indexes are left alone.
- **`diff_manifests` applies rename hints before comparing**, so a hinted rename no longer shows
  rewritten pipelines as extra edits.
- **`rename_vertices` renames flat edge steps** (`{from, to, relation}`) that previously kept
  writing the old vertex name.
- **Multi-hop `graph_neighbors` crosses relation types** on Neo4j, FalkorDB, and ArangoDB when
  `hops` > 1.
- **`graph_neighbors` on Memgraph** works for vertices whose identity is not called `id`.
- **A neighbourhood no longer lists its own starting vertex** when a walk returns along a cycle.
- **PostgreSQL table samples are stable.** Ordered by primary key, or by the whole row when there is
  none.

### Security

- **Graph queries no longer interpolate request values into query text.** `graph_neighbors` anchors
  (Neo4j, Memgraph, FalkorDB, ArangoDB) and `fetch_edges` ids (Neo4j, FalkorDB) are query
  parameters. A `{field: value}` key must name a declared vertex property.

## [1.13.3] - 2026-09-16

### Added

- **Namespace resolution: `Schema.effective_namespace(db_flavor)`** and
  `graflo.architecture.schema.namespace` (`resolve_namespace`, `sanitize_namespace`,
  `validate_namespace`). `metadata.name` is a label, not an identifier; the database / graph / space
  a schema deploys into is now resolved in one place: an explicit override, then
  `db_profile.target_namespace` (validated against the flavor and refused with a suggested spelling,
  never rewritten), then `metadata.name` projected onto the flavor's identifier rules. Only what the
  flavor rejects is rewritten (`maintenance+sensors` → `maintenance_sensors`, `maintenance-sensors`
  on Neo4j), the projection is idempotent, and over-long names keep a stable hash suffix. The
  derived name is not stored on the profile, so renaming a schema still does not move its content
  hash.
- **`MergeManifestsOp.name` and `MergeManifestsOp.target_namespace`.** Name the merged manifest
  instead of accepting the `left+right` fold, and choose its namespace; an op namespace supersedes
  both sides' declarations (resolving a conflict between them) and is validated against the merged
  flavor at merge time.
- **`resolve_secrets_from_env` and `proxy_env_prefix`** in `graflo.connections.provider`. A registry
  stores source connections without secrets, and until now only the in-process
  `register_api_config_from_env` path could supply them. The new helper fills a stored config's
  missing credentials from `{PREFIX}USERNAME` / `{PREFIX}PASSWORD` (database and SPARQL sources) and
  `{PREFIX}TOKEN` (REST API sources), where the prefix is derived from the `conn_proxy` label
  (`sensor_feed` → `SENSOR_FEED_`). A stored value always wins over the environment.
- **Declared edge inverses: `edge_config.inverses` and `edge_config.symmetric`.** `inverses` is a
  list of unordered `{relation, inverse}` pairs of two distinct relation names reading one fact from
  its two endpoints; `symmetric` lists relations that are their own inverse. Both are logical only
  and create nothing. Together they define the inverse of each relation, and the one rule checked
  when the schema loads is that no relation has two: a pair restated in either order is kept once
  (stored with its names sorted, so orientation does not move the content hash), while a chain
  (`a-b` with `b-c`), a relation both paired and symmetric, or a pair of one name (declare it
  symmetric) is refused. A declaration must name a declared edge (unless a relation-less template
  edge admits ingest-time relations); a paired relation cannot name an undirected edge, and a
  symmetric relation must name only undirected ones -- undirected is its realization. The
  declarations survive every op that rebuilds the edge config (renames follow them, merges refuse to
  collapse a pair onto one name or give a relation two inverses, removals prune what names nothing),
  union across `merge_manifests` (a conflict is refused), round-trip through RDF, and are sorted in
  the canonical form.
- **Native inverses: `db_profile.native_inverses`.** The TigerGraph realization of a declared pair,
  keyed by relation because TigerGraph sets `WITH REVERSE_EDGE` on the edge type, which spans every
  `(source, target)` pair of the relation; the reverse type is named by the declaration. The schema
  refuses a native inverse without a declared pair, for a symmetric relation, next to explicit edges
  named by the inverse (one fact stored twice, and one type name taken twice), on both sides of one
  pair, on a non-TigerGraph profile, when the inverse name shadows a vertex type, and when
  `relation_name` overrides split the relation across several edge types. The DDL builder emits one
  statement per edge type and re-checks the name against physical type names.
- **Ops `declare_edge_inverses` / `retract_edge_inverses` / `set_native_inverses`.**
  `declare_edge_inverses` takes `inverses: {R: R_inv}` (either order, both orders accepted) and
  `symmetric: [R, ...]`; `retract_edge_inverses` withdraws a pair by either side or a symmetric
  declaration by name; `set_native_inverses` takes `relations: [R, ...]` and `enabled`. Retracting a
  natively realized pair is refused. All three are schema-only, have exact inverses and their own
  merge slots (`relation/<r>/inverse`, `relation/<r>/native_inverse`), and `diff_manifests` emits
  them instead of a wholesale `set_db_profile` -- withdrawals before `set_edge_directed` and edge
  removals, declarations after the edges they name exist.
- **`EdgeConfig.inverse_advisories()`.** Non-fatal findings about explicit realizations of declared
  pairs: an inverse edge whose properties or identity keys drifted from its forward edge, a relation
  realized for some endpoint pairs but not others, and a pair read from the same side.
  `apply_evolution` logs the findings its ops introduce.
- **`EdgeActorConfig.relation_map_only`.** When set, a raw `relation_field` value missing from
  `relation_map` emits no edge. By default it still passes through as the relation name.
- Meta-ontology **1.7.0** (additive): `gf:EdgeInverse`, `gf:hasInverse`, `gf:inverseRelation`,
  `gf:symmetricRelation`, `gf:nativeInverseRelation`, mirrored in `graflo-context.jsonld` and
  `rdf/namespace.py`; docs viz regenerated.

### Changed

- **`add_inverse_edges` realizes declared inverses; it no longer takes a map.** `inverses: {R:
  R_inv}` (and its `relations` alias) is replaced by `relations: [R, ...]`, naming declared
  relations on either side of a pair. Omitted, it realizes every declared pair both ways, skipping
  relations whose inverse is native. The op never declares: an undeclared relation is refused
  (declare it with `declare_edge_inverses` first), as is a symmetric relation (its edges are
  undirected) and a named relation whose inverse is native, and the inverse op always removes
  exactly the edges it created.
- **`edge_specs[*].reverse_edge` is removed**, replaced by listing the relation in
  `db_profile.native_inverses` plus a declared pair in `edge_config.inverses`. A manifest that still
  carries `reverse_edge` fails validation (`extra="forbid"`).
- TigerGraph read path: `fetch_edges(..., reverse_edge_type=...)` is `native_inverse_type=...`, and
  `assert_direction_supported(..., has_reverse_edge=...)` is `has_native_inverse=...`. The internal
  `_get_edge_add_statement` / `_get_edge_group_create_statement` take the resolved `native_inverse`
  name instead of reading it from the profile.

### Fixed

- **Every backend honours `db_profile.target_namespace`.** The Arango, Neo4j, FalkorDB, Nebula,
  TigerGraph and Memgraph connections fell back to `schema.metadata.name` directly, so the profile's
  namespace applied only when going through `GraphEngine`, and a merged name such as `a+b` reached
  `CREATE DATABASE` / `CREATE GRAPH` verbatim. They now resolve through
  `Schema.effective_namespace`, and Neo4j quotes the name in `CREATE DATABASE`. **Behaviour
  change:** a schema whose name the backend rejects (e.g. `academic_kg` on Neo4j, `kg-v1` on
  TigerGraph) deploys into the sanitized namespace; pin `db_profile.target_namespace` to keep a
  specific one.
- **Merged names no longer grow on every re-merge.** The `left+right` fold is flat and deduplicated,
  so merging a source back into its union keeps `a+b` instead of producing `a+b+a`.
- **A merged schema is no longer versioned below its inputs.** The version bump starts from the
  higher of the two sides' `MAJOR.MINOR.PATCH` rather than always from the left.
- **Plot filenames** use a filename-safe slug of the schema name.
- **An API connector's declared `page_size` is no longer overridden by the default batch size.**
  Registering an `APIConnector` with `pagination` passed `IngestionParams.batch_size` as the page
  size unconditionally, so an authored `page_size: 100` became the default `10000`; an endpoint that
  caps its limit rejected every request and the resource yielded nothing but a logged failure. The
  declared page size now stands unless `batch_size` is set explicitly.
- **`add_inverse_edges` wrote edges the schema did not declare.** When the forward edge had a
  TigerGraph reverse edge, or was undirected, the schema inverse was skipped but a reversed
  ingestion step was still appended, and (with `strict_edge_types` off by default) it registered the
  undeclared type at runtime. Ingestion is now derived only from the inverse edges the op actually
  creates.
- **`add_inverse_edges` duplicated an explicit inverse step.** Deduplication compared step dicts, so
  an existing `{source, target}` step and a generated `{from, to}` step for the same triple both
  ran. Steps are now compared by the triple they write, and an inverse edge that already existed
  keeps its own ingestion untouched.
- **A partially inverted `relation_map` wrote reversed forward relations.** The inverse step kept
  `relation_field` with only the mapped entries, and unmapped raw values passed through as relation
  names with swapped endpoints. Inverse steps set `relation_map_only`. Steps that cannot be
  restricted this way (`relation_field` with static endpoints, `relation_from_key`, links reading
  `relation_field`) are no longer inverted, and a warning names the resource.
- **The inverse edge's spec copied the forward `relation_name`**, storing both relations as one
  physical type. It is no longer copied.
- **The inverse edge copied the forward `semantics` and `description`**, grounding the inverse
  relation to the forward IRI. It no longer does.
- **`add_inverse_edges` added a swapped twin of every directed relation-less template edge**,
  whether or not the map applied through it. It no longer does.
- **The TigerGraph reverse edge was dropped by the RDF round trip.** Its replacement,
  `native_inverse`, is serialized.
- **`graflo log` suggested the wrong command for forked histories.** When a history has two heads,
  the hint said ``Use `graflo merge` to reconcile them``, but after the rename `graflo merge`
  combines two unrelated manifests. Two heads of one history need the three-way `graflo merge3`,
  which the hint now names.

## [1.13.2] - 2026-09-16

### Added

- **`depth` and `direction` on `ProjectManifestOp`.** `keep_vertices` was a literal list, so slicing
  out "`person` and whatever it touches" meant reading the schema first and transcribing the answer
  into the op. `depth` turns `keep_vertices` into *seeds* for an n-hop walk over the schema graph.
  One rule covers every combination: let `E` be `keep_edges` when given and every declared edge
  otherwise; survivors are the vertex types within `depth` hops of a seed along `E` under
  `direction`, then `E` restricted to surviving endpoints. So the result is the **induced** subgraph
  on the hop ball — an edge between two neighbours survives although no walk needed it — and
  `keep_edges` *bounds* the walk rather than being overridden by it. `depth: 0` (the default) is the
  previous behaviour exactly, `induced_prune` still drops a seed left with no surviving edge, and
  `depth > 0` without `keep_vertices` is rejected rather than silently ignored. The cascade is
  unchanged: `apply_project_manifest` works off removal sets, so a wider survivor set simply removes
  less.
- **`SchemaGraph.schema_neighbors(edge_ids=...)` and `neighborhood_distances`.** The walk is an
  edge-id allowlist away from what manifest projection needs (`edge_relations` alone cannot separate
  two dyads sharing a relation name), and the multi-seed union that `score_vertices` had open-coded
  is now a function both callers share — so rank-then-budget schema context and `project_manifest`
  cannot drift apart on direction handling, undirected edges or `hops=0`.
- **`set_bindings` and `set_db_profile` ops.** The bindings block had no op at all and the profile
  had ops only for its indexes, so `diff_manifests` reported both as inexpressible — which meant a
  change set touching either could not replay, a three-way merge could not carry it, and a merge
  that unioned two bindings registries could not be recorded at all. Both ops replace their block
  wholesale, which is what a diff needs to say; `set_db_profile` carries the indexes too and is
  emitted *instead of* the index ops, never alongside them. The cost is coarseness in a merge — one
  slot per block, so two independent bindings edits conflict where granular connector ops would not.
- **Root commits that name a tree.** `build_root_commit` records an artifact that was not derived
  from anything the history holds — pushed to a registry, seeded from a pack, or simply present. It
  carries no ops and no `tree_before`: it asserts a tree rather than deriving one. Deliberately not
  "a diff from an empty manifest", which is not constructible and which no op vocabulary can produce
  for every block. `checkout` verifies the assertion, so a base that is not that artifact fails
  loudly instead of silently starting every later commit from the wrong state. Root ids are derived
  from the tree plus an optional `scope`, so two lineages whose first version has identical content
  do not collide.
- **`graflo commit --root`** starts a new lineage instead of extending the head. A store can hold
  several unrelated lineages, which is what merge joins.
- **Merge records lineage.** `graflo merge -m LABEL --store DIR` resolves both inputs to commits
  **by content address** — a manifest is its hash and a commit records the tree it produced, so no
  extra flag is needed — and records the result as a two-parent `merge` commit. The written manifest
  is stamped with its parents, the recipe pointer and the commit that produced it, *before* it is
  written, so provenance travels with the artifact. Off by default: without `-m` the verb still
  writes only the manifest.
- **`build_merge_recipe`** records how a merge was *declared* — the whole op, including canonical
  maps and identity alignments, because a re-merge with only the equivalences would rebuild a
  different manifest. It fills the `kind="merge"` / `equivalences` / `name_conflict` fields
  `MergeRecipe` has carried unused since it was written, and sets no `base`: there is no common
  ancestor, which is the whole difference from a three-way merge.
- **`find_commit_by_tree` / `build_merge_commit`** in a new `architecture.evolution.merge_commit`,
  kept out of `merge.py` so the merge algorithm stays pure — recording is a commit point's job, and
  a merge that recorded its own lineage could not be run twice without inventing two histories.
- **`graflo canonical-check MAP --left manifest.yaml`** — report dangling canonical map entries
  against a manifest without merging; near-miss hint per entry. `--right`, `--json`, `--trim
  OUT.yaml`. Exit 1 on dangling entries, 2 on failure.
- **`dangling_entries` / `trim_canonical_map` / `DanglingEntry`** on `graflo.architecture.evolution`
  — same check and trim from Python.
- **`allow_dangling_entries`** on `CanonicalMap` and `MergeManifestsOp` — accept entries scoped to a
  side that match nothing there, dropping each with a log. Off by default.

### Changed

- **BREAKING — the binary manifest operation is `merge`; the three-way merge is `merge3`.** The
  operation GraFlo called *compose* is what the model-management literature its design cites (Rondo;
  Pottinger–Bernstein) calls **Merge**, and what GraFlo called `merge_canonical_maps` is that
  literature's **Compose**. The two were exactly inverted. They are swapped:
  - `ComposeManifestsOp` → `MergeManifestsOp`, and the serialized discriminator `op:
    compose_manifests` → `op: merge_manifests`.
  - `compose_manifests` → `merge_manifests`; `evolution/compose.py` → `evolution/merge.py`;
    `preview_compose` → `preview_merge`;
    `Compose{Identity,NameConflict,Incomplete,CanonicalConflict}Error` → `Merge*Error`;
    `ComposePreview` / `ComposeFinding` / `ComposeOutcome` → `MergePreview` / `MergeFinding` /
    `MergeOutcome`.
  - `merge_canonical_maps` → `compose_canonical_maps`, and `_merge_name_maps` → `_compose_name_maps`
    — the other half of the inversion. Renaming only one of the two would have left *two* things
    called merge and the word `compose` unused.
  - CLI: `graflo compose` → `graflo merge`, and the three-way `graflo merge` → `graflo merge3`.
  - Commit kinds: `compose` → `merge`, and the three-way `merge` → `merge3`. `COMMIT_KINDS` is now
    `{root, edit, merge, merge3, revert}`. `MergeRecipe.kind` `"compose"` → `"merge"`; the
    `"merge3"` recipe flavour already spelled itself that way and is unchanged.
  - Commit ids do **not** change: `compute_commit_id` hashes only the ops and the parents. Only a
    merge recipe's `content_hash()` moves, because its payload embeds the op document and therefore
    the discriminator.
- **No alias for the old discriminator.** A discriminated union resolves its tag before any
  validator runs, so `op: compose_manifests` cannot be intercepted and re-tagged — it fails with
  *"Input tag … does not match any of the expected tags"*. Op documents must have the `op:` line
  rewritten. This is a departure from how `fuse_right` and `allow_row_fusion` were handled, and it
  is forced by the discriminator rather than chosen.
- **The three-way keeps its own names except where they collided** with the model operation.
  `merge_three_way`, `find_merge_base`, `MergeResult`, `MergeConflict`, `MergeError`, `re_merge` and
  `merge3.py` are unchanged. Renamed: `MergePreview` → `Merge3Preview`, `build_merge_preview` →
  `build_merge3_preview`, `plot/merge.py` → `plot/merge3.py` (with `plot_merge_preview` →
  `plot_merge3_preview` and `build_merge_graph` → `build_merge3_graph`), and the generic
  `build_merge_commit` → `build_multi_parent_commit`. `docs/concepts/schema/manifest_evolution.md`
  states the rule for reading a bare `merge`.
- **Serialized preview values.** `MergeOutcome.status` `"composed"` → `"merged"`;
  `MergeFinding.source` `"compose"` → `"merge"`; the `NodeKind` member `"composed"` → `"merged"`, so
  preview node ids read `merged:Company` rather than `composed:Company`.
- **Internal vocabulary, where the word was wrong rather than inverted:** `merge_field_lists` →
  `union_field_lists`, `_merged_registry` → `_union_transforms`, `merge_default_property_values` →
  `union_default_property_values`, `_merge_secondary_identities` → `_union_secondary_identities`,
  `Edge.merge_duplicate_properties` → `fold_duplicate_properties`, and
  `SchemaDiffer.validate_union_safety` → `SchemaDiffer.conflicts`. Each of these unions or folds;
  none of them merges.
- **`RelationType.COMPOSES` and `POST /registry/manifests/compose` are unchanged.** They are
  artifact containment, not the model operation — and after the swap they are the only remaining
  `compose` in the codebase besides `compose_canonical_maps`.
- **`Commit.ops` may be empty and `Commit.tree_before` may be `None`**, but only together and only
  without parents. A commit with a parent that records no operations claims a transition it cannot
  replay, and is still refused.
- **`Commit.is_merge` and `Provenance.is_merge` are now `is_multi_parent`.** Both were `len(parents)
  > 1`, which is true of a `merge` commit as well as a `merge3` one, so the name asserted something
  the value did not test. Read `kind` to tell the two apart. This renames a public property on both
  models.
- **The document-fusion helpers say `fuse`.** `merge_doc_basis` → `fuse_doc_basis`, `merge_doc` →
  `fuse_doc`, `_merge_vertices_for_edge` → `_fuse_vertices_for_edge`. These fold several
  observations of one entity into one document — the `fuse` sense — and nothing about them folds two
  declarations of a type, which is what `merge` names everywhere else.
  `ResourceConfig.merge_collections` keeps its name: it is an authored contract key, and its
  description now says which sense it carries.
- **`_union_ingestion` → `_concat_ingestion`** (private). It concatenates two resource lists; the
  colliding names were already resolved before it runs, so it never unioned by name.
  `_union_schema`, `_concat_ingestion` and `_union_bindings` now carry docstrings saying which level
  of the operation each one is.
- **Dangling canonical map entries refused once per side** with every entry and a near-miss
  candidate, instead of stopping at the first. Dangling entries outrank `MergeIncompleteError` on
  the same side.
- **Class rename propagates the old name into each router `type_map`** on that side (`{old: new}`)
  via canonical maps and merge relabel — so pass-through discriminator values keep routing after a
  rename.

### Fixed

- **The combining vocabulary is defined in one place.** "Words for combining things" is now the
  single normative glossary for `merge` / `union` / `compose` / `fuse` / `collapse`; its own opening
  line contradicted its table, and the ops table two screens above it described `MergeManifestsOp`
  as a "binary union" — the usage the glossary forbids. The `MergeManifestsOp`,
  `merge_vertex_models`, `merge_semantics` and `merge_field_semantics` docstrings opened with the
  wrong verb and now open with the right one.
- **Merge's dependence on side order is stated.** The union is commutative — every container it
  assembles is sorted in the canonical form, so merging either way round yields one content hash —
  and six preserved slots are not, all of them reached through the merge of two declarations of one
  name. The disclaimer that said so was attached to three-way merge, which is not the operator the
  cited work is about.
- **The generic-model-management references say which operator is which.** GraFlo's vocabulary now
  matches the literature: `merge` takes two models plus correspondences; `compose_canonical_maps`
  composes two mappings.
- **`is_revision_op` compared a class name as a string.** It is an `isinstance` check now. The
  string form was one word away from `MergeVerticesOp` and `MergeEdgesOp`, which *are* revision ops,
  so a missed edit would have reported the wrong answer rather than failing.
- **`_KINDS_BY_TYPE` was keyed on exception-class *name strings*,** and both readers fall back
  rather than raising, so a stale key would have silently misclassified every refusal it covers. It
  is keyed on the classes themselves; the name index that the serialized `error_type` is looked up
  in is derived from it, so the two cannot drift.
- **Identity alignment over a `vertex_router` guards every derivation.** The single and list forms
  behind a router lowered unguarded, so the step ran on every document the router saw and the
  validator refused any sibling class declaring a canonical attribute name — which, for an
  all-classes router where every class carries `name`, refused the alignment outright. Unkeyed steps
  (scratch, coalesce and local-key steps included) now carry `when` on the discriminator values that
  route onto the class; the sibling refusal remains only where no guard can be derived (a plain
  `vertex` step for the class beside the router, or routers with different discriminators at one
  level).
- **`remove_vertices` / `project_manifest` over a `vertex_router` trim the router instead of
  dropping its resource.** The pruner dropped any resource whose router table named a removed class,
  and judged a pass-through router (no `type_map`) by its runtime child actors — built lazily, so
  empty before ingestion — dropping that resource too and aborting with "would leave
  ingestion_model.resources empty". Ingestion is now trimmed step-wise: `vertex` / `edge` steps
  naming the class go, a router loses only its `type_map` / `vertex_from_map` entries for it, a
  `descend` stays while anything survives under it, and a resource is dropped only when nothing in
  it produces or references a surviving class. A resource with several `vertex` steps therefore
  loses only the step for the removed class. No router-level exclude list was added: removing the
  class from the schema already is the filter, since a router skips a discriminator value naming an
  undeclared class.
- **Observation-fusion guard is slot-aware.** `merge_vertices`, `canonicalize` and `merge_manifests`
  judge fusion per accumulator slot — the same pipeline level *and* the same `role`, or both bare —
  which is what the runtime fuses on. Same-level steps with distinct `role`s (client/server,
  buyer/seller) and a router beside a bare step no longer trip it, and a class a level already
  produced twice before the merge is not attributed to it. The refusal names the slot and the
  members that would fuse, and points at `role` / `source_role` / `target_role` as the remedy.
- **Identity alignment over a `vertex_router` with no `type_map`** resolves the producing level and
  gates each member by its own name. Routers now produce every class the schema declares; explicit
  steps outrank pass-through. `ensure_extracted_fields` widens all routers at the level.
- **Runtime resource scope includes every class a router can emit**, not only names mentioned in
  steps — fixes skipped records after a partial `type_map` or rename.

## [1.13.1] - 2026-09-14

### Added

- **`ComposeIncompleteError`** with typed `completion` (`VertexEquivalence` / `RelationEquivalence`
  documents) for a map entry sending a non-member onto a composed class, or — under
  `name_conflict="error"` — a shared name no cluster composes. `graflo compose` prints the
  completion as YAML.
- **Synthesized clusters** under `name_conflict="union_right"`: shared names and near-collisions
  become 1-1 equivalences into the left spelling. `Cluster.synthesized` marks them;
  `Cluster.declared_into` keeps the author's composed name.
- **`canonicalize_ops`, `canonical_near_collisions`, `DeclaredMaps`, `Completion`** on
  `graflo.architecture.evolution`. One compose-resolution vocabulary (declared map, cluster,
  composite map, fixed point, synthesized cluster, completion) shared by `canonical.py` and the
  evolution guide.
- **Example 19 incompleteness demos** (`--forgotten-member-demo`, `--shared-name-demo`) and
  **example 19/20 `--plot-dir`** for compose and merge figures.
- **`Refusal`** base (`architecture/refusal.py`) with `check` and `subjects`; shared by compose
  refusals and union merge errors (`FieldMergeError`, `VertexMergeError`, `EdgeMergeError`). Still a
  `ValueError`.
- **`preview_compose`** returns a `ComposePreview` — declaration graph plus `findings` at `refusal`
  / `possible` / `note` — by calling the same merge kernel compose uses (`merge_vertex_models`,
  `merge_edge_pair`). New finding kinds: `unit_conflict`, `identity_mode_conflict`,
  `identity_funnel_conflict`, `secondary_identity_conflict`, `edge_conflict`.
- **`relabel_vertex_fields`** — one vertex with rewritten attribute names; lets the preview reach
  union inputs without whole-side canonicalize.
- **Structured refusals:** `ComposeCanonicalConflictError`, `ComposeIncompleteError`,
  `ComposeNameConflictError`, `ComposeIdentityError`, `ClusterConflictError` and new
  `UnknownMemberError` carry `check` / `subjects` (keyword-only; message text unchanged).
- **Conflict figures:** `plot_compose_preview`, `plot_merge_preview`, `plot_history` plus
  `build_*_graph` networkx counterparts; `build_merge_preview` projects a `MergeResult` slot tree.
- **CLI:** `graflo compose --plot`, `--preview-json`, `--max-rows` (written even on refusal;
  `--dry-run` prints findings to stderr); `graflo merge --plot`, `--plot-history`; `plot_manifest
  --only`.
- **SVG and DOT output** for all figures; output dirs created automatically; missing `plot` extra
  names the install command.

### Changed

- **`CanonicalMap` is idempotent** — chains and swaps refused at construction; relabel chains lower
  to `CanonicalizeOp`. `merge_canonical_maps` refuses chains across two maps regardless of base
  order.
- **`AlignmentAttribute.name` / `LocalKeySpec.name`** replace `into` on alignment models (`into`
  still parses); `into` means collapse target, `name` means derived attribute label.
- **`name_conflict="fuse_right"` → `"union_right"`** (`fuse_right` still parses). Unions by name for
  both exact and near collisions; previously exact matches were refused while near collisions fused.
- **`both`-scoped canonical maps** apply where they match; one-sided or composed-class entries no
  longer refused as dangling on the other side.
- Per-side composite relabel is a `CanonicalizeOp` (`SideMaps`); `ClusterResolution.author` →
  `.declared`. Shared names under `name_conflict="error"` refused as incomplete.
- `merge_field_lists` raises `FieldMergeError` with structured conflicts; `check` derived from the
  same predicate as the message heading.
- `plot_vc2vc` reads vertex set and adjacency from `SchemaGraph`; resource-discovered edges still
  supplement.
- `ActorWrapper.assemble_tree` delegates to `graflo.plot.plotter.assemble_tree` (honours
  `output_format` / `output_dpi`).
- Every `ManifestPlotter` figure appends schema version to its filename; `_fold_declared_maps` /
  `_same_name_groups` public as `fold_declared_maps` / `same_name_groups`.

### Fixed

- **`blank` and `hash` mutually exclusive** — `Vertex.set_identity` and `merge_vertex_models` now
  refuse the pair.
- **`union_right` dropped the right vertex model** after adopting the left spelling; union now
  refuses to skip any non-cluster vertex sharing a name.
- **Compose preview blind to schema-union refusals** — bare `ValueError`s had no `check`; invariant
  now fails closed on unclassified refusals. Field-type clashes no longer double-report as
  `possible` + `refusal`.
- **`_check_attribute_fixed_points`** keyed by member name where `canonical_property_names` keys on
  canonical class — check never fired for renamed members.
- **Cross-resource identity alignments** closed transitively into connected components; ambiguous
  same-resource pairs reported in `evidence["ambiguous_alignments"]`.
- **`apply_proposal_to_vertex` ignored `blank`** — identity proposals now write the full policy.
- **Canonical map `properties` keyed by composed/canonical class name** dropped silently; now
  refused with a source-class hint. Satisfied entries (source absent, target present) logged at
  `INFO`.
- **Canonical vocabulary docstring** used RST syntax the Markdown pipeline collapsed; now Markdown,
  with the case table in the evolution guide.
- **`xml2json` console script** pointed at removed `graflo.cli.plot_schema`; umbrella CLI and
  `sh/generate_examples_figs.sh` updated.
- **`AuxNodeType.INDEX`** was a `StrEnum` duplicate of `FIELD`; dead `knapsack()` helper removed
  from `plot_manifest.py`.

## [1.13.0] - 2026-09-10

### Added

- **`CanonicalizeOp`.** Applies a whole vocabulary map (classes, per-class attributes, relations) in
  one step over the original schema. Chains (`{X: Z, Z: Q}`) and swaps resolve without an
  intermediate state; the fibers of the map are the merge groups (`allow_merges`); an existing
  target that does not move must be declared with a self entry (`Company: Company`). Every refusal
  is computed before anything is rewritten. Reversible when it only renames. The op vocabulary grows
  to 38.
- **`ComposeManifestsOp.canonical_maps`**, scoped `left` / `right` / `both`, so a compose recipe is
  one document.
- **`into` is optional on `VertexEquivalence` / `RelationEquivalence`.** The composed name is `into`
  (translated through the map), else the canonical name the map gives a member, else the one
  spelling all members share; otherwise the cluster is refused as unnamed. A member may be spelled
  by its own or its canonical name — in the equivalence, its property equivalences,
  `SideIdentity.members` and identity-alignment member keys alike.
- **`resolve_clusters`** → `ClusterResolution` (the resolved clusters plus one composite
  `CanonicalMap` per side), with `ClusterSpec` as the resolved shape of one declaration and
  `check_member_existence` in `equivalence`.
- **`add_resources` / `remove_resources`.** Add full `ResourceConfig` definitions; remove by name,
  pruning the `resource_connector` entries of a removed resource. Inverses of each other, unless a
  removal pruned a binding. `diff_manifests` emits them instead of reporting the resource as
  inexpressible.
- **`remove_edges` accepts edge triples** (`edges: [{source, target, relation}]`) alongside
  `relations` — removes one endpoint pair, and is the only way to remove an edge with no relation.
- **`add_edge_properties` accepts a full `Field`**, as `add_vertex_properties` does, and rejects an
  unknown relation.
- **`set_field_semantics` reaches edge properties** through `EdgeFieldSemanticsTarget` (`source` /
  `target` / `relation` + `field`), with the same `FieldSemantics` and `unit` as a vertex property.
- **`diff_manifests` emits `set_vertex_semantics`, `set_edge_semantics`, `set_field_semantics` and
  edge-side `change_field_types`**, and warns on `db_profile` differences no op expresses. Added
  properties replay with their type and grounding, not as bare names.
- **`graflo rehash --store <dir>`** recomputes every commit id of a stored history in topological
  order (`--dry` reports first). See *Op fields renamed* below.

### Changed

- **Relicensed from the Business Source License 1.1 to Apache License 2.0.** No production-use
  conditions, no change date; earlier releases keep the BSL terms they shipped with. A `NOTICE` file
  carries the copyright line and grants no rights in the GraFlo and GrowGraph marks. The licence is
  declared as a PEP 639 SPDX expression; `CITATION.cff` follows.
- **Compose applies its canonical maps itself.** Clusters and maps resolve into one composite map
  per side, applied in a single `CanonicalizeOp` before the union. Equivalences no longer have to be
  written in a pre-canonicalized vocabulary. A map entry the caller already applied (source absent,
  target present) is a no-op, so callers that canonicalize a side first keep working.
- **One consistency rule between canonical maps and equivalences:** both must agree on where every
  name goes, and a canonical target is a fixed point neither may re-map.
  `validate_and_complete_canonical_map` refuses a disagreement (naming both declarations), an
  unnamed cluster, a map entry merging a non-member into a composed class, a dangling map entry, and
  a property equivalence naming a field the member does not have as spelled.
- **`canonical_map_to_ops` returns a single `CanonicalizeOp`** instead of a property-rename / merge
  / rename sequence.
- **`graflo compose` no longer canonicalizes each side before composing.** `--canonical-map` accepts
  `both` and is folded into the op.
- **Op fields renamed for what they hold.** `rename_vertices.vertices`,
  `rename_relations.relations`, `rename_resources.resources` → `renames`;
  `add_inverse_edges.relations` → `inverses`; `replace_identity.vertices` → `replacements`;
  `compose_manifests.vertices` / `.relations` → `vertex_equivalences` / `relation_equivalences`. Old
  keys still parse; new keys serialize and appear in the JSON schema.
  - **Migration:** commit ids are derived from serialized ops, so a history containing a renamed op
    re-hashes. Run `graflo rehash --store <dir>` once per history written before this release;
    `graflo verify` reports the mismatch until then. Trees are unaffected.
- **Edge slots nest under their relation** (`relation/knows/edge/person/company`). Recorded
  `MergeRecipe` resolutions addressed by the old `edge/…` slot are reported as not needed on
  re-merge.
- **Stricter op validation at parse time.** Rename, removal, addition and inverse maps must be
  non-empty; `merge_vertices` / `merge_edges` reject `into` among `sources` and repeated sources;
  `add_inverse_edges` rejects two relations sharing one inverse and a relation named as its own
  inverse; index lists must be non-empty and edge index entries unique; edge selections must be
  unique. `remove_vertex_properties` guards every identity plane (hash properties, funnel branches,
  secondary identities); `change_field_types` refuses `LIST` on an edge identity token.
- **A property declared twice with two descriptions keeps both**, joined by a blank line. Previously
  the first won. Manifest-hash-visible.
- **Edges fold duplicate properties**, as vertices already did. Manifest-hash-visible.
- **Cluster API.** `Cluster` is generic over its declaration (`RelationCluster` is an alias) and
  carries resolved member names plus the author's spellings (`resolved`, `property_maps`).
  `index_clusters` takes resolved `ClusterSpec`s. `ClusterIndex.relation_labels` is a property.
  `merge_canonical_maps` reconciles author maps only. `CanonicalMap` is defined in `ops` and still
  importable from `canonical`.
- **Example 19** declares its cluster in each manifest's own vocabulary with no `into`, ships the
  `boundary_op.yaml` its README cites, and replaces `--stale-demo` with `--disagreeing-map-demo`.

### Removed

- **Stale-name refusals** (`stale class name`, `stale relation name`, `stale property name`) and
  `CanonicalMap.stale_class_names` / `stale_relation_names` / `stale_property_names`. A retired name
  in an equivalence is now translated; one the map sends elsewhere is a disagreement.
- **The "merges are lowered before renames" refusal** of the cluster index — the lowering is atomic.
- **`ClusterIndex.cluster_for`**, and the `index` keyword of `validate_and_complete_canonical_map`.

### Fixed

- **A canonical map `{X: Z, X2: Z, Z: Q}` merged `X` and `X2` into the old `Z`, then carried all
  three to `Q`.** Merges were emitted before renames, and no fixed op order is correct for every
  map. `Z` is now built from `X` and `X2`, `Q` from the old `Z` alone.
- **An equivalence `into` occupied by a class another declaration renames away** no longer raises,
  for a single member or a merge alike. The message for a genuinely occupied `into` no longer
  suggests a remedy the overlap check refuses.
- **`rename_relations` reported a false collision on a chain over one endpoint pair.** It now checks
  surviving edge ids only, as the vertex guard does.
- **The merge kernel dropped property `item_type` and `semantics`.** Two identical `LIST<STRING>`
  properties could not be fused, and `LIST<STRING>` vs `LIST<INT>` failed with a misleading pydantic
  error instead of naming the element types.
- **Every merge dropped class-level `Vertex.semantics` / `Edge.semantics`.**
- **Field merging had three policies; it now has one** (`merge_fields` / `merge_field_lists`) for
  vertices, edges and the merge path. `type` and `item_type` compare as a unit; descriptions and
  grounding union; a conflicting type, element type or `unit` raises, naming the class, property,
  both values and the remedy. All conflicts on one class are reported in one error.
- **`compose_manifests` took `db_flavor`, `target_namespace` and `default_property_values` from the
  left** even when only the right declared them. Each is now folded by what a side actually
  declared. Vertex and edge-spec indexes union on their full definition and raise on a conflicting
  `unique` / `type` / `sparse`; a conflicting `relation_name` on one physical edge raises.
- **`LIST<STRING>` → `LIST<INT>` produced no migration and no op.** `migrate.diff` and
  `evolution.autogenerate` now compare the whole type spec, on vertices and relations, and emitted
  payloads carry `item_type`.
- **`add_vertex_properties` / `add_edge_properties` silently ignored a redeclaration that changes a
  property.** It now raises, naming `change_field_types` / `set_field_semantics`; an identical
  restatement is still a no-op.
- **`diff_manifests` crashed on any manifest with edge physical specs**, and with it
  `merge_three_way`, `build_merge_commit` and `invert_ops`. Edge index diffs key on the full
  physical key, so a `purpose` variant is addressed as itself.
- **`compose_manifests` hung on a connector name collision under `prefix_right`** when the name
  already started with `r_`. Connectors now use ordinal disambiguation; `fuse_right` rejects the
  collision as documented.
- **Inverting `remove_secondary_identities` failed on a field-list selector** and ignored the
  `secondary` shorthand.
- **Inverses of additive ops removed entries that were already there.** They now undo only what
  their op added — by triple for edges — or refuse. An op that changed nothing no longer reports a
  missing inverse.
- **Three-way merge missed relation-vs-edge collisions** (removing a relation on one branch,
  flipping one of its edges on the other).
- **Compose and vertex merge dropped or duplicated silently:** a shared vertex index was emitted
  twice; a demoted composite key lost the author's column order; a reused secondary-identity name
  escaped the conflict check when one entry equalled the merged primary; a field-set with two names
  lost the second; two edges with one id but different `type` / `by` merged to the left's; duplicate
  filters compounded across the two merge passes.
- **Edge property diffs accumulated across sibling edges of one relation.** A relation-level op is
  emitted only when the siblings agree; the rest, and changes on a relation-less edge, are reported.
- **Edge properties lost `item_type` and `semantics` at parse.**
- **`replace_edge_identities` had no inverse** (now restored from the pre-state keys when the new
  keys add no property); **`ensure_extracted_fields`** is declared irreversible with a reason.
- **`retarget_edges`, `rename_edge_properties` and `remove_edge_properties` were classified as
  schema-only**, so the schema-artifact guard let them through with their ingestion half dropped.

## [1.12.3] - 2026-09-07

### Added

- **Member-keyed identity derivation.** `AlignmentAttribute.sources` and `LocalKeySpec.sources`
  accept a dict keyed by member class, so a resource that routes several members onto one canonical
  class can key each member — including when they share a column and differ only by marker. Lowering
  uses pre-merge *sides* (after canonical maps, before cluster lowering): a plain `vertex` step gets
  no gate; a router member gets a derived `when` on the discriminator. `SharedDerivation` expands
  the common case (one spec, per-member params). `LocalKeySource.tag` may be `None` (stored as `""`)
  for values already unique across sources. Example 21.
- **`when` on transform steps.** `when: {field: kind, in: [shop]}` skips the step entirely (writes
  nothing, not `None`), so several steps can share one output field without a later miss overwriting
  an earlier value behind a router.
- **Conformance profiles and `graflo check`.** Named, versioned assertions a valid manifest may
  still fail. `world-model` v0.1 checks IRI grounding, identity, edge direction, units, temporal
  validity, and provenance. Exit `0` / `1` / `2` (conformant / not / could not run). Prefer
  `check_manifest_config`: parsed `identity` and `Edge.directed` have defaults that hide whether the
  author declared them. Outcomes include `not_applicable`, `waived` (sidecar, reason required), and
  `warn`. Waivers are not on the manifest.
- **`graflo lift` (`state-core`).** Spec-driven ops that make a manifest twin-ready: stateful
  properties move onto `<Type>State`, measured types gain `<Type>Observation`, `Evidence` / `Agent`
  make lineage expressible. Emits ops (`--emit-ops`, `plan_lift`); refuses to guess missing meaning.
  Example 22.
- **`set_vertex_semantics`, `set_edge_semantics`, `set_field_semantics`.** Attach a `semantics`
  block to an existing element. Reversible (optional payload). `add_vertex_properties` accepts a
  full `Field`, not only a name.
- **`graflo compose`.** Shell entry for binary compose: canonicalize, validate the map against the
  op, then compose. `--dry-run`, `--check-profile`; exit `1` refused, `2` could not run.

### Changed

- **Compose no longer requires a schema on both sides.** An overlay with only `ingestion_model`
  and/or `bindings` takes the other side's schema verbatim — an empty `Schema` is not a no-op (it
  would default `db_flavor` to Arango). Neither side → no schema.
- **`RestApiConnConfig.proxy_name`**, matching `DBConfig.proxy_name`.

### Fixed

- **`compose_manifests` hung under `name_conflict="prefix_right"`** when a name already started with
  `r_` (`_prefixed` is idempotent). Disambiguation is now ordinal (`r_x`, `r_x_2`, …).

## [1.12.2] - 2026-09-06

### Added

- **`affix_gated_key`.** The marker on the value itself is the admission test (`prefix`/`suffix`),
  not a sibling field plus silent `strip_prefix`. Present: strip and accept. Absent: `None`, a
  fall-through to `local_key`, not a drop. Overlapping affixes on a short value are rejected. Marker
  test stays case-sensitive even under `casefold`. `gated_normalized_key` is unchanged. Example 21.
- **`ManifestMetadata.name` and `.description`.** A manifest can name itself without smuggling
  through `Schema.metadata` (a bindings-only manifest was otherwise unnameable). Both sit outside
  the content hash, like provenance.
- **Identity alignment on a routed source.** Derivations land at the level that produces the class
  (`AddResourceTransformsOp.at`, via `find_vertex_producing_levels`) instead of the resource root,
  where a router never saw them. `sources[resource]` accepts a list (different key columns per
  branch); `LocalKeySource` gained `gate` / `gate_prefix`. Behind a router, multi-source attributes
  lower to gated scratch fields plus `coalesce_fields` — a later `None` would overwrite a real
  value. `EnsureExtractedFieldsOp` widens a restrictive router's `keep_fields` / `vertex_from_map`
  so derived attributes survive the merge. Also: `coalesce_fields`, `gated_tagged_key`. Example 21.
- **`normalize_actor_step` descends into an already-typed `descend`.** Typed `descend` can carry
  shorthand sub-steps; structural scans now see a `vertex_router` authored in its flat `type_field`
  form.
- **Observation vocabulary.** Dropped redundant `cast` after `isinstance(..., dict)` in the Arango
  connection. `allow_row_fusion` → `allow_observation_fusion`; `AlignmentRow` → `AlignmentAttribute`
  (`IdentityAlignment.rows` → `attributes`). Old spellings remain validation aliases.

### Removed

- **`merge_row_doc_with_transform_buffer`.** Alias introduced alongside the canonical name and never
  called.

### Fixed

- **`compose_manifests` no longer discards the right side's metadata.** Descriptions concatenate;
  `semantics.exact_match` / `.synonyms` union; a disagreeing `semantics.iri` **clears**;
  `NamingConvention` survives only if both sides agree. Provenance is dropped — compose produces a
  new artifact.

## [1.12.1] - 2026-09-04

### Added

- **Primitive cards for all GraFlo building blocks.** Every core primitive — `Vertex`, `Edge`,
  `ResourceConfig`, `Transform`, `AnyConnector`, `DatabaseProfile`, `GraphManifest` — now has a
  lightweight, declarative card summary (`VertexCard`, `EdgeCard`, `ResourceCard`, `TransformCard`,
  `ConnectorCard`, `DatabaseProfileCard`, `ManifestCard`). All cards inherit from a common
  `BaseCard` with an optional `id` field (for registry integration) and automatic `estimated_tokens`
  calculation. The existing `SchemaCard` was refactored to inherit from `BaseCard`, gaining the `id`
  field while preserving backward compatibility. Corresponding `build_*_card` builder functions are
  exported from `graflo.architecture.schema.context`.
- **The equivalence cluster is the declaration, and compose lowers it through `CanonicalMap`.**
  `VertexEquivalence.left` / `.right` (and `RelationEquivalence`'s) now take a class name **or a
  list**, so `{Company, Shop} ~ {Org, Branch} -> Company` is one declaration rather than three edges
  whose connected component had to be re-derived. The declaration *is* the cluster, which makes the
  three ways declarations can contradict each other checkable — a class **claimed by two**
  declarations, two declarations **sharing one `into`**, and an `into` that already names an
  **existing non-member class** on a side (previously a silent merge into an unrelated type) all
  raise `ClusterConflictError` before any rename. `PropertyEquivalence.left` / `.right` accept a
  per-member map (`{"Company": "company_key", "Shop": "shop_key"}`) or a bare name applying to every
  member; the previous per-side dict kept only the last edge's map.

  **Compose no longer resolves renames and merges itself.** Each declared cluster is lowered to a
    per-side `CanonicalMap` (`clusters_to_side_maps`) and applied with `canonical_map_to_ops` — the
    same lowering a hand-authored canonical map goes through — so one code path owns "which classes
    merge, which rename, in what order". `merge_canonical_maps` is the single conflict primitive
    underneath: a partial-function union where every source maps to one target and a **target of the
    base map is a fixed point**, used both to reconcile two author maps for one side and to check an
    author map against the lowered cluster. `CanonicalMap` gained `relations`, so a canonical
    vocabulary covers classes, attributes and relation names alike.
    `validate_and_complete_canonical_map` is side-aware throughout (a left `Org` is no longer
    confused with a right `Org`, and `pe.right` is checked against right-side maps) and returns
    `SideMaps` — the per-side maps the clusters lower to, which is what compose applies.

  **Merge acknowledgement is one rule at one layer.** `ComposeManifestsOp` gained `allow_merges`
    (required when a cluster names more than one member on a side), `allow_self_relations` and
    `allow_row_fusion`; compose forwards the latter two to the per-side `MergeVerticesOp` instead of
    forcing them on and downgrading the self-relation guard to a warning. The validator's
    `allow_implicit_merge` and the left-only `validate_compose_against_canonical_map` wrapper are
    gone.

  **The composed identity is declared, not guessed.** Members that disagree on their identity
    field-set after alignment used to compose into the union of both — a natural key no record
    carries. That now raises `ComposeIdentityError` naming each member's key, unless the cluster
    declares `identity` (a natural key, an `IdentityFunnel`, or a `SideIdentity` shorthand —
    per-side or per-member branch chains merged into one global funnel order, with an order
    inversion between members refused), a `PropertyEquivalence(identity=True)` flag resolves it, or
    an `identity_alignments` entry replaces it. A declared `identity` demotes each member's retired
    key to a lookup-only secondary identity unless `retire: keep`.

  Also: `ComposeManifestsOp.identity_alignments` is typed (`list[IdentityAlignment]`) rather than
    `list[Any]` behind an `object.__setattr__` validator — the alignment declaration models moved
    into `ops.py` beside the equivalences, re-exported from `alignment.py`;
    `compose_manifests(canonical_maps=...)` takes side-tagged `(side, CanonicalMap)` pairs; and
    `apply_rename_relations` gained the edge-id collision guard vertices already had. Example 19 is
    one n-ary declaration, and its conflicting-cluster demo authors an overlap.

## [1.12.0] - 2026-09-02

### Added

- **Compose matches type names by canonical form.** Composition matched vertices and relations by
  *raw name*, so a manifest authored as `order_line` combined with one authored as `OrderLine`
  produced two unrelated types with the source data split between them and nothing raising. Names
  now collide both exactly and when they key alike under `canonical_key`, and the existing
  `name_conflict` policy decides what happens.

  **Reusing that policy rather than adding a flag is the point.** An exact collision has always
    raised under the default `name_conflict="error"`, and exact equality is the *stronger* evidence
    that two types are one concept — so a weaker signal must not trigger a more aggressive action.
    `error` raises `ComposeNameConflictError` naming both spellings and the three ways out;
    `prefix_right` keeps them apart explicitly; and a new `fuse_right` adopts the left spelling,
    rewriting the right side's *pipelines* as well as its schema.

  Scope is deliberately narrow: **type names only**. Property names are not folded — a field name
    binds to a key in the source document, so treating `customer_email` and `customerEmail` as one
    property would fuse two columns fed by two different keys. Resource, connector and transform
    names are not folded either; those are addresses looked up exactly, where two similar names
    split nothing and the check would be pure false positive.

  Two further gaps closed while the area was open: a declared `into` that keys alike to an unrelated
    type is now caught before alignment runs, and `_assert_no_canonical_split` asserts the invariant
    on the *result*, so a future path into the union is covered without anyone remembering to add a
    check. An equivalence authored in the wrong convention now says which spelling the manifest
    actually has instead of only that the name is absent.
- **`canonical_slug`** (`graflo.architecture.schema.naming`) — `canonical_key` as one string, with
  the fallback for wordless names in one place rather than open-coded at each of the seven call
  sites.
- **Example 20 — version control** (`examples/22-version-control/`): record commits over a manifest,
  fork it, hit a real identity conflict, resolve it, record the merge commit, and replay the
  recorded decision after one branch advances. Database-free. Documented in the new "Version
  control" concepts page.
- **The `docs` extra no longer carries `ruff`.** A linter declared as a documentation dependency,
  unpinned, and a second uncoordinated source of truth for the version beside
  `.pre-commit-config.yaml`'s `rev`. The pinned `ruff-pre-commit` hook owns it now.
- **Canonical form** (`graflo.architecture.evolution.canonicalize`) — the payload a content hash is
  taken over, and the first half of V0 of version control for world models.
  `to_minimal_canonical_dict()` already normalized defaults, `None`, aliases and key order; what it
  did not normalize is **list order**, so two identical schemas authored in different order — or one
  authored and one replayed, since `apply_add_vertices` appends — hashed differently.
  `canonical_payload()` adds exactly that one normalization.

  It is driven by `LIST_ORDER`, a total classification of all 49 sequence-typed fields reachable
    from `GraphManifest` as `SORTED` or `PRESERVED`, keyed by `(model name, field name)` so the
    module imports no contract model and adds no layering edge. **The two mistakes are not
    symmetric**: marking an order-significant list `SORTED` makes two *different* models hash equal,
    which nothing downstream can detect; marking an order-insignificant one `PRESERVED` is a missed
    dedup. So doubt resolves to `PRESERVED`, and every `SORTED` entry carries the reason order does
    not matter there.

  Vertices, edges, properties, registries, index sets and semantic term lists sort. Pipelines,
    `Vertex.identity`, funnel branches, compound-index columns, transform argument tuples, join and
    projection order, and filter operands are preserved. `Vertex.identity` is preserved because a
    backend's `vertex_address` resolves an endpoint through the *first* identity field and
    PostgreSQL's edge FK is `identity_fields[0]` — **not** because it feeds the identity digest,
    which sorts its own payload keys and is order-insensitive.

  Sorting is by each element's canonical JSON rendering rather than a per-field key: total over
    heterogeneous unions, no tie-break rule, and no way for the result to depend on input order.
    Nesting is independent — `Edge.identities` sorts its alternative keys while each composite key
    keeps its own order. Classification stops at a mapping unless the field is listed in
    `CLASSIFIED_MAPPINGS`, since nearly every dict in the contract (`params`, `row_annotations`,
    `force_types`, weight maps) is free-form user payload whose ordering GraFlo may not assert.

  Reaching an unclassified sequence raises `UnclassifiedListField` rather than guessing — a default
    of either kind would silently decide a hash question. Three test families pin it: exhaustiveness
    in both directions (nothing unclassified, nothing stale, and a new *typed* mapping is flagged),
    effect (reordering a `SORTED` field does not move the hash, reordering identity fields does),
    and stability (idempotent, non-mutating, and equal across `finish_init` — which replay depends
    on).
- **The commit DAG** (`architecture/evolution/commit.py`, `history.py`). The linear `Revision` chain
  is replaced, not extended: it still spoke Alembic (`down_revision`) and it could only be a *line*
  — it **raised** when two commits shared a parent, which is the wrong answer. A fork is something
  that happened, and a history that refuses to represent it is not a record of what happened.

  `Commit {id, parents, ops, tree, tree_before, kind}` carries a list of parents — empty for a root,
    one for an edit, two or more for a merge or compose — with the id derived from the ops *and* the
    parent order. Merge commits are **materialized against their first parent**, git-style: the
    stored ops are the diff from that parent to the result, so verified replay and hash checking
    work identically for edits and merges and nothing downstream needs a special case. `History`
    validates what is genuinely broken (duplicate ids, a parent that does not exist, a cycle, a
    first-parent edge whose trees do not line up) and represents everything else, forks included;
    `FileCommitStore` rebuilds the DAG from parent ids rather than from filenames. `checkout`
    replays first-parent edges from a base manifest, verifying every recorded tree.
    `build_revert_commit` replaces the old `downgrade`: history is append-only, so undoing a change
    moves forward.

  What carries over unchanged is the property that made the chain worth having: a history that no
    longer describes the manifest it was generated from fails **loudly** rather than producing a
    plausible wrong answer.
- **Three-way merge** (`architecture/evolution/merge3.py`). Reconciliation happens per **slot** —
  the addressable location an op touches. Disjoint slots auto-merge; the same change on both sides
  merges once; different changes to one slot become a `MergeConflict` carrying both sides and the
  ancestor's state. Three decisions make the slot the right unit: an order-significant sequence (a
  resource pipeline) is **one** slot, because half-merging an ordered program produces something
  neither author wrote; a rename occupies **both** its names; and an op touching several slots is
  **atomic**, held back whole if any one is contested. Slots nest, so `vertex/person` contains
  `vertex/person/field/age` — without that containment a rename and an edit to the renamed vertex
  merge cleanly and produce a change set whose second half addresses a vertex the first half renamed
  away.

  Resolutions take the **place** of the ops they replace rather than being appended, because op
    order is a precondition: `diff_manifests` emits an identity change before the secondary-identity
    add that depends on it, and appending inverts that into an apply failure.

  Dispatch is on the op *class*, not its `op` literal, so a type checker catches a field read
    against the wrong op model and a renamed literal cannot fall through to the catch-all. A test
    asserts every member of the union resolves to a real slot.

  **Slots key on `canonical_key`**, so one side's `order_line` and the other's `OrderLine` occupy
    the same slot and *conflict* rather than silently becoming two unrelated types with the data
    split between them.
- **Tracked merges.** `MergeRecipe` records how a merge was resolved, content-addressed with
  resolutions hashed in slot order so the same decisions always address the same recipe. `re_merge`
  replays those decisions when the left side advances and surfaces only genuinely new conflicts; a
  recorded resolution whose slot no longer conflicts is *reported as unused*, never force-applied —
  re-applying a stale decision to an uncontested slot is how a re-merge quietly reverts someone's
  work.
- **Shipped provenance** — `Provenance {content_hash, canon, parents, commit, merge_recipe}` on
  `GraphMetadata` and on a new optional `GraphManifest.metadata`, so an artifact is self-describing
  outside any registry. Stamping is an explicit `stamp_provenance(...)` at a commit point and never
  something `apply_evolution` does: applying the same ops twice must not yield two artifacts that
  disagree about their own lineage. Provenance is excluded from every content hash by construction —
  identity has to be path-independent, or dedup could never recognise that two routes reached the
  same world model.
- **`graflo`, an umbrella CLI.** The package shipped ten flat console scripts with no shared entry
  point, so a git-shaped verb had nowhere to live. `graflo commit / log / verify / checkout / merge
  / revert / stamp` are new; the pre-existing scripts are mounted as subcommands and keep working
  unchanged, including as their own entry points.
- **Example 10 verifies itself** — `inspect_bulk.py` reports the staged CSVs beside what TigerGraph
  holds and exits non-zero on either gap. The `LOADING JOB` opens the staged files itself, so an
  unreachable `s3://` URL yields a clean run over an empty graph. `ingest.py` now preflights the
  bucket before ingesting and warns when a loopback endpoint would reach `CREATE DATA_SOURCE`
  unchanged.

### Changed

- **The version-control documentation describes what ships.**
  `concepts/schema/manifest_evolution.md` had ~100 lines documenting `build_revision`,
  `RevisionChain`, `apply_revisions`, `downgrade_to` and `FileRevisionStore` — all deleted — plus a
  CLI block for a `revision` console script that no longer exists. That section is replaced by a
  pointer to the new **[Version control](docs/concepts/schema/versioning.md)** page, covering
  content addressing and the sorted-vs-preserved rule, provenance, the commit DAG, slots and
  three-way merge, tracked merges, and the `graflo` verbs. `naming.py`'s module docstring, which
  asserted that composition matches by name "and nothing raises", is rewritten to describe what both
  combining paths now do.
- **Content hashes are taken over the canonical payload**, and `CANON_VERSION` is part of the hashed
  bytes rather than a wrapper around them, so a future change to the canonicalization rules produces
  different hashes by construction instead of reinterpreting old ones. **All hash values change.**
  Nothing depends on the old values outside dev-local `revisions/` side-car stores, which should be
  discarded.
- **`manifest_hash` no longer covers schema metadata.** It hashed the whole `Schema` — name, semver
  and description included — while `schema_hash` hashed only `core_schema` + `db_profile`, so
  bumping a schema's version changed the manifest's content address while leaving the schema's
  untouched. A content address that moves when the label moves cannot recognise that two versions
  carry identical content, which is what dedup and lineage rest on. Both now exclude metadata, and a
  manifest's hash covers its schema's by construction rather than storing a second hash beside it.

### Removed

- **The committed `docs/reference/` tree**, 216 of its 219 files. Every module page under
  `reference/` is generated at build time by `docs/_build/gen_pages.py`, which opens each path in
  `"w"` mode — so `mkdocs-gen-files` replaces the committed file in the MkDocs `Files` collection
  before anything renders. The committed copies were never read, which is why their staleness
  produced no symptom: 22 of them named modules deleted in the 1.10.0 reorg, and roughly 45 live
  modules (`hashing`, `compose`, `autogenerate`, `canonical`, `codec`, `alignment`, `naming`,
  `semantics`, `projection`, `traversal`, …) had no page on disk at all while rendering perfectly in
  the built site. A tree that can rot arbitrarily far without a symptom is not documentation; it is
  an invitation to hand-write stubs that do nothing.

  The 20 `(moved)` / `(removed)` redirect notes from the 1.10.0 reorg went with them. Six live docs
    linked into those notes — `guides/tigergraph_bulk_load.md`,
    `examples/tigergraph-bulk-s3/index.md`, `concepts/operations/object_storage.md` and
    `reference/index.md` — landing a reader on "this module was deleted, go here" instead of the API
    page they clicked for; those now point at the current modules directly. The full old→new path
    table remains in [Importing and layering](docs/guides/importing.md).

  Kept: `reference/index.md` and the `data_source/` and `rdf/` section overviews. The generator's
    own docstring and `reference/index.md` now say that module pages are generated and that a
    hand-written stub at a generated path is inert.
- **`architecture/evolution/revision.py` and the `revision` console script**, with no compatibility
  shim: `Revision`, `RevisionChain`, `FileRevisionStore`, `apply_revisions`, `build_revision` and
  `downgrade_to` are gone, replaced by the commit DAG above. Dev-local `revisions/` stores are stale
  on two counts — the vocabulary and the hash values — and should be discarded rather than migrated.

### Fixed

- **`from graflo.architecture.evolution import *` raised `AttributeError`.** Retiring `revision.py`
  removed the dispatch branch but left `Revision`, `RevisionChain`, `RevisionError`,
  `FileRevisionStore` and `downgrade_to` in `__all__` — an advertised name with nothing behind it.
  Ordinary imports could not catch this, because nobody imports the name that is gone. A test now
  asserts that every name in `__all__` resolves, and that `import *` succeeds, across all seven lazy
  façades.
- **The TigerGraph reserved-word list was a partial snapshot and missed 45 words**, `FILE` among
  them. `reserved_words.json` is what both the DDL validator and the name sanitizer read, so a
  missing word means graflo happily emits `ADD VERTEX … (file STRING)` and TigerGraph rejects the
  generated GSQL at `CREATE SCHEMA_CHANGE` time, with a parser error naming a line number in a
  statement the caller never wrote. The list is now the union of the published **DDL reserved
  words** and **C++ reserved words** (214 → 259 words), adding `FILE`, `EDGE`, `GLOBAL`, `HEADER`,
  `ROW`, `NOW`, `NULLABLE`, `POLICY`, `DAY`/`HOUR`/`MINUTE`, the datetime helpers (`DATETIME_ADD`,
  `DATETIME_DIFF`, `DATETIME_TO_EPOCH`, `EPOCH_TO_DATETIME`, …), the sized integer types
  (`INT8`/`INT16`/`INT32`/`INT32_T`/`INT64_T`), the loading-job keywords (`IGNORE`,
  `INPUT_LINE_FILTER`, `LOADACCUM`, `KAFKA`, `S3`) and the accumulator types (`GROUPBYACCUM`,
  `HEAPACCUM`).

  **The list is a superset across GSQL 4.1, 4.2 and 4.3**, so one file serves every supported
    server: those three DDL lists differ only by `NULLABLE`, added in 4.3, and nothing was ever
    removed; the C++ list is identical across them. The file records the range it covers and the doc
    URLs it was built from, so the next sync is a diff rather than an archaeology exercise.

  Scope is deliberately the DDL list, not every GSQL word. Query-language-only reserved words
    (`API`, `RUN`, `SYNTAX`, `TAGS`, `MINUS`) and the non-reserved keywords (`ATTRIBUTE`, `DEFAULT`,
    `OWNER`, `STATUS`, `USER`, `YEAR`, …) are excluded: they do not block a type or attribute name,
    and adding them would rename ordinary fields for no documented reason.

  **Consequence for an existing graph.** The same list drives sanitization, so a schema using one of
    the newly covered names now sanitizes to a different storage name than before — a field `file`
    becomes `file_attr`, a vertex `edge` becomes `Edge_vertex`. A graph already created under the
    old name is not migrated: re-create it, or pin the old name explicitly through
    `db_profile.vertex_storage_names` and the edge name spec.
- **`test_build_ontology_viz_script_runs` rewrote the committed ontology-viz assets on every run.**
  It called `build_ontology_viz()` with its default `output_dir`, which is
  `docs/assets/graflo-ontology-viz/` — and the function `rmtree`s that directory before writing. The
  committed `graph-data.json` is hook-formatted (CI regenerates, runs the JSON formatter, then `git
  diff --exit-code`), while the script emits its own key order, so any `pytest test` left a
  1450-line diff whose parsed content was identical — noise that trains a reader to ignore a dirty
  tree in exactly the directory a staleness gate is watching. The test now builds into `tmp_path`
  and *compares* the parsed payload against the committed one, so it still fails when the assets are
  genuinely stale, without writing to the repo.
- **The TigerGraph identifier rules had two loaders over one file.**
  `graflo.db.util.load_tigergraph_identifier_rules` and `name_validation.load_tigergraph_name_rules`
  were near-identical bodies, each with its own `lru_cache`, parsing the same `reserved_words.json`
  into two structurally identical NamedTuples — so the validator and the sanitizer could disagree
  after any edit that landed in only one of them. `name_validation` now delegates to the single
  loader in `graflo.db.util` (which the evolution sanitizer already used), and
  `graflo.db.tigergraph.conn` re-exports that one under `_load_tigergraph_identifier_rules`. No new
  coupling: importing `name_validation` already pulled in `graflo.db.util` through the package
  `__init__`.
- **`re_merge` reported a resolution that had done its job as "not needed".** It judged whether a
  recorded decision was still required by looking at the conflicts *surviving* the replay — but a
  resolution that works leaves none behind, so every working one was reported as unnecessary. That
  is the reading a maintainer would act on by deleting the decision holding the merge together. It
  now compares against what would conflict *without* the recorded resolutions, and reports replayed,
  unused and genuinely-new conflicts separately.
- **A section overview and its generated package page shared a URL, and the collision was silently
  dropping API docs.** `graflo/rdf/__init__.py` generates `reference/rdf.md`, which under
  `use_directory_urls` builds to `site/reference/rdf/index.html` — the same output as the
  hand-written `reference/rdf/index.md`. Two source paths, one URL, no MkDocs warning, and the
  winner decided by `mkdocs-gen-files`' file ordering. It went unnoticed because `rdf/index.md`
  happens to carry `::: graflo.rdf` and so lost nothing; `data_source/index.md` carries no directive
  at all, so `graflo.data_source`'s own docstring and members were documented **nowhere** while 256
  lines of hand-maintained prose stood in their place.

  `gen_pages.py` now skips a package whose `reference/<pkg>/index.md` exists on disk, making the
    override a decision recorded in one place rather than a consequence of write order, and
    `data_source/index.md` gained the `::: graflo.data_source` block it was missing.
- **Every mkdocstrings option was nested under `extra:` and therefore inert.** `extra` is a
  free-form passthrough for custom templates, not a container for options, so
  `show_if_no_docstring`, `show_category_heading`, `show_root_toc_entry` and the rest were carried
  into the render context and never applied — the whole API reference had been rendering on defaults
  since the config was written. The visible cost was `show_if_no_docstring`, whose default is
  `False`: **every member without a docstring was omitted from its page**, which is why the
  reference read as incomplete. Unnested, one page under `architecture/evolution` goes from 16
  rendered objects to 41. Category headings ("Attributes", "Classes", "Functions") appear for the
  first time. Dropped two keys that are not real: `show_docstring`, and `setup_commands` with its
  `sys.path` hack — no longer a handler key in mkdocstrings-python 2.x, and unnecessary since the
  package is installed in the environment the build runs in.
- **A package page whose `__init__` re-exports nothing rendered as a dead end.** `reference/cli/`
  showed the package docstring and nothing else: `graflo.cli` has nine submodules and no members of
  its own, and package pages set `show_submodules: false` so a parent does not inline its whole
  subtree. Package pages now also emit a `summary` table, so each one indexes its submodules with
  their one-line docstring summaries. The sidebar already links them; the table is what says what
  they are.
- **`gen_pages.py` built a navigation object it never used.** It populated an
  `mkdocs_gen_files.Nav()` on every iteration and never wrote it to a `SUMMARY.md`, so
  `literate-nav` was inferring the reference section from the file tree the whole time — correctly,
  but not for the reason the code implied. Removed; the inferred nav is what ships, and it is the
  one that includes the hand-written overviews.
- **Example 10's README linked `graflo/hq/connection_provider.py`**, which does not exist —
  `InMemoryConnectionProvider` is in `connections/provider.py`, `S3GeneralizedConnConfig` in
  `connections/sources.py`. Its four checked-in staging directories are gone too: each held
  `company.csv` and no `edge_relates.csv`, recording a run that staged no edges. `bulk_staging/` is
  now gitignored and the scripts chdir into the example, so they run from any directory.
- **The example-10 docs page described a script that was never written** — hand-built
  `S3GeneralizedConnConfig`, an unpinned `docker run`, and no mention of `BULK_USE_S3`,
  `minio_init.py` or `MINIO_LOADER_ENDPOINT`. It now follows `ingest.py`.
- **The RDF round trip no longer loses field types.** `FieldType` has nine members; the ontology
  declared seven — `UUID` and `LIST` had no individual, and `add_enum_individual` emits nothing for
  an unmapped value, so a `UUID` or `LIST<STRING>` property round-tripped to an *untyped* field with
  no error raised anywhere. `Field.item_type` was never emitted at all, so even a declared `LIST`
  came back with no element type and could not satisfy `Field`'s own validator.

  `gf:UUID` and `gf:LIST` are now declared individuals, and the new `gf:itemType` object property
    (domain `gf:Field`, range `gf:FieldType`) carries a list's element type. A field bearing only an
    `item_type` no longer collapses to a bare string on the way back.

  The durable half is a test that is **exhaustive over `FieldType`** rather than over the members
    someone remembered: every member must have an individual, that individual must be typed and
    carry its `gf:enumValue`, and a manifest holding a property of every type must round-trip
    canonically equal. Silent-drop bugs in this layer do not raise, so exhaustiveness is the only
    thing that catches the next one.

  Ontology bumped to **1.6.0** (additive: two individuals, one property), with
    `graflo-context.jsonld` and the docs viz regenerated.

## [1.11.2] - 2026-09-02

### Added

- **`CanonicalMap`** (`graflo.architecture.evolution.canonical`) — a declared translation of one
  manifest's vocabulary into a canonical one, serving two moments of a union build from a single
  source of truth: `canonical_map_to_ops` turns it into unary rename/merge ops (property renames
  first, keyed by source class names; class merges only with `allow_merges=True`), and
  `validate_compose_against_canonical_map` cross-checks a `ComposeManifestsOp` against it *before*
  `compose_manifests` runs. The validator raises `ComposeCanonicalConflictError` on stale
  pre-canonical names in an equivalence (which compose's existence checks cannot see — they compose
  silently into the wrong union), on an `into` differing from the canonical `left`, on property
  equivalences that use retired or re-targeted attribute names, and on unacknowledged multi-class
  collapses (`allow_implicit_merge=True` states the intent); it warns when an acknowledged collapse
  turns an existing edge into a self-relation, since compose bypasses the unary guard. It
  deliberately re-checks nothing compose already raises on. This is a *user-declared* partial answer
  to compose's exact-string name matching; compose itself still consults neither `canonical_key` nor
  `same_concept`.
- **`AddResourceTransformsOp`** — the first evolution op whose primary effect is ingestion: it
  appends transform steps to named resources' pipelines (root level; actor type-priority ordering
  runs them before vertex extraction at that level) and optionally registers named transforms,
  colliding as loudly as compose does (same name with a different body raises; identical bodies
  dedupe). Steps may reference the registry via `call.use` — resolved against the existing registry
  union the op's own entries — or carry a fully inline `call`, which cannot collide by name.
  Applying it to a manifest without `ingestion_model` raises rather than silently dropping the op's
  entire effect, and the eager transform-module import surfaces a bad `module`/`foo` at apply time.
  Irreversible (there is no remove-steps op). The op vocabulary grows to 31.
- **`IdentityAlignment` + `alignment_to_ops`** (`graflo.architecture.evolution.alignment`) — a
  composer, not a mechanism: it states, for one canonical class, which canonical attributes carry
  cross-source entity equivalence (rows, in priority order), how each resource derives them from its
  raw doc fields (gating, normalization), a namespaced `local_key` fallback for records matching no
  row, and which retired side keys stay addressable — then emits only fundamental ops:
  `AddVertexPropertiesOp` → `AddResourceTransformsOp` → `ReplaceIdentityOp` (a priority funnel over
  canonical attributes only; `retire: keep`) → `AddSecondaryIdentitiesOp`. The division of labor is
  the point: a primary identity is a property of the class, so the funnel names only canonical
  attributes, while everything source-specific lives in the resource pipelines. `validate_alignment`
  (raising `AlignmentConflictError`) rejects unknown vertices/resources, targets colliding with the
  current primary identity, undeclared secondary fields — and, given the `CanonicalMap`s, derivation
  inputs written in canonical vocabulary, because renamed documents still carry their raw field
  names (property renames rewrite `vertex.from` maps, never `transform.call.input`).
- **`gated_normalized_key` and `tagged_key`** (`graflo.util.transform`) — the two derivation
  fundamentals behind conditional equivalence. `gated_normalized_key` normalizes and gates in one
  call: the normalized value when the gate field starts with a prefix, `None` otherwise; `None` is
  an empty value to identity digests, so a funnel branch listing the output field is skipped, and an
  empty prefix makes the gate always pass so both sides of an equivalence share one normal form.
  `tagged_key` namespaces a side-local key (`"f2"` → `"a:f2"`), keeping a class-level fallback
  identity side-agnostic while making cross-resource collisions impossible.
- **Example 19 — union of manifests with conditional equivalence** (`examples/20-manifest-union/`):
  pure source manifests, canonicalized with `canonical_map_to_ops`, validated, composed, then
  aligned via `alignment_to_ops` — records passing the gate fuse across sources, records failing it
  keep a namespaced local key and stay separate. Includes a `--stale-demo` run showing the validator
  failing loudly. Documented in the "Canonical maps" and "Identity alignment" sections of the
  manifest-evolution concepts page.

### Fixed

- `FunnelIdentityTarget` was missing from the `graflo.architecture.evolution` façade exports (every
  other identity target was there); importing it required reaching into `evolution.ops`.

## [1.11.1] - 2026-08-31

### Added

- **Schema inference works against any SQL engine SQLAlchemy can reflect**, not only PostgreSQL. The
  new `graflo.db.sql` package draws the line the old code never did: `SqlMetadataProvider` names the
  seven questions introspection asks — tables, columns, primary keys, unique columns, foreign keys,
  row counts, sample rows — and everything downstream is derived from the answers. PostgreSQL keeps
  its `pg_catalog` fast path by satisfying that protocol; `SqlAlchemyMetadataProvider` satisfies it
  for SQLite, MySQL, DuckDB, Snowflake, BigQuery or anything else with a dialect installed.

  `SQLInferenceManager` now takes any provider, so inferring from MySQL, SQLite or DuckDB needs only
    the dialect installed and a SQLAlchemy engine. Note this does *not* wire up the `DBType.MYSQL` /
    `DBType.SQLITE` enum members — those still have no config class and remain placeholders; you
    construct the engine yourself. Guide: [SQL schema
    inference](docs/guides/sql_schema_inference.md).

  The classification heuristics were lifted out of `PostgresConnection` unchanged, and it still
    exposes them as methods, now delegating. An equivalence suite points both providers at the same
    live PostgreSQL database and asserts they return the same graph — the only place the reflection
    path can be checked against a known-good one.
- **`Connection.vertex_address`** — how a backend addresses a vertex in an edge query. The default
  is the first identity field present, which is what every backend but NebulaGraph wants; Nebula
  overrides it to compose the VID from *all* identity fields, the way its write path already did.
  Traversal now resolves anchors and far endpoints through it.
- **An ingest suite for NebulaGraph** (`test/db/nebulas/test_ingest.py`) — Nebula was the only graph
  backend with no `define_schema` + `ingest` coverage in its own directory, so nothing checked that
  a real manifest survives the path every other backend is tested on. It runs the same `review`
  dataset as the FalkorDB, Memgraph and Neo4j suites, so its counts are directly comparable. Three
  separate bugs below were found by writing it.
- **`ConnectionCapability.SCHEMA_DDL`** and the matching `Connection.supports_schema_ddl` ClassVar.
  A backend with no migration emitter is now refused **by name, before a connection is opened**, and
  the error names the backends that do have one — so a caller can map it to a 501 instead of
  relaying an opaque driver error raised from inside an emitter. Declared on ArangoDB and Neo4j; a
  test pins the declaration against the executor's emitter registry so the two cannot drift.

  It says an emitter is registered — not that every operation is implemented, and not that applying
    to a *populated* target works. It does not, on any backend.
- **A first-write regression suite** (`test/db/test_first_write_guard.py`) asserting on every
  backend that `apply_target_schema(recreate=False)` refuses a populated target, and that
  `recreate=True` still succeeds. The guard protects a first write from clobbering a populated
  graph; migration inherits it by routing DDL through the same call, which is why migration cannot
  run against a real database today. Pinning it is what keeps the fix honest — migration needs its
  own entry point rather than a relaxed guard.
- **Adding a database backend** — the twelve registration points a new backend needs, the 19
  abstract methods grouped by concern, the capability flags, the traversal endpoint-name contract,
  and how to wire the test suites. Previously tribal knowledge: `contributing.md` said nothing about
  implementing a `Connection`.
- **PostgreSQL is now a graph export source.** `PostgresTargetWriteMixin` implements both
  `fetch_all_docs` and `fetch_all_edges`, but never declared `supports_graph_export`, so
  `ConnectionManager.flavors_supporting(GRAPH_EXPORT)` excluded it and `GraphEngine.migrate_graph()`
  refused it as a source. The capability is now declared, taking bulk export from three backends to
  four.
- **`GraphDBConfig`** (`graflo/connections/onto.py`) — an Ontotext GraphDB SPARQL endpoint,
  reachable through the existing source-side machinery. GraphDB is a standard SPARQL 1.1 server, so
  only the URL layout differs: queries at `<uri>/repositories/<repo>` and Graph Store operations at
  `<uri>/repositories/<repo>/rdf-graphs/service`, with `7200` as the default port.
  `SparqlEndpointConfig` grew two overridable hooks (`_query_path`, `_graph_store_path`) instead of
  hardcoding the Fuseki layout; Fuseki's own endpoints are unchanged.

  It is a `SparqlEndpointConfig` subclass, **not** a new `DBType` — SPARQL endpoints remain
    source-only, so this adds a vendor, not a backend.

### Changed

- **One type table for every dialect.** `PostgresTypeMapper` moved to
  `graflo.db.sql.types.SqlTypeMapper` and grew the spellings other engines use — `INT64`, `FLOAT64`,
  `BIGNUMERIC`, `NVARCHAR`, `tinyint`, `BYTES` and friends. Entries are appended and exact matches
  are tried before the substring fallback, so no existing name resolves differently; a test pins
  that PostgreSQL's own spellings are unchanged. `PostgresTypeMapper` remains as a subclass.

  An unrecognised type still becomes `STRING` with a warning rather than raising. Inference produces
    a draft for a modeller to correct, so refusing a whole database over one exotic column would be
    the wrong trade — deliberately the opposite of the write-side policy in `field_type_support`,
    where a wrong type corrupts data.
- **Reflection gaps degrade instead of aborting.** Constraint reflection is not uniform across
  dialects — a warehouse that does not enforce keys may not implement the call at all, and
  SQLAlchemy signals that by raising. `SqlAlchemyMetadataProvider` now treats an unimplemented
  reflection method as "none declared", which is the honest answer, and logs when a call fails
  outright. The consequence is stated rather than hidden: with no foreign keys, edge detection falls
  back to name-based inference, which is weaker on denormalised schemas.
- **`inference_utils` moved to `graflo.db.sql`.** Its heuristics are name-based and were never
  PostgreSQL-specific; leaving them under `postgres/` would have made the new package depend upwards
  on a single dialect.
- **`test/db/sql` is a registered suite.** `run-tests.sh` only ran the named per-backend
  directories, and `other-tests` ignores `test/db` wholesale, so a new directory there would have
  been collected by nothing.
- **NebulaGraph reports what it could not do.** Connect-time space selection and tag discovery
  swallowed every exception bare. Failing to select a space stays non-fatal (`define_schema` creates
  it) but is now logged; failing to *describe* a tag that `SHOW TAGS` just listed is logged at
  warning, because it leaves the tag with an empty property list and writes against it silently omit
  properties.
- **`ingest_atomic` targets the namespace field each flavor actually reads.** It set
  `conn_conf.database`, which Nebula and PostgreSQL accept and ignore — their namespace is
  `schema_name`. The shared ingest helper could therefore never drive those two backends, which is a
  large part of why Nebula had no ingest test.
- **One backend registry for the cross-backend test suites.** Five suites each carried their own
  `BACKENDS` list *and* their own flavor-to-config `if/elif` chain, so a new backend had to be added
  in five places and a per-backend setup fix applied only to whichever copies the author remembered.
  `test/db/backends.py` now holds `ALL_BACKENDS`, `config_for` and `backend_params`; a suite
  declares only which backends it covers, keeping its own reason for any it excludes. Opt-in markers
  are applied centrally, so a gated backend cannot be run unmarked by accident.
- **`load_reserved_words` is no longer TigerGraph-specific.** It was an early return on `db_flavor
  != TIGERGRAPH`; reserved-word sources are now a `_RESERVED_WORD_SOURCES` mapping of flavor to
  (subpackage, JSON keys). A backend joins by dropping `reserved_words.json` into its own subpackage
  and adding a row. Behaviour is unchanged: TigerGraph resolves the same 214 words, every other
  flavor an empty set.

### Removed

- **Dead package directories** `graflo/db/{connection,protocols,transports,grafeo}/` and
  `test/db/grafeos/`, plus the empty `graflo/db/postgres/heuristics.py`. None contained a single
  `.py` file — only stale bytecode from an abandoned protocol/transport split — and nothing imported
  them. The orphaned `docs/reference/db/postgres/heuristics.md` went with them; the
  `db/connection/*` reference pages stay, since those are deliberate "moved" redirects rather than
  module stubs.

### Fixed

- **NebulaGraph created its tags under the wrong names.** `define_vertex_classes` and
  `define_vertex_indexes` iterated logical vertex names, while reads, writes and `clear_data` all
  resolve through the db-aware `vertex_dbname`. Any manifest setting `vertex_storage_names`
  therefore declared tags nothing wrote to, and every ingest failed with `No schema found`. Both now
  resolve the storage name; `db_profile` lookups stay keyed on the logical name.
- **NebulaGraph silently created no indexes for untyped properties.** A tag index over a `string`
  column must carry a length, and the DDL asked `field.type == FieldType.STRING` to decide which
  columns those were — but an untyped field (and `DATETIME`, and `UUID`) also lands on `string`. So
  a manifest that declares properties without explicit types — the common case — produced `CREATE
  TAG INDEX` statements Nebula rejected as `Invalid param!`, and the rejection was logged at debug
  and discarded. The result was a graph with no indexes at all, where every filtered read failed
  with `IndexNotFound` for no visible reason. Index-column typing now asks the same question the
  column DDL answered (`is_nebula_string_field`), and a rejected index is logged at **warning** with
  the consequence spelled out.
- **NebulaGraph traversal returned empty for composite identities.** Anchor resolution took the
  first identity field as the vertex address, but Nebula's VID joins *every* identity field with
  `::`. A vertex identified by two fields resolved to a VID that exists nowhere, so
  `graph_neighbors` returned an empty container rather than raising — indistinguishable from a
  vertex with no neighbours. Fixed via `Connection.vertex_address`.
- **`docker/nebula`'s Graph Studio pointed at the wrong port.** `NEBULA_ADDRESS` used
  `${NEBULA_PORT}`, the *host*-side port, against the container hostname; graphd always listens on
  `9669` inside the network. Studio could not connect whenever the mapped port differed from the
  default.
- **FalkorDB's first-write guard never fired.** `_node_count()` probed the result object for
  `.data()` or iteration, but the driver's `QueryResult` exposes neither — it returns rows under
  `result_set`, the way every other query in that class already reads them. So the count was always
  `0`, and `apply_target_schema(recreate=False)` silently accepted a populated graph instead of
  raising `SchemaExistsError`. Found by the new first-write suite, which is the case for asserting a
  guard rather than trusting it.
- **Unrecognised edge rows were dropped from traversal in silence.** `normalize_edge_row` matches
  endpoint columns against a union of known names; a backend emitting some other name resolved to no
  endpoints and had its rows discarded, which reads as "no neighbours" rather than as a fault. It
  now logs once per unrecognised row shape, naming the columns it saw and the names it expected.
- **Exported edge endpoints from PostgreSQL were unresolvable.** Edge tables store the endpoint's
  *first identity field* value in `source_id`/`target_id`, but `fetch_all_edges` returned it keyed
  as `{"id": ...}`. `DBWriter` resolves endpoints on `identity_fields[0]`, so unless a vertex's
  identity happened to be literally named `id`, every exported edge silently matched nothing.
  Endpoints are now keyed by the real field name, the edge table's own surrogate `id` no longer
  leaks in as an edge property, and `relation` is carried on the weight as the Arango exporter
  already did.

  `GraphEngine._export_graph_container` now passes `match_keys_source` / `match_keys_target` —
    parameters the `Connection.fetch_all_edges` signature already declared and no caller supplied.
- **NebulaGraph 5.x reported every failed statement as a success.** `NebulaV5Adapter.execute` never
  called `ResultSet.raise_on_error()`, and `NebulaResultSet.is_succeeded()` returned a hardcoded
  `True` for v5, so errors were discarded in full. `raise_on_error()` is now invoked before the
  result is wrapped. Separately, `rows_as_dicts()` called `as_primitive()`, which `nebula5-python`'s
  `ResultSet` does not define — v5 now uses `as_primitive_by_row()`.

  Both paths remain **experimental and unverified**: NebulaGraph 5.x ships no open-source server
    image, so nothing here is covered by a test, and most builders in `nebula/query.py` still emit
    nGQL rather than GQL. Connecting with the v5 adapter now logs an explicit warning saying so.
    NebulaGraph 3.x is the supported target.

## [1.11.0] - 2026-08-30

### Added

- **Declared naming conventions** (`graflo/architecture/schema/naming.py`, `GraphMetadata.naming`).
  A schema may now record how it spells the identifiers it invents: `vertex_case`, `relation_case`,
  `property_case` and `singular_vertex_names`. Defaults are GraFlo's canonical convention — singular
  PascalCase vertex types, camelCase relations, camelCase properties.

  Purely descriptive, like `semantics:`: nothing in identity, storage naming or ingestion consults
    it. Its audience is the next author — human or agent — extending the schema, who would otherwise
    infer the convention from the names and usually infer it wrong.

  `property_case` carries an obligation the other two do not. **A property name binds to a key in
    the source document**, so any value other than `preserve` requires emitting the rename that
    `NamingConvention.rename_map()` computes; without it the schema declares `customerEmail` while
    the document still holds `customer_email`, and the column populates with nothing, silently.
- **Conversion and cross-convention identity** — `convert()` restyles an identifier without being
  told its current style (`split_words` recovers the words from any of them, so conversion cannot be
  told the wrong origin), and `canonical_key()` / `same_concept()` decide whether two names denote
  one concept. **Merges must compare on those**: composition matches by name, so a PascalCase
  manifest merged with a snake_case one otherwise yields `Customer` and `customer` as unrelated
  types with the data split between them and nothing raising.

### Changed

- **Example manifests adopt the declared relation convention** — `is_child_of` → `isChildOf`,
  `is_parent_of` → `isParentOf` (example 12), `issued_by` → `issuedBy` (example 16), with their
  scripts, READMEs, docs pages and example 16's committed backend artifacts (whose filenames encode
  the relation).

  Examples **7** and **11** are deliberately left in snake_case: their relation names come from a
    `relation_type` column in `relations.csv`, not from the manifest. A name the data supplies is
    not one the schema invented, so the convention no longer governs it — the same reason
    `property_case` defaults to `preserve`. Restyling those would mean rewriting sample data to
    match a cosmetic preference.
- **Ontology 1.4.0 → 1.5.0.** `gf:NamingConvention`, `gf:NameCase` with six individuals,
  `gf:hasNamingConvention`, `gf:vertexCase`, `gf:relationCase`, `gf:propertyCase`,
  `gf:singularVertexNames`, plus JSON-LD context terms and a round-trip test. Unlike
  `gf:semanticIri` these carry `rdfs:domain`: that property is domain-free because it attaches at
  four points and no single domain is true of it, while the naming block attaches at exactly one —
  and the domain is what lets the docs viz reach `gf:NamingConvention` rather than leaving it
  outside every derived block.

  A parametrised test asserts every `NameCase` member has an individual and survives the round trip,
    because `add_enum_individual` emits *nothing* for an unmapped value — the mechanism by which
    `FieldType.UUID` and `LIST` came to be dropped unnoticed.

## [1.10.5] - 2026-08-08

### Added

- **`MergeVerticesOp` reports what it does to ingestion.** Merging is a schema edit with runtime
  consequences the manifest diff does not show: an edge whose endpoints both land on `into` becomes
  a self-relation, and assembly then merges on the union of both endpoint key sets — fusing rows
  that were separate nodes. A resource level producing the merged type more than once fuses them the
  same way. Both are now **errors**, unlocked by `allow_self_relations` / `allow_row_fusion` on the
  op; a merged identity that is a union of disjoint source keys, and vertex pairs that gain a second
  relation, are logged as warnings.
- **`ops_reaching_ingestion` / `INGESTION_REWRITING_OPS`** — which ops rewrite `ingestion_model`,
  with a test asserting every op in the vocabulary is classified.

### Changed

- **Test suites bound their own runtime.** `pytest.ini` gains `faulthandler_timeout` and
  `pytest-timeout` (`timeout_method = thread`, since a deadlocked C-level lock ignores signals), so
  a hang now produces an all-thread stack dump instead of an indefinite silent stall. `run-tests.sh`
  wraps each job in `timeout` (`SUITE_TIMEOUT`, default 1800s) and reports an interrupted suite
  distinctly from a failed one. The `[tool.pytest.ini_options]` block in `pyproject.toml` was dead
  config — pytest reads `pytest.ini` first when both exist — and has been removed in favour of the
  file that was actually in effect.
- **Live TigerGraph tests are gated behind `--run-tigergraph`.** GSQL schema DDL costs 15–40s per
  graph, which made TigerGraph ~96% of the suite's wall-clock while every other backend finished in
  seconds; a full `./run-tests.sh` went from ~255s to ~37s. The gate follows the existing
  `--run-nebula` idiom and covers the five `test/db/tigergraphs/` modules that need a live instance
  plus the `[tigergraph]` params of the cross-backend suites — the twelve TigerGraph *unit* test
  modules still run by default. This retires the `slow` marker, which was declared but never gated
  and so had never skipped anything.
- **Docs: the parallelism model is now documented.** New concept page **Parallelism**
  (`docs/concepts/ingestion/parallelism.md`): the four concurrency levers, which knob to turn for
  which bottleneck, the configurations graflo serializes on purpose, and the `dynamic_edges`
  discovery-pass-then-freeze workflow. `IngestionParams.cast_executor` / `dynamic_edges` /
  `max_in_flight_batches` field descriptions rewritten in plain language (`dynamic_edges` previously
  had none); the stale performance section in *Migration and practices* corrected.
- **Casting no longer dispatches one thread hop per document.** `DocumentCaster` created an
  `asyncio.to_thread` task per document — ~81 µs of overhead each, against ~140 µs of actual casting
  — behind a semaphore that serialized them at the default `n_cores=1`. Work is handed to a worker
  one contiguous slice at a time instead: **378 → 125 µs/document** on a 10k batch at default
  settings, a 3.0x improvement, with per-document error reporting and ordering unchanged.
- **`IngestionParams.n_cores` no longer means three different things.** It set the data-source
  fan-out, the per-document cast semaphore *and* the DB-write concurrency at once, so the default of
  1 quietly serialized DB writes — the one place concurrency actually pays. Now:
  `max_concurrent_db_ops` (default **8**) bounds concurrent writes, `max_concurrent_sources`
  (defaults to `n_cores`) bounds source fan-out, and `n_cores` sizes cast workers.
- **`IngestionParams.cast_executor`** (`auto` | `inline` | `thread` | `process`) — `process` casts
  in worker processes, the only mode that uses more than one core. Workers rebuild their own
  `ResourceRuntime` from serialized config, so only documents cross the boundary. Workers now also
  **fold and filter their own chunks** (`GraphContainer.from_docs_list` is an associative,
  order-preserving concat, so chunk-wise folds concatenated in order are byte-identical), which
  removes the serial parent-side remainder that used to cancel the gain: end-to-end casting measures
  **2.6x at `n_cores=4`, 3.2x at 8** on a real transform-heavy resource. `auto` therefore picks
  `process` when `n_cores > 1`, `dynamic_edges` is off, and the batch is large enough to amortize
  transfer; `n_cores=1` (the default) keeps casting in process, unchanged. Resources using
  `dynamic_edges` always stay in process — those registrations mutate shared config mid-cast and
  would be invisible to the parent — and their fallback path is now single-threaded too (it used to
  fan out over threads, racing the same mutation).
- **Batches of one data source are pipelined.** The consumer loop awaited each batch's cast **and**
  write before pulling the next, so the DB sat idle during casting and the CPU sat idle during
  writes. Up to `IngestionParams.max_in_flight_batches` (default **2**) batches are now in flight
  per source — casting batch N+1 overlaps writing batch N. Configurations where batch order is
  semantic are detected and forced serial automatically (`graflo/hq/concurrency_gate.py`):
  `dynamic_edges`, native bulk sessions, `extra_weights` (DB read-modify-write), blank vertices
  (positional pairing), secondary-identity edge endpoints (resolved against DB state), and the
  graflo file backend. Error contract unchanged: the first failure propagates bare (no
  `ExceptionGroup`), siblings and the producer are cancelled.
- **One `DBWriter` per ingest run instead of one per batch** — `schema.resolve_db_aware` (deep copy
  + identity index recompile) now runs once per run, and `max_concurrent_db_ops` is a run-wide bound
  instead of per-batch.
- **Data sources of one resource fan out; resources stay ordered.** File connectors already expand
  to one source per file; those shards now process concurrently (`max_concurrent_sources` defaults
  to `min(4, sources in the resource)` instead of `n_cores`, i.e. 1). Resource *declaration order*
  is preserved with a barrier between resources — later resources may depend on earlier ones'
  database state (edges over another resource's vertices, secondary-identity resolution, extra
  weights).
- **`DBWriter._resolve_blank_edges` no longer blocks the event loop** — an O(blank × edges × rows)
  Python loop was called directly from `async def`, stalling the batch prefetch it was meant to
  overlap with.
- **Docs**: the performance page claimed `n_cores` used multiple cores. It did not; there was no
  multiprocessing anywhere in the library.

### Fixed

- **Cast worker pools could deadlock on a lock inherited from `fork`.** `DocumentCaster` built its
  `ProcessPoolExecutor` with the platform default start method, which on Linux is `fork`. Pools are
  created lazily *mid-run*, on the event-loop thread, while `asyncio.to_thread` workers are
  concurrently casting and writing — so a child could inherit `_VERTEX_ACTOR_CREATE_LOCK` or a
  `logging` handler lock already held, and permanently locked. It then deadlocked on its first log
  call inside `init_worker`, and the parent blocked forever in the `asyncio.gather` over the
  executor futures, and again in `close()`. The pool now uses an explicit `spawn` context: workers
  start from a clean interpreter, so no lock crosses the boundary. `init_worker`/`cast_chunk` were
  already module-level and `CastSpec` already picklable, so nothing else changed; the extra
  per-worker graflo import is what the existing LRU pool cache already amortizes.
- **A gate-serialized resource could still fan its sources out.** The serial gate covered batches
  but not `max_concurrent_sources`, so a `dynamic_edges` (or `extra_weights` / bulk /
  graflo_backend) resource with several files would run sources concurrently — sharing one
  `ResourceRuntime` across threads, exactly the race the batch gate prevents. Source fan-out now
  consults the same gate (an explicit `max_in_flight_batches=1` still only affects batches).
- **A rename could silently merge two vertex types into one.** `RenameVerticesOp({A: A2, B: A2})`
  rewrote both definitions to the same name, and nothing objected: `VertexConfig._vertices_map` /
  `EdgeConfig._edges_map` are built last-wins, so the shadowed definition still serialized while
  every lookup saw only the survivor. On a four-vertex manifest that silently dropped two vertices'
  properties, created a self-loop, and left the pipeline reading fields the merged type no longer
  had — through `finish_init()`, `manifest_hash`, and `strict_references` without a word.
  `Rename{Vertices,Relations,Resources}Op` and `RenameHints` now reject a non-injective map and name
  `MergeVerticesOp` / `MergeEdgesOp` instead, mirroring the guard `RetargetEdgesOp` already had.
  `VertexConfig` and `EdgeConfig` reject duplicate names outright, as `IngestionModel` already did
  for resources and transforms.
- **Renames never checked that their sources existed.** A typo applied as a silent no-op and was
  still recorded as a real change by the revision machinery. Unknown sources, and targets colliding
  with a type that is staying put, are now errors.
- **Chained relation renames corrupted the db profile.** The map was applied to `db_profile` twice —
  once inside the shared payload rewrite, once again afterwards — so `{r1: r2, r2: r3}` took the
  profile to `r3` while the schema stopped at `r2`, surfacing as `EdgePhysicalSpec references
  undeclared edge`. Applied once now.
- **Edge inference dropped a relation when a vertex pair had two.** `assemble_edges` tracked emitted
  edges by `(source, target)`, discarding the relation, so a second declared relation between the
  same pair was skipped by iteration order. Explicit edge actors still suppress inference for their
  pair — that part was intentional and is unchanged.
- **Rename and merge left vertex references behind.** Rename did not rewrite
  `Resource.merge_collections`; *neither* rewrote `edge.vertex_weights[].name`, which is a vertex
  name that `collect_vertex_names_from_pipeline` counts. Merging a `vertex_router` collapsed
  `vertex_from_map` last-wins, silently discarding one source's column mapping — the routed columns
  then never being read. The maps are unioned now, and a genuine per-field conflict is reported.
- **Concurrent Cypher upserts could duplicate nodes.** Cypher `MERGE` is check-then-create per
  transaction — without a uniqueness constraint, two concurrent writers merging the same key can
  *both* create. With writes now overlapping (in-flight batches, source fan-out), `DBWriter` takes a
  per-collection lock for the Cypher family (Neo4j, Memgraph, FalkorDB and any flavor not known
  concurrency-safe); Postgres `ON CONFLICT`, Arango `UPSERT … {exclusive: true}`, TigerGraph and
  Nebula keyed upserts stay fully concurrent.
- **A failed data source was silently swallowed in the multi-source path.** `process_with_queue`
  logged the exception and stopped its worker; the run then reported success. Errors now propagate
  and cancel the sibling source workers.
- **Vertex dedup broke on NaN across process boundaries.** `pick_unique_dict` compared floats with
  `==`; `NaN != NaN`, so dedup only worked by accident of the `np.nan` singleton's object identity —
  which a pickle round-trip (cast worker processes) silently destroys. NaN now normalizes to a
  marker, so dedup follows value semantics everywhere.
- **`ConnectionManager` mutated the shared `DBConfig`** when `working_db` was set; it now operates
  on a copy, so a config shared across concurrent managers cannot leak a database override.
- **`VertexRouterActor` lazily built child actors without synchronization** — racy once sibling
  batches cast on worker threads; creation is now locked (module-level lock, since actor trees are
  deep-copied).
- **`DocumentCaster` tore its process pool down whenever the resource changed** — concurrent sources
  with different resources thrashed pool startup (a full graflo import per worker). Pools are now
  kept per `(resource, workers)`, LRU-bounded at 4, behind a lock shared with the spec cache.
- **`graflo ingest` raised `TypeError` on every invocation.** `--n-threads` was removed from
  `IngestionParams` but its `click.option` was left behind, so Click always passed an argument the
  callback did not accept. The option is gone and `--batch-size` now takes its default from
  `IngestionParams` rather than drifting from it.

## [1.10.4] - 2026-08-06

### Added

- **Bounded schema context** (`graflo/architecture/schema/context/`) — Introduced a navigable,
  budgetable schema graph context to allow scoped schema access for agents without exposing the
  entire schema.
  - Added `SchemaGraph` adjacency index, exposing `out_edges`, `in_edges`, `degree`,
    `schema_neighbors(vertex_type, hops, direction)`, and `relations_between(a, b, max_len)` for
    efficient adjacency lookups without full-schema scans.
  - Defaulted `schema_neighbors` to `EdgeDirection.ANY` to comprehensively capture adjacent vertex
    types. Undirected edges (`directed: false`) are traversed bi-directionally to match
    instance-plane behavior.
  - Added `subschema(schema, seeds, budget=...)` which returns a valid standalone `Schema` and an
    `ElisionReport` tracking omitted elements. Seed vertices are guaranteed to be preserved; budget
    overruns for seed vertices are explicitly reported rather than silently trimmed.
  - Added measured budget constraints via `BudgetAccounting`, which tracks both estimated costs and
    exact `serialized_chars` of the assembled subschema slice to facilitate precise downstream token
    budgeting.
  - Implemented local-signal ranking (hop distance, degree, identity mode, property count, index
    presence) with deterministic tie-breaking by name. Blank vertices are ranked last due to the
    absence of natural keys.
  - Introduced `SchemaCard` to provide high-level summaries (counts, hub types, entry points with
    natural identity and secondary indexes, identity-mode histograms, and relation vocabularies)
    using bounded lists to ensure stable summary sizes.
- **`semantics` block** on `GraphMetadata`, `Vertex`, `Edge`, and `Field` — Optional anchoring
  fields for external vocabularies (`iri`, `exact_match`, `synonyms`, and `unit` on fields).
  Leverages distinct `Semantics` and `FieldSemantics` types to enforce schema-level validation
  (e.g., preventing `unit` on vertices).
- **Meta-ontology `1.4.0`** — Added `gf:semanticIri` and `gf:unit` properties, leveraging standard
  `skos:exactMatch` and `skos:altLabel`. Properties are declared without `rdfs:domain` to support
  multi-class attachment and ensure clean visualization grouping. Mirrored in
  `graflo-context.jsonld` and `rdf/namespace.py`.
- **`architecture/schema/projection.py`** — Added a Layer 2 (L2 Schema/Query layer) endpoint-closure
  kernel (`select_induced`, `project_db_profile`, `build_subschema`) accessible by both manifest
  projection and schema context.
- **`Connection.graph_neighbors`** — Implemented bounded multi-hop traversal returning a uniform
  `GraphContainer` across all supported backends.
  - Provided a default breadth-first traversal implementation (`db/traversal.py`) composing
    `fetch_edges` and `fetch_docs` to enable multi-hop traversal on all backends. ArangoDB, Neo4j,
    and FalkorDB override this with optimized native single-query traversals.
  - Optimized native overrides resolve backend-specific driver differences, such as missing endpoint
    references in Neo4j/FalkorDB relationships and logical identity mismatches in ArangoDB
    collection keys.
  - Resolved direction dynamically per-edge (undirected edges are followed bidirectionally) and
    added pre-query direction compatibility validation via `assert_direction_supported`.
  - Added `edge_query_name` to resolve the precise relation identifier required by each backend's
    read path (e.g., collection name in ArangoDB, relation type in Neo4j/Nebula, and derived table
    name in PostgreSQL).
  - Restricted traversal reads to `fetch_edges`/`fetch_docs` (avoiding direct `Connection.execute`
    calls) to prevent raw-query passthrough.
- **`cypher_rel_pattern` support for variable hops** — Added `min_hops`/`max_hops` parameters
  (rendering e.g., `-[r:T*1..3]->`) for Neo4j, Memgraph, and FalkorDB. Unbounded and zero-length
  quantifiers raise errors to prevent full-graph scans.
- **PostgreSQL read operations** — Implemented `fetch_edges` and `aggregate` support. `fetch_edges`
  queries `source_id`/`target_id` utilizing indexes, supporting bidirectionality via `UNION` with
  self-loop deduplication. `aggregate` maps standard functions (`COUNT`, `MAX`, `MIN`, `AVERAGE`) to
  SQL with optional grouping.
- **GraFlo File Backend `fetch_edges`** — Implemented two-way edge lookups using a lazily built,
  bounded in-process adjacency index.
- **Granular backend capabilities** — Introduced `supports_graph_read` and
  `supports_schema_introspection` capability flags to decouple basic read/introspection capabilities
  from full graph exports.
- **Traversal conformance suites** — Added query-shape unit tests
  (`test/db/test_traversal_queries.py`) and cross-backend end-to-end integration tests
  (`test/db/test_traversal_e2e.py`) verifying normalized query behavior across six backends (Neo4j,
  ArangoDB, Memgraph, FalkorDB, PostgreSQL, and Nebula).
- **Schema Introspection** — Extended `introspect_graph_schema` across all eight supported backends.
  Unified schema inference logic within `GraphSchemaInferencer` using a backend-produced
  `GraphIntrospectionResult`.
  - Consolidated Cypher-based introspection for Neo4j, Memgraph, and FalkorDB into a shared module
    (`db/cypher/introspection.py`), resolving row-shape differences at the driver level and
    implementing fallback scanning mechanisms for restricted environments.
  - Added schema-defined type introspection for NebulaGraph using native DDL commands (`SHOW TAGS`,
    `DESCRIBE TAG`, etc.), with edge endpoint tags determined via bounded sampling.
  - Added full DDL recovery for TigerGraph via `parse_show_vertex_ddl` and `parse_show_edge_ddl`,
    mapping attributes, declared types, `PRIMARY_ID`, and undirected/directed relations directly to
    the Schema model.
  - Implemented graph shape introspection for PostgreSQL by reading the layout from
    `information_schema` and mapping standard edge table conventions.
  - Added metadata fields (`property_types`, `directed`, `sample_limit`) to
    `GraphIntrospectionResult` and introduced `Connection.schema_introspection_is_sampled` to
    distinguish complete DDL schemas from sampled schemas.
  - Ensured sampling-based backends default to directed edges to prevent unverified undirected
    configurations from widening generated queries.
  - Added end-to-end introspection testing (`test/db/test_graph_introspection_e2e.py`) to verify
    schema-recovery round-tripping across live backends, handling backend-specific limitations
    (e.g., missing relation names in ArangoDB or undeclared property types in Cypher) explicitly.
- **`architecture/query/`** — Introduced Layer 2 (L2 Schema/Query), DB-agnostic read contract
  objects, including `QueryCaps`, `NodeQuery`, `NeighborQuery`, `TraverseQuery`, `AggregateQuery`,
  and `QueryResult`.
  - Enforced query constraints against the module-level `HARD_CAPS` rather than a mutable query
    model field, ensuring secure policy limits via `narrowed(policy_caps)`.
  - Implemented strict bounds validation in `narrowed()` to raise errors on explicitly requested
    out-of-bounds parameters while safely clamping default parameters.
  - Added `caps_hit` metadata to `QueryResult` to provide reliable truncation signaling.
  - Isolated the `query` package from `db` dependencies to maintain a pure Layer 2 (L2) DB-agnostic
    contract, validated via layer-conformance AST tests.
- **`Connection.traverse`** — Implemented a multi-seed form of `graph_neighbors` that merges query
  seeds into a single, deduplicated `GraphContainer`.
- **Neo4j `aggregate` support** — Implemented standard aggregation functions (`COUNT`, `MAX`, `MIN`,
  `AVERAGE`, `SORTED_UNIQUE`) for Neo4j.

### Changed

- **`Schema.resolve_db_aware` safety** — Prevented mutation of the primary schema's `db_profile`
  during database-aware resolution, ensuring thread-safe reads by returning a resolved copy when the
  database flavor differs.
- **Strict configuration validation** — Updated `Vertex` and `VertexConfig` schemas to forbid
  unknown/extra keys (`extra="forbid"`) to prevent silent data loss during round-trip serialization.
  Added descriptive errors to guide deprecated fields to their new nested locations.
- **Projection decoupling** — Refactored `compute_projection` to delegate to the Layer 2 (L2) schema
  projection kernel, returning a `SubschemaSelection` and removing the deprecated `ProjectionPlan`
  model to preserve architectural layer separation.
- **Connection capabilities** — Replaced `open_graph_connection` with `open_read_connection(config,
  *, require: ConnectionCapability)` to allow finer-grained connection validation based on specific
  operational requirements (e.g., introspection vs full export).

### Fixed

- **Test execution** — Added a sequential `db-cross-backend` test runner job to ensure cross-backend
  test suites (edge direction, introspection, identity, traversal) run reliably after per-backend
  parallel suites to prevent state/namespace collisions.
- **Enum parameter passing** — Fixed a bug where query direction was passed to backend drivers as a
  raw string under `use_enum_values=True`. `NeighborQuery.edge_direction` and
  `AggregateQuery.aggregation` now correctly pass typed enum members.
- **Filter expressions in `Connection.aggregate`** — Allowed direct ingestion of pre-built
  `FilterExpression` objects, matching the signature of `fetch_edges` and avoiding dictionary
  round-trips on Cypher backends.
- **ArangoDB introspection** — Fixed collection type classification to support both string
  identifiers (`"document"`/`"edge"`) and integer constants returned by different python-arango
  driver versions.
- **PostgreSQL table cleanup** — Fixed a resource leak where freestanding edge tables were left
  orphaned after partial schema deletion (`delete_graph_structure(vertex_types=...)`). Edge tables
  are now explicitly resolved and dropped during vertex teardown.
- **`_dict_to_field` preservation** — Fixed a bug where `_dict_to_field` dropped custom/new fields
  during manual dictionary mapping. The function now delegates directly to `Field.model_validate`,
  ensuring that strict validation and fields like `semantics` are preserved.

## [1.10.3] - 2026-08-03

### Added

- **RDF connector mappings** — Added `gf:APIConnector`, `gf:KafkaConnector`, and corresponding
  `gf:ApiSource` / `gf:KafkaSource` definitions to `graflo.ttl` and the JSON-LD context to align the
  RDF ontology with the schema's connection model.
- **Edge direction support** — Added an `EdgeDirection` parameter (`OUT`, `IN`, `ANY`) to
  `Connection.fetch_edges` across all compatible backends. Query anchors (`from_type`/`from_id`) are
  mapped dynamically based on the edge definition and the schema's direction settings.
  - **ArangoDB** — Implemented bidirectional traversal querying using native index mapping.
  - **Neo4j / Memgraph / FalkorDB** — Leveraged a unified pattern builder
    (`graflo.db.cypher.cypher_rel_pattern`) to dynamically render directed and undirected Cypher
    relationship patterns.
  - **NebulaGraph** — Implemented bidirectional traversal emitting native `GO ... REVERSELY` and
    `BIDIRECT` clauses, mapping endpoints consistently using the standard `$$` target identifier.
  - **TigerGraph** — Supported undirected types natively and resolved declared `reverse_edge`
    structures for reverse queries, raising `UnsupportedEdgeDirectionError` on incompatible directed
    edge configurations to prevent partial/invalid results.
  - **PostgreSQL** — Added target index creation to `define_edge_indexes` to index `target_id`
    columns, optimizing incoming edge query paths.
  - Verified edge direction query patterns end-to-end against ArangoDB, Neo4j, Memgraph, FalkorDB,
    and Nebula integration suites.
- **Edge direction capability matrix** — Introduced `graflo/db/edge_direction_support.py` defining
  standard cost/support tiers (`ReverseTraversalCost`) for looking up edges from target endpoints
  across different database backends.
  - Added advisory logging via `Connection.report_edge_direction_support` to output diagnostics
    regarding target database support for undirected schema attributes without rejecting valid
    manifests.
- **Meta-ontology `1.3.0`** — Introduced `gf:edgeDirected` as a first-class boolean property on
  `gf:Edge` to declare edge direction explicitly. Maintained backward compatibility for legacy
  serialized payloads containing `gf:edgePayload`. Mirrored in `graflo-context.jsonld` and
  `rdf/namespace.py`.

### Changed

- **Deterministic ontology visualization** — Redesigned the ontology visualization rendering engine
  (`docs/_build/scripts/ontology_viz/`) to use hierarchical, deterministic, left-to-right column
  mapping. This removes unstable layout simulation and increases the view scale in standard embeds.
  - Ranked visual elements by composition (object-property domains and ranges) in addition to
    taxonomy.
  - Grouped classes into visual blocks derived dynamically from the ontology structure, using the
    root domains of `gf:GraphManifest` as seeds (`gf:Schema`, `gf:IngestionModel`, `gf:Bindings`).
  - Hidden `gf:GrafloArtifact` from the default visual graph to reduce visual clutter and highlight
    active sub-taxonomies, while maintaining it in the search indices and details views.
  - Set taxonomy-only as the default layout filter and deduplicated subclass edges.
  - Added support for dark-mode synchronization matching the primary documentation theme.
- Docs: `Edge.directed` states its contract: an assertion about the *model* (endpoint order carries
  no meaning), honoured by each backend to the extent it can, mutually exclusive with
  `EdgePhysicalSpec.reverse_edge`. The module docstring carries the per-backend table. Also records
  a known gap — `identities` keys resolve `source` / `target` positionally even on an undirected
  edge, so `(a, b)` and `(b, a)` still count as two keys; canonical ordering is roadmap **(15)**.

### Fixed

- **RDF Connector round-tripping** — Fixed a `KeyError` in `ManifestRdfSerializer` when processing
  API or Kafka connectors by registering them within `ns.CONNECTOR_CLASSES` and
  `BOUND_SOURCE_KIND_INDIVIDUALS`. Added static verification checks to prevent serialization drifts.
- **Datatype properties in ontology viz** — Fixed a rendering issue where datatype properties
  ranging over `xsd:*` were omitted. They are now displayed on their respective domain classes, with
  domain-less properties grouped as `sharedProperties`.
- **Ontology enumeration classification** — Fixed enumeration classification in the visualization to
  be structural (detecting declared individuals) rather than relying on class name heuristics.
- **Documentation synchronization** — Updated the identifier table in
  `docs/concepts/schema/ontology.md` to display the current ontology version and added unit tests to
  prevent future version drift.
- **Memgraph edge lookup** — Fixed a `TypeError` in Memgraph's `fetch_edges` caused by incorrect
  driver column metadata extraction from `mgclient.Column` objects. Added robust handling for
  distinct driver response patterns.
- **`merge_edge_pair` dropped `directed`** — it rebuilt the `Edge` field by field and omitted the
  flag, so merging two undirected edges onto one `EdgeId` produced a *directed* edge, which then
  gained a synthesized inverse from `AddInverseEdgesOp` — duplicating the relationship the flag
  exists to keep single. Merged edges now take `a.directed and b.directed` — undirected wins, being
  the weaker assertion and the one whose loss corrupts a graph.

## [1.10.2] - 2026-07-31

### Added

- **Identity funnel** — Implemented `Vertex.identity_funnel` providing ordered fallback branches for
  synthetic entity ID resolution. The winning branch is determined based on field presence; supports
  `include_branch_id` (default true) to prevent collisions. Restricts digests to `sha256` and
  isolates funnel configurations from `hash_identity_properties` to preserve legacy digest
  compatibility. Models are in `architecture/schema/identity_funnel.py` and helpers in
  `architecture/schema/identity_digest.py`. Runnable walkthrough: `examples/17-identity-funnel/`,
  docs in `docs/concepts/schema/vertex_identity.md`.
- **`mode: funnel` on `ReplaceIdentityOp`** — Added `FunnelIdentityTarget` to the `to:`
  discriminated union, allowing identity funnels to be defined as evolution operations. Diffs are
  calculated structurally over the funnel branches, emitting a `REKEY_VERTEX` operation at critical
  risk when updated. Exposed funnel policies via `Vertex.has_identity_funnel` and
  `VertexConfig.identity_funnel_vertices`.
- **Cross-resource identity discovery** — Added algorithmic cross-resource identity discovery
  (`graflo/db/cross_resource_identity.py`) to infer shared identity policies (natural, composite,
  funnel, or hash) and field mappings across multiple sampled resources. The deterministic inference
  engine runs over `SourceSample.samples_by_resource` directly, utilizing declared primary/foreign
  keys as ground truth. Proposals are applied via the explicit `apply_proposal_to_vertex` helper.
  - **Proposal-only design** — Column alignment uses fuzzy signals (name similarity, value overlap),
    while key identification is determined via exact equality check after normalization and
    bootstrap resampling.
  - **Resource-isolated uniqueness** — Evaluates key uniqueness per-resource rather than across
    pooled records, reporting `uniqueness_by_resource` and `shared_key_values`.
  - **Independent overlap scoring** — Computes value overlap independently from name similarity to
    avoid name differences vetoing high-value overlaps.
  - **Decoupled strategy models** — Isolated `CrossResourceStrategy` from `IdentityStrategy` and
    mapped it at the proposal boundary.
- **Graph operation revision chains** — Introduced content-hashed, replayable change sets over
  `GraphManifest` in `architecture/evolution/`. Employs a forward chain model with rollback achieved
  via base-state replay.
  - **YAML Serialization Codec** — Implemented `TypeAdapter` for heterogeneous `RevisionOp` lists
    and added automated round-trip validation tests for all 29 revision operations, verifying
    serialization outputs structurally.
  - **Automated Diffing** — Added `diff_manifests(base, target, hints=...)` returning replayable
    revision operations and validation warnings. Verified against the replay invariant
    (`manifest_hash` equality) via `diff_manifests_verified`. Resolves rename ambiguity via explicit
    `RenameHints` rather than heuristic inference.
  - **Inverse Operations** — Implemented `invert_op` supporting exact inversions for the reversible
    operation subset, validated via content hashing.
  - **Revision Management** — Implemented `Revision` models and a `RevisionChain` validator
    enforcing hash-linked linearity. Added `apply_revisions`, safe base-replay downgrades via
    `downgrade_to`, and a local disk store at `FileRevisionStore` (`.graflo/revisions/`).
  - **Revision CLI** — Added `new`, `apply`, `history`, `verify`, and `downgrade` subcommands.
  - **Hashing Migration** — Relocated `manifest_hash` helpers to `architecture/evolution/hashing.py`
    to prevent circular imports from the `migrate` layer, maintaining legacy backward compatibility
    re-exports in `migrate.io`.
- **Empty vertex-index entries are pruned in `Schema.finish_init`.** Pruned empty vertex-index
  entries in `Schema.finish_init` to ensure consistent content-hashing across structurally identical
  manifests.
- **Shared inference helpers are now importable** — Exposed previously private inference helpers in
  `db/identity_inference.py` (including `column_values`, `eligible_columns`, `minimize_key_fields`,
  `greedy_unique_key`, and `prepare_inference_samples`) to allow cross-resource identity inference
  to reuse them.
- **SourceSample rejects duplicate resource names.** Updated `SourceSample` validation to enforce
  uniqueness on resource names inside `samples_by_resource` mappings.
- **Meta-ontology `1.2.0`** — `gf:IdentityFunnel` / `gf:IdentityBranch` classes,
  `gf:hasIdentityFunnel`, `gf:hasIdentityBranch`, `gf:hasBranchCondition`, `gf:funnelDigest`,
  `gf:funnelIncludeBranchId`, `gf:branchId`. Branch order is carried by `gf:artifactIndex` rather
  than triple order, because branch order decides the key. Mirrored in `graflo-context.jsonld` and
  `rdf/namespace.py`; `docs/assets/graflo-ontology-viz/` regenerated.

### Fixed

- **Hash-identity vertices are no longer collapsed and dropped during casting.** Fixed vertex
  casting in hash-identity mode to prevent incorrect document merging and drop behaviors by
  computing digest identities at assembly time.
- **Identity funnels survive renames and merges.** Ensured identity funnels survive rename and merge
  operations. `RenameVertexPropertiesOp` now correctly processes funnel branch structures, and
  `merge_vertex_models` safely propagates funnels, rejecting inconsistent funnel definitions.

## [1.10.1] - 2026-07-30

### Added

- **Meta-ontology `1.1.0`** (`graflo/rdf/ontology/graflo.ttl`) — `gf:assigned` (datatype, boolean),
  `gf:hasHashIdentity` (object property reusing `gf:Identity`), `gf:SecondaryIdentity` (class) and
  `gf:hasSecondaryIdentity`. `gf:hasIdentity`'s domain widens to include `gf:SecondaryIdentity`, so
  a secondary identity's field list reuses the existing identity-chain vocabulary rather than adding
  a parallel one. Mirrored in `graflo-context.jsonld` and `rdf/namespace.py`;
  `docs/assets/graflo-ontology-viz/` regenerated.
- **Resource sampling** — Implemented a generic, connector-driven sampling primitive to support
  unified algorithmic or agentic schema inference across sources.
- **`architecture.onto_sample`** — Introduced Layer 2 (L2) data models in
  `architecture.onto_sample`, featuring `ResourceSample` (retaining raw JSON formats) and
  `SourceSample.samples_by_resource` mapping directly to the structures consumed by identity
  inference. Supports declared referential constraints via `ForeignKeyHint`.
- **Sampling and profiling are separate operations.** Decoupled resource sampling from profiling.
  Introduced `ResourceSampler` for document retrieval and `ResourceProfile` for path-keyed schema
  modeling (with nesting depth and cardinality support), allowing hierarchical JSON paths to be
  projected via `flat_docs`.
- **`GraphEngine.sample_resources(...)`** — Implemented `GraphEngine.sample_resources(...)` to
  support Postgres, Bindings, and local file paths. Standardizes document normalization to JSON-safe
  types and enforces constraints (`max_docs`, `max_cell_chars`).
- **`PostgresConfig.from_dsn(dsn)`** — Enhanced `PostgresConfig.from_dsn` to parse full credentials,
  databases, and schema search paths (via `?schema=` or libpq search options) preventing connection
  failures under complex DSN strings.
- Concept page: [Sampling and profiling](docs/concepts/schema/sampling_and_profiling.md),
  cross-linked from the identity inference guide.

### Fixed

- **RDF round-trip no longer silently degrades a vertex's identity mode.** Fixed RDF
  serialization/deserialization to ensure vertex identity modes (`natural`, `hash`, `blank`,
  `assigned`) and secondary identities are preserved without silent degradation.
- **Identity field order survives.** Preserved identity field ordering in RDF formats by annotating
  triples with `gf:artifactIndex` and reading them via `_ordered_nodes`, while retaining backward
  compatibility for older unindexed serializations.
- **`strict_references=True` now rejects a pipeline `vertex:` step naming an undeclared vertex.**
  Enforced strict reference validation (`strict_references=True`) on pipeline steps to reject vertex
  steps referencing undeclared vertex types.
- `ChunkerFactory._guess_chunker_type` raises the documented `ValueError` for a file with no
  extension instead of `IndexError`, so callers scanning a directory can skip it like any other
  unknown type.
- The CSV/TSV chunker no longer raises `RuntimeError: generator raised StopIteration` (PEP 479) on
  an empty file; it yields no rows.

## [1.10.0] - 2026-07-29

### Changed

**Module composition refactor** — the package is now explicitly layered and free of cross-package
  import-time cycles. Before, 117 of 211 modules formed a single import-time strongly-connected
  component: importing the declarative contract loaded every DB driver, and the top-level façade
  needed lazy-loading band-aids to survive its own recursion. Behavior is unchanged; import paths
  are not. **Breaking — no compatibility shims.** Full old→new path table:
  [`docs/guides/importing.md`](docs/guides/importing.md).

- **New `graflo.connections` package** — the single home for *how to reach things*, importable
  without any DB driver: `connections.onto` (ex-`db.connection.onto`: `DBConfig` + per-backend
  configs), `connections.sources` (ex-`connection_models`), `connections.mapping`
  (ex-`db.connection.config_mapping`), `connections.graflo_backend` (ex-`db.graflo_backend.config`),
  `connections.provider` (ex-`hq.connection_provider`). `contract.bindings` no longer imports
  `graflo.db` (the `try/except ImportError: PostgresConfig = Any` hack is gone). Unused `WSGIConfig`
  deleted.
- **Contract ↔ pipeline inversion** — the contract is now purely declarative and the pipeline purely
  runtime, with a one-way pipeline→contract dependency: actor step configs moved
  `pipeline.runtime.actor.config.*` → `contract.ingestion.steps.*`; `ResourceRuntime` moved
  `contract.runtime.resource` → `pipeline.runtime.resource`;
  `EdgeDerivation`/`EdgeDerivationRegistry` unified in `graph_types.edge_derivation`.
  `IngestionModel.finish_init` / `prune_to_graph` build runtimes via deferred imports — the single
  documented seam.
- **Modules relocated to their true layer** — `database_features` →
  `architecture.schema.database_features`; `identity_uuid` (identity semantics, not DB code) →
  `architecture.schema.identity_uuid`, un-deferring its import in the assembly hot path;
  `fuzzy_matcher` → `util.fuzzy_matcher`; `chunker` → `data_source.chunker`; `merge` →
  `graph_types.merge`; `JoinClause` → `filter.select`; `PRIMARY_IDENTITY_SELECTOR` /
  `SECONDARY_IDENTITY_SUGAR` → `graflo.onto`. The `util.onto` backward shim is deleted.
- **Lazy façades (PEP 562)** — `graflo`, `graflo.architecture`, `graflo.db`, `graflo.data_source`,
  `graflo.hq`, `graflo.connections` resolve exports on attribute access. Public names are unchanged;
  `import graflo` and `from graflo import GraphManifest` no longer load DB drivers. Internal code
  and anything wanting precise static types should import concrete modules (lazy façade attributes
  type as `Any`).
- **Layering is enforced** — `test/architecture/test_layering.py` fails on any new upward
  import-time dependency and on the contract importing runtime, and asserts the contract imports
  without loading a driver.

## [1.9.1] - 2026-07-29

### Added

Extended manifest-evolution vocabulary — the contract ops could remove, merge, rename and project,
  but could not author an identity change, create a type, or set a property type.

- **`ReplaceIdentityOp`** — replace a vertex's identity policy, covering a change of identity
  *fields* and a change of identity *mode* (`natural` / `hash` / `assigned` / `blank`) in one op,
  since both cascade the same way. **`retire`** decides what becomes of the old field-set: `demote`
  (default) turns it into a secondary identity whose lookup index is derived automatically, `keep`
  leaves it as plain properties, `drop` removes it. **`endpoints`** separately decides whether edge
  steps follow the new identity (`follow_new`, default) or stay pinned to the demoted one
  (`pin_to_retired`). Demotion downgrades to `keep` when the old identity was synthetic or
  unchanged; `mode: blank` cannot demote at all. Retired-identity indexes are dropped from
  `db_profile`.
- **`AddSecondaryIdentitiesOp`** / **`RemoveSecondaryIdentitiesOp`** — declare or withdraw alternate
  lookup keys on existing vertices, previously authoring-time only. Removal is rejected while an
  edge step still selects the field-set, and drops the derived index (which `finish_init` only ever
  adds).
- **`ReplaceEdgeIdentitiesOp`** — replace `Edge.identities` per `(source, target, relation)`, making
  the differ's `CHANGE_EDGE_IDENTITY` authorable.
- **`AddVerticesOp`** / **`AddEdgesOp`** — introduce vertex types and edge relations unarily.
  Previously new types could only arrive through a binary `ComposeManifestsOp`, so a replayable
  change set could only ever describe a shrinking graph.
- **`RetargetEdgesOp`** — change which vertex types an edge connects while preserving its
  properties, `identities`, `directed` flag, and physical spec, all of which a remove-plus-add
  loses. Rewrites the `EdgeId` in `edge_config`, `db_profile.edge_specs`, and pipeline edge steps,
  keyed on the full triple.
- **`ChangeFieldTypesOp`** — set `Field.type` / `item_type` on vertex or edge properties, validated
  against the profile's `db_flavor` so an unsupported LIST fails at op time instead of at define
  time.
- **`AddVertexIndexesOp`** / **`RemoveVertexIndexesOp`** / **`AddEdgeIndexesOp`** /
  **`RemoveEdgeIndexesOp`** — author `db_profile` secondary indexes. Indexes derived from
  `secondary_identities` are not removable this way (the next `finish_init` would re-register them);
  the error points at `RemoveSecondaryIdentitiesOp`.
- **`SetEdgeDirectedOp`** — set `Edge.directed`, which decides what `AddInverseEdgesOp` may
  duplicate.
- **Identity-aware schema diff** — `SchemaDiff` now compares `Vertex.identity_mode` and
  `secondary_identities`, not just `identity`. A vertex moving from a natural key to a hash
  previously produced an **empty diff** because `identity` stayed `["id"]` on both sides.
  `CHANGE_VERTEX_IDENTITY` now carries `{mode, identity, hash_identity_properties}` rather than a
  bare field list.
- **`OperationType.REKEY_VERTEX` finally has a producer** — declared, ordered and risk-classified
  since migrate v1, it was emitted by nothing. It now fires alongside `CHANGE_VERTEX_IDENTITY` when
  stored keys stop being derivable: a mode change, a hash-source change, or a natural key that is
  not a superset of the old one. **Widening** a composite key does not emit it. Both stay CRITICAL
  and blocked by default — the gain is a readable preview, not execution.
- **`OperationType.CHANGE_SECONDARY_IDENTITY`** — MEDIUM risk, ordered next to the index ops.
  Secondary identities never key an upsert, so changing one adds or drops a derived index rather
  than invalidating stored keys.

### Fixed

- **`RenameVertexPropertiesOp` left dangling identity references** — it rewrote `identity` and
  `properties` but not `hash_identity_properties` or `secondary_identities[].fields`. The manifest
  still validated, because `Vertex.set_identity` re-added the stale name as an untyped ghost field,
  so a `hash` vertex silently computed its key over a column that no longer received data and
  secondary-identity lookups stopped matching.
- **`MergeVerticesOp` degraded identity mode** — `merge_vertex_models` carried only `blank`,
  dropping `assigned`, `hash_identity_properties`, and `secondary_identities`, so merging an
  `assigned` or `hash` vertex silently produced a `natural` one. All four now propagate, with the
  mutual exclusions (`blank`/`assigned`, `assigned`/hash, blank-with-secondaries) checked at merge
  time so the error names the merge instead of surfacing from pydantic. A secondary identity that
  would restate the merged primary is dropped rather than raising.
- **`assert_field_type_supported` crashed while building its own error message** — `db_type.value`
  raised `AttributeError` when `db_flavor` arrived as a bare string from a validated config model.
  Only reachable on the raise path, which is why callers passing a real `DBType` never hit it.

## [1.9.0] - 2026-07-29

### Added

- **`Vertex.secondary_identities`** — alternate field-sets that identify a vertex for **lookup
  only**; upserts still use `identity`. Lets an edge-only source reference endpoints by a business
  key. Authored as a mapping with an explicit `name`, or as a bare list of field names (auto-named);
  composite sets supported. Rejected for `blank` vertices, LIST-typed fields, duplicate sets, and
  restatements of the primary identity. Allowed for `assigned` and `hash` vertices — a synthetic PK
  plus a business key is the motivating case.
- **Edge-step endpoint selection** — `source_match` / `target_match` on an edge step (single-intent
  and `links`) choose which identity each endpoint is matched on: a declared secondary identity
  name, an explicit field list, `secondary` when exactly one is declared, or omitted/`identity` for
  the primary identity. Selection is **per endpoint**, so source and target may differ. Unknown
  selectors fail at manifest load, listing the declared alternatives.
- **`ingestion_model.endpoints_on_ambiguous`** (`all` | `first` | `skip` | `error`) — how resolution
  reacts when a secondary identity matches several vertices, defaulting to **`all`** (attach to
  every match; never discards data). Secondary identities are only *softly* unique, so ambiguity is
  a data property rather than an error. `first` is deterministic by primary identity. Per-step
  override via `on_ambiguous`. Endpoints matched by primary identity are unaffected.
- **`lookup_only`** on a vertex step — observations that locate an existing vertex for edge
  endpoints and are never written. Required for edge-only resources, whose rows carry no primary
  key.
- **`Connection.resolve_vertices`** — locate vertices by an arbitrary field-set, preserving match
  multiplicity. Generic implementation over `fetch_docs` + `FilterExpression` covers every backend;
  TigerGraph overrides it with a batched interpreted GSQL query, since REST++ filters are
  conjunction-only and cannot express a disjunction.
- Secondary identities automatically register a **non-unique** vertex index per field-set
  (`Schema.finish_init`), which endpoint resolution relies on and NebulaGraph requires outright.
- PostgreSQL: `define_vertex_indexes` now creates secondary indexes (previously a no-op), and
  `apply_target_schema` defines indexes. Memgraph likewise defines indexes during schema apply.
- **Example 16** (`examples/16-secondary-identities/`) — runnable ISIN/LEI edge-only ingest against
  the GraFlo file backend; docs under `docs/examples/secondary-identities/index.md`.

### Fixed

- `FilterExpression` did not parenthesize nested composites for **AQL / nGQL / GSQL**, so `AND[OR[a,
  b], c]` rendered as `a OR (b AND c)` — silently matching the wrong rows. Cypher and SQL were
  already correct.
- `FilterExpression` **Python** evaluation only handled leaves authored with a dunder `operator`, so
  a list-form filter (`["==", value, field]`) evaluated to `False` while rendering correctly in
  every other flavor. This affected vertex-step filters.
- PostgreSQL `fetch_docs` ignored `filters` and `return_keys`, returning the entire table for any
  query.
- PostgreSQL edge tables with properties were unusable: the unique-index DDL passed `Field` objects
  to `sql.Identifier`, and the insert's `ON CONFLICT (source_id, target_id)` never matched the index
  actually created.
- GraFlo file backend `fetch_docs` ignored `filters` and could not read back buffered writes (no
  `INDEX.json`), so it was not read-your-writes.
- `merge_doc_basis` rebuilt `VertexRep` objects field-by-field, dropping observation-level flags.

## [1.8.16] - 2026-07-27

### Added

- **`ComposeManifestsOp`** / **`compose_manifests(left, right, op)`**: binary union of two full
  `GraphManifest`s (schema + resources + bindings) driven by explicit `VertexEquivalence` /
  `PropertyEquivalence` / `RelationEquivalence` maps and optional derived identity. Deterministic
  only — no semantic inference. Unary `apply_evolution` rejects the op. Resource/connector
  collisions via `resource_renames` or `name_conflict` (`error` | `prefix_right`).
- **Kafka ingest datasource**: `BoundSourceKind.KAFKA` / `KafkaConnector` / `KafkaDataSource` /
  `KafkaConnConfig` (+ `KafkaGeneralizedConnConfig`) for finite-batch JSON topic consumption via
  `conn_proxy`, wired through `RegistryBuilder` like API/SQL. Depends on `confluent-kafka` (default
  package dependency; lazy import). Pytest marker `kafka` / `--run-kafka` for live broker tests
  against `docker/kafka` (`localhost:9092`).
- **`docker/kafka`**: Apache Kafka ([`apache/kafka:4.3.1`](https://hub.docker.com/r/apache/kafka))
  KRaft single-broker compose fixture for local streaming/ingest tests; wired into `start-all.sh` /
  `stop-all.sh` / `cleanup-all.sh`. Bootstrap `localhost:9092`.

### Changed

- Docs: [Kafka connector](docs/concepts/connectors/kafka_connector.md); API pagination
  **`carry_params`** / nullable **`limit_param`** in [API
  connector](docs/concepts/connectors/api_connector.md); cross-links for Kafka / identity modes.

### Fixed

- Pre-commit / `ty`: NebulaGraph 5 client uses `addresses` / `user_name`; Memgraph `conn` typed as
  `Any` (C-extension star-import); `GraphContainer` hashable helper return type; drop unused type
  ignores.

## [1.8.15] - 2026-07-23

### Added

- **`FieldType.UUID`** — logical scalar (incl. `LIST` `item_type`); TigerGraph / Nebula / Postgres
  DDL store as `STRING` / `TEXT`.
- **`Vertex.assigned`** / **`identity_mode == "assigned"`** — intentional UUID primary key, distinct
  from `blank`. Empty identity is minted with `uuid4()` at assemble time (before edge projection);
  writer keeps an idempotent safety net. Assigned vertices do **not** participate in blank-edge
  resolution.
- **`VertexConfig.assigned_vertices`**; helpers in **`graflo.db.identity_uuid`**
  (`ensure_assigned_uuid`, `validate_uuid_value`, …).
- Docs: four identity modes and blank vs assigned in [vertex
  identity](docs/concepts/schema/vertex_identity.md); UUID moved to supported field types.

## [1.8.14] - 2026-07-23

### Added

- **`PaginationRequestConfig.carry_params`** — map query param names to response dot paths so opaque
  session tokens (e.g. a search API's ``results_id``) are echoed on subsequent pages. When unset,
  known tokens (`results_id`, `scroll_id`, `pit_id`, `search_id`) are auto-detected from the first
  response (including list envelopes at ``0.<key>``).
- **`PaginationRequestConfig.limit_param`** may be ``None`` to omit the page-size query parameter.

### Changed

- **`APIDataSource`** pagination helpers accept list envelopes via dotted paths (e.g.
  ``0.next_offset``); batch metadata and next-offset/cursor reads no longer require a top-level
  object.

## [1.8.13] - 2026-07-22

### Added

- **`FieldType.LIST`** with required scalar **`item_type`** — homogeneous one-level list properties
  on `Field` (manifest round-trip preserves `type` + `item_type`). LIST fields cannot be identity /
  hash-identity sources.
- **Backend type support policy** (`graflo.db.field_type_support`) — native list storage or
  **raise** (`UnsupportedFieldTypeError`); no silent JSON/`STRING` downgrade. TigerGraph DDL emits
  `LIST<T>`; Postgres emitter uses `T[]`; Nebula define/DDL raises; Cypher/Arango validate at
  define.
- Docs: supported vs planned field-type matrix and per-backend LIST table in [core
  components](docs/concepts/architecture/core_components.md).

## [1.8.12] - 2026-07-22

### Added

- **`proxy_name` and `alias` on `DBConfig`** (`graflo/db/connection/onto.py`) — survives validation
  round-trips; bridges manifest `conn_proxy` to registry credentials.

### Fixed

- **TigerGraph schema batching** — `SCHEMA_CHANGE` jobs now batch `ADD VERTEX` and `ADD EDGE`
  statements in separate phases with order-preserving splits, so edges are never applied before
  their endpoint vertex types exist.

## [1.8.11] - 2026-07-01

### Added

- **Namespace vs schema separation** — `Connection.ensure_target_namespace()` and
  `Connection.apply_target_schema()` as canonical op 1 / op 2;
  `GraphEngine.create_target_namespace()`; `create_namespace` flag on `define_schema`,
  `define_and_ingest`, and `migrate_graph` (default `True`).
- **`NamespaceNotFoundError`** — raised when `create_namespace=False` and the target
  graph/database/space is missing.
- **TigerGraph** — pre-created empty graphs work with `create_namespace=False`; `SchemaExistsError`
  is raised only when vertex/edge types exist, not when the graph shell is empty.
- **Server / CLI** — `create_namespace` on ingest/define API bodies; `--no-create-namespace` on the
  ingest CLI.
- Guide: [Graph namespace and schema](docs/guides/graph_namespace_and_schema.md).
- **`graflo.db.identity_inference`** — `IdentityInferencer`, `IdentityInferenceConfig`,
  `infer_identities_from_snapshot`, and `apply_identity_inference_to_vertices` for algorithmic
  vertex identity discovery from record samples (bootstrap validation, natural composite keys, hash
  fallback, `no_viable_identity`).
- **`Vertex.hash_identity_properties`** — deterministic SHA256 identity from explicit source fields
  (distinct from `blank` random UUIDs).
- **`Vertex.identity_mode`** — derived runtime mode: `natural`, `hash`, or `blank`. Unary and
  composite natural keys share the `natural` mode (same upsert path).
- **`VertexConfig.hash_identity_vertices`**, **`VertexConfig.vertices_by_identity_mode()`** —
  derived vertex lists for introspection and `db_writer` branching.
- **`db_writer._assign_hash_identity_ids`** — hash-mode pre-write hook before vertex upserts.
- **[Example 15](docs/examples/identity-inference/index.md)** — CSV identity inference → manifest →
  GraFlo file backend ingest (`examples/15-identity-inference/`).

### Changed

- Docs: [Vertex identity modes](docs/concepts/schema/vertex_identity.md); updates to [core
  components](docs/concepts/architecture/core_components.md), [backend
  indexes](docs/concepts/schema/backend_indexes.md), [creating a
  manifest](docs/getting_started/creating_manifest.md), and [examples
  index](docs/examples/index.md).

## [1.8.9] - 2026-06-21

### Added

- **`ApiResponseStructure`** — declarative mapping of JSON response envelopes on
  **`PaginationConfig.response`**: `records_path`, `total_count_path`, `offset_path`,
  `next_offset_path`, `has_more_path`, `cursor_path`, `batch_metadata_paths`, and optional
  **`auto_detect`** (first-response heuristics for unset paths).
- **`PaginationRequestConfig`** — request-side pagination on **`PaginationConfig.request`**
  (strategy, query param names, page size, initial offset/page/cursor).
- **`graflo.data_source.api_response`** — path resolution, stop/advance logic, batch metadata
  extraction, and auto-detection helpers used by **`APIDataSource`**.

### Changed

- **Breaking:** **`PaginationConfig`** is split into **`request`** + **`response`** sub-blocks.
  Top-level **`data_path`**, **`has_more_path`**, and **`cursor_path`** are removed — migrate
  manifests to **`response.records_path`**, **`response.has_more_path`**, and
  **`response.cursor_path`** (under **`pagination.response`** in YAML).
- **`APIDataSource`** — parses paginated JSON via **`pagination.response`**; advances offset from
  **`next_offset_path`** when configured (URL always built from connector **`base_url` + `path`**);
  merges batch metadata into each row.
- **Documentation** — [API connector and pagination](docs/concepts/connectors/api_connector.md),
  quickstart, and data-source reference updated for the request/response model, stop/advance rules,
  and **`auto_detect`**.

## [1.8.7] - 2026-06-17

### Added

-

- **`IngestionParams.connectors`** — optional subset filter for ingestion bindings (connector name
  or hash, same refs as `resource_connector.connector`). Intersects with `resources` when both are
  set; `RegistryBuilder` registers only matching connectors as data sources.
- **`Bindings.resolve_connector_refs_to_hashes()`** — resolves connector refs for validation and
  registry filtering.
- **On-disk layout** — `schema.yaml`, `INDEX.json`, and gzip JSONL chunks under `vertices/` and
  `edges/` (`graflo.architecture.backend`: **`GraFloIndex`**, **`GraFloLayout`**,
  **`GraFloBackendWriter`**, **`GraFloBackendReader`**).
- **`target_flavor_hint`** on `GraFloBackendConfig` — optional pre-sanitization of exported
  `schema.yaml` for a known downstream `DBType`.
- **API env wiring** — **`InMemoryConnectionProvider.register_api_config_from_env`** and
  **`register_all_api_configs_from_env`** load **`RestApiConnConfig`** from environment variables
  using proxy-scoped prefixes (`user_service` → `USER_SERVICE_BASE_URL`, …).
  **`RestApiConnConfig.from_env`** supports all **`ApiAuth`** types via **`AUTH_TYPE`**.
- **[Example 14](docs/examples/api-env-config/index.md)** — multi-proxy API env wiring walkthrough
  (`examples/12-api-env-config/`).
- **`GraphEngine._resolve_target_schema()`** — skips sanitization when migrating to a file backend
  unless `target_flavor_hint` is set.

### Changed

- **[Example 13](docs/examples/file-backend-export/index.md)** — reworked around file backend:
  `export-backend`, `ingest-backend`, and replay via `--from-backend`; bundled CSV manifest for
  ingest-to-disk demo.
- **Documentation** — [Graph export and
  migration](docs/concepts/operations/graph_export_migration.md), README, quickstart, and docs index
  updated for file-backend workflows (1.8.7).
- **API env wiring docs** — [API connector and
  pagination](docs/concepts/connectors/api_connector.md), quickstart, data-source reference, and
  [Example 14](docs/examples/api-env-config/index.md) document
  **`register_all_api_configs_from_env`** and proxy-scoped env prefixes.
- **Ingestion scope docs** — `IngestionParams.connectors` documented in README, quickstart,
  [features and practices](docs/concepts/operations/migration_and_practices.md), architecture
  diagrams, and data-source reference.

## [1.8.6] - 2026-06-15

### Added

- **`GraFloOutput`** — self-describing export artifact combining a full **`Schema`** (metadata,
  `core_schema`, `db_profile`) with a **`GraphContainer`** of vertices and edges. Python attribute
  `graph_schema` serializes as `"schema"` in JSON/YAML.
- **Graph DB as source** — **`Connection.introspect_graph_schema()`**, **`fetch_all_docs()`**, and
  **`fetch_all_edges()`** on Neo4j and ArangoDB (`supports_graph_export = True`). Shared inference
  helpers in **`graflo.db.graph_introspection`** (`GraphSchemaInferencer`,
  `GraphIntrospectionResult`).
- **`ConnectionManager.open_graph_connection()`** — opens graph connections for introspection/export
  without target-only validation; **`graph_export_flavors()`** lists backends with export support.
- **`GraphEngine` graph workflows** — **`infer_schema_from_graph()`**, **`export_graph()`** (returns
  `GraFloOutput`), and **`migrate_graph()`** (graph→graph or graph→PostgreSQL in one pass with a
  single source connection and one target sanitization).
- **PostgreSQL as graph target** — **`DBType.POSTGRES`** in target databases;
  **`PostgresTargetWriteMixin`** creates vertex tables and junction edge tables, with batch upserts
  and edge inserts via **`PostgresConnection`**.

### Changed

- **`GraphContainer` JSON edge keys** — edge dictionary keys serialize as JSON arrays `[source,
  target, relation]` (via **`serialize_edge_key`**) so vertex or relation names may contain `|` or
  other special characters without ambiguity.
- Docs: **[Graph export and migration](docs/concepts/operations/graph_export_migration.md)** —
  quick-start sketch, `GraFloOutput`, graph-source introspection, `export_graph` / `migrate_graph`,
  and PostgreSQL as a relational graph target.
- Docs: **[Example 13](docs/examples/file-backend-export/index.md)** — step-by-step walkthrough and
  `examples/14-file-backend-export/export_migrate.py` CLI.
- Docs: **README**, **quickstart**, and **docs index** — PostgreSQL target, bi-directional graph
  workflows, and links to the new pages.

## [1.8.5] - 2026-06-12

### Added

- **`ProjectManifestOp`** — manifest evolution op (`project_manifest`) that projects a
  `GraphManifest` to a requested vertex/edge subgraph. Keeps vertices and/or edge triples `(source,
  target, relation)` with `connectivity: induced_prune` (drops isolated vertex types from
  `keep_vertices`). Cascades consistently to schema, `db_profile`, ingestion (pipeline steps,
  `infer_edge_only` / `infer_edge_except`, `extra_weights`), and bindings. Optional `keep_resources`
  filters ingestion resources. Fails if projection would leave zero ingestion resources (same policy
  as `RemoveVerticesOp`). **`EdgeSelector`** models edge triple selectors;
  **`apply_remove_edge_ids`** / **`rewrite_remove_edge_ids_in_pipeline`** provide edge-id-aware
  removal (finer-grained than relation-only **`RemoveEdgesOp`**).
- **Tests** — `test/architecture/test_manifest_projection.py` for **`ProjectManifestOp`**;
  `test_document_utils.py` for document helpers and `keep_absent_documents`; surviving-graph
  regression coverage in `test_db_creation.py`.
- **Docs** — API reference pages for each TigerGraph submodule under
  `docs/reference/db/tigergraph/`.
- **[Manifest evolution](docs/concepts/schema/manifest_evolution.md)** — **`ProjectManifestOp`**
  subgraph projection recipe and operations table entry.

### Changed

- **TigerGraph connection refactor** — split the ~5,200-line `conn.py` into focused modules;
  `TigerGraphConnection` remains the sole public `Connection` implementation and orchestrates
  delegates for auth, REST++, GSQL, schema DDL, graph admin, and data operations.
- **New internal modules** — `auth`, `rest_client`, `gsql_client`, `schema_ddl`, `graph_admin`,
  `data_ops`, `token_cache`, `document_utils`, `gsql_parsers`, `compat`, `bulk_session`, and
  `name_validation`; shared DDL helpers consolidated in `ddl_utils`.
- **Token cache** — moved from `conn.py` to `token_cache.py` (re-exported from `conn` for backward
  compatibility).

### Fixed

- **`keep_absent_documents`** — restored ID extraction after the refactor (would have raised
  `AttributeError` at runtime).
- **Graph deletion on multi-graph servers** — `delete_database` / `_drop_global_schema_types` no
  longer drop vertex or edge types still referenced by other graphs on the same instance.
- **Internal delegate routing** — GSQL query discovery, token initialization, and REST++ calls in
  helper modules now route through `TigerGraphConnection` so test patches and token-cache
  invalidation behave consistently.

## [1.8.2] - 2026-06-09

### Added

- **`APIConnector`** — REST API bindings contract with `path`, HTTP options, and `PaginationConfig`
  (offset/limit, cursor, page-based).
- **Docs:** [API connector and pagination](docs/concepts/connectors/api_connector.md) — pagination
  strategies, field reference, and examples.
- **`ApiGeneralizedConnConfig` / `RestApiConnConfig` / `ApiAuth`** — runtime base URL and
  bearer/basic/digest/api_key credentials via `conn_proxy`.
- **`RegistryBuilder`** — builds `APIDataSource` instances from `APIConnector` + connection
  provider.

### Changed

- **Breaking:** API ingestion must use manifest `bindings` (`APIConnector` +
  `connector_connection`); removed `DataSourceFactory.create_api_data_source`, inline `APIConfig`
  auth/URL construction, and CLI `--data-source-config-path` support for `source_type: api`.

## [1.8.1] - 2026-06-02

### Added

- **`AddInverseEdgesOp`** — manifest evolution op (`add_inverse_edges`) that backfills inverse
  schema edges and ingestion mirrors for a `{forward_relation: inverse_relation}` map, with
  deduplication by `(source, target, relation)`.

## [1.8.0] - 2026-05-29

### Added

- **GraFlo meta-ontology** — OWL vocabulary at `https://ontology.growgraph.dev/graflo`
  (`owl:versionIRI` `…/1.0.0`, `owl:versionInfo` `1.0.0`) describing `GraphManifest`, `Schema`,
  `IngestionModel`, `ProtoTransform`, pipeline actor steps, bindings, and related enumerations.
  Shipped as `graflo/rdf/ontology/graflo.ttl` plus JSON-LD context `graflo-context.jsonld`.
- **`graflo.rdf`** — `ManifestRdfSerializer` / `ManifestRdfDeserializer` for bidirectional
  conversion between `GraphManifest` (YAML/Pydantic) and RDF (Turtle, JSON-LD, N-Triples, RDF/XML).
- **CLI** — `manifest-to-rdf` and `rdf-to-manifest` console scripts (`graflo.rdf.cli`).

### Changed

- Docs: **[Manifest evolution](docs/concepts/schema/manifest_evolution.md)** — documents
  **`AddInverseEdgesOp`** (inverse schema edges and ingestion mirrors).
- Docs: **[GraFlo ontology](docs/concepts/schema/ontology.md)** — meta-model vs user-domain RDF
  (`RdfInferenceManager`), versioning, URI layout, CLI, and round-trip semantics.
- Docs: **Interactive ontology visualization** — custom hierarchical class graph (rectangular nodes,
  subClassOf and optional property edges, pan/zoom) embedded on the GraFlo ontology page; built via
  `docs/_build/scripts/build_ontology_viz.py` with committed assets under
  `docs/assets/graflo-ontology-viz/`.
- Docs: **README** and **docs index** — feature overview and quick links for manifest ↔ RDF
  workflows.

## [1.7.33] - 2026-05-21

### Added

- **`parse_filter_expression`** — unified YAML/JSON filter loader for Bindings, `SelectSpec.where`,
  `VertexConfig.filters`, and Arango helpers.
- **Bindings filter tests** — `test/architecture/test_bindings_filters.py` for logical-operator SQL
  pushdown.

### Changed

- **`TableConnector.filters`** — coerced through `parse_filter_expression` at connector validation
  (fail fast on malformed shorthand).

### Fixed

- **`TableConnector.filters`** — YAML logical shorthand (`OR`, `AND`, `NOT`, `IF_THEN` keys) now
  parses at Bindings load (same as vertex filters); previously failed at `build_query` via
  `model_validate` only.
- **SQL `IF_THEN`** — renders as `(NOT antecedent OR consequent)` instead of invalid `... IF_THEN
  ...` text.
- **SQL nested composites** — parenthesize composite operands under `AND`/`OR` for correct
  precedence.

## [1.7.32] - 2026-05-21

### Added

- **`Resource.fail_fast`** (default **`false`**) — when **`true`**, transform steps raise if
  required input keys are missing; when **`false`**, rename applies only to keys present in the
  document and functional transforms skip the step when inputs are missing.

### Changed

- **Rename transforms** — partial per-document rename (absent source keys are ignored);
  **`TransformPayload.removed_keys`** lists only source keys actually renamed in that row.
- **`drop_trivial_input_fields`** — no longer controls transform missing-key policy (use
  **`fail_fast`** instead).

## [1.7.31] - 2026-05-19

### Added

- **`install_tigergraph_queries` CLI** — upload `.gsql` query definitions from a directory to a
  target graph and run **`INSTALL QUERY`** for each (connection via **`TigergraphConfig`** /
  **`TIGERGRAPH_*`** env vars; optional **`--graph`**, **`--prefix`**).
- **TigerGraph API token cache** — secret-based REST tokens are cached per process for **`(gsql_url,
  graph, secret)`**, so ingestion no longer calls the token API on every **`ConnectionManager`**
  open during batch upserts. Entries respect server expiration (with a refresh buffer); cache is
  invalidated on REST++ **401** responses.

### Changed

- **Breaking:** **`Resource.skip_actors_on_missing_input_keys`** removed — use **`fail_fast`**
  (inverted semantics: **`fail_fast: false`** ≈ old **`skip_actors_on_missing_input_keys: true`**).
- Docs: **[Features and practices](docs/concepts/operations/migration_and_practices.md)** —
  TigerGraph token caching under Performance Optimization.

### Fixed

- **SQL auto-join with declarative resources** — **`apply_auto_joins`** no longer assumes
  **`ResourceConfig.root`**; it builds the actor tree from **`pipeline`** when only the contract
  config is available (**`ResourceRuntime.root`** unchanged at runtime).

## [1.7.30] - 2026-05-18

### Added

- **`tolerate_transform_errors`** on **`ResourceConfig`** (default **`true`**) — a failing transform
  step sets its declared output fields to **`None`**, records a **`failure_kind=transform`** row in
  the doc error sink, and the rest of the resource pipeline (vertices, edges, later transforms)
  continues for that document. Set **`tolerate_transform_errors: false`** to fail fast on transform
  exceptions.

### Changed

- **Breaking:** **Top-level `blank_vertices` on `vertex_config`** — no longer read from manifests;
  set **`blank: true`** on the corresponding **`vertices`** entries instead (silent ignore under
  `extra="ignore"` if the old key is left in place).
- **Breaking:** **Runtime blank vertex scope** — blank vertex types must appear in the resource
  pipeline (or edge inference selectors) to be present in the per-resource runtime
  **`VertexConfig`**; relying on schema-wide blank placeholders without a matching actor step will
  not add them at cast time.
- **Breaking:** **Imports** — prefer **`ResourceConfig`** from **`graflo.architecture.contract`**
  (or **`graflo.architecture.contract.ingestion`**);
  **`graflo.architecture.contract.declarations.resource`** is not the canonical module path.
- **`VertexActor` + `from_doc`** — transform-buffer projection is selective: only
  **`TransformPayload`** entries whose **`named`** keys cover the **`from_doc`** source fields are
  consumed, so dressed or pivot outputs for other vertex types are not stolen. Dressed dict payloads
  (`__transformed_value#*`) are handled consistently with passthrough from the merged observation
  doc.
- **Blank vertices in `VertexConfig`** — mark placeholder types with **`blank: true`** on each
  **`Vertex`** (identity defaults to **`id`**). **`VertexConfig.blank_vertices`** is now a derived
  name list, not a separate manifest field. Runtime **`ResourceRuntime`** scopes **`VertexConfig`**
  to vertices referenced by the resource pipeline only; unreferenced blank types are no longer
  injected automatically.
- **Ingestion contract layout** — declarative **`ResourceConfig`** lives under
  **`graflo.architecture.contract.ingestion`**; schema-bound execution is **`ResourceRuntime`** /
  **`build_resource_runtime`** under **`graflo.architecture.contract.runtime`**. **`Resource`**
  remains an internal alias for **`ResourceConfig`**.
- Docs: **[Document cast errors](docs/concepts/ingestion/doc_errors.md)** —
  **`tolerate_transform_errors`** and transform failure records.
- Docs: **[Core components](docs/concepts/architecture/core_components.md)** — **`ResourceConfig`**
  / **`ResourceRuntime`**, per-vertex **`blank`**, **`from_doc`** with dressed transforms, identity
  defaults.
- Docs: **[Architecture diagrams](docs/concepts/architecture/diagrams.md)** — contract and
  blank-vertex model aligned with 1.7.30.
- Docs: **[Creating a manifest](docs/getting_started/creating_manifest.md)** —
  **`tolerate_transform_errors`** and blank vertex YAML.

## [1.7.29] - 2026-05-16

### Added

- **Empty-identity filter on cast batches** — after resource casting, **`Caster`** can drop vertex
  docs and edge tuples whose schema identity fields are all missing, `null`, or `""` before
  **`DBWriter`** (identity rules from **`VertexConfig`**, not **`GraphContainer`**). Controlled by
  **`IngestionParams.drop_empty_identity_docs`** (default **`true`**). Blank vertex collections are
  exempt.

## [1.7.27] - 2026-05-14

### Added

- **`ColumnTimeFilter`** — shared pandas-like time window on a single column (`column`, optional
  `start` / `end`, optional `interval` as a **`pandas.Timedelta`** string such as `"7D"` or `"2h"`
  for day/hour windows, optional `not_equals`, optional `start_inclusive` / `end_inclusive`).
  Rendered to SQL via **`FilterExpression`** (same path as other pushdown filters). Calendar-style
  offsets (for example month arithmetic) are not supported when `pandas.Timedelta` rejects the
  string; use explicit `start` / `end` ISO bounds instead.
- **`FileConnector.time_filter`** and **`TableConnector.time_filter`** — canonical field replacing
  duplicated `date_field` / `date_filter` / `date_range_*` fields on the wire.
- **Bindings — runtime connector patches**: **`ConnectorUpdate`**,
  **`Bindings.apply_connector_update`**, and **`Bindings.replace_connector`** so defining-field
  changes re-hash and reindex correctly while preserving **`conn_proxy`** wiring. Patches are
  applied **after** manifest load (not stored on `GraphManifest`).

### Changed

- **Breaking:** **Connector time fields** — top-level `date_field`, `date_filter`,
  `date_range_start`, and `date_range_days` are no longer accepted on manifests or merged patches;
  use nested **`time_filter`** (**`ColumnTimeFilter`**) only.
- Docs: **[Runtime connector updates](docs/concepts/connectors/runtime_updates.md)** — `time_filter`
  / **`ColumnTimeFilter`** (YAML + Python), patch examples, and registry timing.
- Docs: **[Concepts overview](docs/concepts/index.md)** — bindings bullet and focused-topic link for
  runtime patches and SQL time filters.
- Docs: **[Table connector views](docs/concepts/connectors/table_views.md)** — cross-link to time
  filters vs `view` / `joins`.
- Docs: **[Example 5 – PostgreSQL](docs/examples/infer-from-postgres/index.md)** —
  `datetime_columns` now documented as setting **`time_filter.column`** on connectors; ingestion
  date-range comment aligned.
- Docs: **`creating_manifest.md`** — `connectors` may include optional **`time_filter`** on
  file/table connectors.

## [1.7.26] - 2026-05-11

### Added

- **Manifest evolution ops expanded**: **`RemoveEdgesOp`**, **`MergeEdgesOp`**,
  **`RenameEdgePropertiesOp`**, **`RemoveEdgePropertiesOp`**, **`AddVertexPropertiesOp`**, and
  **`AddEdgePropertiesOp`**.
- **Propagation coverage for new ops** across manifest surfaces: schema (`core_schema`), ingestion
  resources/selectors, and `DatabaseProfile` (`edge_specs`, edge defaults/indexes).

### Changed

- **Breaking:** **`graflo.architecture.evolution.RenameEntitiesOp` removed**: evolution rename
  operations are now split into **`RenameVerticesOp`**, **`RenameRelationsOp`**, and
  **`RenameResourcesOp`** (no backward-compat alias). Migration example:

  ```python
  # old
  # RenameEntitiesOp(vertices=..., edges=..., resources=...)

  # new
  [
      RenameVerticesOp(vertices=...),
      RenameRelationsOp(relations=...),
      RenameResourcesOp(resources=...),
  ]
  ```

## [1.7.25] - 2026-05-11

### Changed

- **`graflo` package**: `GraphEngine`, `Caster`, `IngestionParams`, and other `graflo.hq` exports
  resolve lazily via `__getattr__`; `ConnectionManager` and `ConnectionType` are also lazy so
  `import graflo` does not eagerly load orchestration or the full DB stack.
- **`graflo.architecture.evolution`**: op models (`SanitizeOp`, …) load at import time;
  `apply_evolution` and other `apply_*` functions load lazily on first attribute access.
- **`Sanitizer`**: applies ops via public `apply_manifest_ops_inplace` instead of private
  `_dispatch_op`.
- **`rewrite_vertex_weights_vertex_field_names`**: defers `Weight` import to avoid pulling heavy
  modules during `rewrite` initialization.
- **Evolution / DB utilities**: `load_reserved_words` and `sanitize_attribute_name` are imported
  lazily inside the functions that need them (avoids `graflo.db` ↔ `graflo.hq` recursion during
  evolution apply).
- **DB ↔ HQ boundaries**: TigerGraph `bulk_load_finalize` lazily imports S3 connection types;
  PostgreSQL inference/mapping lazily imports `FuzzyMatcher`; `BulkSessionCoordinator` lazily
  imports `ConnectionManager`; several `hq` modules import config and Postgres types from
  `graflo.db.connection` / `graflo.db.manager` / `graflo.db.postgres.conn` instead of `from
  graflo.db import …`.
- Docs: [Manifest evolution](docs/concepts/schema/manifest_evolution.md) now includes a tutorial
  section with relation/property evolution recipes and guidance on `RenameRelationsOp` vs
  `MergeEdgesOp`.

### Fixed

- **Import cycles** between `graflo.architecture.evolution`, `graflo.hq`, and `graflo.db` (including
  “partially initialized module” errors when importing `rewrite` or PostgreSQL paths during package
  startup).

## [1.7.24] - 2026-05-07

### Added

- **`graflo.architecture.evolution` — sanitization and field renames as ops**: **`SanitizeOp`** /
  **`apply_sanitize`** (reserved-word-safe storage names, per-vertex field renames, TigerGraph
  per-relation identity harmonization) and **`RenameVertexFieldsOp`** /
  **`apply_rename_vertex_fields`** (schema + ingestion rewrite for explicit vertex-field renames),
  with helpers in **`sanitize`**, **`rewrite`**, and **`db_profile`** modules.
- **`SparqlEndpointConfig`**: when **`dataset`** is unset or empty, endpoint URLs use the **`test`**
  path segment so Fuseki never receives invalid paths such as **`//sparql`** (aligned with
  integration-test defaults).
- **TigerGraph connection**: list graph and per-graph vertex/edge type helpers; query snapshots
  around destructive work; **`delete_all=True`** on full teardown now requires
  **`confirm_global_teardown=True`**; global **`DROP VERTEX` / `DROP EDGE`** skips types still
  referenced by **other** graphs so unrelated installed queries are not silently invalidated.

### Changed

- **`Sanitizer`**: manifest sanitization is implemented by dispatching **`SanitizeOp`** through
  **`graflo.architecture.evolution`** (same **`sanitize_manifest`** entrypoint for callers).
- **`SQLInferenceManager`**: PostgreSQL inference no longer mutates the contract for the target DB
  flavor; **`infer_artifacts`** / **`infer_complete_schema`** return **unsanitized** schema +
  ingestion. Apply **`Sanitizer(...).sanitize_manifest(...)`** (or **`apply_sanitize`**) when you
  need reserved-word / TigerGraph normalization.
- **`PostgresResourceMapper`**: inferred **`Resource`** pipelines keep **source (PostgreSQL) column
  names**; field renames for the target flavor are applied when the manifest is sanitized, not
  during mapper construction.
- **`GraphEngine.infer_manifest`**: still returns a full **`GraphManifest`** (schema +
  ingestion_model + bindings) and now runs **`Sanitizer`** on that manifest **before** returning, so
  the high-level PostgreSQL inference path stays target-flavor-safe.
- **`docker/fuseki`**: Fuseki 6–style image, **`fix-perms`** init for the data volume, and a
  **`shiro.ini`** template wired through compose for basic auth (credentials from **`TS_*`** env
  vars).
- Docs: [Manifest evolution](docs/concepts/schema/manifest_evolution.md), [Core
  components](docs/concepts/architecture/core_components.md), [Architecture
  diagrams](docs/concepts/architecture/diagrams.md), and the [documentation home](docs/index.md)
  updated for evolution-backed **`SanitizeOp`**, the **`SQLInferenceManager`** vs
  **`GraphEngine.infer_manifest`** sanitization split, and **`SparqlEndpointConfig`** dataset URL
  behavior.

## [1.7.23] - 2026-04-23

### Added

- **`GraphManifest.rename_entities(...)`**: manifest-level rename helper for coordinated
  vertex/edge/resource renames across `schema`, `ingestion_model`, and `bindings` references.

### Changed

- **`GraphEngine.infer_manifest` now returns full contracts by default** for PostgreSQL inference:
  inferred manifests now include `schema`, `ingestion_model`, and `bindings` (`connectors`,
  `resource_connector`, `connector_connection`) instead of requiring a separate bindings pass.
- **Inference pipeline reuse**: PostgreSQL schema/resources/bindings now share a single
  introspection snapshot, avoiding duplicate introspection and keeping inferred contract blocks in
  sync.
- Docs: Quick start and PostgreSQL example docs now describe `infer_manifest(...)` as producing full
  manifests with bindings by default, while still documenting manual/override bindings workflows for
  advanced cases.

## [1.7.22] - 2026-04-22

### Added

- **`graflo.architecture.evolution`**: Manifest evolution MVP — `apply_evolution`,
  `RemoveVerticesOp`, `MergeVerticesOp`; cascade remove (schema edges, ingestion resources,
  `resource_connector` rows, `db_profile`); merge vertices (union logical schema, redirect/dedupe
  edges, rewrite pipelines and infer/extra_weights, merge DB profile keys). Compare contract
  identity with `graflo.migrate.io.manifest_hash`. Default MINOR bump on `schema.metadata.version`
  via `bump_semver_minor` (opt out with `bump_version=False`).

### Changed

- Docs: [Manifest evolution](docs/concepts/schema/manifest_evolution.md) concept page; [Creating a
  Manifest](docs/getting_started/creating_manifest.md) “Evolving a manifest” section.
- Docs: **Concepts split**: [Concepts overview](docs/concepts/index.md) is a short landing page;
  long-form content moved to [Architecture diagrams](docs/concepts/architecture/diagrams.md), [Core
  components](docs/concepts/architecture/core_components.md), and [Features, migration, and
  practices](docs/concepts/operations/migration_and_practices.md). Site nav and cross-links updated
  (e.g. schema migration anchors on the home page and Quick Start).

## [1.7.21] - 2026-04-21

### Added

- **`graflo.object_storage`**: S3-compatible helpers — `MinioConfig` / `S3EndpointConfig`, boto3
  client factories, `ensure_bucket_exists` / `ensure_staging_bucket_for_config`, and
  `upload_staged_csvs` (TigerGraph bulk staging imports `upload_staged_csvs` from here).
- **Documentation**: [Object storage (S3 staging)](docs/concepts/operations/object_storage.md)
  concept page; Concepts overview links staging to that page.

### Changed

- **Breaking:** **`InferenceManager` removed**: PostgreSQL inference now lives in
  `graflo.hq.sql_inferencer.SQLInferenceManager`. Replace `from graflo.hq.inferencer import
  InferenceManager` with `from graflo.hq.sql_inferencer import SQLInferenceManager` (also exported
  from `graflo.hq`).
- **`RdfInferenceManager.infer_schema`**: RDF-inferred vertices use `identity: ["_uri"]`.
  Cross-class `owl:ObjectProperty` declarations produce per-resource pipeline steps that materialize
  the target vertex from the predicate URI field, then emit the edge. Same-class object properties
  are not expanded automatically (custom pipelines still apply).
- **`VertexRouterActor` role normalization**: `role` is now normalized from `type_field` when
  omitted, and router storage/addressing uses `role` as the single internal slot key. `type_field`
  remains the type discriminator source.
- **Explicit vertex extraction policy**: `VertexActorConfig` and `VertexRouterActorConfig` now
  support `extraction_scope: full | mapped_only` (default `full`). `mapped_only` limits extraction
  to explicitly mapped fields from `from`/`vertex_from_map`; `full` preserves passthrough behavior.
- **Shared vertex extraction config surface**: common options (`from`, `keep_fields`,
  `extraction_scope`, `role`) are consolidated in a shared `VertexExtractionOptionsConfig`, and
  actor-specific models inherit from it.

## [1.7.20] - 2026-04-19

### Changed

- **`vertex_router`**: Removed `field_map` and `prefix`. Use `from` (same contract as `vertex`) for
  `{vertex_field: doc_field}` projection, optional `keep_fields` to restrict passthrough, and
  `vertex_from_map` for per-type overrides. The merged observation is passed through to the routed
  `VertexActor` with no separate rename/slice step.

## [1.7.19] - 2026-04-14

### Added

- **`role` on `vertex` step** (`VertexActorConfig`): optional named accumulator slot. When set, the
  vertex is stored at `lindex.extend((role, 0))` instead of bare `lindex`, allowing multiple
  vertices of the same type to occupy distinct slots in the same flat row (e.g. `role: self`, `role:
  parent`, `role: child` — all `person`). A downstream `edge` step references the slot via the new
  `source_role` / `target_role` aliases.
- **`source_role` / `target_role` on `edge` step** (`EdgeActorConfig`): ergonomic aliases for
  `source_type_field` / `target_type_field`. Both names look up the same accumulator slot;
  `source_role` is preferred when the slot was populated by a `vertex+role` step, while
  `source_type_field` remains idiomatic when a `vertex_router` step was used. Mutually exclusive
  with their counterparts.
- **`links` list on `edge` step** (`EdgeActorConfig`): multi-intent edge declaration. When set, each
  item in `links` is an `EdgeLinkConfig` that emits one edge intent per row. This replaces the need
  for two (or more) nearly identical `edge` steps when a single flat row encodes multiple
  relationship types. Mutually exclusive with all top-level source/target fields on the same step.
- **`EdgeLinkConfig`** model: per-link binding inside a `links` edge step. Supports `source` /
  `target` (static types), `source_type_field` / `target_type_field` (dynamic slots from
  `vertex_router`), `source_role` / `target_role` (dynamic slots from `vertex+role`), `relation`,
  `relation_field`, `match_source`, `match_target`.
- **`keep_fields` now enforced in passthrough** (`VertexActor`): the field was already present in
  `VertexActorConfig` but had no effect. The passthrough step in `VertexActor.__call__` now
  restricts the set of automatically absorbed columns to `keep_fields` when it is set. Use on
  role-vertex steps to prevent shared row columns (e.g. `name`) from leaking into placeholder
  vertices that only carry an ID.

### Changed

- **Passthrough non-mutation when `role` is set** (`VertexActor.__call__`): without `role`, the
  existing `doc.pop` behaviour is preserved (backward-compatible). When `role` is set, passthrough
  uses `doc.get` so that sibling role-vertex steps operating on the same shared doc each see all row
  columns. This is the correct behaviour for multi-role flat-row pipelines and has no effect on
  single-vertex pipelines.
- Docs: **`docs/examples/vertex-roles-edge-links/index.md`**: new example — *Vertex Roles and
  Multi-intent Edges*. CSV `person,parent,child,name,age`; one `person` vertex type; two
  `person→person` edge types (`is_child_of`, `is_parent_of`); three `vertex+role` steps + one `edge:
  links` step. Covers `role`, `keep_fields`, `from` direction, passthrough behaviour, and `links`.
- Docs: **`docs/examples/index.md`**: entry 12 added.
- Docs: **`mkdocs.yml`**: examples 11 and 12 added to nav (example 11 was missing).
- Docs: **`docs/concepts/index.md`**: Actor section updated — `role` and `keep_fields` on
  `VertexActor`; `source_role` / `target_role` / `links` on `EdgeActor`; scenario matrix extended.
- Docs: **`examples/06-vertex-roles-edge-links/`**: `family_edges.csv`, `manifest.yaml`, `ingest.py`
  demonstrating the vertex-role + multi-link pattern end-to-end.

---

## [1.7.18] - 2026-04-14

### Added

- **Dynamic `EdgeActor` mixed mode**: `EdgeActorConfig` now accepts one static side (`from` / `to`)
  combined with one dynamic slot side (`source_type_field` / `target_type_field`). Previously both
  slot fields had to be set together; now any combination is valid — both dynamic (fully dynamic),
  one static + one dynamic (mixed), or both static (static mode).  The `_call_dynamic` path handles
  all three uniformly.

### Changed

- **`VertexRouterActor`** vertices are always stored at `lindex.extend((type_field, 0))`
  (`type_field` doubles as the accumulator slot name); this was already the behaviour after the
  previous refactor and is now the only supported mode.
- **`EdgeActorConfig.validate_type_sources`**: the constraint `"source_type_field and
  target_type_field must both be set or both be absent"` is lifted; each side is validated
  independently (must have exactly one of static or dynamic, but the two sides may differ).
- **`objects-relations` test schema and example 7 manifest** migrated from `edge_router` to two
  `vertex_router` steps + dynamic `edge`.
- Docs: **`docs/examples/vertex-router-type-map/index.md`**: rewritten to describe the
  `vertex_router` + dynamic `edge` pattern; flat-row variant section retained as a cross-reference
  to Example 11.
- Docs: **`docs/concepts/index.md`**: actor class diagram and scenario matrix updated; deprecated
  `EdgeRouterActor` entry removed.
- Docs: **`docs/concepts/connectors/table_views.md`**: YAML pipeline sketch updated from
  `edge_router` to `vertex_router` + `edge`.

### Removed

- **`EdgeRouterActor`** and **`EdgeRouterActorConfig`** are removed from the codebase. The
  replacement is a `vertex_router` step per dynamic endpoint (each with its own `type_field`)
  followed by a dynamic `edge` step with `source_type_field` / `target_type_field` set to the
  corresponding `type_field` values.  Mixed-mode edges (one static endpoint, one dynamic) are now
  supported natively by `EdgeActor`. `CHANGELOG.md` retains historical references to
  `EdgeRouterActor` for audit purposes.

## [1.7.17] - 2026-04-13

### Added

- **`SelectSpec`** (`kind="select"`): ergonomic **`select`** items — simple identifier strings and
  dicts **`{base, as}`** / **`{from_join, column, as}`** (plus legacy **`{expr, alias}`**).
  **`SelectSpec.concat_select_parts`** merges join/select fragments from multiple specs when
  composing in Python.
- **`ALL_BASE_COLUMNS`** (`"all_base"`): vocal default for “all base columns” (expands to
  **`{base_alias}.*`** when joins exist). **`SelectSpec.base_alias`** and
  **`TableConnector.base_alias`** (default **`base`**) replace the former hard-coded `r` alias in
  generated SQL.

### Changed

- **Default `SelectSpec.select`**: **`["all_base"]`** instead of **`["*"]`** so multi-table views
  default to base-row columns only.
- Docs: **`docs/concepts/connectors/table_views.md`**: base table defaults, structured select,
  **`all_base`** / **`base_alias`**, **`concat_select_parts`** sketch, YAML anchor note.

## [1.7.16] - 2026-04-10

### Added

- **`merge_observation_with_transform_buffer`** (and alias
  **`merge_row_doc_with_transform_buffer`**) in **`graflo.architecture.graph_types`**: merges a
  nested JSON observation slice with **`ExtractionContext.buffer_transforms`** entries at the same
  **`LocationIndex`** in pipeline order (later transform output overrides earlier keys and conflicts
  with the raw observation).
- **`IngestionParams.batch_prefetch`**: bounded queue depth for prefetching the next source
  batch(es) while the current batch is cast and written—keeps **`iter_batches`** lazy with smoother
  overlap between fetch and processing.
- **`BulkSessionCoordinator`** (**`graflo.hq.bulk_session`**): backend-agnostic begin/finalize
  lifecycle for optional native bulk ingest sessions (feature detection and
  **`UnsupportedBulkLoad`** handling stay on connections).

### Changed

- **Native bulk writes**: **`DBWriter.write`** treats a non-empty **`bulk_session_id`** as “append
  via the connection’s bulk interface” (no TigerGraph-only branching in the writer). **`bindings`**
  / **`connection_provider`** are no longer passed into **`write`**; finalize still receives them
  from the coordinator after the ingest run.
- **`VertexRouterActor` / `EdgeRouterActor`**: routing reads type fields, relation fields, and
  projected identity columns from the **merged** observation (raw slice + transform buffer),
  including **`{prefix}{type_field}`** fallback for vertex routers when **`prefix`** is set.
- **`Caster`**: TigerGraph-specific bulk session helpers replaced with **`_ensure_bulk_session`** /
  **`_finalize_bulk_session`** backed by **`BulkSessionCoordinator`**; **`process_data_source`**
  pipelines batch iteration through the prefetch queue.
- Docs: Concepts: router actors + transform buffer merge;
  **`docs/concepts/connectors/table_views.md`** (table connector views).

## [1.7.15] - 2026-04-08

### Added

- **TigerGraph native bulk ingest**: Optional **`TigergraphConfig.bulk_load`** stages per-type CSV
  under a local **`staging_dir`**, then runs **`CREATE LOADING JOB` / `RUN LOADING JOB`** via GSQL
  (REST++ upsert path unchanged). **`Bindings.staging_proxy`** names map to runtime S3 credentials
  through **`ConnectionProvider.get_generalized_config_by_proxy`**; use
  **`S3GeneralizedConnConfig`** and **`boto3`** upload when **`s3_conn_proxy` / `s3_staging_name`**
  is set. Not supported: **`blank_vertices`** and resources with **`extra_weights`**. Dependency:
  **`boto3`** (required for S3 staging).

## [1.7.14] - 2026-04-08

### Changed

- **`Resource.drop_trivial_input_fields` + actor missing-key handling**: Added
  **`Resource.skip_actors_on_missing_input_keys`** (optional). When enabled, transform actors skip
  execution if required input keys are missing (instead of raising key-index errors). If unset
  (`null`/`None`), it automatically defaults to the value of **`drop_trivial_input_fields`**.

## [1.7.13] - 2026-04-07

### Added

- **Tests**: **`test_sql_data_source_postgres_streaming_limit_25`** in
  **`test/data_source/test_api_data_source.py`** hits a real PostgreSQL instance from
  **`PostgresConfig.from_docker_env()`** (skips when unavailable) and asserts **`iter_batches`**
  batching and **`limit`**.
- **Document cast failure sink (gzip JSONL)**: Optional **`IngestionParams.doc_error_sink_path`**,
  CLI **`ingest --doc-error-sink`**, and **`DocErrorSink`** / **`JsonlGzDocErrorSink`** append
  gzip-compressed JSON lines (one **`DocCastFailure`** JSON object per line, field **`doc_index`**).
  See **Concepts → Document cast errors and doc error sink**.

### Changed

- **Breaking:** **Removed schema-only sanitizer API**: `SchemaSanitizer` and `sanitize(schema,
  ingestion_model=...)` were removed. Update call sites to create/use `GraphManifest` and call
  `Sanitizer.sanitize_manifest(manifest)`.
- **Breaking:** **Per-document cast error API rename**: `RowCastFailure` → **`DocCastFailure`**
  (`row_index` → **`doc_index`** in JSON), `RowErrorBudgetExceeded` → **`DocErrorBudgetExceeded`**,
  `on_row_error` → **`on_doc_error`**, `max_row_errors` → **`max_doc_errors`**,
  `row_error_doc_preview_max_bytes` → **`doc_error_preview_max_bytes`**, `row_error_doc_keys` →
  **`doc_error_preview_keys`**, CLI **`--on-row-error`** → **`--on-doc-error`**, log extra key
  **`row_cast_failure`** → **`doc_cast_failure`**.
- **`SQLDataSource`**: Executes the configured query once per `iter_batches` call and streams rows
  with SQLAlchemy **`stream_results`** and **`fetchmany`**, instead of mutating SQL with
  **`LIMIT`/`OFFSET`** and re-running per page. This avoids large-offset discarded scans on backends
  that support server-side cursors. Optional **`limit`** still caps the number of rows read in
  application code (no SQL **`OFFSET`** pagination).
- **`SQLConfig`**: Fields **`pagination`** and **`page_size`** are deprecated and ignored (left
  optional so existing configs keep validating under **`extra="forbid"`**). Control batch size via
  **`iter_batches(batch_size=...)`** and total row cap via **`limit`**.
- **`RegistryBuilder`**: No longer passes SQL pagination options into **`SQLConfig`** when
  registering PostgreSQL table sources.
- **Sanitizer API is manifest-first**: `graflo.hq.sanitizer.Sanitizer` now exposes
  `sanitize_manifest(GraphManifest)` as the contract-level entrypoint, applying naming/index
  normalization on `schema` and synchronizing ingestion mappings in `ingestion_model` when needed.

## [1.7.12] - 2026-04-06

### Changed

- **TigerGraph identifier validation**: Reserved-word, forbidden-prefix, and invalid-character
  checks load `reserved_words.json` once per process (cached). Validation now covers **vertex
  property** names and **edge attribute** names (including identity discriminators), in addition to
  graph, vertex, and edge relation names.

### Fixed

- **TigerGraph vertex DDL**: For a single-field primary key, GSQL does not allow `DEFAULT` on the
  `PRIMARY_ID name type` fragment. DDL generation uses the `name TYPE [DEFAULT …] PRIMARY KEY` form
  when the identity field has a default, and keeps `PRIMARY_ID` / `PRIMARY_ID_AS_ATTRIBUTE` only
  when the id field has no default.

## [1.7.11] - 2026-04-06

### Added

- **`DatabaseProfile.default_property_values`**: optional **`DefaultPropertyValues`** model (with
  per-vertex maps and per-edge **`EdgePropertyDefaults`** entries) to declare **GSQL `DEFAULT`**
  literals for physical schema DDL—vertex keys are logical vertex names; edge entries match logical
  `(source, target, relation)`.

## [1.7.10] - 2026-04-04

### Changed

- **Breaking:** **`Vertex`**: The `fields` attribute was removed; use **`properties`** everywhere
  (manifest `graph.vertex_config.vertices[*].properties`, Python `Vertex(properties=[...])`).
- **Breaking:** **`Edge`**: The `weights` / `WeightConfig` shape on logical edges was removed; use
  **`properties`** for the same data (strings, `Field`, or dicts). Vertex-sourced edge payload
  wiring belongs in ingestion (**`EdgeActor`** / **`EdgeDerivation`**, edge derivation registry),
  not on the logical `Edge` model.
- **Logical schema vocabulary**: Vertex payloads use **`properties`** (list of property names and/or
  typed `Field` entries) instead of **`fields`**. Edge payloads use **`properties`** for
  relationship attributes instead of nested **`weights`** / **`weights.direct`**. Internal DB
  projection still builds a `WeightConfig` where backends need it, but authored YAML/Python schema
  should declare edge attributes on `Edge.properties` only.
- Docs: README, docs landing page, concepts, manifest guide, and examples updated for
  **`properties`**-first schema authoring and clearer “what this project is” intros.

## [1.7.9] - 2026-04-01

### Added

- **`Bindings.get_connectors_for_resource(name)`** returns an ordered list of connectors (unique by
  hash) for an ingestion resource, supporting **1→n** resource–connector wiring.
- **`BoundSourceKind`** enum (`file`, `sql_table`, `sparql`) and
  **`ResourceConnector.bound_source_kind()`** describe the physical source modality of a connector
  (replacing the old “resource type” wording).
- **`Resource.drop_trivial_input_fields`** (default `false`): when `true`, removes **top-level**
  keys whose value is `null` or `""` from each input record before the actor pipeline runs—useful
  for wide, sparse rows without custom transforms. Does not recurse into nested objects.

### Changed

- **Breaking:** **`DBWriter`**: The **`dynamic_edges`** constructor argument was removed (it only
  drove the redundant `finish_init` call). Configure dynamic edge behavior via **`Caster`** /
  **`IngestionParams.dynamic_edges`** and ingestion **`finish_init`** as before.
- **Breaking:** **`ResourceType`** removed in favor of **`BoundSourceKind`**;
  **`get_resource_type()`** removed in favor of **`bound_source_kind()`** on connectors (update
  imports and call sites).
- **Breaking:** **`Bindings`**: **`get_connector_for_resource`**, **`get_resource_type`**, and
  **`get_table_info`** removed; use **`get_connectors_for_resource`** and connector fields /
  `bound_source_kind()` instead.
- **Breaking:** **`connector_connection` / internal connector refs**: resolution allows only
  **connector `name`** or **canonical `hash`**. Using an ingestion **resource name** as a
  `connector` reference is no longer supported (resource names are no longer 1:1 with connectors).
- **Breaking:** **`bind_resource`** and manifest **`resource_connector`** validation: additional
  rows for the same `resource` append connectors instead of replacing or conflicting.
- **`DBWriter`**: No longer calls `Schema.finish_init()` or `IngestionModel.finish_init()` on every
  `write()`. The orchestrator (e.g. **`Caster.ingest`**) is responsible for initializing schema and
  ingestion model for the target DB before writes. This avoids redundant work on each batch and
  prevents the writer from resetting ingestion flags (`strict_references`, `allowed_vertex_names`)
  that **`Caster`** had already applied.
- **`DBWriter`**: Reuses a cached **`SchemaDBAware`** projection for a given connection DB type
  instead of rebuilding it on every `write()`.
- **Ingestion caps**: `IngestionParams.max_items` is documented and validated (`>= 1` when set).
  **`SparqlEndpointDataSource.iter_batches`** paginates without loading the full endpoint result
  into memory, uses **`ORDER BY ?s`** when the query has no `ORDER BY`, and honors **`limit`** as a
  subject count. **`SQLDataSource`** and offset/page **API** pagination pass a tighter per-request
  page size when a total cap is close (fewer over-fetched rows/items).
- **`RegistryBuilder`** registers **every** connector bound to each resource and dispatches on
  **`connector.bound_source_kind()`**; SQL registration uses the connector’s own table/schema fields
  instead of a resource-level table lookup.
- **Auto-join** (`_vertex_table_info`) resolves table metadata via the list API and **raises** if
  more than one `TableConnector` is bound to the same vertex/resource key used for disambiguation.
- Docs: **Examples / docs**: `examples/11-connection-proxy` and manifest guides updated for explicit
  connector names in `connector_connection`. Concepts and README clarify 1→n bindings and proxy
  wiring.
- Docs: **`Resource.drop_trivial_input_fields`**: described in [Concepts](docs/concepts/index.md)
  (DataSources vs Resources) and [Documentation home — Resource](docs/index.md#resource).

## [1.7.7] - 2026-03-27

### Changed

- **Edge identity policy (Cypher property-graph targets)**: For Neo4j, Memgraph, and FalkorDB,
  relationship upserts use `MERGE` with properties that distinguish **parallel** edges (same
  endpoints and relationship type). `EdgeConfigDBAware.relationship_merge_property_names` now
  **prefers the first** logical `Edge.identities` key: tokens `source` and `target` are omitted
  (endpoints are already matched on nodes); the `relation` token maps to the relationship property
  where applicable. If `identities` is empty or yields no relationship fields, behavior falls back
  to **all** `weights.direct` field names so existing schemas keep stable merge keys.
- **Cypher MERGE map builders**: `graflo.db.cypher.rel_merge_props_map_from_row_index` and
  `rel_merge_props_map_from_row_props` normalize property names and emit safe map entries for
  batched `MERGE` clauses.

## [1.7.6] - 2026-03-26

### Added

- **Bindings `connector_connection`**: optional manifest block mapping each source connector to a
  non-secret `conn_proxy` name (`{"connector": ..., "conn_proxy": ...}`). Manifests describe *which*
  connector uses *which* proxy; credentials live in runtime configs resolved by `ConnectionProvider`
  (`GeneralizedConnConfig`).
- **`ConnectorConnectionBinding`** and **`ResourceConnectorBinding`**: typed rows for
  `connector_connection` and `resource_connector` with dict coercion and index-scoped validation
  errors.
- **`Bindings.connector_connection_bindings`** (typed view), **`get_conn_proxy_for_connector`**, and
  **`bind_connector_to_conn_proxy`**: API aligned with HQ loaders (`ResourceMapper`, `GraphEngine`)
  for proxy-based source wiring.

### Changed

- **Breaking:** **`Bindings.from_dict` / manifest validation**: legacy top-level keys
  `postgres_connections`, `table_connectors`, `file_connectors`, and `sparql_connectors` are
  rejected. Migrate to the unified `connectors` + `resource_connector` (+ optional
  `connector_connection`) shape.
- **Connector reference resolution**: `connector_connection` entries may reference a connector by
  canonical **hash**, declared **`name`**, or a **`resource` name** when that resource is already
  mapped to the connector (mirrors validation in `Bindings`). **Update (1.7.8):** resource-name
  aliasing for `connector` refs was removed; use **connector `name` or `hash`** only.
- **`Bindings` validation**: duplicate connector `name` values and conflicting `conn_proxy` for the
  same connector hash now fail fast with explicit errors. **Update (1.7.8):** many connectors may
  attach to the same ingestion resource (1→n); overlapping resource rows no longer raise
  “conflicting resource binding” for distinct connectors.

## [1.7.5] - 2026-03-25

### Added

- **`SelectSpec` `type_lookup` per-side overrides** (edge SQL views / `TableConnector.view`):
  `source_table`, `target_table`, `source_identity`, `target_identity`, `source_type_column`,
  `target_type_column` (each falls back to `table`, `identity`, `type_column`) for different lookup
  tables, join keys, or discriminator columns on the two endpoints.
- **Row-level cast errors**: `IngestionParams` gains `on_row_error` (`skip` | `fail`, default
  `skip`), optional `row_error_dead_letter_path` (JSONL), `max_row_errors`,
  `row_error_doc_preview_max_bytes`, and `row_error_doc_keys` for bounded, debug-friendly failure
  records. Skip mode logs each failure at ERROR when no dead-letter path is set.
- **`CastBatchResult`**, **`RowCastFailure`**, and **`RowErrorBudgetExceeded`** exported from
  `graflo` / `graflo.hq`.
- CLI `ingest`: `--on-row-error` and `--row-error-dead-letter`.

### Changed

- **`SelectSpec` `type_lookup`**: always emits both lookup joins and `source_type` / `target_type`
  columns. Static vertex types on one side belong only in `EdgeRouterActorConfig`; views that omit a
  type column or join use `kind="select"`. Removed `source_type_literal`, `target_type_literal`,
  `omit_source_type`, and `omit_target_type`.
- **`ProtoTransform`**: **`target`** (`values` | `keys`) is defined on the proto/base transform
  model (with **`keys`** selection alongside it), not only on **`Transform`** — shared targeting
  semantics for vocabulary-style and full transform definitions.
- **`Caster.cast_normal_resource`** now returns **`CastBatchResult`** with `.graph` and `.failures`
  instead of a bare `GraphContainer`.
- **`TransformException`** subclasses **`Exception`** (was `BaseException`) so it is handled like
  other application errors.

## [1.7.4] - 2026-03-19

### Added

- **Grouped value transforms** (`input_groups` / `output_groups`):
  - Invoke the same function once per **group** of input fields; each group’s values are passed as
    positional arguments to the callable.
  - Optional `output`: one scalar field name per group, aligned to `input_groups` order.
  - Optional `output_groups`: per-group output field lists when the function returns a tuple (or
    multiple values) per call.
  - When both `output` and `output_groups` are omitted, **unary groups** (exactly one input field
    per group) may **passthrough** results back onto those keys (see
    `Transform.passthrough_group_output` in `Transform`, default `true`). Multi-field groups require
    explicit `output` / `output_groups`.

### Changed

- **Packaging**: `[project.optional-dependencies]` is limited to tooling extras (`dev`, `docs`,
  `plot`). RDF/SPARQL libraries (`rdflib`, `SPARQLWrapper`) stay in the core dependency set.
  User-facing install docs, README, CI (`uv sync --extra dev`), and runtime error hints were updated
  to match.
- Docs: Concepts: [Transforms](docs/concepts/ingestion/transforms.md) — grouped calls, YAML
  shorthands, strategy rules, and config reference tidying.

## [1.7.3] - 2026-03-18

### Added

- **Key-target transform support**:
  - `transform.call.target: keys` enables key-level transforms in pipelines
  - `transform.call.keys.mode` supports key selection via `all`, `include`, and `exclude`
  - Added core key helpers in `graflo.util.transform`:
    - `remove_prefix`
    - `remove_suffix`
    - `camel_to_snake`
    - `snake_to_camel`

### Changed

- **Edge spec relation discriminator cleanup**:
  - Removed legacy `logical_relation` from `database_features.edge_specs` and related API surfaces
  - Edge spec/index/name resolution now relies on relation-aware `EdgeId` (`source`, `target`,
    `relation`) plus optional `purpose`
- Docs: Added concepts documentation examples for key-level transforms (`target: keys`).

## [1.7.2] - 2026-03-17

### Changed

- **Transform declarations and actor DSL**:
  - `ingestion_model.transforms` is now modeled and validated as an ordered list of named transforms
    (instead of map-like declarations)
  - Transform execution and resolution preserve declaration/appearance order in resource pipelines
  - Transform actor declarations use explicit call semantics (`transform.call.use`) for named
    transform references
  - A single named transform can be reused across multiple attributes/fields by repeated transform
    steps with different `input` overrides
- **Plotting defaults**:
  - Default plot naming now includes schema version when available, improving traceability across
    manifest versions
- Docs: Updated docs to clarify GraFlo as a graph schema transformation DSL and refreshed transform
  declaration examples for list-based transform registries and `transform.call.use` references

### Fixed

- **Graph model consistency validation**:
  - Added graph-level validation so vertex/edge config consistency is checked at `GraphModel`
    initialization time
- **Plotting correctness**:
  - Fixed plotting errors where vertices inferred from edge declarations could be handled
    incorrectly
- **Transform + actor initialization**:
  - Fixed actor loading failures when transform declarations specified `fields`
  - Fixed transform initialization edge cases where declaration style caused inconsistent actor
    wiring

## [1.7.0] - 2026-03-13

### Added

- **Schema migration framework (v1)**:
  - New `graflo.migrate` package with typed migration models, schema diffing, risk classification,
    planning, execution, and file-backed history store
  - New operation typing via `OperationType` enum (`StrEnum`) for safer operation ordering and
    classification
  - New migration executor with risk gates (safe-by-default; low-risk additive operations in v1)
  - New backend emitters for ArangoDB and Neo4j (v1 additive operation subset)
  - New CLI entrypoint `migrate_schema` with commands:
    - `plan` (read-only schema comparison and migration plan generation)
    - `apply` (dry-run or apply with revision and hash checks)
    - `status` and `history` (migration state visibility)
  - New migration test suite in `test/migrate/` (diff, planner, store, executor)
- **Graph manifest contract**:
  - Introduced `graflo.architecture.manifest.GraphManifest` in `graflo/architecture/manifest.py` as
    the canonical ingestion contract
  - Unified configuration into manifest blocks (`schema`, `ingestion_model`, `bindings`) with
    explicit validation and initialization flow

### Changed

- Docs: Extended migration docs in Concepts:
  - command examples for `plan`, `apply`, `status`, `history`
  - explicit guidance on schema comparison (`from` vs `to`) and risk interpretation
  - analogy-based explanation to make migration planning behavior easier to reason about

## [1.6.6] - 2026-03-05

### Added

- **SelectSpec**: Declarative view specification for advanced filtering and projection of data
  before feeding into Resources
  - Alternative to `TableConnector`'s `table_name` + `joins` + `filters`; use `view: SelectSpec` for
    full control over the SQL query
  - Two modes: `kind="select"` (full SQL-like spec with `from`, `joins`, `select`, `where`) and
    `kind="type_lookup"` (shorthand for edge tables where source/target types come from a lookup
    table via FK joins)
  - `type_lookup` shorthand: specify `table`, `identity`, `type_column`, `source`, `target`, and
    optional `relation` to auto-build JOINs that resolve entity types from a discriminator table
  - `FilterExpression`-based `where` clause support; YAML/JSON loading via `SelectSpec.from_dict()`
  - Used by `TableConnector.view` and by `ResourceMapper.create_bindings_from_postgres()` for edge
    tables with type lookup metadata
- **VertexRouterActor and EdgeRouterActor**: New router actors for dynamic type-based routing in
  resource pipelines
  - `VertexRouterActor` routes documents to the correct `VertexActor` based on a `type_field` in the
    document (with optional `type_map`, `prefix`, `field_map`, `vertex_from_map`)
  - `EdgeRouterActor` creates edges with dynamic source/target types from `source_type_field` and
    `target_type_field`, plus optional `relation_field` or static `relation` (with `type_map`,
    `relation_map`, `source_fields`, `target_fields`)
  - Use `vertex_router` and `edge_router` steps in resource `apply`/`pipeline` for polymorphic data
    (e.g. CSV with type discriminator columns, relations tables)

### Changed

- Docs: Updated docs and concepts to describe VertexRouter and EdgeRouter actor types
- Docs: Added `vertex_router` and `edge_router` step examples to creating-schema guide
- Docs: Schema architecture diagram now includes VertexRouterActor and EdgeRouterActor in the Actor
  hierarchy
- Docs: Added SelectSpec documentation: filter view reference, TableConnector `view` usage in
  creating-schema guide, and Key Features mention

## [1.6.5] - 2026-03-02

### Added

- **Typed extraction artifacts**:
  - Added `VertexObservation`, `TransformObservation`, `EdgeIntent`, and `ProvenancePath`
  - Added regression tests for new context/artifact APIs in `test/architecture/test_onto.py`

### Changed

- **Breaking:** Schemas that still define `edge.indexes` under `edge_config.edges[*]` now fail
  validation.
- **Breaking:** Migrate by moving physical edge specs/indexes to `database_features.edge_specs` and
  logical uniqueness keys to `edge.identities`.
- **Breaking:** `database_features.edge_variants` was renamed to `database_features.edge_specs`.
- **Breaking:** **Backend index documentation**: New `docs/concepts/schema/backend_indexes.md`
  describing which backends have implicit vs explicit identity indexes and how `vertex_indexes`
  relates to identity.
- **Breaking:** **Vertex projection replaces `target_vertex`**:
  - `target_vertex` on transform steps has been removed
  - Use vertex `from` for doc-to-vertex field mapping: `vertex: X` with `"from": {vertex_field:
    doc_field}`
  - Quote `from` in YAML (reserved word). Example: `vertex: person` with `"from": {id: person_id,
    name: person}`
  - `buffer_vertex` was removed from `ExtractionContext`; transforms always write to
    `buffer_transforms`
- **Vertex identity indexes**: Neo4j, Memgraph, and FalkorDB now automatically create identity
  indexes in `define_vertex_indexes` when schema is provided. Previously, identity had to be
  manually added to `database_features.vertex_indexes`.
- **Index naming**: All index-related method names and docstrings now use "indexes" instead of
  "indices".
- **Logical vs DB-aware architecture split finalized**:
  - `Vertex`, `Edge`, `VertexConfig`, and `EdgeConfig` now remain logical/DB-agnostic
  - DB-specific naming/default/index projection is resolved via `Schema.resolve_db_aware(...)`
  - Introduced DB-aware wrappers (`VertexConfigDBAware`, `EdgeConfigDBAware`) for writer/connector
    stages
- **TigerGraph relation materialization moved downstream**:
  - Edge relation extraction in casting/assembly remains logical and backend-agnostic
  - TigerGraph-specific relation-to-weight projection now happens during DB write/projection
- **Manifold edge identity model**:
  - `Edge` now uses `identities` (list of identity keys) instead of singular `identity`
  - Omitted/empty `identities` is permissive by default (multiple edges allowed)
  - Each declared identity key compiles into a unique physical index/constraint candidate
  - TigerGraph discriminator generation now derives from `edge.identities`
- **Edge identifier layering**:
  - `EdgeId` is relation-based: `(source, target, relation)`
  - `purpose` is no longer part of logical edge identity; it is treated as DB-only physical metadata
  - Runtime edge config maps and adapter lookups are aligned to relation-specific edge identity
- **Physical edge indexing is centralized in `database_features`**:
  - Identity-derived edge indexes are compiled into `Schema.database_features.edge_indexes`
  - `edge_indexes` entries support `logical_relation` to disambiguate multiple relations sharing the
    same edge definition
  - Edge index lookups in DB adapters are relation-aware
- **Edge physical spec unification**:
  - `database_features.edge_names` + `database_features.edge_indexes` were unified as
    `database_features.edge_specs`
  - Purpose-scoped edge copies now inherit base indexes by default (`indexes_mode:
    inherit|append|replace`)
  - Arango edge `graph_name` is aligned with derived `storage_name`
  - `Edge.aux` is no longer a behavior switch
- **Resource inferred-edge controls**:
  - Added `resource.infer_edge_only` and `resource.infer_edge_except` selectors for fine-grained
    control of greedy/inferred edge emission
  - Added validation for contradictions (`infer_edge_only` and `infer_edge_except` are mutually
    exclusive)
  - Added validation that infer selectors reference existing schema edges
  - When a resource pipeline contains any EdgeActor for edges of type `(source, target)`, `(source,
    target, None)` is automatically added to `infer_edge_except` for that resource, so inferred
    edges do not duplicate edges produced by explicit edge actors
- **Architecture phase separation**:
  - Runtime flow is now explicitly split into extraction and assembly contexts (`ExtractionContext`,
    `AssemblyContext`)
  - Actor orchestration was separated from wrapper structure by introducing `ActorExecutor`
  - Edge assembly consumes explicit edge intents in addition to compatibility fallback paths
- **Pipeline explicitness tightened**:
  - Implicit vertex actor auto-creation during descend initialization was removed
  - Pipelines using transform/map steps require explicit `vertex` steps to consume output
  - Test schemas depending on implicit behavior were migrated to explicit vertex declarations
- Docs: Updated schema authoring docs to use canonical `infer_edges` naming and describe explicit
  vertex requirements for transform outputs
- Docs: Added concepts documentation for the extraction/assembly runtime split and `ActorExecutor`
  ownership
- Docs: Updated docs and README to describe the DB-aware projection layer and
  `Schema.resolve_db_aware(...)` flow
- Docs: Cleaned docs landing page to keep Mermaid diagrams in section pages (for example
  `docs/concepts/index.md`)

## [1.6.4] - 2026-02-25

### Changed

- **Logical identity vs physical indexes**:
  - `Vertex` now models logical identity via `identity` fields instead of owning physical index
    definitions
  - Secondary indexes were moved to `Schema.database_features.vertex_indexes` /
    `Schema.database_features.edge_indexes`
  - This separates graph semantics (identity) from DB-specific physical tuning (indexes)
- **DB-specific names moved to database features**:
  - Vertex/edge physical naming is now managed through `Schema.database_features`
    (`vertex_storage_names`, `edge_names`)
  - DB-only aliases such as vertex `dbname` and edge `relation_dbname` are represented as physical
    naming features rather than core logical schema fields

## [1.6.3] - 2026-02-25

### Added

- **Regression coverage for multi-edge casting**:
  - Added actor tests for multi-edge creation from one row and for filter-constrained variants to
    ensure cardinality remains correct

### Changed

- **`edge_greedy` semantics clarified and tightened**:
  - `edge_greedy=True` now infers extra edges only when both endpoint vertex sets are populated,
    while avoiding duplicate source-target emissions already present in the accumulator
  - `edge_greedy=False` now behaves as "explicit-only" mode (emit edges created directly by edge
    actors in the pipeline)
- **Runtime cleanup/performance**: Simplified several actor-path operations (context merging,
  wrapper step normalization, and logging formatting) for lower overhead and clearer execution flow
- Docs: **Example 7 rewritten**: Replaced placeholder content with a full multi-edge/weights
  walkthrough using `dress` transforms and vertex filters
  - Added updated schema/pipeline guidance and generated visuals for ticker-to-metric relationships

### Fixed

- **Multi-edge emission from a single row**: Corrected edge rendering so repeated metric-like values
  in one source record produce distinct edges instead of collapsing into a linear/pair-only result
  - Edge casting selection now differentiates pair/product/combinations based on source/target
    branch layout and same-leaf scenarios
  - Same-vertex multi-sample cases are handled with combinations logic to preserve all expected
    links
- **Edge weight alignment**: Fixed weight propagation to keep per-edge weights aligned with each
  emitted edge tuple rather than reusing a single accumulated weight payload

## [1.6.2] - 2026-02-23

### Changed

- **Messaging & positioning**: GraFlo is now presented as a **Graph Schema & Transformation Language
  (GSTL)** for Labeled Property Graphs (LPG) across all documentation
  - README, docs landing page, concepts, and creating-schema guide rewritten to lead with the GSTL /
    LPG identity
  - Pipeline description standardised to **Source Instance → Resource → Graph Schema → Covariant
    Graph Representation → Graph DB**
  - Added top-level mermaid pipeline diagram to README
  - Vocabulary aligned with codebase: `Resource`, `DataSourceRegistry`, `AbstractDataSource`,
    `DataSourceType`, `GraphContainer` used consistently
  - Resolved Source Type / Resource ambiguity — `DataSourceType` (`FILE`, `SQL`, `SPARQL`, `API`,
    `IN_MEMORY`) is now documented as a property of the source instance, while `Resource` is the
    transformation pipeline
  - Database abstraction and `GraphContainer` (covariant graph representation) highlighted as core
    value propositions
  - SPARQL & RDF support elevated to a first-class feature across all pages

## [1.6.1] - 2026-02-22

### Added

- **NebulaGraph adapter**: Full support for NebulaGraph as a target graph database, with
  dual-version support for both v3.x (nGQL via `nebula3-python`, Thrift) and v5.x (ISO GQL via
  `nebula5-python`, gRPC)
  - `NebulaConnection` implementing the full `Connection` interface: space lifecycle
    (`create_database`, `delete_database`, `init_db`), schema DDL (`define_schema`,
    `define_vertex_classes`, `define_edge_classes`), index management with rebuild/retry, batched
    vertex upserts and edge inserts, `fetch_docs`, `fetch_edges`, `fetch_present_documents`,
    `keep_absent_documents`, and `aggregate` (COUNT, MAX, MIN, AVG, SORTED_UNIQUE)
  - Version-agnostic adapter layer (`NebulaClientAdapter`, `NebulaV3Adapter`, `NebulaV5Adapter`,
    `NebulaResultSet`) abstracting driver differences behind a unified interface, with
    `create_adapter()` factory
  - Pure-function query builders in `graflo.db.nebula.query` for DDL (space/tag/edge/index
    creation), DML (batch upsert vertices, insert edges), and DQL (fetch docs/edges, aggregation) in
    both nGQL and GQL dialects
  - Utilities in `graflo.db.nebula.util`: NebulaGraph type mapping (`FieldType` to
    `int64`/`float`/`string`/`bool`), value serialization, VID generation (composite key support via
    `::`), filter rendering for nGQL and Cypher flavors, and schema propagation wait helpers
  - `NebulaConfig` (extends `DBConfig`) with fields for `version` (selects v3 or v5), `vid_type`,
    `partition_num`, `replica_factor`, `storaged_addresses`, `request_timeout`; environment prefix
    `NEBULA_`; `from_docker_env()` support reading from `docker/nebula/.env`
  - `DBType.NEBULA` enum value; NebulaGraph registered in both `SOURCE_DATABASES` and
    `TARGET_DATABASES`
  - Docker Compose setup (`docker/nebula/`) with four services: `nebula-metad`, `nebula-storaged`,
    `nebula-graphd`, and `nebula-graph-studio` (v3.8.0 images); docker management scripts
    (`start-all.sh`, `stop-all.sh`, `cleanup-all.sh`) updated to include NebulaGraph
  - Test suite with ~76 tests: unit tests for config, query builders, and utilities; integration
    tests (gated behind `pytest --run-nebula`) covering connection lifecycle, CRUD, fetch, edges,
    and aggregation

### Changed

- Docs: Added NebulaGraph to all supported-targets lists across README, docs landing page,
  quickstart, installation, and concepts pages
- Docs: Added `NebulaConfig` environment variable examples and `from_docker_env()` usage to
  quickstart guide
- Docs: Added NebulaGraph API reference pages (connection, adapter, query, utilities)

### Fixed

- **Filter expression parsing**: Fixed several bugs in `FilterExpression` deserialization
  - Added support for `foo` key (dunder-method shorthand, e.g. `foo: __eq__`) as an alternative to
    `operator` in YAML filter definitions
  - `cmp_operator` is now auto-inferred from dunder operator names (`__eq__` → `EQ`, `__gt__` →
    `GT`, etc.) via the new `DUNDER_TO_CMP` mapping, fixing cases where `cmp_operator` remained
    `None`
  - Fixed case-insensitive logical operator parsing in `from_dict` — lowercase keys like `or`,
    `and`, `if_then` from YAML are now correctly matched to `LogicalOperator` enum values

## [1.6.0] - 2026-02-17

### Added

- **SPARQL / RDF resource support**: Ingest data from SPARQL endpoints (e.g. Apache Fuseki) and
  local RDF files (`.ttl`, `.rdf`, `.n3`, `.jsonld`) into property graphs
  - New `SparqlConnector` for mapping `rdf:Class` instances to resources, alongside existing
    `FileConnector` and `TableConnector`
  - New `RdfDataSource` abstract parent with shared RDF-to-dict conversion logic; concrete
    subclasses `RdfFileDataSource` (local files via rdflib) and `SparqlEndpointDataSource` (remote
    endpoints via SPARQLWrapper)
  - New `SparqlEndpointConfig` (extends `DBConfig`) with `from_docker_env()` for Fuseki containers
  - New `RdfInferenceManager` auto-infers graflo `Schema` from OWL/RDFS ontologies: `owl:Class` to
    vertices, `owl:DatatypeProperty` to fields, `owl:ObjectProperty` to edges
  - `GraphEngine.infer_schema_from_rdf()` and `GraphEngine.create_bindings_from_rdf()` for the RDF
    inference workflow
  - `Bindings` class extended with `sparql_connectors` and `sparql_configs` dicts
  - `RegistryBuilder` handles `ResourceType.SPARQL` to create the appropriate data sources
  - `ResourceType.SPARQL`, `DataSourceType.SPARQL`, `DBType.SPARQL` enum values
  - `rdflib` and `SPARQLWrapper` available as the `sparql` optional extra (`pip install
    graflo[sparql]`)
  - Docker scripts (`start-all.sh`, `stop-all.sh`, `cleanup-all.sh`) updated to include Fuseki
  - Test suite with 22 tests: RDF file parsing, ontology inference, and live Fuseki integration

### Changed

- **Top-level imports optimized**: Key classes are now importable directly from `graflo`:
  - `GraphEngine`, `IngestionParams` promoted to top-level alongside existing `Caster`
  - Architecture classes `Resource`, `Vertex`, `VertexConfig`, `Edge`, `EdgeConfig`, `FieldType` now
    at top-level
  - `FilterExpression` promoted to top-level (alongside existing `ComparisonOperator`,
    `LogicalOperator`)
  - `InMemoryDataSource` added to top-level data-source exports
  - Import groups reorganized: orchestration, architecture, data sources, database, filters, enums &
    utilities
- **`graflo.filter` package exports**: `FilterExpression`, `ComparisonOperator`, and
  `LogicalOperator` are now re-exported from `graflo.filter.__init__` (previously only available via
  `graflo.filter.onto`)
- Docs: Added data-flow diagram (Connector -> DataSource -> Resource -> GraphContainer -> Target DB)
  to Concepts page
- Docs: Added **Mermaid class diagrams** to Concepts page showing:
  - `GraphEngine` orchestration: how `GraphEngine` delegates to `InferenceManager`,
    `ResourceMapper`, `Caster`, and `ConnectionManager`
  - `Schema` architecture: the full hierarchy from `Schema` through `VertexConfig`/`EdgeConfig`,
    `Resource`, `Actor` subtypes, `Field`, and `FilterExpression`
  - `Caster` ingestion pipeline: how `Caster` coordinates `RegistryBuilder`, `DataSourceRegistry`,
    `DBWriter`, `GraphContainer`, and `ConnectionManager`
- Docs: Enabled Mermaid rendering in mkdocs configuration
- Docs: Updated top-level package docstring with modern usage example (`GraphEngine` workflow)

## [1.5.0] - 2026-02-02

### Added

- **Ingestion date range**: `IngestionParams` supports `datetime_after`, `datetime_before`, and
  `datetime_column` so ingestion can be restricted to a date range
  - Use with `GraphEngine.create_bindings(..., datetime_columns={...})` for per-resource datetime
    columns, or set `IngestionParams.datetime_column` for a single default column
  - Rows are included when the datetime column value is in `[datetime_after, datetime_before)`
    (inclusive lower, exclusive upper)
  - Applies to SQL/PostgreSQL table ingestion; enables sampling or incremental loads by time window

### Changed

- **Configs use Pydantic**: Schema and all schema-related configs now use Pydantic `BaseModel` (via
  `ConfigBaseModel`) instead of dataclasses
  - `Schema`, `SchemaMetadata`, `VertexConfig`, `Vertex`, `EdgeConfig`, `Edge`, `Resource`,
    `WeightConfig`, `Field`, and actor configs are Pydantic models
  - Validation, YAML/dict loading via `model_validate()` / `from_dict()` / `from_yaml()`, and
    consistent serialization
  - Backward compatible: `resources` accepts empty dict as empty list; field/weight inputs accept
    strings, `Field` objects, or dicts

## [1.4.5] - 2026-02-02

### Added

- **Inferencer**: Row count estimates and row samples
- **Discard disconnected vertices**: Option to discard disconnected vertices during graph operations

### Changed

- **clean_start**: Refactored into `recreate_schema` and `clear_data` for clearer separation of
  schema and data reset
- **output_config**: Renamed to `target_db_config`

## [1.4.3] - 2026-01-25

### Added

- **SchemaSanitizer for TigerGraph**: Added comprehensive schema sanitization for TigerGraph
  compatibility
  - `SchemaSanitizer` class in `graflo.hq.sanitizer` module for sanitizing schema attributes
  - Sanitizes vertex names and field names to avoid reserved words (appends `_vertex` suffix for
    vertex names, `_attr` for attributes)
  - Sanitizes edge relation names to avoid reserved words and collisions with vertex names (appends
    `_relation` suffix)
  - Normalizes vertex indexes for TigerGraph: ensures edges with the same relation have consistent
    source and target indexes
  - Automatically applies field index mappings to resources when indexes are normalized
  - Handles field name transformations in TransformActor instances to maintain data consistency
- **Vertex `dbname` field**: Added `dbname` field to `Vertex` class for database-specific vertex
  name mapping
  - Allows specifying a different database name than the logical vertex name
  - Used by SchemaSanitizer to store sanitized vertex names for TigerGraph compatibility
- **Edge `relation_dbname` property**: Added `relation_dbname` property to `Edge` class for
  database-specific relation name mapping
  - Returns sanitized relation name if set, otherwise falls back to `relation` field
  - Used by SchemaSanitizer to store sanitized relation names for TigerGraph compatibility
  - Supports setter for updating the database-specific relation name
- **GraphEngine orchestrator**: Added `GraphEngine` class as the main orchestrator for graph
  database operations
  - Coordinates schema inference, connector creation, and data ingestion workflows
  - Provides unified interface: `infer_schema()`, `create_bindings()`, and `ingest()` methods
  - Integrates `InferenceManager`, `ResourceMapper`, and `Caster` components
  - Supports target database flavor configuration for schema sanitization
  - Located in `graflo.hq.graph_engine` module

## [1.4.0] - 2026-01-15

### Added

- reserved Tigergraph words are modified during automated schema generation

### Removed

- `pyTigergraph` dependence remove

## [1.3.11] - 2026-01-12

### Added

- **TigerGraph Version 4+ Compatibility Enhancements**: Improved support for TigerGraph 4.1+ and
  4.2.x versions
  - **Automatic Version Detection**: Connection now auto-detects TigerGraph version and adjusts
    behavior accordingly
    - Parses version from various formats returned by `getVersion()` API
    - Supports manual version override via `TigergraphConfig.version` field
    - Handles version strings like "release_4.2.2_09-29-2025", "4.2.1", "v4.2.1"
  - **REST API URL Compatibility**: Automatic URL construction based on TigerGraph version
    - TigerGraph 4.2.2+: Uses direct REST API endpoints (no prefix)
    - TigerGraph 4.2.1 and older: Adds `/restpp` prefix to REST API URLs
    - Fixes production deployment issues with TigerGraph 4.2.1
  - **Token-Based Authentication (Recommended)**: Enhanced token authentication support
    - Automatic API token generation from secrets using `getToken()`
    - Bearer token authentication for REST API calls (prioritized over Basic Auth)
    - Stores and reuses tokens for the connection lifetime
    - Token expiration logging for monitoring
    - Fallback to HTTP Basic Auth if token generation fails
  - **Python 3.11+ Exception Compatibility**: Added `@_wrap_tg_exception` decorator
    - Handles `TigerGraphException` objects that lack `add_note()` method (required by Python 3.11+)
    - Wraps exceptions as `RuntimeError` to avoid attribute errors
    - Applied to all key methods: `init_db()`, `create_database()`, `delete_database()`,
      `_define_schema_local()`, `define_schema()`, `define_indexes()`, `execute()`,
      `upsert_docs_batch()`
    - Future-proofs for Python 3.11+ while maintaining Python 3.10 compatibility

### Changed

- **TigerGraph Port Configuration for Version 4+**: Updated default ports to align with TigerGraph
  4.1+ architecture
  - **Port 9000 (REST++)**: Marked as internal-only in TG 4.1+ (not publicly accessible)
  - **Port 14240 (GSQL Server)**: Now the primary interface for all API requests in TG 4.1+
  - Changed default `port` from 9000 → 14240 in `TigergraphConfig._get_default_port()`
  - Both `restppPort` and `gsPort` now default to 14240 for TigerGraph 4+ compatibility
  - Docker configurations with custom port mappings continue to work via explicit port settings
  - Added comprehensive documentation about port architecture changes in TG 4+
- **Enhanced TigerGraph Documentation**: Added extensive TigerGraph 4+ integration guide
  - Created `docs/tigergraph_v4_guide.md` with comprehensive TG 4+ usage examples
  - Port configuration best practices for vanilla TG 4+ and Docker deployments
  - Token authentication setup and benefits
  - Version compatibility details and migration guide
  - Environment variable configuration examples
  - Troubleshooting guide for common issues
  - Enhanced class docstrings in `TigerGraphConnection` and `TigergraphConfig` with usage examples
- Docs: Added comprehensive TigerGraph 4+ integration guide covering:
  - Port configuration changes (9000 → 14240)
  - Token-based authentication (recommended approach)
  - Version compatibility and auto-detection
  - Migration from older TigerGraph versions
  - Best practices for production deployments
  - Environment variable configuration
  - Troubleshooting common connection issues

## [1.3.10] - 2026-01-07

### Added

- **Docker management scripts**: Added unified docker service management scripts
  - `start-all.sh`: Start all docker compose services at once with automatic SPEC detection from
    `.env` files
  - `stop-all.sh`: Stop all docker compose services with profile-based management
  - `cleanup-all.sh`: Remove containers, volumes, and optionally images with flexible options
  - Automatic detection of `SPEC` variable from each `.env` file (defaults to `graflo`)
  - Profile-based service management for organized docker orchestration
- **Memgraph documentation**: Added comprehensive Memgraph support documentation
  - Added Memgraph to main README.md database support list
  - Added Memgraph configuration examples to quickstart guide
  - Added Memgraph to docker/README.md with connection details (Bolt port 7687)
  - Added Memgraph to documentation reference index
- **TigerGraph robust schema definition and ingestion**: Enhanced TigerGraph support with improved
  reliability
  - **Schema Change Job Approach**: Uses SCHEMA_CHANGE jobs for local schema definition within
    graphs
    - More reliable than global vertex/edge creation approach
    - Better integration with TigerGraph's graph-scoped schema model
    - Automatic schema verification after creation to ensure types were created correctly
  - **Automatic Edge Discriminator Handling**: Automatically adds indexed fields to edge weights
    when missing
    - Required for TigerGraph discriminators (allows multiple edges of same type between same
      vertices)
    - Ensures discriminator fields are also edge attributes (TigerGraph requirement)
    - Handles both explicit indexes and relation_field for backward compatibility
  - **Robust Edge Ingestion with Fallback**: Enhanced batch edge insertion with automatic fallback
    - Failed batch payloads automatically retry with individual edge upserts
    - Preserves original edge data for fallback operations
    - Better error recovery and data integrity
  - **Improved Error Handling**: More lenient error detection and better error messages
    - Case-insensitive vertex type comparison (handles TigerGraph capitalization)
    - Better error messages with detailed schema verification results
    - Graceful handling of schema change job errors

### Changed

- **Improved connection typing and signatures**: Enhanced type hints and method signatures across
  all database connectors
  - Improved type annotations for ArangoDB, Neo4j, TigerGraph, FalkorDB, and Memgraph connection
    classes
  - Better IDE support and type checking for database connection methods
  - Enhanced method signatures for better developer experience
- **Neo4j Community Edition support**: Improved handling of Neo4j Community Edition limitations
  - Gracefully handles unsupported CREATE DATABASE command in Community Edition
  - Automatically continues with default database when database creation fails
  - Clearer error messages indicating Community Edition limitations

## [1.3.9] - 2026-01-06

### Added

- **FalkorDB documentation**: Added comprehensive FalkorDB support documentation across all
  documentation files
  - Added FalkorDB to main README.md database support list
  - Added FalkorDB to examples and quickstart guides
  - Added FalkorDB web interface access information (port 3001)
  - Added FalkorDB to documentation reference index

### Changed

- **Enhanced PostgreSQL Schema Inference documentation**: Significantly improved documentation
  clarity and prominence
  - Added explicit requirements section: normalized databases (3NF) with proper primary keys (PK)
    and foreign keys (FK) decorated
  - Clarified that intelligent heuristics are used to classify tables as vertices or edges
  - Made PostgreSQL schema inference feature more prominent in main documentation (moved to top of
    Key Features)
  - Added cross-references to Example 5 from multiple documentation locations
  - Enhanced Example 5 with detailed requirements and heuristics explanation
  - Updated all documentation to consistently mention PK/FK requirements and heuristics
- **Database port information updates**: Updated all documentation with correct port numbers from
  docker .env files
  - ArangoDB: Updated to port 8535 (from docker/arango/.env, standard port 8529)
  - Neo4j: Updated to port 7475 (from docker/neo4j/.env, standard port 7474)
  - TigerGraph: Updated to port 14241 (from docker/tigergraph/.env, standard port 14240)
  - FalkorDB: Port 3001 (from docker/falkordb/.env)
  - Added notes about standard ports vs. configured ports in docker setup
- **Documentation structure improvements**: Enhanced documentation organization
  - Added "Step 2.5: Choose Target Graph Database" section in Example 5
  - Added "Viewing Results in Graph Database Web Interfaces" section with detailed access
    information
  - Improved examples index to highlight PostgreSQL schema inference feature
  - Enhanced quickstart guide with PostgreSQL schema inference requirements

## [1.3.6] - 2025-12-17

### Added

- **Database-agnostic terminology**: Renamed database-specific terminology to be more generic
  - `Edge.collection_name` → `Edge.database_name`: More generic field name that works across all
    database types
    - For ArangoDB, `database_name` corresponds to the edge collection name
    - For TigerGraph, used as fallback identifier when relation is not specified
    - For Neo4j, unused (relation is used instead)
  - Updated all references throughout codebase to use `database_name` instead of `collection_name`
  - Removed ArangoDB-specific "collection" terminology from `Vertex` and `VertexConfig` classes
    - Replaced with generic "vertex" or "vertex class" terminology
    - Updated variable names: `_vcollection_numeric_fields_map` → `_vertex_numeric_fields_map`
    - Updated error messages and documentation to use database-agnostic terms
- **Enhanced PostgreSQL example documentation**: Significantly improved Example 5 documentation
  - Added detailed explanations of schema inference process
  - Added visual diagrams showing graph structure, vertex fields, and resource mappings
  - Explained data flow from PostgreSQL to graph database
  - Added step-by-step breakdown of what happens during each phase
  - Included resource mapping diagrams for all table types
- **Improved schema file discovery**: Enhanced `generate_examples_figs.sh` script
  - Now handles files ending with `schema.yaml` (e.g., `generated-schema.yaml`)
  - Uses pattern matching to find schema files instead of hardcoded filename
  - More flexible for generated or custom-named schema files

## [1.3.5] - 2025-12-16

### Added

- **Unified Database Configuration Architecture**: Simplified database configuration system
  - **Capability-based Design**: Replaced `GraphDBConfig`/`SourceDBConfig` hierarchy with capability
    sets
    - `SOURCE_DATABASES`: Set of database types that can be used as data sources
    - `TARGET_DATABASES`: Set of database types that can be used as targets
    - `can_be_source()`: Method to check if a database can be used as a source
    - `can_be_target()`: Method to check if a database can be used as a target
  - **Unified Schema/Database Structure**: Added unified internal structure for database hierarchy
    - `database`: Database name (for SQL) or backward compatibility field (for graph DBs)
    - `schema_name`: Schema/graph name (unified internal structure)
    - `effective_database`: Property that returns the effective database name based on DB type
    - `effective_schema`: Property that returns the effective schema/graph name based on DB type
    - Database-specific mapping delegated to concrete config classes:
      - **PostgreSQL**: `database` → effective_database, `schema_name` → effective_schema
      - **ArangoDB**: `database` → effective_schema (no database level)
      - **Neo4j**: `database` → effective_schema (no database level)
      - **TigerGraph**: `schema_name` → effective_schema (no database level)
  - **Automatic Schema Fallback**: `Caster` now automatically uses `Schema.general.name` as fallback
    when `effective_schema` is not set in configuration
  - **Environment Variable Support for Schema**: Added `POSTGRES_SCHEMA_NAME` and
    `TIGERGRAPH_SCHEMA_NAME` environment variables for schema configuration

## [1.3.4] - 2025-12-12

### Changed

- **Data Source Architecture**: Formalized data source types as a separate layer from Resources
  - New `graflo.data_source` package with abstract base classes and implementations
  - `AbstractDataSource`: Base class for all data sources with unified batch iteration interface
  - `DataSourceType` enum: FILE, API, SQL, IN_MEMORY
  - `DataSourceRegistry`: Maps multiple data sources to Resources
  - `DataSourceFactory`: Factory for creating appropriate data source instances
- **File Data Sources**: Refactored file handling into formal data sources
  - `FileDataSource`: Base class for file-based data sources
  - `JsonFileDataSource`: JSON file data source
  - `JsonlFileDataSource`: JSONL (JSON Lines) file data source
  - `TableFileDataSource`: CSV/TSV file data source with configurable separator
- **REST API Data Source**: Full support for REST API endpoints as data sources
  - `APIDataSource`: REST API connector with comprehensive HTTP configuration
  - `APIConfig`: Configuration for API endpoints including:
    - URL, HTTP method, headers
    - Authentication (Basic, Bearer, Digest)
    - Query parameters, timeouts, retries
    - SSL verification
  - `PaginationConfig`: Flexible pagination support
    - Offset-based pagination
    - Cursor-based pagination
    - Page-based pagination
    - Configurable JSON paths for data extraction
- **SQL Data Source**: SQL database support using SQLAlchemy
  - `SQLDataSource`: SQL database connector
  - `SQLConfig`: SQLAlchemy-style configuration
    - Connection string support
    - Parameterized queries
    - Pagination support
    - Database-agnostic query execution
- **In-Memory Data Source**: Support for Python objects as data sources
  - `InMemoryDataSource`: Handles list[dict], list[list], and pd.DataFrame
  - Automatic conversion of list[list] to list[dict] using column names
- **CLI Integration**: Enhanced CLI to support data source configuration
  - `--data-source-config-path`: Load data sources from configuration file
  - Support for API, SQL, and file data sources via configuration
  - Backward compatible with existing file-based ingestion
- **Dependencies**: Added required packages for new features
  - `requests>=2.31.0`: For REST API data sources
  - `sqlalchemy>=2.0.0`: For SQL data sources
  - `urllib3>=2.0.0`: For HTTP retry functionality
- **PostgreSQL Schema Inference**: Automatic schema generation from PostgreSQL 3NF databases
  - `PostgresConnection`: PostgreSQL connection and schema introspection implementation
  - `PostgresSchemaInferencer`: Infers complete graflo Schema from PostgreSQL database schemas
    - Automatically identifies vertex-like and edge-like tables
    - Infers vertex configurations with typed fields from table columns
    - Infers edge configurations from foreign key relationships
    - Maps PostgreSQL data types to graflo Field types
  - `PostgresResourceMapper`: Maps PostgreSQL tables to graflo Resources
  - `PostgresTypeMapper`: Converts PostgreSQL types (INTEGER, VARCHAR, TIMESTAMP, etc.) to graflo
    Field types
  - `infer_schema_from_postgres()`: Convenience function for one-step schema inference
  - `create_resources_from_postgres()`: Creates Resource mappings from PostgreSQL tables
  - Full support for PostgreSQL schema introspection including:
    - Table and column metadata extraction
    - Foreign key relationship detection
    - Primary key identification
    - Data type mapping
- **Typed Fields for Schema Definitions**: Enhanced field type support throughout the schema system
  - **Vertex Fields**: `Vertex.fields` now supports typed `Field` objects in addition to strings
    - Fields can be specified as strings (backward compatible), `Field` objects, or dicts
    - Type information preserved for databases that require it (e.g., TigerGraph)
    - Automatic normalization to `Field` objects internally while maintaining string-like behavior
  - **Edge Weight Fields**: `WeightConfig.direct` now supports typed `Field` objects
    - Weight fields can specify types (e.g., `Field(name="date", type="DATETIME")`)
    - Supports strings, `Field` objects, or dicts for flexible configuration
    - Type information enables better validation and database-specific optimizations
  - **Field Type System**: Comprehensive type support with `FieldType` enum
    - Supported types: `INT`, `FLOAT`, `BOOL`, `STRING`, `DATETIME`
    - Type validation and normalization from strings to enum values
    - Backward compatible: fields without types default to `None` (suitable for databases like
      ArangoDB)
- **Database Configuration Architecture Simplification**: Unified and simplified database
  configuration
  - **Renamed `BackendType` to `DBType`**: More accurate naming reflecting unified database
    configuration
    - Updated all references throughout codebase
    - `BACKEND_TYPE_MAPPING` → `DB_TYPE_MAPPING`
  - **Removed Intermediate Config Classes**: Simplified inheritance hierarchy
    - Removed `GraphDBConfig` abstract class
    - Removed `SourceDBConfig` abstract class
    - All config classes (`ArangoConfig`, `Neo4jConfig`, `TigergraphConfig`, `PostgresConfig`) now
      inherit directly from `DBConfig`
    - `connection_type` property moved to base `DBConfig` class
  - **Fixed Field Shadowing Warning**: Renamed `schema` field to `schema_name` to avoid conflict
    with Pydantic `BaseSettings.schema`
    - Field accepts both `"schema"` and `"schema_name"` keys in dict/JSON input (via validation
      alias)
    - Environment variables use `SCHEMA_NAME` suffix (e.g., `POSTGRES_SCHEMA_NAME`,
      `TIGERGRAPH_SCHEMA_NAME`)
  - **Updated ConnectionManager**: Now uses `can_be_target()` method instead of `isinstance` checks
    - More flexible and extensible design
    - Clear error messages when database type cannot be used as target
- **Caster Refactoring**: Updated `Caster` to use data source architecture
  - `process_resource()`: Now accepts configuration dicts, file paths, or in-memory data
  - `ingest()`: Wrapper that creates FileDataSource instances internally (renamed from
    `ingest_files()`)
  - `ingest_data_sources()`: New method for ingesting from DataSourceRegistry
  - `process_data_source()`: New method for processing individual data sources
  - **Automatic Schema Fallback**: Uses `Schema.general.name` when `effective_schema` is not set
  - **Ingestion Parameters Consolidation**: Refactored `Caster` to use `IngestionParams` as a single
    attribute
    - Replaced individual attributes (`clean_start`, `n_cores`, `max_items`, `batch_size`, `dry`)
      with `ingestion_params: IngestionParams`
    - `Caster.__init__()` now accepts `ingestion_params` parameter (backward compatible with kwargs)
    - All ingestion parameters are now centralized in the `IngestionParams` Pydantic model
    - Improved type safety and consistency across ingestion methods
  - Maintains full backward compatibility with existing code
- **Parallel Processing Simplification**: Consolidated threading and multiprocessing parameters
  - Removed redundant `n_threads` parameter from `IngestionParams` and CLI
  - `n_cores` now controls both multiprocessing (number of processes) and threading
    (ThreadPoolExecutor workers)
  - Simplified API: single parameter controls all parallel execution
  - Updated CLI: removed `--n-threads` option, `--n-cores` now controls both process and thread
    counts
- **Resource vs DataSource Separation**: Clear separation of concerns
  - Resources: Define semantic transformations (how data becomes a graph)
  - DataSources: Define data retrieval (where data comes from)
  - Many DataSources can map to the same Resource
- **Package Structure Refactoring**: Renamed `backend` package to `db` for clarity
  - `graflo.backend` → `graflo.db` (all database-related code)
  - `graflo.backend.connection` → `graflo.db.connection` (connection configuration)
  - Updated all imports and references throughout codebase
  - Maintains backward compatibility through import aliases where applicable
- **Backend Configuration Refactoring**: Complete refactor of database connection configuration
  system
  - **Pydantic-based Configuration**: Replaced dataclass-based configs with Pydantic `BaseSettings`
    - `DBConfig`: Abstract base class with `uri`, `username`, `password` fields
    - `ArangoConfig`, `Neo4jConfig`, `TigergraphConfig`, `PostgresConfig`: Database-specific config
      classes
    - Environment variable support with prefixes (`ARANGO_`, `NEO4J_`, `TIGERGRAPH_`, `POSTGRES_`)
    - Automatic default port handling when port is missing from URI
    - Support for custom prefixes via `from_env(prefix="USER")` for multiple configs
  - **Renamed `ConnectionKind` to `DBType`**: More accurate naming for database types (final naming:
    `ConnectionKind` → `BackendType` → `DBType`)
  - **Removed `ConfigFactory`**: Replaced with direct config instantiation and
    `DBConfig.from_dict()`
    - Use `ArangoConfig.from_docker_env()` to load from docker `.env` files
    - Use `ArangoConfig()`, `Neo4jConfig()`, `TigergraphConfig()`, `PostgresConfig()` for direct
      instantiation
    - Use `DBConfig.from_dict()` for loading from configuration files
  - **Separated WSGI Configuration**: Moved `WSGIConfig` to separate `wsgi.py` module
    - WSGI is not a database backend, so it no longer inherits from `DBConfig`
    - Removed `WSGI` from `DBType` enum
  - **Backward Compatibility**: `from_dict()` handles old field names (`url` → `uri`, `cred_name` →
    `username`, etc.)
  - **Breaking Changes**:
    - `ConnectionKind` → `BackendType` → `DBType` (final naming)
    - `ConfigFactory` removed (use `DBConfig.from_dict()` or direct config classes)
    - `*ConnectionConfig` aliases removed (use `*Config` names directly: `ArangoConfig`,
      `Neo4jConfig`, `TigergraphConfig`, `PostgresConfig`)
    - `GraphDBConfig` and `SourceDBConfig` removed (all configs inherit from `DBConfig`)
    - `connection_type` field removed (now a computed property from class type)
    - `schema` field renamed to `schema_name` (accepts `"schema"` key in dict/JSON for backward
      compatibility via validation alias)

### Deprecated

- `ChunkerFactory`: Still functional but now used internally by FileDataSource
- Direct file path processing: Use DataSource configuration for new code

### Fixed

- **File Discovery Path Bug**: Fixed incorrect path combination in `Caster.discover_files()`
  - Previously combined `fpath` with `pattern.sub_path` again, causing `data/data` errors
  - Now correctly uses `fpath` directly as the search directory
  - Fixes `FileNotFoundError` when using `FileConnector` with `sub_path` in ingestion

## [1.2.1] - 2025-11-09

### Added

- **`any_key` parameter for `DescendActor`**: Added support for processing all keys in a dictionary
  dynamically
  - When `any_key: true` is set, `DescendActor` will iterate over all key-value pairs in the
    document dictionary
  - Useful for handling nested structures where you want to process all keys without explicitly
    listing them
  - Simplifies configuration for cases like package dependencies where multiple relationship types
    exist
  - Automatically displayed in actor tree visualizations

### Changed

- **Python version requirement**: Reduced minimum Python version requirement from 3.11 to 3.10
  - Updated `requires-python` to `~=3.10.0` in `pyproject.toml`
  - Maintains compatibility with Python 3.10 while using modern type hints

## [1.2.0] - 2025-11-06

### Added

- **TigerGraph backend support**: Full support for TigerGraph as a graph database backend
  - Complete implementation of `TigerGraphConnection` with all core operations
  - Support for vertex and edge creation, deletion, and querying
  - Integration with TigerGraph REST++ API for efficient data operations
  - Support for GSQL queries and schema management
  - Edge fetching with support for complex vertex IDs
  - Graph statistics and metadata operations
  - Server-side filtering and querying using REST++ API
  - Field type-aware filter generation for proper REST++ filter formatting

### Changed

- **API refactoring**: Renamed `delete_collections` to `delete_graph_structure` for better clarity
  - Method now uses `vertex_types` and `graph_names` parameters instead of `cnames` and `gnames`
  - Updated terminology across codebase to use generic "vertex type" and "edge type" instead of
    database-specific "collection" terminology
  - Added comprehensive documentation about database organization terminology differences between
    ArangoDB, Neo4j, and TigerGraph
- Docs: Added comprehensive database organization terminology documentation explaining:
  - ArangoDB: Database → Collections (vertex/edge) → Graphs
  - Neo4j: Database → Labels (vertex types) → Relationship Types (edge types)
  - TigerGraph: Graph (like database) → Global Vertex/Edge Types → Associated with graphs

## [1.0.1] - 2025-08-26

### Changed

Package renamed from `graphcast` to `graflo`.


## [1.0.0] - 2025-08-25

### Added

- `LocationIndex` type for better location handling
- `VertexRep` class for vertex representation
- `keep_vertex_name` option in ABCFields
- Enhanced type annotations throughout the codebase
- Better error handling and validation

### Changed

- **Major refactoring of Edge class architecture:**
  - Removed `EdgeCastingType` dependency and related casting logic
  - Simplified Edge class by removing complex discriminant handling
  - Renamed fields for clarity:
    - `source_discriminant` → `match_source`
    - `target_discriminant` → `match_target`
    - `source_relation_field` → `relation_field`
    - `target_relation_field` → removed (unified into single `relation_field`)
  - Removed `non_exclusive` field and related logic
  - Simplified weight configuration by removing `source_fields` and `target_fields`
  - Edge casting type is now determined automatically based on match fields
- **Actor system improvements:**
  - Added `LocationIndex` parameter to all actor `__call__` methods
  - Removed `discriminant` parameter from `VertexActor` constructor
  - Enhanced actor initialization with better type hints and validation
  - Improved vertex merging with `merge_doc_basis_closest_preceding`
- **Core architecture changes:**
  - Replaced `EdgeCastingType.PAIR_LIKE`/`PRODUCT_LIKE` with simplified logic
  - Added `VertexRep` class for better vertex representation
  - Enhanced `ABCFields` with `keep_vertex_name` option
  - Improved type annotations using `TypeAlias`
- **Dependency updates:**
  - Updated numpy from 2.2.5 to 2.3.2
  - Updated pandas from 2.2.3 to 2.3.2
  - Updated networkx from 3.4.2 to 3.5
  - Updated pytest from 8.3.5 to 8.4.1
  - Updated python-arango from 8.1.6 to 8.2.2
  - Added pandas-stubs 2.3.0.250703 for better type support
  - Added tabulate 0.9.0 for table formatting
  - Added types-pytz 2025.2.0.20250809 for type annotations

### Removed

- `EdgeCastingType` enum and related casting logic
- Complex discriminant handling in Edge class
- `source_collection` and `target_collection` fields (now private)
- `non_exclusive` field from Edge class
- `source_fields` and `target_fields` from WeightConfig
- `_reset_edges()` method from EdgeConfig

## [0.14.0] - 2025-05-16

### Changed

- Refactored Tree-like and table-like resources to `Resource`, using actors. All schema configs must
  be adopted.

## [0.13.14] - 2024-08-27

    `manange_dbs` script accepts parameters parameters `--db-host`, `--db-password` and `--db-user`
      (defaults to `root`).

## [0.13.6] - 2024-02-04

## [0.13.5] - 2024-01-24

## [0.13.0] - 2024-01-08

### Added

- `cli/plot_schema.py` became a standalone script available with the package installation
- basic `neo4j` ingestion added:
  - create_database
  - delete_database
  - define_vertex_indices
  - define_edge_indices
  - delete_collections
  - init_db
  - upsert_docs_batch
  - insert_edges_batch

### Changed

- In `Vertex`
  - `index` and `extra_index` are joined into `indexes`
- In VertexConfig
  - `collections` became `vertices`
  - `blanks` became `blank_vertices`
  - it now contains `list[Vertex]` not `dict`
  - each `Vertex` contains field `name` that was previously the key
- In `EdgeConfig`
  - `main` became `edges`
  - `extra` became `extra_edges`
- In `MapperNode`
  - edge is now defined under `edge` attribute of `MapperNode` instead of being a union with it
  - `maps` key becomes `children`
  - `type`: `dict` becomes `type`: `vertex`

### Fixed

- ***

## [0.12.0] - 2023-12-01

### Added

- `cli/plot_schema.py` became a standalone script available with the package installation
- basic `neo4j` ingestion added:
  - create_database
  - delete_database
  - define_vertex_indices
  - define_edge_indices
  - delete_collections
  - init_db
  - upsert_docs_batch
  - insert_edges_batch

### Changed

- in `ingest_json_files`: ncores -> n_threads
- schema config changes:
  - `type` specification removed in Transform (field mapping) specification, whenever ambiguous,
    `image` is used
- `ConnectionConfigType` -> `DBConnectionConfig`

### Fixed

- ***

## [0.11.5] - 2023-08-30

### Changed

- in `ingest_json_files`: ncores -> n_threads
- in `ingest_tables`: n_thread -> n_threads
- added a single entry point for file ingestion : `ingest` (renamed from `ingest_files`)
- added docker-compose config for Arango; all tests talk to it automatically
- `init_db` now is member of `Connection`
- Introduced `InputType` as `Enum` : {`TABLE`, `JSON`}

### Fixed

- not more info level logging, only debug

## [0.11.3] - 2023-06-24

### Changed

- dev dependency were moved to `dev` group, graphviz was moved to extra group

### Fixed

- suthing version

## [0.11.2] - 2023-06-20

### Changed

- introduced `DataSourceType` as `Enum` instead of `str`

### Fixed

- schema plotting for tables and jsons

## [0.11.1] - 2023-06-14

### Added

- versions via tags
- changelog.MD
