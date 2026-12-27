# Aspects

Every graph sooner or later has to answer questions that are not about its
domain: *where did this fact come from? who reported it? what was this value
last March?* No domain schema owns the types that answer them, and every team
that adds them by hand names and keys them differently.

An **aspect** is such a vocabulary, packaged once: a small set of vertex and
edge types, grounded in a W3C standard, that GraFlo adds to any manifest. You
do not copy it into your schema; you **lift** your manifest with it, and the
lift writes the change as [ops](manifest_evolution.md) you review before
anything is applied.

Four aspects ship with GraFlo:

| Aspect | Adds | Answers | Standard | Needs a spec |
|---|---|---|---|---|
| `provenance` | `SourceRecord`, `Agent`, `Activity`, `wasDerivedFrom`, `wasAttributedTo`, `wasGeneratedBy` | where a fact was read from, who produced that record, and in which run | PROV-O | no |
| `state` | `<Type>State`, `<Type>Observation`, `specializationOf`, `hasFeatureOfInterest` | how a fact changed over time, and what was measured in which unit | PROV-O, SOSA, QUDT | yes |
| `access` | a reserved `access_zones` label on every type and edge | which readers may see each element | — | yes |
| `aggregate` | an `aggregate` block on every resource, member marks, `maintained: true` | which resource writes each type, property and edge, and what a record replaces | — | no |

They are independent. `provenance` and `state` are lifted by default; `access`
and `aggregate` only when you name them.

## Lifting a manifest

```bash
graflo lift manifest.yaml --aspect provenance -o lifted.yaml
graflo lift manifest.yaml --spec lift.yaml --emit-ops ops.yaml -o lifted.yaml
```

The first lifts `provenance` alone, which needs no spec. The second lifts both
aspects; `lift.yaml` is a [lift spec](#the-lift-spec). `--emit-ops` writes the
plan, `--dry-run` writes nothing, and the lifted manifest is checked against the
[`world-model` profile](world_model_profile.md) unless you pass `--no-check`.

From Python:

```python
from graflo.architecture.evolution import apply_evolution, invert_ops
from graflo.architecture.evolution.aspects import LiftSpec, plan_lift

ops = plan_lift(manifest, LiftSpec(provenance_for=["Ticket"]), aspects=["provenance"])
lifted = apply_evolution(manifest, ops)
undo, blockers = invert_ops(ops, manifest=manifest)
```

The plan lists everything it adds before anything it removes: groundings,
directions and units first, then the state types, then the provenance types,
and last the removal of properties that moved onto a state type. `ASPECTS`
lists the aspects by name, each with a `version` that moves when its
vocabulary or what it plans changes.

A lift changes the **schema only**, except `aggregate`, which writes the
resources' blocks. Nothing fills the new types until a resource does; see [Filling the provenance types](#filling-the-provenance-types).

### What if the manifest already has some of the vocabulary?

A lift adds what the manifest lacks and keeps what it already declares. An
existing type, edge or property of the aspect's vocabulary is kept and gains
only its missing parts:

| Already declared | The lift |
|---|---|
| nothing of that name | adds the type, edge or property |
| the same thing | keeps it |
| a type without some of the aspect's properties | adds those properties |
| a type, edge or property with no IRI | adds the aspect's IRI |
| further properties, secondary identities, a description | keeps them as they are |
| another key, IRI, property type, `reserved` or `merge`, or another `directed` on an edge | refuses |

Lifting twice is the same as lifting once. Composing manifests that each carry
part of the vocabulary and then lifting gives the same schema as lifting each
one and then composing them.

## Recording a lift

What a lift adds looks the same as vocabulary declared by hand, so a lifted
manifest cannot show which aspects produced it. Record the lift in a commit
store to keep that:

```bash
graflo lift manifest.yaml --spec lift.yaml -o lifted.yaml -m "lift aspects"
```

`-m` records a commit of kind `lift` whose one parent is the commit holding
`manifest.yaml`. The manifest must already be in the store (`--store`, default
`.graflo/commits`), or the command exits 2. The commit holds the planned ops and
a lift recipe: the aspects in the order named, the version of each, the spec
without its defaults, and the graflo version. The written manifest names the
commit and the recipe in `metadata.provenance`. Lifting a manifest that already
carries the aspects records nothing.

From Python:

```python
from graflo.architecture.evolution.aspects import build_lift_recipe, plan_lift
from graflo.architecture.evolution.lift_commit import build_lift_commit

ops = plan_lift(manifest, spec, aspects=["provenance"])
recipe = build_lift_recipe(manifest, spec, aspects=["provenance"])
commit = build_lift_commit(manifest, ops, parent=parent_id, recipe=recipe)
```

To retract a lift, revert its commit with `graflo revert`. To lift again after
the manifest has changed or an aspect's version has moved, plan from the
recorded recipe:

```python
from graflo.architecture.evolution.aspects import plan_relift, recipe_drift
from graflo.architecture.evolution.lift_commit import lift_recipe_of

recipe = lift_recipe_of(commit)
recipe_drift(recipe)  # aspects whose version moved: {"provenance": (1, 3)}
ops = plan_relift(recipe, manifest)
```

The record says what was lifted and how. Whether a manifest carries an aspect
is still read from its schema.

## The provenance aspect

Four types and their edges:

| Type | Key | Properties | Grounded as |
|---|---|---|---|
| `SourceRecord` | `source_record_id` | `source_uri`, `media_type`, `content_hash`, `written_at`, `retrieved_at`, `lake_key`, `lake_pointer` | `prov:Entity` |
| `Agent` | `agent_id` | `label`, `agent_kind` | `prov:Agent`, `sosa:Sensor` |
| `Activity` | `activity_id` | `activity_kind`, `started_at` (`prov:startedAtTime`), `ended_at` (`prov:endedAtTime`) | `prov:Activity` |
| `Assertion` | `assertion_id`, a hash | `subject_type`, `subject_key`, `predicate` (`rdf:predicate`), `value`, `object_type`, `polarity`, `modality`, `valid_from` (`time:hasBeginning`), `valid_to` (`time:hasEnd`), `granularity`, `quote`, `span_start`, `span_end`, `basis`, `record_hash` | `rdf:Statement` |

| Edge | Properties | Grounded as |
|---|---|---|
| `<Type> -wasDerivedFrom-> SourceRecord` | — | `prov:wasDerivedFrom` |
| `SourceRecord -wasAttributedTo-> Agent` | `role` | `prov:wasAttributedTo` |
| `SourceRecord -wasGeneratedBy-> Activity` (`merge: replace`) | — | `prov:wasGeneratedBy` |
| `SourceRecord -mentions-> <Type>` | — | `schema:mentions` |
| `Assertion -wasDerivedFrom-> SourceRecord` | — | `prov:wasDerivedFrom` |
| `Assertion -wasGeneratedBy-> Activity` (`merge: replace`) | — | `prov:wasGeneratedBy` |
| `Assertion -wasAttributedTo-> Agent` (`merge: replace`) | — | `prov:wasAttributedTo` |
| `Assertion -subject-> <Type>` | — | `rdf:subject` |
| `Assertion -object-> <Type>` | — | `rdf:object` |

`written_at` is when the record itself was written, grounded as `prov:generatedAtTime`: a
relative time in its text ("this morning") is read against it. `retrieved_at` is when it was read.
`lake_key` is the opaque address a [lake](../../guides/lake.md) returned for the stored payload, and
`lake_pointer` a JSON pointer into it (`""` for the whole payload).

A `SourceRecord` is the record a fact was read from: a document, a message, an
API response, a table row. It holds the record's **address and content hash,
never its content**; the content stays where it was stored, and the graph
points at it. An `Agent` is whoever or whatever produced the record: a person,
a team, a sensor, a system. `role` says how, such as `author` or `reporter`.
An `Activity` is the run that produced records: a pull from a source, an
upload. `ended_at` stays unset while the run is open. A record folds its
versions, so its one `wasGeneratedBy` edge names the run behind its current
version; earlier runs are in the history of the store. A cast, the run in which
statements were read from records, is an `Activity` too. To record more of a
run, such as the model that read the records, declare your own properties on
`Activity` before you lift.

Which types gain `wasDerivedFrom`:

- the types you name in the spec's `provenance_for`;
- every `<Type>State` and `<Type>Observation`, when the `state` aspect is
  lifted too.

`SourceRecord -wasAttributedTo-> Agent` and `SourceRecord -wasGeneratedBy->
Activity` are added even when nothing else is, so the schema can always say who
produced a record and in which run.

An `Assertion` is one statement a record makes, one triple: its `subject` edge
is the entity, `predicate` names the property or relation stated, and the value
is a literal `value` for a property (text, read back as the property's type) or
an `object` edge for a relation. It keeps the `quote` it was read from, the time
the statement says it holds (`valid_from`, `valid_to`, `granularity`: `instant`,
`day`, `week`, `month` or `year`), its `modality` (`actual`, `planned` or
`hedged`), its `polarity` (`stated` or `denied`) and its `basis`, how it was
obtained: `extracted` (read from text by a model), `confirmed` (by a person) or
`recorded` (by a system of record). A fact's current value is resolved from its
assertions, which are never overwritten; `graflo.link.assertions` writes and
reads them, and `graflo.link.reconcile` keeps the stored relations to what they
resolve to (`reconcile`), or the derived types of a maintained manifest
(`reconcile_derived`). The lift adds `Assertion` when `mentions_for` names any type, with
`subject` and `object` edges to each: a type a record can name is one it can
state something about.

`assertion_id` is a hash of `subject_type`, `subject_key`, `predicate`, `value`,
`object_type` and `span_start`. For a relation, `value` is the target's key and
`object_type` its type; a property leaves `object_type` empty. These fields keep
the ends as they were stated; the edges name the entities as they are stored
now, and are what a read follows. An assertion with a record is keyed under that
record, as a member of it is, so its id is the same on a
[maintained manifest](../../guides/maintained_graph.md), where a container writer
that defines `SourceRecord` replaces a record's assertions with the record.

Its lineage is in three places: `wasDerivedFrom` names the record, `record_hash`
is that record's `content_hash` when it was read, and `wasGeneratedBy` names the
cast that read it last. On a `Statement` these are `record`, `record_hash` and
`activity`.

When a person confirms a statement, its `basis` is `confirmed` and
`wasAttributedTo` names that person's `Agent`. On a `Statement` this is `agent`,
the agent's key as `entity_key` gives it.

`mentions` says a record names an entity, for the types in the spec's
`mentions_for`. It answers "which records name this?" in one hop for any type,
including one whose facts come from elsewhere, such as a ticket named in a
message.

A source kit can declare its own `SourceRecord` with only the properties it
fills, plus its own. The lift adds the rest of the table to it, as for any
[vocabulary the manifest already has](#what-if-the-manifest-already-has-some-of-the-vocabulary).

## Filling the provenance types

A lifted `Ticket` is filled like any other type: a resource writes the ticket,
the record it came from and its author, and the two edges between them.

```yaml
ingestion_model:
    resources:
    -   name: tickets
        pipeline:
        -   vertex: Ticket
        -   vertex: SourceRecord
        -   vertex: Agent
            from: {agent_id: reporter_email, label: reporter_name}
        -   edge: {from: Ticket, to: SourceRecord, relation: wasDerivedFrom}
        -   edge: {from: SourceRecord, to: Agent, relation: wasAttributedTo}
```

Each row carries the ticket, its record's address and the reporter:

```json
{"ticket_id": "SUP-42", "title": "Pump P-200 loses pressure",
 "source_record_id": "tracker:SUP-42@3", "source_uri": "https://tracker.example/SUP-42",
 "content_hash": "sha256:9f2c", "written_at": "2026-10-17T16:42:00Z",
 "retrieved_at": "2026-10-18T09:00:00Z",
 "reporter_email": "ann@example.com", "reporter_name": "Ann Lee", "role": "reporter"}
```

`Ticket` and `SourceRecord` take the fields named like their properties;
`Agent` maps its fields with `from`. `role` lands on `wasAttributedTo`, because that edge
declares it. Give `source_record_id` a value that changes when the record
does (here the ticket and its revision), so an edited record is a new
`SourceRecord` rather than an overwrite.

## The state aspect

For each type named in the spec's `stateful`, a `<Type>State` takes the
properties that change over time:

| Type | Key | Properties |
|---|---|---|
| `<Type>State` | the type's key + `valid_from` | the type's key, the moved properties, `valid_from`, `valid_to` |
| `<Type>Observation` | the type's key + `observed_property` + `result_time` | the type's key, `observed_property`, `result_value`, `result_unit`, `result_time` |

| Edge | Grounded as |
|---|---|
| `<Type>State -specializationOf-> <Type>` | `prov:specializationOf` |
| `<Type>Observation -hasFeatureOfInterest-> <Type>` | `sosa:hasFeatureOfInterest` |

A state is keyed on its subject *and* `valid_from`, so each value is a separate
fact: a new value closes the old interval instead of overwriting it. An
observation is one measurement at one time; its unit travels in each row
(`result_unit`, a UCUM code), because one observation type holds temperatures
and pressures alike. Types named in `observed` gain an observation type.

The state aspect also makes the manifest say what it left implicit: it grounds
the types you list, states `directed` on every edge, sets the units you declare
on existing properties, and pins an identity for types that only had one by
fallback.

`stateful` may also name a relation from the type when it is single-valued
(`merge: replace`): the state row then holds the target's key in a column named
after the relation, and the edge stays on the entity as the current value. A
relation with many targets has no single value to keep history of, and is
refused.

By default the moved properties are removed from their type (`retire: move`);
`retire: keep` leaves them in place as the current value beside the history.

## The access aspect

The lift adds one field, `access_zones: LIST<INT>`, to every vertex type and
every edge of the manifest, edges without a relation included. Each label has a
merge mode, how an upsert combines its zones: `replace` (the element takes the
zones of its latest write), the default, or `union` (it keeps every zone it was
written with). The spec's `access_for` and `access_edges` name the types and
relations that take `union`. A union is written by FalkorDB, Neo4j and the file
backend; another backend refuses the write. A maintained manifest takes
`replace` only (see the aggregate aspect), so the lift refuses `union` there.

```bash
graflo lift manifest.yaml --aspect access -o lifted.yaml
```

The field is **reserved**: no document supplies it, and a type sheet, element
text or instance schema never shows it. The writer sets it from a stamp, and
refuses to write a lifted type without one:

```python
await writer.write(container, conn_conf, "messages", stamp={"access_zones": [zone_id]})
```

A traversal refuses a filter or anchor key that names `access_zones`. For
every other query, a service calls `query.refuse_reserved(schema.reserved_properties())`
before reading, and leaves the field out of what it returns. To read only what a
reader may see, pass a guard that matches the zones that reader opens; every
vertex and edge of a traversal must pass it, so a path through a hidden element
reaches nothing:

```python
from graflo.filter.onto import ComparisonOperator, FilterExpression

guard = FilterExpression(
    kind="leaf",
    field="access_zones",
    cmp_operator=ComparisonOperator.ANY_IN,
    value=[sorted(reader_zones)],
)
found = conn.graph_neighbors("Ticket", "SUP-42", hops=2, schema=schema, guard=guard)
```

`conn.nodes("Ticket", schema=schema, filters=..., guard=guard)` reads the vertices of
one type the same way, and `conn.aggregate(..., guard=guard)` counts and aggregates
only what the guard admits.

A guarded read refuses a schema with a vertex type or edge that does not declare
every field the guard names (`GuardCoverageError`), since such a type would hide
every path through it. Lift the whole manifest, and lift again after adding a
type.

A write's own lookups (an edge endpoint found by a secondary identity, an
attached record, an extra weight) take the same guard, so a write never links
to, attaches onto or copies from a vertex the guard hides:

```python
await writer.write(container, conn_conf, "messages", stamp=stamp, guard=guard)
```

An attached record lands only on a vertex whose `replace` label already equals
the stamp's: attaching links a record to a vertex and never relabels another
writer's vertex. Other attached records are not written, the rest of the batch
is, and the write raises `WriteRefusal` with check `zone-relabel`, one subject
per refused record.

An ingest stamps and guards per record: the caller passes
`IngestionParams(stamp_for=..., guard_for=...)`, each called with the
resource name and a record, and what a record casts to is written with that
record's stamp and guard only (see
[Parallelism](../ingestion/parallelism.md#a-stamp-and-a-guard-per-record)):

```python
params = IngestionParams(
    stamp_for=lambda resource, record: {"access_zones": [zone_for(record)]},
    guard_for=lambda resource, record: guard_for_zone(zone_for(record)),
)
engine.ingest(manifest=manifest, target_db_config=conn_conf, ingestion_params=params)
```

When a record moves to another zone, call `restamp_derived` before writing it
with its new stamp. Zones follow lineage: an element derived from records
(`wasDerivedFrom`, `Assertion`s included) holds the union of its sources' zones,
a stated relation the union of its assertions', and the record's provenance edges
the record's own. Link an entity a record only names with `mentions`, not
`wasDerivedFrom`, or it takes the record's zone:

```python
from graflo.link.restamp import restamp_derived

await restamp_derived(schema, conn_conf, {record_id: {"access_zones": [new_zone]}})
```

`DBWriter.relabel` sets a label outright, whatever its merge mode.

What a zone is and which zones a reader opens are not part of the graph; your
service decides both. Combine several conditions with `conjoin()`. Which
backends apply a guard and write a `union` label is in the
[backend table](../backends.md); the others refuse them. The guard
names the field as stored, so do not rename `access_zones` in `db_profile`. A
reserved property cannot be part of an identity.

## The aggregate aspect

The lift reads what each resource writes and records it in the resource's
`aggregate` block, then makes the manifest maintained. It adds no field.
[Keeping a graph up to date](../../guides/maintained_graph.md) walks through
it; this section holds every rule.

```bash
graflo lift manifest.yaml --aspect aggregate -o lifted.yaml
```

- A type a resource writes with properties is a root of that resource, with
  those properties. A type it writes only by key, beside an edge, is a
  reference.
- A `lookup_only` step whose `from` maps the type's whole primary key becomes a
  reference: it writes the key only, and nothing for a record without one. Any
  other lookup reads the stored graph and is refused, by name.
- An edge step with a `relation_map` and `relation_map_only: true` writes the
  relations the map lists; one that takes any relation from the data is refused.
- The types the spec's `derived` section names are marked `derived`.
- A `hash` or `blank` type joined by one edge to a root of the same resource is
  a member of that root, via that edge.
- A resource that defines no vertex root defines each edge it emits as an edge
  root (`defines: [{edge: {...}}]`). A resource that defines a vertex root
  defines as edge roots the edges the spec's `edge_roots` names: a link table,
  one row per edge, whose rows would otherwise each replace the root's edges.
- Where two resources write one type, a step whose `from` maps the type's key
  and which copies the record's same-named fields gets
  `extraction_scope: mapped_only`, so it writes only what `from` lists.

The plan is a `replace_resources` for the changed steps, then one
`set_maintained` with every block, member mark and `derived` mark. What the model cannot show, `deleted`,
`version`, an edge's `owner_property`, the edge roots of a link table and the
`alternative` marks, comes from the spec's `aggregate` section, and a value a
block already holds is kept.

On a maintained manifest:

- A record writes its resource's **part** of each root it casts: the root's
  property group, its members and its member edges. Writing the part replaces
  what the resource last wrote for that root; a property the record leaves out
  is cleared. Another resource's part of the same root is untouched.
- A property, a member type and an edge type have one writer, except among
  **alternative writers**: writers whose entry for a root type carries
  `alternative: true` (`defines: [{type: Work, properties: [...], alternative:
  true}]`) may name the same properties of it, the same members and the same
  member edges. Use it where several sources describe one type and never the same
  record. A root holds the part of one of them: a write of a root another one
  holds is refused (`AlternativeWriterError`), naming both, until that one's part
  is removed. Writers of the type that are not marked keep their own properties.
  A root type defined beside edge roots cannot be marked.
- A record's root is the vertex of the root type that carries a property of the
  resource's group; vertices of that type cast by key only are references. Two
  such vertices in one record are a document failure: cast the ones the record
  only refers to with `extraction_scope: mapped_only`.
- A member's key is a digest of its root's key and its own identity fields, so
  two roots never share a member. A member's identity is `hash` or `blank`; a
  natural one is refused.
- `deleted` names a field of the record after the resource's top-level
  transforms. A record where it is `true` is a tombstone: it is cast through
  its roots' vertex steps and the transforms they read, so a payload with only
  the identity is enough. It removes the resource's part. A link table's
  tombstone removes its edge, and the resource's part of a root goes once none
  of its edges touches the root.
- A vertex that holds no part goes once no edge touches it: a root whose last
  part was removed, or a vertex a record named by key and no longer names. While
  an edge touches it, it keeps its key.
- `version` names a field whose value orders a root's records: numbers by
  value, dates and timezone-aware datetimes by time, strings by text. A record
  older than the stored part is skipped, and so is one that writes what the
  part already holds. Within a batch the later record wins, unless it is older.
  A record without its version is a document failure, and so is a version of
  another kind than the stored one.
- A part's zones are those of the record that wrote it, replaced with it like its
  other fields, and a root's zones are the union of its parts' zones.
  A vertex that holds no part (a reference, or a root whose last part went)
  takes the union of the zones of the edges touching it, recomputed whenever
  one of them is written or removed. A record never stamps a vertex it names
  by key.
- A run writes to graph tables. `upsert` replaces parts batch by batch. `sync`
  stages every part, keeps the latest of each root per resource, and applies
  them; a stopped sync resumes. `bulk` writes the latest parts into a new
  version, so it needs a store that holds no graph, or `rebuild`. The three
  reach the same version from the same records, except that a removed part
  keeps no version: a record older than the tombstone that removed it is
  written again by a later run. A root passes from one alternative writer to
  another within a `sync` or `bulk` run in any order of their records; an
  `upsert` must remove it from the first before the second writes it.
- A container writer (`ingestion_model.container_writers`, each a `name` and
  an `aggregate` block) is a writer without a pipeline. Its block names vertex
  roots only and takes no `deleted`, `version` or `owner_property`; what it
  writes is its roots, the members its via edges reach and the ends of its
  edges. `write_container_parts(manifest, container, store, writer=<name>,
  removed={type: [key, ...]})` replaces the writer's part of each root in the
  container and removes the parts of the roots `removed` names. Any other
  vertex, a derived one included, is named by its key only. A member carries its
  key, since only a cast forms it. A container holding a derived edge is refused,
  and so is a plain `write_container` of a maintained manifest.
- The lift completes a container writer the spec names by its roots: each
  root's group is every property no resource's group names (identity, reserved
  and derived properties excepted), its edges are those at a root or a member
  that no resource states, and a `hash` or `blank` type that no resource places,
  joined to the root by one edge, becomes its member. A writer the spec leaves
  out is kept as declared.
- A type or edge marked `derived` is written by reconcile only, through
  `write_derived(schema, container, store, removed=..., stamp=...)`, which
  refuses any other type by name. It writes each element whole by its key, names
  an edge's ends by key, and removes the vertices and `(source, target)` edges
  `removed` holds; a removed vertex keeps its key while an edge touches it.
  A writer's own edge may end at a derived type: it names the vertex by its key,
  sets none of its properties, and creates the key when reconcile has not written
  the vertex. A derived edge declares no `identities`: its ends are its key.
- `graflo.link.reconcile.reconcile_derived(manifest, store)` computes the derived
  types from the graph's statements and its records' supports: it writes what is
  missing or changed and deletes what nothing gives any more, in one version. An entity
  exists while a statement of its `rdf:type` holds or a record gives more than its
  key; a record that gives the key alone refers to it. A property holds what its
  slot resolves to, a record's value counting as `recorded`. A list property of a
  derived type may declare `merge: union`: it then holds every value given.
- Two records that give a derived type different values are a conflict, which
  leaves the property empty and is reported. `prefer={type: [resource, ...]}`
  names the resources to believe first.
- A statement about a type or edge that is not derived is evidence only.
  `reconcile_derived` counts it and leaves the fact to its writer.
- An element takes its reserved properties from what gives it, as the
  [`Labels`](../../reference/link/labels.md) passed as `labels` compute
  them; by default a list takes the union. A property whose source is not visible
  to every reader of the element is left out and counted under `withheld`.
- `reconcile_derived(..., check=True)` reports what a run would write and delete, and
  writes nothing.
- A record's vertices and edges of derived types are staged as **supports**,
  never as facts: they ride with the record's vertex root whose type name sorts
  first (or its first edge root), so its next version replaces them and its tombstone
  removes them. A record with derived output and no root is a document failure.
  `GraphTablesConnection.supports(type)` reads them, each with its writer, its
  root, its zones, basis `recorded` and the element.
- Lookups, `extra_weights`, `dynamic_edges`, attached records and a vertex
  filter are refused by the run, since a maintained write reads nothing stored
  and merges nothing. A `merge: union` property, the access zones included, is
  refused when the manifest loads, and by the aggregate lift, except a list
  property of a derived type.
- `origins(manifest)` (`graflo.architecture.contract.origins`) reads who writes
  each type from the declarations: a vertex type is a root (with each writer's
  property group), a member (with its root and writer), derived or a reference;
  an edge type is a member edge or an edge root of its writers, or derived.
  `connector_owned_types` is the roots and members that connector-fed resources
  define, so a type a connector names only by key is not owned.
- Two maintained manifests merge into a maintained one, as long as no element
  gets a writer on each side
  ([Merging manifests](merging_manifests.md#merging-maintained-manifests)).
- A run reads a finite input: a Kafka topic is read to the offsets present when
  the run starts ([Kafka connector](../connectors/kafka_connector.md)).

## The lift spec

A lift can see structure, not meaning: nothing in a schema says that `temp_c`
is in degrees Celsius or that `status` changes while `serial_number` does not.
The spec declares that. The `state` and `access` aspects require one;
`provenance` reads `provenance_for` and `provenance` from it when one is given.

| Key | Aspect | Declares |
|---|---|---|
| `grounding` | state | per type, the concept it denotes: `{Machine: {iri: …, exact_match: […], synonyms: […]}}` |
| `edge_grounding` | state | the same per edge, addressed by `source`, `target` and `relation` |
| `identity` | state | a key for a type that declares none |
| `stateful` | state | per type, the properties that change over time: `{Machine: [status]}` |
| `observed` | state | the types that are measured at a time |
| `measured` | state | units of existing properties: `{Machine.operating_temp: Cel}` (UCUM; currency as ISO 4217, `USD`) |
| `retire` | state | `move` (default) or `keep` the properties named in `stateful` |
| `provenance_for` | provenance | the types that gain `wasDerivedFrom` |
| `mentions_for` | provenance | the types `SourceRecord` gains `mentions` to |
| `provenance` | provenance | `false` leaves the aspect out, like not naming it |
| `access_for` | access | vertex types whose zones merge by `union` rather than `replace`: `{Alias: union}`; plain manifests only |
| `access_edges` | access | edge relations whose zones merge by `union` rather than `replace`: `{aliasOf: union}`; plain manifests only |
| `aggregate` | aggregate | per resource, `deleted`, `version`, `owner_properties` (edges with the `owner_property` naming their root), `edge_roots` (a link table's edges) and `alternative` (the root types it is an alternative writer of) |
| `container_writers` | aggregate | per container writer, the root types it defines: `{landing: {defines: [SourceRecord, Activity]}}` |
| `derived` | aggregate | the types reconcile alone writes: `{vertices: [Topic], edges: [{source: Work, target: Topic, relation: about}]}`, added to those already marked |

## Which parts a lift added

`aspect_members(schema)` reads a lifted schema back: the types each aspect
defines, the relations it lifted, and the other types it was lifted onto.

```python
from graflo.architecture.evolution.aspects import aspect_members

members = aspect_members(manifest.require_schema())
members.types  # {"SourceRecord": "provenance", "Agent": "provenance", "Activity": "provenance"}
members.lifted_onto  # {"Ticket": ["provenance"], ...}
for edge in members.edges:
    print(edge.source, edge.relation, edge.target, edge.aspect)
```

A relation counts only with the exact shape the aspect builds: its name, its
two ends and its grounding IRI. A domain type or relation grounded in a PROV
term is not an aspect's. `access` adds a reserved property, not types or
relations, so it has no members here.

## When a lift refuses

A lift never guesses. It stops with a `LiftError` that names what is missing
when:

- an aspect name is unknown, or the manifest has no schema block;
- the manifest declares part of the vocabulary differently: another key, IRI,
  property type, `reserved` or `merge` (`SourceRecord` keyed by `id`, zones
  that merge by `replace` where the spec says `union`). Every difference is
  named in one error; rename or change those first;
- the spec names a type or property the manifest does not have;
- a `stateful` or `observed` type has no key to point back to, or a `stateful`
  property is part of the key;
- a type relies on the identity fallback and the spec gives it no `identity`;
- `access_for` or `access_edges` names a type or relation the manifest lacks;
- for `aggregate`: the spec names a resource the manifest lacks, two resources write one property or edge, a `hash` or `blank`
  type is joined to no root, a step reads the stored graph (`find`, or a lookup
  that does not map the primary key), `derived` names an unknown type, or the
  lifted manifest does not load (an edge whose relation only the data names,
  for one).

## See also

- [Track state and measurements (example 23)](../../examples/lift-aspects/index.md):
  a manifest lifted with both aspects, before and after.
- [Records that change, disappear and arrive late (example 24)](../../examples/maintained-graph/index.md):
  a manifest lifted with the aggregate aspect, then written four times.
- [Conformance profiles](world_model_profile.md): the checks a lifted manifest
  passes.
- [Manifest evolution](manifest_evolution.md): applying, recording and undoing
  the ops a lift plans.
