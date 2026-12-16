# Vertex identity

Two records describe the same machine, and GraFlo must write one vertex, not
two. This page explains how GraFlo decides that two records are the same
vertex, for anyone who writes the `schema` block of a manifest. It starts with
the common case, a natural key, and adds one mechanism for each problem a key
alone cannot solve. After reading it you can choose the identity declaration
for each vertex type.

The [identity](../glossary.md#identity) is declared once, on the vertex type.
When the graph is written, the database upserts on it: a record whose identity
matches a stored vertex updates that vertex instead of creating a second one.
On NebulaGraph the identity values form the vertex ID behind the tag,
`<tag>::<identity values>`, so vertices of two types with the same identity
values stay two vertices.

## A natural key

In the simplest case the records carry a field that identifies the thing.
Declare it in `identity`. Two records with the same `serial_number` become one
`machine` vertex, and the second one updates the first.

```yaml
vertices:
-   name: machine
    properties: [serial_number, model, plant]
    identity: [serial_number]
```

A key may span several properties. A composite key is not a different mode: the
database matches on all listed properties together.

```yaml
-   name: production_line
    properties: [plant, line_number, name]
    identity: [plant, line_number]
```

If you omit `identity`, every property becomes part of the key, because
`identity_from_all_properties` on `vertex_config` defaults to `true`. That suits
a lookup type such as `department` with a single `name` property. It does not
suit a type that carries measurements, where a changed value would create a
new vertex. Set `identity_from_all_properties: false` to make an omitted
`identity` an error when the manifest is loaded.

A `LIST`-typed property cannot be part of an identity. A natural identity property
typed `UUID` is checked when the graph is written: a value that is not a UUID
raises an error. GraFlo does not generate a value for it.

In [the CSV example (01)](../../examples/csv-two-resources/index.md), both
files mention each person; `identity: [id]` is what makes the two mentions one
vertex.

## Records without a key

Some records carry no field that identifies them. GraFlo offers three answers,
depending on whether the records should merge when they are ingested again.

### A hash of properties

A combination of properties may identify a record without being a key you want to
store and match on, for example a sensor and a timestamp. List those properties in
`hash_identity_properties`. When the records are
[cast](../glossary.md#casting), GraFlo hashes their values (SHA-256) into a
synthetic `id`, and the vertex upserts on `id`. The
same values always give the same `id`, so ingesting the same records again does
not create duplicates.

```yaml
-   name: reading
    properties:
    -   {name: sensor_id, type: STRING}
    -   {name: taken_at, type: DATETIME}
    -   value
    identity: [id]
    hash_identity_properties: [sensor_id, taken_at]
```

Each hashed property declares its `type`, and a vertex where one does not is
refused when it is loaded. The hash reads each value as its type, so `"7"` and
`7` of an `INT` give one `id`, and so do `2024-03-05T10:00:00` and
`2024-03-05T12:00:00+02:00` of a `DATETIME` (a value without a zone is UTC). A
value that does not fit its type fails its record.

The hash owns `id`: a record's own `id` is discarded at cast, whatever column
or mapping it comes from. A vertex keyed by a hash that leaves `identity` out
therefore may not declare a property `id`, whose values would be lost; loading
one is refused, as is `replace_identity` onto a hash or a funnel for a vertex
that declares one.

To store the hash under another name, put that name in `identity`
(`identity: [reading_key]`). Which field each database keys on is listed in
[The key property on each backend](backend_indexes.md#the-key-property-on-each-backend).

Only the listed properties enter the hash, and an empty or blank string counts as no value:
`{sensor_id: "S1", taken_at: ""}` hashes like `{sensor_id: "S1"}`. A record whose
listed properties are all empty gets no `id`, rather than the hash of
`{sensor_id: null, taken_at: null}`;
otherwise every such record would fold onto one vertex. A record with no
identity is dropped after casting, and the count is logged. That is
`drop_empty_identity_docs` on `IngestionParams`, which defaults to `true`.

### A blank vertex

A [blank vertex](../glossary.md#blank-vertex) has no business identity of its
own, such as a publication event that exists only to tie an analyst, a ticker
and a recommendation together. Its key is derived from the record it is cast
from: a digest of its type, its own properties, where it sits in the record, and
the keys of the record's other vertices. The same record cast again gives the
same key, so loading the same data twice adds nothing. Two records with the
same keyed vertices and the same blank properties give one vertex; editing a property
the key covers gives a new one. A record that carries an `id` for it keeps
that value.

```yaml
-   name: mention
    properties:
    -   name: text
        type: STRING
    blank: true
```

Each property the key reads declares a type, and its value enters the key as
its text, as in a hash key; a property with no value is left out, so adding a
property moves no existing key. The key is specified by GSTL §6.10.

The key exists once the record is cast, so edges to a blank vertex are built
with the record, like any other edge, and blank vertices load in bulk and into
[graph tables](../../guides/graph_tables.md).

### An assigned UUID

An assigned vertex has a UUID primary key by design, such as an event. If a
record carries the UUID, GraFlo keeps it and checks its format; a value that is
not a UUID raises an error. If the field is empty, GraFlo fills it with a new
UUID when the records are cast, before edges are built, so edges can use the
key. Unlike a blank vertex, an assigned vertex is an ordinary entity with a
stable key once it has one.

```yaml
-   name: event
    properties:
    -   {name: id, type: UUID}
    -   {name: payload, type: STRING}
    identity: [id]
    assigned: true
```

A record without a UUID gets a new one every time it is ingested, so ingesting
it again creates another vertex. Assigned identity fits sources that carry the
UUID, or records that are ingested once. A natural key that happens to be a
UUID (`identity: [external_id]` with `external_id` typed `UUID`) is a natural
key, not an assigned one.

## A source that knows only another identifier

A source that only describes relations often names its endpoints by a business
key that is not the primary identity, and carries no primary key at all. A
work-order export names machines by `asset_tag`, while `machine` upserts on
`serial_number`. Declare `asset_tag` as a secondary identity of `machine`, and
the work orders can find their machine by it.

### What a secondary identity is

A [secondary identity](../glossary.md#secondary-identity) is a set of a
vertex's properties, other than its `identity`, whose values also point to one
vertex. There is only one kind, and it differs from the identity in three ways:

- **It finds, it never decides.** Records become one vertex only when their
  `identity` values are equal. A secondary identity is used only to find a
  vertex that is already written; it never creates a vertex, merges two, or
  upserts one.
- **It is softly unique.** GraFlo gives it a non-unique index, so the database
  accepts two vertices with the same values, and a lookup can find several;
  [When a lookup matches several vertices](#when-a-lookup-matches-several-vertices)
  says what happens then.
- **A vertex may declare several**, each over a different set of properties.

```yaml
-   name: machine
    properties: [serial_number, asset_tag, plant, line_tag, model]
    identity: [serial_number]
    secondary_identities:
    -   name: by_tag
        properties: [asset_tag]
    -   name: by_line_tag
        properties: [plant, line_tag]
```

`by_line_tag` spans two properties: a lookup needs both values, and a record
that carries only one of them finds nothing. A property a secondary identity
names but `properties` leaves out is added to the vertex.

### What the name is for

The name is a handle, not a type: it is how the rest of the manifest refers to
one secondary identity. These are the places that name one:

| Where | Field | What it does |
|---|---|---|
| Edge step | `source_match`, `target_match` | Finds that endpoint by the secondary identity instead of the identity |
| Edge step whose endpoint a vertex router fills | `target_match: {machine: by_tag}` | Chooses the secondary identity per type |
| Vertex step | `find: by_tag` | Writes onto the vertex it finds and never creates one; with `lookup_only`, only finds it for edges |
| Manifest evolution | `add_secondary_identities`, `remove_secondary_identities: {machine: [by_tag]}` | Adds or withdraws it; withdrawing one that a step still names is refused |
| Manifest evolution | `retire_as` on `replace_identity` | Names the secondary identity the old key becomes |
| `graflo.hq.identify` | `alternate`, `alternates` in the result | Which secondary identity found the vertex, and which ones the values complete |

A step can also select a secondary identity by its property list
(`target_match: [asset_tag]`), or as `secondary` when the vertex declares
exactly one. `identity`, the default, means the primary identity. An unknown
selector is refused when the manifest is initialized, before any record is
read, and the error lists the declared names.

A secondary identity may be written without a name, as a list of properties
(`[plant, line_tag]`) or as one property (`asset_tag`). It is then named
`secondary_<n>`, where `n` is its position in the list, counting from zero.
Merging types renumbers those positions, so before a merge each such name a
step uses becomes `<type>_secondary_<n>`, named by the type it came from, and
the step is pointed at it. Name a secondary identity that any step or
operation refers to.

### Finding endpoints from a resource

In the [resource](../glossary.md#resource) that refers to machines without
owning them, mark the [vertex step](../glossary.md#vertex-step)
`lookup_only: true`. Its records take part in edges but are never written as
vertices; without the flag, each record would be written as a machine with no
`serial_number`. On the [edge step](../glossary.md#edge-step), choose the
secondary identity for the endpoint with `target_match` (or `source_match`):

```yaml
resources:
-   name: work_orders
    pipeline:
    -   vertex: machine
        lookup_only: true
    -   vertex: work_order
    -   from: work_order
        to: machine
        relation: targets
        target_match: by_tag
```

When the endpoint is filled by a [vertex router](../glossary.md#vertex-router),
its records belong to several vertex types, which need not declare the same
secondary identity. Give a mapping from type to selector. A type the mapping
does not name is matched on its primary identity, and the mapping may name only
types the role can hold. Here a maintenance log names
either a machine, by its asset tag, or a sensor, by its primary key:

```yaml
-   name: maintenance_log
    pipeline:
    -   type_field: equipment_type
        vertex_from_map:
            machine: {asset_tag: equipment_ref}
            sensor: {sensor_id: equipment_ref}
        lookup_only: true
    -   vertex: work_order
    -   from: work_order
        target_role: equipment_type
        relation: targets
        target_match: {machine: by_tag}
```

The edge step names the router by its role, which is its `type_field` unless
the router sets `role`. A router takes `lookup_only: true` for every type it
routes to, or a list of the types it only looks up; the others are written as
usual.

Endpoints are found by reading the database immediately before the edge is
written. The resource that owns the vertices must therefore be ingested before
the resource that refers to them. Resources run in the order they are declared,
each one finishing before the next starts. A record whose values match no
vertex, or whose values for a composite secondary identity are incomplete,
produces no edge and is counted in the log. A partial key is never partially
matched.

Each secondary identity gets a non-unique index automatically, and on
NebulaGraph the lookup cannot run without it; see
[backend indexes](backend_indexes.md).

[The secondary identities example (16)](../../examples/secondary-identities/index.md)
runs a source that describes only relations and finds its endpoints by
alternative identifiers.

### Secondary identities GraFlo declares for you

Some operations declare a secondary identity themselves, and name it:

| When | The secondary identity | Its name |
|---|---|---|
| `replace_identity` with `retire: demote`, the default | The old identity, so sources that know only the old key still find the vertex | `retire_as`, by default `retired_identity`; a secondary identity already declared over the same properties is reused under its own name |
| `merge_manifests` gives a merged type a new key | Each member's own key, renamed `<space>__<field>` | The member's key space: its side's origin, unless `key_spaces` names another; see [Merging manifests](merging_manifests.md#keying-the-merged-type) |
| SQL schema inference | Each `UNIQUE` constraint | `unique_<columns>` |
| RDF schema inference | Each `owl:hasKey` list whose properties the class has; each inverse-functional datatype property | `has_key`, `has_key_2`, …; the property's name |
| Reading a neo4j-graphrag schema | Each uniqueness constraint | `by_<properties>` |
| [The short notation](../../guides/short_schema.md) | Each entry of an `alt_keys` list | `by_<properties>` |

### Rules

- A secondary identity may not repeat the primary identity, two secondary
  identities may not share a set of properties, and two may not share a name.
  A violation is refused when the vertex is loaded.
- A `LIST`-typed property cannot be part of a secondary identity.
- A vertex needs a primary identity to declare a secondary one, and a
  [blank vertex](#a-blank-vertex) cannot declare one: its identity is generated,
  so no source can know it.
- A secondary identity cannot be derived from a hash or a funnel, and a vertex
  is never upserted by its secondary identity.

## Sources that fill different identifiers

Two sources describe the same people. One knows their email, the other their
phone number and country. No single property set keys every record. An
[identity funnel](../glossary.md#identity-funnel) declares an ordered list of
branches. For each record, the first branch whose required properties are all
present and non-empty wins, and its values are hashed into `id`.

```yaml
-   name: party
    properties:
    -   {name: email, type: STRING}
    -   {name: phone, type: STRING}
    -   {name: country, type: STRING}
    -   name
    identity: [id]
    identity_funnel:
        branches:
        -   id: email
            properties: [email]
        -   id: phone
            properties: [phone, country]
```

A funnel is the general form of `hash_identity_properties`: a funnel with one
branch hashes the same properties. The branch id is part of the hash by default
(`include_branch_id: true`), so two branches over equal values cannot produce
the same key. A record that completes no branch has no identity and is
dropped, as with a flat hash. GraFlo does not invent a key for it, because a
random key would create a new vertex on every ingest.

A funnel merges records that share a branch. A person whose email appears in
one source and whose phone appears in the other becomes two vertices: deciding
that the two identifiers belong to one person needs evidence the funnel does
not have. [Cross-resource identity discovery](cross_resource_identity.md)
looks for that evidence in samples. The same rule is why, in a union, a
member's own key stops deduplicating its records once the merged type is keyed
on a funnel; see
[Merging manifests](merging_manifests.md#the-old-key-no-longer-deduplicates).

[The identity funnel example (17)](../../examples/identity-funnel/index.md)
runs two sources through one funnel.

## When a lookup matches several vertices

A secondary identity is only softly unique. Its index is non-unique, so the
database accepts two machines with the same `asset_tag`, and a lookup can match
both. `endpoints_on_ambiguous` on `ingestion_model` decides what happens then.

| Policy | Behavior |
|---|---|
| `all` (default) | Attach the edge to every match, so no relation is lost |
| `first` | Attach it to the match whose primary identity sorts first, so every run chooses the same vertex |
| `skip` | Write no edge for that record, and count it |
| `error` | Raise an error, which stops the batch |

An edge step overrides the model default with `on_ambiguous`. Neither setting
affects endpoints matched on their primary identity.

```yaml
ingestion_model:
    endpoints_on_ambiguous: skip
    resources:
    -   name: work_orders
        pipeline:
        -   vertex: machine
            lookup_only: true
        -   vertex: work_order
        -   from: work_order
            to: machine
            relation: targets
            target_match: by_tag
            on_ambiguous: error
```

## Options

On a vertex:

| Field | Default | Meaning |
|---|---|---|
| `identity` | all properties, when `identity_from_all_properties` is `true` | Fields the vertex upserts on. GraFlo sets it to `[id]` for hash, funnel, blank and assigned vertices |
| `hash_identity_properties` | `[]` | Fields hashed into `id` |
| `identity_funnel` | none | Ordered branches hashed into `id`: `branches` (each with `id`, `properties`, and `when_all_present`, which defaults to `properties` and must be a subset of them), `include_branch_id` (`true`), `digest` (`sha256`, the only value) |
| `secondary_identities` | `[]` | Other sets of properties that find a vertex; each has `properties` and an optional `name` |
| `blank` | `false` | Placeholder that gets a random UUID when the graph is written |
| `assigned` | `false` | UUID primary key, filled when empty |

Elsewhere:

| Field | Where | Default |
|---|---|---|
| `identity_from_all_properties` | `vertex_config` | `true` |
| `lookup_only` | `vertex` step (`true`), or `vertex_router` step (`true`, or a list of the types only looked up) | `false` |
| `find` | `vertex` step (a secondary identity name), or `vertex_router` step (`{type: name}`): write onto the vertex that identity finds, never create one; with `lookup_only`, only find it for edges | none |
| `source_match`, `target_match` | edge step; for an endpoint filled by a `vertex_router`, a mapping `{type: selector}` | the primary identity |
| `on_ambiguous` | edge step | the model's `endpoints_on_ambiguous` |
| `endpoints_on_ambiguous` | `ingestion_model` | `all` |
| `drop_empty_identity_docs` | `IngestionParams` | `true` |

The property `Vertex.identity_mode` reports which of `natural`, `hash`, `blank`
or `assigned` applies to a vertex. A funnel reports `hash`;
`Vertex.has_identity_funnel` tells the two apart.

## Rules and limits

- The modes exclude each other. A vertex that declares `blank` with `assigned`,
  either of them with `hash_identity_properties` or `identity_funnel`, or
  `hash_identity_properties` with `identity_funnel` is refused when it is
  loaded. Otherwise GraFlo would use one declaration and ignore the other.
- The hashed properties, the funnel branches and their order all feed the hash.
  Changing any of them gives every stored vertex a different `id`. The schema
  migration planner reports this as `REKEY_VERTEX` at critical risk; see
  [migration and practices](../operations/migration_and_practices.md). To
  change an identity in a manifest, use the `replace_identity` operation
  described in [manifest evolution](manifest_evolution.md).
- Hash and assigned ids exist from the moment the records are cast, so edges
  built from the same records can use them. Blank ids exist only once the graph
  is written.

## Checking what some values identify

A producer that holds only some properties of an entity, such as an extractor
or a partial feed, can ask the schema whether they identify it.
`graflo.hq.identify.identify` applies the rules above and nothing else:

```python
from graflo.hq.identify import identify

found = identify(schema, "machine", {"asset_tag": "AT-17"}, db=conn, guard=guard)
found.outcome  # "identified", "ambiguous", "unmatched" or "incomplete"
found.identity  # {"serial_number": "SN-0042"} when identified
```

- A complete primary key identifies the vertex without a read. A hash or funnel
  key is computed only once every field of a branch holds a value; with `db`,
  `found` says whether the graph holds the vertex.
- Otherwise, with `db`, each complete secondary identity is looked up in
  declaration order. The first that matches exactly one vertex identifies it;
  failing that, several matches are `ambiguous` (`identities`) and none
  `unmatched`.
- Otherwise the values are `incomplete`; `missing` lists the properties the nearest
  primary key still needs.

`guard` limits every read, and applies to a type only when the type declares
every field it names. `identify` never writes and never creates a key;
`identify_many` answers many value sets of one type with one read per secondary
identity.

## Inferring an identity

When you do not know which fields identify a record, GraFlo can propose an
identity from a sample of your data. Single-resource inference proposes a
natural key (one field or several) or, when no narrow key exists, a hash over
the fields that do identify the records. [Finding a key for your
data](../../guides/identity_inference.md) is the task guide, and
[the identity inference example (15)](../../examples/identity-inference/index.md)
runs it on two CSV files. When several sources describe one vertex type under
different column names, [cross-resource identity
discovery](cross_resource_identity.md) aligns their columns and can propose a
funnel; [the cross-resource identity
example (18)](../../examples/cross-resource-identity/index.md) shows it.

## What to read next

- [Backend indexes](backend_indexes.md): the index each backend creates for the
  identity and for secondary identities.
- [Finding a key for your data](../../guides/identity_inference.md): propose an
  identity from your own records.
- [Creating a manifest](../../getting_started/creating_manifest.md): the schema
  block around these declarations.
