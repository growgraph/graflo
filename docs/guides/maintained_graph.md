# How do I keep a graph up to date from its sources?

Make the manifest **maintained**. Each record then replaces what its resource
last wrote for the things it describes, instead of merging into them: a
property the record leaves out is cleared, a child it no longer lists is
removed, a record flagged as deleted removes what its resource wrote, and a
record older than the one stored is skipped. Run the same records again and
the graph is the same.

A maintained manifest writes a [graph-tables store](graph_tables.md); a
database is brought to a version of the store by a load, then by applies.
[Example 24](../examples/maintained-graph/index.md) runs the whole cycle
without a database.

## Lift the manifest

`graflo lift` reads what each resource writes and declares it:

```bash
graflo lift manifest.yaml --aspect aggregate --spec lift.yaml -o maintained.yaml
```

The spec names what the pipeline cannot show, per resource:

```yaml
aggregate:
    works:
        deleted: withdrawn      # a record where this field is true is a tombstone
        version: updated_at     # orders two records of one root
```

The lift is one `set_maintained` operation (with `--emit-ops`, a file to
review). It sets `maintained: true`, writes an `aggregate` block into each
resource and marks the members. The [aggregate aspect](../concepts/schema/aspects.md#the-aggregate-aspect)
lists every rule; the ones that shape a manifest follow.

## Roots and members

A **root** is a vertex type a resource writes properties of. The resource's
**part** of a root is its property group, its members and its member edges,
and a record replaces that part whole:

```yaml
resources:
-   name: works
    aggregate:
        defines:
        -   {type: Work, properties: [title, year]}
        edges:
        -   {source: Work, target: Location, relation: LOCATED_AT}
        deleted: withdrawn
        version: updated_at
```

A **member** is a type that belongs to one root, joined to it by one edge. Its
identity is `hash` or `blank`, and its key also covers its root's key, so two
roots never share a member:

```yaml
-   name: Location
    hash_identity_properties: [url]
    member_of:
        type: Work
        via: {source: Work, target: Location, relation: LOCATED_AT}
```

A type a record names by key only, beside an edge, is a **reference**: the
record never writes its properties. A vertex that holds no part goes once no
edge touches it.

Two resources can write one root, each its own properties: a `works` feed the
title and year, a `metrics` feed `cited_by`. Each replaces only its own part.
Two resources writing one property or one edge are refused, unless both mark the
root `alternative: true`: several sources then describe one type with the same
properties, each its own records. A record of a root the other source holds is
refused.

## Choose the write mode

The three modes reach the same version from the same records:

| Mode | When |
|---|---|
| upsert (default) | records arrive in small batches; each batch replaces its parts |
| `--sync --staging-dir DIR` | a run carries many records per root; only the latest of each root per resource is applied, and a stopped run resumes |
| `--bulk --staging-dir DIR` | the first load, into a store that holds no graph (or with `--rebuild`) |

A store holds the graph of one kind of manifest. A plain manifest cannot write
a store a maintained one wrote, nor the other way round: rebuild the store
(`--rebuild`), or write a new one.

A run reads a finite input: a stream is read to what is present when the run
starts.

## Feed a database

```python
from graflo.hq import GraphEngine

engine = GraphEngine()
engine.define_schema(manifest, target)
engine.tables(store.root).load(target)   # once: the head version
# after each run into the store:
engine.tables(store.root).apply(target)  # only what changed since the version it holds
```

`graflo tables load` and `graflo tables apply` do the same from the shell. A
write of a maintained manifest to a database directly is refused before
anything is touched.

## Writers other than records

- A **container writer** writes graphs a program assembles, such as the
  statements an extractor read from a document. The ingestion model declares it
  with the aggregate block of what it owns:

    ```yaml
    ingestion_model:
        container_writers:
        -   name: landing
            aggregate:
                defines: [{type: SourceRecord, properties: [text]}]
                edges: [{source: Assertion, target: SourceRecord, relation: wasDerivedFrom}]
    ```

    `write_container_parts(manifest, container, store, writer="landing",
    removed={"SourceRecord": [{"uid": ...}]})` replaces the writer's part of
    each root in the container and removes the parts of the roots `removed`
    names. A root type can have resources and container writers as writers,
    each with its own properties. The lift writes the block when its spec names
    the roots: `container_writers: {landing: {defines: [SourceRecord]}}`. A
    hash type that one edge joins to those roots becomes a member; one that
    several edges join is refused, except an `Assertion`, which is always a
    member of its `SourceRecord`.

    An edge from a member to another root, such as `Assertion -wasGeneratedBy->
    Activity`, belongs to the member's root and is replaced with it.
- A type or edge marked `derived` is written by reconcile only, through
  `write_derived`. `reconcile` computes them from the graph's statements and its
  records' supports, and deletes what nothing gives any more.
  A record's output of a derived type is kept as a
  **support** of its root, replaced by the root's next record and removed by
  its tombstone. An edge of the record may end at a derived type: it names the
  vertex by its key and leaves its properties to reconcile.

### Landing what a model read from a document

A cast gives statements about records. Lift the schema with `provenance`, which
declares `SourceRecord`, `Assertion` and `Activity`, and with `aggregate`, naming
one writer for the records and the run:

```yaml
mentions_for: [Machine]
container_writers:
    landing: {defines: [SourceRecord, Activity]}
```

```python
import asyncio

from graflo.hq.container_write import write_container_parts
from graflo.link.assertions import statement_container
from graflo.link.statements import Statement, entity_key

statement = Statement(
    vertex_type="Machine",
    key=entity_key({"machine_id": "M-1"}, ["machine_id"]),
    slot="status",
    value="down",
    record="report-7",
    record_hash="sha256:...",
    activity="cast-1",
    quote="M-1 is down",
    span_start=0,
)
container = statement_container(manifest.require_schema(), [statement])
container.vertices["SourceRecord"] = [{"source_record_id": "report-7"}]
container.vertices["Activity"] = [
    {"activity_id": "cast-1", "activity_kind": "cast", "model": "...", "slice_digest": "..."}
]
asyncio.run(write_container_parts(manifest, container, store, writer="landing"))
```

The records, their assertions and the run are committed as one version. Casting
`report-7` again replaces its assertions: those the new cast does not make are
gone, and the others name the new run.

- Give every statement of a record in one write; a write replaces the record's
  part whole.
- A `SourceRecord` or `Activity` in the container replaces its properties too, so
  carry all of them. To refer to a run already written, leave its vertex out: the
  statements name it by key.
- For a statement a person confirmed, set `basis=Basis.CONFIRMED` and
  `agent=entity_key({"agent_id": ...}, ["agent_id"])`. The container names the
  agent by its key.

## See also

- [Graph tables](graph_tables.md): versions, diffs and loads.
- [The aggregate aspect](../concepts/schema/aspects.md#the-aggregate-aspect):
  tombstones, versions, zones, supports and what a maintained run refuses.
- [Merging manifests](../concepts/schema/merging_manifests.md#merging-maintained-manifests):
  two maintained manifests into one.
