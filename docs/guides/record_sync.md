# How do I keep a loaded graph current when source records change?

Run the ingestion in sync mode with the records that changed, or with all of
them. A record's re-ingest replaces what it wrote before: its vertex's
properties, the child vertices it owns and the edges it owns. A record whose
content did not change is skipped. The result is the graph a bulk load of the
new records into an empty target would hold. A tombstone, a record marking its
owner deleted at the source, removes what that owner wrote.

Sync mode needs the `bulk` extra and runs on Neo4j, FalkorDB, Grafeo and graph
tables.

## Declare what each record owns

A resource names, in a `sync` block, the vertex type its records replace and
the edges they own:

```yaml
resources:
-   name: works
    sync:
        owns: Work
        edges:
        -   {source: Work, target: Topic, relation: about}
        -   {source: Author, target: Work, relation: wrote}
        -   {source: Author, target: Place, relation: at, owner_property: work}
```

An edge belongs to the record of the owned vertex at its source, else at its
target. An edge touching neither, such as `at` above, names the edge identity
field that holds its owner's identity value as `owner_property`; the owned type
then has a single identity property.

When the ingestion model initialises, it refuses a type owned twice, an owned
edge that another resource also writes, and an owned edge whose relation a step
reads from the data.

## Records that own vertices

A record can own vertices of its own, such as the assertions extracted from
its text. Name each child type and the owned edge that links a child to its
owner, `via`:

```yaml
resources:
-   name: records
    sync:
        owns: Record
        edges:
        -   {source: Assertion, target: Record, relation: derivedFrom}
        -   {source: Assertion, target: Entity, relation: about}
        vertices:
        -   type: Assertion
            via: {source: Assertion, target: Record, relation: derivedFrom}
```

A child belongs to the record its `via` edge links it to, and an owned edge
touching a child, such as `about`, belongs to that child's record. When a
record changes, its children are deleted with all their edges and created
again from the new record; its child vertices count towards its `sync_hash`.

The ingestion model refuses a `via` edge the block does not own or that does
not join the child type to the owned type, a child type owned twice or owned as
another block's record type, a child type another resource writes, and an edge
touching a child type that the child's block does not own. A run refuses a
child that its `via` edge links to no record, or to more than one.

## Records deleted at the source

Name the record field that marks a tombstone as `deleted`:

```yaml
resources:
-   name: works
    sync:
        owns: Work
        deleted: gone
```

A record whose `gone` field is `true` is a tombstone. It is cast like any
record, so its pipeline maps its identity as usual; its owner is the vertex of
the owned type it yields, and everything else it yields is dropped. A
tombstone yielding no such vertex, or several, is a document failure.

The sync deletes the owner's children and the edges it owns, and then the
owner, unless an edge another record owns still touches it: then the owner
stays with its key and no other property, as a load of the remaining records
would leave it. In one batch a tombstone wins over a record of the same owner;
across batches, the later one wins.

The ingestion model refuses `deleted` on an owned type whose identity is minted
(a digest, a blank or an assigned key), since a tombstone carries no content to
mint it from. An upsert of such a resource is refused, and a bulk load fails at
its first tombstone: a load writes what exists.

## Lift the hash field

Then lift the `sync` aspect, which adds a reserved `sync_hash` to every owned
type:

```bash
graflo lift manifest.yaml --aspect sync -o lifted.yaml
```

## Run it

```bash
uv run ingest --db-config-path db.yaml --schema-path lifted.yaml \
    --sync --staging-dir /data/staging/sync-1
```

From Python, set `IngestionParams(mode="sync", staging_dir=...)`.

The run stages and folds its input as a [bulk load](bulk_load.md) does, so
records of one owner in several batches fold together. It then:

1. creates every vertex the target lacks, by key, except child vertices;
2. for each owner whose stored `sync_hash` differs from the new one, replaces
   its properties, deletes its children and the edges it owns, creates its
   children and its edges, then stores the new hash;
3. deletes the owners tombstones name, once every rewrite is written.

On Neo4j and Grafeo a chunk of owners is one transaction. On FalkorDB it is one
`MULTI`/`EXEC`, with the hashes stored only after it succeeded. An owner whose
write failed keeps no current hash, so the next sync rewrites it. On graph
tables the whole run commits one version, or none. Running the same command
again with the same staging directory resumes a stopped run. On graph tables
the run keeps its version under that directory, so a resumed sync writes only
the chunks the stop left unwritten; if the store moved on meanwhile, the run
starts over.

A bulk load writes the hashes too, so the first sync after it skips every
unchanged record. An upsert sets them to null, so the next sync rewrites the
records it touched.

## What can a sync run not do?

It refuses, before reading anything:

- what bulk mode refuses (steps that read the target while ingesting);
- an edge that a resource in the run writes and no `sync` block owns;
- an owned type without the `sync_hash` field.

A vertex type the run neither owns nor owns as a child is written key-only:
created if missing, never changed. A run that would set its properties is
refused before it writes. Such a vertex is not deleted when its last edge goes.
