# How do I keep raw payloads in a lake?

`graflo.lake` stores payloads (API records, files, rendered texts) once, in
compressed segments in a directory, in memory or in an S3 bucket. Each payload
gets an **address**; you keep the address and read the payload back with it.
`graflo.lake.index` records which payloads a lake holds, and which run wrote
each one, so an unchanged payload is not written again.

It needs the `bulk` extra, plus `s3` for a bucket:

```bash
uv add 'graflo[bulk,s3]'
```

## Write and read

```python
from graflo.lake import FileLake

lake = FileLake("/data/lake")
addresses = lake.put_batch("records/issues/run-1", [b'{"id": 1}', b'{"id": 2}'])
lake.get(addresses[0])        # b'{"id": 1}'
lake.get_many(addresses)      # both, reading each segment once
```

`put_batch` writes the payloads under the prefix you give, as one or more
segments (`<prefix>/<hash>.zst`, one zstd frame per payload). Segments are named
by their content, so writing the same batch again lands on the same addresses
and writes nothing. The prefix layout is yours: GraFlo does not read it.

An address is opaque. Store it whole, and never split or build one: only the
lake reads it.

| Lake | Holds segments in |
|---|---|
| `FileLake(root)` | A directory |
| `MemoryLake()` | A dict, for tests |
| `S3Lake(client, bucket, prefix)` or `S3Lake.from_config(S3ConnConfig)` | A bucket |

An `S3Lake` writes each segment with `If-None-Match: *`, so two writers cannot
replace each other's segments. A key that already holds other bytes raises
`LakeConflictError`. A refused read or write raises `LakeAccessError`, and a
frame that fails its checksum raises `LakeCorruptionError`. A single payload is
read with a ranged `GET`.

## Delete payloads

Segments are never edited in place. `rewrite` copies each affected segment
without the dropped payloads, deletes the old segment, and returns where every
kept payload moved:

```python
moved = lake.rewrite([addresses[1]])   # {old address: new address}
```

A segment left empty is deleted. Any address you stored for a moved payload
must then be updated, which the index does with `remap`.

## Keep an index

The index is a [graph-tables store](graph_tables.md) cast in the
[provenance aspect](../concepts/schema/aspects.md)'s types:

- each payload is a `SourceRecord` keyed by `source_record_id`, with its
  `content_hash`, its address in `lake_key`, and `retrieved_at`;
- each run, or step inside a run, is an `Activity`; `isPartOf` links a step to
  its run;
- `wasGeneratedBy` links a `SourceRecord` to the activity that wrote its
  current version.

```python
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.lake.index import generated, open_index

config = GraphTablesConfig(root=lake.tables_root("index"))
with open_index(config) as index:
    if index.held("issues:1") != (digest, address):
        ...  # new or changed: write it to the lake first
    index.record(
        {"activity_id": "run-1", "activity_kind": "run", "started_at": now},
        [{"source_record_id": "issues:1", "content_hash": digest,
          "lake_key": address, "retrieved_at": now}],
    )

generated(config)   # {"issues:1": "run-1"}
```

`held(key)` returns the `(hash, address)` the index holds. `record` casts an
activity and its entries and commits them. An entry whose hash or address
changed gets a new `wasGeneratedBy`. An unchanged entry keeps the activity that
first wrote it. After a `rewrite`, `index.remap(moved)` points entries at their
new addresses and keeps their hashes and generators.

`open_index` takes the store's write lock: one writer at a time. To read the
store, use `entries`, `activities`, `generated` and `parts`.

To add your own columns, such as a connector name on each activity or a resource
on each entry, build the manifest with them and open the index with it:

```python
from graflo.architecture.schema.vertex import Property
from graflo.lake.index import index_manifest

manifest = index_manifest(
    activity=[Property(name="connector", type="STRING")],
    entry=[Property(name="resource", type="STRING")],
)
with open_index(config, manifest) as index:
    ...
```

A column the base already has raises `ValueError`.

## How do I read a record's text back?

A `SourceRecord` names its text by `lake_key`, an address, and `lake_pointer`, a
JSON pointer into the payload there. An empty pointer names the whole payload.
`read_text` resolves both and checks the text against `content_hash`:

```python
from graflo.lake.text import TextRef, read_text, read_texts

text = read_text(lake, TextRef.of(record))
texts = read_texts(lake, [TextRef.of(r) for r in records])  # each segment read once
```

Write `content_hash` with `text_hash(text)`. A payload that holds no text at the
pointer, or another text, raises `TextIntegrityError`.
