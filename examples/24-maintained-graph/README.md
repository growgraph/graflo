# How do I keep a graph in step with records that change, disappear and arrive late?

Your source sends article records, each with the files attached to it. An
article gets revised and one of its files is replaced; later the article is
withdrawn; a delayed copy of an old record arrives after the new one. With a
plain manifest, every write merges into what the graph holds: the replaced
file stays attached, the withdrawn article stays, and the late copy brings the
old title back.

A **maintained** manifest makes each record replace what its resource last
wrote for that article: the article's properties, its attachments and the
edges to them. A record that marks the article as withdrawn removes it, and a
record older than the one stored is skipped. `graflo lift` turns the plain
manifest into a maintained one; you declare only the two fields it cannot read
from the pipeline.

```mermaid
flowchart LR
    plain[manifest_in.yaml] -- "graflo lift --aspect aggregate" --> lifted[artifacts/manifest.yaml]
    records[data/*.json] -- write.py --> store[(artifacts/graph)]
    lifted --> store
```

## What you need

- GraFlo with the `bulk` extra (`pip install 'graflo[bulk]'`), which brings
  DuckDB. No database is needed: the graph is written as versioned Parquet
  tables, as in [example 14](../14-graph-tables/README.md).

## The data

[`manifest_in.yaml`](manifest_in.yaml) has two vertex types. `Article` is
identified by `article_id`; `Attachment` has a `url` and a hash identity. The
resource `articles` writes an article from each record and an attachment from
each entry of its `attachments` list, joined by `has_attachment`.

Four files in [`data/`](data/), written in order:

| File | Records |
|---|---|
| `01-first.json` | `a1` with `a1-draft.pdf` and `a1-figures.zip`; `a2` with `a2.pdf`; both at `updated: 1` |
| `02-revised.json` | `a1` retitled, `a1-draft.pdf` replaced by `a1-final.pdf`, `updated: 2`; `a2` unchanged |
| `03-withdrawn.json` | `{"article_id": "a2", "withdrawn": true, "updated": 2}` |
| `04-late.json` | the first record of `a1` again, `updated: 1` |

## Steps

### 1. Declare what the lift cannot read

The pipeline shows which types the resource writes and how they are joined. It
does not show which field marks a record as deleted, or which field orders two
records of one article. [`lift.yaml`](lift.yaml) says both:

```yaml
aggregate:
    articles:
        deleted: withdrawn
        version: updated
```

### 2. Lift the manifest

```bash
cd examples/24-maintained-graph
uv run graflo lift manifest_in.yaml --aspect aggregate --spec lift.yaml \
    -o artifacts/manifest.yaml --emit-ops artifacts/ops.yaml --no-check
```

The plan is one operation, `set_maintained`
([`artifacts/ops.yaml`](artifacts/ops.yaml)). It writes the resource's
`aggregate` block and marks `Attachment` as a member of `Article`:

```yaml
-   name: Attachment
    ...
    member_of:
        type: Article
        via: {source: Article, target: Attachment, relation: has_attachment}
ingestion_model:
    resources:
    -   name: articles
        ...
        aggregate:
            defines:
            -   {type: Article, properties: [title]}
            edges:
            -   {source: Article, target: Attachment, relation: has_attachment}
            deleted: withdrawn
            version: updated
maintained: true
```

`Article` is the **root**: the resource writes its `title`. `Attachment` is a
**member**: a hash-identified type joined to the root by one edge, so it
belongs to that one article.

### 3. Write the records

[`write.py`](write.py) writes one file into the store `artifacts/graph`, then
prints each article with its attachments as the new version holds them:

```bash
uv run python write.py data/01-first.json
uv run python write.py data/02-revised.json
uv run python write.py data/03-withdrawn.json
uv run python write.py data/04-late.json
```

## What you should see

```text
01-first.json: version 20261221T153417Z-2dd8
  a1  'Graphs at scale'  a1-draft.pdf, a1-figures.zip
  a2  'Schema drift'  a2.pdf
  attachments stored: 3
02-revised.json: version 20261221T153418Z-7646
  a1  'Graphs at scale, revised'  a1-figures.zip, a1-final.pdf
  a2  'Schema drift'  a2.pdf
  attachments stored: 3
03-withdrawn.json: version 20261221T153419Z-8735
  a1  'Graphs at scale, revised'  a1-figures.zip, a1-final.pdf
  attachments stored: 2
04-late.json: version 20261221T153420Z-50b5
  a1  'Graphs at scale, revised'  a1-figures.zip, a1-final.pdf
  attachments stored: 2
```

- The revised `a1` replaces its attachments: `a1-draft.pdf` is gone, with its
  edge. `a2` writes what it already holds, so it is skipped.
- The tombstone removes `a2`, its attachment and its edge. It carries only the
  key, the flag and the version.
- The late copy of `a1` is older than the stored `updated: 2`, so it is
  skipped.

Written with `manifest_in.yaml` instead, the same four files leave `a1` with
three attachments and its first title, and keep `a2` and `a2.pdf`.

## Also possible

- `--sync --staging-dir DIR` and `--bulk --staging-dir DIR` write the same
  version from the same records: sync keeps only the latest record of each
  article in a run, and bulk builds a store from nothing.
- A second resource can write other properties of `Article`, such as view
  counts from another feed; each resource replaces only its own part.
- `graflo tables load` and `graflo tables apply` bring a database to a version
  of the store: a maintained manifest writes graph tables only.

## What to read next

- [Keeping a graph up to date](../../docs/guides/maintained_graph.md): roots,
  members, the three write modes and loading a database.
- [The aggregate aspect](../../docs/concepts/schema/aspects.md#the-aggregate-aspect):
  every rule of a maintained manifest.
- [Graph tables](../../docs/guides/graph_tables.md): versions, diffs and loads.
