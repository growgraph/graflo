# How do I review a manifest change in git?

Every manifest GraFlo writes comes out in one order, so the same model always
gives the same text and `git diff` shows only what changed. `graflo fmt` puts a
file you wrote in that order, and `graflo diff` names the change between two
manifests as operations, whatever their order. At the end your manifests diff
cleanly and CI can check that they stay that way.

## What you need

- GraFlo installed; see [Installation](../getting_started/installation.md).
- A manifest in a git repository.

## The written order

- Lists that are sets (vertices, edges, properties, indexes, connectors,
  external terms) are sorted by name, or by `source`, `target` and `relation`
  for edges.
- Lists whose order means something keep it: an identity, a pipeline, the
  properties of a compound index, the resources (they run in the order written).
- Each entry starts with the keys that identify it.

`description` and `semantics` move with their entry and are written as they are.

## Steps

### 1. Put a manifest in the written order

```shell
graflo fmt manifest.yaml
```

Only the order changes: the keys you wrote are kept, explicit defaults
included, and nothing GraFlo would infer is added. YAML `#` comments are not
part of a manifest and do not survive; `fmt` warns when it drops some. Put
text that explains a type or a field in its `description`, where every tool
that reads the manifest sees it.

### 2. Check the order in CI

```shell
graflo fmt --check manifests/*.yaml
```

It writes nothing, lists the files not in the written order and exits with 1
if there are any. A file it cannot read as a manifest exits with 2.

### 3. See what changed

```shell
graflo diff before.yaml after.yaml
```

Prints the operations that turn `before.yaml` into `after.yaml` and exits with
1; prints nothing and exits with 0 when only the order differs. `--format json`
prints the operations as JSON, and `--hints renames.yaml` declares renames that
would otherwise read as a removal and an addition. Exit code 2 means a manifest
could not be read.

### 4. Let git compare manifests in the written order

```shell
echo '*.manifest.yaml diff=graflo' >> .gitattributes
git config diff.graflo.textconv "graflo fmt --stdout"
```

`git diff` then compares both sides as `graflo fmt` writes them, also for
files nobody has formatted. A revision that no longer reads as a manifest is
shown as written, with a warning.

## What you should see

`graflo fmt --check` exits with 0, and `graflo diff` on a reordered copy of a
manifest prints nothing.

## What to read next

- [Evolving a manifest](evolving_a_manifest.md): make a change and record it.
- [Version control](../concepts/schema/versioning.md): keep the history of a
  manifest.
