# Version control

A manifest changes over time, often in more than one hand. This page shows how
GraFlo records that history: how a manifest gets a content address, how change
sets become commits, how you go back to an earlier version, and how two lines
of change to the same manifest are reconciled. After reading it you can keep a
manifest's history in a commit store and replay, verify and merge it from the
shell or from Python.

Two operations here combine manifests, and they are different. A three-way
merge reconciles two branches of one manifest's history (`merge_three_way`,
`graflo merge3`, the [version control example (22)](../../examples/version-control/index.md));
a union combines two unrelated manifests (`merge_manifests`, `graflo merge`, the
[manifest union example (20)](../../examples/manifest-union/index.md)), and is
described on [Merging manifests](merging_manifests.md).

History moves forward, like a git log, not like a migration script with an
`upgrade()` and a `downgrade()` for every step. A reversible pair per step is
not possible here: `merge_vertices` discards which source each property came
from, `change_property_types` discards the previous type, `sanitize` overwrites the
storage names it replaces, and `project_manifest` drops material outright. A
`downgrade` that produces a different manifest from the one you started with is
worse than none. So going back means replaying from an earlier version.

Nothing here touches a database. A history records changes to the manifest; see
[Schema migration](../operations/migration_and_practices.md) for changes to a
database.

## Content addressing

Two manifests that describe the same graph hash equal:

```python
from graflo.architecture.evolution import manifest_hash

manifest_hash(a) == manifest_hash(b)  # same graph, however each was reached
```

The hash covers the schema, the ingestion model and the bindings. It leaves out
the manifest's name, version and provenance. `canonical_payload` computes the
canonical form the hash is taken over (GSTL specification §6):

- the normal form: every authoring shorthand expanded, so a pipeline step is
  `{"type": "edge", "source": …, "target": …}` however it was written;
- a member equal to its constant default is left out. `null` is a value like
  any other, and a required member, a computed one and a discriminator (`op`,
  `type`, `mode`) are always kept;
- every array whose order carries no meaning is sorted (below);
- the bytes are RFC 8785 (JCS) JSON, hashed with SHA-256 together with
  `CANON_VERSION`.

A manifest holding `NaN` or an infinity is refused when it is read.

### Sorted or preserved

Which lists may be sorted is decided per field, in `LIST_ORDER`, which
classifies every list field reachable from `GraphManifest`.

The two possible mistakes are not equally bad. Sorting a list whose order
matters makes two different manifests hash equal, and nothing downstream can
detect it. Preserving the order of a list whose order does not matter only
misses a match, which is visible and harmless. So a doubtful field is
preserved, and every sorted field states why its order does not matter.

| Sorted | Preserved |
|---|---|
| vertices, edges, properties, secondary identities | resource pipelines (an ordered program) |
| the transform registry, bindings entries | the resources: they run in declaration order, and a later one may read what an earlier one wrote |
| | `Vertex.identity`: a database addresses an endpoint through the first key field |
| index sets, edge specs | the columns of a compound index |
| semantic `exact_match` / `synonyms` | identity funnel branches (the first branch that fires wins) |
| selector and membership sets, weight `properties` | transform arguments, join and projection order, filter operands |
| identity digest inputs: `hash_identity_properties`, a branch's `properties` and `when_all_present` (the digest hashes a JSON object with sorted keys) | |

Sorting orders the elements by the UTF-8 bytes of their canonical rendering,
so it works for mixed element types, needs no tie-break rule, and cannot depend
on the input order. Only the hash sees the sorted order; authored YAML keeps its
own order.

A list field that is not classified raises `UnclassifiedListField` rather than
being guessed. The defaults and the list order are Appendices A and B of the
specification, and a test checks the code against them. `CANON_VERSION`
(`gstl/canon@1`) is part of the hashed bytes and changes only with the
specification, so new rules produce new hashes instead of reading old hashes
under new rules.

## Language version

`metadata.gstl` states the GSTL version a manifest is written in, as
`MAJOR.MINOR`:

```yaml
metadata:
    gstl: "1.0"
```

A manifest that states a major version graflo does not read is refused; any
minor of a supported major is accepted, and an absent `gstl` means unstated.
Every manifest the `graflo` CLI writes is stamped with the version it writes.
Like all of `metadata`, `gstl` is outside the content hash.

## Provenance

The content address and lineage can travel with the manifest, so a shipped file
describes itself:

```yaml
metadata:
    provenance:
        content_hash: "…64 hex…"
        canon: gstl/canon@1
        parents: [a3f9c21e4b70, 9e11d02c55aa]
        commit: c4d1e9a2b3f0
        recipe: "…"
```

Provenance is never part of the content hash. Content identity must not depend
on the path taken, so that two routes to the same manifest agree that they
arrived at the same place. A hash over the parents would make identity depend
on history, and equal manifests could never be recognized as equal. The commit
id is the hash that covers ancestry, as in git.

Stamping is explicit: `stamp_provenance(...)` or `graflo stamp` at a commit
point, never a side effect of `apply_evolution`. Applying the same ops twice
must not produce two files that disagree about their own lineage.

## Commits

```python
from graflo.architecture.evolution import History, build_commit, checkout

first = build_commit(base, ops, label="add commissioning date")
second = build_commit(after_first, more_ops, parents=[first.id], label="rekey")
history = History(commits=[first, second])

restored = checkout(base, history)  # replays, verifying every tree
as_of_first = checkout(base, history, first.id)
```

A `Commit` carries its ops, its parents (none for a root, one for an edit or a
lift, two or more for a merge) and the content hash before and after it. Its
`kind` says what produced it: `root`, `edit`, `merge`, `merge3`, `revert` or
`lift`. `build_commit`
applies the ops rather than trusting them, so both hashes describe a change
that actually happened, and it refuses a change set that leaves the manifest
unchanged, since such a commit would record nothing.

A commit id is the first 12 hex digits of the hash of its tree, and of its
base tree, ops (each in canonical form), parents in order and scope where it has
them (`compute_commit_id`). Recording the same change again yields the same id
rather than a duplicate under a new name, and a root that names a tree is told
apart from another root of the same tree by its `scope`.

A release that changes `CANON_VERSION` or an op's canonical form moves trees and
ids. `graflo rehash` recomputes every id; `graflo rehash --base <manifest>`
first replays each lineage from its base to record the new trees
(`rehash_trees` in Python). A history with several roots takes one
`--base ROOT=PATH` per root.

### Forks are recorded

Two commits may share a parent. `History` rejects what is broken (a duplicate
id, a parent that does not exist, a cycle, a first-parent edge whose hashes do
not line up) and records everything else, including several heads. Two people
changing the same version is normal, so the history records both branches:

```python
history.heads()  # more than one means it has forked
history.linearize()  # raises when there is no single path
history.topological()  # always available, deterministic on ties
```

### Merge commits store a diff from the first parent

A merge commit's `ops` are the diff from its first parent to the merged result,
not an interleaving of both sides. So replay and hash verification work the
same way for edit and merge commits, and nothing downstream needs a special
case. The record of how the merge was resolved is stored beside it as a recipe.
A diff cannot see a rename, so pass `hints=merge.first_parent_hints` from
`merge_commits` to `build_multi_parent_commit`: a rename the merge took from
the other side is then recorded as a rename, not as a removal plus an addition.
After a `merge_three_way` of bare manifests, `first_parent_hints(ancestor, left,
left_hints, result)` gives the same hints.

### Undoing

History is append-only, so undoing a change moves forward:
`build_revert_commit` (`graflo revert`) records a new commit that applies the
inverses. Each inverse is computed against the manifest its op was applied to,
passed as `before=`; `checkout_parent(base, history, commit_id)` rebuilds it
from the base. The inverses are then applied to the head. Inversion is exact
or it fails: a commit holding an op with no inverse is refused, and so is one
whose inverses no longer apply to the head because a later commit changed what
they touch. Both raise `CommitError`, which `graflo revert` reports with the
reason. Checking out the parent commit is always exact.

| Reversible | Irreversible |
|---|---|
| add and remove: vertices, edges, vertex and edge properties, indexes | `merge_vertices`, `merge_edges` |
| rename: vertices, relations, resources, properties; `canonicalize` that only renames | `change_property_types`, `canonicalize` that merges |
| `set_edge_directed`, `retarget_edges`, `add_inverse_edges`, `set_native_inverses`, `set_inverse_emission`; `declare_edge_inverses` and `retract_edge_inverses` | `sanitize`, `project_manifest` |
| `replace_identity` (with `retire: keep`), secondary identities, `replace_edge_identities` | `add_resource_transforms`, `ensure_extracted_properties`, `merge_manifests` |
| add, remove and replace resources; `set_bindings`, `set_db_profile`; grounding, superclasses, superproperties and descriptions | |

Whether an op can be undone depends on the op and on the manifest it met.
`invert_op` applies its candidate inverse and offers it only when the result
has the content hash of the state before, so an inverse is exact or absent:

- a `remove_vertices` that also removed edges, profile entries or pipeline steps
  has no inverse, because adding the vertex back restores none of them. Remove
  the edges first, as `diff_manifests` does, and each step can be undone;
- an op on a relation's properties has no inverse when the relation's edges
  disagreed about the property beforehand;
- a property rename onto a name already taken folds two properties into one,
  and renaming back cannot make them two again;
- a `remove_resources` of resources that bindings served has no inverse,
  because the bindings removed with them are not restored; nor has an `add_resources`
  or `replace_resources` that registered a transform the manifest did not hold,
  because no op withdraws one;
- an op the manifest refuses has no inverse, because nothing was done.

A removed property is restored as the property it was, with its type,
description and grounding.

## Merging two branches

```python
from graflo.architecture.evolution import merge_commits, take_left

merge = merge_commits(base, history, left_id, right_id)
if not merge.result.clean:
    merge = merge_commits(
        base,
        history,
        left_id,
        right_id,
        resolutions=[take_left(c) for c in merge.result.conflicts],
    )
merged = merge.merged
```

`merge_commits` finds the merge base, checks out the three states and reads
each side's renames from the commits between the base and that side. A diff
cannot tell a rename from a removal plus an addition, so without them two sides
renaming one field differently would merge into both names. It refuses when
the merge base is not on a side's first-parent path, where those renames
cannot be read. `merge_three_way(ancestor, left, right)` merges bare manifests
and takes renames as `left_hints` and `right_hints`
(`RenameHints.from_ops(side_ops, base=ancestor)`).

A three-way merge is not a diff. Both sides descend from a common ancestor, so
the question is not what differs between them but what each side changed, and
whether those changes collide. When `find_merge_base` returns `None`, the two
share no ancestor, and the operation you want is a
[union](merging_manifests.md), not a three-way merge.

### Slots

Changes are reconciled per slot: the place in the manifest an op touches, such
as `vertex/machine/field/serial_number`. Changes to different slots merge on
their own, the same change on both sides merges once, and different changes to
one slot are a `MergeConflict`. A conflict carries both sides' ops and the
ancestor's state, because what the slot looked like before either change is
what a person resolving it needs to know, and a two-way diff cannot show it.

Three rules make the slot the right unit:

- **An ordered list is one slot.** A resource pipeline is an ordered program,
  and merging half of each side's edits to it produces a program neither author
  wrote.
- **A rename occupies both names.** Renaming `machine` to `equipment` while the
  other side adds a property to `machine` is a real collision, visible only if
  the rename counts as touching the old slot too.
- **An op touching several slots is atomic.** If any of them is contested, the
  whole op is held back. Applying half an op is not a merge. Each side's ops
  are first split one per slot where the op allows it: per type, per relation,
  per resource. `set_edge_directed` splits per relation, since every edge of a
  relation agrees on its direction.

Slots nest, so `vertex/machine` contains `vertex/machine/field/serial_number`,
and they are keyed on the canonical name: `work_order` and `WorkOrder` occupy
the same slot and conflict, rather than merging into two unrelated types with
the data split between them.

Edges nest under their relation: `relation/feeds` contains
`relation/feeds/edge/machine/line`. Ops address edges two ways, by relation
name (`remove_edges`, `rename_relations`, `merge_edges`) and by triple
(`set_edge_directed`, `retarget_edges`, the index and identity ops), and
nesting is what lets the two see each other: removing a relation on one side
conflicts with flipping one of its edges on the other. Property edits on a
relation's edges, relation-wide or per edge, share one slot
(`relation/feeds/field`), so two different ones conflict. A property edit and a
flip of an edge's direction write different slots, and merge. An
edge with no relation has its own root (`edge/machine/line`), since no op
addressed by relation can reach it. A declared inverse sits under both of its
relations (`relation/feeds/inverse`), so renaming or removing a relation
conflicts with declaring or retracting its inverse on the other side; a
symmetric declaration sits under its one relation. A native inverse is a slot
of its relation (`relation/feeds/native_inverse`), as on TigerGraph, where the
reverse type belongs to the relation's edge type. An op whose reach is not
named in it occupies the whole manifest (`manifest`), the slot that contains
every other: `project_manifest`, and `add_inverse_edges` with no relations
named, which realizes whatever is paired when it runs. Such an op conflicts
with any change on the other side. With relations named, `add_inverse_edges`
also writes the inverse relation, which it adds edges to.

What an op writes is taken against the base it applies to (`op_slots(op,
base)`). An op whose cascade rewrites ingestion also writes what it rewrites
there: removing, renaming or merging a type or relation, retargeting an edge,
`canonicalize` and `rename_vertex_properties` write each resource whose pipeline
names what they touch, and the bindings when those wire such a resource;
`remove_resources` and `rename_resources` write the bindings that wire them. So
two removals that each trim one pipeline conflict there, even when the merged
result would load. On a maintained manifest, what the aggregate blocks place
is read again from the resources after every op, so it lies outside every
footprint; an op that changes a choice in a block (`deleted`, `version`,
`owner_property`) writes the resource. A secondary identity writes the vertex's indexes, which hold
its derived index; registering a transform the base lacks writes the transform
registry (`ingestion`); `set_db_profile` writes the indexes, edge specs
(`relation/feeds/edge/machine/line/spec`) and native inverses it sets or drops.

#### What an op reads

A slot is what an op writes. That alone does not tell whether two ops are
independent: `add_edges` writes an edge and depends on its endpoint types,
while a `remove_vertices` on the other side, which also removes that type's
edges, writes a different slot. Merged on written slots only, one order of the
sides would drop the new edge without a word and the other would fail to
apply. So an op also has a read set (`op_reads`):

| Op | Reads |
|---|---|
| `add_edges`, `retarget_edges`, and every op addressed by edge triple | the endpoint types (old and new, for a retarget) |
| ops addressed by relation: edge properties, `remove_edges`, `rename_relations`, `merge_edges`, the inverse ops | the types that relation connects in the base, or, after a rename on the op's own side, the types the renamed relation connects; the op names only the relation |
| the relation-wide forms of the edge property ops and of `change_property_types` | also the relation's edge set (`relation/feeds/edges`): they reach every edge the relation has when they run |
| `replace_identity`, `add_secondary_identities` | the fields they key on, and those fields' types |
| `add_vertex_indexes`; edge index and identity ops | the fields they index or key on |
| `add_resources`, `replace_resources` | the types the pipeline names, the relations its edge steps write, and the properties it maps from a named column (a vertex step's `from`, a router's `vertex_from_map`); not a property a step fills under its own name |
| `set_edge_directed`, `declare_edge_inverses` | also the edge set of each relation they name |
| `set_property_semantics`, `set_property_descriptions` on an edge property | the property they address |
| `set_db_profile` | every type, property, edge and relation its profile names |
| the index ops, `set_native_inverses`, the identity ops | also the database profile (`db_profile`), which `set_db_profile` and `sanitize` replace or rewrite whole |
| `set_bindings` | the resources it wires |
| `reorder_resources` | that the resources it names exist (`resource-name/feed`), which adding, removing or renaming a resource writes and editing its pipeline does not; it writes only their order, so two reorders conflict and a resource added on the other side does not |
| `add_resources`, `replace_resources` | also the properties of each type the pipeline produces, which a property rename rewrites it for; an `add_resources` creating the ingestion block also reads the bindings |
| `sanitize` | every name in the schema (`vertex`, `relation`, `edge`): any type, relation or property added, renamed or removed can change the stored names it records |

A read is disturbed by a write at or above it, never below: an edge onto `line`
conflicts with removing or renaming `line`, and merges with a new property on
it. There are two exceptions: any edge written directly under a relation
disturbs the relation's edge set, and any write in a name space disturbs a read
of the whole name space. So adding a property to every `feeds` edge conflicts
with the other side adding a `feeds` edge, which the property would reach in
one order and not in the other; two sides adding different `feeds` edges still
merge. Two ops reading the same thing are independent, like two edges onto one
type. An op both sides made is agreement, not a dependency. The conflict is
reported at the written slot with both ops attached, and is resolved like any
other. `ops_independent(a, b, base)` is the test the merge and its tests share.

Each op registers its apply function, writes, reads, inverse and split shape
once, in one record (`graflo.architecture.evolution.laws`); applying, the
footprints, inversion and the merge all read it, and the laws are tested
against every record. [Op laws](op_laws.md) lists the records. One of them is write soundness: applied to a manifest, an op
changes no slot its writes against that manifest do not cover, except slots
whose content names one it writes (`slot_projection.changes_outside`): an edge
names its types, a resource what its pipeline names, the bindings the resources
they wire, an index its fields, a declared pair its relations' edges, and each
part of the database profile the profile.

A change that no op expresses, such as one of a relation's edges gaining a
property its siblings lack, cannot be merged at all: the
merge is built from each side's ops, so the result would lack it.
`merge_three_way` raises `MergeError` naming what is left over rather than
return a result that looks clean and is incomplete.

### The order of merged resources

Resources run in the order they are declared, so that order is part of the merge.
Each side's order holds: a resource a side added after `intake` still runs after
it. Resources neither side orders against each other are placed by name.

Two sides that reorder the same resources differently, or add the same resources
in opposite orders, conflict on the slot `resource-order`.

### Determinism

The same inputs produce the same merged manifest, the same conflicts in the same
order, and the same content hash. A resolution takes the place of the ops it
replaces rather than being appended, because op order is a precondition:
`diff_manifests` emits an identity change before the secondary-identity
addition that depends on it.

A side's op can reach several contested slots, and then sits in each of their
conflicts. It is applied only when every one of those decisions takes it, so a
decision on one conflict cannot carry it past another that left it out. A
resolution op that is not one of the sides' ops is applied as given.

An op can sit in a conflict only through its cascade: removing `city` trims the
pipeline of `feed`, so the removal is held by a conflict on `feed` though it
never names it. `MergeConflict.cascaded` lists those ops, and when one side
reaches the slot only that way, `reason` says so. Deciding such a conflict
against the removal keeps the removed type.

### Union and three-way merge

| | Three-way merge | Union |
|---|---|---|
| Inputs | two descendants of a common ancestor | two unrelated manifests |
| Names | expected to agree; a disagreement is a conflict | expected to differ; declared equivalences reconcile them |
| Function and command | `merge_commits`, `merge_three_way`, `graflo merge3` | `merge_manifests`, `graflo merge` |
| Order of the sides | significant: the commit's ops are the diff from the first parent | significant in five fields only; see below |

Both produce commits with several parents. The stored commit `kind` and the
CLI verb spell the three-way merge `merge3` so that the two stay apart.

#### What depends on the order of the sides

A union of B onto A and of A onto B has the same content hash for everything
the union assembles. Every list it concatenates (vertices, edges, resources,
transforms, connectors, grounding, indexes) is sorted in the canonical form, so
the order in which the two sides were walked disappears before anything is
hashed. Metadata is not hashed at all, so the combined name (`a+b`), the joined
description and the version do not change the content address either.

Five fields do depend on the order, all set when the two definitions of one type
are combined. They are the fields the canonical form preserves, because their
order carries meaning:

- `Vertex.identity`: the column order of a composite key;
- `Vertex.filters`;
- `IdentityFunnel.branches`: branch order is the key's fallback order;
- secondary identities named automatically (`secondary_0`, `secondary_1`), by
  position;
- `Vertex`, `Edge` and `Property` descriptions, joined in side order.

Where a value is a claim rather than an order, the union refuses instead of
choosing a side: two declared `db_flavor` values raise, a disputed `iri` is
cleared, and conflicting storage names, property types and units raise.

### A union is recorded too

A union joins two lines of history that share no ancestor, so both inputs must
already be commits in the store: `graflo commit --root` starts the second line
rather than extending the first. The commit stores the diff from its first
parent, like any merge commit, so `checkout` and hash verification need no
special case. Its recipe records the whole declaration (equivalences with their
identities, canonical maps, and the resolved `origins` when the union names keys
by origin) and no merge base, because there is none. A recipe
whose declaration the op model no longer loads is refused as a `CommitError`
that says so. Because
the commit is a diff, every block the union changes needs an op; `set_bindings`
and `set_db_profile` cover the bindings and the database profile.

## Tracked merges and lifts

A merge, merge3 or lift commit carries a recipe (`Commit.recipe`): the
declaration that produced it, with its content hash, which a replay reads.
`metadata.provenance.recipe` points at it from a stamped manifest. A commit of
another kind carries none, and a recipe of the wrong kind is refused.

A `MergeRecipe` records how a three-way merge was resolved. It is
content-addressed, with its resolutions hashed in slot order:

```python
from graflo.architecture.evolution import build_recipe, re_merge

recipe = build_recipe(ancestor, left, right, resolutions=resolutions)
merged, result = re_merge(recipe, ancestor, advanced_left, right)
```

When the left side moves on, `re_merge` replays the recorded decisions and
reports only conflicts that are new. You keep an overlay on top of a manifest
that changes, and decide each conflict once.

A recorded resolution whose slot no longer conflicts is reported as unused and
never applied: applying an old decision to a slot nobody contests any more
would undo someone's later change without anyone noticing.

A `LiftRecipe` records a lift: the aspects, the version of each, and the spec.
`plan_relift` plans it again on a manifest that has changed since; see
[Recording a lift](aspects.md#recording-a-lift).

## CLI

```bash
graflo commit --from-manifest base.yaml --to-manifest target.yaml -m "add work orders"
graflo log --graph
graflo verify --base base.yaml --against target.yaml
graflo checkout <commit> --base base.yaml --output-path out.yaml
graflo merge3 <left> <right> --base base.yaml --take left
graflo revert <commit> --base base.yaml
graflo stamp manifest.yaml --commit <commit>
graflo merge A.yaml B.yaml -o AB.yaml -m "join"   # a union, recorded as a two-parent commit
graflo lift A.yaml --spec lift.yaml -o lifted.yaml -m "lift"   # recorded as a lift commit
```

`graflo commit` derives the ops from two manifests with `diff_manifests` and
refuses to store a change set that does not reproduce the target; `--hints`
names renames the differ cannot infer. `graflo merge3` stops at conflicts
unless `--take left` or `--take right` settles them; `--plot` draws where the
two branches met. When the history has several heads, `graflo log` names the
verb that joins them: `graflo merge3` for heads that share an ancestor,
`graflo merge` for unrelated lineages. Commits live under `.graflo/commits` by
default, one YAML file per commit (`--store` changes it). The store rebuilds the graph of commits
from the recorded parent ids, not from the file names.

These commands record and replay changes to a manifest. `graflo migrate-schema`
is different: it plans and applies changes to a database.

## Rules and limits

- A commit history changes manifests only. Applying it to a live database is
  not part of version control; `graflo migrate-schema` plans database changes
  and applies additive ones.
- A change no op expresses, such as one of a relation's edges gaining a
  property its siblings lack, cannot be recorded from a diff or merged three
  ways; both refuse and name it.

## Further reading

The mechanisms on this page have prior art; the differences are stated so you
know what to compare against.

- Curino, Moon, Zaniolo: *Graceful Database Schema Evolution: the PRISM
  Workbench*, PVLDB 1(1), 2008. Schema-modification operators with an inverse
  per operator, for relational schemas. GraFlo's inverses are computed against
  the manifest before the change instead, and are refused when that manifest
  does not determine them.
- Diskin, Xiong, Czarnecki: *From State- to Delta-Based Bidirectional Model
  Transformations*, JOT 2011 / MODELS 2011. The delta-lens view, in which an
  inverse needs the delta and not only the end state; the shape of
  `invert_ops`.
- Bernstein, Melnik: *Model Management 2.0*, SIGMOD 2007; Melnik, Rahm,
  Bernstein: *Rondo*, SIGMOD 2003. Match, Compose, Diff and Merge as generic
  operators over models. There Merge takes two models plus correspondences,
  which is what `merge_manifests` does, and Compose composes two mappings, which
  is what `compose_canonical_maps` does.
- Pottinger, Bernstein: *Merging Models Based on Given Correspondences*, VLDB
  2003, and *Associativity and Commutativity in Generic Merge*, LNCS 5600, 2009.
  Their Merge is the operator this page calls a union, and those papers study
  its commutativity. GraFlo's union is commutative except in the five preserved
  fields above: with the sides swapped, and the sides of every equivalence and
  canonical map with them, it is refused in both orders or neither, and
  otherwise has the same content hash once those five fields are put in one
  order. That is checked over generated inputs under `name_conflict` `error`
  and `union_right`; `prefix_right` renames only the right side, so it depends
  on the order by definition. The three-way merge is symmetric in its two
  sides (the same conflicts, or the same content hash), and a clean result is
  each side's change applied on top of the other, with the resources of both in
  [one run order](#the-order-of-merged-resources). Three branches off one base
  also associate: merging the first two and then the third is clean exactly
  when merging the last two into the first is, and the two clean results have
  the same content hash. The exception is the run order when two of the branches
  add the same resource: it may then depend on which two are merged first. These
  properties are checked over generated inputs
  for the structural ops, not proved.
- Edwards, Petricek: *Baseline: Operation-Based Evolution and Versioning of
  Data*, 2025; Deshpande: *Living Databases*, 2026. Operation-based versioning of
  data, where the operations are the diff: the same design, applied to data
  rather than to manifests.

## What to read next

- [Version control example (22)](../../examples/version-control/index.md): a
  fork, a conflict, a resolution and a merge, end to end.
- [Manifest evolution](manifest_evolution.md): the ops a commit records.
- [Merging manifests](merging_manifests.md): combining two unrelated manifests.
