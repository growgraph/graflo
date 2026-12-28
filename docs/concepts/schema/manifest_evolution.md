# Manifest evolution

A manifest changes over its life: types are renamed, properties added, keys
replaced, relations given a reverse name. This page shows how to make such a
change as a list of operations that you can review, store, replay and often
undo, instead of editing YAML by hand. After reading it you will know which
operations exist, how to apply them from Python or the shell, how to undo them,
and how to derive them from two versions of a manifest.

## What an operation is

An operation, or op, is one typed change to a manifest, such as "rename the
vertex type `Asset` to `Machine`". It names what changes, and GraFlo carries the
change through every place that refers to it: the schema, the resources that
feed the type, the database profile and the bindings. An ordered list of ops is
a change set.

Ops are written in YAML or built in Python. This change set renames a type and
adds a typed property to it:

```yaml
-   op: rename_vertices
    renames: {Asset: Machine}
-   op: add_vertex_properties
    additions:
        Machine:
        -   {name: commissioned_on, type: DATETIME}
```

Every op is checked when it is applied. An op that names a type the manifest
does not declare, or that would leave the manifest inconsistent, is refused
with a message rather than applied halfway.

Ops change the manifest only. A database already loaded with the old manifest
keeps its data as it was; see
[Evolving a manifest](../../guides/evolving_a_manifest.md#what-happens-to-the-data)
for what to do about it.

## Operations

Each table lists the op name as written in YAML (the Python class is the same
name in CamelCase with `Op` appended, such as `RenameVerticesOp`), what it
does, and whether it can be [undone](#undoing-ops).

### Vertex types

| Op | What it does | Undo |
|---|---|---|
| `add_vertices` | Adds vertex types, given as full definitions. Refuses a name that exists. | yes |
| `remove_vertices` | Removes vertex types, the edges that touch them, and the pipeline steps, profile entries and bindings that refer only to them. A vertex router keeps routing the surviving types, and a connector request whose records the router sent only to removed types is dropped. | only when nothing else was removed with it; remove the edges first |
| `rename_vertices` | Renames vertex types everywhere they are named. The map must not send two names to one. | yes |
| `merge_vertices` | Merges `sources` into one type `into`: edges are redirected, and properties are combined by name. Refuses two different types or units for one property, and types keyed differently (two natural keys, or a natural key and a hash). Edges that become one keep `merge`, `exclusive` and `identities` only when both declare the same. | no |

### Properties

| Op | What it does | Undo |
|---|---|---|
| `add_vertex_properties` | Adds properties to vertex types, as bare names or with `type` and grounding. | yes |
| `remove_vertex_properties` | Removes properties and the indexes, `from` mappings and `keep_properties` entries that name them, and each transform, at a level producing the type, that no other step then reads. Refuses a property the type does not declare. | yes; the property comes back with its type and grounding |
| `rename_vertex_properties` | Renames properties per type. Resources keep reading the old column name, through a `from` mapping. Refuses a new name the type already declares, unless the map sends both names there on purpose (`{a: c, b: c}`): that folds them into one property, combined as a manifest merge combines a property, and refused when their definitions disagree. | yes, unless it folded two properties into one |
| `add_edge_properties` | Adds properties to every edge of a relation, or to one edge (`per_edge`). | yes |
| `remove_edge_properties` | Removes properties from every edge of a relation, or from one edge (`per_edge`). | yes |
| `rename_edge_properties` | Renames properties of a relation or of one edge (`per_edge`), in the schema, profile and edge steps. | yes |
| `change_property_types` | Sets the type of vertex or edge properties. An `edges` entry retypes every edge of the relation that declares the property; a `per_edge` entry retypes one edge. Checked against the target database, and refuses to make a key property a `LIST`. | no |

A rename map refuses an entry that renames a name onto itself, in these ops and
in `rename_vertices`, `rename_relations` and `rename_resources`: it would
change nothing, yet still rewrite what refers to the name. The one exception is
the target of a fold, as `c` in `{a: c, c: c}`.

The four edge property ops take a `per_edge` list beside their relation-keyed
map. Each entry names one edge by `source`, `target` and `relation` (`null` for
an edge with no relation) and leaves its sibling edges alone:

```yaml
-   op: remove_edge_properties
    per_edge:
    -   {source: person, target: city, relation: works_at, properties: [weight]}
```

An op may name a property for a relation or for one of its edges, not both. A
per-edge removal or rename edits an edge step only when the step's endpoints and
relation are fixed; it is refused when a step that may write other edges too
(roles, `relation_field`, `relation_map`, `emit_inverse`) declares the property.

### Edges and relations

| Op | What it does | Undo |
|---|---|---|
| `add_edges` | Adds edges between existing vertex types. | yes |
| `remove_edges` | Removes edges by relation (`relations`, every pair of types) or by exact `(source, target, relation)` (`edges`), the pipeline steps that write them, and the link resources and connector requests left with nothing to write (see [Link resources](#link-resources)). | only when nothing else was removed with it |
| `rename_relations` | Renames relations everywhere they are named. | yes |
| `merge_edges` | Merges several relation names into one. | no |
| `retarget_edges` | Changes which vertex types an edge connects, keeping its properties, keys, direction and database settings. Refused when a step with `emit_inverse` would be left without a declared inverse edge: retarget the inverse in the same op, or clear the flag first with `set_inverse_emission`. | yes |
| `set_edge_directed` | Sets `directed` on selected edges. | yes |

### Inverse relations

A declared inverse is a second name for reading a relation backwards, such as
`has_work_order` for `targets`. See
[Inverse relations](#inverse-relations-in-detail) below.

| Op | What it does | Undo |
|---|---|---|
| `declare_edge_inverses` | Declares inverse pairs (`inverses`) and relations that are their own inverse (`symmetric`). Stores nothing. | yes |
| `retract_edge_inverses` | Withdraws declarations. Refused while the database maintains the pair or a step still writes it. | yes |
| `add_inverse_edges` | Stores declared pairs as edges in the reverse direction, written from the same records (materialized). | yes |
| `set_native_inverses` | Has TigerGraph maintain declared pairs (`enabled: false` withdraws). | yes |
| `set_inverse_emission` | Sets or clears `emit_inverse` on edge steps addressed by position. | yes |

### Identity

| Op | What it does | Undo |
|---|---|---|
| `replace_identity` | Replaces how a vertex type is keyed: new properties or a new mode. Decides what becomes of the old key and of the edge steps that match on it. See [Evolving a manifest](../../guides/evolving_a_manifest.md#4-key-machines-by-serial-number). | only with `retire: keep` |
| `add_secondary_identities` | Adds lookup keys to vertex types; each gets an index. | yes |
| `remove_secondary_identities` | Removes lookup keys. Refused while an edge step matches on one. | yes |
| `replace_edge_identities` | Replaces the uniqueness keys of edges. | yes |

### Database profile

| Op | What it does | Undo |
|---|---|---|
| `add_vertex_indexes`, `remove_vertex_indexes` | Adds or removes secondary indexes on vertex types. Indexes that come from secondary identities are removed with `remove_secondary_identities`. | yes |
| `add_edge_indexes`, `remove_edge_indexes` | Adds or removes indexes on edges. The first index creates the edge's physical spec, and removing the last drops a spec that holds nothing else. | yes, unless the spec existed and held nothing |
| `set_db_profile` | Replaces the whole database profile: target database, namespace, storage names, defaults and indexes. | yes |
| `sanitize` | Records storage names that a target database accepts, for names it reserves or cannot store. The logical names are unchanged. | no |

### Resources and bindings

| Op | What it does | Undo |
|---|---|---|
| `add_resources` | Adds resources, with any named transforms their steps use. Creating the ingestion block refuses bindings that would name a resource it does not declare. | yes, unless it registered a transform the manifest did not hold |
| `remove_resources` | Removes resources and the bindings that served only them: their `resource_connector` entries, and each connector that served only removed resources, with its `connector_connection` entry. Removing the last resource drops the ingestion block unless it holds transforms or settings. | yes, unless bindings wired them |
| `replace_resources` | Replaces the definitions of existing resources, keeping their positions and bindings. Any edit to a pipeline is written this way. | yes, unless it registered a transform the manifest did not hold |
| `rename_resources` | Renames resources and every bindings reference to them. | yes |
| `reorder_resources` | Puts the named resources in the given order, in the positions they hold; resources not named keep theirs. Resources run in declaration order, so the order is part of the manifest. | yes |
| `add_resource_transforms` | Appends transform steps to resources, at the root or at a nested level (`at`). | no |
| `ensure_extracted_properties` | Makes a vertex router keep named properties that its `keep_properties` or `extraction_scope` would drop. | no |
| `set_bindings` | Replaces the whole bindings block; `null` removes it. Refuses bindings that name a resource the ingestion model does not declare. | yes |

### Aggregates

A plain manifest refuses aggregate declarations and a maintained one needs
them, so `set_maintained` switches between the two carrying every declaration.
`graflo lift --aspect aggregate` writes it. Each op refuses a result that does
not load.

After any other op on a maintained manifest, what each block places (its
property groups, member edges and edge roots) and the member marks of `hash`
and `blank` types are read again from what the resources write. The author's
choices stay: `deleted`, `version`, `owner_property`, the edge roots beside a
vertex root, the member marks of other types, the `derived` marks and the
container writers. So `replace_resources` moves a property from one resource to another,
and an op that leaves one property or edge with two writers is refused.

The blocks must place everything where the change set ends. An op may need a
later one for that, such as an edge that a block can place only once another
type is removed. A change set that ends without it is refused, naming the op
that first needed it. So apply a change set whole, not op by op.

`diff_manifests` emits the ops below for what that leaves different. A three-way
merge follows the same rule: a side that edits a block decides its choices, and
the block then places what both sides' resources write.

| Op | What it does | Undo |
|---|---|---|
| `set_maintained` | With `maintained: true`, sets the `aggregate` block of every resource (`aggregates`), the member marks (`member_of`), the `derived` marks (`marks`) and the container writers (`container_writers`); with `false`, removes them. | yes |
| `set_type_marks` | On a maintained manifest, sets the `derived` mark of the named vertex types (`vertices`) and edge types (`edges`), whole. | yes |
| `set_resource_aggregates` | On a maintained manifest, replaces the `aggregate` block of resources. | yes |
| `set_container_writers` | On a maintained manifest, adds or replaces container writers by name (`writers`); `null` removes one. | yes |

### Grounding and descriptions

These ops change what a type means to a reader. Nothing reads them when records
are cast or written.

| Op | What it does | Undo |
|---|---|---|
| `set_vertex_semantics` | Grounds vertex types in an external vocabulary; `null` clears. | yes |
| `set_edge_semantics` | Grounds edges. | yes |
| `set_property_semantics` | Grounds properties of vertices or edges, including their `unit`. | yes |
| `set_vertex_descriptions` | Sets or clears the description of vertex types. | yes |
| `set_vertex_subclass_of` | Declares, replaces or clears the superclasses of vertex types (`subclass_of`). | yes |
| `set_edge_descriptions` | Sets or clears the description of edges. | yes |
| `set_edge_subproperty_of` | Declares, replaces or clears the superproperties of edges (`subproperty_of`). | yes |
| `set_property_descriptions` | Sets or clears the description of properties of vertices or edges. | yes |

### Whole manifest

| Op | What it does | Undo |
|---|---|---|
| `canonicalize` | Renames types, properties and relations by one map, all at once. A group of names sent to one target merges them and needs `accept: [map-merge]`; members keyed differently also need `accept: [key-union]`. | when it only renames |
| `project_manifest` | Keeps a part of the manifest: named vertex types and edges, or the neighborhood of some types. See [Keeping part of a manifest](#keeping-part-of-a-manifest). | no |

`merge_manifests` is the one op that takes two manifests. It is applied with
`merge_manifests` or `graflo merge`, not with `apply_evolution`; see
[Merging manifests](merging_manifests.md).

## Applying ops

In Python, `apply_evolution` applies a change set and returns a new manifest;
the input is not changed:

```python
from suthing import FileHandle

from graflo import GraphManifest
from graflo.architecture.evolution import apply_evolution, manifest_hash, ops_from_yaml

manifest = GraphManifest.from_config(FileHandle.load("maintenance.yaml"))
ops = ops_from_yaml("changes.yaml")

changed = apply_evolution(manifest, ops)
print(manifest_hash(manifest)[:12], "->", manifest_hash(changed)[:12])
```

`apply_evolution` validates the result as loading a manifest does, and bumps the
minor part of `schema.metadata.version`. Pass `bump_version=False` to keep the
version, or `finish_init=False` to skip the closing `finish_init` (the ingestion
checks and runtime build); the result is in normal form either way, so both
hash alike.

Ops are also Python classes, which is convenient when a program builds them:

```python
from graflo.architecture.evolution import AddVertexPropertiesOp, RenameVerticesOp

ops = [
    RenameVerticesOp(renames={"Asset": "Machine"}),
    AddVertexPropertiesOp(
        additions={"Machine": [{"name": "commissioned_on", "type": "DATETIME"}]}
    ),
]
```

`ops_to_yaml_str(ops)` writes a change set as YAML, and `ops_from_yaml` reads a
file path or a YAML string back.

### What does a refused op raise?

An op that cannot apply raises `OpRefusal`, a `ValueError`, and leaves the
input manifest as it was. Besides its message it carries two fields a program
can act on without reading the prose:

- `check`: a stable kind id, such as `unknown-vertex`, `name-collision` or
  `identity-property`. Ids are never renamed or reused. A result that fails
  validation after the op ran is `invalid-result`.
- `subjects`: the names the refusal is about. A vertex type, relation or
  resource is its name (`Machine`), a property is `Machine.serial_number`, and
  an edge is its key as a JSON array, `["Machine","Line","feeds"]`.

```python
from graflo.architecture.refusal import OpRefusal

try:
    changed = apply_evolution(manifest, ops)
except OpRefusal as refusal:
    print(refusal.check, refusal.subjects)
```

Every kind and its meaning is listed in
[`graflo.architecture.refusal`](../../reference/architecture/refusal.md).

`manifest_hash` is the manifest's content hash. It covers the schema, the
ingestion model and the bindings but not the name or version, so two manifests
that describe the same graph hash equal.

Many ops rewrite resources as well as the schema. Applied to a manifest without
an `ingestion_model`, they change only the schema, and the resources you keep
elsewhere would still use the old names. `ops_reaching_ingestion(ops)` lists
the ops in a change set for which that matters.

From the shell, there is no command that applies a hand-written change set.
These commands produce or replay one:

| Command | What it does with ops |
|---|---|
| `graflo commit --from-manifest A --to-manifest B` | derives the ops from A to B and records them; see [Deriving ops from two manifests](#deriving-ops-from-two-manifests) |
| `graflo checkout --base A` | replays recorded ops to rebuild a manifest |
| `graflo inverses realize\|repair\|switch\|withdraw ... --emit-ops FILE -o OUT` | plans ops for inverse relations, writes them, and applies them |
| `graflo vocabulary apply MANIFEST VOCABULARY --emit-ops FILE -o OUT` | plans the ops that bring a manifest into a vocabulary; see [A whole vocabulary in one plan](#a-whole-vocabulary-in-one-plan) |
| `graflo lift --spec FILE --emit-ops FILE -o OUT` | plans the ops that add the state and provenance types; see [Aspects](aspects.md) |

## Undoing ops

`invert_ops` computes the ops that undo a change set, from the manifest as it
was before the change:

```python
from graflo.architecture.evolution import invert_ops

inverses, blockers = invert_ops(ops, manifest=manifest)
if not blockers:
    restored = apply_evolution(changed, inverses)
```

An inverse is exact or absent: GraFlo applies each candidate inverse and keeps
it only when it restores the earlier manifest's content hash. When `blockers` is
not empty, some op could not be undone, and the inverses do not restore the
manifest. Rebuild it from the earlier version instead, with
[`checkout`](versioning.md#commits).

These ops never have an inverse, because the information needed to go back is
gone once they run:

| Op | Why it cannot be undone |
|---|---|
| `merge_vertices`, `merge_edges`, `canonicalize` that merges | which source each property and key came from is lost |
| `change_property_types` | the previous type is overwritten |
| `sanitize` | the storage names it replaces are not recorded |
| `project_manifest` | it drops everything outside the part kept |
| `add_resource_transforms`, `ensure_extracted_properties` | no op removes the steps or fields they add |
| `merge_manifests` | it has two inputs, so there is no single earlier manifest |

Others can be undone only from some manifests, as the tables above say: a
`remove_vertices` that also removed edges, or a `replace_identity` that demoted
the old key, has no inverse. To keep a change undoable, split it: remove the
edges first, then the vertex type.

## Deriving ops from two manifests

When you have two versions of a manifest, such as a file edited by hand,
`diff_manifests` derives the ops that turn one into the other.
`diff_manifests_verified` also applies them and checks that the result has the
target's content hash:

```python
from graflo.architecture.evolution import RenameHints, diff_manifests_verified

ops, warnings = diff_manifests_verified(
    before, after, hints=RenameHints(vertices={"Asset": "Machine"})
)
```

The differ does not guess renames. A type `Asset` that disappears while a type
`Machine` appears could be a rename or a removal plus an addition, and guessing
wrong turns a change that keeps data into one that drops it. Without the hint
above, the diff removes `Asset` and adds `Machine`. `RenameHints` takes
`vertices`, `relations`, `resources`, `vertex_properties` and `edge_properties`.

`warnings` lists what the ops could not express, such as a removed ingestion
block; when that happens, replaying the ops does not reproduce the target, and
the last warning says so. A property change shared by every edge of a relation
is written for the relation, one that differs between sibling edges per edge. A change set with
warnings is incomplete, and `graflo commit` refuses to record it. An edited
pipeline is written as `replace_resources`, unless the only edit is transform
steps appended at the end (`add_resource_transforms`) or the trimming that a
removal already does.

The ops come in phases, and each phase is derived from the manifest that the
phases before it produce, so every op meets the state it runs on:

1. renames, then `set_maintained` when the target is plain and the base is not;
2. withdrawals and removals: resources, inverse declarations and flags, edge
   parents and lookup keys the target drops, then edges;
3. changes and additions: vertex types, edge properties, edges, vertex
   properties and keys, property removals, groundings, inverse declarations;
4. resources: appended transforms, added and replaced resources; an edit to
   the `aggregate` block alone is left to phase 6;
5. vertex type removals;
6. aggregate declarations: `set_type_marks`, `set_resource_aggregates` and
   `set_container_writers` for what the ops above left different, then one
   `set_maintained` stating every declaration when a minted type's member mark
   still differs; or one `set_maintained` when the target is maintained and the
   base is not;
7. indexes (or the whole database profile) and the bindings, as the cascades
   above left them.

Edges are removed before edges are added, and edge property changes come before
new edges, so a change made for a relation does not reach an edge the diff
adds.

## Comparing two versions side by side

`compare_schemas` lines up the schemas of two versions as rows (one per vertex
type, edge and field), with each side's values. Given the common ancestor and
each side's renames from it, a renamed element stays on one row, and every
row says which side changed it:

```python
from graflo.architecture.evolution import RenameHints, compare_schemas

comparison = compare_schemas(
    left,
    right,
    base=base,
    left_hints=RenameHints.from_ops(left_ops, base=base),
    right_hints=RenameHints.from_ops(right_ops, base=base),
)
for row in comparison.vertices:
    print(row.id, row.status, row.changed_on, [f.id for f in row.properties])
```

A row's `status` reads left to right: `added` (right only), `removed` (left
only), `renamed`, `changed` (its `aspects` say what) or `unchanged`. Without a
`base`, rows pair by name, and a rename shows as one removed and one added row
unless `hints` (left to right) name it. Each row carries the merge slots it
covers, so `comparison.locate(conflict.slot)` finds the row a
`merge_three_way` conflict is about. Only the schema is compared.

## Inverse relations in detail

A relation can often be read from both ends: `WorkOrder targets Machine` and
`Machine has_work_order WorkOrder`. Declaring the pair gives the reverse
reading a name and stores nothing; reads of `has_work_order` follow `targets`
edges backwards, which most databases do at no extra cost. Storing the reverse
reading is a separate choice, made per pair, in one of two ways:

- **materialized**: the reverse edges are declared edges, written from the same
  records by edge steps that set `emit_inverse: true`. Works on every database.
- **native**: TigerGraph maintains the reverse edge type itself
  (`db_profile.native_inverses`).

[Core components](../architecture/core_components.md#directed-undirected-and-bidirectional-edges)
shows how each is declared in YAML. This section covers changing them.

### Planning the change

Five planners look at a manifest and return the ops for a change, together with
the pairs they skipped and why. They apply nothing, so the op list is what you
review:

```python
from graflo.architecture.evolution import apply_evolution, plan_realize_inverses

plan = plan_realize_inverses(manifest, strategy="materialized")
plan.ops  # [AddInverseEdgesOp(op='add_inverse_edges', relations=['targets'])]
plan.skipped  # pairs left alone, each with a code and a reason
manifest = apply_evolution(manifest, plan.ops)
```

| Planner | Emits | Use it to |
|---|---|---|
| `plan_realize_inverses(manifest, strategy=...)` | `set_native_inverses` or `add_inverse_edges` | store declared pairs: `native`, `materialized`, or `auto`, which chooses from what a reverse read costs on the target database and often stores nothing |
| `plan_repair_inverses(manifest)` | whatever fills each gap the audit reports | make every resource feed a stored inverse; conflicts are left to you |
| `plan_switch_realization(manifest, relations, to=...)` | a withdrawal, then a realization | move pairs from native to materialized or back |
| `plan_withdraw_realization(manifest, relations)` | `set_native_inverses` off, `remove_edges`, or a fold | stop storing the reverse edges and keep the declaration; an inverse a resource writes with a step of its own is folded into the named relation (reversed with `retarget_edges`, then `merge_edges`), so its rows are kept |
| `plan_declare_symmetric(manifest, relations)` | `set_edge_directed`, then `declare_edge_inverses` | declare relations that read the same both ways, such as `adjacent_to` |

Each plan is tried on a copy of the manifest before it is returned, so an op the
manifest would refuse is reported as skipped rather than handed to you.
Planners emit the basic ops rather than one combined op so that a recorded
change replays without the planner and each step can be undone on its own.

From the shell, `graflo inverses` runs the same planners:

```bash
graflo inverses audit machines.yaml
graflo inverses realize machines.yaml --strategy materialized \
    -o machines_both.yaml --emit-ops realize.ops.yaml
graflo inverses repair merged.yaml -o fixed.yaml --emit-ops fix.ops.yaml
graflo inverses switch machines.yaml --to native -r targets -o out.yaml
graflo inverses withdraw machines.yaml -r targets -o out.yaml
```

Without `-o` a command prints the plan only; `--dry-run` writes nothing.

### Auditing what you have

`audit_inverses` reports, for each declared pair, how it is stored and how each
resource that writes the forward relation feeds the reverse one:

```python
from graflo.architecture.profile import audit_inverses

for line in audit_inverses(manifest).to_lines():
    print(line)
```

```text
has_work_order <-> targets: materialized (2/2 mirrored)
    fed in work_orders: emit_inverse
```

A pair is `declared` when nothing stores it, `native` or `materialized` when
something does, and `partial` or `conflicting` when something is wrong. Findings
come in three severities:

| Severity | Meaning | Examples |
|---|---|---|
| `repairable` | One place states something another omits. Filling it in cannot change the meaning. | a resource writes the forward relation but not its stored inverse (`unfed-inverse`); the reverse edge exists for some pairs of types only; one direction declares a property the other lacks |
| `conflict` | Two places disagree, and only you know which is right. | a pair whose two relations run the same way; the two directions declare different keys or property types; a step writes an inverse no edge declares |
| `note` | Nothing is wrong. | a pair that is only declared, on a database that cannot read an edge from its target |

`plan_repair_inverses` fills in `repairable` findings and never touches a
`conflict`: where one place is silent the manifest has one answer, and where two
places disagree it has two. The same audit runs as the `inverses`
[conformance profile](world_model_profile.md) (`graflo check --profile
inverses`), where conflicts fail and omissions warn. `graflo inverses audit`
exits `1` when it finds a conflict.

### Findings you have reviewed

Every finding has a stable id, `<kind>:<digest>`, printed by the audit and
by `apply_evolution` when an op raises it. The digest covers the relations,
edges and steps the finding is about, not its wording, so the id stays the
same from run to run and changes when its subject is renamed.

Pass the ids you have settled as `reviewed`, and those findings are no longer
reported:

```python
from graflo.architecture.evolution import apply_evolution, inverse_advisory_delta

changed = apply_evolution(manifest, ops, reviewed=settled_ids)
delta = inverse_advisory_delta(manifest, changed, reviewed=settled_ids)
# delta.new, delta.reviewed, delta.resolved
```

```bash
graflo inverses audit machines.yaml --reviewed reviewed.txt   # one id per line
```

Only judgments may be reviewed: the kinds whose remedy is `review` in
[Refusal kinds](refusal_kinds.md#inverse-findings). Any other kind means the
schema or the data it stores disagrees with itself, and a reviewed list that
names one is refused (`unsuppressible-finding`; exit `2` from the CLI). An id
recorded before the kinds were spelled with hyphens (`same_side_pair:…`) is
refused too: its digest covers the kind, so review the finding again under the
id the audit prints now.

### A whole vocabulary in one plan

A canonical map can carry relation semantics beside its names, in the
canonical names:

```yaml
relations: {works_at: employed_by}
inverses: {employed_by: employs}   # the key is the side that stays stored
symmetric: [knows]
```

`plan_relation_vocabulary` returns the ops that bring a manifest into it, in the
order the rules require: entries that match nothing are refused (or dropped with
`trim`), names are relabeled, then pairs and symmetric relations are declared.
With `realize`, it also stores each pair (`auto`, `native`, `materialized`) or
withdraws a stored one (`declared`); an inverse a source writes with a step of
its own is then folded into the stored side, reversed, so its rows are kept.

```python
from graflo.architecture.evolution import apply_evolution, plan_relation_vocabulary

plan = plan_relation_vocabulary(manifest, vocabulary, trim=True, realize="materialized")
print("\n".join(plan.to_lines()))
aligned = apply_evolution(manifest, plan.ops)
```

```bash
graflo vocabulary apply manifest.yaml vocabulary.yaml --trim \
    --realize materialized --emit-ops vocabulary.ops.yaml -o aligned.yaml
```

The plan never overwrites a declaration the manifest already has. A
disagreement is refused; a `semantics-conflict` entry in `accept` (`--override` on
the CLI) forces it for the relations it names, where forcing has one meaning: the manifest's other inverse
is retracted, or a relation declared symmetric gets undirected edges. A pair on
a relation the manifest stores undirected cannot be forced. Planning against a
manifest already in the vocabulary plans no op.

### Rules the schema enforces

A manifest that breaks one of these rules is refused when it is loaded:

| Rule | Refused when |
|---|---|
| One inverse per relation | a relation would get two inverses, such as `a-b` and `b-c`, or it is both paired and symmetric |
| No self-pair | a pair names one relation twice; declare it `symmetric` instead |
| No dangling declaration | a pair or symmetric name names no edge |
| One direction per relation | edges of one relation disagree on `directed` |
| Pairs are directed | a paired relation is on an undirected edge |
| Symmetric is undirected | a symmetric relation is on a directed edge |
| Native needs a pair | a relation in `native_inverses` has no declared pair, or is symmetric |
| One way to store a pair | a relation is native and declared edges also carry its inverse, or both sides of a pair are native |
| One edge type | `relation_name` overrides store a native relation under several names |
| TigerGraph only | `native_inverses` is set for another database |
| One type namespace | an inverse name equals a vertex type name (TigerGraph type names are global) |
| A flag that can write | a step that names one edge sets `emit_inverse`, but its relation has no stored inverse |

Ops are refused by the same rules, which is why making a relation symmetric
takes two ops in a fixed order (`set_edge_directed`, then
`declare_edge_inverses`).

Stored reverse edges are ordinary edges once they exist: a later op on the
forward edge does not reach them. That is the drift the audit reports.

## Keeping part of a manifest

`project_manifest` keeps a part of a manifest and removes everything else,
including the pipeline steps, profile entries and bindings that referred to it:

```python
from graflo.architecture.evolution import ProjectManifestOp, apply_evolution

around_machines = apply_evolution(
    manifest, [ProjectManifestOp(keep_vertices=["Machine"], depth=1)]
)
```

With `keep_vertices` alone, the listed types are kept together with the edges
among them, and a listed type left with no edge is dropped. `keep_edges` lists
exact `(source, target, relation)` edges to keep. `keep_resources` narrows the
resources too, and connectors left serving no resource are removed with their
`connector_connection` entries. A connector that fixes a router's field, by
`values` or `row_annotations`, loses the requests whose records went only to
removed types.

A resource whose pipeline names both kept and removed types is trimmed to the
kept part and keeps reading its source; the projection logs a warning naming
each one. `partial_resources: drop` removes those resources instead, keeping
only the resources the projection leaves whole. A link resource whose edges
were all removed goes without a warning when it can (see [Link resources](#link-resources)).

A transform whose output no kept step reads is dropped, with a `descend` left
holding only such transforms. A transform's output is read at its own pipeline
level, by a later transform, a vertex step or a router, and by edges as weights.
Vertices of kept types are still written, with or without an edge.

### Link resources

`remove_edges`, `remove_vertices` and `project_manifest` apply one rule to a
resource, and to each request of a connector bound to it, that wrote an edge:
once every edge it wrote is removed, it is dropped when each class it still
writes is also written by an *entity resource*, a resource with no edge step.
The class was there only as an endpoint. A class it writes with
`lookup_only: true` needs no such resource. A resource that also writes edges
does not count as one, since its rows hold only the instances its edges touch;
without an entity resource the link resource is kept, trimmed.

A request counts the relation it picks: an edge step's `relation_field`, read
through `relation_map`, from the value a connector fixes for it. So an
enumerated connector loses the values whose relation was removed:

```yaml
connectors:
-   name: links_api
    path: /links/{rel}
    values: {rel: [knows, mentors]}   # remove_edges relations: [mentors] -> [knows]
    resource_name: person_links
```

`depth` turns `keep_vertices` into starting points and keeps every type within
that many edges of one of them, with every edge among the kept types:

| Setting | Effect |
|---|---|
| `depth: 0` (default) | `keep_vertices` is the literal list. |
| `depth` with `keep_edges` | the walk follows only the listed edges |
| `direction` | `any` (default), `out` or `in`; an undirected edge is followed both ways |
| `keep_inverse_edges: true` | with `keep_edges`, also keeps the stored reverse of each kept edge |

## Further reading

- Bonifati, Furniss, Green, Harmer, Oshurko, Voigt: *Schema Validation and
  Evolution for Graph Databases*, ER 2019. Property-graph schema evolution as
  graph rewriting; the closest earlier set of operations for property-graph
  schemas.
- Hausler, Klettke, Störl: *A language for graph database evolution and its
  implementation in Neo4j*, ER Forum 2023. An evolution language bound to one
  database; the ops on this page are independent of the database.
- Bonifati: *Versatile Property Graph Transformations*, PVLDB 18(12), 2025.
  Declarative graph-to-graph transformations; a comparison point for
  `project_manifest`.
- Bernstein: *Applying Model Management to Classical Meta Data Problems*, CIDR
  2003. The generic operators Match, Compose, Diff, Merge and ModelGen, of which
  `diff_manifests` and `merge_manifests` are instances for manifests.

## What to read next

- [Evolving a manifest](../../guides/evolving_a_manifest.md): a change set
  written, applied, undone and recorded, step by step.
- [Merging manifests](merging_manifests.md): combining two manifests into one.
- [Version control](versioning.md): recording change sets as commits.
