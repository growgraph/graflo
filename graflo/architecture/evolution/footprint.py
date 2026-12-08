"""What each manifest op writes and what it reads: its footprint.

A **slot** is an addressable location in a manifest, such as
``("vertex", "person", "field", "age")``. Slots form a tree: a vertex's slot
contains its fields', identity's and grounding's, and a relation's slot
contains its edges'. The whole-manifest slot :data:`WHOLE_MANIFEST` is the root
and contains every other slot.

An op has two footprints:

* its **writes** (:func:`op_slots`): every slot it changes, including, given
  the base, what its cascade rewrites in the ingestion and bindings blocks;
* its **reads** (:func:`op_reads`): what it needs to be there and does not
  itself change -- the endpoint vertices of an edge it adds, the fields it
  keys on, the edges of the relation it addresses by name.

Two ops whose writes meet (one slot covers the other, :func:`covers`) collide.
A read is disturbed by a write **at or above** it, never beneath it
(:func:`depends_on`): an edge onto ``company`` depends on ``company`` existing
under that name, not on which fields it carries. The one exception is a
relation's edge set, ``("relation", r, MEMBERS)``, which is only read, never
written, and is also disturbed by a write of an edge directly under the
relation: an op addressed to every edge of a relation reaches whatever edges it
has when it runs.

Each op registers both with its laws (:mod:`.laws`), so both are total over
the ``ManifestOp`` union -- an op that reads nothing beyond what it writes says
so with an explicit entry -- and an object that is no op is a ``TypeError``, not
a guess. :data:`WRITES` and :data:`READS` are the two tables, keyed on the op
model, derived from the laws.
"""

from __future__ import annotations

import functools
from collections.abc import Callable, Sequence
from typing import Any

from graflo.architecture.contract.ingestion.steps import ActorConfig
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema.naming import canonical_key

from . import ops
from .ops import ManifestOp

#: An addressable location in a manifest. Tuples so they sort and hash.
Slot = tuple[str, ...]

#: The last element of a relation's edge-set slot, ``("relation", r, "edges")``.
#: Only read, never written: see :func:`_relation_members`.
MEMBERS = "edges"

#: The last element of a vertex's field-name set, ``("vertex", v, "field-names")``.
#: Only read, never written: a pipeline naming the vertex reads it, since a field
#: renamed or removed rewrites every step that fills the vertex. Like
#: :data:`MEMBERS`, it is disturbed by a write of a field directly under the vertex.
FIELD_NAMES = "field-names"

#: The slot of an op that may change anything: it contains every other slot.
WHOLE_MANIFEST: Slot = ("manifest",)

#: ``{relation name: the base relations it stands for}``, from one side's renames.
RelationAliases = dict[str, set[str]]

ReadFn = Callable[[Any, GraphManifest | None, RelationAliases | None], set[Slot]]


def __getattr__(name: str) -> Any:
    """``WRITES`` and ``READS``: each op model's footprints, from its laws."""
    if name in ("WRITES", "READS"):
        from .laws import op_laws

        role = "writes" if name == "WRITES" else "reads"
        return {model: getattr(laws, role) for model, laws in op_laws().items()}
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


# ── slots ───────────────────────────────────────────────────────────────────


def vertex_slot(name: str) -> Slot:
    """A vertex's slot, keyed on its *canonical* name.

    Keying on ``canonical_key`` rather than the raw string matters because
    without it, one side's ``order_line`` and the
    other's ``OrderLine`` occupy different slots, merge cleanly, and produce a
    schema holding both as unrelated types with the data split between them and
    nothing raising. Detecting that is exactly what a conflict is for.
    """
    return ("vertex", "/".join(canonical_key(name)) or name.lower())


def edge_slot(source: str, target: str, relation: str | None) -> Slot:
    """An edge's slot, nested under its relation's.

    Ops address edges two ways -- by relation name (``remove_edges``,
    ``rename_relations``, ``merge_edges``) and by triple (``set_edge_directed``,
    ``retarget_edges``, ...). Containment is what makes the two families see
    each other: removing a relation covers every edge on it, so flipping one of
    those edges on the other side is a conflict rather than a clean merge that
    applies the flip to an edge the removal already deleted. An edge with no
    relation is unreachable by any relation-addressed op and keeps its own root.
    """
    endpoints = (
        "/".join(canonical_key(source)) or source.lower(),
        "/".join(canonical_key(target)) or target.lower(),
    )
    if relation is None:
        return ("edge", *endpoints)
    return (*relation_slot(relation), "edge", *endpoints)


def edge_field_slot(source: str, target: str, relation: str | None) -> Slot:
    """Where a per-edge property change lands: its relation's property slot.

    The same slot as the relation-wide form, so a change to one edge of a
    relation and a change to the whole relation see each other. An edge with
    no relation has properties under its own root.
    """
    if relation is None:
        return (*edge_slot(source, target, None), "field")
    return (*relation_slot(relation), "field")


def field_slot(vertex: str, field: str) -> Slot:
    """A vertex property's slot, under its vertex's, keyed on canonical names."""
    return (*vertex_slot(vertex), "field", "/".join(canonical_key(field)) or field)


def relation_slot(relation: str) -> Slot:
    """A relation's slot, canonicalized like every other name."""
    return ("relation", "/".join(canonical_key(relation)) or relation.lower())


def resource_slot(name: str) -> Slot:
    """A resource's slot."""
    # A resource's pipeline is an ordered program: one slot for the whole
    # resource, never one per step.
    return ("resource", name)


def resource_name_slot(name: str) -> Slot:
    """That a resource of this name exists, apart from what it holds.

    A root of its own, not under :func:`resource_slot`: an edit of a resource's
    pipeline keeps its name, so it leaves this slot alone. Adding, removing or
    renaming the resource writes it, and so may a cascade that empties it.
    """
    return ("resource-name", name)


def describe_slot(slot: Slot) -> str:
    """A slot as a human reads it: ``vertex/person/field/age``."""
    return "/".join(slot)


def covers(outer: Slot, inner: Slot) -> bool:
    """Whether *outer* is *inner* or an ancestor of it.

    Slots form a tree -- ``("vertex", "person")`` contains
    ``("vertex", "person", "field", "age")`` and
    ``("vertex", "person", "identity")`` -- and containment is what makes a
    rename collide with an edit to the renamed thing. Comparing slots for
    *equality* alone would let one side rename ``person`` while the other adds
    a field to ``person``, merge both cleanly, and produce a change set whose
    second half addresses a vertex the first half removed.

    The whole-manifest slot is the root of the tree: it contains every slot.
    """
    if outer == WHOLE_MANIFEST:
        return True
    return len(outer) <= len(inner) and inner[: len(outer)] == outer


def depends_on(read: Slot, written: Slot) -> bool:
    """A read is disturbed by a write at or above it, not by one beneath it.

    Three exceptions. A relation's edge set (:func:`_relation_members`) is also
    disturbed by a write of an edge directly under the relation -- an edge
    added, retargeted or re-keyed there -- but not by a write beneath an edge.
    A vertex's field-name set (:data:`FIELD_NAMES`) is likewise disturbed by a
    write of a field directly under the vertex. A whole name space
    (:data:`NAMESPACES`) is disturbed by any write in it.
    """
    if covers(written, read):
        return True
    if read in NAMESPACES:
        return covers(read, written)
    if len(read) != 3 or written[:2] != read[:2]:
        return False
    if read[2] == MEMBERS:
        return len(written) == 5 and written[2] == "edge"
    if read[2] == FIELD_NAMES:
        return len(written) == 4 and written[2] == "field"
    return False


# ── writes ──────────────────────────────────────────────────────────────────


def _laws(op: Any) -> Any:
    """The laws of *op*; ``TypeError`` naming it when it is no op."""
    from .laws import find_laws

    laws = find_laws(op)
    if laws is None:
        raise TypeError(f"no footprint for op {type(op).__name__}")
    return laws


def op_slots(op: ManifestOp, base: GraphManifest | None = None) -> set[Slot]:
    """Every addressable location *op* writes.

    With *base*, the manifest the op applies to, the footprint also holds what
    the op's cascade rewrites there: the resources whose pipeline names a type,
    relation or property it removes, renames or merges, and the bindings wiring
    them. Without it, only what the op names.

    Dispatch is on the op *class*, through its laws (:mod:`.laws`), not on its
    ``op`` string literal. Two reasons: each footprint is typed against its op
    model, so a field read against the wrong model is caught at check time
    rather than at merge time; and a literal renamed in the ``ops`` package
    cannot silently fall through to a catch-all.

    There is no catch-all. The laws are total over the op vocabulary, checked
    when they are imported; an object that is no op raises rather than being
    given a footprint by guess.

    Raises:
        TypeError: *op* is not an op of the vocabulary.
    """
    return _laws(op).writes(op, base)


def wired_resources(bindings: Any) -> set[str]:
    """The resources *bindings* wire, by a connector's ``resource_name`` or a row."""
    names = {c.resource_name for c in bindings.connectors if c.resource_name}
    names |= {
        row.get("resource") if isinstance(row, dict) else row.resource
        for row in bindings.resource_connector
    }
    return {name for name in names if name}


def _reads_profile(fn: ReadFn) -> ReadFn:
    """Extend the read footprint of an op writing a part of the database profile.

    The part lives under its element's slot, but a whole-profile write
    (``set_db_profile``, ``sanitize``) replaces it in one order only.
    """

    @functools.wraps(fn)
    def with_profile(
        op: Any, base: GraphManifest | None, aliases: RelationAliases | None
    ) -> set[Slot]:
        return fn(op, base, aliases) | {PROFILE}

    return with_profile


# ── writes: edges, addressed by endpoints ───────────────────────────────────


def _edge_triple_writes(
    op: ops.AddEdgesOp
    | ops.ReplaceEdgeIdentitiesOp
    | ops.AddEdgeIndexesOp
    | ops.RemoveEdgeIndexesOp,
    base: GraphManifest | None,
) -> set[Slot]:
    # `Edge.edge_id` is a property and the entry models' is a method, so
    # read the triple itself, which every edge-ish model carries.
    return {edge_slot(entry.source, entry.target, entry.relation) for entry in op.edges}


# Block-level setters. One slot for the whole block, because that is what
# the op replaces -- two independent bindings edits therefore conflict,
# which is the price of the block having any op at all.


#: The database profile apart from the parts kept under their elements.
PROFILE: Slot = ("db_profile",)


#: Under an edge's slot, its physical spec in the database profile.
SPEC = "spec"


# ── writes: grounding ───────────────────────────────────────────────────────
#
# A narrower slot than the element itself: grounding a type and renaming a
# property of it are independent edits, and merging them is the ordinary
# case rather than a conflict.


# ── writes: ingestion ───────────────────────────────────────────────────────


#: The ingestion block apart from its resources: the transform registry.
INGESTION: Slot = ("ingestion",)


# ── writes: whole-manifest ops ──────────────────────────────────────────────


def _whole_manifest_writes(
    op: ops.ProjectManifestOp | ops.MergeManifestsOp,
    base: GraphManifest | None,
) -> set[Slot]:
    # These rewrite everything, so they conflict with any other change.
    # There is no way to merge "keep only these vertices" with an
    # unrelated edit and be sure of the result.
    return {WHOLE_MANIFEST}


# ── what an op depends on ───────────────────────────────────────────────────


def relation_aliases(side_ops: list[ManifestOp]) -> RelationAliases:
    """The base relations each name a side's renames and merges introduce stands for.

    An op after a rename addresses the new name, which the base does not know;
    its endpoints are those of the relation it was renamed from.
    """
    aliases: RelationAliases = {}

    def carry(old: str, new: str) -> None:
        aliases.setdefault(new, set()).update(aliases.get(old, {old}))

    for op in side_ops:
        if isinstance(op, ops.RenameRelationsOp):
            for old, new in op.renames.items():
                carry(old, new)
        elif isinstance(op, ops.CanonicalizeOp):
            for old, new in op.relations.items():
                carry(old, new)
        elif isinstance(op, ops.MergeEdgesOp):
            for source in op.sources:
                carry(source, op.into)
    return aliases


def _relation_members(
    relation: str, aliases: RelationAliases | None = None
) -> set[Slot]:
    """The edge set of *relation*, or the relations it stands for.

    An op addressed to every edge of a relation reaches whatever edges the
    relation has when it runs, so it depends on that set: an edge the other
    side adds to the relation would be reached in one order and not the other.
    :func:`depends_on` lets any write of an edge directly under the relation
    disturb this read.
    """
    return {
        (*relation_slot(name), MEMBERS)
        for name in {relation, *(aliases or {}).get(relation, ())}
    }


# A hierarchy edit is valid or not by what the hierarchy entails, which runs
# through every link of a chain, not just the one named. So it reads the
# ``subclass_of`` (and ``subproperty_of``) slot of each element on the chain
# in *base*: a write there on the other side -- a link cut, a cycle closed --
# is a conflict, not a merged result that no longer validates.


def _pipeline_reads(resource: Any, base: GraphManifest | None = None) -> set[Slot]:
    """Everything in the schema a resource's pipeline depends on.

    A schema op's cascade rewrites the resource exactly when it writes at or
    above one of these (:func:`depends_on`), so the list is the contract
    between the two:

    * each vertex it names, and what that vertex's fields are called
      (:data:`FIELD_NAMES`); a router that may reach any class reads the
      vertex name space;
    * each relation an edge step names (fixed, fallback or mapped), the edge it
      writes on it, and the relation's properties when the step declares some;
      with *base*, a step mirroring into the declared inverse (``emit_inverse``)
      also reads the inverse edge, whose removal clears the flag;
    * the identity an edge step matches each endpoint on, and the lookup keys a
      selector names;
    * each mapped field, a vertex property a step fills from a named column.
    """
    from graflo.architecture.contract.ingestion.resource import iter_steps
    from graflo.architecture.contract.ingestion.steps.ref import iter_edge_steps

    schema = base.graph_schema if base is not None else None
    edge_config = schema.core_schema.edge_config if schema is not None else None
    pipeline = list(resource.pipeline)
    named = set(resource.collect_vertex_names())
    reads: set[Slot] = set()
    for step in iter_steps(pipeline):
        step_named, step_reads = _step_reads(step)
        named |= step_named
        reads |= step_reads
    for view in iter_edge_steps(pipeline):
        reads |= _edge_intent_reads(view, edge_config)
    for name in named:
        reads |= {vertex_slot(name), (*vertex_slot(name), FIELD_NAMES)}
    for vertex, field in _mapped_fields(pipeline):
        reads.add(field_slot(vertex, field))
    return reads


def _step_reads(step: ActorConfig) -> tuple[set[str], set[Slot]]:
    """The classes one step names beyond its vertices, and its other reads."""
    from graflo.architecture.contract.ingestion.steps import (
        EdgeActorConfig,
        VertexActorConfig,
        VertexRouterActorConfig,
    )
    from graflo.architecture.contract.ingestion.steps.ref import relations_written

    named: set[str] = set()
    reads: set[Slot] = set()
    if isinstance(step, VertexActorConfig) and step.find is not None:
        reads.add((*vertex_slot(step.vertex), "secondary"))
    elif isinstance(step, VertexRouterActorConfig):
        named |= set(step.find or {})
        named |= set(step.lookup_only) if isinstance(step.lookup_only, list) else set()
        reads |= {(*vertex_slot(v), "secondary") for v in step.find or {}}
        if step.vertex_types is None and not step.type_map_only:
            # It reaches whatever class a record names, present or added later.
            reads.add(("vertex",))
    elif isinstance(step, EdgeActorConfig):
        relations = set(relations_written(step) or ())
        relations |= {step.relation} if step.relation is not None else set()
        relations |= set((step.relation_map or {}).values())
        for link in step.links or []:
            relations |= set(relations_written(link) or ())
        reads |= {relation_slot(r) for r in relations}
        if step.properties:
            reads |= {(*relation_slot(r), "field") for r in relations}
    return named, reads


def _edge_intent_reads(view: Any, edge_config: Any) -> set[Slot]:
    """What one edge intent (a step, or a link of one) matches and writes on."""
    reads: set[Slot] = set()
    payload = view.payload
    written = view.relations_written()
    if written is None:
        # It writes whatever relation a record names, present or added later.
        reads.add(("relation",))
    for endpoint, selector in (
        (view.source, payload.source_match),
        (view.target, payload.target_match),
    ):
        classes = set(selector) if isinstance(selector, dict) else set()
        if endpoint is not None:
            reads.add((*vertex_slot(endpoint), "identity"))
            if selector is not None and not isinstance(selector, dict):
                classes.add(endpoint)
        reads |= {
            (*vertex_slot(v), part)
            for v in classes
            for part in ("identity", "secondary")
        }
    if view.source is None or view.target is None:
        return reads
    for relation in written or set():
        reads.add(edge_slot(view.source, view.target, relation))
        inverse = edge_config.inverse_of(relation) if edge_config else None
        if view.emit_inverse and inverse is not None:
            reads.add(edge_slot(view.target, view.source, inverse))
    return reads


def _mapped_fields(pipeline: Sequence[ActorConfig]) -> set[tuple[str, str]]:
    """``(vertex, property)`` for every property a step maps from a named column."""
    from graflo.architecture.contract.ingestion.resource import iter_steps
    from graflo.architecture.contract.ingestion.steps import (
        VertexActorConfig,
        VertexRouterActorConfig,
    )

    found: set[tuple[str, str]] = set()
    for step in iter_steps(pipeline):
        if isinstance(step, VertexActorConfig) and step.from_doc is not None:
            found |= {(step.vertex, field) for field in step.from_doc}
        elif isinstance(step, VertexRouterActorConfig) and step.vertex_from_map:
            for vertex, mapping in step.vertex_from_map.items():
                found |= {(vertex, field) for field in mapping}
    return found


def op_reads(
    op: ManifestOp,
    base: GraphManifest | None = None,
    aliases: RelationAliases | None = None,
) -> set[Slot]:
    """What *op* needs to be there and does not itself change.

    :func:`op_slots` is what an op writes. That is not enough to tell whether
    two ops are independent: ``add_edges`` writes an edge and *reads* its
    endpoint vertices, so a ``remove_vertices`` on the other side -- which
    cascades over that vertex's edges -- shares no written slot with it and
    still cannot be merged with it. One order drops the new edge without a
    word; the other does not apply.

    A read conflicts with a write **at or above** it, never below: an edge onto
    ``company`` depends on ``company`` existing under that name, not on which
    fields it carries.

    Ops addressed by relation depend on whatever that relation connects, which
    the op does not say; that is read from *base*. A relation one side renamed
    is looked up under the name *base* knows, so its endpoints are not seen --
    the rename itself occupies both names and conflicts with the other side's
    edits to the relation. *aliases* (:func:`relation_aliases` of the op's own
    side) lets an op after a rename read the endpoints of the renamed relation.

    The relation-wide forms of the edge property ops and of
    ``change_field_types`` also read the relation's edge set
    (``relation/<r>/edges``): they reach every edge the relation has when they
    run, so an edge the other side adds to the relation is a conflict. Their
    per-edge entries name their edges and do not read it.

    Dispatch is on the op class, through its laws (:mod:`.laws`), which are
    total over the op vocabulary.

    Raises:
        TypeError: *op* is not an op of the vocabulary.
    """
    return _laws(op).reads(op, base, aliases)


def _reads_nothing(
    op: ManifestOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    """These ops read nothing beyond what they write.

    A property op lives under its vertex's slot, so the containment of written
    slots already ties it to that vertex.
    """
    return set()


# ── reads: edges, addressed by endpoints ────────────────────────────────────
#
# A local superclass or superproperty is a reference, as an edge's endpoint is.


def _edge_selector_reads(
    op: ops.SetEdgeDirectedOp | ops.SetEdgeSemanticsOp | ops.SetEdgeDescriptionsOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for selector in op.edges:
        reads |= {vertex_slot(selector.source), vertex_slot(selector.target)}
        if isinstance(op, ops.SetEdgeDirectedOp) and selector.relation is not None:
            # Every edge of a relation agrees on `directed`, so the op holds
            # only against the relation's edge set as it was read.
            reads |= _relation_members(selector.relation, aliases)
    return reads


# ── reads: edges, addressed by relation name ────────────────────────────────


@_reads_profile
def _profile_part_reads(
    op: ops.RemoveVertexIndexesOp | ops.RemoveSecondaryIdentitiesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    return set()


#: The name spaces of a schema: every vertex, relation and relation-less edge.
#: A read of one depends on every name beneath it (:func:`depends_on`).
NAMESPACES: tuple[Slot, ...] = (("vertex",), ("relation",), ("edge",))


# ── independence ────────────────────────────────────────────────────────────


def ops_independent(
    one: ManifestOp, other: ManifestOp, base: GraphManifest | None = None
) -> bool:
    """Whether *one* and *other* can be applied in either order to one effect.

    Neither writes where the other writes, and neither writes what the other
    reads, both footprints taken against *base*. Two ops reading the same thing
    are independent: two edges onto one vertex do not get in each other's way.
    """
    one_writes, other_writes = op_slots(one, base), op_slots(other, base)
    if any(covers(a, b) or covers(b, a) for a in one_writes for b in other_writes):
        return False
    return not any(
        depends_on(read, written)
        for reader, writes in ((one, other_writes), (other, one_writes))
        for read in op_reads(reader, base)
        for written in writes
    )


__all__ = [
    "FIELD_NAMES",
    "INGESTION",
    "MEMBERS",
    "NAMESPACES",
    "PROFILE",
    "READS",  # noqa: F822 - derived in __getattr__
    "SPEC",
    "WHOLE_MANIFEST",
    "WRITES",  # noqa: F822 - derived in __getattr__
    "RelationAliases",
    "Slot",
    "covers",
    "depends_on",
    "describe_slot",
    "edge_field_slot",
    "edge_slot",
    "field_slot",
    "op_reads",
    "op_slots",
    "ops_independent",
    "relation_aliases",
    "relation_slot",
    "resource_name_slot",
    "resource_slot",
    "vertex_slot",
]
