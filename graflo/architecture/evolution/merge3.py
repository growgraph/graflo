"""Three-way merge over manifest change sets, and tracked re-merges.

Merging two world models is not diffing them. Both sides descend from a common
ancestor, so the question is never "what is different" but "what did each side
*change*, and do those changes collide". That is the three-way shape: diff
base→left, diff base→right, and reconcile.

Slots
-----

Reconciliation happens per **slot** -- the addressable location an op touches,
such as ``("vertex", "person", "property", "age")``. Two sides that touch disjoint
slots, and do not change what the other depends on, merge automatically. Two sides that make the *same* change to one slot
merge to that change, once. Two sides that make different changes to one slot
are a :class:`MergeConflict`, reported rather than guessed at. What each op
writes and reads -- its footprint -- is defined in :mod:`.footprint`; this
module merges on it.

Three things make the slot the right unit:

* An **order-significant sequence is one slot**. A resource pipeline is an
  ordered program, and half-merging two edits to a program produces something
  neither author wrote. It conflicts as a unit or it merges as a unit.
* A **rename occupies both names**. Renaming ``person`` → ``customer`` on one
  side while the other side adds a field to ``person`` is a genuine collision,
  and it is invisible unless the rename is understood to touch the old slot too.
* Each side's ops are first **split one per slot** (:func:`split_by_slot`):
  the differ emits one op per kind for the whole manifest, and a decision on
  one slot must not carry another slot's edits. An op that cannot be split
  (a swap, a pipeline) is **atomic**, and so are pieces valid only together
  (the links of one class chain, which is acyclic as a whole): if any one of
  its slots is contested,
  the whole op is held back. Applying half an op is not a merge. An op held
  by several conflicts is applied only when every one of their decisions
  takes it.
* An op **reads** as well as writes. An edge added onto ``company`` writes the
  edge and depends on ``company``; the other side removing ``company`` writes a
  different slot and still cannot be merged with it (:func:`op_reads`). A read
  is disturbed by a write at or above it, never by one beneath: the edge does
  not care which fields ``company`` carries.
* An op addressed to **every edge of a relation** reads the relation's edge
  set, which any edge written directly under the relation disturbs: adding a
  property to every ``knows`` edge conflicts with the other side adding a
  ``knows`` edge, since the op would reach that edge in one order only.

A side whose change no operation expresses cannot be merged at all, because the
merge is assembled from each side's ops: :func:`merge_three_way` raises rather
than return a clean result that silently lacks it.

Three-way merge is not merge
----------------------------

Three-way merge (this module, commit kind ``merge3``) reconciles two descendants
of a **common ancestor**: names are expected to agree because both sides
inherited them, so disagreement is a conflict. Merge (``merge_manifests``, commit
kind ``merge``) joins **unrelated lineages** by declared equivalence: names are
expected to disagree, and the declaration is what reconciles them. Both produce
multi-parent commits; they are not the same operation and must not be conflated.

Determinism is a contract
-------------------------

The same inputs produce the same merged manifest, the same conflicts in the same
order, and -- through canonical hashing -- the same content hash. Auto-merged
ops are applied left-side-first in their diff order, then right-side. Nothing
here consults a set iteration order or a dict insertion order.
"""

from __future__ import annotations

import heapq
import itertools
import json
import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

import suthing
from pydantic import Field as PydanticField

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.schema.naming import canonical_key

from . import ops
from .autogenerate import RenameHints, diff_manifests_verified
from .codec import (
    RevisionOp,
    op_to_dict,
    ops_from_dicts,
    ops_to_dicts,
)
from .footprint import (
    WHOLE_MANIFEST,
    Slot,
    covers,
    depends_on,
    describe_slot,
    edge_slot,
    op_reads,
    op_slots,
    relation_aliases,
    relation_slot,
)
from .hashing import manifest_hash
from .ops import ManifestOp

if TYPE_CHECKING:
    from .equivalence import Side
    from .laws import Joined, SplitShape

logger = logging.getLogger(__name__)


class MergeError(RuntimeError):
    """A merge cannot proceed: unmergeable inputs, or an invalid resolution."""


# ── one op per slot ─────────────────────────────────────────────────────────


def _split_laws(op: Any) -> tuple[SplitShape | None, Joined | None]:
    """How *op* divides into one op per slot, and which pieces stay together.

    An op kind with no shape is never split: an inverse table, a whole block. A
    resource is one piece, its pipeline never split.
    """
    from .laws import find_laws

    laws = find_laws(op)
    return (None, None) if laws is None else (laws.split, laws.joined)


def _joined_payload(parts: list[dict[str, Any]]) -> dict[str, Any]:
    """The split fields of several pieces as one payload: maps merged, lists joined."""

    def join(first: Any, second: Any) -> Any:
        if isinstance(first, dict) and isinstance(second, dict):
            out = dict(first)
            for key, value in second.items():
                out[key] = join(out[key], value) if key in out else value
            return out
        if isinstance(first, list) and isinstance(second, list):
            return [*first, *second]
        return second

    out: dict[str, Any] = {}
    for part in parts:
        out = join(out, part)
    return out


def _rename_chains(op: ManifestOp) -> bool:
    """Whether a rename map renames onto a name it also renames away.

    ``{a: b, b: a}`` is a swap only as one op: split, each half collides with
    the name the other still holds.
    """
    if isinstance(op, (ops.RenameVerticesOp, ops.RenameRelationsOp)):
        maps = [op.renames]
    elif isinstance(op, ops.RenameResourcesOp):
        # Resource names are compared as written, not canonically.
        return bool(set(op.renames.values()) & set(op.renames))
    elif isinstance(op, ops.RenameVertexPropertiesOp):
        maps = list(op.renames.values())
    elif isinstance(op, ops.RenameEdgePropertiesOp):
        maps = [*op.renames.values(), *(entry.renames for entry in op.per_edge)]
    else:
        return False
    return any(
        {canonical_key(new) for new in renames.values()}
        & {canonical_key(old) for old in renames}
        for renames in maps
    )


def split_by_slot(op: ManifestOp, base: GraphManifest | None) -> list[ManifestOp]:
    """*op* as one op per slot it writes, in order; ``[op]`` when it cannot split.

    The differ emits one op per kind for the whole manifest, so a single
    ``add_vertex_properties`` carries every property any vertex gained. Split,
    a conflict holds only the part at its slot, and deciding it decides nothing
    else. Pieces the op's laws join on *base* (a hierarchy chain), and pieces
    whose footprints share a slot, stay one op; with no base, an op whose laws
    join pieces stays whole.
    """
    shape, joined = _split_laws(op)
    if shape is None or _rename_chains(op):
        return [op]
    from .codec import op_from_dict

    payload = op_to_dict(op)
    split_fields = {name for name, _how in shape}
    common = {key: value for key, value in payload.items() if key not in split_fields}

    pieces: list[dict[str, Any]] = []
    for name, how in shape:
        value = payload.get(name)
        if not value:
            continue
        if how == "items":
            pieces += [{name: [item]} for item in value]
        elif how == "keys":
            pieces += [{name: {key: inner}} for key, inner in value.items()]
        elif how == "relation":
            groups: dict[Slot | None, list[Any]] = {}
            for item in value:
                relation = item.get("relation")
                key = relation_slot(relation) if relation is not None else None
                groups.setdefault(key, []).append(item)
            pieces += [{name: items} for items in groups.values()]
        else:
            for key, inner in value.items():
                if isinstance(inner, dict):
                    pieces += [{name: {key: {k: v}}} for k, v in inner.items()]
                else:
                    pieces += [{name: {key: [entry]}} for entry in inner]
    if len(pieces) <= 1:
        return [op]
    split = [op_from_dict({**common, **piece}) for piece in pieces]
    together = (
        joined(split, base) if joined is not None else [[i] for i in range(len(split))]
    )
    together = _sharing_a_slot(together, split, base)
    if len(together) <= 1:
        return [op]
    if all(len(group) == 1 for group in together):
        return [split[group[0]] for group in together]
    return [
        op_from_dict({**common, **_joined_payload([pieces[i] for i in group])})
        for group in together
    ]


def _sharing_a_slot(
    groups: list[list[int]], split: list[ManifestOp], base: GraphManifest | None
) -> list[list[int]]:
    """*groups* with those whose pieces write one slot on *base* joined.

    A cascade can reach a slot shared by pieces that name different elements
    (the whole bindings block, for two wired resources); kept apart, deciding
    one piece's conflict would edit that slot behind the other's back.
    """
    if len(groups) <= 1:
        return groups
    footprints = [
        set().union(*(op_slots(split[i], base) for i in group)) for group in groups
    ]
    if any(WHOLE_MANIFEST in slots for slots in footprints):
        return [sorted(i for group in groups for i in group)]
    root = list(range(len(groups)))

    def find(g: int) -> int:
        while root[g] != g:
            root[g] = root[root[g]]
            g = root[g]
        return g

    # A slot covers another when it is the other or an ancestor: look each
    # slot's ancestors up among the slots written.
    writers: dict[Slot, list[int]] = {}
    for g, slots in enumerate(footprints):
        for slot in slots:
            writers.setdefault(slot, []).append(g)
    for g, slots in enumerate(footprints):
        for slot in slots:
            for depth in range(1, len(slot) + 1):
                for h in writers.get(slot[:depth], ()):
                    root[find(h)] = find(g)
    merged: dict[int, list[int]] = {}
    for g, group in enumerate(groups):
        merged.setdefault(find(g), []).extend(group)
    return [sorted(group) for group in merged.values()]


# ── merge base ──────────────────────────────────────────────────────────────


def find_merge_base(history: Any, left: str, right: str) -> str | None:
    """The best common ancestor of *left* and *right*, or ``None``.

    "Best" is the common ancestor furthest from the roots, ties broken on
    commit id so the choice is deterministic. Multiple genuinely-incomparable
    bases (a criss-cross history) are picked between with a warning rather than
    handled properly: recursive merge is a known upgrade path and is explicitly
    out of scope here, because real criss-cross histories do not arise until
    people are merging merges routinely.

    Args:
        history: A ``History`` (kept structural to avoid an import cycle).
        left: One commit id.
        right: The other commit id.

    Returns:
        The merge-base commit id, or ``None`` when the two share no ancestor --
        which means they are unrelated lineages, and the operation you want is
        a union (``merge_manifests``), not a three-way merge.
    """
    left_ancestors = history.ancestors(left, include_self=True)
    right_ancestors = history.ancestors(right, include_self=True)
    common = left_ancestors & right_ancestors
    if not common:
        return None

    generation = _generations(history)
    candidates = sorted(common, key=lambda cid: (-generation.get(cid, 0), cid))
    best = candidates[0]

    # A candidate that is an ancestor of the chosen one is subsumed, not rival.
    rivals = [
        cid
        for cid in candidates[1:]
        if generation.get(cid, 0) == generation.get(best, 0)
    ]
    if rivals:
        logger.warning(
            "multiple merge bases for %s and %s (%s); picking %s deterministically. "
            "Recursive merge is not implemented",
            left[:8],
            right[:8],
            ", ".join(cid[:8] for cid in [best, *rivals]),
            best[:8],
        )
    return best


def _generations(history: Any) -> dict[str, int]:
    """Longest path from any root to each commit."""
    generation: dict[str, int] = {}
    for commit in history.topological():
        if not commit.parents:
            generation[commit.id] = 0
        else:
            generation[commit.id] = 1 + max(
                generation.get(parent, 0) for parent in commit.parents
            )
    return generation


# ── conflicts and resolutions ───────────────────────────────────────────────


class MergeConflict(ConfigBaseModel):
    """One slot both sides changed, differently."""

    slot: list[str] = PydanticField(
        ..., description="The contested location, as path segments."
    )
    left_ops: list[RevisionOp] = PydanticField(
        default_factory=list, description="What the left side did here."
    )
    right_ops: list[RevisionOp] = PydanticField(
        default_factory=list, description="What the right side did here."
    )
    base_excerpt: dict[str, Any] = PydanticField(
        default_factory=dict,
        description="The ancestor's state at this slot, for a human deciding.",
    )
    reason: str = PydanticField(
        default="both sides changed this slot",
        description="Why this could not be merged automatically.",
    )
    cascaded: list[RevisionOp] = PydanticField(
        default_factory=list,
        description=(
            "The ops of either side held here only through their cascade: a "
            "removal or rename that rewrites this slot without naming it."
        ),
    )

    @property
    def slot_key(self) -> Slot:
        return tuple(self.slot)


class ConflictResolution(ConfigBaseModel):
    """The decision for one contested slot.

    Take-left and take-right are not special cases: they are this model holding
    the corresponding side's op list. A hand-written third answer is expressed
    the same way, which is what lets a recorded resolution replay on a re-merge.
    """

    slot: list[str] = PydanticField(..., description="The slot being resolved.")
    ops: list[RevisionOp] = PydanticField(
        default_factory=list,
        description="Ops to apply for this slot; empty means 'neither side'.",
    )
    rationale: str | None = PydanticField(
        default=None, description="Why, for the next reader."
    )

    @property
    def slot_key(self) -> Slot:
        return tuple(self.slot)


class MergeResult(ConfigBaseModel):
    """What a merge produced, or could not."""

    ops: list[RevisionOp] = PydanticField(
        default_factory=list,
        description="Ops applied to the base to reach the merged manifest.",
    )
    conflicts: list[MergeConflict] = PydanticField(
        default_factory=list, description="Slots needing a decision, slot-sorted."
    )
    warnings: list[str] = PydanticField(default_factory=list)
    merged_hash: str | None = PydanticField(
        default=None, description="Content hash of the merged manifest, if one exists."
    )

    @property
    def clean(self) -> bool:
        """Whether the merge completed with no decisions left to make."""
        return not self.conflicts


# ── the merge ───────────────────────────────────────────────────────────────


def _canonical_ops(ops: list[Any]) -> str:
    return json.dumps(ops_to_dicts(list(ops)), sort_keys=True, separators=(",", ":"))


def _touches(slots: set[Slot], slot: Slot) -> bool:
    """Whether any of *slots* contains, or is contained by, *slot*."""
    return any(
        covers(candidate, slot) or covers(slot, candidate) for candidate in slots
    )


def _contact_points(left: set[Slot], right: set[Slot]) -> set[Slot]:
    """Where two slot sets meet, reported at the most general slot involved.

    Reporting at the shorter slot is what makes the conflict legible: a rename
    of ``person`` against three separate field edits is one conflict about
    ``vertex/person``, not three about fields that merely happen to live there.
    """
    points: set[Slot] = set()
    for one in left:
        for other in right:
            if covers(one, other):
                points.add(one)
            elif covers(other, one):
                points.add(other)
    return points


def _ops_touching(
    ops: list[ManifestOp], slot: Slot, base: GraphManifest
) -> list[ManifestOp]:
    """The ops that reach *slot*, in their original order."""
    return [op for op in ops if _touches(op_slots(op, base), slot)]


def _dependencies(
    readers: list[ManifestOp], writers: list[ManifestOp], base: GraphManifest
) -> dict[str, set[Slot]]:
    """For each of *readers*, the slots *writers* change out from under it.

    Keyed by the reader's canonical form. An op both sides made is agreement:
    it is on the reader's own side too, where the differ already ordered it, so
    it is neither a reader nor a writer here.
    """
    shared = {_canonical_ops([op]) for op in readers} & {
        _canonical_ops([op]) for op in writers
    }
    found: dict[str, set[Slot]] = {}
    aliases = relation_aliases(readers)
    for reader in readers:
        key = _canonical_ops([reader])
        reads = op_reads(reader, base, aliases)
        if key in shared or not reads:
            continue
        for writer in writers:
            if _canonical_ops([writer]) in shared:
                continue
            for written in op_slots(writer, base):
                if any(depends_on(read, written) for read in reads):
                    found.setdefault(key, set()).add(written)
    return found


def _base_excerpt(base: GraphManifest, slot: Slot) -> dict[str, Any]:
    """The ancestor's state at *slot*, best effort, for a human deciding."""
    if not slot or base.graph_schema is None:
        return {}
    if slot[0] == "vertex":
        target = slot[1]
        for vertex in base.graph_schema.core_schema.vertex_config.vertices:
            if "/".join(canonical_key(vertex.name)) == target:
                return vertex.to_minimal_canonical_dict()
    if slot[0] == "relation":
        edges = [
            edge
            for edge in base.graph_schema.core_schema.edge_config.edges
            if edge.relation is not None
            and relation_slot(edge.relation) == slot[:2]
            and (
                len(slot) < 5
                or slot[2] != "edge"
                or edge_slot(edge.source, edge.target, edge.relation) == slot[:5]
            )
        ]
        if edges:
            return {"edges": [edge.to_minimal_canonical_dict() for edge in edges]}
    if slot[0] == "resource" and base.ingestion_model is not None:
        for resource in base.ingestion_model.resources:
            if resource.name == slot[1]:
                return resource.to_minimal_canonical_dict()
    return {}


#: One side of a merge: its manifest, and its ops from the base.
_Side = tuple[GraphManifest, list[ManifestOp]]


def _apply_merged(
    base: GraphManifest, merged_ops: list[ManifestOp], *, left: _Side, right: _Side
) -> tuple[GraphManifest, list[ManifestOp]]:
    """*merged_ops* applied to *base*, and the ops as applied.

    What an aggregate block places follows from what its resource writes, which
    either side may add to. So a block one side states is fitted to the state it
    meets (:func:`.laws.aggregates.fitted_aggregates`): that side decides the
    author's choices alone. An op written by hand, in a resolution, applies as given.
    """
    from .apply import apply_evolution
    from .laws.aggregates import as_edge_roots, fitted_aggregates

    stated = {
        _canonical_ops([op])
        for op in [*left[1], *right[1]]
        if isinstance(op, ops.SetResourceAggregatesOp)
    }
    state, applied, waiting = base, [], []

    def advance() -> None:
        nonlocal state
        if waiting:
            state = apply_evolution(
                state, waiting, bump_version=False, finish_init=False
            )
            applied.extend(waiting)
            waiting.clear()

    for op in merged_ops:
        if (
            isinstance(op, ops.SetResourceAggregatesOp)
            and _canonical_ops([op]) in stated
        ):
            advance()
            op = fitted_aggregates(state, op)
        waiting.append(op)
    advance()
    kept = as_edge_roots(state, _edge_roots_gained(base, applied, left, right))
    if kept is not None:
        waiting.append(kept)
        advance()
    order = _merged_resource_order(base, state, applied, left, right)
    if order != _resource_names(state):
        waiting.append(ops.ReorderResourcesOp(order=order))
        advance()
    return state, applied


def _resource_names(manifest: GraphManifest) -> list[str]:
    """*manifest*'s resources, in the order they run."""
    im = manifest.ingestion_model
    return [resource.name for resource in im.resources] if im is not None else []


def _added_resources(side_ops: list[ManifestOp]) -> set[str]:
    return {
        resource.name
        for op in side_ops
        if isinstance(op, ops.AddResourcesOp)
        for resource in op.resources
    }


def _resource_renames(side_ops: list[ManifestOp]) -> dict[str, str]:
    return {
        old: new
        for op in side_ops
        if isinstance(op, ops.RenameResourcesOp)
        for old, new in op.renames.items()
    }


def _merged_names(applied: list[ManifestOp], side: _Side) -> dict[str, str]:
    """The name in the merge of each resource *side* holds."""
    manifest, side_ops = side
    renames = _resource_renames(applied)
    origins = {new: old for old, new in _resource_renames(side_ops).items()}
    added = _added_resources(side_ops)
    merged = {}
    for name in _resource_names(manifest):
        origin = origins.get(name, name)
        merged[name] = name if name in added else renames.get(origin, origin)
    return merged


def _state_shared_orders(
    left_ops: list[ManifestOp],
    right_ops: list[ManifestOp],
    left: GraphManifest,
    right: GraphManifest,
) -> None:
    """Have each side state its order of the resources both add, if they differ.

    ``add_resources`` appends and says nothing of order, so two sides adding the
    same resources in opposite orders would not be seen to disagree.
    """
    shared = _added_resources(left_ops) & _added_resources(right_ops)
    orders = [
        [name for name in _resource_names(side) if name in shared]
        for side in (left, right)
    ]
    if orders[0] == orders[1]:
        return
    for side_ops, order in zip((left_ops, right_ops), orders):
        if not any(isinstance(op, ops.ReorderResourcesOp) for op in side_ops):
            side_ops.append(ops.ReorderResourcesOp(order=order))


def _merged_resource_order(
    base: GraphManifest,
    state: GraphManifest,
    applied: list[ManifestOp],
    left: _Side,
    right: _Side,
) -> list[str]:
    """The order *state*'s resources run in, whichever side is left.

    Each side's own order holds, and names decide between resources neither side
    orders. Where the sides disagree, the one whose reorder was applied is
    followed; an order written by hand, in a resolution, applies as given.
    """
    from .laws.resources import reordered_resources

    held = set(_resource_names(state))
    renames = _resource_renames(applied)
    kept = [renames.get(name, name) for name in _resource_names(base)]
    kept = [name for name in kept if name in held]
    of_base = set(kept)
    orders: list[list[str]] = []
    for side in (left, right):
        names = _merged_names(applied, side)
        order = [names[name] for name in _resource_names(side[0])]
        orders.append([name for name in order if name in held])
    additions = [[name for name in order if name not in of_base] for order in orders]

    reorders = [op for op in applied if isinstance(op, ops.ReorderResourcesOp)]
    followed = [
        order
        for order, (_, side_ops) in zip(orders, (left, right))
        if reorders
        and reorders
        == [op for op in side_ops if isinstance(op, ops.ReorderResourcesOp)]
    ]
    lead: list[str]
    if followed:
        lead = followed[0]
    else:
        shared = set(additions[0]) & set(additions[1])
        lead = [*kept, *(name for name in additions[0] if name in shared)]
        if reorders:
            named = {name for op in reorders for name in op.order} & held
            lead = [*kept, *sorted((shared | named) - of_base)]
            for op in reorders:
                order = [name for name in op.order if name in held]
                lead = reordered_resources(lead, order, lambda name: name)

    # What a side adds comes after the resources it kept. Where that disagrees
    # with the lead on resources both hold, only its other additions count.
    led = set(lead)
    settled = [name for name in lead if name in of_base]
    chains: list[list[str]] = [lead]
    for own in additions:
        chain = [*settled, *own]
        members = set(chain)
        if [n for n in chain if n in led] != [n for n in lead if n in members]:
            chain = [*settled, *(name for name in own if name not in led)]
        chains.append(chain)
    order = _combined_order(chains)
    placed = set(order)
    return [*order, *(n for n in _resource_names(state) if n not in placed)]


def _combined_order(chains: list[list[str]]) -> list[str]:
    """One order that keeps every chain's, taking the smallest name that may come next.

    The chains must not contradict each other.
    """
    after: dict[str, set[str]] = {name: set() for chain in chains for name in chain}
    waits = dict.fromkeys(after, 0)
    for chain in chains:
        for earlier, later in itertools.pairwise(chain):
            if later not in after[earlier]:
                after[earlier].add(later)
                waits[later] += 1
    ready = [name for name, count in waits.items() if not count]
    heapq.heapify(ready)
    order: list[str] = []
    while ready:
        name = heapq.heappop(ready)
        order.append(name)
        for later in after[name]:
            waits[later] -= 1
            if not waits[later]:
                heapq.heappush(ready, later)
    return order


def _edge_roots_gained(
    base: GraphManifest, applied: list[ManifestOp], left: _Side, right: _Side
) -> dict[str, set[EdgeId]]:
    """The edges a side made edge roots of a resource, by its merged name.

    A resource that gains a vertex root keeps its edge roots. When one side adds
    the edge root and the other the vertex root, the order of their ops must not
    decide it. A block stated in the merge settles its resource instead.
    """
    from .laws.aggregates import edge_roots_by_resource

    held = edge_roots_by_resource(base)
    renames = _resource_renames(applied)
    before = {renames.get(name, name): roots for name, roots in held.items()}
    settled = {
        name
        for op in applied
        if isinstance(op, ops.SetResourceAggregatesOp)
        for name in op.aggregates
    }
    gained: dict[str, set[EdgeId]] = {}
    for side in (left, right):
        names = _merged_names(applied, side)
        for name, roots in edge_roots_by_resource(side[0]).items():
            merged_name = names[name]
            if merged_name not in settled:
                gained.setdefault(merged_name, set()).update(
                    roots - before.get(merged_name, set())
                )
    return gained


def merge_three_way(
    base: GraphManifest,
    left: GraphManifest,
    right: GraphManifest,
    *,
    resolutions: list[ConflictResolution] | None = None,
    hints: RenameHints | None = None,
    left_hints: RenameHints | None = None,
    right_hints: RenameHints | None = None,
) -> tuple[GraphManifest | None, MergeResult]:
    """Reconcile *left* and *right*, both descended from *base*.

    Args:
        base: The common ancestor.
        left: One descendant. Its ops are applied first.
        right: The other descendant.
        resolutions: Decisions for contested slots. A slot with a resolution is
            no longer a conflict; its ops replace both sides' at that slot.
        hints: Rename hints for the two diffs -- renames are never *inferred*
            (a drop plus an add is not a rename), so a rename on either side
            needs a hint to be seen as one.
        left_hints: Hints for the left diff alone, in place of *hints*. A
            hint is emitted as a rename, so a rename only one side made belongs
            in that side's hints (see :meth:`RenameHints.from_ops`).
        right_hints: Hints for the right diff alone, in place of *hints*.

    Returns:
        ``(merged_manifest_or_None, result)``. The manifest is ``None`` exactly
        when unresolved conflicts remain.

    Raises:
        MergeError: A side changed something no operation expresses -- it
            dropped the ingestion block, say -- so the merged manifest would
            silently lack it. Also when the
            merged change set does not apply to *base*.
    """
    from .laws import FootprintError, checking_footprints

    resolved: dict[Slot, ConflictResolution] = {
        resolution.slot_key: resolution for resolution in (resolutions or [])
    }

    left_ops, left_warnings = diff_manifests_verified(
        base, left, hints=left_hints or hints
    )
    right_ops, right_warnings = diff_manifests_verified(
        base, right, hints=right_hints or hints
    )
    warnings = [f"left: {w}" for w in left_warnings]
    warnings += [f"right: {w}" for w in right_warnings]
    if warnings:
        # The merge is assembled from each side's ops. A change the ops do not
        # carry is a change the merged manifest will not have, and a result
        # that is clean and incomplete is the one outcome a merge may not have.
        raise MergeError(
            "a side changed something no operation expresses, so merging would "
            "drop it: " + "; ".join(warnings)
        )

    left_ops = [piece for op in left_ops for piece in split_by_slot(op, base)]
    right_ops = [piece for op in right_ops for piece in split_by_slot(op, base)]

    _state_shared_orders(left_ops, right_ops, left, right)

    left_slots = {slot for op in left_ops for slot in op_slots(op, base)}
    right_slots = {slot for op in right_ops for slot in op_slots(op, base)}

    # A slot is contested when both sides reach it and disagree about how.
    contested: set[Slot] = set()
    for slot in sorted(_contact_points(left_slots, right_slots)):
        if _canonical_ops(_ops_touching(left_ops, slot, base)) != _canonical_ops(
            _ops_touching(right_ops, slot, base)
        ):
            contested.add(slot)

    # A slot is contested, too, when one side changes what the other side's
    # change depends on: an edge added onto a vertex the other side removed.
    # The two ops write different slots, so nothing above sees them meet.
    depends: dict[str, set[Slot]] = _dependencies(left_ops, right_ops, base)
    for key, slots in _dependencies(right_ops, left_ops, base).items():
        depends.setdefault(key, set()).update(slots)
    depended_on = {slot for slots in depends.values() for slot in slots}
    written_by_both = set(contested)
    contested |= depended_on

    def reaches(op: ManifestOp, slot: Slot) -> bool:
        """Whether *op* writes at *slot* or depends on what is written there."""
        return _touches(op_slots(op, base), slot) or slot in depends.get(
            _canonical_ops([op]), ()
        )

    def cascaded(op: ManifestOp, slot: Slot) -> bool:
        """Whether *op* reaches *slot* only through what its cascade rewrites."""
        return (
            _touches(op_slots(op, base), slot)
            and not _touches(op_slots(op), slot)
            and slot not in depends.get(_canonical_ops([op]), ())
        )

    def reason_for(slot: Slot) -> str:
        if slot == WHOLE_MANIFEST:
            return "a whole-manifest op cannot be merged with another change"
        for side in (left_ops, right_ops):
            held = [op for op in side if reaches(op, slot)]
            if held and all(cascaded(op, slot) for op in held):
                return (
                    "one side's change reaches this slot only through what it "
                    "removes or renames"
                )
        if slot in written_by_both:
            return "both sides changed this slot differently"
        return "one side changed this slot and the other side's change depends on it"

    unresolved = sorted(contested - set(resolved))
    conflicts = [
        MergeConflict(
            slot=list(slot),
            left_ops=ops_from_dicts(
                ops_to_dicts([op for op in left_ops if reaches(op, slot)])
            ),
            right_ops=ops_from_dicts(
                ops_to_dicts([op for op in right_ops if reaches(op, slot)])
            ),
            base_excerpt=_base_excerpt(base, slot),
            reason=reason_for(slot),
            cascaded=ops_from_dicts(
                ops_to_dicts(
                    [op for op in [*left_ops, *right_ops] if cascaded(op, slot)]
                )
            ),
        )
        for slot in unresolved
    ]

    # An op is held back if *any* slot it reaches is contested: applying half an
    # op is not a merge, and neither is applying an op whose ground moved.
    def blocked(op: ManifestOp) -> bool:
        return any(reaches(op, slot) for slot in contested)

    # Assemble in diff order, with each resolution taking the *place* of the
    # ops it replaces rather than being appended at the end.
    #
    # Order is a precondition, not a presentation detail: `diff_manifests`
    # emits renames before additions before identity changes before removals,
    # so that each op's preconditions hold when it runs. Appending resolutions
    # last inverts that -- a re-key resolution would land *after* the demoted
    # key was added as a secondary identity, and the apply fails on a duplicate
    # that only exists because of the reordering.
    merged_ops: list[ManifestOp] = []
    applied_canonical: set[str] = set()
    placed_slots: set[Slot] = set()

    # A side's op held by several conflicts follows all their decisions, not
    # any one of them: it is applied only when every one of them takes it.
    held: dict[str, set[Slot]] = {}
    for op in [*left_ops, *right_ops]:
        reached = {slot for slot in contested if reaches(op, slot)}
        if reached:
            held.setdefault(_canonical_ops([op]), set()).update(reached)
    taken: dict[Slot, set[str]] = {
        slot: {
            _canonical_ops([piece])
            for resolution_op in resolution.ops
            for piece in split_by_slot(resolution_op, base)
        }
        for slot, resolution in resolved.items()
    }

    def decided(resolution_op: ManifestOp) -> list[ManifestOp]:
        """What of *resolution_op* the decisions agree to apply.

        A hand-written op applies as given; a side's op, or a piece of one,
        only when every conflict holding it takes it.
        """
        pieces = split_by_slot(resolution_op, base)
        keys = [_canonical_ops([piece]) for piece in pieces]
        if not all(key in held for key in keys):
            return [resolution_op]
        return [
            piece
            for piece, key in zip(pieces, keys)
            if all(key in taken.get(slot, ()) for slot in held[key])
        ]

    def emit(op: ManifestOp) -> None:
        # Both sides making the identical change is agreement, not duplication.
        canonical = _canonical_ops([op])
        if canonical in applied_canonical:
            return
        applied_canonical.add(canonical)
        merged_ops.append(op)

    def place_resolutions_for(op: ManifestOp) -> None:
        """Emit the decisions for whichever contested slots *op* reaches."""
        for contested_slot in sorted(contested):
            if contested_slot in placed_slots:
                continue
            if not reaches(op, contested_slot):
                continue
            placed_slots.add(contested_slot)
            resolution = resolved.get(contested_slot)
            if resolution is not None:
                for resolution_op in resolution.ops:
                    for piece in decided(resolution_op):
                        emit(piece)

    for op in [*left_ops, *right_ops]:
        if blocked(op):
            place_resolutions_for(op)
        else:
            emit(op)

    # A decision for a slot no op reached (both sides' ops were deduplicated
    # away, say) still belongs in the change set.
    for slot in sorted(contested - placed_slots):
        resolution = resolved.get(slot)
        if resolution is not None:
            for resolution_op in resolution.ops:
                for piece in decided(resolution_op):
                    emit(piece)
    if conflicts:
        return None, MergeResult(ops=[], conflicts=conflicts, warnings=warnings)

    # A reorder may name a resource either side adds, and nothing depends on it.
    merged_ops.sort(key=lambda op: isinstance(op, ops.ReorderResourcesOp))

    if not merged_ops:
        # Both sides are the base, or their changes cancelled out.
        return base, MergeResult(
            ops=[], conflicts=[], warnings=warnings, merged_hash=manifest_hash(base)
        )

    # Checked: an op changing what its footprint misses would make this result
    # depend on the order the sides were taken in.
    try:
        with checking_footprints():
            merged, merged_ops = _apply_merged(
                base, merged_ops, left=(left, left_ops), right=(right, right_ops)
            )
    except FootprintError:
        raise
    except Exception as exc:
        raise MergeError(
            "the merged change set does not apply to the base: "
            f"{type(exc).__name__}: {exc}"
        ) from exc

    return merged, MergeResult(
        ops=ops_from_dicts(ops_to_dicts(merged_ops)),
        conflicts=[],
        warnings=warnings,
        merged_hash=manifest_hash(merged),
    )


# ── tracked merges ──────────────────────────────────────────────────────────


class MergeRecipe(ConfigBaseModel):
    """How a merge was performed, recorded so it can be performed again.

    This is the ``rerere`` analogue: when the left side advances and the same
    merge is run again, the recorded resolutions are re-applied to any slot that
    conflicts *again*, and only genuinely new conflicts reach a human. That is
    what makes a tracked merge cheap enough to keep re-running, which is what
    makes an overlay maintainable rather than a one-time fork.
    """

    kind: str = PydanticField(
        default="merge3", description="merge3 (common ancestor) or merge (unrelated)."
    )
    left: str = PydanticField(..., description="Content hash of the left state.")
    right: str = PydanticField(..., description="Content hash of the right state.")
    base: str | None = PydanticField(
        default=None, description="Content hash of the merge base; merge3 only."
    )
    resolutions: list[ConflictResolution] = PydanticField(
        default_factory=list, description="Slot-keyed decisions, replayable."
    )
    equivalences: dict[str, Any] = PydanticField(
        default_factory=dict,
        description="Declared alignment for a merge; empty for merge3.",
    )
    name_conflict: str | None = PydanticField(
        default=None, description="Merge's name-conflict policy, when applicable."
    )

    def content_hash(self) -> str:
        """Content address of this recipe.

        Resolutions are hashed in slot order, not in the order a human happened
        to supply them, so the same decisions always address the same recipe.
        """
        payload = {
            "kind": self.kind,
            "left": self.left,
            "right": self.right,
            "base": self.base,
            "equivalences": self.equivalences,
            "name_conflict": self.name_conflict,
            "resolutions": sorted(
                (
                    {
                        "slot": list(resolution.slot),
                        "ops": ops_to_dicts(list(resolution.ops)),
                    }
                    for resolution in self.resolutions
                ),
                key=lambda entry: json.dumps(entry["slot"]),
            ),
        }
        return suthing.stable_hash(payload)


def build_merge_recipe(
    left: GraphManifest,
    right: GraphManifest,
    op: ops.MergeManifestsOp,
    *,
    canonical_maps: Sequence[tuple[Side, ops.CanonicalMap]] = (),
) -> MergeRecipe:
    """Record how a merge was *declared*, addressed by content.

    The merge counterpart to :func:`build_recipe`. Two things differ, and both
    follow from merge joining unrelated lineages rather than reconciling
    related ones: there is no merge base, so ``base`` is ``None``; and there are
    no conflicts to resolve, because merge refuses rather than resolving, so
    ``resolutions`` stays empty.

    What takes their place is the declaration itself. The whole op is recorded
    -- equivalences and their identities, canonical maps, resource renames and
    the name-conflict policy -- because all of it is "how these two were
    joined", and a re-merge that had only the equivalences would reconstruct a
    different manifest.

    When the union names a demoted key by a side's origin, the resolved ``origins`` are recorded with the op, so a re-merge
    names them alike after a parent's schema is renamed. Otherwise the op is
    recorded as given.

    *canonical_maps* are the ``(side, map)`` pairs the merge was given beside
    the op; they are folded into the recorded op.
    """
    from .canonical import with_side_maps
    from .naming_graph import build_naming, merge_origins

    op = with_side_maps(op, canonical_maps)

    resolution = build_naming(
        op, left=left.model_copy(deep=True), right=right.model_copy(deep=True)
    ).resolution
    names_by_origin = any(
        space == resolution.origins[side]
        for (side, _member), space in resolution.key_spaces.items()
    )
    recorded = (
        op.model_copy(update={"origins": merge_origins(op, left, right)})
        if names_by_origin
        else op
    )
    return MergeRecipe(
        kind="merge",
        left=manifest_hash(left),
        right=manifest_hash(right),
        base=None,
        resolutions=[],
        equivalences=recorded.to_dict(),
        name_conflict=op.name_conflict,
    )


def build_recipe(
    base: GraphManifest | None,
    left: GraphManifest,
    right: GraphManifest,
    *,
    resolutions: list[ConflictResolution] | None = None,
    kind: str = "merge3",
) -> MergeRecipe:
    """Record how this merge was resolved, addressed by content."""
    return MergeRecipe(
        kind=kind,
        left=manifest_hash(left),
        right=manifest_hash(right),
        base=manifest_hash(base) if base is not None else None,
        resolutions=list(resolutions or []),
    )


def re_merge(
    recipe: MergeRecipe,
    base: GraphManifest,
    left: GraphManifest,
    right: GraphManifest,
    *,
    hints: RenameHints | None = None,
    left_hints: RenameHints | None = None,
    right_hints: RenameHints | None = None,
) -> tuple[GraphManifest | None, MergeResult]:
    """Re-run a recorded merge with its resolutions pre-applied.

    The point of a *tracked* merge: when the left side advances, this replays
    the decisions already made and surfaces only conflicts that are genuinely
    new. Recorded resolutions for slots that no longer conflict are simply not
    needed and are reported as such, rather than being force-applied -- a stale
    decision reapplied to a slot nobody contested is how a re-merge quietly
    reverts someone's work.

    Args:
        recipe: The recorded merge.
        base: The (possibly new) merge base.
        left: The (possibly advanced) left state.
        right: The right state.
        hints: Rename hints for the underlying diffs.
        left_hints: Hints for the left diff alone, as in :func:`merge_three_way`.
        right_hints: Hints for the right diff alone.

    Returns:
        ``(merged_or_None, result)``, as :func:`merge_three_way`.
    """

    # What *would* conflict this time, before any recorded decision is applied.
    # Comparing against the conflicts that survive the replay instead would
    # report every resolution that did its job as "not needed" -- precisely
    # backwards, and the reading a maintainer would act on by deleting it.
    def run(resolutions: list[ConflictResolution] | None):
        return merge_three_way(
            base,
            left,
            right,
            resolutions=resolutions,
            hints=hints,
            left_hints=left_hints,
            right_hints=right_hints,
        )

    _unresolved, dry = run(None)
    contested = {conflict.slot_key for conflict in dry.conflicts}

    merged, result = run(recipe.resolutions)

    recorded = {resolution.slot_key for resolution in recipe.resolutions}
    replayed = sorted(recorded & contested)
    if replayed:
        result.warnings.append(
            f"{len(replayed)} recorded resolution(s) replayed: "
            + ", ".join(describe_slot(slot) for slot in replayed)
        )
    unused = sorted(recorded - contested)
    if unused:
        result.warnings.append(
            f"{len(unused)} recorded resolution(s) were not needed this time: "
            + ", ".join(describe_slot(slot) for slot in unused)
        )
    genuinely_new = sorted(contested - recorded)
    if genuinely_new:
        result.warnings.append(
            f"{len(genuinely_new)} conflict(s) are new since the recorded merge: "
            + ", ".join(describe_slot(slot) for slot in genuinely_new)
        )
    return merged, result


# ── merging commits ─────────────────────────────────────────────────────────


class CommitMerge(ConfigBaseModel):
    """A three-way merge of two commits, with the renames their history records.

    Everything a caller needs to resolve, record and re-run the merge with the
    same hints: pass ``left_hints`` and ``right_hints`` to :func:`re_merge`, and
    ``first_parent_hints`` to ``build_multi_parent_commit``.
    """

    merge_base: str = PydanticField(..., description="Commit id of the merge base.")
    ancestor: GraphManifest = PydanticField(..., description="State at the merge base.")
    left: GraphManifest = PydanticField(..., description="State at the left commit.")
    right: GraphManifest = PydanticField(..., description="State at the right commit.")
    left_hints: RenameHints = PydanticField(
        ..., description="Renames from the merge base to the left commit."
    )
    right_hints: RenameHints = PydanticField(
        ..., description="Renames from the merge base to the right commit."
    )
    merged: GraphManifest | None = PydanticField(
        default=None, description="The merged state; None while conflicts remain."
    )
    result: MergeResult
    first_parent_hints: RenameHints | None = PydanticField(
        default=None,
        description=(
            "Renames from the left state to the merged one, for recording the "
            "merge commit as a diff from its first parent; None with no merge."
        ),
    )


def _undoing(hints: RenameHints) -> list[ManifestOp]:
    """Rename ops taking every renamed name in *hints* back, last kind first.

    Property renames are keyed by their owner's new name, so they are undone
    while the owner still has it, before the owner's own rename is undone.
    """

    def flipped(renames: dict[str, str]) -> dict[str, str]:
        return {new: old for old, new in renames.items()}

    undo: list[ManifestOp] = []
    if hints.edge_properties:
        undo.append(
            ops.RenameEdgePropertiesOp(
                renames={o: flipped(f) for o, f in hints.edge_properties.items()}
            )
        )
    if hints.vertex_properties:
        undo.append(
            ops.RenameVertexPropertiesOp(
                renames={o: flipped(f) for o, f in hints.vertex_properties.items()}
            )
        )
    if hints.resources:
        undo.append(ops.RenameResourcesOp(renames=flipped(hints.resources)))
    if hints.relations:
        undo.append(ops.RenameRelationsOp(renames=flipped(hints.relations)))
    if hints.vertices:
        undo.append(ops.RenameVerticesOp(renames=flipped(hints.vertices)))
    return undo


def first_parent_hints(
    ancestor: GraphManifest,
    left: GraphManifest,
    left_hints: RenameHints,
    result: MergeResult,
) -> RenameHints:
    """Renames from *left* to the merged state, for recording the merge commit.

    A merge commit is stored as the diff from its first parent, and a diff
    cannot see a rename. The merge applied ``result.ops`` to the ancestor, so
    its renames from the ancestor are known; undoing the left side's own
    renames first leaves what the merge renamed relative to the left state,
    including a contested rename decided for the right side (``amount`` back to
    ``total``, then on to ``grand_total``).

    Args:
        ancestor: The merge base the merge ran against.
        left: The left state, the merge commit's first parent.
        left_hints: The renames from *ancestor* to *left*, as given to the merge.
        result: The merge's result; its ``ops`` reach the merged state.

    Returns:
        Hints for ``build_multi_parent_commit(left, merged, hints=...)``; their
        ``to_ops()`` are the merge's renames as ops on the first parent.
    """
    merged_hints = RenameHints.from_ops(list(result.ops), base=ancestor)
    return RenameHints.from_ops(
        [*_undoing(left_hints), *merged_hints.to_ops()], base=left
    )


def merge_commits(
    base: GraphManifest,
    history: Any,
    left: str,
    right: str,
    *,
    resolutions: list[ConflictResolution] | None = None,
) -> CommitMerge:
    """Merge two commits of *history* against their merge base.

    A diff cannot tell a rename from a removal plus an addition, but the commits
    can: each side's renames are read from the commits between the merge base
    and that side, and handed to :func:`merge_three_way` as that side's hints.
    Without them, two sides renaming one field differently would merge into
    both names.

    Args:
        base: The manifest the history's root commit starts from.
        history: A ``History`` (kept structural to avoid an import cycle).
        left: The left commit id, or a unique prefix. Its ops are applied first,
            and it is the merge commit's first parent.
        right: The right commit id, or a unique prefix.
        resolutions: Decisions for contested slots, as in
            :func:`merge_three_way`.

    Returns:
        The states, the hints and the outcome; ``merged`` is ``None`` exactly
        when unresolved conflicts remain.

    Raises:
        MergeError: The commits share no ancestor (unrelated lineages are
            joined by a union, ``merge_manifests``), or the merge base is not on
            a side's first-parent path, so that side's renames cannot be read
            from the commits. Merge such states with :func:`merge_three_way`
            and hints you supply. Also as :func:`merge_three_way`.
    """
    from .history import checkout

    left_id = history.require(left).id
    right_id = history.require(right).id
    merge_base = find_merge_base(history, left_id, right_id)
    if merge_base is None:
        raise MergeError(
            f"{left_id[:8]} and {right_id[:8]} share no ancestor; unrelated "
            "lineages are joined by a union (merge_manifests), not a three-way merge"
        )

    ancestor = checkout(base, history, merge_base)

    def side(name: str, commit_id: str) -> tuple[GraphManifest, RenameHints]:
        between = history.ops_between(merge_base, commit_id)
        if between is None:
            raise MergeError(
                f"the {name} side's renames since merge base {merge_base[:8]} cannot "
                f"be read: the base is not on the first-parent path of "
                f"{commit_id[:8]}. Merge the states with merge_three_way and "
                "hints you supply"
            )
        return (
            checkout(base, history, commit_id),
            RenameHints.from_ops(list(between), base=ancestor),
        )

    left_state, left_hints = side("left", left_id)
    right_state, right_hints = side("right", right_id)
    merged, result = merge_three_way(
        ancestor,
        left_state,
        right_state,
        resolutions=resolutions,
        left_hints=left_hints,
        right_hints=right_hints,
    )
    return CommitMerge(
        merge_base=merge_base,
        ancestor=ancestor,
        left=left_state,
        right=right_state,
        left_hints=left_hints,
        right_hints=right_hints,
        merged=merged,
        result=result,
        first_parent_hints=None
        if merged is None
        else first_parent_hints(ancestor, left_state, left_hints, result),
    )


def take_left(
    conflict: MergeConflict, *, rationale: str | None = None
) -> ConflictResolution:
    """Resolve *conflict* by keeping the left side's ops."""
    return ConflictResolution(
        slot=list(conflict.slot),
        ops=ops_from_dicts(ops_to_dicts(list(conflict.left_ops))),
        rationale=rationale or "took left",
    )


def take_right(
    conflict: MergeConflict, *, rationale: str | None = None
) -> ConflictResolution:
    """Resolve *conflict* by keeping the right side's ops."""
    return ConflictResolution(
        slot=list(conflict.slot),
        ops=ops_from_dicts(ops_to_dicts(list(conflict.right_ops))),
        rationale=rationale or "took right",
    )


def _is_renaming(op: Any) -> bool:
    """Whether *op* moves a thing to a new name, so what was applied to the old
    name before it travels with it (its laws' ``renames``)."""
    from .laws import find_laws

    laws = find_laws(op)
    return laws is not None and laws.renames


def _renames(side_ops: list[Any]) -> bool:
    return any(_is_renaming(op) for op in side_ops)


def keep_both(
    base: GraphManifest, conflict: MergeConflict, *, rationale: str | None = None
) -> ConflictResolution | None:
    """Resolve *conflict* by keeping both sides' ops, when one side renames.

    The renaming side's ops go last, so its rename carries the other side's
    edits to the new name and no op needs rewriting.

    Returns ``None`` unless exactly one side renames -- without a rename, both
    op lists in sequence mean the later one wins, which is not "both" -- or when
    the combined ops do not apply to *base*. :func:`merge_three_way` applies a resolution to the base,
    preceded only by ops that neither touch nor read its slot, so applying it to
    *base* alone is the same check.
    """
    from .apply import apply_evolution

    left_ops, right_ops = list(conflict.left_ops), list(conflict.right_ops)
    left_renames, right_renames = _renames(left_ops), _renames(right_ops)
    if left_renames == right_renames:
        return None
    ordered = [*right_ops, *left_ops] if left_renames else [*left_ops, *right_ops]
    resolution = ConflictResolution(
        slot=list(conflict.slot),
        ops=ops_from_dicts(ops_to_dicts(ordered)),
        rationale=rationale or "kept both sides",
    )
    try:
        apply_evolution(
            base, list(resolution.ops), bump_version=False, finish_init=False
        )
    except Exception:
        return None
    return resolution


__all__ = [
    "CommitMerge",
    "ConflictResolution",
    "MergeConflict",
    "MergeError",
    "MergeRecipe",
    "MergeResult",
    "build_merge_recipe",
    "build_recipe",
    "find_merge_base",
    "first_parent_hints",
    "keep_both",
    "merge_commits",
    "merge_three_way",
    "re_merge",
    "take_left",
    "take_right",
]


# Imported for its side effect on the public surface only.
_ = op_to_dict
