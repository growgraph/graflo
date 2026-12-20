"""Laws the documented ones imply, checked over the same generated inputs.

:mod:`test.architecture.test_evolution_laws` states the laws of the op algebra
one by one. A reader would assume a few more from them: a three-way merge that
only one side changed is that side, merging a manifest with itself changes
nothing, undoing an undo is the op, an op's result depends only on what it
declares it reads, the pieces of a split op touch disjoint slots, and every
aspect's lift is idempotent and commutes with composition. Each is stated here
as it is meant, over the generators of the law suite; one that does not hold is
a strict expected failure naming the defect that records it.
"""

from __future__ import annotations

from typing import Any

import pytest
from hypothesis import assume, event, given
from hypothesis import strategies as st
from hypothesis.control import currently_in_test_context

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.aspects import LiftSpec, plan_lift
from graflo.architecture.evolution.autogenerate import diff_manifests_verified
from graflo.architecture.evolution.footprint import (
    covers,
    depends_on,
    op_reads,
    op_slots,
    ops_independent,
)
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.architecture.evolution.inverse import invert_op
from graflo.architecture.evolution.merge import merge_manifests
from graflo.architecture.evolution.merge3 import split_by_slot
from graflo.architecture.evolution.ops import ManifestOp, MergeManifestsOp
from graflo.architecture.evolution.slot_projection import slot_contents
from test.architecture.test_evolution_laws import (
    KINDS,
    LAWS,
    MERGE_SCOPES,
    PER_KIND,
    REFUSED_BY_APPLY,
    REVERSIBLE_KINDS,
    SCOPES,
    _apply,
    _branch,
    _cases,
    _doc,
    _edge,
    _merged,
    _op,
    _two_ops,
    _type,
    manifest_and_op,
    manifests,
)
from test.architecture.test_lift_laws import _vocabulary

#: Property laws run for seconds each: started first under xdist.
pytestmark = pytest.mark.heavy


# ── a three-way merge of one changed side is that side ─────────────────────


@st.composite
def manifest_and_branch(
    draw: st.DrawFn, blocks: bool = True, extras: bool = True
) -> tuple[GraphManifest, GraphManifest]:
    """A base and one descendant: a short sequence of ops."""
    base = draw(manifests(blocks=blocks, extras=extras))
    return base, _branch(draw, base)


def _is(merged: GraphManifest | str, expected: GraphManifest) -> None:
    assert not isinstance(merged, str), f"the merge is {merged}"
    assert manifest_hash(merged) == manifest_hash(expected)


#: A type with a secondary identity merged into another: the merged profile
#: holds the identity's derived index once, so a diff reproduces the merge.
SECONDARY_INDEX_MERGED = (
    _doc(
        vertices=[
            _type(
                "person",
                "name",
                "email",
                secondary_identities=[{"name": "email_key", "properties": ["email"]}],
            ),
            _type("company"),
        ]
    ),
    {"op": "merge_vertices", "sources": ["person"], "into": "company"},
)


def _pinned_branch(
    case: tuple[dict[str, Any], dict[str, Any]],
) -> tuple[GraphManifest, GraphManifest]:
    manifest, payload = case
    base = GraphManifest.from_dict(manifest)
    branch = _apply(base, [_op(payload)])
    assert branch is not None
    return base, branch


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_a_merge_with_an_unchanged_side_is_the_other_side(scope, data) -> None:
    """``merge3(b, b, x)`` and ``merge3(b, x, b)`` are ``x``."""
    base, branch = data.draw(manifest_and_branch(**SCOPES[scope]))

    _is(_merged(base, base, branch), branch)
    _is(_merged(base, branch, base), branch)


@pytest.mark.parametrize(
    "case", _cases(("secondary index merged", SECONDARY_INDEX_MERGED))
)
def test_a_pinned_merge_with_an_unchanged_side_is_the_other_side(case) -> None:
    base, branch = _pinned_branch(case)

    _is(_merged(base, base, branch), branch)


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_a_merge_of_one_change_made_on_both_sides_is_that_change(scope, data) -> None:
    """``merge3(b, x, x)`` is ``x``: agreement is not a conflict."""
    base, branch = data.draw(manifest_and_branch(**SCOPES[scope]))

    _is(_merged(base, branch, branch), branch)


@pytest.mark.parametrize(
    "case", _cases(("secondary index merged", SECONDARY_INDEX_MERGED))
)
def test_a_pinned_merge_of_one_change_is_that_change(case) -> None:
    base, branch = _pinned_branch(case)

    _is(_merged(base, branch, branch), branch)


# ── two-way merges: idempotent and associative ────────────────────────────

#: The two-way merge as composition uses it: a name both sides carry is one name.
UNION = MergeManifestsOp(name_conflict="union_right")


def _compose(
    left: GraphManifest | str, right: GraphManifest | str
) -> GraphManifest | str:
    """``merge(left, right)``, or ``refused`` (an input's own reason passes on)."""
    if isinstance(left, str):
        return left
    if isinstance(right, str):
        return right
    try:
        return merge_manifests(left, right, UNION, bump_version=False)
    except ValueError:
        return "refused"


#: A resource both sides carry, identical on both: kept once.
RESOURCE_ON_BOTH_SIDES = _doc(
    {
        "ingestion_model": {
            "resources": [{"name": "intake", "pipeline": [{"vertex": "person"}]}]
        },
        "bindings": {
            "connectors": [
                {"name": "intake_files", "regex": "intake.*", "resource_name": "intake"}
            ],
            "resource_connector": [{"resource": "intake", "connector": "intake_files"}],
        },
    },
    vertices=[_type("person")],
)

#: The same resource name carrying a different pipeline on each side.
RESOURCE_DIFFERING = _doc(
    {
        "ingestion_model": {
            "resources": [
                {
                    "name": "intake",
                    "pipeline": [{"vertex": "person", "keep_properties": ["id"]}],
                }
            ]
        }
    },
    vertices=[_type("person")],
)


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_merging_a_manifest_with_itself_changes_nothing(scope, data) -> None:
    manifest = data.draw(manifests(**SCOPES[scope]))

    _is(_compose(manifest, manifest), manifest)


def test_a_resource_both_sides_carry_alike_is_kept_once() -> None:
    manifest = GraphManifest.from_dict(RESOURCE_ON_BOTH_SIDES)

    _is(_compose(manifest, manifest), manifest)


def test_a_router_closed_by_one_merge_still_matches_its_open_twin() -> None:
    """A merge closes an open router over its side's classes; the same
    resource, still open on a third side, is alike once closed the same way."""
    people = GraphManifest.from_dict(_doc(vertices=[_type("person")]))
    routed = GraphManifest.from_dict(
        _doc(
            {
                "ingestion_model": {
                    "resources": [
                        {
                            "name": "intake",
                            "pipeline": [
                                {"vertex_router": {"type_field": "kind"}},
                            ],
                        }
                    ]
                }
            },
            vertices=[_type("company")],
        )
    )

    first = _compose(_compose(people, routed), routed)
    last = _compose(people, _compose(routed, routed))
    assert not isinstance(first, str) and not isinstance(last, str)
    assert manifest_hash(first) == manifest_hash(last)


def test_a_resource_name_both_sides_carry_differently_is_refused() -> None:
    left = GraphManifest.from_dict(RESOURCE_ON_BOTH_SIDES)
    right = GraphManifest.from_dict(RESOURCE_DIFFERING)

    assert _compose(left, right) == "refused"


_FINDS = {"name": "intake", "pipeline": [{"vertex": "person", "find": "email_key"}]}
_WRITES = {"name": "feed", "pipeline": [{"vertex": "person"}]}


def _people(*resources: dict[str, Any]) -> GraphManifest:
    """``person`` with an email key, and *resources* in declared order."""
    return GraphManifest.from_dict(
        _doc(
            {"ingestion_model": {"resources": list(resources)}},
            vertices=[
                _type(
                    "person",
                    "email",
                    secondary_identities=[
                        {"name": "email_key", "properties": ["email"]}
                    ],
                )
            ],
        )
    )


def test_a_self_merge_keeps_an_inputs_own_resource_order() -> None:
    """A finder declared before its writer is its author's order, kept by a self-merge."""
    manifest = _people(_FINDS, _WRITES)

    _is(_compose(manifest, manifest), manifest)


def test_a_merge_runs_one_sides_finder_after_the_other_sides_writer() -> None:
    merged = _compose(_people(_FINDS), _people(_WRITES))

    assert not isinstance(merged, str)
    assert merged.ingestion_model is not None
    assert [r.name for r in merged.ingestion_model.resources] == ["feed", "intake"]


def _described(description: str) -> GraphManifest:
    return GraphManifest.from_dict(
        _doc(
            vertices=[_type("person")],
            edges=[
                _edge(
                    "person",
                    "person",
                    "employs",
                    properties=[{"name": "weight", "description": description}],
                )
            ],
        )
    )


def test_descriptions_fold_associatively() -> None:
    """A folded description adds none of its parts a second time."""
    a, b, c = _described("a"), _described("a"), _described("b")

    first = _compose(_compose(a, b), c)
    last = _compose(a, _compose(b, c))

    assert not isinstance(first, str) and not isinstance(last, str)
    assert manifest_hash(first) == manifest_hash(last)


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_two_way_merges_associate(scope, data) -> None:
    """``(A+B)+C`` and ``A+(B+C)``: both merge and are equal, or neither merges."""
    reach = SCOPES[scope]
    a, b, c = (data.draw(manifests(**reach)) for _ in range(3))

    first = _compose(_compose(a, b), c)
    last = _compose(a, _compose(b, c))

    if currently_in_test_context():
        event(f"(A+B)+C {'merged' if not isinstance(first, str) else first}")
    assert isinstance(first, str) == isinstance(last, str), (
        f"(A+B)+C is {first if isinstance(first, str) else 'merged'}, "
        f"A+(B+C) is {last if isinstance(last, str) else 'merged'}"
    )
    if not isinstance(first, str) and not isinstance(last, str):
        assert manifest_hash(first) == manifest_hash(last)


# ── undoing an undo ─────────────────────────────────────────────────────────


@pytest.mark.parametrize("kind", REVERSIBLE_KINDS)
@PER_KIND
@given(data=st.data())
def test_the_inverse_of_an_inverse_is_the_op(kind, data) -> None:
    """Exact or absent, twice: where both inverses exist, the second redoes the op."""
    manifest, op = data.draw(manifest_and_op(kind))
    forward = _apply(manifest, [op])
    assume(forward is not None)
    assert forward is not None
    inverse = invert_op(op, manifest=manifest)
    assume(inverse is not None)
    assert inverse is not None
    again = invert_op(inverse, manifest=forward)
    assume(again is not None)
    assert again is not None

    redone = _apply(manifest, [again])

    assert redone is not None, f"the inverse of the inverse of {op.op} is refused"
    assert manifest_hash(redone) == manifest_hash(forward)


# ── an op depends only on what it reads ────────────────────────────────────


def _under(writes: set[Any], contents: dict[Any, Any]) -> dict[Any, str]:
    """The content of every slot *writes* covers."""
    return {
        slot: content.content
        for slot, content in contents.items()
        if any(covers(write, slot) for write in writes)
    }


def _reads_suffice(manifest: GraphManifest, op: ManifestOp, other: ManifestOp) -> bool:
    """With *other* as a change elsewhere, *op* behaves as it did; ``False`` if no case.

    *other* stands for any change outside *op*'s footprint: it writes nothing
    *op* writes, and nothing *op* reads. The op then meets the same reads, and
    the same content where it writes, so it is refused in both manifests or in
    neither, and leaves the same content where it writes.
    """
    writes, reads = op_slots(op, manifest), op_reads(op, manifest)
    other_writes = op_slots(other, manifest)
    if any(covers(a, b) or covers(b, a) for a in writes for b in other_writes):
        return False
    if any(depends_on(read, written) for read in reads for written in other_writes):
        return False
    elsewhere = _apply(manifest, [other])
    if elsewhere is None:
        return False
    before, moved = slot_contents(manifest), slot_contents(elsewhere)
    if _under(writes, before) != _under(writes, moved):
        return False
    # The frame holds for one footprint: a resource that reads what the op
    # writes grows its cascade, and the op is judged on that footprint instead.
    if op_slots(op, elsewhere) != writes or op_reads(op, elsewhere) != reads:
        return False

    here, there = _apply(manifest, [op]), _apply(elsewhere, [op])

    assert (here is None) == (there is None), (
        f"{op.op} is refused in one manifest only, beside {other.op}"
    )
    if here is not None and there is not None:
        assert _under(writes, slot_contents(here)) == _under(
            writes, slot_contents(there)
        ), f"{other.op} changed what {op.op} writes"
    return True


#: A type removal beside a profile that indexes the edge its cascade removes:
#: the removal drops the edge's spec with the edge, whatever the profile holds.
PROFILE_OVER_A_CASCADED_EDGE = (
    _doc(
        vertices=[_type("person"), _type("city")],
        edges=[_edge("person", "city", "knows", properties=["note"])],
    ),
    {"op": "remove_vertices", "names": ["city"]},
    {
        "op": "set_db_profile",
        "profile": {
            "edge_specs": [
                {
                    "source": "person",
                    "target": "city",
                    "relation": "knows",
                    "indexes": [{"properties": ["note"]}],
                }
            ]
        },
    },
)


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_an_op_depends_only_on_what_it_reads(scope, data) -> None:
    """A change outside an op's reads and writes changes nothing the op does."""
    manifest, a, b = data.draw(_two_ops(scope))
    checked = sum(_reads_suffice(manifest, op, other) for op, other in ((a, b), (b, a)))
    if currently_in_test_context():
        event(f"orders checked={checked}")
    assume(checked)


@pytest.mark.parametrize(
    "case", _cases(("profile over a cascaded edge", PROFILE_OVER_A_CASCADED_EDGE))
)
def test_a_pinned_op_depends_only_on_what_it_reads(case) -> None:
    manifest, payload, other = case
    checked = _reads_suffice(
        GraphManifest.from_dict(manifest), _op(payload), _op(other)
    )

    assert checked, "the pinned case does not meet the law's premise"


def test_bindings_read_the_block_their_check_needs() -> None:
    """Bindings are checked against resources only once an ingestion block
    exists, so the op setting them is refused or not depending on that block:
    it reads what creating the block writes."""
    manifest = GraphManifest.from_dict(_doc(vertices=[_type("person")]))
    create = _op(
        {
            "op": "add_resources",
            "resources": [{"name": "feed", "pipeline": [{"vertex": "person"}]}],
        }
    )
    wire = _op(
        {
            "op": "set_bindings",
            "bindings": {
                "connectors": [
                    {"name": "files", "resource_name": "intake", "regex": "intake.*"}
                ],
                "resource_connector": [{"resource": "intake", "connector": "files"}],
            },
        }
    )

    assert any(
        depends_on(read, write)
        for read in op_reads(wire, manifest)
        for write in op_slots(create, manifest)
    )


def test_a_retraction_reads_the_pair_it_retracts() -> None:
    """An inverse declaration lapses with the edges of its pair, and retracting
    a lapsed one is refused: the retraction reads what removing those edges
    writes, even when the retracted relation has no edges of its own."""
    manifest = GraphManifest.from_dict(
        _doc(
            vertices=[_type("person"), _type("company")],
            edges=[_edge("person", "person", "knows")],
            inverses=[{"relation": "known_by", "inverse": "knows"}],
        )
    )
    retract = _op({"op": "retract_edge_inverses", "relations": ["known_by"]})
    remove = _op({"op": "remove_vertices", "names": ["person"]})

    assert any(
        depends_on(read, write)
        for read in op_reads(retract, manifest)
        for write in op_slots(remove, manifest)
    )


# ── an op does not rely on what an independent op spills into its writes ───


def _spill_is_guarded(
    manifest: GraphManifest, op: ManifestOp, other: ManifestOp
) -> bool:
    """*op* ignores what an independent *other* changed in its writes; ``False`` if no case.

    *other* writes nothing under *op*'s writes but can still change content
    there that names a slot it writes: removing a type drops a relation field's
    entry for the edge it removes. That is the case the read-frame law skips.
    An op that relied on such content would read the slot it names, so the two
    would not be independent (guarded spill). So *op* is refused in both
    manifests or in neither, and within its writes it commutes with *other*.
    """
    if not ops_independent(op, other, manifest):
        return False
    writes = op_slots(op, manifest)
    elsewhere = _apply(manifest, [other])
    if elsewhere is None:
        return False
    if _under(writes, slot_contents(manifest)) == _under(
        writes, slot_contents(elsewhere)
    ):
        return False

    here, there = _apply(manifest, [op]), _apply(elsewhere, [op])

    assert (here is None) == (there is None), (
        f"{op.op} is refused in one manifest only, after {other.op} changed "
        "what it writes"
    )
    if here is not None and there is not None:
        then_other = _apply(here, [other])
        assert then_other is not None, f"{other.op} is refused after {op.op} only"
        assert _under(writes, slot_contents(there)) == _under(
            writes, slot_contents(then_other)
        ), f"{op.op} relies on what {other.op} changed in its writes"
    return True


#: A property added to one edge of a relation, beside a type removal that drops
#: another edge of it, which has a property of that name and another type: the
#: relation's field entry for the dropped edge changes, and the op ignores it.
PROPERTY_BESIDE_A_DROPPED_EDGE_OF_ITS_RELATION = (
    _doc(
        vertices=[_type("person", "note"), _type("company", "note")],
        edges=[
            _edge("person", "person", "knows"),
            _edge(
                "company",
                "person",
                "knows",
                properties=[{"name": "note", "type": "INT"}],
            ),
        ],
    ),
    {
        "op": "add_edge_properties",
        "per_edge": [
            {
                **_edge("person", "person", "knows"),
                "properties": [{"name": "note", "type": "STRING"}],
            }
        ],
    },
    {"op": "remove_vertices", "names": ["company"]},
)
#: An index added beside a field removal that drops another index of the type.
INDEX_BESIDE_A_REMOVED_FIELD = (
    _doc(
        vertices=[_type("person", "since", "email")],
        db_profile={"vertex_indexes": {"person": [{"properties": ["since"]}]}},
    ),
    {"op": "add_vertex_indexes", "indexes": {"person": [{"properties": ["email"]}]}},
    {"op": "remove_vertex_properties", "removals": {"person": ["since"]}},
)
#: A type's parents set beside the removal of its old parent, which drops it
#: from the parents the op replaces.
PARENTS_BESIDE_A_REMOVED_PARENT = (
    _doc(
        vertices=[
            _type("company"),
            _type("agent"),
            _type("person", subclass_of=[{"vertex": "company"}]),
        ]
    ),
    {"op": "set_vertex_subclass_of", "subclass_of": {"person": [{"vertex": "agent"}]}},
    {"op": "remove_vertices", "names": ["company"]},
)


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_an_op_ignores_what_an_independent_op_spills_into_its_writes(
    scope, data
) -> None:
    """A change spilled into an op's writes by an op it is independent of is
    one the op does not rely on."""
    manifest, a, b = data.draw(_two_ops(scope))
    spilled = sum(
        _spill_is_guarded(manifest, op, other) for op, other in ((a, b), (b, a))
    )
    if currently_in_test_context():
        event(f"orders with spill={spilled}")


@pytest.mark.parametrize(
    "case",
    _cases(
        (
            "property beside a dropped edge of its relation",
            PROPERTY_BESIDE_A_DROPPED_EDGE_OF_ITS_RELATION,
        ),
        ("index beside a removed field", INDEX_BESIDE_A_REMOVED_FIELD),
        ("parents beside a removed parent", PARENTS_BESIDE_A_REMOVED_PARENT),
    ),
)
def test_a_pinned_op_ignores_what_an_independent_op_spills_into_its_writes(
    case,
) -> None:
    manifest, payload, other = case
    spilled = _spill_is_guarded(
        GraphManifest.from_dict(manifest), _op(payload), _op(other)
    )

    assert spilled, "the pinned case does not meet the law's premise"


# ── a split op's pieces ─────────────────────────────────────────────────────


@pytest.mark.parametrize("kind", [k for k in KINDS if k not in REFUSED_BY_APPLY])
@PER_KIND
@given(data=st.data())
def test_the_pieces_of_a_split_op_write_disjoint_slots(kind, data) -> None:
    """A piece is the op at one slot, so no two pieces write one slot."""
    manifest, op = data.draw(manifest_and_op(kind))
    _pieces_are_disjoint(manifest, op)


def _pieces_are_disjoint(manifest: GraphManifest, op: ManifestOp) -> None:
    pieces = split_by_slot(op, manifest)
    footprints = [op_slots(piece, manifest) for piece in pieces]
    if currently_in_test_context():
        event(f"{op.op} pieces={min(len(pieces), 3)}")

    for i, first in enumerate(footprints):
        for second in footprints[i + 1 :]:
            assert not any(
                covers(a, b) or covers(b, a) for a in first for b in second
            ), f"two pieces of {op.op} write one slot"


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_the_pieces_of_a_diffed_op_write_disjoint_slots(scope, data) -> None:
    """The same law over the differ's ops, which carry many slots each.

    A drawn op usually names one element; an op the differ emits names every
    element one kind of change reached, which is what a merge splits.
    """
    base, branch = data.draw(manifest_and_branch(**SCOPES[scope]))
    ops, _residue = diff_manifests_verified(base, branch)
    for op in ops:
        _pieces_are_disjoint(base, op)


# ── every aspect's lift ─────────────────────────────────────────────────────


@st.composite
def aspect_kits(draw: Any, name: str, owns: str | None = None) -> GraphManifest:
    """A small manifest an aspect lifts: a machine, perhaps its line, a resource.

    Kits share the type names, so their composition unions by name. Each has a
    resource of its own; with *owns*, its ``sync`` block owns that type (one
    owner per type, so two kits that compose own different types).
    """
    machine_fields = draw(st.sets(st.sampled_from(["status", "temp_c"])))
    machine: dict[str, Any] = {
        "name": "Machine",
        "properties": [
            {"name": "machine_id", "type": "STRING"},
            *(
                {"name": f, "type": "FLOAT" if f == "temp_c" else "STRING"}
                for f in sorted(machine_fields)
            ),
        ],
        "identity": ["machine_id"],
    }
    vertices: list[dict[str, Any]] = [machine]
    edges: list[dict[str, Any]] = []
    if owns == "Line" or draw(st.booleans()):
        vertices.append(
            {
                "name": "Line",
                "properties": [{"name": "line_id", "type": "STRING"}],
                "identity": ["line_id"],
            }
        )
        if draw(st.booleans()):
            edges.append(
                {"source": "Machine", "target": "Line", "relation": "installed_on"}
            )
    resource: dict[str, Any] = {
        "name": f"{name}_rows",
        "infer_edges": False,
        "pipeline": [
            {
                "vertex": v["name"],
                "from": {p["name"]: p["name"] for p in v["properties"]},
            }
            for v in vertices
        ],
    }
    if owns is not None:
        resource["sync"] = {"owns": owns}
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": name, "version": "1.0.0"},
                "graph": {
                    "vertex_config": {"vertices": vertices},
                    "edge_config": {"edges": edges},
                },
            },
            "ingestion_model": {"resources": [resource], "transforms": []},
        }
    )
    manifest.finish_init()
    return manifest


def _state_spec(manifest: GraphManifest, observed: bool) -> LiftSpec:
    """One rule, applied to each manifest: status is stateful, temp_c is measured."""
    fields = {
        f.name
        for f in manifest.require_schema().core_schema.vertex_config.properties(
            "Machine"
        )
    }
    return LiftSpec(
        stateful={"Machine": ["status"]} if "status" in fields else {},
        observed=["Machine"] if observed else [],
        measured={"Machine.temp_c": "Cel"} if "temp_c" in fields else {},
        provenance=False,
    )


def _lifter(aspect: str, observed: bool) -> Any:
    def lift(manifest: GraphManifest) -> GraphManifest:
        spec = _state_spec(manifest, observed) if aspect == "state" else LiftSpec()
        lifted = apply_evolution(
            manifest, plan_lift(manifest, spec, aspects=[aspect]), bump_version=False
        )
        lifted.finish_init()
        return lifted

    return lift


def _compose_kits(left: GraphManifest, right: GraphManifest) -> GraphManifest:
    return merge_manifests(left, right, UNION, bump_version=False)


ASPECTS_UNDER_LAW = ["state", "access", "sync", "aggregate"]

#: Both kits write Machine, which a maintained manifest gives one writer, so
#: the aggregate aspect's composition refuses on either path.
COMPOSING_ASPECTS = [a for a in ASPECTS_UNDER_LAW if a != "aggregate"]

#: The type each of two kits' resources owns: the sync aspect needs an owner,
#: and a composed manifest refuses two owners of one type.
OWNERS: dict[str, tuple[str | None, str | None]] = {
    "state": (None, None),
    "access": (None, None),
    "sync": ("Machine", "Line"),
    "aggregate": (None, None),
}


@pytest.mark.parametrize("aspect", ASPECTS_UNDER_LAW)
@LAWS
@given(data=st.data(), observed=st.booleans())
def test_lifting_an_aspect_twice_is_lifting_it_once(aspect, data, observed) -> None:
    lift = _lifter(aspect, observed)
    once = lift(data.draw(aspect_kits("slack", OWNERS[aspect][0])))

    assert manifest_hash(lift(once)) == manifest_hash(once)
    assert _vocabulary(lift(once).require_schema()) == _vocabulary(
        once.require_schema()
    )


@pytest.mark.parametrize("aspect", COMPOSING_ASPECTS)
@LAWS
@given(data=st.data(), observed=st.booleans())
def test_composing_then_lifting_an_aspect_is_lifting_then_composing(
    aspect, data, observed
) -> None:
    left_owns, right_owns = OWNERS[aspect]
    left = data.draw(aspect_kits("slack", left_owns))
    right = data.draw(aspect_kits("jira", right_owns))
    lift = _lifter(aspect, observed)
    composed_first = lift(_compose_kits(left, right))
    lifted_first = _compose_kits(lift(left), lift(right))

    assert _vocabulary(composed_first.require_schema()) == _vocabulary(
        lifted_first.require_schema()
    )


def test_every_aspect_but_provenance_is_under_these_laws() -> None:
    """Provenance has its own lift laws (``test_lift_laws``); the rest are here."""
    from graflo.architecture.evolution.aspects import ASPECTS

    assert set(ASPECTS) == {"provenance", *ASPECTS_UNDER_LAW}
