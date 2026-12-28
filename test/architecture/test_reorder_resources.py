"""``reorder_resources``: resources run in declaration order, so order is content."""

from __future__ import annotations

from typing import Any

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import ReorderResourcesOp, apply_evolution
from graflo.architecture.evolution.autogenerate import (
    RenameHints,
    diff_manifests_verified,
)
from graflo.architecture.evolution.footprint import ops_independent
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.architecture.evolution.inverse import INVERTERS
from graflo.architecture.evolution.merge3 import (
    ConflictResolution,
    merge_three_way,
    take_left,
    take_right,
)
from graflo.architecture.evolution.ops import (
    RemoveResourcesOp,
    RenameResourcesOp,
    ReplaceResourcesOp,
)
from graflo.architecture.refusal import OpRefusal


def _manifest(names: list[str], **vertex_of: str) -> GraphManifest:
    """Resources *names*, each producing ``item`` unless *vertex_of* says otherwise."""
    payload: dict[str, Any] = {
        "schema": {
            "metadata": {"name": "order"},
            "graph": {
                "vertex_config": {
                    "vertices": [
                        {"name": "item", "properties": ["id"], "identity": ["id"]},
                        {"name": "part", "properties": ["id"], "identity": ["id"]},
                    ]
                },
                "edge_config": {"edges": []},
            },
        },
        "ingestion_model": {
            "resources": [
                {"name": n, "pipeline": [{"vertex": vertex_of.get(n, "item")}]}
                for n in names
            ]
        },
    }
    manifest = GraphManifest.from_config(payload)
    manifest.finish_init()
    return manifest


def _names(manifest: GraphManifest) -> list[str]:
    return [r.name for r in manifest.require_ingestion_model().resources]


def _apply(manifest: GraphManifest, *ops: Any) -> GraphManifest:
    return apply_evolution(manifest, list(ops), bump_version=False)


def test_resource_order_changes_the_hash() -> None:
    assert manifest_hash(_manifest(["a", "b"])) != manifest_hash(_manifest(["b", "a"]))


def test_reorder_puts_the_named_resources_in_order() -> None:
    out = _apply(_manifest(["a", "b", "c"]), ReorderResourcesOp(order=["c", "a", "b"]))
    assert _names(out) == ["c", "a", "b"]


def test_unnamed_resources_keep_their_positions() -> None:
    out = _apply(_manifest(["a", "x", "b", "y"]), ReorderResourcesOp(order=["b", "a"]))
    assert _names(out) == ["b", "x", "a", "y"]


def test_an_unknown_resource_is_refused() -> None:
    with pytest.raises(OpRefusal, match="unknown resources"):
        _apply(_manifest(["a", "b"]), ReorderResourcesOp(order=["a", "z"]))


def test_a_name_listed_twice_is_refused() -> None:
    with pytest.raises(ValueError, match="once"):
        ReorderResourcesOp(order=["a", "a"])


def test_the_inverse_restores_the_order() -> None:
    before = _manifest(["a", "x", "b", "c"])
    op = ReorderResourcesOp(order=["c", "b", "a"])
    inverse = INVERTERS["reorder_resources"](op, before)
    restored = _apply(_apply(before, op), inverse)
    assert _names(restored) == ["a", "x", "b", "c"]
    assert manifest_hash(restored) == manifest_hash(before)


def test_the_differ_expresses_a_reorder() -> None:
    base, target = _manifest(["a", "b", "c"]), _manifest(["c", "a", "b"])
    ops, warnings = diff_manifests_verified(base, target)
    assert [op.op for op in ops] == ["reorder_resources"]
    assert warnings == []


def test_the_differ_places_an_added_resource() -> None:
    base, target = _manifest(["a", "c"]), _manifest(["a", "b", "c"])
    ops, warnings = diff_manifests_verified(base, target)
    assert [op.op for op in ops] == ["add_resources", "reorder_resources"]
    assert warnings == []
    assert _names(_apply(base, *ops)) == ["a", "b", "c"]


def test_an_insertion_merges_with_an_edit_of_a_resource_it_moves() -> None:
    base = _manifest(["a", "b", "c"])
    left = _manifest(["a", "d", "b", "c"])
    right = _manifest(["a", "b", "c"], b="part")
    merged, result = merge_three_way(base, left, right)
    assert result.conflicts == []
    assert merged is not None
    assert manifest_hash(merged) == manifest_hash(
        _manifest(["a", "d", "b", "c"], b="part")
    )


def test_a_reorder_conflicts_with_removing_a_resource_it_names() -> None:
    merged, result = merge_three_way(
        _manifest(["a", "b", "c"]), _manifest(["c", "b", "a"]), _manifest(["a", "c"])
    )
    assert merged is None
    assert [list(c.slot) for c in result.conflicts] == [["resource-name", "b"]]


def test_a_reorder_depends_on_the_names_not_the_pipelines() -> None:
    base = _manifest(["a", "b", "c"])
    reorder = ReorderResourcesOp(order=["c", "b", "a"])
    edited = ReplaceResourcesOp(
        resources=[{"name": "b", "pipeline": [{"vertex": "part"}]}]
    )
    assert ops_independent(reorder, edited, base)
    assert not ops_independent(reorder, RenameResourcesOp(renames={"b": "bb"}), base)
    assert not ops_independent(reorder, RemoveResourcesOp(names=["b"]), base)


# ── the order of a three-way merge ─────────────────────────────────────────


def _merged_either_way(
    base: GraphManifest,
    one: GraphManifest,
    other: GraphManifest,
    hints: RenameHints | None = None,
) -> list[str]:
    """The run order of the clean merge, the same whichever side is left, and
    what its ops give. *hints* are the renames *other* made."""
    orders = []
    for (left, left_hints), (right, right_hints) in (
        ((one, None), (other, hints)),
        ((other, hints), (one, None)),
    ):
        merged, result = merge_three_way(
            base, left, right, left_hints=left_hints, right_hints=right_hints
        )
        assert merged is not None, result.conflicts
        assert manifest_hash(_apply(base, *result.ops)) == result.merged_hash
        assert manifest_hash(merged) == result.merged_hash
        orders.append(_names(merged))
    assert orders[0] == orders[1]
    return orders[0]


@pytest.mark.parametrize(
    ("base", "one", "other", "merged"),
    [
        pytest.param("r", "r x", "r y", "r x y", id="each appends one"),
        pytest.param("r", "r x2 x1", "r m", "r m x2 x1", id="a side's order is kept"),
        pytest.param("r s", "x r s", "r s y", "x r s y", id="one in front, one last"),
        pytest.param("r s", "r z s", "r s a", "r z s a", id="one between, one last"),
        pytest.param("r", "r x y", "r x z y", "r x z y", id="one more between shared"),
        pytest.param("r s", "s r", "r s b a", "s r b a", id="a reorder and additions"),
        pytest.param("r s", "x r s", "r s x y", "x r s y", id="a shared one placed"),
        pytest.param("r s", "r", "r s y", "r y", id="a removal and an addition"),
        pytest.param("r", "r x2 x1", "r", "r x2 x1", id="one side changed nothing"),
        pytest.param("r s", "x s r", "r s", "x s r", id="reordered, other unchanged"),
    ],
)
def test_a_merge_keeps_the_order_each_side_wrote(
    base: str, one: str, other: str, merged: str
) -> None:
    start, left, right = (_manifest(names.split()) for names in (base, one, other))
    assert _merged_either_way(start, left, right) == merged.split()


def test_a_merge_orders_a_renamed_resource_by_where_it_was() -> None:
    base = _manifest(["r", "s"])
    rename = RenameResourcesOp(renames={"r": "q"})
    renamed = _apply(_manifest(["r", "s", "y"]), rename)
    order = _merged_either_way(
        base,
        _manifest(["r", "s", "x"]),
        renamed,
        RenameHints.from_ops([rename], base=base),
    )
    assert order == ["q", "s", "x", "y"]


def test_a_resource_added_under_a_name_the_other_side_renamed_away_conflicts() -> None:
    base = _manifest(["r", "s"])
    rename = RenameResourcesOp(renames={"r": "q"})
    merged, _ = merge_three_way(
        base,
        _manifest(["r", "s", "q"]),
        _apply(base, rename),
        right_hints=RenameHints.from_ops([rename], base=base),
    )
    assert merged is None


def test_opposite_orders_of_shared_additions_conflict() -> None:
    base = _manifest(["r"])
    one, other = _manifest(["r", "x", "y"]), _manifest(["r", "y", "z", "x"])
    for left, right in ((one, other), (other, one)):
        merged, result = merge_three_way(base, left, right)
        assert merged is None
        (conflict,) = result.conflicts
        assert conflict.slot == ["resource-order"]
        assert conflict.left_ops and conflict.right_ops


@pytest.mark.parametrize(
    ("swapped", "take", "order"),
    [
        (False, take_left, ["r", "x", "y", "z"]),
        (True, take_right, ["r", "x", "y", "z"]),
        (False, take_right, ["r", "y", "z", "x"]),
        (True, take_left, ["r", "y", "z", "x"]),
    ],
)
def test_a_decision_settles_the_order_of_shared_additions(
    swapped: bool, take: Any, order: list[str]
) -> None:
    base = _manifest(["r"])
    sides = [_manifest(["r", "x", "y"]), _manifest(["r", "y", "z", "x"])]
    left, right = reversed(sides) if swapped else sides
    _, result = merge_three_way(base, left, right)
    merged, result = merge_three_way(
        base, left, right, resolutions=[take(result.conflicts[0])]
    )
    assert merged is not None
    assert _names(merged) == order
    assert manifest_hash(_apply(base, *result.ops)) == result.merged_hash


def test_an_order_written_as_the_decision_is_applied() -> None:
    base = _manifest(["r", "s"])
    one, other = _manifest(["s", "r", "x"]), _manifest(["r", "a", "s"])
    decision = ConflictResolution(
        slot=["resource-order"], ops=[ReorderResourcesOp(order=["x", "s", "a", "r"])]
    )
    for left, right in ((one, other), (other, one)):
        merged, _ = merge_three_way(base, left, right, resolutions=[decision])
        assert merged is not None
        assert _names(merged) == ["x", "s", "a", "r"]


_BASE = ["r", "s"]


@st.composite
def _branches(draw: st.DrawFn) -> list[str]:
    """``_BASE`` with resources added anywhere, and at times put in another order."""
    order = list(_BASE)
    for name in draw(st.lists(st.sampled_from("abxyz"), unique=True, max_size=3)):
        at = len(order) if draw(st.booleans()) else draw(st.integers(0, len(order)))
        order.insert(at, name)
    return list(draw(st.permutations(order))) if draw(st.integers(0, 3)) == 0 else order


def _merged_names(
    base: list[str], left: list[str] | None, right: list[str] | None
) -> list[str] | None:
    """The run order of the merge; ``None`` when it, or one it builds on, conflicts."""
    if left is None or right is None:
        return None
    merged, _ = merge_three_way(_manifest(base), _manifest(left), _manifest(right))
    return None if merged is None else _names(merged)


def _within(order: list[str], names: list[str]) -> list[str]:
    return [name for name in order if name in names]


@given(left=_branches(), right=_branches())
def test_a_merged_order_does_not_depend_on_which_side_is_left(
    left: list[str], right: list[str]
) -> None:
    merged = _merged_names(_BASE, left, right)
    assert merged == _merged_names(_BASE, right, left)
    assume(merged is not None)
    assert merged is not None
    if _within(right, _BASE) == _BASE:
        added = [name for name in left if name not in _BASE]
        assert _within(merged, added) == added
    assert _merged_names(_BASE, left, _BASE) == left


@given(one=_branches(), two=_branches(), three=_branches())
def test_merged_orders_associate_unless_two_branches_add_one_resource(
    one: list[str], two: list[str], three: list[str]
) -> None:
    added = [set(order) - set(_BASE) for order in (one, two, three)]
    assume(not (added[0] & added[1] | added[1] & added[2] | added[0] & added[2]))
    assert _merged_names(_BASE, _merged_names(_BASE, one, two), three) == _merged_names(
        _BASE, one, _merged_names(_BASE, two, three)
    )
