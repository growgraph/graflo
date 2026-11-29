"""``reorder_resources``: resources run in declaration order, so order is content."""

from __future__ import annotations

from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import ReorderResourcesOp, apply_evolution
from graflo.architecture.evolution.autogenerate import diff_manifests_verified
from graflo.architecture.evolution.footprint import ops_independent
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.architecture.evolution.inverse import INVERTERS
from graflo.architecture.evolution.merge3 import merge_three_way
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
