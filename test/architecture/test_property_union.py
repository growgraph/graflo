"""Property union (spec §5.6) is commutative, and a fold of properties is their union."""

from __future__ import annotations

from typing import Any

import pytest

from graflo.architecture.contract import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.canonicalize import canonical_payload
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.architecture.evolution.ops import (
    RenameEdgePropertiesOp,
    RenameVertexPropertiesOp,
)
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.semantics import union_descriptions
from graflo.architecture.schema.vertex import (
    Property,
    PropertyMergeConflict,
    merge_properties,
)

IRI = "https://example.org/"

PAIRS: list[Any] = [
    pytest.param(
        {"name": "x", "description": "Second.\n\nFirst."},
        {"name": "x", "description": "Third.\n\nFirst."},
        id="descriptions",
    ),
    pytest.param(
        {"name": "x", "type": "INT"},
        {"name": "x", "description": "A count."},
        id="one side typed",
    ),
    pytest.param(
        {
            "name": "x",
            "semantics": {"exact_match": [f"{IRI}b", f"{IRI}a"], "unit": "kg"},
        },
        {
            "name": "x",
            "semantics": {"exact_match": [f"{IRI}c", f"{IRI}a"], "label": "mass"},
        },
        id="semantics",
    ),
    pytest.param(
        {"name": "x", "match": {"normalizer": "label_v1"}},
        {"name": "x", "type": "STRING"},
        id="match on one side",
    ),
]


@pytest.mark.parametrize(("left", "right"), PAIRS)
def test_the_union_does_not_depend_on_the_order(
    left: dict[str, Any], right: dict[str, Any]
) -> None:
    a, b = Property.model_validate(left), Property.model_validate(right)
    assert canonical_payload(merge_properties(a, b, owner="v")) == canonical_payload(
        merge_properties(b, a, owner="v")
    )


def test_description_parts_are_kept_once_in_code_point_order() -> None:
    assert union_descriptions("B.\n\nA.", "C.\n\nA.") == "A.\n\nB.\n\nC."


@pytest.mark.parametrize(
    ("left", "right"),
    [("B.\n\nA.", None), (None, "B.\n\nA."), ("B.\n\nA.", "B.\n\nA.")],
)
def test_one_description_or_two_equal_ones_carry_as_written(
    left: str | None, right: str | None
) -> None:
    assert union_descriptions(left, right) == "B.\n\nA."


def test_a_member_without_a_rule_must_agree() -> None:
    a = Property.model_validate(
        {"name": "x", "type": "LIST", "item_type": "STRING", "strict": True}
    )
    b = Property.model_validate(
        {"name": "x", "type": "LIST", "item_type": "STRING", "strict": False}
    )
    with pytest.raises(PropertyMergeConflict, match="strict True vs False"):
        merge_properties(a, b, owner="v")


def _manifest(properties: list[Any], edge_properties: list[Any]) -> GraphManifest:
    return GraphManifest.from_dict(
        {
            "schema": {
                "metadata": {"name": "m"},
                "core_schema": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "person",
                                "properties": properties,
                                "identity": ["id"],
                            },
                            {"name": "company", "properties": ["id"]},
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {
                                "source": "person",
                                "target": "company",
                                "relation": "works_at",
                                "properties": edge_properties,
                            }
                        ]
                    },
                },
            }
        }
    )


FIRST = {"name": "first", "type": "STRING", "description": "Given name."}
LAST = {"name": "last", "description": "Family name."}


def test_a_vertex_fold_is_a_function_of_the_manifest_hash() -> None:
    one = _manifest(["id", FIRST, LAST], [])
    other = _manifest(["id", LAST, FIRST], [])
    assert manifest_hash(one) == manifest_hash(other)
    op = RenameVertexPropertiesOp(
        renames={"person": {"first": "full_name", "last": "full_name"}}
    )
    folded_one, folded_other = (
        apply_evolution(one, [op]),
        apply_evolution(other, [op]),
    )
    assert manifest_hash(folded_one) == manifest_hash(folded_other)
    (full_name,) = [
        p
        for p in folded_one.require_schema()
        .core_schema.vertex_config["person"]
        .properties
        if p.name == "full_name"
    ]
    assert full_name.type == "STRING"
    assert full_name.description == "Family name.\n\nGiven name."


def test_an_edge_fold_is_a_function_of_the_manifest_hash() -> None:
    one = _manifest(["id"], [FIRST, LAST])
    other = _manifest(["id"], [LAST, FIRST])
    op = RenameEdgePropertiesOp(
        renames={"works_at": {"first": "full_name", "last": "full_name"}}
    )
    assert manifest_hash(apply_evolution(one, [op])) == manifest_hash(
        apply_evolution(other, [op])
    )


def test_a_fold_of_disagreeing_types_is_a_definition_conflict() -> None:
    manifest = _manifest(["id", FIRST, {**LAST, "type": "INT"}], [])
    op = RenameVertexPropertiesOp(
        renames={"person": {"first": "full_name", "last": "full_name"}}
    )
    with pytest.raises(OpRefusal, match="their definitions disagree") as info:
        apply_evolution(manifest, [op])
    assert info.value.check == "definition-conflict"
    assert info.value.subjects == ("person.full_name",)
