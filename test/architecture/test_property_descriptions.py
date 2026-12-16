"""Describing a property: ``set_property_descriptions``, its inverse, and the differ."""

from __future__ import annotations

from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    SetPropertyDescriptionsOp,
    apply_evolution,
    invert_ops,
)
from graflo.architecture.evolution.autogenerate import diff_manifests_verified
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.architecture.evolution.merge3 import merge_three_way
from graflo.architecture.refusal import OpRefusal

_KNOWS = {"source": "person", "target": "company", "relation": "knows"}


def _manifest(
    person_name: str | None = None, weight: str | None = None
) -> GraphManifest:
    def prop(name: str, description: str | None) -> dict[str, Any]:
        return {"name": name, **({"description": description} if description else {})}

    manifest = GraphManifest.from_dict(
        {
            "schema": {
                "metadata": {"name": "described"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "person",
                                "properties": ["id", prop("name", person_name)],
                                "identity": ["id"],
                            },
                            {
                                "name": "company",
                                "properties": ["id"],
                                "identity": ["id"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": [{**_KNOWS, "properties": [prop("weight", weight)]}]
                    },
                },
            }
        }
    )
    manifest.finish_init()
    return manifest


def _describe(**targets: Any) -> SetPropertyDescriptionsOp:
    return SetPropertyDescriptionsOp.model_validate({"targets": list(targets.values())})


def _descriptions(manifest: GraphManifest) -> tuple[str | None, str | None]:
    core = manifest.require_schema().core_schema
    name = next(f for f in core.vertex_config["person"].properties if f.name == "name")
    weight = core.edge_config.edges[0].properties[0]
    return name.description, weight.description


def test_a_vertex_and_an_edge_property_are_described_and_restored() -> None:
    base = _manifest()
    op = _describe(
        name={"vertex": "person", "property": "name", "description": "Full name."},
        weight={**_KNOWS, "property": "weight", "description": "How well."},
    )

    out = apply_evolution(base, [op], bump_version=False)
    assert _descriptions(out) == ("Full name.", "How well.")

    inverses, missing = invert_ops([op], manifest=base)
    assert missing == []
    undone = apply_evolution(out, inverses, bump_version=False)
    assert manifest_hash(undone) == manifest_hash(base)


def test_none_clears_a_description() -> None:
    out = apply_evolution(
        _manifest("Full name."),
        [_describe(name={"vertex": "person", "property": "name", "description": None})],
        bump_version=False,
    )
    assert _descriptions(out) == (None, None)


@pytest.mark.parametrize(
    ("target", "message"),
    [
        ({"vertex": "nobody", "property": "name"}, "unknown vertices"),
        ({"vertex": "person", "property": "email"}, "unknown properties"),
        ({**_KNOWS, "relation": "likes", "property": "weight"}, "unknown edges"),
    ],
)
def test_an_unknown_target_is_refused(target: dict[str, Any], message: str) -> None:
    with pytest.raises(OpRefusal, match=message):
        apply_evolution(_manifest(), [_describe(one={**target, "description": "x"})])


@pytest.mark.parametrize(
    ("before", "after"),
    [((None, None), ("Full name.", None)), ((None, "How well."), (None, None))],
    ids=["vertex property", "edge property cleared"],
)
def test_the_differ_expresses_a_described_property(
    before: tuple[str | None, str | None], after: tuple[str | None, str | None]
) -> None:
    base, target = _manifest(*before), _manifest(*after)
    ops, warnings = diff_manifests_verified(base, target)
    assert warnings == []
    assert [op.op for op in ops] == ["set_property_descriptions"]
    applied = apply_evolution(base, ops, bump_version=False, finish_init=False)
    assert manifest_hash(applied) == manifest_hash(target)


def test_two_sides_describing_different_properties_merge() -> None:
    base = _manifest()
    merged, result = merge_three_way(
        base, _manifest(person_name="Full name."), _manifest(weight="How well.")
    )
    assert not result.conflicts
    assert merged is not None
    assert _descriptions(merged) == ("Full name.", "How well.")
