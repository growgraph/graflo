"""Merging vertex types merges their profile indexes: one copy each, one definition."""

from __future__ import annotations

from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import MergeVerticesOp, apply_evolution
from graflo.architecture.refusal import OpRefusal


def _manifest(indexes: dict[str, list[dict[str, Any]]], **person: Any) -> GraphManifest:
    return GraphManifest.from_dict(
        {
            "schema": {
                "metadata": {"name": "m"},
                "core_schema": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "person",
                                "properties": ["id", "email"],
                                "identity": ["id"],
                                **person,
                            },
                            {
                                "name": "company",
                                "properties": ["id", "email"],
                                "identity": ["id"],
                            },
                        ]
                    },
                    "edge_config": {"edges": []},
                },
                "db_profile": {"vertex_indexes": indexes},
            }
        }
    )


def _merged(manifest: GraphManifest) -> GraphManifest:
    return apply_evolution(
        manifest,
        [MergeVerticesOp(sources=["person"], into="company")],
        bump_version=False,
    )


def _indexes(manifest: GraphManifest, vertex: str) -> list[tuple[list[str], bool]]:
    profile = manifest.require_schema().db_profile
    return [(list(ix.properties), ix.unique) for ix in profile.vertex_indexes[vertex]]


def test_an_index_both_types_carry_is_kept_once() -> None:
    email = {"properties": ["email"]}

    merged = _merged(_manifest({"person": [email], "company": [email]}))

    assert _indexes(merged, "company") == [(["email"], False)]


def test_a_secondary_identity_s_lookup_index_is_kept_once() -> None:
    manifest = _manifest(
        {}, secondary_identities=[{"name": "email_key", "properties": ["email"]}]
    )

    merged = _merged(manifest)

    assert _indexes(merged, "company") == [(["email"], False)]


def test_an_index_stated_two_ways_is_refused() -> None:
    manifest = _manifest(
        {
            "person": [{"properties": ["email"], "unique": True}],
            "company": [{"properties": ["email"], "unique": False}],
        }
    )

    with pytest.raises(OpRefusal, match="Conflicting index") as refused:
        _merged(manifest)

    assert refused.value.check == "definition-conflict"
