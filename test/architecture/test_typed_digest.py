"""A digest identity hashes typed values: every property it reads declares a type.

Rendering per type is checked by the specification's identity vectors
(``test_spec_vectors.py``); these tests cover what declares the types.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    AlignmentConflictError,
    MergeManifestsOp,
    merge_manifests,
)
from graflo.architecture.schema.coerce import CoercionError
from graflo.architecture.schema.identity_digest import compute_vertex_identity
from graflo.architecture.schema.vertex import PropertyType, Vertex
from graflo.db.identity_inference import digest_property_types

UNION = Path(__file__).resolve().parents[2] / "examples" / "20-manifest-union"


def _vertex(ptype: str) -> Vertex:
    return Vertex.model_validate(
        {
            "name": "Part",
            "properties": [{"name": "code", "type": ptype}],
            "hash_identity_properties": ["code"],
        }
    )


def test_text_and_number_of_an_int_key_one_vertex() -> None:
    vertex = _vertex("INT")
    assert compute_vertex_identity({"code": "7"}, vertex) == compute_vertex_identity(
        {"code": 7}, vertex
    )


def test_a_key_is_taken_of_the_text_its_type_gives() -> None:
    def key(value: Any, ptype: str) -> str | None:
        return compute_vertex_identity({"code": value}, _vertex(ptype))

    assert key("7", "INT") == key(7.0, "FLOAT") == key("7", "STRING")
    assert key("7.0", "INT") != key("7.0", "STRING")
    assert key("yes", "BOOL") == key("true", "STRING")


def test_a_value_is_refused_whichever_required_property_is_missing() -> None:
    vertex = Vertex.model_validate(
        {
            "name": "Part",
            "properties": [
                {"name": "a", "type": "STRING"},
                {"name": "b", "type": "INT"},
            ],
            "identity_funnel": {"branches": [{"id": "ab", "properties": ["a", "b"]}]},
        }
    )
    with pytest.raises(CoercionError):
        compute_vertex_identity({"b": "x"}, vertex)


def test_white_space_alone_gives_no_identity() -> None:
    assert compute_vertex_identity({"code": "  "}, _vertex("STRING")) is None


def _member(name: str, *, untype: str | None = None) -> GraphManifest:
    document: dict[str, Any] = yaml.safe_load((UNION / name).read_text())
    for vertex in document["schema"]["graph"]["vertex_config"]["vertices"]:
        for prop in vertex["properties"]:
            if isinstance(prop, dict) and prop["name"] == untype:
                del prop["type"]
    return GraphManifest.from_config(document)


def test_the_merge_types_its_derived_key() -> None:
    op = MergeManifestsOp.model_validate(
        yaml.safe_load((UNION / "merge.yaml").read_text())
    )
    merged = merge_manifests(
        _member("manifest_maintenance.yaml"), _member("manifest_sensors.yaml"), op
    )
    machine = merged.require_schema().core_schema.vertex_config["Machine"]
    types = {p.name: p.type for p in machine.properties}
    assert types["match_key"] == PropertyType.STRING


def test_an_untyped_member_key_makes_the_merge_refuse() -> None:
    op = MergeManifestsOp.model_validate(
        yaml.safe_load((UNION / "merge.yaml").read_text())
    )
    with pytest.raises(AlignmentConflictError, match="asset_id.*declared type"):
        merge_manifests(
            _member("manifest_maintenance.yaml", untype="asset_id"),
            _member("manifest_sensors.yaml"),
            op,
        )


def test_inference_types_a_proposed_key_from_its_samples() -> None:
    typed = digest_property_types(
        [{"name": "code"}],
        ["code", "slug"],
        samples=[{"code": 7, "slug": "a"}, {"code": 8, "slug": "b"}],
    )
    assert {p["name"]: p["type"] for p in typed} == {
        "code": PropertyType.INT,
        "slug": PropertyType.STRING,
    }


def test_inference_without_samples_types_a_key_string() -> None:
    typed = digest_property_types([], ["code"])
    assert typed == [{"name": "code", "type": PropertyType.STRING}]
