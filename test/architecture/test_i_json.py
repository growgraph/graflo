"""A manifest or an op holding a value outside I-JSON is refused when it is read."""

from __future__ import annotations

from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.codec import op_from_dict
from graflo.architecture.evolution.hashing import manifest_hash

REFUSED = [
    2**53,
    -(2**60),
    1e20,
    float("nan"),
    float("inf"),
    "a\ud800",
    {"k": [2**53]},
    {"a\ud800": 1},
]
ACCEPTED = [2**53 - 1, -(2**53) + 1, 1e21, 6.02214076e23, 0.1, "é😀", {"k": [True]}]


def _manifest(value: Any) -> dict[str, Any]:
    """*value* as a transform parameter, which the contract leaves free-form."""
    return {
        "ingestion_model": {
            "transforms": [
                {
                    "name": "cut",
                    "function": "normalized_key",
                    "params": {"at": value},
                    "input": ["a"],
                    "output": ["b"],
                }
            ],
            "resources": [{"name": "r", "pipeline": [{"vertex": "V"}]}],
        }
    }


def _op(value: Any) -> dict[str, Any]:
    return {
        "op": "set_db_profile",
        "profile": {"default_property_values": {"vertices": {"V": {"p": value}}}},
    }


@pytest.mark.parametrize("value", REFUSED, ids=ascii)
def test_a_value_outside_i_json_is_refused_at_load(value: Any) -> None:
    with pytest.raises(ValueError, match="params.at"):
        GraphManifest.from_dict(_manifest(value))
    with pytest.raises(ValueError, match="profile.default_property_values"):
        op_from_dict(_op(value))


@pytest.mark.parametrize("value", ACCEPTED, ids=ascii)
def test_an_i_json_value_loads_and_hashes(value: Any) -> None:
    assert manifest_hash(GraphManifest.from_dict(_manifest(value)))
    assert op_from_dict(_op(value))
