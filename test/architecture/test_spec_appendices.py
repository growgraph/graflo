"""The canonical form follows the GSTL specification.

``spec_appendix/`` holds a copy of the specification's Appendices A (defaults)
and B (list order). A member equal to its default is left out of the canonical
form, and a ``sorted`` array is ordered, so code that drifts from either table
computes other hashes under the same ``CANON_VERSION``. A failure here means the
contract changed: change the specification with it (a new canonical version when
an existing entry moved), then copy its appendices here.
"""

from __future__ import annotations

import json
import pathlib
import typing
from typing import Annotated, Any, Literal

import pytest

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.bindings.connectors import (
    PaginationRequestConfig,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.canonicalize import (
    CANON_VERSION,
    DISCRIMINATOR_NAMES,
    canonical_op_payload,
    canonical_payload,
    is_discriminator,
)
from graflo.architecture.evolution.ops import ManifestOp, SetEdgeDirectedOp
from graflo.architecture.evolution.spec_tables import (
    contract_models,
    defaults_table,
    list_order_table,
)

APPENDIX = pathlib.Path(__file__).parent / "spec_appendix"


def _differences(
    spec: dict[str, Any], code: dict[str, Any], path: str = ""
) -> list[str]:
    out = []
    for key in sorted(spec.keys() | code.keys()):
        where = f"{path}.{key}" if path else key
        left, right = spec.get(key, "<absent>"), code.get(key, "<absent>")
        if isinstance(left, dict) and isinstance(right, dict):
            out += _differences(left, right, where)
        elif left != right:
            out.append(f"{where}: spec {left!r}, code {right!r}")
    return out


@pytest.mark.parametrize(
    ("file", "derive"),
    [("A-defaults.json", defaults_table), ("B-list-order.json", list_order_table)],
    ids=["appendix-a", "appendix-b"],
)
def test_the_contract_matches_the_specification(file: str, derive: Any) -> None:
    spec = json.loads((APPENDIX / file).read_text(encoding="utf-8"))
    assert spec["canon"] == CANON_VERSION
    drift = _differences(spec, derive(contract_models()))
    assert not drift, f"{file} disagrees with the code:\n" + "\n".join(drift[:40])


# ── the omission rule (spec §6.2) ───────────────────────────────────────────


def _manifest(**schema: Any) -> GraphManifest:
    return GraphManifest.from_dict(
        {
            "schema": {
                "metadata": {"name": "m"},
                "core_schema": {
                    "vertex_config": {
                        "vertices": [{"name": "a", "properties": ["id"]}]
                    },
                    **schema,
                },
            }
        }
    )


def test_a_member_equal_to_its_default_is_left_out() -> None:
    """``edge_config`` is required, so it stays; its empty ``edges`` goes."""
    core = canonical_payload(_manifest(edge_config={"edges": []}))["schema"][
        "core_schema"
    ]
    assert core["edge_config"] == {}


def test_null_is_kept_where_the_default_is_not_null() -> None:
    payload = canonical_payload(PaginationRequestConfig(limit_param=None))
    assert payload == {"limit_param": None}


def test_a_discriminator_is_kept_at_its_default() -> None:
    payload = canonical_op_payload(
        SetEdgeDirectedOp.model_validate(
            {
                "op": "set_edge_directed",
                "edges": [{"source": "a", "target": "a"}],
                "directed": False,
            }
        )
    )
    assert payload["op"] == "set_edge_directed"


# ── discriminators ──────────────────────────────────────────────────────────


def _discriminators(annotation: Any) -> set[str]:
    found: set[str] = set()
    if typing.get_origin(annotation) is Annotated:
        for meta in annotation.__metadata__:
            name = getattr(meta, "discriminator", None)
            if isinstance(name, str):
                found.add(name)
    for argument in typing.get_args(annotation):
        found |= _discriminators(argument)
    return found


def test_the_discriminator_names_are_those_of_the_unions() -> None:
    """Every union is discriminated by a name the omission rule keeps."""
    used = _discriminators(ManifestOp)
    for model in contract_models():
        for info in model.model_fields.values():
            if isinstance(info.discriminator, str):
                used.add(info.discriminator)
            used |= _discriminators(info.annotation)
    assert used == DISCRIMINATOR_NAMES


def test_only_a_single_literal_under_a_discriminator_name_is_one() -> None:
    class Probe(ConfigBaseModel):
        type: Literal["x"] = "x"
        mode: Literal["a", "b"] = "a"
        op: str = "y"

    fields = Probe.model_fields
    assert is_discriminator(fields["type"], "type")
    assert not is_discriminator(fields["mode"], "mode")
    assert not is_discriminator(fields["op"], "op")
