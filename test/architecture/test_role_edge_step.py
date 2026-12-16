"""An edge step that names an endpoint by role casts as the static form naming it by match."""

from __future__ import annotations

from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest

VERTICES = [
    {"name": "a", "properties": ["id"], "identity": ["id"]},
    {"name": "b", "properties": ["id"], "identity": ["id"]},
]
EDGES = [{"source": "a", "target": "b", "relation": "r", "properties": ["since"]}]

#: Two `b`s per row, under two roles: a match on the role keeps one.
TARGETS = [
    {"vertex": "b", "from": {"id": "b_id"}, "role": "yes"},
    {"vertex": "b", "from": {"id": "c_id"}, "role": "no"},
]
OWN = {"vertex": "a", "role": "self"}
NESTED = {"descend": {"key": "inner", "pipeline": [OWN]}}

STATIC = {"from": "a", "to": "b", "relation": "r", "match_source": "self"}
ROLE = {"source_role": "self", "to": "b", "relation": "r"}


def _edges(pipeline: list[dict], doc: dict[str, Any]) -> list[tuple]:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "t"},
                "graph": {
                    "vertex_config": {"vertices": VERTICES},
                    "edge_config": {"edges": EDGES},
                },
            },
            "ingestion_model": {
                "resources": [{"name": "r", "pipeline": pipeline, "infer_edges": False}]
            },
        }
    )
    manifest.finish_init()
    resource = manifest.require_ingestion_model().fetch_resource("r")
    entities = resource.cast_document(doc).entities
    return [
        (dict(s), dict(t), dict(p or {}))
        for s, t, p in entities.get(("a", "b", "r"), [])
    ]


@pytest.mark.parametrize(
    ("own", "doc"),
    [
        pytest.param(OWN, {"id": 1, "b_id": 2, "c_id": 3, "since": 2020}, id="own"),
        pytest.param(
            NESTED, {"b_id": 2, "c_id": 3, "inner": {"id": 1}}, id="nested object"
        ),
        pytest.param(
            NESTED,
            {"b_id": 2, "c_id": 3, "inner": [{"id": 1}, {"id": 4}]},
            id="nested list",
        ),
    ],
)
def test_a_role_step_casts_as_its_static_form(own: dict, doc: dict) -> None:
    """Declared properties written, the step's own match kept, a nested role found."""
    static = _edges([own, *TARGETS, {"edge": {**STATIC, "match_target": "yes"}}], doc)
    role = _edges([own, *TARGETS, {"edge": {**ROLE, "match_target": "yes"}}], doc)

    assert static
    assert role == static


def test_a_role_step_writes_the_edge_s_declared_properties() -> None:
    doc = {"id": 1, "b_id": 2, "c_id": 3, "since": 2020}
    role = _edges([OWN, *TARGETS, {"edge": {**ROLE, "match_target": "yes"}}], doc)

    assert role == [({"id": 1}, {"id": 2}, {"since": 2020})]


def test_inferred_edges_from_a_list_to_roles_pair_every_item_with_every_role() -> None:
    """A list on one side and roles on the other branch over different keys."""
    doc = {"b_id": 2, "c_id": 3, "inner": [{"id": 1}, {"id": 4}]}
    manifest_pipeline = [NESTED, *TARGETS]
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "t"},
                "graph": {
                    "vertex_config": {"vertices": VERTICES},
                    "edge_config": {"edges": EDGES},
                },
            },
            "ingestion_model": {
                "resources": [{"name": "r", "pipeline": manifest_pipeline}]
            },
        }
    )
    manifest.finish_init()
    resource = manifest.require_ingestion_model().fetch_resource("r")
    edges = resource.cast_document(doc).entities[("a", "b", "r")]

    assert sorted((s["id"], t["id"]) for s, t, _ in edges) == [
        (1, 2),
        (1, 3),
        (4, 2),
        (4, 3),
    ]
