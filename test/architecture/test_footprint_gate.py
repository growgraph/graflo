"""An op's cascade keeps to its declared footprint, checked as it applies.

The test session applies every op under :func:`checking_footprints`, so any
op changing a resource, a resource name or the bindings outside
:func:`op_slots` fails the test that applied it. These cases pin the check
itself and the footprints it made explicit.
"""

from __future__ import annotations

import dataclasses
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    AddVertexPropertiesOp,
    EdgeSelector,
    RemoveEdgesOp,
    apply_evolution,
)
from graflo.architecture.evolution import laws as laws_module
from graflo.architecture.evolution.footprint import (
    _pipeline_reads,
    op_slots,
    resource_name_slot,
    resource_slot,
)
from graflo.architecture.evolution.laws import FootprintError


def _manifest(resources: dict[str, list[dict[str, Any]]]) -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "people", "version": "1.0.0"},
                "core_schema": {
                    "vertex_config": {
                        "vertices": [
                            {"name": name, "properties": ["id"], "identity": ["id"]}
                            for name in ("person", "company")
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {"source": "person", "target": "person", "relation": r}
                            for r in ("knows", "mentors")
                        ]
                    },
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": name, "pipeline": pipeline}
                    for name, pipeline in resources.items()
                ]
            },
            "bindings": {
                "connectors": [
                    {"name": f"{name}_table", "table_name": name, "resource_name": name}
                    for name in resources
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


PEOPLE = [{"vertex": "person"}]
COMPANIES = [{"vertex": "company"}]
#: An edge step whose relation each record names.
LINKS = [
    {"vertex": "person", "from": {"id": "src"}},
    {"vertex": "person", "from": {"id": "dst"}},
    {"edge": {"from": "person", "to": "person", "relation_field": "rel"}},
]


def test_a_change_outside_the_footprint_fails_the_apply(monkeypatch) -> None:
    op = AddVertexPropertiesOp(additions={"person": ["age"]})
    laws = laws_module.laws_for(op)

    def leaky(manifest: GraphManifest, applied: Any) -> None:
        laws.apply(manifest, applied)
        im = manifest.ingestion_model
        assert im is not None
        im.resources = [r for r in im.resources if r.name != "companies"]

    monkeypatch.setitem(
        laws_module._REGISTRY, type(op), dataclasses.replace(laws, apply=leaky)
    )
    manifest = _manifest({"people": PEOPLE, "companies": COMPANIES})

    with pytest.raises(FootprintError, match="resource/companies"):
        apply_evolution(manifest, [op], bump_version=False, finish_init=False)


def test_an_edge_step_taking_its_relation_from_the_data_reads_every_relation() -> None:
    manifest = _manifest({"links": LINKS})
    ingestion = manifest.ingestion_model
    assert ingestion is not None

    assert ("relation",) in _pipeline_reads(ingestion.resources[0], manifest)


def test_removing_an_edge_a_wired_resource_may_write_claims_its_bindings() -> None:
    manifest = _manifest({"people": PEOPLE, "links": LINKS})
    op = RemoveEdgesOp(
        edges=[EdgeSelector(source="person", target="person", relation="knows")]
    )

    slots = op_slots(op, manifest)

    assert {resource_slot("links"), resource_name_slot("links"), ("bindings",)} <= slots
    assert resource_slot("people") not in slots
