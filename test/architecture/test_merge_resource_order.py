"""After a merge, a resource that only references a class runs after its writers."""

from __future__ import annotations

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.merge_report import _order_after_merge


def _manifest(resources: list[dict]) -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "g"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {"name": "A", "properties": ["id"], "identity": ["id"]},
                            {"name": "C", "properties": ["id"], "identity": ["id"]},
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {"resources": resources},
        }
    )
    manifest.finish_init()
    return manifest


WRITES_C = {"name": "r_c", "pipeline": [{"vertex": "C"}]}


@pytest.mark.parametrize(
    "router",
    [
        pytest.param({"type_field": "kind", "lookup_only": True}, id="open"),
        pytest.param(
            {"type_field": "kind", "vertex_types": ["C"], "lookup_only": True},
            id="bounded",
        ),
    ],
)
def test_a_lookup_only_router_runs_after_the_writers_it_reaches(router: dict) -> None:
    manifest = _manifest([{"name": "r_look", "pipeline": [router]}, WRITES_C])

    assert _order_after_merge(manifest, [], [], [["r_look"], ["r_c"]]) == []
    assert [r.name for r in manifest.require_ingestion_model().resources] == [
        "r_c",
        "r_look",
    ]


def test_a_finder_one_input_declares_before_its_writer_keeps_that_order() -> None:
    """An order inside one input is its author's: the merge orders only across inputs."""
    finder = {"name": "r_look", "pipeline": [{"vertex": "C", "lookup_only": True}]}
    manifest = _manifest([finder, WRITES_C])

    assert _order_after_merge(manifest, [], [], [["r_look", "r_c"]]) == []
    assert [r.name for r in manifest.require_ingestion_model().resources] == [
        "r_look",
        "r_c",
    ]


def test_an_open_writing_router_is_not_ordered_by_pass_through() -> None:
    """Counting its reach would make it a writer of every class."""
    router = {"name": "r_route", "pipeline": [{"type_field": "kind"}]}
    manifest = _manifest([router, WRITES_C])

    _order_after_merge(manifest, [], [], [["r_route"], ["r_c"]])

    assert [r.name for r in manifest.require_ingestion_model().resources] == [
        "r_route",
        "r_c",
    ]
