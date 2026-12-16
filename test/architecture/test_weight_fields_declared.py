"""The schema declares every edge property a vertex weight writes, typed like its vertex property."""

from __future__ import annotations

from collections import defaultdict
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import LocationIndex, VertexRep, Weight
from graflo.architecture.pipeline.runtime.actor.edge_render import render_weights
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import PropertyType, VertexConfig

VERTICES = [
    {"name": "person", "properties": ["id"], "identity": ["id"]},
    {
        "name": "badge",
        "properties": [
            {"name": "code", "type": "STRING"},
            {"name": "level", "type": "INT"},
            "note",
        ],
        "identity": ["code"],
    },
]


def _manifest(
    weights: list[dict[str, Any]],
    *,
    edge: dict[str, Any] | None = None,
    step: dict[str, Any] | None = None,
) -> GraphManifest:
    edge = edge or {"source": "person", "target": "badge"}
    step = step or {"from": "person", "to": "badge"}
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "weights"},
                "graph": {
                    "vertex_config": {"vertices": VERTICES},
                    "edge_config": {"edges": [edge]},
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "people",
                        "pipeline": [
                            {"vertex": "person"},
                            {"vertex": "badge"},
                            {"edge": {**step, "vertex_weights": weights}},
                        ],
                    }
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _edge_fields(manifest: GraphManifest) -> dict[str, PropertyType | None]:
    (edge,) = manifest.require_schema().core_schema.edge_config.edges
    return {f.name: f.type for f in edge.properties}


@pytest.mark.parametrize(
    ("weight", "declared"),
    [
        (
            {"name": "badge", "properties": ["code", "level"]},
            {"badge@code": PropertyType.STRING, "badge@level": PropertyType.INT},
        ),
        (
            {"name": "badge", "properties": ["level"], "keep_vertex_name": False},
            {"level": PropertyType.INT},
        ),
        ({"name": "badge", "map": {"level": "rank"}}, {"rank": PropertyType.INT}),
        ({"name": "badge"}, {"badge.code": PropertyType.STRING}),
        ({"name": "badge", "properties": ["note"]}, {"badge@note": None}),
    ],
)
def test_weight_fields_are_declared_with_the_vertex_type(
    weight: dict[str, Any], declared: dict[str, PropertyType | None]
) -> None:
    assert _edge_fields(_manifest([weight])) == declared


def test_declared_names_are_the_rendered_names() -> None:
    """One rule names a weight's fields for the schema and for the writer."""
    vc = VertexConfig.from_dict({"vertices": VERTICES})
    doc = {"code": "b1", "level": 3, "note": "n"}
    for weight in (
        Weight(name="badge", properties=["code", "level"]),
        Weight(name="badge", map={"level": "rank"}),
        Weight(name="badge"),
    ):
        acc: defaultdict = defaultdict(lambda: defaultdict(list))
        acc["badge"][LocationIndex((0,))] = [VertexRep(vertex=doc)]
        edges: defaultdict = defaultdict(list)
        edges[None] = [({"id": 1}, {"code": "b1"}, {})]
        rendered = render_weights(
            Edge(source="person", target="badge"),
            vc,
            acc,
            edges,
            vertex_weights=[weight],
        )
        (written,) = [attrs for _, _, attrs in rendered[None]]
        assert set(written) == set(
            weight.edge_properties(vc.identity_properties("badge"))
        )


def test_a_field_the_edge_declares_keeps_its_declaration() -> None:
    manifest = _manifest(
        [{"name": "badge", "properties": ["level"]}],
        edge={
            "source": "person",
            "target": "badge",
            "properties": ["badge@level", "since"],
        },
    )
    assert _edge_fields(manifest) == {"badge@level": PropertyType.INT, "since": None}


def test_a_type_clash_with_the_edge_declaration_is_refused() -> None:
    with pytest.raises(ValueError, match="badge@level"):
        _manifest(
            [{"name": "badge", "properties": ["level"]}],
            edge={
                "source": "person",
                "target": "badge",
                "properties": [{"name": "badge@level", "type": "STRING"}],
            },
        )


def test_a_step_without_relation_declares_on_the_one_relation_declared() -> None:
    manifest = _manifest(
        [{"name": "badge", "properties": ["level"]}],
        edge={"source": "person", "target": "badge", "relation": "holds"},
    )
    assert _edge_fields(manifest) == {"badge@level": PropertyType.INT}


def test_normalize_is_idempotent() -> None:
    manifest = _manifest([{"name": "badge", "properties": ["level"]}])
    before = _edge_fields(manifest)
    manifest.normalize()
    assert _edge_fields(manifest) == before


def test_extra_weights_declare_on_their_edge() -> None:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "weights"},
                "graph": {
                    "vertex_config": {"vertices": VERTICES},
                    "edge_config": {"edges": [{"source": "person", "target": "badge"}]},
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "people",
                        "pipeline": [{"vertex": "person"}, {"vertex": "badge"}],
                        "extra_weights": [
                            {
                                "edge": {"source": "person", "target": "badge"},
                                "vertex_weights": [
                                    {"name": "badge", "properties": ["level"]}
                                ],
                            }
                        ],
                    }
                ]
            },
        }
    )
    manifest.finish_init()
    assert _edge_fields(manifest) == {"badge@level": PropertyType.INT}
