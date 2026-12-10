"""The vertex and edge collections and their indexes cannot disagree.

A schema's vertices and edges are tuples, and the fields the indexes are keyed
on (a vertex's name, an edge's endpoints and relation) are frozen. So a change
either rebuilds the indexes with the collection or is refused.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from graflo.architecture.schema import Schema
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.vertex import Vertex, VertexConfig


def _schema() -> Schema:
    schema = Schema.from_dict(
        {
            "metadata": {"name": "t"},
            "graph": {
                "vertex_config": {
                    "vertices": [
                        {"name": "a", "properties": ["id"], "identity": ["id"]},
                        {"name": "b", "properties": ["id"], "identity": ["id"]},
                    ]
                },
                "edge_config": {"edges": [{"source": "a", "target": "b"}]},
            },
        }
    )
    schema.finish_init()
    return schema


def test_a_vertex_cannot_be_renamed_in_place() -> None:
    vertex = _schema().core_schema.vertex_config.vertices[0]
    with pytest.raises(ValidationError, match="frozen"):
        vertex.name = "a2"  # ty: ignore[invalid-assignment]


@pytest.mark.parametrize("field", ["source", "target", "relation"])
def test_an_edge_cannot_change_its_id_in_place(field: str) -> None:
    edge = _schema().core_schema.edge_config.edges[0]
    with pytest.raises(ValidationError, match="frozen"):
        setattr(edge, field, "c")


def test_the_collections_cannot_be_appended_to() -> None:
    core = _schema().core_schema
    with pytest.raises(AttributeError):
        core.vertex_config.vertices.append(Vertex(name="c"))  # ty: ignore[missing-attribute]
    with pytest.raises(AttributeError):
        core.edge_config.edges.append(Edge(source="b", target="a"))  # ty: ignore[missing-attribute]


def test_reassigning_the_vertices_rebuilds_the_index() -> None:
    vertex_config = _schema().core_schema.vertex_config
    vertex_config.vertices = (
        *vertex_config.vertices,
        Vertex(name="c", properties=["id"], identity=["id"]),
    )
    assert vertex_config.has_vertex("c")
    assert vertex_config["c"].name == "c"


def test_reassigning_the_edges_rebuilds_the_indexes() -> None:
    edge_config = _schema().core_schema.edge_config
    edge_config.edges = (*edge_config.edges, Edge(source="b", target="a"))
    assert ("b", "a", None) in edge_config
    assert edge_config.ids_between({"a", "b"}) == [("a", "b", None), ("b", "a", None)]


def test_a_registered_edge_joins_the_tuple_and_the_indexes() -> None:
    schema = _schema()
    edge_config = schema.core_schema.edge_config
    edge_config.update_edges(
        Edge(source="b", target="a", relation="r"),
        vertex_config=schema.core_schema.vertex_config,
    )
    assert isinstance(edge_config.edges, tuple)
    assert [e.edge_id for e in edge_config.edges] == [
        ("a", "b", None),
        ("b", "a", "r"),
    ]
    assert edge_config.ids_between({"a", "b"}) == [("a", "b", None), ("b", "a", "r")]


def test_a_renamed_vertex_is_a_new_config() -> None:
    vertex_config = _schema().core_schema.vertex_config
    renamed = vertex_config.with_vertices(
        [
            v.model_copy(update={"name": "a2"}) if v.name == "a" else v
            for v in vertex_config.vertices
        ]
    )
    assert renamed.vertex_set == {"a2", "b"}
    assert vertex_config.vertex_set == {"a", "b"}


@pytest.mark.parametrize("mode", ["python", "json"])
def test_a_dump_holds_lists(mode: str) -> None:
    core = _schema().core_schema
    vertices = VertexConfig.model_dump(core.vertex_config, mode=mode)["vertices"]
    edges = EdgeConfig.model_dump(core.edge_config, mode=mode)["edges"]
    assert isinstance(vertices, list)
    assert isinstance(edges, list)


def test_a_schema_round_trips_after_a_change() -> None:
    schema = _schema()
    vertex_config = schema.core_schema.vertex_config
    vertex_config.vertices = (
        *vertex_config.vertices,
        Vertex(name="c", properties=["id"], identity=["id"]),
    )
    schema.finish_init()
    reloaded = Schema.from_dict(schema.to_dict())
    reloaded.finish_init()
    assert reloaded.core_schema.vertex_config.vertex_set == {"a", "b", "c"}
