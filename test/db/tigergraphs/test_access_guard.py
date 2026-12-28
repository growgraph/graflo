"""Read guards against a live TigerGraph.

The diamond of the shared cases (``test/db/cypher_cases/access.py``): ``a -> h ->
d`` and ``a -> b -> c -> d``, with ``h`` in a zone the reader does not open. A
guarded document read and lookup run as interpreted GSQL; the walk is the
default one, which checks every edge row and endpoint against the guard. A
guarded count runs as interpreted GSQL too.
"""

from __future__ import annotations

import asyncio

import pytest

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.sanitize import with_physical_names
from graflo.architecture.graph_types import EdgeDirection, GraphContainer
from graflo.architecture.schema import Schema
from graflo.db.manager import ConnectionManager
from graflo.hq.db_writer import DBWriter
from graflo.hq.graph_engine import GraphEngine
from graflo.onto import DBType
from test.db.cypher_cases.access import (
    HIDDEN,
    NEXT,
    OPEN,
    access_schema,
    test_a_hidden_endpoint_behind_a_visible_edge_is_not_reached,
    test_an_edge_filter_holds_on_every_edge_of_a_walk,
    test_nodes_and_counts_see_only_the_visible,
    zones_guard,
)

__all__ = [
    "test_a_hidden_endpoint_behind_a_visible_edge_is_not_reached",
    "test_an_edge_filter_holds_on_every_edge_of_a_walk",
    "test_nodes_and_counts_see_only_the_visible",
]

# Every test here needs a live TigerGraph.
pytestmark = pytest.mark.tigergraph


def _write(conn_conf, schema: Schema, keys: list[str], edges, zone: int) -> None:
    model = IngestionModel(resources=[])
    model.finish_init(schema.core_schema)
    gc = GraphContainer(
        vertices={"Node": [{"key": key} for key in keys]},
        edges={NEXT: [({"key": s}, {"key": t}, {}) for s, t in edges]},
    )
    asyncio.run(
        DBWriter(schema=schema, ingestion_model=model).write(
            gc, conn_conf, None, stamp={"access_zones": [zone]}
        )
    )


@pytest.fixture(scope="module")
def access_graph(module_graph_conf) -> Schema:
    schema = access_schema(module_graph_conf, "replace")
    schema.metadata.name = module_graph_conf.database
    GraphEngine(target_db_flavor=DBType.TIGERGRAPH).define_schema(
        manifest=GraphManifest(
            graph_schema=schema, ingestion_model=IngestionModel(resources=[])
        ),
        target_db_config=module_graph_conf,
    )
    return schema


@pytest.fixture
def conn_conf(module_graph_conf):
    return module_graph_conf


@pytest.fixture
def diamond(conn_conf, access_graph) -> Schema:
    """The diamond alone: what the test before wrote is cleared."""
    schema = access_graph
    with ConnectionManager(connection_config=conn_conf) as db:
        db.clear_data(schema)
        assert db.fetch_docs("Node", limit=1) == []
    _write(
        conn_conf,
        schema,
        ["a", "b", "c", "d"],
        [("a", "b"), ("b", "c"), ("c", "d")],
        OPEN,
    )
    _write(conn_conf, schema, ["h"], [("a", "h"), ("h", "d")], HIDDEN)
    return schema


def _reached(conn_conf, schema: Schema, hops: int, guard) -> set[str]:
    with ConnectionManager(connection_config=conn_conf) as db:
        found = db.graph_neighbors(
            "Node",
            "a",
            hops=hops,
            direction=EdgeDirection.OUT,
            schema=schema,
            guard=guard,
        )
    return {doc["key"] for doc in found.vertices.get("Node", [])}


def test_the_short_path_through_a_hidden_vertex_is_not_taken(conn_conf, diamond):
    guard = zones_guard({OPEN})

    assert _reached(conn_conf, diamond, 2, guard) == {"b", "c"}
    assert _reached(conn_conf, diamond, 3, guard) == {"b", "c", "d"}
    assert _reached(conn_conf, diamond, 2, None) == {"b", "c", "h", "d"}


def test_a_hidden_vertex_is_never_matched_or_read(conn_conf, diamond):
    # Both reads take stored names; TigerGraph reserves ``key``.
    key = with_physical_names(
        diamond, DBType.TIGERGRAPH
    ).db_profile.vertex_property_name("Node", "key")
    with ConnectionManager(connection_config=conn_conf) as db:
        found = db.resolve_vertices(
            "Node", [{key: "h"}], (key,), (key,), guard=zones_guard({OPEN})
        )
        read = db.fetch_docs("Node", filters=zones_guard({OPEN}))

    assert found == {}
    assert {doc[key] for doc in read} == {"a", "b", "c", "d"}
