"""Live TigerGraph checks for how graflo names and declares what it stores.

Three contracts, on one graph:

- A relation may span vertices whose identities differ in name and type.
  TigerGraph edge DDL (``FROM A, TO B``) names no identity property, and the writer
  passes each edge's own endpoint keys, so graflo does not rename identities to
  make them agree.
- A property TigerGraph cannot store under its logical name (a reserved word) is
  stored under the name the profile records, filled in at define/write time when
  the manifest was never sanitized.
- A default on an identity property is declared on the ``PRIMARY KEY`` attribute;
  ``PRIMARY_ID … DEFAULT`` does not parse.
"""

from __future__ import annotations

import asyncio

import pytest

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.schema import CoreSchema, GraphMetadata, Schema
from graflo.architecture.schema.database_features import (
    DatabaseProfile,
    DefaultPropertyValues,
)
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    Vertex,
    VertexConfig,
)
from graflo.db.manager import ConnectionManager
from graflo.hq.db_writer import DBWriter
from graflo.hq.graph_engine import GraphEngine
from graflo.onto import DBType

# Every test here needs a live TigerGraph.
pytestmark = pytest.mark.tigergraph


SCHEMA = Schema(
    metadata=GraphMetadata(name="stored_names"),
    core_schema=CoreSchema(
        vertex_config=VertexConfig(
            vertices=[
                Vertex(
                    name="parcel",
                    properties=[Property(name="id", type=PropertyType.INT)],
                    identity=["id"],
                ),
                Vertex(
                    name="box",
                    properties=[Property(name="id", type=PropertyType.INT)],
                    identity=["id"],
                ),
                Vertex(
                    name="container",
                    properties=[Property(name="name", type=PropertyType.STRING)],
                    identity=["name"],
                ),
                Vertex(
                    name="route",
                    properties=[
                        Property(name="from", type=PropertyType.STRING),
                        Property(name="name", type=PropertyType.STRING),
                    ],
                    identity=["from"],
                ),
                Vertex(
                    name="stop",
                    properties=[Property(name="id", type=PropertyType.STRING)],
                    identity=["id"],
                ),
                Vertex(
                    name="event_log",
                    properties=[Property(name="name", type=PropertyType.STRING)],
                    identity=["name"],
                ),
            ]
        ),
        edge_config=EdgeConfig(
            edges=[
                Edge(source="box", target="parcel", relation="contains"),
                Edge(source="container", target="box", relation="contains"),
                Edge(
                    source="route",
                    target="stop",
                    relation="serves",
                    properties=[Property(name="type", type=PropertyType.STRING)],
                ),
                Edge(
                    source="event_log",
                    target="event_log",
                    identities=[["relation"]],
                    properties=[Property(name="date", type=PropertyType.STRING)],
                ),
            ]
        ),
    ),
    db_profile=DatabaseProfile(
        db_flavor=DBType.TIGERGRAPH,
        default_property_values=DefaultPropertyValues(
            vertices={"event_log": {"name": "ABC"}}
        ),
    ),
)


@pytest.fixture(scope="module")
def conf(module_graph_conf):
    """The graph holding :data:`SCHEMA`, and no data but what each test writes."""
    GraphEngine(target_db_flavor=DBType.TIGERGRAPH).define_schema(
        manifest=GraphManifest(
            graph_schema=SCHEMA, ingestion_model=IngestionModel(resources=[])
        ),
        target_db_config=module_graph_conf,
    )
    return module_graph_conf


def _write(gc: GraphContainer, conf) -> None:
    ingestion_model = IngestionModel(resources=[])
    ingestion_model.finish_init(SCHEMA.core_schema)
    writer = DBWriter(schema=SCHEMA, ingestion_model=ingestion_model)
    asyncio.run(writer.write(gc=gc, conn_conf=conf, resource_name=None))


def test_relation_spanning_different_identities_ingests(conf):
    """``contains`` joins box (id: INT) and container (name: STRING) as sources."""
    box, parcel, container = {"id": 1}, {"id": 10}, {"name": "c1"}
    _write(
        GraphContainer(
            vertices={"box": [box], "parcel": [parcel], "container": [container]},
            edges={
                ("box", "parcel", "contains"): [(box, parcel, {})],
                ("container", "box", "contains"): [(container, box, {})],
            },
            linear=[],
        ),
        conf,
    )

    with ConnectionManager(connection_config=conf) as db:
        pairs = db._get_edge_types(conf.database)["contains"]
        assert len(db.fetch_docs("container")) == 1
        from_container = db.fetch_edges(
            from_type="container", from_id="c1", edge_type="contains"
        )
        from_box = db.fetch_edges(from_type="box", from_id="1", edge_type="contains")
    assert sorted(pairs) == [("box", "parcel"), ("container", "box")]
    assert len(from_container) == 1
    assert len(from_box) == 1


def test_reserved_names_are_stored_under_profile_names(conf):
    """``from`` and ``type`` are GSQL keywords; the manifest was never sanitized."""
    route = {"from": "A", "name": "first"}
    stop = {"id": "s1"}
    _write(
        GraphContainer(
            vertices={"route": [route], "stop": [stop]},
            edges={("route", "stop", "serves"): [(route, stop, {"type": "bus"})]},
            linear=[],
        ),
        conf,
    )

    with ConnectionManager(connection_config=conf) as db:
        (stored_route,) = db.fetch_docs("route")
        edges = db.fetch_edges(from_type="route", from_id="A", edge_type="serves")
    assert stored_route["from_attr"] == "A"
    assert stored_route["name"] == "first"
    assert len(edges) == 1
    assert "bus" in str(edges[0])
    # The manifest's own schema still speaks logical names.
    assert SCHEMA.core_schema.vertex_config["route"].identity == ["from"]


def test_an_identity_with_a_default_is_defined(conf):
    with ConnectionManager(connection_config=conf) as db:
        assert "event_log" in db._get_vertex_types(conf.database)
