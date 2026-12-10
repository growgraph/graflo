"""Live TigerGraph: vertex identity property with GSQL DEFAULT (PRIMARY KEY DDL path)."""

from __future__ import annotations

import pytest

from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.database_features import (
    DatabaseProfile,
    DefaultPropertyValues,
)
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.metadata import GraphMetadata
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    Vertex,
    VertexConfig,
)
from graflo.db.manager import ConnectionManager
from graflo.onto import DBType

# Every test here needs a live TigerGraph, whose schema DDL runs 15-40s per graph.
pytestmark = pytest.mark.tigergraph


def test_init_db_vertex_identity_string_default(conn_conf, test_graph_name) -> None:
    """Regression: DEFAULT on PK must not emit PRIMARY_ID ... DEFAULT (parse error)."""
    vlog = f"v_{test_graph_name}"
    schema = Schema(
        metadata=GraphMetadata(name=test_graph_name),
        core_schema=CoreSchema(
            vertex_config=VertexConfig(
                vertices=[
                    Vertex(
                        name=vlog,
                        properties=[Property(name="name", type=PropertyType.STRING)],
                        identity=["name"],
                    )
                ]
            ),
            edge_config=EdgeConfig(
                edges=[
                    Edge(
                        source=vlog,
                        target=vlog,
                        identities=[["relation"]],
                        properties=[Property(name="date", type=PropertyType.STRING)],
                    )
                ]
            ),
        ),
        db_profile=DatabaseProfile(
            db_flavor=DBType.TIGERGRAPH,
            default_property_values=DefaultPropertyValues(
                vertices={vlog: {"name": "ABC"}}
            ),
        ),
    )

    with ConnectionManager(connection_config=conn_conf) as db_client:
        db_client.init_db(schema, recreate_schema=True)

    with ConnectionManager(connection_config=conn_conf) as db_client:
        assert db_client.graph_exists(test_graph_name)
        with db_client._ensure_graph_context(test_graph_name):
            vertex_types = db_client._get_vertex_types()
            assert len(vertex_types) > 0
