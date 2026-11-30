"""Tests for FalkorDB index creation operations.

Schema-driven vertex index creation is shared from cypher_cases.
"""

from graflo.db.manager import ConnectionManager
from test.db.cypher_cases.lifecycle import (
    test_create_vertex_index,
)

__all__ = [
    "test_create_vertex_index",
]


def test_create_edge_index(conn_conf, test_graph_name, schema_obj):
    """Test creating edge indexes from schema."""
    schema_o = schema_obj("review")

    with ConnectionManager(connection_config=conn_conf) as db_client:
        db_client.define_edge_indexes(
            list(schema_o.core_schema.edge_config.values()), schema=schema_o
        )

    # FalkorDB indexes are created silently.
    # Verification is implicit - no errors means success.
