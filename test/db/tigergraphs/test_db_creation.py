"""Creating and deleting a TigerGraph graph, and defining a schema on it."""

import uuid

import pytest

from graflo.architecture.graph_types import Index
from graflo.db.manager import ConnectionManager

# Every test here needs a live TigerGraph.
pytestmark = pytest.mark.tigergraph


def test_a_graph_is_created_once_and_deleted(conn_conf, test_graph_name):
    with ConnectionManager(connection_config=conn_conf) as db_client:
        assert not db_client.graph_exists(test_graph_name)

        db_client.create_database(test_graph_name)
        assert db_client.graph_exists(test_graph_name)

        with pytest.raises(RuntimeError, match="already exists"):
            db_client.create_database(test_graph_name)

        db_client.delete_database(test_graph_name)
        assert not db_client.graph_exists(test_graph_name)


def test_delete_nonexistent_database(conn_conf):
    """Deleting a graph that does not exist raises nothing."""
    nonexistent_graph = f"nonexistent_{uuid.uuid4().hex[:8]}"

    with ConnectionManager(connection_config=conn_conf) as db_client:
        assert not db_client.graph_exists(nonexistent_graph)
        db_client.delete_database(nonexistent_graph)
        assert not db_client.graph_exists(nonexistent_graph)


def test_init_db_defines_the_schema_and_its_index(
    conn_conf, test_graph_name, schema_obj
):
    """``author`` has a composite identity; both types are stored under profile names.

    Adding the same index again is refused, so the first job built it.
    """
    schema = schema_obj("review")
    schema.metadata.name = test_graph_name
    # TigerGraph builds no edge index, so it refuses the one review.yaml declares.
    schema.db_profile.edge_specs = []
    schema.db_profile.vertex_indexes["researchField"] = [Index(properties=["name"])]

    with ConnectionManager(connection_config=conn_conf) as db_client:
        db_client.init_db(schema, recreate_schema=True)

    with ConnectionManager(connection_config=conn_conf) as db_client:
        assert db_client.graph_exists(test_graph_name)
        assert set(db_client._get_vertex_types()) == {"Author", "ResearchField"}
        assert db_client._get_edge_types() == {
            "belongsTo": [("Author", "ResearchField")]
        }
        with pytest.raises(RuntimeError, match="(?i)index"):
            db_client.define_vertex_indexes(
                schema.core_schema.vertex_config, schema=schema
            )
