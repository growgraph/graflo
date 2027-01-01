"""Fixtures for the HydraDB connector tests.

The suite talks to the local node in ``docker/hydradb``. Each test starts from
an empty graph: a local node serves one graph id, so tests cannot isolate on a
namespace the way ArangoDB does.
"""

import pytest

from graflo.connections.hydradb import HydraDBConfig
from graflo.db.manager import ConnectionManager


@pytest.fixture(scope="function")
def conn_conf():
    """Load HydraDB config from docker/hydradb/.env.example."""
    return HydraDBConfig.from_docker_env()


@pytest.fixture()
def clean_db(conn_conf):
    """Start from an empty graph."""
    with ConnectionManager(connection_config=conn_conf) as db_client:
        db_client.delete_graph_structure(delete_all=True)


@pytest.fixture(scope="function")
def test_db_name():
    return "default"
