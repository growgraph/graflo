"""Read guards against a live PostgreSQL.

The cases are shared with the graph backends (``test/db/cypher_cases``), which
use only the backend-neutral connection API. PostgreSQL writes zones by
``replace`` and has no scoped delete, so the union and scoped-delete cases are
not run here. Each test gets its own schema, dropped afterwards.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import pytest

from graflo.connections.onto import PostgresConfig
from graflo.db.postgres import PostgresConnection
from test.db.backends import config_for
from test.db.cypher_cases.access import (
    diamond,
    fresh_schema,
    test_a_guard_over_an_edge_that_was_not_lifted_is_refused,
    test_a_hidden_endpoint_behind_a_visible_edge_is_not_reached,
    test_a_hidden_vertex_is_never_matched,
    test_an_edge_filter_holds_on_every_edge_of_a_walk,
    test_nodes_and_counts_see_only_the_visible,
    test_the_short_path_through_a_hidden_vertex_is_not_taken,
    write_zone,
    zones_guard,
)

__all__ = [
    "diamond",
    "test_a_guard_over_an_edge_that_was_not_lifted_is_refused",
    "test_a_hidden_endpoint_behind_a_visible_edge_is_not_reached",
    "test_a_hidden_vertex_is_never_matched",
    "test_an_edge_filter_holds_on_every_edge_of_a_walk",
    "test_nodes_and_counts_see_only_the_visible",
    "test_the_short_path_through_a_hidden_vertex_is_not_taken",
]


@pytest.fixture
def zones_merge() -> str:
    return "replace"


@pytest.fixture
def conn_conf() -> Iterator[PostgresConfig]:
    conf = config_for("postgres", space=f"access_{uuid.uuid4().hex[:8]}")
    yield conf
    with PostgresConnection(conf) as db:
        assert conf.schema_name is not None
        db.delete_database(conf.schema_name)


@pytest.fixture
def clean_db(conn_conf: PostgresConfig) -> None:
    with PostgresConnection(conn_conf) as db:
        assert conn_conf.schema_name is not None
        db.create_database(conn_conf.schema_name)


def test_a_53_bit_zone_id_round_trips(conn_conf, clean_db) -> None:
    """Zone ids are 53-bit; an INTEGER[] column would overflow."""
    zone = 2**53 - 1
    schema = fresh_schema(conn_conf, "replace")
    write_zone(conn_conf, schema, ["z"], [], zone)

    with PostgresConnection(conn_conf) as db:
        (doc,) = db.fetch_docs("Node", filters=["==", "z", "key"])
        (seen,) = db.fetch_docs("Node", filters=zones_guard({zone}))

    assert doc["access_zones"] == [zone]
    assert seen["key"] == "z"
