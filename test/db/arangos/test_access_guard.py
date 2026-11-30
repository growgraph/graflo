"""Read guards against a live ArangoDB.

The cases are shared with the Cypher backends (``test/db/cypher_cases``), which
use only the backend-neutral connection API. ArangoDB writes zones by
``replace`` and has no scoped delete, so the union and scoped-delete cases are
not run here.
"""

from __future__ import annotations

import pytest

from test.db.cypher_cases.access import (
    diamond,
    test_a_guard_over_an_edge_that_was_not_lifted_is_refused,
    test_a_hidden_endpoint_behind_a_visible_edge_is_not_reached,
    test_a_hidden_vertex_is_never_matched,
    test_an_edge_filter_holds_on_every_edge_of_a_walk,
    test_nodes_and_counts_see_only_the_visible,
    test_the_short_path_through_a_hidden_vertex_is_not_taken,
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
def clean_db(conn_conf, create_db, test_db_name):
    """The test database, created and selected; ``diamond`` clears its ``Node``."""
    conn_conf.database = test_db_name
