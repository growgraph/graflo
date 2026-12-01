"""Read guards, scoped deletes and union-merged zones against a live Neo4j.

The cases are shared with FalkorDB (``test/db/cypher_cases``).
"""

from __future__ import annotations

import pytest

from test.db.cypher_cases.access import (
    diamond,
    test_a_guard_over_an_edge_that_was_not_lifted_is_refused,
    test_a_hidden_endpoint_behind_a_visible_edge_is_not_reached,
    test_a_hidden_vertex_is_never_matched,
    test_a_keyed_edge_unions_its_zones_with_and_without_its_key,
    test_a_relabel_shrinks_a_union_label,
    test_a_scoped_delete_removes_exactly_its_scope,
    test_a_union_field_holds_every_writer_s_zones,
    test_an_edge_filter_holds_on_every_edge_of_a_walk,
    test_an_edge_written_twice_holds_both_writers_zones,
    test_nodes_and_counts_see_only_the_visible,
    test_the_short_path_through_a_hidden_vertex_is_not_taken,
)

__all__ = [
    "diamond",
    "test_a_guard_over_an_edge_that_was_not_lifted_is_refused",
    "test_a_hidden_endpoint_behind_a_visible_edge_is_not_reached",
    "test_a_hidden_vertex_is_never_matched",
    "test_a_keyed_edge_unions_its_zones_with_and_without_its_key",
    "test_a_relabel_shrinks_a_union_label",
    "test_a_scoped_delete_removes_exactly_its_scope",
    "test_a_union_field_holds_every_writer_s_zones",
    "test_an_edge_filter_holds_on_every_edge_of_a_walk",
    "test_an_edge_written_twice_holds_both_writers_zones",
    "test_nodes_and_counts_see_only_the_visible",
    "test_the_short_path_through_a_hidden_vertex_is_not_taken",
]


@pytest.fixture
def zones_merge() -> str:
    return "union"
