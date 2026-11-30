"""Query-shape assertions for traversal, with no database involved.

Mirrors ``test_edge_direction_queries.py``: the per-backend builders are pure
``(params) -> str`` functions, so the dialect-specific half of traversal is
testable in plain CI. The live cross-backend agreement test is the e2e file.
"""

import pytest

from graflo.architecture.graph_types import EdgeDirection
from graflo.db.cypher.direction import cypher_rel_pattern


@pytest.mark.parametrize(
    "direction,expected",
    [
        (EdgeDirection.OUT, "-[r:KNOWS*1..3]->"),
        (EdgeDirection.IN, "<-[r:KNOWS*1..3]-"),
        (EdgeDirection.ANY, "-[r:KNOWS*1..3]-"),
    ],
)
def test_cypher_variable_length_pattern(direction, expected):
    assert cypher_rel_pattern("KNOWS", direction, min_hops=1, max_hops=3) == expected


@pytest.mark.parametrize("hops", [1, 2, 5])
def test_cypher_max_hops_alone_implies_min_one(hops):
    assert cypher_rel_pattern("E", max_hops=hops) == f"-[r:E*1..{hops}]->"


def test_cypher_untyped_variable_length():
    assert cypher_rel_pattern(None, EdgeDirection.ANY, max_hops=2) == "-[r*1..2]-"


def test_cypher_rejects_inverted_bounds():
    with pytest.raises(ValueError, match="max_hops"):
        cypher_rel_pattern("E", min_hops=3, max_hops=1)


def test_cypher_rejects_zero_hops():
    """An unbounded or zero-length pattern is a full scan; never emitted."""
    with pytest.raises(ValueError, match="min_hops"):
        cypher_rel_pattern("E", min_hops=0, max_hops=2)
