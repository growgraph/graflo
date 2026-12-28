"""Relationships looked up by the keys of their ends: found through the index."""

from __future__ import annotations

import time
from typing import Any

from graflo.db.cypher.delete import delete_relationships_query
from graflo.db.cypher.targets import relationship_targets_query
from graflo.db.manager import ConnectionManager


def _await_indexes(db: Any) -> None:
    """Indexes are built in the background, and planned with once operational."""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        rows = db.execute("CALL db.indexes() YIELD status RETURN status").result_set
        if rows and all(status == "OPERATIONAL" for (status,) in rows):
            return
        time.sleep(0.02)
    raise TimeoutError("the indexes were not built in 10 s")


def test_the_ends_of_a_relationship_are_found_by_index(conn_conf, clean_db) -> None:
    row = {"i": 0, "s0": 1, "t0": 1}
    ends = ("Src", "Dst", "has", ["id"], ["id"])
    with ConnectionManager(connection_config=conn_conf) as db:
        db.execute(
            "UNWIND range(1, 100) AS i CREATE (:Src {id: i})-[:has]->(:Dst {id: i})"
        )
        for label in ("Src", "Dst"):
            db.execute(f"CREATE INDEX FOR (n:{label}) ON (n.id)")
        _await_indexes(db)
        read = str(db.graph.explain(relationship_targets_query(*ends), {"data": [row]}))
        assert "Node By Index Scan | (s:Src)" in read
        delete = str(
            db.graph.explain(delete_relationships_query(*ends), {"data": [row]})
        )
        assert "Node By Index Scan | (s:Src)" in delete
        assert "Node By Index Scan | (t:Dst)" in delete


def test_only_the_named_relationships_are_read_and_removed(conn_conf, clean_db) -> None:
    a, b, c = ({"id": key} for key in "abc")
    keys = (("id",), ("id",))
    with ConnectionManager(connection_config=conn_conf) as db:
        db.execute(
            "CREATE (a:P {id: 'a'}), (b:P {id: 'b'}), (c:P {id: 'c'}), "
            "(a)-[:has]->(b), (a)-[:has]->(c), (b)-[:has]->(a), (a)-[:has]->(a)"
        )
        db.delete_edges("P", "P", "has", [(a, b), (a, a), (c, a)], *keys)
        held = db.fetch_edge_targets("P", "P", "has", [a, b, c], *keys)
        assert held == {0: [c], 1: [a]}
