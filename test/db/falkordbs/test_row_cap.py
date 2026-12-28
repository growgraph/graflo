"""Reads of more rows than FalkorDB returns for one query (``RESULTSET_SIZE``)."""

from __future__ import annotations

from graflo.db.manager import ConnectionManager
from graflo.onto import AggregationType

ROWS = 10_001


def test_a_read_past_the_servers_row_cap_is_whole(conn_conf, clean_db) -> None:
    with ConnectionManager(connection_config=conn_conf) as db:
        db.execute(
            f"UNWIND range(1, {ROWS}) AS i "
            "CREATE (:Src {id: i})-[:has {w: i}]->(:Dst {id: i})"
        )
        assert len(db.fetch_docs("Src")) == ROWS
        assert len(db.fetch_all_docs("Src")) == ROWS
        assert len(db.fetch_all_edges("Src", "Dst", "has")) == ROWS
        pages = db.iter_docs("Src", page_size=2 * ROWS)
        assert sum(len(page) for page in pages) == ROWS
        counts = db.aggregate("Src", AggregationType.COUNT, discriminant="id")
        assert len(counts) == ROWS
