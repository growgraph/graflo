"""Neo4j ``fetch_edges`` returns one row shape, with or without ``return_keys``."""

from __future__ import annotations

import re
from typing import Any, cast

import pytest

from graflo.db.neo4j.conn import Neo4jConnection

STORED = {"weight": 1, "since": 2020}


class _Result:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def data(self) -> list[dict[str, Any]]:
        return self.rows


class _Session:
    """Answers a relationship read as the server would: ``r`` is the map returned."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    def run(self, query: str, **_: Any) -> _Result:
        self.sent.append(query)
        projection = re.search(r"RETURN r\{([^}]*)\} AS r", query)
        if projection is not None:
            keys = [
                k.strip().lstrip(".").strip("`") for k in projection.group(1).split(",")
            ]
            return _Result([{"r": {k: STORED[k] for k in keys}}])
        return _Result([{"r": dict(STORED)}])


@pytest.fixture
def conn() -> tuple[Neo4jConnection, _Session]:
    session = _Session()
    connection = cast(Any, object.__new__(Neo4jConnection))
    connection.conn = session
    return connection, session


def test_without_return_keys_each_row_is_the_relationship(conn) -> None:
    connection, _ = conn
    assert connection.fetch_edges("A", "a1", edge_type="r") == [STORED]


def test_with_return_keys_each_row_holds_only_those_keys(conn) -> None:
    connection, session = conn
    rows = connection.fetch_edges("A", "a1", edge_type="r", return_keys=["weight"])
    assert rows == [{"weight": 1}]
    assert "RETURN r{.weight} AS r" in session.sent[-1]
