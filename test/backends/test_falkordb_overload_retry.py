"""FalkorDB queries the server turns away with a full queue are sent again."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import pytest
from redis.exceptions import ResponseError

from graflo.db.falkordb import conn as falkordb_conn
from graflo.db.falkordb.conn import FalkordbConnection

_FULL = "Max pending queries exceeded"


class _Graph:
    """Refuses the first *refusals* queries with *message*, then answers."""

    def __init__(self, refusals: int, message: str = _FULL) -> None:
        self.refusals = refusals
        self.message = message
        self.calls = 0

    def query(self, query: str, params: Any = None, **kwargs: Any) -> Any:
        self.calls += 1
        if self.calls <= self.refusals:
            raise ResponseError(self.message)
        return SimpleNamespace(result_set=[[1]])


def _conn(graph: _Graph) -> FalkordbConnection:
    conn = cast(Any, object.__new__(FalkordbConnection))
    conn.graph = graph
    return conn


@pytest.fixture(autouse=True)
def _no_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(falkordb_conn, "_OVERLOAD_WAIT", lambda attempt, error: 0.0)


def test_a_refused_query_is_sent_again_until_it_runs() -> None:
    graph = _Graph(refusals=3)

    result = _conn(graph).execute("RETURN $x", x=1)

    assert result.result_set == [[1]]
    assert graph.calls == 4


def test_refusals_past_the_attempt_budget_raise() -> None:
    graph = _Graph(refusals=FalkordbConnection.OVERLOAD_ATTEMPTS)

    with pytest.raises(ResponseError, match=_FULL):
        _conn(graph).execute("RETURN 1")

    assert graph.calls == FalkordbConnection.OVERLOAD_ATTEMPTS


def test_other_server_errors_are_not_retried() -> None:
    graph = _Graph(refusals=1, message="Invalid input")

    with pytest.raises(ResponseError, match="Invalid input"):
        _conn(graph).execute("RETURN 1")

    assert graph.calls == 1
