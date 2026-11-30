"""TigerGraph read guards: ``ANY_IN`` in GSQL, interpreted where REST++ cannot say it.

No database: a recording connection stands in for the GSQL and REST++ calls.
"""

from __future__ import annotations

from typing import Any

import pytest

from graflo.db.tigergraph.conn import TigerGraphConnection
from graflo.db.tigergraph.data_ops import TigerGraphDataOps
from graflo.filter.onto import ComparisonOperator, FilterExpression
from graflo.onto import ExpressionFlavor


def _zones(*ids: Any) -> FilterExpression:
    return FilterExpression(
        kind="leaf",
        field="access_zones",
        cmp_operator=ComparisonOperator.ANY_IN,
        value=[list(ids)],
    )


class _Recorder:
    """The parts of a TigerGraph connection the data ops call."""

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.queries: list[str] = []
        self.rest_calls: list[str] = []
        self.rows = rows or []

    def _require_configured_graph_name(self) -> str:
        return "g"

    @staticmethod
    def expression_flavor() -> ExpressionFlavor:
        return ExpressionFlavor.GSQL

    def _run_interpreted_query(self, query: str) -> list[dict[str, Any]]:
        self.queries.append(query)
        return [{"MATCHED": self.rows}]

    def _call_restpp_api(self, endpoint: str) -> list[Any]:
        self.rest_calls.append(endpoint)
        return []


class _Counter(_Recorder):
    """Answers an interpreted query with a count."""

    def __init__(self, n: int) -> None:
        super().__init__()
        self.n = n

    def _run_interpreted_query(self, query: str) -> list[dict[str, Any]]:
        self.queries.append(query)
        return [{"n": self.n}]


def test_a_guarded_count_runs_as_interpreted_gsql() -> None:
    from graflo.onto import AggregationType

    counter = _Counter(4)

    count = TigerGraphDataOps(counter).aggregate(
        "Ticket", AggregationType.COUNT, filters=_zones(3)
    )

    (query,) = counter.queries
    assert "SELECT s FROM SEED:s WHERE (s.access_zones.contains(3));" in query
    assert "PRINT MATCHED.size() AS n;" in query
    assert count == 4


def test_a_grouped_count_is_refused() -> None:
    from graflo.onto import AggregationType

    with pytest.raises(NotImplementedError, match="ungrouped COUNT"):
        TigerGraphDataOps(_Counter(0)).aggregate(
            "Ticket", AggregationType.COUNT, discriminant="kind", filters=_zones(3)
        )


def test_any_in_is_written_as_contains_tests_in_gsql() -> None:
    rendered = _zones(1, 2)(doc_name="s", kind=ExpressionFlavor.GSQL)

    assert rendered == "(s.access_zones.contains(1) OR s.access_zones.contains(2))"
    assert _zones()(doc_name="s", kind=ExpressionFlavor.GSQL) == "false"


def test_gsql_any_in_takes_integers_only() -> None:
    with pytest.raises(ValueError, match="integers in GSQL"):
        _zones("1) OR true OR (1")(doc_name="s", kind=ExpressionFlavor.GSQL)


def test_a_rest_filter_refuses_any_in() -> None:
    with pytest.raises(ValueError, match="REST filter"):
        _zones(1)(doc_name="", kind=ExpressionFlavor.GSQL)


def test_a_guarded_document_read_runs_as_interpreted_gsql() -> None:
    recorder = _Recorder(rows=[{"v_id": "t1", "attributes": {"key": "t1"}}])

    docs = TigerGraphDataOps(recorder).fetch_docs("Ticket", filters=_zones(3), limit=5)

    assert recorder.rest_calls == []
    (query,) = recorder.queries
    assert "SELECT s FROM SEED:s WHERE (s.access_zones.contains(3)) LIMIT 5" in query
    assert docs == [{"key": "t1", "id": "t1"}]


def test_an_unguarded_document_read_stays_on_rest() -> None:
    recorder = _Recorder()

    TigerGraphDataOps(recorder).fetch_docs("Ticket", filters=["==", "t1", "key"])

    assert recorder.queries == []
    assert len(recorder.rest_calls) == 1


def test_a_guarded_lookup_conjoins_the_guard() -> None:
    recorder = _Recorder()

    TigerGraphDataOps(recorder).resolve_vertices(
        "Ticket", [{"key": "t1"}], ("key",), ("key",), guard=_zones(3)
    )

    (query,) = recorder.queries
    assert "s.access_zones.contains(3)" in query and "AND" in query


def test_tigergraph_declares_the_guard() -> None:
    assert TigerGraphConnection.supports_read_guard
