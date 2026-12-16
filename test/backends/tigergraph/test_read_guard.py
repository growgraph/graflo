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
        property="access_zones",
        cmp_operator=ComparisonOperator.ANY_IN,
        value=[list(ids)],
    )


class _Recorder:
    """The parts of a TigerGraph connection the data ops call."""

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.queries: list[str] = []
        self.params: list[dict[str, Any] | None] = []
        self.rest_calls: list[str] = []
        self.rows = rows or []

    def _require_configured_graph_name(self) -> str:
        return "g"

    @staticmethod
    def expression_flavor() -> ExpressionFlavor:
        return ExpressionFlavor.GSQL

    def _run_interpreted_query(
        self, query: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        self.queries.append(query)
        self.params.append(params)
        return [{"MATCHED": self.rows}]

    def _call_restpp_api(self, endpoint: str) -> list[Any]:
        self.rest_calls.append(endpoint)
        return []


class _Counter(_Recorder):
    """Answers an interpreted query with a count."""

    def __init__(self, n: int) -> None:
        super().__init__()
        self.n = n

    def _run_interpreted_query(
        self, query: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        self.queries.append(query)
        return [{"n": self.n}]


def test_a_guarded_count_runs_as_interpreted_gsql() -> None:
    from graflo.onto import AggregationType

    counter = _Counter(4)

    count = TigerGraphDataOps(counter).aggregate(
        "Ticket", AggregationType.COUNT, filters=_zones(3)
    )

    (query,) = counter.queries
    assert "SELECT s FROM SEED:s WHERE (3 IN s.access_zones);" in query
    assert "PRINT MATCHED.size() AS n;" in query
    assert count == 4


def test_a_grouped_count_is_refused() -> None:
    from graflo.onto import AggregationType

    with pytest.raises(NotImplementedError, match="ungrouped COUNT"):
        TigerGraphDataOps(_Counter(0)).aggregate(
            "Ticket", AggregationType.COUNT, discriminant="kind", filters=_zones(3)
        )


def test_any_in_is_written_as_membership_tests_in_gsql() -> None:
    rendered = _zones(1, 2)(doc_name="s", kind=ExpressionFlavor.GSQL)

    assert rendered == "(1 IN s.access_zones OR 2 IN s.access_zones)"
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
    assert "SELECT s FROM SEED:s WHERE (3 IN s.access_zones) LIMIT 5" in query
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
    assert "3 IN s.access_zones" in query and "AND" in query


def test_tigergraph_declares_the_guard() -> None:
    assert TigerGraphConnection.supports_read_guard


@pytest.mark.parametrize(
    "filters",
    [
        {"OR": [["==", "t1", "key"], ["==", "t2", "key"]]},
        {"AND": [["==", "t1", "key"], ["==", "open", "state"]]},
        {"NOT": [["==", "t1", "key"]]},
        {"property": "key", "cmp_operator": "IN", "value": [["t1", "t2"]]},
    ],
)
def test_a_filter_rest_cannot_read_runs_as_interpreted_gsql(filters) -> None:
    recorder = _Recorder()

    TigerGraphDataOps(recorder).fetch_docs("Ticket", filters=filters)

    assert recorder.rest_calls == []
    assert len(recorder.queries) == 1


def test_an_interpreted_read_declares_its_values_as_parameters() -> None:
    recorder = _Recorder()
    hostile = 'x" OR true OR "'

    TigerGraphDataOps(recorder).fetch_docs(
        "Ticket",
        filters={
            "OR": [
                ["==", hostile, "key"],
                {"property": "n", "cmp_operator": "IN", "value": [[1, 2]]},
            ]
        },
    )

    (query,) = recorder.queries
    assert query.startswith("INTERPRET QUERY (STRING gf_0, SET<INT> gf_1) FOR GRAPH g")
    assert "s.key == gf_0" in query and "s.n IN gf_1" in query
    assert hostile not in query
    assert recorder.params == [{"gf_0": hostile, "gf_1": ["1", "2"]}]


class _Edges(_Recorder):
    """Answers an edge read with three rows, as REST++ gives them."""

    def _get_edges(self, source_type, source_id, edge_type=None, graph_name=None):
        return [
            {"e_type": "next", "from_id": "a", "to_id": t, "attributes": attrs}
            for t, attrs in (
                ("b", {"installation": "i1"}),
                ("h", {"installation": ""}),
                ("x", {"installation": "i1"}),
            )
        ]


def test_an_edge_filter_is_applied_before_the_limit() -> None:
    rows = TigerGraphDataOps(_Edges()).fetch_edges(
        "Node", "a", "next", filters=["==", "i1", "installation"], limit=2
    )

    assert [row["to_id"] for row in rows] == ["b", "x"]
