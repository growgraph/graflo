"""FalkorDB reads: every row, shaped as the other backends shape them."""

from __future__ import annotations

from typing import Any

import pytest

from graflo.db.conn import ConnectionCapability
from graflo.db.falkordb.conn import FalkordbConnection
from graflo.db.manager import ConnectionManager
from graflo.onto import AggregationType, DBType


class _Element:
    """A node or relationship as the FalkorDB client returns it."""

    def __init__(self, **properties: Any) -> None:
        self.properties = properties


class _Falkor(FalkordbConnection):
    """Answers a read with *rows*, as a server that returns *cap* rows at most."""

    def __init__(self, rows: list[list[Any]], *, cap: int = 10_000) -> None:
        self.rows = rows
        self.cap = cap
        self.sent: list[str] = []

    def execute(self, query: str, **params: Any) -> Any:
        self.sent.append(query)
        gathered = "RETURN collect([" in query
        answer = [[self.rows]] if gathered else self.rows
        return type("R", (), {"result_set": answer[: self.cap]})()


def test_falkordb_is_an_export_backend() -> None:
    assert DBType.FALKORDB in ConnectionManager.flavors_supporting(
        ConnectionCapability.GRAPH_EXPORT
    )


def test_all_nodes_of_a_label() -> None:
    conn = _Falkor([[_Element(id="a", labels=["x"])], [_Element(id="b")]])

    assert conn.fetch_all_docs("Person", limit=2) == [{"id": "a"}, {"id": "b"}]
    assert conn.sent == ["MATCH (n:Person) WITH n LIMIT 2 RETURN collect([n]) AS rows"]


def test_all_relationships_between_two_labels() -> None:
    conn = _Falkor([[_Element(id="a"), _Element(id="o"), _Element(since=2020)]])

    triples = conn.fetch_all_edges("Person", "Org", "works_at")

    assert triples == [[{"id": "a"}, {"id": "o"}, {"since": 2020}]]
    (query,) = conn.sent
    assert query == (
        "MATCH (source:Person)-[r:works_at]->(target:Org) WITH source, target, r "
        "RETURN collect([source, target, r]) AS rows"
    )


_NODE, _EDGE = _Element(id="a"), _Element(w=1)


@pytest.mark.parametrize(
    ("read", "row"),
    [
        (lambda c: c.fetch_docs("P"), [_NODE]),
        (lambda c: c.fetch_docs("P", return_keys=["id"]), ["a"]),
        (lambda c: c.fetch_edges("P", "a"), [_EDGE]),
        (lambda c: c.fetch_all_docs("P"), [_NODE]),
        (lambda c: c.fetch_all_edges("P", "P", "r"), [_NODE, _NODE, _EDGE]),
        (
            lambda c: c.fetch_edge_targets(
                "P", "P", "r", [{"id": "a"}], ("id",), ("id",)
            )[0],
            [0, "b"],
        ),
    ],
    ids=["docs", "projected docs", "edges", "all docs", "all edges", "edge targets"],
)
def test_a_read_is_whole_when_the_server_caps_its_rows(read: Any, row: Any) -> None:
    """``RESULTSET_SIZE`` cuts a longer result without an error."""
    assert len(read(_Falkor([row] * 5, cap=2))) == 5


def test_a_grouped_aggregate_is_whole_when_the_server_caps_its_rows() -> None:
    conn = _Falkor([[kind, 1] for kind in "abcde"], cap=2)
    counts = conn.aggregate("P", AggregationType.COUNT, discriminant="kind")
    assert counts == dict.fromkeys("abcde", 1)


class _Paged(_Falkor):
    """Holds nodes 0 to 4 and answers a page query from ``$from`` on."""

    def _longest_timeout_ms(self) -> int:
        return 1_000

    def _query(self, query: str, params: dict[str, Any], **_: Any) -> Any:
        first, page = params["from"], params["page"]
        self.rows = [[i, _Element(id=i)] for i in range(5)][first : first + page]
        return self.execute(query)


def test_a_page_larger_than_the_cap_does_not_end_the_read() -> None:
    pages = list(_Paged([], cap=2).iter_docs("P", page_size=3))
    assert [[doc["id"] for doc in page] for page in pages] == [[0, 1, 2], [3, 4]]
