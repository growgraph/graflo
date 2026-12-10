"""FalkorDB numeric parameter checks run once per value on every path."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import pytest

from graflo.db.falkordb.conn import FalkordbConnection


class _Graph:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def query(self, query: str, params: Any = None, **kwargs: Any) -> Any:
        self.calls.append({"query": query, "params": params, **kwargs})
        # An edge write returns the count of rows that matched both endpoints.
        return SimpleNamespace(result_set=[[0]] if "AS matched" in query else [])


def _conn(graph: _Graph) -> Any:
    conn = cast(Any, object.__new__(FalkordbConnection))
    conn.graph = graph
    return conn


@pytest.fixture
def checked_values(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Every value the numeric check is called on, nested members included."""
    seen: list[Any] = []
    original = FalkordbConnection._check_parameter_number

    def spy(value: Any) -> None:
        seen.append(value)
        original(value)

    monkeypatch.setattr(
        FalkordbConnection, "_check_parameter_number", staticmethod(spy)
    )
    return seen


_DOCS = [{"id": i, "name": f"n{i}", "score": i / 2} for i in range(5)]
_LEAVES = sum(len(doc) for doc in _DOCS)


def test_a_vertex_batch_is_checked_once_per_value(checked_values: list[Any]) -> None:
    graph = _Graph()
    _conn(graph).upsert_docs_batch([dict(d) for d in _DOCS], "Person", ["id"])

    assert len(graph.calls) == 1
    assert len(checked_values) == _LEAVES


def test_a_union_vertex_batch_is_checked_once_per_value(
    checked_values: list[Any],
) -> None:
    graph = _Graph()
    docs = [{**d, "zones": ["a"]} for d in _DOCS]
    _conn(graph).upsert_docs_batch(docs, "Person", ["id"], union_properties=["zones"])

    assert len(graph.calls) == 1
    assert len(checked_values) == _LEAVES + len(docs)


def test_an_edge_batch_is_checked_once_per_value(checked_values: list[Any]) -> None:
    graph = _Graph()
    edges = [({"id": i}, {"id": i + 1}, {"w": i}) for i in range(4)]
    _conn(graph).insert_edges_batch(
        edges,
        source_class="Person",
        target_class="Person",
        relation_name="KNOWS",
        match_keys_source=("id",),
        match_keys_target=("id",),
    )

    assert len(graph.calls) == 1
    assert len(checked_values) == 3 * len(edges)


@pytest.mark.parametrize("value", [2**63, -(2**63) - 1, 1e-308])
def test_a_raw_query_still_checks_nested_parameters(value: float) -> None:
    graph = _Graph()
    with pytest.raises(ValueError):
        _conn(graph).execute("RETURN $v", v=[{"nested": (value,)}])
    assert graph.calls == []


def test_a_vertex_batch_still_rejects_an_out_of_range_integer() -> None:
    graph = _Graph()
    with pytest.raises(ValueError, match="64-bit"):
        _conn(graph).upsert_docs_batch([{"id": 1, "big": 2**63}], "Person", ["id"])
    assert graph.calls == []
