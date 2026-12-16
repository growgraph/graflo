"""Filters rendered for DuckDB select exactly what Python matching selects."""

from __future__ import annotations

import datetime as dt
from typing import Any

import duckdb
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from graflo.architecture.tables.types import duckdb_type
from graflo.filter.onto import FilterExpression
from graflo.hq.tables.filters import render_filter
from graflo.hq.tables.read import sql_ident
from test.hypothesis_budget import examples

COLUMNS = {
    "i": "int64",
    "d": "double",
    "s": "string",
    "b": "bool",
    "t": "timestamp",
    "l": "list<string>",
}
_UTC = dt.UTC
_moments = st.datetimes(
    min_value=dt.datetime(2000, 1, 1), max_value=dt.datetime(2030, 1, 1)
)
_cells = {
    "i": st.none() | st.integers(-5, 5),
    "d": st.none() | st.sampled_from([-1.5, 0.0, 1.0, 2.5, 3.0]),
    "s": st.none() | st.sampled_from(["", "a", "b", "é", "A"]),
    "b": st.none() | st.booleans(),
    "t": st.none() | _moments.map(lambda m: m.replace(tzinfo=_UTC)),
    "l": st.none() | st.lists(st.sampled_from(["a", "b", "c"]) | st.none(), max_size=3),
}
_rows = st.lists(st.fixed_dictionaries(_cells), min_size=1, max_size=8)
_values = st.one_of(
    st.integers(-5, 5),
    st.sampled_from([-1.5, 0.0, 1.0, 2.5, 2**60, float("inf")]),
    st.sampled_from(["", "a", "b", "é", "A", "1"]),
    st.booleans(),
    _moments.map(lambda m: m.replace(tzinfo=_UTC)),
    _moments,
    st.none(),
)
_operators = st.sampled_from(
    ["==", "!=", ">", "<", ">=", "<=", "IN", "ANY_IN", "IS_NULL", "IS_NOT_NULL"]
)
_fields = st.sampled_from([*COLUMNS, "missing"])


@st.composite
def _leaf(draw: Any) -> dict[str, Any]:
    op = draw(_operators)
    if op in ("IN", "ANY_IN"):
        value: Any = draw(st.lists(_values, max_size=3))
    elif op in ("IS_NULL", "IS_NOT_NULL"):
        value = []
    else:
        value = draw(_values)
    return {
        "kind": "leaf",
        "property": draw(_fields),
        "cmp_operator": op,
        "value": value,
    }


_filters = st.recursive(
    _leaf(),
    lambda deps: st.one_of(
        st.builds(
            lambda op, ds: {"kind": "composite", "operator": op, "deps": ds},
            st.sampled_from(["AND", "OR"]),
            st.lists(deps, min_size=2, max_size=3),
        ),
        deps.map(lambda d: {"kind": "composite", "operator": "NOT", "deps": [d]}),
        st.lists(deps, min_size=2, max_size=2).map(
            lambda ds: {"kind": "composite", "operator": "IF_THEN", "deps": ds}
        ),
    ),
    max_leaves=4,
)


def _python(expr: FilterExpression, rows: list[dict[str, Any]]) -> set[int]:
    """The rows *expr* matches as a read in Python matches them: errors match nothing."""
    out = set()
    for position, row in enumerate(rows):
        doc = {k: v for k, v in row.items() if v is not None}
        try:
            if expr.matches(doc):
                out.add(position)
        except Exception:
            pass
    return out


def _sql(condition: str, params: list[Any], rows: list[dict[str, Any]]) -> set[int]:
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        columns = ", ".join(
            f"{sql_ident(c)} {duckdb_type(t)}" for c, t in COLUMNS.items()
        )
        con.execute(f"CREATE TABLE r (position INTEGER, {columns})")
        con.executemany(
            f"INSERT INTO r VALUES (?, {', '.join('?' for _ in COLUMNS)})",
            [[i, *(row[c] for c in COLUMNS)] for i, row in enumerate(rows)],
        )
        found = con.execute(
            f"SELECT position FROM r WHERE {condition}", params
        ).fetchall()
    finally:
        con.close()
    return {position for (position,) in found}


_NULL_ROW = {c: None for c in COLUMNS}


@given(raw=_filters, rows=_rows)
@example(
    raw={
        "kind": "composite",
        "operator": "NOT",
        "deps": [{"kind": "leaf", "property": "s", "cmp_operator": "!=", "value": "a"}],
    },
    rows=[_NULL_ROW, {**_NULL_ROW, "s": "a"}, {**_NULL_ROW, "s": "b"}],
)
@example(
    raw={"kind": "leaf", "property": "l", "cmp_operator": "ANY_IN", "value": ["a"]},
    rows=[_NULL_ROW, {**_NULL_ROW, "l": [None, "a"]}, {**_NULL_ROW, "l": ["b"]}],
)
@settings(max_examples=examples(300), deadline=None)
def test_a_rendered_filter_selects_what_python_matching_selects(
    raw: dict[str, Any], rows: list[dict[str, Any]]
) -> None:
    try:
        expr = FilterExpression.model_validate(raw)
    except ValueError:
        return
    rendered = render_filter(expr, COLUMNS)
    if rendered is None:
        return
    condition, params = rendered
    assert _sql(condition, params, rows) == _python(expr, rows), condition


@pytest.mark.parametrize(
    "raw",
    [
        {"kind": "leaf", "property": "s", "cmp_operator": "==", "value": "a"},
        {"kind": "leaf", "property": "i", "cmp_operator": ">=", "value": 2},
        {"kind": "leaf", "property": "d", "cmp_operator": "<", "value": 2},
        {"kind": "leaf", "property": "i", "cmp_operator": "IN", "value": [1, 2]},
        {"kind": "leaf", "property": "l", "cmp_operator": "ANY_IN", "value": ["a"]},
        {"kind": "leaf", "property": "missing", "cmp_operator": "IS_NULL"},
        {
            "kind": "composite",
            "operator": "NOT",
            "deps": [
                {"kind": "leaf", "property": "s", "cmp_operator": "!=", "value": "a"}
            ],
        },
    ],
)
def test_filters_on_values_of_their_columns_type_render(raw: dict[str, Any]) -> None:
    assert render_filter(FilterExpression.model_validate(raw), COLUMNS) is not None


@pytest.mark.parametrize(
    "raw",
    [
        # int.__eq__(1.5) is NotImplemented: Python matches nothing.
        {"kind": "leaf", "property": "i", "cmp_operator": "==", "value": 1.5},
        # Comparing an aware timestamp with a naive one raises in Python.
        {
            "kind": "leaf",
            "property": "t",
            "cmp_operator": "<",
            "value": dt.datetime(2020, 1, 1),
        },
        {"kind": "leaf", "property": "s", "cmp_operator": "==", "value": 1},
    ],
)
def test_a_value_compared_otherwise_than_sql_compares_it_is_matched_in_python(
    raw: dict[str, Any],
) -> None:
    assert render_filter(FilterExpression.model_validate(raw), COLUMNS) is None
