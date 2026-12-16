"""Filter values travel as bound parameters where the driver takes them."""

from __future__ import annotations

from datetime import datetime

import pytest

from graflo.filter.onto import (
    BoundParams,
    ComparisonOperator,
    FilterExpression,
    render_conjunct,
)
from graflo.onto import ExpressionFlavor

HOSTILE = 'x" || true || "'


def _expr(raw) -> FilterExpression:
    return FilterExpression.from_dict(raw)


@pytest.mark.parametrize(
    ("kind", "doc_name", "expected"),
    [
        (ExpressionFlavor.AQL, "d", 'd["name"] == @f0'),
        (ExpressionFlavor.CYPHER, "n", "n.name = $f0"),
        (ExpressionFlavor.SQL, "", '"name" = %(f0)s'),
    ],
)
def test_a_value_is_bound_not_written(kind, doc_name, expected) -> None:
    params = BoundParams(kind)

    rendered = _expr(["==", HOSTILE, "name"])(
        doc_name=doc_name, kind=kind, params=params
    )

    assert rendered == expected
    assert params.values == {"f0": HOSTILE}


def test_in_binds_its_members() -> None:
    cypher = BoundParams(ExpressionFlavor.CYPHER)
    sql = BoundParams(ExpressionFlavor.SQL)
    expr = _expr(["IN", ["a", "b"], "status"])

    assert expr(doc_name="n", kind=ExpressionFlavor.CYPHER, params=cypher) == (
        "n.status IN $f0"
    )
    assert cypher.values == {"f0": ["a", "b"]}
    assert expr(kind=ExpressionFlavor.SQL, params=sql) == (
        '"status" IN (%(f0)s, %(f1)s)'
    )
    assert sql.values == {"f0": "a", "f1": "b"}


def test_names_run_on_across_a_composite_and_a_second_filter() -> None:
    params = BoundParams(ExpressionFlavor.AQL)
    expr = _expr({"OR": [["==", 1, "a"], {"AND": [["==", 2, "b"], [">", 3, "c"]]}]})

    first = render_conjunct(
        expr, kind=ExpressionFlavor.AQL, doc_name="d", params=params
    )
    second = _expr(["==", 4, "e"])(
        doc_name="d", kind=ExpressionFlavor.AQL, params=params
    )

    assert first == '(d["a"] == @f0 OR (d["b"] == @f1 AND d["c"] > @f2))'
    assert second == 'd["e"] == @f3'
    assert params.values == {"f0": 1, "f1": 2, "f2": 3, "f3": 4}


@pytest.mark.parametrize(
    ("kind", "doc_name", "expected"),
    [
        (ExpressionFlavor.NGQL, "v.T", "v.T.name == $f0"),
        (ExpressionFlavor.GSQL, "s", "s.name == f0"),
    ],
)
def test_ngql_and_gsql_bind_a_string(kind, doc_name, expected) -> None:
    params = BoundParams(kind)

    rendered = _expr(["==", HOSTILE, "name"])(
        doc_name=doc_name, kind=kind, params=params
    )

    assert rendered == expected
    assert params.values == {"f0": HOSTILE}


@pytest.mark.parametrize(
    ("kind", "value", "bound"),
    [
        (ExpressionFlavor.NGQL, datetime(2024, 1, 2), "2024-01-02T00:00:00"),
        (ExpressionFlavor.NGQL, ["a", 1, 2.5], ["a", 1, 2.5]),
        (ExpressionFlavor.GSQL, ["a", "b"], ["a", "b"]),
        (ExpressionFlavor.GSQL, True, True),
    ],
)
def test_a_value_the_driver_takes_is_bound(kind, value, bound) -> None:
    params = BoundParams(kind)
    op = "IN" if isinstance(value, list) else "=="

    _expr({"property": "x", "cmp_operator": op, "value": [value]})(
        doc_name="v", kind=kind, params=params
    )

    assert params.values == {"f0": bound}


@pytest.mark.parametrize(
    ("kind", "value", "literal"),
    [
        (ExpressionFlavor.NGQL, None, "null"),
        (ExpressionFlavor.GSQL, ["a", 1], '["a", 1]'),
        (ExpressionFlavor.GSQL, [], "[]"),
        (ExpressionFlavor.GSQL, 2**64, str(2**64)),
    ],
)
def test_a_value_the_driver_cannot_take_stays_a_literal(kind, value, literal) -> None:
    params = BoundParams(kind)
    op = "IN" if isinstance(value, list) else "=="

    rendered = _expr({"property": "x", "cmp_operator": op, "value": [value]})(
        doc_name="v", kind=kind, params=params
    )

    assert str(rendered).endswith(literal)
    assert params.values == {}


def test_a_rest_filter_refuses_parameters() -> None:
    with pytest.raises(ValueError, match="REST"):
        _expr(["==", "a", "x"])(
            doc_name="",
            kind=ExpressionFlavor.GSQL,
            params=BoundParams(ExpressionFlavor.GSQL),
        )


def test_a_flavor_without_parameters_refuses_them() -> None:
    with pytest.raises(ValueError, match="bound parameters"):
        BoundParams(ExpressionFlavor.PYTHON)


def test_a_python_style_operator_is_not_written_into_a_query() -> None:
    expr = _expr({"property": "x", "cmp_operator": "==", "value": 1})

    assert expr(doc_name="d", kind=ExpressionFlavor.AQL) == 'd["x"] == 1'
    assert expr(doc_name="n", kind=ExpressionFlavor.CYPHER) == "n.x = 1"
    assert expr.matches({"x": 1})


def test_a_query_fragment_operator_still_is() -> None:
    expr = FilterExpression.from_list(["==", 2, "y", "% 2"])

    assert expr(doc_name="d", kind=ExpressionFlavor.AQL) == 'd["y"] % 2 == 2'


@pytest.mark.parametrize(
    ("value", "literal"),
    [
        (True, "true"),
        (None, "null"),
        (2.5, "2.5"),
        ('a\nb\t\\"c', '"a\\nb\\t\\\\\\"c"'),
        (datetime(2024, 1, 2, 3, 4, 5), '"2024-01-02T03:04:05"'),
    ],
)
def test_literals_are_well_formed(value, literal) -> None:
    rendered = _expr(["==", value, "x"])(doc_name="v", kind=ExpressionFlavor.NGQL)

    assert rendered == f"v.x == {literal}"


@pytest.mark.parametrize("value", ["a\x00b", "a\x1bb", float("nan"), object()])
def test_a_value_with_no_safe_literal_is_refused(value) -> None:
    with pytest.raises(ValueError, match="literal"):
        _expr(["==", value, "x"])(doc_name="v", kind=ExpressionFlavor.NGQL)


def test_a_rest_filter_value_that_would_split_the_filter_is_refused() -> None:
    expr = _expr(["==", 'a",b', "name"])

    with pytest.raises(ValueError, match="REST"):
        expr(doc_name="", kind=ExpressionFlavor.GSQL)


def test_a_sql_field_the_table_lacks_reads_as_null() -> None:
    """As a missing property does on a graph backend: unknown, never an error."""
    params = BoundParams(ExpressionFlavor.SQL)
    present = frozenset({"kind"})

    rendered = _expr({"OR": [["==", "i1", "installation"], ["==", "k", "kind"]]})(
        doc_name="", kind=ExpressionFlavor.SQL, params=params, columns=present
    )

    assert rendered == 'NULL OR "kind" = %(f0)s'
    assert params.values == {"f0": "k"}


@pytest.mark.parametrize(
    ("operator", "expected"),
    [
        (ComparisonOperator.IS_NULL, "TRUE"),
        (ComparisonOperator.IS_NOT_NULL, "FALSE"),
        (ComparisonOperator.EQ, "NULL"),
    ],
)
def test_a_null_check_on_a_missing_sql_field_is_decided(operator, expected) -> None:
    leaf = FilterExpression(
        kind="leaf",
        property="installation",
        cmp_operator=operator,
        value=[] if operator != ComparisonOperator.EQ else ["i1"],
    )

    rendered = leaf(kind=ExpressionFlavor.SQL, doc_name="", columns=frozenset())

    assert rendered == expected
