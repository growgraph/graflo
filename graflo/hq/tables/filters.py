"""Filters as DuckDB conditions that select exactly the rows Python matching selects.

A read of a graph-tables store evaluates a :class:`FilterExpression` as
:meth:`FilterExpression.matches` does on a row's document (its non-null
fields), with any exception meaning *no match*. :func:`render_filter` gives a
condition over the table's typed columns with the same result on every row,
or ``None`` when some leaf cannot be rendered so; the caller then matches in
Python. Each rendered leaf is two-valued (``COALESCE(…, FALSE)``), so ``NOT``
and implication see what Python sees.

A leaf renders when its value fits its column the way Python compares it: a
string with a string column, an integer with an integer column, a number with
a double column, a boolean with a boolean column, an aware datetime with a
timestamp column, and ``ANY_IN`` members of a list column's member type.
A field that is no column of the table is never set, so it renders as a
constant.
"""

from __future__ import annotations

import datetime as dt
import math
from collections.abc import Mapping
from typing import Any

from graflo.architecture.tables.types import duckdb_type, parse_column_type
from graflo.filter.onto import (
    DUNDER_TO_CMP,
    ComparisonOperator,
    FilterExpression,
    LogicalOperator,
)
from graflo.hq.tables.read import sql_ident

_ORDER = {
    ComparisonOperator.EQ: "=",
    ComparisonOperator.NEQ: "!=",
    ComparisonOperator.GT: ">",
    ComparisonOperator.LT: "<",
    ComparisonOperator.GE: ">=",
    ComparisonOperator.LE: "<=",
}


class _Unrenderable(Exception):
    """A part of the expression has no faithful SQL form."""


def render_filter(
    expr: FilterExpression | None, columns: Mapping[str, str]
) -> tuple[str, list[Any]] | None:
    """*expr* as a condition over a table whose field columns are *columns*.

    Returns the condition and its parameters, ``("TRUE", [])`` for no
    expression, or ``None`` when *expr* must be matched in Python.

    Args:
        expr: The filter, as ``FilterExpression.matches`` evaluates it.
        columns: The table's field columns (name to column type); reserved
            and endpoint columns are not fields of a document.
    """
    if expr is None:
        return "TRUE", []
    params: list[Any] = []
    try:
        return _render(expr, columns, params), params
    except _Unrenderable:
        return None


def _render(
    expr: FilterExpression, columns: Mapping[str, str], params: list[Any]
) -> str:
    if expr.kind == "leaf":
        return _leaf(expr, columns, params)
    if expr.operator is None:
        raise _Unrenderable
    deps = expr.deps
    if len(deps) == 1:
        if expr.operator != LogicalOperator.NOT:
            raise _Unrenderable
        return f"(NOT {_render(deps[0], columns, params)})"
    rendered = [_render(dep, columns, params) for dep in deps]
    if expr.operator == LogicalOperator.AND:
        return "(" + " AND ".join(rendered) + ")" if rendered else "TRUE"
    if expr.operator == LogicalOperator.OR:
        return "(" + " OR ".join(rendered) + ")" if rendered else "FALSE"
    if expr.operator == LogicalOperator.IMPLICATION and len(rendered) == 2:
        return f"((NOT {rendered[0]}) OR {rendered[1]})"
    raise _Unrenderable


def _leaf(expr: FilterExpression, columns: Mapping[str, str], params: list[Any]) -> str:
    if expr.property is None:
        return "FALSE"
    op = expr.cmp_operator
    column = columns.get(expr.property)
    if op == ComparisonOperator.IS_NULL:
        return "TRUE" if column is None else f"({sql_ident(expr.property)} IS NULL)"
    if op == ComparisonOperator.IS_NOT_NULL:
        return (
            "FALSE" if column is None else f"({sql_ident(expr.property)} IS NOT NULL)"
        )
    if column is None:
        # Never set: every other comparison is false on a missing field.
        return "FALSE"
    name = sql_ident(expr.property)
    scalar, is_list = parse_column_type(column)
    if op == ComparisonOperator.IN:
        members = expr._in_members()
        if is_list or not all(_fits(v, scalar.value) for v in members):
            raise _Unrenderable
        if not members:
            return "FALSE"
        params.extend(members)
        marks = ", ".join("?" for _ in members)
        return f"COALESCE({name} IN ({marks}), FALSE)"
    if op == ComparisonOperator.ANY_IN:
        if not is_list:
            return "FALSE"
        members = expr._in_members()
        if not members or not all(_fits(v, scalar.value) for v in members):
            raise _Unrenderable
        params.append(members)
        return (
            f"COALESCE(list_has_any({name}, ?::{duckdb_type(scalar.value)}[]), FALSE)"
        )
    cmp = DUNDER_TO_CMP.get(expr.unary_op) if expr.unary_op is not None else op
    if cmp not in _ORDER or is_list:
        raise _Unrenderable
    if not expr.value:
        return "FALSE"
    value = expr.value[0]
    if not _fits(value, scalar.value):
        raise _Unrenderable
    params.append(value)
    return f"COALESCE({name} {_ORDER[cmp]} ?, FALSE)"


def _fits(value: Any, scalar: str) -> bool:
    """Whether Python compares a stored value of column type *scalar* with *value* as SQL does.

    The stored value's own method does the comparing (``int.__lt__(1.5)`` is
    ``NotImplemented``, so no match), so an integer column takes integers
    only, while a double column takes any finite number.
    """
    if isinstance(value, bool):
        return scalar == "bool"
    if scalar == "int64":
        return isinstance(value, int)
    if scalar == "double":
        if isinstance(value, int):
            # Beyond 2**53 SQL compares the integer as a double, Python exactly.
            return abs(value) <= 2**53
        return isinstance(value, float) and math.isfinite(value)
    if scalar == "string":
        return isinstance(value, str)
    if scalar == "timestamp":
        return isinstance(value, dt.datetime) and value.utcoffset() is not None
    return False


__all__ = ["render_filter"]
