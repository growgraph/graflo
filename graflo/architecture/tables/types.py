"""Column types of graph tables: the ``PropertyType`` map and inference for untyped fields.

A column type is written as text: a scalar name (``int64``, ``string``, …) or
``list<scalar>``. Every column has one; there is no JSON column. A UUID is
stored as its 36-character text, the form every target stores and keys.

An untyped field takes the type its values agree on: integers and floats widen
to ``double``; any other mixture is refused, naming the field, so that its
type is declared rather than guessed. ``FLOAT`` and ``DOUBLE`` fields are both
stored as ``double``: no value is rounded to single precision.
"""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Iterable
from enum import StrEnum
from functools import cache
from typing import Annotated, Any
from uuid import UUID

from pydantic import AfterValidator

from graflo.architecture.schema.coerce import CoercionError, coerce_value
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    property_type_value,
)


class ScalarType(StrEnum):
    """A scalar column type, as named in ``snapshot.yaml``."""

    INT64 = "int64"
    UINT64 = "uint64"
    DOUBLE = "double"
    BOOL = "bool"
    STRING = "string"
    TIMESTAMP = "timestamp"


_LIST_RE = re.compile(r"^list<([a-z0-9]+)>$")
_INT64_MAX = 2**63 - 1
_INT64_MIN = -(2**63)
_UINT64_MAX = 2**64 - 1
#: Integers beyond this lose precision as doubles, so they never widen to one.
_EXACT_IN_DOUBLE = 2**53

_FROM_FIELD: dict[PropertyType, ScalarType] = {
    PropertyType.INT: ScalarType.INT64,
    PropertyType.UINT: ScalarType.UINT64,
    PropertyType.FLOAT: ScalarType.DOUBLE,
    PropertyType.DOUBLE: ScalarType.DOUBLE,
    PropertyType.BOOL: ScalarType.BOOL,
    PropertyType.STRING: ScalarType.STRING,
    PropertyType.DATETIME: ScalarType.TIMESTAMP,
    PropertyType.UUID: ScalarType.STRING,
}

_TO_FIELD: dict[ScalarType, PropertyType] = {
    ScalarType.INT64: PropertyType.INT,
    ScalarType.UINT64: PropertyType.UINT,
    ScalarType.DOUBLE: PropertyType.DOUBLE,
    ScalarType.BOOL: PropertyType.BOOL,
    ScalarType.STRING: PropertyType.STRING,
    ScalarType.TIMESTAMP: PropertyType.DATETIME,
}

_DUCKDB: dict[ScalarType, str] = {
    ScalarType.INT64: "BIGINT",
    ScalarType.UINT64: "UBIGINT",
    ScalarType.DOUBLE: "DOUBLE",
    ScalarType.BOOL: "BOOLEAN",
    ScalarType.STRING: "VARCHAR",
    ScalarType.TIMESTAMP: "TIMESTAMPTZ",
}


class ColumnTypeConflict(ValueError):
    """An untyped field whose values agree on no column type."""


@cache
def parse_column_type(text: str) -> tuple[ScalarType, bool]:
    """``(scalar, is_list)`` of a column type's text.

    Raises:
        ValueError: *text* names no column type.
    """
    match = _LIST_RE.fullmatch(text)
    name = match.group(1) if match else text
    try:
        return ScalarType(name), match is not None
    except ValueError:
        raise ValueError(f"{text!r} is not a graph-tables column type") from None


def _checked(text: str) -> str:
    parse_column_type(text)
    return text


#: A column type's text, checked on validation.
ColumnType = Annotated[str, AfterValidator(_checked)]


def list_of(scalar: ScalarType) -> str:
    return f"list<{scalar.value}>"


def column_type(field: Property) -> str | None:
    """The column type of a declared *field*; None while it is untyped.

    A LIST property always names its ``item_type``; the schema refuses one without.
    """
    return _column_type(
        property_type_value(field.type), property_type_value(field.item_type)
    )


@cache
def _column_type(type_val: str | None, item_val: str | None) -> str | None:
    """:func:`column_type` by the field's type values, worked out once per pair."""
    if type_val is None:
        return None
    if type_val == PropertyType.LIST.value:
        return list_of(_FROM_FIELD[PropertyType(item_val)])
    return _FROM_FIELD[PropertyType(type_val)].value


def property_type(text: str) -> tuple[PropertyType, PropertyType | None]:
    """``(type, item_type)`` that declares a field of column type *text*."""
    scalar, is_list = parse_column_type(text)
    if is_list:
        return PropertyType.LIST, _TO_FIELD[scalar]
    return _TO_FIELD[scalar], None


def duckdb_type(text: str) -> str:
    """The DuckDB SQL type that writes a column of type *text* to Parquet."""
    scalar, is_list = parse_column_type(text)
    return f"{_DUCKDB[scalar]}[]" if is_list else _DUCKDB[scalar]


#: BigQuery reads a Parquet ``uint64`` into ``INT64``; a value above its range
#: fails the read.
_BIGQUERY: dict[ScalarType, str] = {
    ScalarType.INT64: "INT64",
    ScalarType.UINT64: "INT64",
    ScalarType.DOUBLE: "FLOAT64",
    ScalarType.BOOL: "BOOL",
    ScalarType.STRING: "STRING",
    ScalarType.TIMESTAMP: "TIMESTAMP",
}


def bigquery_type(text: str) -> str:
    """The BigQuery type a column of type *text* is read as from Parquet."""
    scalar, is_list = parse_column_type(text)
    return f"ARRAY<{_BIGQUERY[scalar]}>" if is_list else _BIGQUERY[scalar]


def canonical_value(value: Any, text: str) -> Any:
    """*value* as a column of type *text* holds it, so equal cells compare equal.

    Integers are ints, floats are doubles, a UUID is its
    text, a timestamp is in UTC (a naive one is read as UTC), list members
    alike; null stays null.

    Raises:
        ValueError: *value* does not fit the column type.
    """
    if value is None:
        return None
    scalar, is_list = parse_column_type(text)
    if is_list:
        if not isinstance(value, list | tuple):
            raise ValueError(f"{value!r} is not a list")
        return [None if v is None else _canonical_scalar(v, scalar) for v in value]
    return _canonical_scalar(value, scalar)


def _canonical_scalar(value: Any, scalar: ScalarType) -> Any:
    if scalar is ScalarType.BOOL:
        if not isinstance(value, bool):
            raise ValueError(f"{value!r} is not a boolean")
        return value
    if isinstance(value, bool) and scalar is not ScalarType.STRING:
        raise ValueError(f"boolean {value!r} is not a {scalar.value}")
    if scalar in (ScalarType.INT64, ScalarType.UINT64):
        if isinstance(value, float) and not value.is_integer():
            raise ValueError(f"{value!r} is not an integer")
        return int(value)
    if scalar is ScalarType.DOUBLE:
        return float(value)
    if scalar is ScalarType.STRING:
        return str(value)
    if not isinstance(value, dt.datetime):
        raise ValueError(f"{value!r} is not a datetime")
    if value.tzinfo is None:
        return value.replace(tzinfo=dt.UTC)
    return value.astimezone(dt.UTC)


class _Kinds:
    """What the values of one column have been seen to be."""

    def __init__(self) -> None:
        self.kinds: set[str] = set()
        self.int_min = 0
        self.int_max = 0
        self.seen_int = False

    def add(self, value: Any) -> None:
        if isinstance(value, bool):
            self.kinds.add("bool")
        elif isinstance(value, int):
            self.kinds.add("int")
            if self.seen_int:
                self.int_min = min(self.int_min, value)
                self.int_max = max(self.int_max, value)
            else:
                self.int_min = self.int_max = value
                self.seen_int = True
        elif isinstance(value, float):
            self.kinds.add("float")
        elif isinstance(value, str | UUID):
            self.kinds.add("str")
        elif isinstance(value, dt.datetime):
            self.kinds.add("datetime")
        else:
            self.kinds.add(type(value).__name__)

    def scalar(self, field: str) -> ScalarType | None:
        """The scalar type the values agree on; None if there were none."""
        kinds = self.kinds
        if not kinds:
            return None
        if kinds == {"bool"}:
            return ScalarType.BOOL
        if kinds == {"str"}:
            return ScalarType.STRING
        if kinds == {"datetime"}:
            return ScalarType.TIMESTAMP
        if kinds == {"int"}:
            if _INT64_MIN <= self.int_min and self.int_max <= _INT64_MAX:
                return ScalarType.INT64
            if self.int_min >= 0 and self.int_max <= _UINT64_MAX:
                return ScalarType.UINT64
            raise ColumnTypeConflict(
                f"field {field!r} holds integers outside the INT64 and UINT64 "
                "ranges; declare its type"
            )
        if kinds <= {"int", "float"}:
            if self.seen_int and max(-self.int_min, self.int_max) > _EXACT_IN_DOUBLE:
                raise ColumnTypeConflict(
                    f"field {field!r} mixes floats with integers too large for "
                    "a double to hold exactly; declare its type"
                )
            return ScalarType.DOUBLE
        raise ColumnTypeConflict(
            f"field {field!r} holds values of types {sorted(kinds)}, which "
            "share no column type; declare its type"
        )


class ColumnInference:
    """The column type of an untyped field, inferred from values given one by one.

    :func:`infer_column_type` states the rule; this accumulates it, so one pass
    over a table infers every untyped column at once.
    """

    def __init__(self, field: str) -> None:
        self.field = field
        self._scalars = _Kinds()
        self._members = _Kinds()
        self._lists = False

    def add(self, value: Any) -> None:
        """Take *value* into account; null is ignored.

        Raises:
            ColumnTypeConflict: *value* is a nested list or object.
        """
        if value is None:
            return
        if isinstance(value, list | tuple):
            self._lists = True
            for member in value:
                if member is None:
                    continue
                if isinstance(member, list | tuple | dict):
                    raise ColumnTypeConflict(
                        f"field {self.field!r} holds nested lists or objects; "
                        "graph tables hold lists of scalars only"
                    )
                self._members.add(member)
        else:
            self._scalars.add(value)

    def result(self) -> str | None:
        """The column type every value seen fits; None if all were null.

        Raises:
            ColumnTypeConflict: The values agree on no type.
        """
        if self._lists and self._scalars.kinds:
            raise ColumnTypeConflict(
                f"field {self.field!r} holds both lists and scalars "
                f"({sorted(self._scalars.kinds)}); declare its type"
            )
        if self._lists:
            item = self._members.scalar(self.field)
            return None if item is None else list_of(item)
        scalar = self._scalars.scalar(self.field)
        return None if scalar is None else scalar.value


def infer_column_type(field: str, values: Iterable[Any]) -> str | None:
    """The column type every non-null value of *field* fits; None if all are null.

    Scalars: all booleans → ``bool``; all integers → ``int64``, or ``uint64``
    past the INT64 range when none is negative; integers and floats → ``double``;
    strings and UUIDs → ``string``; datetimes → ``timestamp``. Lists → ``list<…>``
    of the type their members agree on, nulls in them skipped; a field of empty
    lists only is None.

    Raises:
        ColumnTypeConflict: The values agree on no type: booleans with numbers,
            numbers with strings, lists with scalars, nested lists or objects,
            dates, decimals, integers outside UINT64 or too large to widen.
    """
    inference = ColumnInference(field)
    for value in values:
        inference.add(value)
    return inference.result()


def stored_value(value: Any, field: Property) -> Any:
    """*value* as a column of *field*'s declared type stores it; untyped, unchanged.

    The field's coercion (:func:`~graflo.architecture.schema.coerce.coerce_value`),
    then the column's canonical form (:func:`canonical_value`). A blank scalar
    is no value, as coercion defines it, and is stored as null; an empty list
    is a list, and a null or blank member of a list is a null member. A timestamp must be a full date and time; a partial date
    (``2020``) has no timestamp.

    Raises:
        ValueError: *value* does not fit the declared type.
    """
    text = column_type(field)
    if text is None or value is None:
        return value
    scalar, is_list = parse_column_type(text)
    if is_list and isinstance(value, list | tuple):
        coerced = [_stored_member(v, field) for v in value]
    else:
        try:
            coerced = coerce_value(value, field)
        except CoercionError as exc:
            if exc.kind == "empty":
                return None
            raise
    if scalar is ScalarType.TIMESTAMP:
        coerced = (
            [None if v is None else _timestamp(v) for v in coerced]
            if is_list
            else _timestamp(coerced)
        )
    return canonical_value(coerced, text)


def _stored_member(value: Any, field: Property) -> Any:
    """One member of a list *field*, coerced; a null or blank member is null."""
    if value is None:
        return None
    try:
        (coerced,) = coerce_value([value], field)
    except CoercionError as exc:
        cause = exc.__cause__
        if isinstance(cause, CoercionError) and cause.kind == "empty":
            return None
        raise
    return coerced


def _timestamp(value: Any) -> dt.datetime:
    if isinstance(value, dt.datetime):
        return value
    try:
        return dt.datetime.fromisoformat(str(value))
    except ValueError:
        raise ValueError(f"{value!r} is not a full date and time") from None
