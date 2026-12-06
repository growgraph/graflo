"""What TigerGraph stores for a value of a declared attribute type.

The upsert writer and the bulk loading job both go through here, so a value
reaches the graph the same way on either path. TigerGraph stores no null: an
attribute written as null holds its type's default (:func:`null_value`), which
is also what a loading job stores for an empty field.
"""

from __future__ import annotations

import datetime as dt
import math
from collections.abc import Callable
from decimal import Decimal
from functools import cache, partial
from typing import Any, Literal
from uuid import UUID

ColumnKind = Literal["string", "number", "bool", "datetime", "list", "other"]

_NUMBER_TYPES = ("INT", "UINT", "FLOAT", "DOUBLE")


@cache
def column_kind(gsql_type: str) -> ColumnKind:
    """The kind of a GSQL attribute type, as the writers treat it."""
    token = gsql_type.strip().upper()
    if token.startswith(("LIST<", "SET<")):
        return "list"
    if token.startswith("STRING"):
        return "string"
    if token == "DATETIME":
        return "datetime"
    if token == "BOOL":
        return "bool"
    if token.startswith(_NUMBER_TYPES):
        return "number"
    return "other"


def item_type(gsql_type: str) -> str:
    """The item type of a ``LIST<…>`` or ``SET<…>`` type."""
    token = gsql_type.strip()
    return token[token.index("<") + 1 : token.rindex(">")].strip()


def null_value(gsql_type: str) -> Any:
    """What an attribute holds once written as null; ``None`` for a kind with no default."""
    return {
        "string": "",
        "number": 0,
        "bool": False,
        "datetime": "1970-01-01 00:00:00",
        "list": [],
    }.get(column_kind(gsql_type))


def _text(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | str):
        return str(value)
    if isinstance(value, float | Decimal):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"a non-finite number cannot be stored: {value!r}")
        return repr(number)
    if isinstance(value, dt.datetime | dt.date | dt.time):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    raise TypeError(f"a {type(value).__name__} value cannot be stored: {value!r}")


def _datetime(value: Any) -> str:
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(dt.UTC)
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, dt.date):
        return value.strftime("%Y-%m-%d")
    return _text(value)


def _number(value: Any) -> int | float:
    if isinstance(value, bool):
        raise TypeError(f"a bool cannot be stored as a number: {value!r}")
    if isinstance(value, int):
        return value
    if isinstance(value, float | Decimal):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"a non-finite number cannot be stored: {value!r}")
        return number
    raise TypeError(f"a {type(value).__name__} value cannot be stored as a number")


def stored_value(value: Any, gsql_type: str) -> Any:
    """*value* as an attribute of *gsql_type* holds it, JSON-ready; ``None`` stays ``None``.

    A ``STRING`` attribute takes the text of any scalar, a ``DATETIME`` the
    loader's ``%Y-%m-%d %H:%M:%S`` form, a list its non-null items converted
    to the item type. Other kinds pass through.

    Raises:
        TypeError: The value cannot be held by the type (a mapping in a
            ``STRING``, a scalar in a list, a bool in a number).
        ValueError: A number is not finite.
    """
    if value is None:
        return None
    return converter(gsql_type)(value)


def _same(value: Any) -> Any:
    return value


def _list(gsql_type: str, convert_item: Callable[[Any], Any], value: Any) -> list[Any]:
    if not isinstance(value, list | tuple | set | frozenset):
        raise TypeError(f"a {gsql_type} attribute takes a list; got {value!r}")
    return [convert_item(v) for v in value if v is not None]


@cache
def converter(gsql_type: str) -> Callable[[Any], Any]:
    """:func:`stored_value` for *gsql_type*, chosen once; it takes a non-null value."""
    kind = column_kind(gsql_type)
    if kind == "list":
        return partial(_list, gsql_type, converter(item_type(gsql_type)))
    if kind == "string":
        return _text
    if kind == "datetime":
        return _datetime
    if kind == "number":
        return _number
    return _same


def value_text(value: Any) -> str:
    """The text a loading job reads for a value :func:`stored_value` returned."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return repr(value)
    return str(value)
