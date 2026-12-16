"""Coerce a raw value — typically text read off a document — to a field's declared type.

The inverse of :func:`~graflo.architecture.onto_sample.infer_field_type`: that
one reads a type off values, this one makes a value conform to a declared type.
Every refusal is a :class:`CoercionError` whose ``kind`` says what went wrong,
so a caller can group failures and ask for a targeted correction.
"""

from __future__ import annotations

import math
import re
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Literal, TypeAlias

import rfc8785

from graflo.architecture.onto_sample import ISO_DATETIME_PATTERN
from graflo.architecture.schema.identity_uuid import validate_uuid_value
from graflo.architecture.schema.vertex import INT_RANGE, Property, PropertyType

CoercionKind: TypeAlias = Literal["type", "unit_mismatch", "list_item", "empty"]

_INT_TYPES = frozenset({PropertyType.INT, PropertyType.UINT})
_FLOAT_TYPES = frozenset({PropertyType.FLOAT, PropertyType.DOUBLE})
_NUMERIC_TYPES = _INT_TYPES | _FLOAT_TYPES

# ASCII digits only (GSTL §6.9): ``\d`` would also read other scripts' digits.
_NUMBER = r"[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?"
_FLOAT_TEXT = re.compile(rf"^{_NUMBER}$")
# A number followed by a unit token that starts with a letter or a unit sign,
# so ``1,000`` and ``1_000`` are malformed numbers rather than units.
_NUMBER_WITH_UNIT = re.compile(
    rf"^(?P<number>{_NUMBER})\s*(?P<unit>(?:[^\W\d_]|[%°‰$€£¥])\S*)$"
)

_TRUE_TEXT = frozenset({"true", "yes", "1"})
_FALSE_TEXT = frozenset({"false", "no", "0"})
#: Decimal digits of the greatest integer of :data:`INT_RANGE`; longer text is read through ``Decimal``.
_INT_DIGITS = 20


class CoercionError(ValueError):
    """A value that does not conform to its field's declared type.

    Attributes:
        field: Name of the field being coerced.
        value: The raw value as received.
        kind: ``type`` (wrong shape for the type), ``unit_mismatch`` (a unit
            other than the declared one), ``list_item`` (an item of a list
            failed; see ``index``) or ``empty`` (nothing to coerce).
        index: Position of the failing item when ``kind`` is ``list_item``.
    """

    def __init__(
        self,
        message: str,
        *,
        field: str,
        value: Any,
        kind: CoercionKind,
        index: int | None = None,
    ) -> None:
        super().__init__(message)
        self.field = field
        self.value = value
        self.kind = kind
        self.index = index


def coerce_value(value: Any, field: Property) -> Any:
    """Return *value* as the Python value *field* declares.

    - ``INT`` / ``UINT``: an ``int`` within :data:`INT_RANGE`; integral floats
      and number text that denotes an integer exactly (``7``, ``7.0``,
      ``1e3``) are accepted, ``bool`` and grouped digits (``1,000``) are not.
    - ``FLOAT`` / ``DOUBLE``: a finite ``float``.
    - ``BOOL``: a ``bool``; ``true/false/yes/no/1/0`` in any case.
    - ``STRING``: a stripped ``str``; a number becomes its RFC 8785 text
      (``7.0`` -> ``"7"``).
    - ``DATETIME``: an ISO 8601 **string**, not a ``datetime``. A space
      separator becomes ``T`` and ``z`` becomes ``Z``. A partial date
      (``YYYY``, ``YYYY-MM``) is refused, as the store refuses it.
    - ``DATE``: an ISO 8601 calendar date at year, month or day precision
      (``2010``, ``2010-03``, ``2010-03-15``), as a string; a ``date`` gives
      its day. A time of day, or a ``datetime``, is refused.
    - ``UUID``: a lower-cased UUID string.
    - ``LIST``: a list of ``item_type`` values; a bare scalar becomes a
      one-item list. A null or blank member is dropped, or refused when the
      property is ``strict``.
    - Untyped: the value unchanged.

    For a numeric field (or a list of numerics) whose ``semantics.unit`` is
    set, a string carrying exactly that unit (``"200 kV"`` for ``kV``) has it
    stripped. Unit matching is case-sensitive; no conversion is attempted.

    Raises:
        CoercionError: when *value* is empty or does not conform.
    """
    if _is_empty(value):
        raise CoercionError(
            f"{field.name}: no value", field=field.name, value=value, kind="empty"
        )
    if field.type is None:
        return value
    unit = field.semantics.unit if field.semantics is not None else None
    ftype = PropertyType(field.type)
    if ftype == PropertyType.LIST:
        item_type = PropertyType(field.item_type or PropertyType.STRING)
        items = list(value) if isinstance(value, (list, tuple)) else [value]
        out = []
        for index, item in enumerate(items):
            if _is_empty(item) and not field.strict:
                continue
            try:
                out.append(_coerce_scalar(item, item_type, unit, field.name))
            except CoercionError as error:
                raise CoercionError(
                    f"{field.name}[{index}]: {error}",
                    field=field.name,
                    value=value,
                    kind="list_item",
                    index=index,
                ) from error
        return out
    return _coerce_scalar(value, ftype, unit, field.name)


def _is_empty(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, (list, tuple)):
        return not value
    return False


def _coerce_scalar(value: Any, ftype: PropertyType, unit: str | None, name: str) -> Any:
    if _is_empty(value):
        raise CoercionError(f"{name}: no value", field=name, value=value, kind="empty")
    if isinstance(value, (list, tuple, dict)):
        raise CoercionError(
            f"{name}: expected a scalar {ftype.value}, got {type(value).__name__}",
            field=name,
            value=value,
            kind="type",
        )
    if ftype in _NUMERIC_TYPES and isinstance(value, str):
        value = _strip_unit(value.strip(), unit, name)
    if ftype in _INT_TYPES:
        return _coerce_int(value, ftype, name)
    if ftype in _FLOAT_TYPES:
        return _coerce_float(value, ftype, name)
    if ftype == PropertyType.BOOL:
        return _coerce_bool(value, name)
    if ftype == PropertyType.STRING:
        return _coerce_string(value, name)
    if ftype == PropertyType.DATETIME:
        return _coerce_datetime(value, name)
    if ftype == PropertyType.DATE:
        return _coerce_date(value, name)
    if ftype == PropertyType.UUID:
        try:
            return validate_uuid_value(str(value).strip(), context=name).lower()
        except ValueError as error:
            raise CoercionError(
                str(error), field=name, value=value, kind="type"
            ) from error
    raise CoercionError(
        f"{name}: unsupported type {ftype.value}", field=name, value=value, kind="type"
    )


def _is_digits(text: str) -> bool:
    """Whether *text* is unsigned digits short enough to read as they are."""
    return len(text) <= _INT_DIGITS and text.isascii() and text.isdigit()


def _strip_unit(text: str, unit: str | None, name: str) -> str:
    if _is_digits(text) or _FLOAT_TEXT.match(text):
        return text
    match = _NUMBER_WITH_UNIT.match(text)
    if match is None:
        return text
    found = match.group("unit")
    if unit is not None and found == unit:
        return match.group("number")
    expected = f"declared unit {unit!r}" if unit else "no declared unit"
    raise CoercionError(
        f"{name}: unit {found!r} does not match {expected}",
        field=name,
        value=text,
        kind="unit_mismatch",
    )


def _type_error(name: str, ftype: PropertyType, value: Any) -> CoercionError:
    # Python refuses to write out an integer of thousands of digits.
    large = isinstance(value, int) and value.bit_length() > 1024
    shown = f"an integer of {value.bit_length()} bits" if large else repr(value)
    return CoercionError(
        f"{name}: {shown} is not a valid {ftype.value}",
        field=name,
        value=value,
        kind="type",
    )


def _coerce_int(value: Any, ftype: PropertyType, name: str) -> int:
    result: int
    if isinstance(value, bool):
        raise _type_error(name, ftype, value)
    if isinstance(value, int):
        result = value
    elif isinstance(value, float):
        if not (math.isfinite(value) and value.is_integer()):
            raise _type_error(name, ftype, value)
        result = int(value)
    elif isinstance(value, str):
        result = _integer_text(value.strip(), ftype, name, value)
    else:
        raise _type_error(name, ftype, value)
    least, greatest = INT_RANGE[ftype]
    if not least <= result <= greatest:
        raise _type_error(name, ftype, value)
    return result


def _integer_text(text: str, ftype: PropertyType, name: str, value: Any) -> int:
    """The integer *text* denotes exactly, read as a decimal, never through a float."""
    if _is_digits(text):
        return int(text)
    if not _FLOAT_TEXT.match(text):
        raise _type_error(name, ftype, value)
    try:
        number = Decimal(text)
    except InvalidOperation:
        raise _type_error(name, ftype, value) from None
    # The size first: ``int`` of a large exponent would write out every digit.
    if number and (
        number.adjusted() >= _INT_DIGITS or number != number.to_integral_value()
    ):
        raise _type_error(name, ftype, value)
    return int(number)


def _coerce_float(value: Any, ftype: PropertyType, name: str) -> float:
    if isinstance(value, bool):
        raise _type_error(name, ftype, value)
    if isinstance(value, (int, float)):
        try:
            result = float(value)
        except OverflowError:
            raise _type_error(name, ftype, value) from None
    elif isinstance(value, str) and _FLOAT_TEXT.match(value.strip()):
        result = float(value.strip())
    else:
        raise _type_error(name, ftype, value)
    if not math.isfinite(result):
        raise _type_error(name, ftype, value)
    return result


def _coerce_bool(value: Any, name: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        text = value.strip().lower()
        if text in _TRUE_TEXT:
            return True
        if text in _FALSE_TEXT:
            return False
    raise _type_error(name, PropertyType.BOOL, value)


def _coerce_string(value: Any, name: str) -> str:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            return scalar_text(value)
        except ValueError:
            raise _type_error(name, PropertyType.STRING, value) from None
    raise _type_error(name, PropertyType.STRING, value)


def scalar_text(value: str | float) -> str:
    """The text of a string, boolean or number (GSTL §6.9): a string as it is,
    ``true`` or ``false``, an integer in decimal digits, any other number as RFC
    8785 renders it (``7.0`` -> ``"7"``, ``1e21`` -> ``"1e+21"``).

    Raises:
        ValueError: *value* is not finite, or an integer too large to write out.
    """
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if not math.isfinite(value):
        raise ValueError(f"{value!r} is not a finite number")
    return rfc8785.dumps(value).decode("ascii")


_DATE = re.compile(r"([0-9]{4})(?:-([0-9]{2})(?:-([0-9]{2}))?)?")


def _coerce_date(value: Any, name: str) -> str:
    if isinstance(value, datetime) or not isinstance(value, (date, str)):
        raise _type_error(name, PropertyType.DATE, value)
    if isinstance(value, date):
        return value.isoformat()
    text = value.strip()
    match = _DATE.fullmatch(text)
    if match is None:
        raise _type_error(name, PropertyType.DATE, value)
    year, month, day = match.groups()
    try:
        date(int(year), int(month or 1), int(day or 1))
    except ValueError:
        raise _type_error(name, PropertyType.DATE, value) from None
    return text


def _coerce_datetime(value: Any, name: str) -> str:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if not isinstance(value, str):
        raise _type_error(name, PropertyType.DATETIME, value)
    text = value.strip()
    if len(text) > 10 and text[10] == " ":
        text = f"{text[:10]}T{text[11:]}"
    if text.endswith("z"):
        text = f"{text[:-1]}Z"
    if not ISO_DATETIME_PATTERN.match(text):
        raise _type_error(name, PropertyType.DATETIME, value)
    try:
        datetime.fromisoformat(text)
    except ValueError:
        raise _type_error(name, PropertyType.DATETIME, value) from None
    return text
