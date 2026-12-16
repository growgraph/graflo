"""I-JSON (RFC 7493), the values a GSTL document may hold (spec §3.1)."""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

from pydantic import BaseModel

#: The greatest integer a document may hold; the least is its negative.
MAX_SAFE_INTEGER = 2**53 - 1
#: From here on RFC 8785 renders a number with an exponent, not as an integer.
_EXPONENT_FROM = 1e21


def require_i_json(value: Any, at: str = "") -> None:
    """Refuse a number or string *value* holds, at any depth, that I-JSON does not.

    Models, mappings and sequences are walked; *at* is the path to *value*.

    Raises:
        ValueError: naming the path of a NaN, an infinity, a number its canonical
            rendering writes as an integer beyond ±(2^53 - 1), or a string with
            an unpaired surrogate.
    """
    if value is None or isinstance(value, bool):
        return
    if isinstance(value, str):
        if not value.isascii() and _has_surrogate(value):
            raise ValueError(f"{at or 'value'}: text with an unpaired surrogate")
    elif isinstance(value, int):
        if not -MAX_SAFE_INTEGER <= value <= MAX_SAFE_INTEGER:
            raise _beyond(at)
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{at or 'value'}: {value!r} is not a JSON number")
        if MAX_SAFE_INTEGER < abs(value) < _EXPONENT_FROM:
            raise _beyond(at)
    elif isinstance(value, BaseModel):
        for name in type(value).model_fields:
            require_i_json(getattr(value, name), f"{at}.{name}" if at else name)
    elif isinstance(value, Mapping):
        for key, item in value.items():
            require_i_json(key, at)
            require_i_json(item, f"{at}.{key}" if at else str(key))
    elif isinstance(value, (list, tuple, set, frozenset)):
        for index, item in enumerate(value):
            require_i_json(item, f"{at}[{index}]")


def _has_surrogate(text: str) -> bool:
    return any("\ud800" <= char <= "\udfff" for char in text)


def _beyond(at: str) -> ValueError:
    return ValueError(
        f"{at or 'value'}: an integer beyond ±(2^53 - 1) does not survive every "
        "JSON reader; write it as a string"
    )
