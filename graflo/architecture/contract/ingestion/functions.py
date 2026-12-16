"""Function references of transforms (GSTL §11).

A transform names the function it runs with one string, ``function``:

- a bare name, one of :data:`BUILTINS`, whose algorithm the specification
  defines;
- ``python:<module>.<attribute>``, a Python callable imported by this
  implementation and by no other.
"""

from __future__ import annotations

import functools
import importlib
from collections.abc import Callable, Mapping
from types import MappingProxyType
from typing import Any

from graflo.architecture.schema.coerce import scalar_text
from graflo.util import transform as _library

#: The prefix of a reference to a Python callable.
PYTHON_PREFIX = "python:"

#: The module the built-ins live in, and the retired ``module`` default.
BUILTIN_MODULE = _library.__name__


def text_argument(value: Any) -> str | None:
    """An argument of a built-in as the text it reads (GSTL §11.2).

    ``None`` as it is, a scalar by
    :func:`~graflo.architecture.schema.coerce.scalar_text`.

    Raises:
        TypeError: an array, an object or any other value, which fails the call.
        ValueError: a number that is not finite.
    """
    if value is None:
        return None
    if isinstance(value, (str, int, float)):
        return scalar_text(value)
    raise TypeError(f"a built-in reads text, not {type(value).__name__}")


def _reading_text(function: Callable[..., Any]) -> Callable[..., Any]:
    """*function* with each positional argument read by :func:`text_argument`."""

    @functools.wraps(function)
    def call(*args: Any, **params: Any) -> Any:
        return function(*(text_argument(arg) for arg in args), **params)

    return call


#: The built-in functions of GSTL §11, by name. ``coalesce_fields`` takes the
#: whole record; every other one reads its arguments as text.
BUILTINS: Mapping[str, Callable[..., Any]] = MappingProxyType(
    {
        "coalesce_fields": _library.coalesce_fields,
        **{
            name: _reading_text(getattr(_library, name))
            for name in (
                "affix_gated_key",
                "camel_to_snake",
                "gated_normalized_key",
                "normalize_label",
                "normalized_key",
                "remove_prefix",
                "remove_suffix",
                "snake_to_camel",
                "split_keep_part",
                "tagged_key",
            )
        },
    }
)


def resolve_function(reference: str) -> Callable[..., Any]:
    """The callable *reference* names.

    Raises:
        ValueError: a bare name that is no built-in, a ``python:`` reference
            that does not import, or one spelling a built-in.
    """
    if not reference.startswith(PYTHON_PREFIX):
        try:
            return BUILTINS[reference]
        except KeyError:
            raise ValueError(
                f"function {reference!r} is no built-in ({', '.join(BUILTINS)}); "
                f"a Python callable is written `{PYTHON_PREFIX}<module>.<name>`"
            ) from None
    path = reference.removeprefix(PYTHON_PREFIX)
    module, _, name = path.rpartition(".")
    if not module or not name:
        raise ValueError(
            f"function {reference!r} is written `{PYTHON_PREFIX}<module>.<name>`"
        )
    if module == BUILTIN_MODULE and name in BUILTINS:
        raise ValueError(f"function {reference!r} is the built-in `{name}`")
    try:
        found = getattr(importlib.import_module(module), name)
    except (ImportError, AttributeError) as exc:
        raise ValueError(f"function {reference!r} does not import: {exc}") from None
    if not callable(found):
        raise ValueError(f"function {reference!r} is not callable")
    return found


def function_reference(module: str, name: str) -> str:
    """The ``function`` a retired ``module`` and ``foo`` pair is written as."""
    if module == BUILTIN_MODULE and name in BUILTINS:
        return name
    return f"{PYTHON_PREFIX}{module}.{name}"


def read_function(
    data: Mapping[str, Any],
    *,
    lift: bool,
    default_module: str | None = None,
    default_name: str | None = None,
) -> Mapping[str, Any]:
    """*data* with no retired ``module`` or ``foo``: refused, or under *lift*
    folded into ``function``.

    *default_module* and *default_name* are the ``module`` and ``foo`` a model
    once defaulted to, used when *data* sets only the other.

    Raises:
        ValueError: naming the ``function`` to write; when lifting, for a
            ``function`` written beside them or a pair that is incomplete.
    """
    if "module" not in data and "foo" not in data:
        return data
    module = data.get("module", default_module)
    name = data.get("foo", default_name)
    rest = {k: v for k, v in data.items() if k not in ("module", "foo")}
    if not isinstance(module, str) or not isinstance(name, str):
        raise ValueError(
            "`module` and `foo` are retired: write "
            f"`function: <built-in>` or `function: {PYTHON_PREFIX}<module>.<name>`"
        )
    written = function_reference(module, name)
    if not lift:
        raise ValueError(f"`module` and `foo` are written `function: {written}`")
    if "function" in rest:
        raise ValueError("`module`/`foo` and `function` are both written")
    return {**rest, "function": written}


__all__ = [
    "BUILTINS",
    "BUILTIN_MODULE",
    "PYTHON_PREFIX",
    "function_reference",
    "read_function",
    "resolve_function",
]
