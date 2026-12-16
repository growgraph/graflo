"""Appendices A and B of the GSTL specification, derived from the contract.

The canonical form leaves out a member equal to its constant default and sorts
the arrays whose order carries no meaning. Both tables are part of the
specification: code that drifts from them computes other hashes under the same
``CANON_VERSION``, so a test compares them with the specification's copy.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any, get_args, get_origin

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.json_schema import spec_name
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.canonicalize import (
    CANON_VERSION,
    CLASSIFIED_MAPPINGS,
    LIST_ORDER,
    NO_DEFAULT,
    constant_default,
    dump_key,
)
from graflo.architecture.evolution.laws import op_laws

#: Appendix A's marker of a member without a default.
REQUIRED = "required"
#: Appendix A's marker of a member whose default depends on other members.
COMPUTED = "computed"


def _unwrap(annotation: Any) -> Iterator[Any]:
    if get_origin(annotation) is None:
        yield annotation
        return
    for argument in get_args(annotation):
        yield from _unwrap(argument)


def contract_models() -> list[type[ConfigBaseModel]]:
    """Every object type a manifest or an operation can contain, by name."""
    seen: dict[type[ConfigBaseModel], None] = {}

    def visit(model: Any) -> None:
        if not (isinstance(model, type) and issubclass(model, ConfigBaseModel)):
            return
        if model in seen:
            return
        seen[model] = None
        for info in model.model_fields.values():
            for concrete in _unwrap(info.annotation):
                visit(concrete)

    for root in (GraphManifest, *op_laws()):
        visit(root)
    return sorted(seen, key=lambda m: (m.__name__, m.__module__))


def _members(model: type[ConfigBaseModel]) -> Iterator[tuple[str, str, Any]]:
    """``(field name, member name, field info)`` in member-name order."""
    rows = [
        (name, dump_key(name, info), info) for name, info in model.model_fields.items()
    ]
    yield from sorted(rows, key=lambda row: row[1])


def default_of(model: type[ConfigBaseModel], name: str) -> Any:
    """Appendix A's entry for *model*'s field *name*.

    The constant default in canonical form, or :data:`REQUIRED` /
    :data:`COMPUTED`.
    """
    value = constant_default(model, name)
    if value is not NO_DEFAULT:
        return value
    return REQUIRED if model.model_fields[name].is_required() else COMPUTED


def defaults_table(models: list[type[ConfigBaseModel]]) -> dict[str, Any]:
    """Appendix A as data: ``{"canon", "defaults": {type: {member: default}}}``.

    Raises:
        ValueError: when two object types share a name and disagree on a member.
    """
    table: dict[str, dict[str, Any]] = {}
    for model in models:
        entries = table.setdefault(spec_name(model), {})
        for name, key, _ in _members(model):
            value = default_of(model, name)
            if key in entries and entries[key] != value:
                raise ValueError(
                    f"two object types named {spec_name(model)!r} disagree on the "
                    f"default of {key!r}"
                )
            entries[key] = value
    return {"canon": CANON_VERSION, "defaults": dict(sorted(table.items()))}


def list_order_table(models: list[type[ConfigBaseModel]]) -> dict[str, Any]:
    """Appendix B as data: the order of every classified array member."""
    member = {
        (model.__name__, name): key
        for model in models
        for name, key, _ in _members(model)
    }
    named = {model.__name__: spec_name(model) for model in models}

    def path(model: str, name: str) -> str:
        return f"{named.get(model, model)}.{member.get((model, name), name)}"

    return {
        "canon": CANON_VERSION,
        "list_order": dict(
            sorted(
                (path(model, name), order.value)
                for (model, name), order in LIST_ORDER.items()
            )
        ),
        "classified_mappings": sorted(
            path(model, name) for model, name in CLASSIFIED_MAPPINGS
        ),
    }
