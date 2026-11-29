"""The order a manifest is written in.

One model, one text: lists that are sets (see
:data:`~graflo.architecture.evolution.canonicalize.LIST_ORDER`) are written
sorted by their identifying keys, ordered lists as they are, and each element
leads with its identifying keys. Two dumps of the same model are therefore
byte-identical whatever order built it, which keeps ``git diff`` to real
changes. Only order changes: values, ``description`` and ``semantics``
included, are written as they are.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Mapping
from typing import Any

from pydantic import AliasChoices

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.canonicalize import (
    Walk,
    canonical_payload,
    dump_key,
    walk_payload,
)

#: Keys that identify an element, written first and sorted on, in this order.
#: Schema edges name their ends ``source``/``target``, edge steps ``from``/``to``.
IDENT_KEYS: tuple[str, ...] = (
    "name",
    "resource_name",
    "source",
    "target",
    "from",
    "to",
    "relation",
)


def _text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return json.dumps(value, sort_keys=True, default=str)


def _canonical_json(element: Any) -> str:
    return json.dumps(element, sort_keys=True, separators=(",", ":"), default=str)


def readable_sort_key(element: Any) -> tuple[int, tuple[str, ...], str]:
    """Strings by value, mappings by their identifying keys; JSON breaks ties."""
    if isinstance(element, str):
        return (0, (element,), element)
    if isinstance(element, Mapping):
        ident = tuple(_text(element.get(key)) for key in IDENT_KEYS)
        return (1, ident, _canonical_json(element))
    return (2, (), _canonical_json(element))


def _identifying_keys_first(payload: dict[str, Any]) -> dict[str, Any]:
    first = [key for key in IDENT_KEYS if key in payload]
    if not first:
        return payload
    ordered = {key: payload[key] for key in first}
    ordered.update((key, value) for key, value in payload.items() if key not in ordered)
    return ordered


LAYOUT_WALK = Walk(
    sort_key=readable_sort_key,
    # Pipeline steps are written as the model dumps them, not in the spelling
    # the hash renders them in.
    field_overrides=False,
    order_keys=_identifying_keys_first,
    sort_mapping_keys=True,
)


def layout_payload(model: Any, payload: Any) -> Any:
    """*payload*, the ``model_dump(by_alias=True)`` of *model*, in written order."""
    return walk_payload(model, payload, LAYOUT_WALK)


def _accepted_keys(name: str, info: Any) -> set[str]:
    """Every key a field can be written under."""
    keys = {name, dump_key(name, info)}
    if isinstance(info.alias, str):
        keys.add(info.alias)
    choices = info.validation_alias
    if isinstance(choices, str):
        keys.add(choices)
    elif isinstance(choices, AliasChoices):
        keys.update(c for c in choices.choices if isinstance(c, str))
    return keys


#: A rendered node and the keys in it that the author did not write.
_Unwritten = tuple[dict[str, Any], list[str]]


def _collect_unwritten(
    model: Any, payload: Any, raw: Any, out: list[_Unwritten]
) -> None:
    """Find the fields of *model* rendered in *payload* that *raw* did not write."""
    fields = getattr(type(model), "model_fields", None)
    if not isinstance(fields, dict) or not isinstance(payload, dict):
        return
    if not isinstance(raw, Mapping):
        return
    unwritten: list[str] = []
    for name, info in fields.items():
        key = dump_key(name, info)
        if key not in payload:
            continue
        written = next((k for k in _accepted_keys(name, info) if k in raw), None)
        if written is None:
            unwritten.append(key)
        else:
            _collect_value(getattr(model, name, None), payload[key], raw[written], out)
    # One candidate per field, so a field that must stay keeps no other with it.
    out.extend((payload, [key]) for key in unwritten)


def _collect_value(value: Any, node: Any, raw: Any, out: list[_Unwritten]) -> None:
    if getattr(type(value), "model_fields", None) is not None:
        _collect_unwritten(value, node, raw, out)
    elif (
        isinstance(node, list)
        and isinstance(value, list | tuple)
        and isinstance(raw, list)
        and len(value) == len(node) == len(raw)
    ):
        for item, element, written in zip(value, node, raw, strict=True):
            _collect_value(item, element, written, out)
    elif (
        isinstance(node, dict) and isinstance(value, dict) and isinstance(raw, Mapping)
    ):
        for map_key, element in node.items():
            if map_key in raw:
                _collect_value(value.get(map_key), element, raw[map_key], out)


def _drop(node: dict[str, Any], keys: list[str]) -> dict[str, Any]:
    return {key: node.pop(key) for key in keys}


def _restore(node: dict[str, Any], saved: dict[str, Any], order: list[str]) -> None:
    merged = {**node, **saved}
    node.clear()
    node.update((key, merged[key]) for key in order if key in merged)


def _keep_authored(manifest: GraphManifest, payload: dict[str, Any], raw: Any) -> None:
    """Drop from *payload* the fields the author did not write.

    Such a field was filled by a default or a validator (an inferred
    ``identity``), or moved there by one (an ``operator`` read into
    ``cmp_operator``). A drop is kept only when the written result -- laid out,
    then validated -- is the same manifest, so no content is lost: an identity
    inferred from property order stays written, since the layout sorts the
    properties it was inferred from.

    Drops are tried by halves: a run of candidates that can all go is checked
    once, so a few fields that must stay cost a few passes each, not one pass
    per field.
    """
    candidates: list[_Unwritten] = []
    _collect_unwritten(manifest, payload, raw, candidates)
    if not candidates:
        return
    reference = canonical_payload(manifest)
    orders = [list(node) for node, _ in candidates]

    def unchanged() -> bool:
        written = layout_payload(manifest, copy.deepcopy(payload))
        try:
            rebuilt = GraphManifest.model_validate(written)
        except Exception:  # a refusal means a dropped field carried content
            return False
        return canonical_payload(rebuilt) == reference

    def settle(run: range) -> None:
        saved = [_drop(*candidates[i]) for i in run]
        if unchanged():
            return
        for i, kept in zip(run, saved, strict=True):
            _restore(candidates[i][0], kept, orders[i])
        if len(run) > 1:
            middle = run.start + len(run) // 2
            settle(range(run.start, middle))
            settle(range(middle, run.stop))

    settle(range(len(candidates)))


def format_manifest(raw: Mapping[str, Any]) -> dict[str, Any]:
    """An authored manifest mapping in written order, with nothing added.

    Keeps the keys that were written, explicit defaults included, and adds
    nothing a default or a validator fills in. Aliases are written under their
    canonical names (``graph`` as ``core_schema``) and shorthands in their long
    form.
    """
    manifest = GraphManifest.from_config(copy.deepcopy(dict(raw)))
    payload = manifest.model_dump(
        mode="json", by_alias=True, exclude_unset=True, exclude_none=True
    )
    _keep_authored(manifest, payload, raw)
    return layout_payload(manifest, payload)


__all__ = [
    "IDENT_KEYS",
    "LAYOUT_WALK",
    "format_manifest",
    "layout_payload",
    "readable_sort_key",
]
