"""A reference fold in plain Python: upserts applied in write order, by identity.

The test oracle for the bulk fold: a later record's fields replace earlier
ones, except ``merge: union`` list properties, which take the union of every
record's members in first-seen order, nulls dropped. The folded entity sits
where its first record was. A record whose identity is incomplete is not an
upsert target and is kept as written.

An edge declared ``merge: replace`` holds one target per source, so its records
fold by source: a record to another target replaces the edge (or, when the
edge is ``exclusive``, is dropped and the first target stays), and a record to
the same target is an upsert of it.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Sequence
from typing import Any, Literal

from graflo.architecture.graph_types.merge import union_members

#: How a single-valued edge folds a record to another target: ``last`` replaces
#: the edge (``merge: replace``), ``first`` keeps it (``exclusive``).
SingleValued = Literal["last", "first"]


def merge_record(
    into: dict[str, Any],
    record: dict[str, Any],
    union: Collection[str],
    replace: Collection[str] = (),
) -> None:
    """Apply *record* to *into* as an upsert: replace, and union *union* fields.

    A union field in *replace* takes *record*'s members alone.
    """
    for field, value in record.items():
        if field in union:
            held = None if field in replace else into.get(field)
            into[field] = union_members(held, value)
        else:
            into[field] = value


def _key(doc: Any, fields: Sequence[str]) -> tuple[Any, ...] | None:
    """The values of *fields* in *doc*, or ``None`` when any is missing."""
    if not fields or not isinstance(doc, dict):
        return None
    values = tuple(doc.get(field) for field in fields)
    if any(value is None or value == "" for value in values):
        return None
    return tuple(str(value) for value in values)


def fold_vertices(
    records: Iterable[dict[str, Any]],
    identity: Sequence[str],
    union: Collection[str] = (),
    replaces: Sequence[Collection[str]] | None = None,
) -> list[dict[str, Any]]:
    """One document per entity of *records*, keyed by the *identity* fields.

    *replaces*, one per record, names the union fields a record replaces.
    """
    out: list[dict[str, Any]] = []
    position: dict[tuple[Any, ...], int] = {}
    for index, record in enumerate(records):
        replace = replaces[index] if replaces is not None else ()
        key = _key(record, identity)
        if key is None:
            out.append(record)
            continue
        at = position.get(key)
        if at is None:
            position[key] = len(out)
            out.append(_first(record, union))
        else:
            merge_record(out[at], record, union, replace)
    return out


def fold_edges(
    records: Iterable[list[Any]],
    source_identity: Sequence[str],
    target_identity: Sequence[str],
    key_properties: Sequence[str] = (),
    union: Collection[str] = (),
    single: SingleValued | None = None,
    replaces: Sequence[Collection[str]] | None = None,
) -> list[list[Any]]:
    """One ``[source, target, properties]`` record per edge of *records*.

    An edge is keyed by its endpoints' identities and the values of
    *key_properties* among its properties (the relation is the collection's own).
    With *single*, by its source alone: one edge per source, folded as the
    module says. *replaces*, one per record, names the union fields a record
    replaces.
    """
    out: list[list[Any]] = []
    position: dict[tuple[Any, ...], int] = {}
    for index, record in enumerate(records):
        replace = replaces[index] if replaces is not None else ()
        if not isinstance(record, list) or len(record) < 2:
            out.append(record)
            continue
        source, target = record[0], record[1]
        properties = (
            record[2] if len(record) > 2 and isinstance(record[2], dict) else {}
        )
        source_key = _key(source, source_identity)
        target_key = _key(target, target_identity)
        if source_key is None or target_key is None:
            out.append(record)
            continue
        if single is None:
            extra = tuple(str(properties.get(field)) for field in key_properties)
            key: tuple[Any, ...] = (source_key, target_key, extra)
        else:
            key = (source_key,)
        at = position.get(key)
        if at is None:
            position[key] = len(out)
            out.append([dict(source), dict(target), _first(properties, union)])
            continue
        folded = out[at]
        if single is not None and _key(folded[1], target_identity) != target_key:
            if single == "first":
                continue
            folded[0].update(source)
            out[at] = [folded[0], dict(target), _first(properties, union)]
            continue
        folded[0].update(source)
        folded[1].update(target)
        merge_record(folded[2], properties, union, replace)
    return out


def _first(record: dict[str, Any], union: Collection[str]) -> dict[str, Any]:
    """A copy of an entity's first record, its union fields already deduplicated."""
    out = dict(record)
    for field in union:
        if field in out:
            out[field] = union_members(None, out[field])
    return out
