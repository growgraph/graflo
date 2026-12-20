"""Blank-vertex identity: a key derived from the record the vertex was cast from.

A blank vertex has no key of its own. Its identity is a Skolem key, as RDF
gives a blank node a stable name: the digest of its type, its own field
values, its location in the record, and the keys of every keyed vertex the
same record casts (natural, hash, or assigned with the UUID the source gives).
Casting the same record again gives the same key, so a re-ingest adds no
duplicate and two versions of a graph agree on it. Two records with the same
keyed vertices and the same blank fields give one vertex; editing a field the
key covers gives a new one.

A blank document that carries a value in its identity property keeps it.
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Mapping, Sequence
from typing import Any

import rfc8785

from graflo.architecture.graph_types.location import LocationIndex
from graflo.architecture.graph_types.transform import VertexRep
from graflo.architecture.i_json import require_i_json
from graflo.architecture.schema.identity_digest import value_text
from graflo.architecture.schema.vertex import (
    SYNTHETIC_ID_FIELD,
    Property,
    Vertex,
    VertexConfig,
)

#: Names the derivation rule (GSTL §6.10). Every stored blank key depends on
#: it: change the rule only with a new name.
BLANK_RULE = "gstl/blank@1"


class BlankKeyError(ValueError):
    """A neighbour's untyped identity value has no JSON form to key a blank vertex."""


def blank_payload(
    vertex: Vertex,
    doc: Mapping[str, Any],
    *,
    path: Sequence[str | int | None] = (),
    neighbours: Sequence[Sequence[Any]] = (),
) -> dict[str, Any]:
    """The object a blank key of *vertex* digests for *doc* (GSTL §6.10).

    Args:
        path: The vertex's location in its record.
        neighbours: ``[vertex type, [identity values]]`` of every keyed vertex
            the record casts (:func:`record_neighbours`).

    Raises:
        CoercionError: a value does not fit its declared type.
    """
    properties: dict[str, Any] = {}
    for prop in vertex.blank_key_properties:
        text = value_text(doc.get(prop.name), prop)
        if text is not None:
            properties[prop.name] = text
    return {
        "rule": BLANK_RULE,
        "type": vertex.name,
        "properties": properties,
        "path": list(path),
        "neighbours": [list(n) for n in neighbours],
    }


def blank_key(
    vertex: Vertex,
    doc: Mapping[str, Any],
    *,
    path: Sequence[str | int | None] = (),
    neighbours: Sequence[Sequence[Any]] = (),
) -> str:
    """The key of blank vertex *vertex* cast as *doc*: lowercase hex SHA-256 of
    the RFC 8785 rendering of :func:`blank_payload`.

    Raises:
        CoercionError: a value does not fit its declared type.
    """
    payload = blank_payload(vertex, doc, path=path, neighbours=neighbours)
    return hashlib.sha256(rfc8785.dumps(payload)).hexdigest()


def _key_field(vertex: Vertex) -> str:
    return vertex.identity[0] if vertex.identity else SYNTHETIC_ID_FIELD


def identity_value_text(value: Any, prop: Property | None) -> Any:
    """A typed identity value as its text, an untyped one as its JSON value."""
    if prop is not None and prop.type is not None:
        return value_text(value, prop)
    if not isinstance(value, (str, int, float)):
        raise BlankKeyError(
            f"an untyped identity value of type {type(value).__name__} has no "
            "JSON form; declare the property's `type`"
        )
    require_i_json(value)
    return value


def has_no_value(value: Any) -> bool:
    """Whether an identity value is missing; a NaN (an empty cell of a table) is."""
    return (
        value is None
        or value == ""
        or (isinstance(value, float) and not math.isfinite(value))
    )


def record_neighbours(
    acc_vertex: Mapping[str, Mapping[LocationIndex, list[VertexRep]]],
    vertex_config: VertexConfig,
) -> list[list[Any]]:
    """``[type, [identity values]]`` of every keyed vertex in one record's cast.

    Each value is rendered by :func:`identity_value_text`; the entries are unique
    and sorted by their RFC 8785 bytes. Blank vertices, vertices found by a
    secondary identity, and vertices whose key is incomplete (an assigned one
    the cast has not minted yet, or one holding NaN) are left out.

    Raises:
        BlankKeyError: an untyped identity value is not JSON.
    """
    found: dict[bytes, list[Any]] = {}
    for name, by_location in acc_vertex.items():
        if vertex_config.is_blank(name):
            continue
        vertex = vertex_config._get_vertex_by_name(name)
        fields = vertex.identity
        if not fields:
            continue
        props = {p.name: p for p in vertex.properties}
        for reps in by_location.values():
            for rep in reps:
                if rep.find is not None:
                    continue
                values = [rep.vertex.get(f) for f in fields]
                if any(has_no_value(v) for v in values):
                    continue
                entry = [
                    name,
                    [
                        identity_value_text(v, props.get(f))
                        for f, v in zip(fields, values)
                    ],
                ]
                found.setdefault(rfc8785.dumps(entry), entry)
    return [found[key] for key in sorted(found)]


def ensure_blank_identities_in_acc_vertex(
    acc_vertex: Mapping[str, Mapping[LocationIndex, list[VertexRep]]],
    vertex_config: VertexConfig,
) -> None:
    """Give every blank vertex of one record's cast its key, before edges are built.

    Run after hash identities are set and before assigned UUIDs are minted, so
    the record's neighbours are the keys its source determines.
    """
    neighbours: list[list[Any]] | None = None
    for name, by_location in acc_vertex.items():
        if not by_location or not vertex_config.is_blank(name):
            continue
        vertex = vertex_config._get_vertex_by_name(name)
        field = _key_field(vertex)
        for location, reps in by_location.items():
            for rep in reps:
                if rep.find is not None or rep.vertex.get(field) not in (None, ""):
                    continue
                if neighbours is None:
                    neighbours = record_neighbours(acc_vertex, vertex_config)
                rep.vertex[field] = blank_key(
                    vertex, rep.vertex, path=location.path, neighbours=neighbours
                )
