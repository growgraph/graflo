"""Blank-vertex identity: a key derived from the record the vertex was cast from.

A blank vertex has no key of its own. Its identity is a Skolem key, as RDF
gives a blank node a stable name: the digest of its type, its own field
values, its location in the record, and the keys of every keyed vertex the
same record casts (natural, hash, or assigned with the UUID the source gives).
Casting the same record again gives the same key, so a re-ingest adds no
duplicate and two versions of a graph agree on it. Two records with the same
keyed vertices and the same blank fields give one vertex; editing a field the
key covers gives a new one.

A blank document that carries a value in its identity field keeps it.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from typing import Any

from graflo.architecture.graph_types.location import LocationIndex
from graflo.architecture.graph_types.transform import VertexRep
from graflo.architecture.schema.vertex import VertexConfig
from graflo.util.typed_values import IdentityKeyError, encode, typed_key

#: Names the derivation rule. Every stored blank key depends on it: change the
#: rule only with a new name.
BLANK_RULE = "graflo/blank@1"


def blank_key(
    vertex_name: str,
    doc: Mapping[str, Any],
    *,
    identity_field: str,
    path: Sequence[Any] = (),
    neighbours: Sequence[Sequence[str]] = (),
) -> str:
    """The key of blank vertex *vertex_name* cast as *doc*.

    Args:
        identity_field: The vertex's key field, left out of the digest.
        path: The vertex's location in its record.
        neighbours: ``[vertex type, typed key]`` of every keyed vertex the
            record casts, sorted.
    """
    payload = {
        "rule": BLANK_RULE,
        "type": vertex_name,
        "fields": {
            name: encode(value)
            for name, value in doc.items()
            if value is not None and name != identity_field
        },
        "path": list(path),
        "neighbours": [list(n) for n in neighbours],
    }
    text = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(text.encode()).hexdigest()


def record_neighbours(
    acc_vertex: Mapping[str, Mapping[LocationIndex, list[VertexRep]]],
    vertex_config: VertexConfig,
) -> list[list[str]]:
    """``[type, typed key]`` of every keyed vertex in one record's cast, sorted.

    Blank vertices, vertices found by a secondary identity, and vertices whose
    key is incomplete (an assigned one the cast has not minted yet) are left out.
    """
    found: set[tuple[str, str]] = set()
    for name, by_location in acc_vertex.items():
        if vertex_config.is_blank(name):
            continue
        fields = vertex_config.identity_fields(name)
        for reps in by_location.values():
            for rep in reps:
                if rep.find is not None:
                    continue
                values = [rep.vertex.get(f) for f in fields]
                if not values or any(v is None or v == "" for v in values):
                    continue
                try:
                    found.add((name, typed_key(values)))
                except IdentityKeyError:
                    continue
    return [list(pair) for pair in sorted(found)]


def ensure_blank_identities_in_acc_vertex(
    acc_vertex: Mapping[str, Mapping[LocationIndex, list[VertexRep]]],
    vertex_config: VertexConfig,
) -> None:
    """Give every blank vertex of one record's cast its key, before edges are built.

    Run after hash identities are set and before assigned UUIDs are minted, so
    the record's neighbours are the keys its source determines.
    """
    neighbours: list[list[str]] | None = None
    for name, by_location in acc_vertex.items():
        if not by_location or not vertex_config.is_blank(name):
            continue
        fields = vertex_config.identity_fields(name)
        field = fields[0] if fields else "id"
        for location, reps in by_location.items():
            for rep in reps:
                if rep.find is not None or rep.vertex.get(field) not in (None, ""):
                    continue
                if neighbours is None:
                    neighbours = record_neighbours(acc_vertex, vertex_config)
                rep.vertex[field] = blank_key(
                    name,
                    rep.vertex,
                    identity_field=field,
                    path=location.path,
                    neighbours=neighbours,
                )
