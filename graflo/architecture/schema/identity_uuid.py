"""UUID identity helpers for assigned mode and UUID-typed natural keys."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any
from uuid import UUID, uuid4, uuid5

from graflo.architecture.graph_types.transform import VertexRep
from graflo.architecture.schema.vertex import (
    PropertyType,
    Vertex,
    VertexConfig,
    is_list_property_type,
    property_type_value,
)

UUID_PATTERN = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    re.IGNORECASE,
)

#: Namespace of keys minted for an entity a producer introduces without a key.
#: Never change it: every key ever minted under it depends on it.
MINT_NAMESPACE = UUID("6f1c3a52-6a51-4f8e-9e0e-2b8c1d7a4e10")


def mint_uuid(schema_ref: str, source_id: str, vertex_type: str, ref: str) -> str:
    """The key of a keyless entity introduced as *ref* in source *source_id*.

    Deterministic, so the same source cast against the same schema gives the
    same key; a different *ref* or *source_id* gives a new one.
    """
    name = f"{schema_ref}\x1f{source_id}\x1f{vertex_type}\x1f{ref}"
    return str(uuid5(MINT_NAMESPACE, name))


def _identity_value_is_empty(value: Any) -> bool:
    return value is None or value == ""


def validate_uuid_value(value: Any, *, context: str = "UUID") -> str:
    """Return a normalized UUID string; raise if *value* is non-empty but invalid."""
    if _identity_value_is_empty(value):
        raise ValueError(f"{context}: expected a UUID string, got empty value")
    text = str(value)
    if not UUID_PATTERN.match(text):
        raise ValueError(f"{context}: invalid UUID value {value!r}")
    return text


def ensure_assigned_uuid(doc: dict[str, Any], field: str, *, mint: bool = True) -> None:
    """Fill empty *field* with ``uuid4()``; validate non-empty values in place.

    Never overwrites a present valid UUID.

    Raises:
        ValueError: *field* is empty and *mint* is false, or holds no UUID.
    """
    current = doc.get(field)
    if _identity_value_is_empty(current):
        if not mint:
            raise ValueError(
                f"assigned identity property '{field}' is empty, and this run "
                "does not mint UUIDs: the source must give one"
            )
        doc[field] = str(uuid4())
        return
    doc[field] = validate_uuid_value(
        current, context=f"assigned identity property '{field}'"
    )


def ensure_assigned_uuids_in_acc_vertex(
    acc_vertex: Mapping[str, Any],
    vertex_config: VertexConfig,
    *,
    mint: bool = True,
) -> None:
    """Mint/validate assigned UUIDs on ``acc_vertex`` docs before edge assembly.

    ``acc_vertex`` maps vertex name -> location -> list of ``VertexRep`` (or
    objects with a ``.vertex`` dict attribute). With *mint* false, an empty
    UUID refuses the record instead of getting a random one.

    Raises:
        ValueError: An assigned UUID is invalid, or empty while *mint* is false.
    """
    for vname, by_loc in acc_vertex.items():
        if not by_loc or not vertex_config.is_assigned(vname):
            continue
        identity_properties = vertex_config.identity_properties(vname)
        preferred = identity_properties[0] if identity_properties else "id"
        for reps in by_loc.values():
            for rep in reps:
                if isinstance(rep, VertexRep) and rep.find is not None:
                    # Found by a secondary identity: it must not get a key of
                    # its own, which would make it a new vertex.
                    continue
                doc = rep.vertex if hasattr(rep, "vertex") else rep
                if isinstance(doc, dict):
                    try:
                        ensure_assigned_uuid(doc, preferred, mint=mint)
                    except ValueError as exc:
                        raise ValueError(f"vertex {vname!r}: {exc}") from exc


def ensure_assigned_uuids_on_docs(
    data: list[dict[str, Any]],
    *,
    preferred_field: str,
) -> None:
    """Idempotent assigned-UUID ensure for a flat doc list (writer safety net)."""
    for doc in data:
        ensure_assigned_uuid(doc, preferred_field)


def validate_uuid_typed_identity_properties(
    doc: dict[str, Any],
    vertex: Vertex,
) -> None:
    """Validate present values on UUID-typed identity properties; do not invent."""
    prop_by_name = {f.name: f for f in vertex.properties}
    for name in vertex.identity:
        field = prop_by_name.get(name)
        if field is None or is_list_property_type(field.type):
            continue
        if property_type_value(field.type) != PropertyType.UUID.value:
            continue
        current = doc.get(name)
        if _identity_value_is_empty(current):
            continue
        doc[name] = validate_uuid_value(
            current,
            context=f"vertex '{vertex.name}' identity property '{name}'",
        )
