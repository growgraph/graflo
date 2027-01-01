"""Identity hashing and property conversion for HydraDB.

HydraDB node ids are caller-supplied non-negative integers. GraFlo identities
are often strings, so each vertex type plus its identity is hashed to a stable
integer and the original identity is stored beside it.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
from collections.abc import Mapping, Sequence
from typing import Any

#: Properties written by this backend and stripped from documents GraFlo reads.
INTERNAL_PROPERTIES = frozenset(
    {"_graflo_key", "_graflo_orig_id", "_graflo_addr", "_graflo_rid"}
)

#: Label of the catalog nodes that record which user labels exist.
CATALOG_LABEL = "_GrafloLabel"

#: Relationship ids live in this inclusive range of non-negative integers.
_ID_MASK = (1 << 63) - 1

#: Most rows HydraDB accepts in one UNWIND batch.
BATCH_LIMIT = 1024


class HydraDBValueError(ValueError):
    """A property value HydraDB cannot store."""


def canonical_identity(
    vertex_type: str, identity: Mapping[str, Any], match_keys: Sequence[str]
) -> str:
    """Stable text of *vertex_type* plus the identity fields in *match_keys*."""
    payload = {
        "type": vertex_type,
        "identity": {key: identity.get(key) for key in match_keys},
    }
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)


def stable_id(text: str) -> int:
    """A non-negative 63-bit integer derived from *text*."""
    digest = hashlib.sha256(text.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") & _ID_MASK


def vertex_hydra_id(
    vertex_type: str, doc: Mapping[str, Any], match_keys: Sequence[str]
) -> int:
    """HydraDB node id for *doc* of *vertex_type*."""
    return stable_id(canonical_identity(vertex_type, doc, match_keys))


def relationship_hydra_id(
    relation: str,
    source_id: int,
    target_id: int,
    properties: Mapping[str, Any] | None,
    merge_properties: Sequence[str] = (),
) -> int:
    """HydraDB relationship id for one edge.

    Parallel edges stay distinct when *merge_properties* differ. Without them
    the id is a function of the endpoints and the relation, so a second write
    updates the same relationship.
    """
    payload: dict[str, Any] = {
        "relation": relation,
        "source": source_id,
        "target": target_id,
    }
    if merge_properties and properties:
        payload["merge"] = {key: properties.get(key) for key in merge_properties}
    text = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return stable_id(text)


def convert_value(value: Any, *, field: str) -> Any:
    """*value* as a HydraDB scalar, or a list of scalars.

    Dates and datetimes become ISO-8601 strings. Lists of scalars are kept
    because the 0.6.0 experimental engine stores them on a property SET, even
    though an UNWIND row field must itself be scalar. Nested objects are
    refused.

    Raises:
        HydraDBValueError: *value* is a nested object, a non-finite float, or
            another type HydraDB does not store.
    """
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise HydraDBValueError(
                f"property {field!r} is a non-finite float, which HydraDB does not store"
            )
        return value
    if isinstance(value, dt.datetime):
        return value.isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        converted = [convert_value(item, field=field) for item in value]
        if any(isinstance(item, (list, tuple, dict)) for item in converted):
            raise HydraDBValueError(
                f"property {field!r} is a nested list, which HydraDB does not store"
            )
        return converted
    raise HydraDBValueError(
        f"property {field!r} has type {type(value).__name__}, which HydraDB "
        "does not store; use an integer, float, boolean, string, or a list of those"
    )


def convert_properties(doc: Mapping[str, Any]) -> dict[str, Any]:
    """Every field of *doc* converted with :func:`convert_value`."""
    return {key: convert_value(value, field=key) for key, value in doc.items()}


def restore_document(props: Mapping[str, Any] | None) -> dict[str, Any]:
    """A stored node or relationship as GraFlo reads it.

    The HydraDB integer ``id`` is replaced with the original identity when one
    was stored, and internal properties are dropped.
    """
    if not props:
        return {}
    stored_key = "_graflo_key" in props
    doc = dict(props)
    orig = doc.pop("_graflo_orig_id", None)
    for key in INTERNAL_PROPERTIES:
        doc.pop(key, None)
    if orig is not None:
        doc["id"] = orig
    elif stored_key:
        # Vertex whose schema identity is not named id: hide the HydraDB id.
        doc.pop("id", None)
    return doc
