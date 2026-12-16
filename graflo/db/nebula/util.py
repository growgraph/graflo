"""NebulaGraph utility functions.

Type mapping, filter rendering, value escaping, and schema-propagation helpers.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Sequence
from datetime import date, datetime
from datetime import time as dt_time
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from suthing import retry

from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    is_list_property_type,
)
from graflo.db.nebula.adapter import NebulaClientAdapter
from graflo.db.nebula.names import ngql_name
from graflo.db.property_type_support import (
    UnsupportedPropertyTypeError,
    assert_property_type_supported,
)
from graflo.filter.onto import BoundParams, FilterExpression
from graflo.onto import DBType, ExpressionFlavor

if TYPE_CHECKING:
    from graflo.architecture.schema import Schema

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# PropertyType -> NebulaGraph type string
# ---------------------------------------------------------------------------

FIELD_TYPE_TO_NEBULA: dict[PropertyType, str] = {
    PropertyType.INT: "int64",
    PropertyType.UINT: "int64",
    PropertyType.FLOAT: "float",
    PropertyType.DOUBLE: "double",
    PropertyType.BOOL: "bool",
    PropertyType.STRING: "string",
    PropertyType.DATETIME: "string",
    PropertyType.DATE: "string",
    PropertyType.UUID: "string",
}

DEFAULT_NEBULA_TYPE = "string"

#: NebulaGraph DDL type -> graflo ``PropertyType``, for reading a catalogue back.
#: Not the inverse of :data:`FIELD_TYPE_TO_NEBULA`: that map is lossy in the
#: outbound direction (``UINT``, ``DATETIME`` and ``UUID`` all land on a Nebula
#: type shared with something else), so a recovered ``string`` column is
#: reported as ``STRING`` and any narrower intent has to be re-declared by the
#: modeller rather than guessed at here.
NEBULA_TYPE_TO_PROPERTY_TYPE: dict[str, PropertyType] = {
    "int": PropertyType.INT,
    "int8": PropertyType.INT,
    "int16": PropertyType.INT,
    "int32": PropertyType.INT,
    "int64": PropertyType.INT,
    "float": PropertyType.FLOAT,
    "double": PropertyType.DOUBLE,
    "bool": PropertyType.BOOL,
    "string": PropertyType.STRING,
    "date": PropertyType.DATETIME,
    "time": PropertyType.DATETIME,
    "datetime": PropertyType.DATETIME,
    "timestamp": PropertyType.DATETIME,
}


def property_type_from_nebula(declared: str | None) -> PropertyType | None:
    """Map a ``DESCRIBE TAG`` / ``DESCRIBE EDGE`` type back to a ``PropertyType``.

    Returns ``None`` for a type this mapping does not cover, so the caller can
    leave the field untyped rather than assert a wrong one.
    """
    if not declared:
        return None
    # `fixed_string(32)` and friends carry a length the graflo model does not model.
    base = declared.strip().lower().split("(", 1)[0].strip()
    if base == "fixed_string":
        return PropertyType.STRING
    return NEBULA_TYPE_TO_PROPERTY_TYPE.get(base)


def nebula_type(ft: PropertyType | None) -> str:
    """Map a scalar graflo ``PropertyType`` to the corresponding NebulaGraph type name.

    ``LIST`` is not storable as a Nebula property — use :func:`nebula_type_for_property`.
    """
    if ft is None:
        return DEFAULT_NEBULA_TYPE
    if is_list_property_type(ft):
        raise UnsupportedPropertyTypeError(
            "LIST cannot be stored as a NebulaGraph vertex/edge property "
            "(composite types are query-only). No soft conversion to string/JSON."
        )
    return FIELD_TYPE_TO_NEBULA.get(ft, DEFAULT_NEBULA_TYPE)


def nebula_type_for_property(field: Property) -> str:
    """Map a ``Property`` to a NebulaGraph DDL type, raising for unsupported types."""
    assert_property_type_supported(DBType.NEBULA, field)
    return nebula_type(field.type)


def is_nebula_string_property(field: Property) -> bool:
    """Whether *field* becomes a variable-length ``string`` column.

    Index DDL must ask the same question the column DDL answered: Nebula
    rejects ``CREATE TAG INDEX`` on a string column given without a length.
    Testing ``field.type == PropertyType.STRING`` is not that question — an
    untyped field, a ``DATETIME`` and a ``UUID`` all land on ``string`` too,
    and an index over any of them is rejected as ``Invalid param!``.
    """
    return nebula_type(field.type) == DEFAULT_NEBULA_TYPE


# ---------------------------------------------------------------------------
# Value serialisation
# ---------------------------------------------------------------------------


def escape_nebula_string(value: str) -> str:
    """Escape a string value for safe embedding in nGQL / GQL literals."""
    return value.replace("\\", "\\\\").replace('"', '\\"')


def serialize_nebula_value(value: Any) -> str:
    """Serialise a Python value into an nGQL literal string."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, Decimal):
        return str(float(value))
    if isinstance(value, datetime):
        return f'"{value.isoformat()}"'
    if isinstance(value, date):
        return f'"{value.isoformat()}"'
    if isinstance(value, dt_time):
        return f'"{value.isoformat()}"'
    if isinstance(value, (list, dict)):
        return f'"{escape_nebula_string(json.dumps(value, default=str))}"'
    return f'"{escape_nebula_string(str(value))}"'


# ---------------------------------------------------------------------------
# VID helpers
# ---------------------------------------------------------------------------


#: Joins the tag and each identity value in a VID.
VID_SEPARATOR = "::"


def vertex_key(doc: dict[str, Any], match_keys: Sequence[str]) -> str:
    """A vertex's identity values joined with ``::``: its VID without the tag."""
    return VID_SEPARATOR.join(str(doc.get(k, "")) for k in match_keys)


def tag_vid(tag: str, key: str) -> str:
    """The VID of the vertex of *tag* whose :func:`vertex_key` is *key*.

    The tag leads the VID because a VID is space-wide: without it, vertices of
    two tags with the same identity values would be one vertex carrying both
    tags, and would share their edges.
    """
    return f"{tag}{VID_SEPARATOR}{key}"


def make_vid(tag: str, doc: dict[str, Any], match_keys: Sequence[str]) -> str:
    """The VID of *doc* as a vertex of *tag*, keyed on *match_keys*."""
    return tag_vid(tag, vertex_key(doc, match_keys))


def edge_rank(props: dict[str, Any], identity_properties: Sequence[str]) -> int | None:
    """The rank of an edge whose identity holds *identity_properties* besides its endpoints.

    NebulaGraph tells edges of one type between the same vertices apart by
    rank alone, so such an edge takes a signed 64-bit digest of those values,
    rendered as :func:`vertex_key` renders identities. ``None`` (rank 0) when
    there are none.
    """
    if not identity_properties:
        return None
    digest = hashlib.sha256(vertex_key(props, identity_properties).encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


#: Longest ``str()`` of a value of each type that bounds it: int64 and uint64
#: with sign, a float's repr, ``False``, a canonical UUID, an ISO datetime with
#: microseconds and offset (rounded up).
_VALUE_LENGTH: dict[PropertyType, int] = {
    PropertyType.INT: 20,
    PropertyType.UINT: 20,
    PropertyType.FLOAT: 24,
    PropertyType.DOUBLE: 24,
    PropertyType.BOOL: 5,
    PropertyType.UUID: 36,
    PropertyType.DATETIME: 40,
    PropertyType.DATE: 10,
}

#: Tag-name bytes assumed for a space created without a schema.
_TAG_ALLOWANCE = 64


def fitted_vid_length(schema: Schema | None, string_length: int) -> int:
    """Bytes a ``FIXED_STRING`` VID needs for every vertex of *schema*.

    A VID is ``tag::v1::v2…`` (:func:`make_vid`); a value whose type bounds its
    text takes that bound, any other *string_length*. Rounded up to 8 bytes.
    Without a schema: one string value under a tag of up to 64 bytes.
    """

    def value_length(ft: PropertyType | None) -> int:
        return string_length if ft is None else _VALUE_LENGTH.get(ft, string_length)

    sep = len(VID_SEPARATOR)
    lengths = [_TAG_ALLOWANCE + sep + string_length]
    if schema is not None and schema.core_schema.vertex_config.vertex_set:
        logical = schema.core_schema.vertex_config
        db_aware = schema.resolve_db_aware(DBType.NEBULA).vertex_config
        lengths = []
        for vertex in logical.vertex_set:
            types = {f.name: f.type for f in logical.properties(vertex)}
            fields = logical.identity_properties(vertex) or [""]
            tag = len(db_aware.vertex_dbname(vertex).encode())
            lengths.append(tag + sum(sep + value_length(types.get(f)) for f in fields))
    return -(-max(lengths) // 8) * 8


def key_of_vid(vid: str) -> str:
    """:func:`vertex_key` of a VID: what follows the tag. A tag name has no ``::``."""
    return vid.split(VID_SEPARATOR, 1)[1] if VID_SEPARATOR in vid else vid


# ---------------------------------------------------------------------------
# Filter rendering
# ---------------------------------------------------------------------------


def render_filters_ngql(
    filters: list | dict | FilterExpression | None,
    doc_name: str,
    params: BoundParams | None = None,
) -> str:
    """Render a ``FilterExpression`` as an nGQL ``WHERE`` clause (without the keyword).

    With *params*, values the driver binds are ``$name`` parameters of it.
    """
    if filters is None:
        return ""
    if not isinstance(filters, FilterExpression):
        ff = FilterExpression.from_dict(filters)
    else:
        ff = filters
    return str(ff(doc_name=doc_name, kind=ExpressionFlavor.NGQL, params=params))


def render_filters_cypher(
    filters: list | dict | FilterExpression | None,
    doc_name: str,
) -> str:
    """Render a ``FilterExpression`` as a Cypher ``WHERE`` clause (without the keyword)."""
    if filters is None:
        return ""
    if not isinstance(filters, FilterExpression):
        ff = FilterExpression.from_dict(filters)
    else:
        ff = filters
    return str(ff(doc_name=doc_name, kind=ExpressionFlavor.CYPHER))


# ---------------------------------------------------------------------------
# Schema propagation wait
# ---------------------------------------------------------------------------


def wait_for_schema_propagation(
    adapter: NebulaClientAdapter,
    check_statement: str,
    *,
    max_retries: int = 30,
    interval: float = 1.0,
) -> None:
    """Poll *check_statement* until it succeeds or retries are exhausted.

    NebulaGraph propagates schema changes asynchronously across the cluster.
    After ``CREATE SPACE`` / ``CREATE TAG`` / ``CREATE EDGE``, subsequent
    statements may fail until propagation completes (typically within two
    heartbeat cycles, ~20 s for default settings).
    """
    retry(
        lambda: adapter.execute(check_statement),
        attempts=max_retries,
        delay=lambda _attempt, _error: interval,
        on_retry=lambda attempt, _error, seconds: logger.debug(
            "Schema not yet propagated (attempt %d/%d), retrying in %.1fs …",
            attempt,
            max_retries,
            seconds,
        ),
    )


def wait_for_space_ready(
    adapter: NebulaClientAdapter,
    space_name: str,
    *,
    max_retries: int = 30,
    interval: float = 1.0,
) -> None:
    """Wait until ``USE `space_name``` succeeds."""
    wait_for_schema_propagation(
        adapter,
        f"USE {ngql_name(space_name)}",
        max_retries=max_retries,
        interval=interval,
    )
