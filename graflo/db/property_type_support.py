"""Backend support checks for schema property types and indexes (native or raise — no soft conversion)."""

from __future__ import annotations

from collections.abc import Iterable

from graflo.architecture.graph_types import IndexType
from graflo.architecture.graph_types.index_config import Index
from graflo.architecture.schema.db_aware import edge_identity_index
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    Vertex,
    format_property_type_label,
    is_list_property_type,
)
from graflo.onto import DBType


class UnsupportedPropertyTypeError(ValueError):
    """Raised when a property type cannot be stored natively on the target backend."""

    def __init__(self, message: str) -> None:
        super().__init__(message)


# Logical types TigerGraph stores as STRING: it has no native UUID, and a DATE may be
# a year or a month, which its DATETIME cannot hold.
_STRING_STORED: frozenset[str] = frozenset(
    {PropertyType.UUID.value, PropertyType.DATE.value}
)

# Homogeneous LIST of scalars is storable as a property / column.
_LIST_NATIVE_DBS: frozenset[DBType] = frozenset(
    {
        DBType.TIGERGRAPH,
        DBType.NEO4J,
        DBType.MEMGRAPH,
        DBType.FALKORDB,
        DBType.GRAFEO,
        DBType.HYDRADB,
        DBType.ARANGO,
        DBType.POSTGRES,
        DBType.GRAPH_TABLES,
    }
)


def assert_property_type_supported(db_type: DBType, field: Property) -> None:
    """Raise if ``field`` cannot be stored natively on ``db_type``.

    Soft conversions (e.g. LIST → STRING/JSON) are intentionally not performed.
    """
    if not is_list_property_type(field.type):
        return
    if db_type in _LIST_NATIVE_DBS:
        return
    label = format_property_type_label(field)
    # ``db_flavor`` reaches this function as a bare string from validated config
    # models, so the enum's ``.value`` is not always there to read.
    flavor = getattr(db_type, "value", db_type)
    raise UnsupportedPropertyTypeError(
        f"Property '{field.name}' has type {label}, which cannot be stored as a "
        f"property on backend '{flavor}'. "
        "Use a backend that supports list properties, or declare an explicit "
        "STRING field if JSON encoding is intentional."
    )


def iter_schema_properties(schema: Schema) -> Iterable[Property]:
    """Yield all typed property fields from vertices and edges in ``schema``."""
    for vertex in schema.core_schema.vertex_config.vertices:
        yield from vertex.properties
    for edge in schema.core_schema.edge_config.values():
        if edge.properties:
            yield from edge.properties


def assert_schema_property_types_supported(db_type: DBType, schema: Schema) -> None:
    """Validate every schema field against backend type support."""
    for field in iter_schema_properties(schema):
        assert_property_type_supported(db_type, field)


def tigergraph_type_for_property(field: Property) -> str:
    """Return a TigerGraph attribute type string (e.g. ``LIST<STRING>``, ``INT``).

    Logical ``UUID`` is stored as ``STRING`` (TigerGraph has no native UUID type).
    """
    assert_property_type_supported(DBType.TIGERGRAPH, field)
    if field.type is None:
        return PropertyType.STRING.value
    if is_list_property_type(field.type):
        item = field.item_type
        item_val = item.value if isinstance(item, PropertyType) else str(item).upper()
        if item_val in _STRING_STORED:
            item_val = PropertyType.STRING.value
        return f"LIST<{item_val}>"
    if isinstance(field.type, PropertyType):
        if field.type.value in _STRING_STORED:
            return PropertyType.STRING.value
        return field.type.value
    type_upper = str(field.type).upper()
    if type_upper in _STRING_STORED:
        return PropertyType.STRING.value
    return type_upper


class UnsupportedIndexKindError(ValueError):
    """Raised when a declared index kind cannot be built on the target backend."""


#: Index kinds each backend's DDL builds, beyond a plain index. A plain index
#: (``persistent``, and its ArangoDB-era aliases ``hash`` and ``skiplist``) is
#: built everywhere an index is built; a graph-tables store builds none, and has no
#: queries for one to serve.
_INDEX_KINDS_BUILT: dict[DBType, frozenset[IndexType]] = {
    DBType.ARANGO: frozenset({IndexType.FULLTEXT}),
}

_PLAIN_INDEX_KINDS = frozenset(
    {IndexType.PERSISTENT, IndexType.HASH, IndexType.SKIPLIST}
)


def assert_index_kind_supported(db_type: DBType, index: Index, owner: str) -> None:
    """Raise if *db_type* cannot build *index* as declared on *owner*.

    A kind the target cannot build would otherwise become a plain index, so a
    full-text search declared in the schema would silently match nothing.
    """
    if db_type == DBType.GRAPH_TABLES or index.type in _PLAIN_INDEX_KINDS:
        return
    if index.type in _INDEX_KINDS_BUILT.get(db_type, frozenset()):
        return
    flavor = getattr(db_type, "value", db_type)
    raise UnsupportedIndexKindError(
        f"A {getattr(index.type, 'value', index.type)} index on {index.properties} of '{owner}' cannot be "
        f"built on backend '{flavor}'. Declare a plain index, or remove it."
    )


class UnsupportedIndexError(ValueError):
    """Raised when a declared index cannot be built as declared on the target backend."""


#: Index shapes each backend cannot build: an index over several fields, a
#: uniqueness constraint, or (``"edge"``) any edge index. A declared index that
#: needs one is refused; one GraFlo derives (identity, secondary identity, edge
#: identity) is skipped by the backend instead, since no lookup depends on it.
_INDEX_LIMITS: dict[DBType, frozenset[str]] = {
    # No index on relationship properties; uniqueness constraints are
    # database-wide, shared by every named graph, so none is built.
    DBType.GRAFEO: frozenset({"edge", "unique vertex"}),
    DBType.MEMGRAPH: frozenset({"composite edge", "unique edge"}),
    DBType.NEBULA: frozenset({"unique vertex", "unique edge"}),
    DBType.TIGERGRAPH: frozenset({"composite vertex", "unique vertex", "edge"}),
}


def index_limit(db_type: DBType, index: Index, *, on_edge: bool) -> str | None:
    """The index shape *db_type* cannot build that *index* needs, or ``None``."""
    limits = _INDEX_LIMITS.get(db_type, frozenset())
    if on_edge and "edge" in limits:
        return "edge"
    owner = "edge" if on_edge else "vertex"
    if len(index.properties) > 1 and f"composite {owner}" in limits:
        return f"composite {owner}"
    if index.unique and f"unique {owner}" in limits:
        return f"unique {owner}"
    return None


#: Attribute types a TigerGraph index can be on.
_TIGERGRAPH_INDEXABLE: frozenset[str] = frozenset(
    {
        PropertyType.STRING.value,
        PropertyType.INT.value,
        PropertyType.UINT.value,
        PropertyType.DATETIME.value,
    }
)


def index_type_limit(db_type: DBType, index: Index, vertex: Vertex) -> str | None:
    """The type of a property of *index* that *db_type* cannot index, or ``None``."""
    if db_type != DBType.TIGERGRAPH:
        return None
    for prop in vertex.properties:
        if prop.name in index.properties:
            stored = tigergraph_type_for_property(prop)
            if stored not in _TIGERGRAPH_INDEXABLE:
                return stored
    return None


def _assert_index_buildable(
    db_type: DBType, index: Index, owner: str, limit: str | None
) -> None:
    if limit is None:
        return
    flavor = getattr(db_type, "value", db_type)
    article = "An" if limit == "edge" else "A"
    raise UnsupportedIndexError(
        f"{article} {limit} index on {index.properties} of '{owner}' cannot be built on "
        f"backend '{flavor}'. Remove it from the database profile."
    )


def assert_schema_indexes_supported(db_type: DBType, schema: Schema) -> None:
    """Validate every declared vertex and edge index against backend support.

    An index over exactly the fields of an identity or a secondary identity is
    GraFlo's own, so only its kind is checked: the backend skips it if it
    cannot build it.
    """
    profile = schema.db_profile
    vertex_config = schema.core_schema.vertex_config
    for vertex in vertex_config.vertices:
        derived = {
            tuple(vertex_config.identity_properties(vertex.name)),
            *(tuple(entry.properties) for entry in vertex.secondary_identities),
        }
        for index in profile.vertex_secondary_indexes(vertex.name):
            assert_index_kind_supported(db_type, index, vertex.name)
            if tuple(index.properties) not in derived:
                limit = index_limit(db_type, index, on_edge=False) or index_type_limit(
                    db_type, index, vertex
                )
                _assert_index_buildable(db_type, index, vertex.name, limit)
    for edge in schema.core_schema.edge_config.values():
        derived = {
            tuple(index.properties)
            for key in edge.identities
            if (index := edge_identity_index(key, db_type)) is not None
        }
        for index in profile.edge_secondary_indexes(edge.edge_id):
            assert_index_kind_supported(db_type, index, str(edge.edge_id))
            if tuple(index.properties) not in derived:
                limit = index_limit(db_type, index, on_edge=True)
                _assert_index_buildable(db_type, index, str(edge.edge_id), limit)


def assert_schema_supported(db_type: DBType, schema: Schema) -> None:
    """Refuse a schema whose property types or indexes *db_type* cannot build."""
    assert_schema_property_types_supported(db_type, schema)
    assert_schema_indexes_supported(db_type, schema)
