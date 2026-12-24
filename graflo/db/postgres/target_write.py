"""PostgreSQL graph target write operations (DDL/DML for vertices and edge tables)."""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from collections.abc import Callable, Collection, Iterator, Sequence
from functools import partial
from typing import TYPE_CHECKING, Any, Protocol

from graflo.architecture.graph_types import EdgeDirection
from graflo.architecture.query.timeout import timeout_kwargs
from graflo.architecture.schema import Schema
from graflo.architecture.schema.db_aware import (
    edge_identity_index,
    relationship_merge_properties,
)
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    Vertex,
    VertexConfig,
    is_list_property_type,
    property_type_value,
)
from graflo.db.aggregation import aggregation_result, check_aggregation
from graflo.db.conn import (
    DEFAULT_DELETE_CHUNK_SIZE,
    NamespaceNotFoundError,
    SchemaExistsError,
    consume_insert_edges_kwargs,
    deletable_docs,
    deletable_endpoints,
)
from graflo.db.property_type_support import assert_property_type_supported
from graflo.filter.onto import BoundParams, FilterExpression, parse_filter_expression
from graflo.onto import AggregationType, DBType, ExpressionFlavor
from graflo.util.extras import lazy_module

if TYPE_CHECKING:
    import psycopg2.extras as _psycopg2_extras
    from psycopg2 import sql
else:
    _psycopg2_extras = lazy_module("psycopg2.extras", "postgres")
    sql = lazy_module("psycopg2.sql", "postgres")


def _edge_rows(
    rows: list[dict[str, Any]],
    source_class: str,
    target_class: str,
    relation_name: str | None,
    match_keys_source: tuple[str, ...] | None,
    match_keys_target: tuple[str, ...] | None,
    schema: Any,
) -> list[list[dict[str, Any]]]:
    """Edge-table rows as ``[source, target, properties]``; *schema* resolves endpoints."""
    result: list[list[dict[str, Any]]] = []
    for row in rows:
        docs: list[dict[str, Any]] = []
        for side, keys, vertex in (
            ("source", match_keys_source, source_class),
            ("target", match_keys_target, target_class),
        ):
            fields = _endpoint_fields(keys, schema, vertex, side, row)
            columns = edge_endpoint_columns(side, fields)
            docs.append({f: row.get(c) for f, c in zip(fields, columns)})
        source_doc, target_doc = docs
        weight = {k: v for k, v in row.items() if not is_edge_bookkeeping_column(k)}
        if relation_name and "relation" not in weight:
            weight["relation"] = relation_name
        result.append([source_doc, target_doc, weight])
    return result


class _Psycopg2Conn(Protocol):
    def cursor(self, *args: Any, **kwargs: Any) -> Any: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...
    def get_transaction_status(self) -> int: ...
    def close(self) -> None: ...


logger = logging.getLogger(__name__)

_PG_TEXT = "TEXT"

#: The longest identifier PostgreSQL keeps, in bytes (``NAMEDATALEN - 1``);
#: a longer one is truncated without an error.
_PG_IDENTIFIER_BYTES = 63
_PG_DIGEST_LENGTH = 8


def _pg_clip(name: str, size: int = _PG_IDENTIFIER_BYTES) -> str:
    """The longest prefix of *name* within *size* UTF-8 bytes, whole characters only."""
    return name.encode("utf-8")[:size].decode("utf-8", "ignore")


def _pg_short_name(name: str, suffix: str = "") -> str:
    """``name + suffix`` as an identifier PostgreSQL keeps whole.

    A name within 63 bytes is returned unchanged. A longer one becomes a head of
    *name*, ``_`` plus 8 hex digits of the whole name's SHA-1, then *suffix*,
    within 63 bytes: truncation alone would let two names sharing a prefix
    become one, and ``CREATE ... IF NOT EXISTS`` would then skip the second.
    """
    whole = f"{name}{suffix}"
    if len(whole.encode("utf-8")) <= _PG_IDENTIFIER_BYTES:
        return whole
    digest = hashlib.sha1(whole.encode("utf-8")).hexdigest()[:_PG_DIGEST_LENGTH]
    budget = _PG_IDENTIFIER_BYTES - _PG_DIGEST_LENGTH - 1 - len(suffix.encode("utf-8"))
    head = _pg_clip(name, budget).rstrip("_")
    return f"{head}_{digest}{suffix}"


def _pg_index_name(name: str) -> str:
    """*name* as an index name PostgreSQL keeps whole (see :func:`_pg_short_name`)."""
    return _pg_short_name(name)


#: Integer lists are 64-bit: ids such as access zone ids exceed INTEGER.
_LIST_ITEM_TO_PG_ARRAY: dict[str, str] = {
    PropertyType.INT.value: "BIGINT[]",
    PropertyType.UINT.value: "BIGINT[]",
    PropertyType.FLOAT.value: "DOUBLE PRECISION[]",
    PropertyType.DOUBLE.value: "DOUBLE PRECISION[]",
    PropertyType.BOOL.value: "BOOLEAN[]",
    PropertyType.STRING.value: "TEXT[]",
    PropertyType.DATETIME.value: "TEXT[]",
    PropertyType.UUID.value: "TEXT[]",
    PropertyType.DATE.value: "TEXT[]",
}


def _pg_column_type_for_property(field: Property) -> str:
    """Map a Property to a PostgreSQL column type (arrays for LIST; TEXT otherwise)."""
    assert_property_type_supported(DBType.POSTGRES, field)
    if is_list_property_type(field.type):
        item_val = property_type_value(field.item_type)
        if item_val is None or item_val not in _LIST_ITEM_TO_PG_ARRAY:
            raise ValueError(
                f"Property '{field.name}': cannot emit PostgreSQL array type for "
                f"LIST item_type '{item_val}'"
            )
        return _LIST_ITEM_TO_PG_ARRAY[item_val]
    return _PG_TEXT


#: PostgreSQL type (``information_schema`` name or ``udt_name``) -> ``PropertyType``.
#: Not the inverse of :func:`_pg_column_type_for_property`, which writes every
#: scalar as ``TEXT``: reading back a graflo-written table therefore reports
#: ``STRING`` throughout, which is accurate. The wider mapping matters for a
#: graph-shaped database graflo did not create.
_PG_TYPE_TO_PROPERTY_TYPE: dict[str, PropertyType] = {
    "text": PropertyType.STRING,
    "varchar": PropertyType.STRING,
    "character varying": PropertyType.STRING,
    "bpchar": PropertyType.STRING,
    "character": PropertyType.STRING,
    "int2": PropertyType.INT,
    "int4": PropertyType.INT,
    "int8": PropertyType.INT,
    "smallint": PropertyType.INT,
    "integer": PropertyType.INT,
    "bigint": PropertyType.INT,
    "float4": PropertyType.FLOAT,
    "real": PropertyType.FLOAT,
    "float8": PropertyType.DOUBLE,
    "double precision": PropertyType.DOUBLE,
    "numeric": PropertyType.DOUBLE,
    "bool": PropertyType.BOOL,
    "boolean": PropertyType.BOOL,
    "date": PropertyType.DATETIME,
    "timestamp": PropertyType.DATETIME,
    "timestamptz": PropertyType.DATETIME,
    "timestamp without time zone": PropertyType.DATETIME,
    "timestamp with time zone": PropertyType.DATETIME,
    "uuid": PropertyType.UUID,
}

#: Columns graflo writes onto an edge table for its own bookkeeping. They are
#: the structure, not properties of the relation, so they must not surface as
#: `Property` objects on a recovered edge. A composite endpoint adds the
#: ``source__<field>`` / ``target__<field>`` columns of :func:`edge_endpoint_columns`.
EDGE_ENDPOINT_COLUMNS = frozenset({"source_id", "target_id"})


def edge_endpoint_columns(side: str, fields: Sequence[str]) -> list[str]:
    """Columns of an edge table holding the identity of its *side* endpoint.

    A one-field identity is stored in ``{side}_id``. A composite identity gets
    one ``{side}__{field}`` column per field, in identity order, so endpoints
    sharing a first field value stay apart.
    """
    fields = list(fields) or ["id"]
    if len(fields) == 1:
        return [f"{side}_id"]
    return [f"{side}__{field}" for field in fields]


def is_edge_bookkeeping_column(column: str) -> bool:
    """Whether *column* of an edge table is its row id or an endpoint column."""
    return (
        column == "id"
        or column in EDGE_ENDPOINT_COLUMNS
        or column.startswith(("source__", "target__"))
    )


def property_type_from_postgres(declared: str | None) -> PropertyType | None:
    """Map a PostgreSQL column type back to a ``PropertyType``, or ``None``."""
    if not declared:
        return None
    base = declared.strip().lower().split("(", 1)[0].strip()
    if base.endswith("[]"):
        return PropertyType.LIST
    return _PG_TYPE_TO_PROPERTY_TYPE.get(base)


def _pg_schema_name(config) -> str:
    return config.schema_name or "public"


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def vertex_table_name(vertex_name: str) -> str:
    return vertex_name


#: SQL aggregate per graflo ``AggregationType``; ``{}`` is the quoted column.
_PG_AGGREGATIONS: dict[AggregationType, str] = {
    AggregationType.COUNT: "COUNT(*)",
    AggregationType.MAX: "MAX({})",
    AggregationType.MIN: "MIN({})",
    AggregationType.AVERAGE: "AVG({})",
    AggregationType.SORTED_UNIQUE: "ARRAY_AGG(DISTINCT {})",
}


#: Suffix every graflo edge table carries. Vertex tables never end in it because
#: :func:`vertex_table_name` is the identity function on the vertex type name.
EDGE_TABLE_SUFFIX = "_edges"

#: Prefix of the table comment naming an edge table's ``(source, target,
#: relation)``; a shortened table name cannot be parsed back into it.
EDGE_TABLE_COMMENT_PREFIX = "graflo:edge "


#: The column of an edge table that holds the relation of an edge whose
#: relation is read from the data: one table, ``{source}_{target}_relates_edges``,
#: keeps every such relation, as one ArangoDB collection does.
RELATION_COLUMN = "relation"


def _text_literal(value: str | None) -> str:
    """*value* as a SQL literal (``standard_conforming_strings``, on by default)."""
    return "NULL" if value is None else "'" + value.replace("'", "''") + "'"


def relation_clause(relation: str | None) -> str:
    """`` AND relation IS NOT DISTINCT FROM <relation>``, safe inside a ``VALUES %s`` query."""
    literal = _text_literal(relation).replace("%", "%%")
    return f" AND {_quote_ident(RELATION_COLUMN)} IS NOT DISTINCT FROM {literal}"


def relation_where(collection_name: str | None, relation_name: str | None) -> str:
    """`` WHERE relation = <relation>`` for a named relation of an edge read from the data.

    Such an edge's relations share its table (*collection_name*); with no
    relation named, every relation is read, as on the other backends.
    """
    if collection_name is None or relation_name is None:
        return ""
    return f" WHERE {_quote_ident(RELATION_COLUMN)} = {_text_literal(relation_name)}"


def edge_table_name(source: str, target: str, relation: str | None) -> str:
    """``{source}_{target}_{relation}_edges``, digest-shortened past 63 bytes."""
    rel = relation or "relates"
    return _pg_short_name(f"{source}_{target}_{rel}", EDGE_TABLE_SUFFIX)


def edge_table_comment(source: str, target: str, relation: str | None) -> str:
    """The comment an edge table carries: its triple, readable without the schema."""
    triple = {"source": source, "target": target, "relation": relation or "relates"}
    return EDGE_TABLE_COMMENT_PREFIX + json.dumps(triple, sort_keys=True)


def resolve_edge_table(
    table: str, comment: str | None, vertex_names: Collection[str]
) -> tuple[str, str, str] | None:
    """``(source, target, relation)`` of an edge table, from its comment or name.

    The comment written by :func:`edge_table_comment` wins; a table without one
    is parsed by :func:`split_edge_table_name`.
    """
    if comment and comment.startswith(EDGE_TABLE_COMMENT_PREFIX):
        try:
            triple = json.loads(comment[len(EDGE_TABLE_COMMENT_PREFIX) :])
            return triple["source"], triple["target"], triple["relation"]
        except (ValueError, KeyError, TypeError):
            logger.warning("Unreadable edge comment on table %s: %r", table, comment)
    return split_edge_table_name(table, vertex_names)


def edge_table_comment_ddl(
    schema: str, table: str, comment: str
) -> tuple[str, tuple[str]]:
    """``COMMENT ON TABLE`` for an edge table, with the comment as a parameter."""
    return (
        f"COMMENT ON TABLE {_quote_ident(schema)}.{_quote_ident(table)} IS %s",
        (comment,),
    )


def split_edge_table_name(
    table: str, vertex_names: Collection[str]
) -> tuple[str, str, str] | None:
    """Recover ``(source, target, relation)`` from an edge table name.

    ``{source}_{target}_{relation}_edges`` is ambiguous on its own -- every
    component may itself contain underscores. Resolving it needs the universe of
    vertex type names to anchor the first two components; ``relation`` is then
    whatever remains. Returns ``None`` when no split against ``vertex_names``
    works, which callers must treat as "not a table I own" rather than guessing.
    """
    if not table.endswith(EDGE_TABLE_SUFFIX):
        return None
    stem = table[: -len(EDGE_TABLE_SUFFIX)]
    # Longest candidate first so `person_group` wins over `person` when both are
    # vertex types and the table is `person_group_person_knows_edges`.
    ordered = sorted(set(vertex_names), key=len, reverse=True)
    for source in ordered:
        if not stem.startswith(f"{source}_"):
            continue
        rest = stem[len(source) + 1 :]
        for target in ordered:
            if rest.startswith(f"{target}_"):
                return source, target, rest[len(target) + 1 :]
    return None


def delete_rows_query(
    schema: str, table: str, columns: list[str], where: str = ""
) -> str:
    """Remove the rows of *table* whose *columns* match a row of ``VALUES %s``, and *where*."""
    cols = ", ".join(_quote_ident(c) for c in columns)
    return (
        f"DELETE FROM {_quote_ident(schema)}.{_quote_ident(table)} "
        f"WHERE ({cols}) IN (VALUES %s){where}"
    )


def select_edge_targets_query(
    schema: str,
    table: str,
    source_columns: list[str],
    target_columns: list[str],
    where: str = "",
) -> str:
    """The source and target columns of the rows of *table* whose source matches ``VALUES %s``, and *where*."""
    sources = ", ".join(_quote_ident(c) for c in source_columns)
    selected = ", ".join(_quote_ident(c) for c in [*source_columns, *target_columns])
    return (
        f"SELECT {selected} FROM {_quote_ident(schema)}.{_quote_ident(table)} "
        f"WHERE ({sources}) IN (VALUES %s){where}"
    )


def delete_referencing_rows_query(
    schema: str,
    table: str,
    columns: list[str],
    vertex_table: str,
    match_keys: list[str],
) -> str:
    """Remove the rows of *table* whose endpoint *columns* hold a vertex matched in ``VALUES %s``.

    *columns* hold the vertex's *match_keys*, in order. Edge tables hold
    endpoint values as text, so the comparison is on text.
    """
    held = ", ".join(f"{_quote_ident(c)}::text" for c in columns)
    if len(columns) > 1:
        held = f"({held})"
    referenced = ", ".join(f"v.{_quote_ident(k)}::text" for k in match_keys)
    cols = ", ".join(f"v.{_quote_ident(k)}" for k in match_keys)
    return (
        f"DELETE FROM {_quote_ident(schema)}.{_quote_ident(table)} "
        f"WHERE {held} IN ("
        f"SELECT {referenced} "
        f"FROM {_quote_ident(schema)}.{_quote_ident(vertex_table)} v "
        f"WHERE ({cols}) IN (VALUES %s))"
    )


def edge_foreign_keys(
    schema: str,
    *,
    source_table: str,
    source_fields: Sequence[str],
    target_table: str,
    target_fields: Sequence[str],
) -> list[str]:
    """The ``FOREIGN KEY`` clauses of an edge table: source, then target."""

    def foreign_key(side: str, vertex: str, fields: Sequence[str]) -> str:
        columns = edge_endpoint_columns(side, fields)
        return (
            f"FOREIGN KEY ({', '.join(_quote_ident(c) for c in columns)}) "
            f"REFERENCES {_quote_ident(schema)}.{_quote_ident(vertex)} "
            f"({', '.join(_quote_ident(f) for f in list(fields) or ['id'])})"
        )

    return [
        foreign_key("source", source_table, source_fields),
        foreign_key("target", target_table, target_fields),
    ]


def vertex_table_columns(vertex: Vertex) -> dict[str, str]:
    """Column name -> PostgreSQL type of *vertex*'s table."""
    columns = {f.name: _pg_column_type_for_property(f) for f in vertex.properties}
    for ident in vertex.identity:
        columns.setdefault(ident, _PG_TEXT)
    if not columns:
        columns["id"] = _PG_TEXT
    return columns


def vertex_table_ddl(schema: str, vertex: Vertex) -> tuple[str, str]:
    """``CREATE TABLE`` for a vertex table, and the same without its primary key."""
    qualified = f"{_quote_ident(schema)}.{_quote_ident(vertex_table_name(vertex.name))}"
    defs = ", ".join(
        f"{_quote_ident(name)} {kind}"
        for name, kind in vertex_table_columns(vertex).items()
    )
    pk = ", ".join(_quote_ident(i) for i in vertex.identity or ["id"])
    return (
        f"CREATE TABLE IF NOT EXISTS {qualified} ({defs}, PRIMARY KEY ({pk}))",
        f"CREATE TABLE IF NOT EXISTS {qualified} ({defs})",
    )


def add_columns_ddl(schema: str, table: str, columns: Sequence[tuple[str, str]]) -> str:
    """``ALTER TABLE`` adding each ``(column, type)`` *table* lacks."""
    added = ", ".join(
        f"ADD COLUMN IF NOT EXISTS {_quote_ident(name)} {kind}"
        for name, kind in columns
    )
    return f"ALTER TABLE {_quote_ident(schema)}.{_quote_ident(table)} {added}"


def vertex_key_ddl(schema: str, vertex: Vertex) -> str:
    """``ALTER TABLE ... ADD PRIMARY KEY``: the key :func:`vertex_table_ddl` defers."""
    qualified = f"{_quote_ident(schema)}.{_quote_ident(vertex_table_name(vertex.name))}"
    pk = ", ".join(_quote_ident(i) for i in vertex.identity or ["id"])
    return f"ALTER TABLE {qualified} ADD PRIMARY KEY ({pk})"


def edge_table_ddl(
    schema: str,
    table: str,
    *,
    source_table: str,
    source_fields: Sequence[str],
    target_table: str,
    target_fields: Sequence[str],
    properties: Sequence[tuple[str, str]],
) -> tuple[str, str]:
    """``CREATE TABLE`` for an edge table, and the same without foreign keys.

    *properties* are ``(column, type)`` pairs. The table's unique key is
    built by :func:`edge_key_ddl`.
    """
    qualified = f"{_quote_ident(schema)}.{_quote_ident(table)}"
    column_defs = [
        f"{_quote_ident('id')} BIGSERIAL PRIMARY KEY",
        *(
            f"{_quote_ident(c)} {_PG_TEXT} NOT NULL"
            for c in edge_endpoint_columns("source", source_fields)
        ),
        *(
            f"{_quote_ident(c)} {_PG_TEXT} NOT NULL"
            for c in edge_endpoint_columns("target", target_fields)
        ),
        *(f"{_quote_ident(name)} {kind}" for name, kind in properties),
    ]
    keys = edge_foreign_keys(
        schema,
        source_table=source_table,
        source_fields=source_fields,
        target_table=target_table,
        target_fields=target_fields,
    )
    create = (
        f"CREATE TABLE IF NOT EXISTS {qualified} ({', '.join([*column_defs, *keys])})"
    )
    create_without_keys = (
        f"CREATE TABLE IF NOT EXISTS {qualified} ({', '.join(column_defs)})"
    )
    return create, create_without_keys


def edge_key_ddl(schema: str, table: str, columns: Sequence[str]) -> tuple[str, str]:
    """``DROP`` of an edge table's stale unique index, and ``CREATE`` of its key.

    *columns* are the endpoint columns and the edge's merge properties -- the
    ``ON CONFLICT`` target of an edge write. ``NULLS NOT DISTINCT``
    (PostgreSQL 15 or later) makes a NULL merge property conflict like any
    other value.
    """
    drop = (
        f"DROP INDEX IF EXISTS {_quote_ident(schema)}."
        f"{_quote_ident(_edge_unique_index_name(table))}"
    )
    create = (
        f"CREATE UNIQUE INDEX IF NOT EXISTS "
        f"{_quote_ident(_edge_key_index_name(table))} ON "
        f"{_quote_ident(schema)}.{_quote_ident(table)} "
        f"({', '.join(_quote_ident(c) for c in columns)}) NULLS NOT DISTINCT"
    )
    return drop, create


def _edge_unique_index_name(table: str) -> str:
    """Name of a stale unique index over every edge property, dropped on table definition.

    It was created under its whole name, which PostgreSQL stored as its first
    63 bytes, so it is dropped by those -- not by a digest-shortened name no
    database holds.
    """
    return _pg_clip(f"{table}_edge_uniq")


def _edge_key_index_name(table: str) -> str:
    return _pg_index_name(f"{table}_edge_key")


def _create_edge_key(
    cursor: Any, schema: str, table: str, columns: Sequence[str]
) -> None:
    """Drop *table*'s stale unique index and create its key over *columns*.

    Raises:
        RuntimeError: The key cannot be built, as over duplicate edge rows.
    """
    drop, create = edge_key_ddl(schema, table, columns)
    cursor.execute(drop)
    try:
        cursor.execute(create)
    except Exception as exc:
        raise RuntimeError(
            f"Cannot create the unique key of edge table {schema}.{table}: "
            f"{exc}. If the table holds duplicate edge rows (same endpoints and "
            "identity properties), remove them and try again. Edges told apart "
            "only by a property are parallel edges: declare "
            "`identities: [[source, target, <property>]]` on the edge to keep "
            "them. The key also needs PostgreSQL 15 or later."
        ) from exc


def _define_declared_edge_indexes(
    conn: Any, pg_schema: str, table: str, edge: Edge, schema: Schema
) -> None:
    """Create *edge*'s declared indexes on *table*, less those its identities compile to."""
    derived = {
        tuple(index.properties)
        for key in edge.identities
        if (index := edge_identity_index(key, DBType.POSTGRES)) is not None
    }
    columns = {field.name for field in edge.properties}
    for index in schema.db_profile.edge_secondary_indexes(edge.edge_id):
        fields = [str(f) for f in index.properties]
        if not fields or tuple(fields) in derived:
            continue
        missing = [f for f in fields if f not in columns]
        if missing:
            raise ValueError(
                f"Edge index on {fields} of {edge.edge_id} names {missing}, "
                "which are not properties of the edge; PostgreSQL indexes "
                "edge property columns only."
            )
        index_name = _pg_index_name(f"ix_{table}_{'_'.join(fields)}")
        q = (
            f"CREATE {'UNIQUE ' if index.unique else ''}INDEX IF NOT EXISTS "
            f"{_quote_ident(index_name)} ON "
            f"{_quote_ident(pg_schema)}.{_quote_ident(table)} "
            f"({', '.join(_quote_ident(f) for f in fields)})"
        )
        try:
            with conn.cursor() as cursor:
                cursor.execute(q)
            conn.commit()
        except Exception as error:
            conn.rollback()
            logger.warning(
                "Failed to create index %s on %s.%s: %s",
                index_name,
                pg_schema,
                table,
                error,
            )


_KEY_COLUMNS_SQL = (
    "SELECT array_agg(a.attname::text ORDER BY k.n) FROM pg_index i "
    "CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, n) "
    "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum "
    "WHERE i.indexrelid = to_regclass(%s)"
)


def _ensure_edge_key(
    cursor: Any, schema: str, table: str, columns: Sequence[str]
) -> None:
    """Give *table* its key over *columns* unless the catalogue shows it in place.

    A table defined by an older release lacks the key an edge write conflicts
    on, or has one over other columns, which is rebuilt. The table is locked first, against writers on other connections: two
    ``CREATE INDEX`` of one name would race, and each holding its ``SHARE``
    lock into its insert would deadlock the other.

    Raises:
        RuntimeError: The key cannot be built, as over duplicate edge rows.
    """
    qualified = f"{_quote_ident(schema)}.{_quote_ident(table)}"
    key_name = f"{_quote_ident(schema)}.{_quote_ident(_edge_key_index_name(table))}"
    cursor.execute(
        f"SELECT to_regclass(%s), to_regclass(%s), ({_KEY_COLUMNS_SQL})",
        (
            key_name,
            f"{_quote_ident(schema)}.{_quote_ident(_edge_unique_index_name(table))}",
            key_name,
        ),
    )
    key, stale, stored = cursor.fetchone()
    current = list(stored or []) == list(columns)
    if key is not None and stale is None and current:
        return
    cursor.execute(f"LOCK TABLE {qualified} IN SHARE ROW EXCLUSIVE MODE")
    if key is not None and not current:
        # A key over other columns, as an older release keyed every property.
        cursor.execute(f"DROP INDEX IF EXISTS {key_name}")
    _create_edge_key(cursor, schema, table, columns)


def _ensure_edge_comment(cursor: Any, schema: str, table: str, comment: str) -> None:
    """Comment *table* with *comment* unless it already carries it.

    Written under a savepoint: commenting needs ownership, and a table another
    role owns stays defined, with a warning, instead of aborting the transaction.
    """
    qualified = f"{_quote_ident(schema)}.{_quote_ident(table)}"
    cursor.execute("SELECT obj_description(to_regclass(%s), 'pg_class')", (qualified,))
    row = cursor.fetchone()
    if row is not None and row[0] == comment:
        return
    cursor.execute("SAVEPOINT graflo_edge_comment")
    try:
        cursor.execute(*edge_table_comment_ddl(schema, table, comment))
    except Exception as exc:
        cursor.execute("ROLLBACK TO SAVEPOINT graflo_edge_comment")
        logger.warning(
            "Could not comment edge table %s (%s); introspection then reads its "
            "triple from the name, which fails for a shortened name.",
            table,
            exc,
        )
        return
    cursor.execute("RELEASE SAVEPOINT graflo_edge_comment")


def _edge_key_columns(schema: Schema | None, edge: Edge) -> list[str]:
    """Property columns that, with the endpoints, key a row of *edge*'s table.

    The properties the edge's identity names, so the index matches the
    ``ON CONFLICT`` target ``DBWriter`` writes with; none without a schema.
    """
    if schema is None:
        return [RELATION_COLUMN] if edge.relation is None else []
    return relationship_merge_properties(edge, DBType.POSTGRES)


def edge_table_properties(edge: Edge) -> list[tuple[str, str]]:
    """``(column, type)`` of *edge*'s properties; the relation column for a relation read from the data."""
    columns = [
        (field.name, _pg_column_type_for_property(field)) for field in edge.properties
    ]
    if edge.relation is None and all(name != RELATION_COLUMN for name, _ in columns):
        columns.append((RELATION_COLUMN, _PG_TEXT))
    return columns


def edge_table_key(schema: Schema | None, edge: Edge) -> list[str]:
    """Columns of *edge*'s unique key: its endpoint columns, then merge properties."""
    return [
        *edge_endpoint_columns("source", _identity_properties(schema, edge.source)),
        *edge_endpoint_columns("target", _identity_properties(schema, edge.target)),
        *_edge_key_columns(schema, edge),
    ]


def _key_text(value: Any) -> str | None:
    """*value* as a key compares in a TEXT column, so ``1`` and ``"1"`` are one key.

    A boolean is cast to TEXT as ``true`` / ``false``, so ``True`` and ``"true"`` are one too.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def composite_address(identity: dict[str, Any]) -> str:
    """The address of a vertex with a composite identity: a JSON object of its key texts.

    An edge row reports a composite endpoint the same way, so a traversal
    compares the two as strings.
    """
    return json.dumps({f: _key_text(v) for f, v in identity.items()}, sort_keys=True)


def _composite_identity(address: str) -> dict[str, str]:
    """The identity a :func:`composite_address` names.

    Raises:
        ValueError: *address* is not one.
    """
    try:
        identity = json.loads(address)
    except json.JSONDecodeError:
        identity = None
    if not isinstance(identity, dict) or not identity:
        raise ValueError(
            f"{address!r} does not address a vertex with a composite identity"
        )
    return {str(f): str(v) for f, v in identity.items()}


def _endpoint_match(
    side: str, param: str, address: str, columns: frozenset[str]
) -> tuple[str, dict[str, Any]]:
    """The condition matching *side* of an edge row to *address*, and its parameters.

    A one-field endpoint is the ``{side}_id`` column, bound as *param*; a
    composite one is matched on every ``{side}__<field>`` column.
    """
    if f"{side}_id" in columns:
        return f"{_quote_ident(f'{side}_id')} = %({param})s", {param: address}
    identity = _composite_identity(address)
    missing = [f for f in identity if f"{side}__{f}" not in columns]
    if missing:
        raise ValueError(
            f"the {side} endpoint of this edge table has no identity property "
            f"{', '.join(map(repr, missing))}"
        )
    names = {f: f"{side}_{param}_{i}" for i, f in enumerate(identity)}
    clause = " AND ".join(
        f"{_quote_ident(f'{side}__{f}')} = %({name})s" for f, name in names.items()
    )
    return clause, {name: identity[f] for f, name in names.items()}


def _with_endpoint_addresses(row: dict[str, Any]) -> dict[str, Any]:
    """*row* with each composite endpoint folded into ``{side}_id``, its address."""
    out = dict(row)
    for side in ("source", "target"):
        prefix = f"{side}__"
        identity = {
            column[len(prefix) :]: out.pop(column)
            for column in list(out)
            if column.startswith(prefix)
        }
        if identity:
            out[f"{side}_id"] = composite_address(identity)
    return out


def _fuse_on_key(
    rows: list[dict[str, Any]], key: Sequence[str], table: str
) -> list[dict[str, Any]]:
    """Merge rows sharing a *key*, later values winning, in order of first occurrence.

    One ``INSERT ... ON CONFLICT DO UPDATE`` cannot touch a row twice, and a
    later row must win over an earlier one as on every other backend. A row
    lacking a key field is dropped with a warning: key columns are NOT NULL, so
    it would fail the whole batch.
    """
    fused: list[dict[str, Any]] = []
    position: dict[tuple[str | None, ...], int] = {}
    dropped = 0
    for row in rows:
        ident = tuple(_key_text(row.get(k)) for k in key)
        if None in ident:
            dropped += 1
            continue
        at = position.get(ident)
        if at is None:
            position[ident] = len(fused)
            fused.append(row)
        else:
            fused[at] = {**fused[at], **row}
    if dropped:
        logger.warning(
            "Skipped %s row(s) of '%s' with an incomplete key %s; key columns "
            "cannot be NULL.",
            dropped,
            table,
            list(key),
        )
    return fused


def _insert_on_conflict(
    schema: str,
    table: str,
    columns: Sequence[str],
    conflict: Sequence[str],
    update: Sequence[str],
) -> sql.Composed:
    """``INSERT ... VALUES %s ON CONFLICT`` setting *update* columns, or doing nothing."""
    head = sql.SQL("INSERT INTO {}.{} ({}) VALUES %s ON CONFLICT ({}) ").format(
        sql.Identifier(schema),
        sql.Identifier(table),
        sql.SQL(", ").join(sql.Identifier(c) for c in columns),
        sql.SQL(", ").join(sql.Identifier(c) for c in conflict),
    )
    if not update:
        return head + sql.SQL("DO NOTHING")
    return head + sql.SQL("DO UPDATE SET {}").format(
        sql.SQL(", ").join(
            sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(c), sql.Identifier(c))
            for c in update
        )
    )


def _identity_properties(schema: Schema | None, vertex_name: str) -> list[str]:
    """Identity properties of *vertex_name* in *schema*; ``["id"]`` when unknown."""
    if schema is not None:
        fields = schema.core_schema.vertex_config.identity_properties(vertex_name)
        if fields:
            return list(fields)
    return ["id"]


def _endpoint_fields(
    match_keys: tuple[str, ...] | None,
    schema: Schema | None,
    vertex_name: str,
    side: str,
    row: dict[str, Any],
) -> list[str]:
    """The identity properties an edge row stores for its *side* endpoint.

    An exported endpoint document is keyed by those fields, since ``DBWriter``
    resolves endpoints on them. Without *match_keys* or a schema they are read
    off a composite endpoint's column names.
    """
    if match_keys:
        return list(match_keys)
    if schema is not None:
        return _identity_properties(schema, vertex_name)
    prefix = f"{side}__"
    composite = [c[len(prefix) :] for c in row if c.startswith(prefix)]
    return composite or ["id"]


def _edge_table_columns(conn: Any, pg_schema: str, table: str) -> frozenset[str]:
    """Column names of *table*, empty when the catalogue has no such table.

    Read from the catalogue once per connection while the table exists; an
    absent table is asked about again, since a write may create it.
    """
    cache: dict[str, frozenset[str]] = conn.__dict__.setdefault(
        "_edge_table_column_cache", {}
    )
    if table in cache:
        return cache[table]
    columns = frozenset(
        str(column["name"])
        for column in conn.get_table_columns(table, schema_name=pg_schema)
        if column.get("name")
    )
    if columns:
        cache[table] = columns
    return columns


def _forget_edge_table_columns(conn: Any) -> None:
    """Drop the cached columns: a table dropped may come back with others."""
    conn.__dict__.pop("_edge_table_column_cache", None)


def _edge_weight_columns_from_schema(
    schema: Schema | None,
    source_class: str,
    target_class: str,
    relation_name: str | None,
) -> list[str]:
    if schema is None:
        return []
    for edge in schema.core_schema.edge_config.values():
        if (
            edge.source == source_class
            and edge.target == target_class
            and edge.relation == relation_name
        ):
            return [field.name for field in edge.properties]
    return []


def _write_batches(
    conn: _Psycopg2Conn,
    statements: list[tuple[sql.Composed, list[tuple]]],
    prepare: Callable[[Any], None] | None = None,
) -> None:
    """Run every ``VALUES %s`` statement in one transaction, rolled back on failure.

    *prepare*, given the cursor, runs first in the same transaction.
    """
    if not statements:
        return
    try:
        with conn.cursor() as cursor:
            if prepare is not None:
                prepare(cursor)
            for query, values in statements:
                _psycopg2_extras.execute_values(cursor, query, values)
    except Exception:
        conn.rollback()
        raise
    conn.commit()


class PostgresTargetWriteMixin:
    """Mixin implementing :class:`~graflo.db.conn.Connection` target operations."""

    flavor = DBType.POSTGRES
    supports_schema_introspection = True
    # fetch_all_docs / fetch_all_edges are both implemented below.
    supports_graph_export = True
    # The graph shape lives in the table layout, which `information_schema`
    # reports in full; nothing here is sampled.
    schema_introspection_is_sampled = False
    supports_instance_delete = True
    supports_schema_extend = True
    supports_edge_target_read = True
    config: Any
    conn: _Psycopg2Conn
    # Supplied by Connection, which follows this mixin in the MRO: annotate
    # rather than stub, so the real implementation is not shadowed.
    define_indexes: Any
    report_edge_direction_support: Any

    def read(
        self,
        query: str,
        params: tuple | dict[str, Any] | None = None,
        *,
        timeout_s: float | None = None,
    ) -> list[dict[str, Any]]:
        raise NotImplementedError

    def get_tables(self, schema_name: str | None = None) -> list[dict[str, Any]]:
        raise NotImplementedError

    def get_table_columns(
        self, table_name: str, schema_name: str | None = None
    ) -> list[dict[str, Any]]:
        raise NotImplementedError

    def get_foreign_keys(
        self, table_name: str, schema_name: str | None = None
    ) -> list[dict[str, Any]]:
        raise NotImplementedError

    def _execute_write(self, query: str, params: tuple | list | None = None) -> None:
        with self.conn.cursor() as cursor:
            if params is not None:
                cursor.execute(query, params)
            else:
                cursor.execute(query)
        self.conn.commit()

    def create_database(self, name: str) -> None:
        schema_name = name
        q = sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
            sql.Identifier(schema_name)
        )
        with self.conn.cursor() as cursor:
            cursor.execute(q)
        self.conn.commit()

    def delete_database(self, name: str) -> None:
        q = sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name))
        with self.conn.cursor() as cursor:
            cursor.execute(q)
        self.conn.commit()
        _forget_edge_table_columns(self)

    def execute(self, query: str | Any, **kwargs: Any) -> Any:
        params = kwargs.get("params")
        if isinstance(query, str) and query.strip().upper().startswith("SELECT"):
            return self.read(query, params)
        self._execute_write(str(query), params)
        return None

    def define_schema(self, schema: Schema) -> None:
        self._target_schema = schema
        from graflo.db.property_type_support import assert_schema_supported

        assert_schema_supported(DBType.POSTGRES, schema)
        self._define_postgres_tables(schema)

    def define_vertex_classes(self, schema: Schema) -> None:
        self._define_vertex_tables(schema)

    def define_edge_classes(self, edges: list[Edge]) -> None:
        for edge in edges:
            self._create_edge_table(edge)

    def delete_graph_structure(
        self,
        vertex_types: tuple[str, ...] | list[str] = (),
        graph_names: tuple[str, ...] | list[str] = (),
        delete_all: bool = False,
    ) -> None:
        pg_schema = _pg_schema_name(self.config)
        rows = self.get_tables(schema_name=pg_schema)
        present = [row["table_name"] for row in rows]
        comments = {row["table_name"]: row.get("description") for row in rows}
        tables: list[str] = []
        if delete_all:
            tables = list(present)
        else:
            requested = [vertex_table_name(v) for v in vertex_types]
            tables.extend(requested)
            # Dropping a vertex type must drop the edges incident to it, the way
            # every graph backend does (Neo4j DETACH DELETE, Arango dropping the
            # graph's edge collections). PostgreSQL stores edges in freestanding
            # tables that no foreign key ties to the vertex table, so without
            # this they survive every drop and accumulate in the namespace.
            dropped = set(requested)
            vertex_universe = dropped | {
                t for t in present if not t.endswith(EDGE_TABLE_SUFFIX)
            }
            for table in present:
                parts = resolve_edge_table(table, comments[table], vertex_universe)
                if parts is None:
                    continue
                source, target, _ = parts
                if source in dropped or target in dropped:
                    tables.append(table)
        # One transaction per table: a drop holds its table's locks until
        # commit, and thousands of tables would exceed the lock table.
        for table in tables:
            q = sql.SQL("DROP TABLE IF EXISTS {}.{} CASCADE").format(
                sql.Identifier(pg_schema),
                sql.Identifier(table),
            )
            with self.conn.cursor() as cursor:
                cursor.execute(q)
            self.conn.commit()
        _forget_edge_table_columns(self)

    def _pg_schema_exists(self, schema_name: str) -> bool:
        rows = self.read(
            "SELECT schema_name FROM information_schema.schemata WHERE schema_name = %s",
            (schema_name,),
        )
        return bool(rows)

    def ensure_target_namespace(self, schema: Schema, *, create: bool) -> None:
        """Ensure the PostgreSQL schema namespace exists."""
        pg_schema = _pg_schema_name(self.config)
        if self._pg_schema_exists(pg_schema):
            return
        if not create:
            raise NamespaceNotFoundError(
                f"PostgreSQL schema '{pg_schema}' does not exist. "
                "Create it manually or call with create_namespace=True."
            )
        self.create_database(pg_schema)

    def apply_target_schema(
        self,
        schema: Schema,
        *,
        recreate: bool,
        create_namespace: bool = True,
    ) -> None:
        """Create vertex/edge tables for the schema."""
        self.report_edge_direction_support(schema)
        self._guard_first_write(schema, recreate=recreate)
        pg_schema = _pg_schema_name(self.config)
        if create_namespace and not self._pg_schema_exists(pg_schema):
            self.create_database(pg_schema)
        self.define_schema(schema)
        self.define_indexes(schema)

    def extend_schema(self, schema: Schema) -> None:
        """Create the missing tables, add the missing columns, then the missing indexes."""
        self.define_schema(schema)
        pg_schema = _pg_schema_name(self.config)
        core = schema.core_schema
        tables = [
            (vertex_table_name(v.name), list(vertex_table_columns(v).items()))
            for v in core.vertex_config.vertices
        ] + [
            (edge_table_name(e.source, e.target, e.relation), edge_table_properties(e))
            for e in core.edge_config.values()
        ]
        # One transaction per table, as they are created.
        for table, columns in tables:
            if not columns:
                continue
            with self.conn.cursor() as cursor:
                cursor.execute(add_columns_ddl(pg_schema, table, columns))
            self.conn.commit()
        _forget_edge_table_columns(self)
        self.define_indexes(schema)

    def _guard_first_write(self, schema: Schema, *, recreate: bool) -> None:
        """Refuse a namespace holding any of *schema*'s tables, or drop them on *recreate*.

        Raises:
            SchemaExistsError: A table exists and *recreate* is off.
        """
        pg_schema = _pg_schema_name(self.config)
        existing = {row["table_name"] for row in self.get_tables(schema_name=pg_schema)}
        expected_vertices = {
            vertex_table_name(v.name) for v in schema.core_schema.vertex_config.vertices
        }
        expected_edges = {
            edge_table_name(e.source, e.target, e.relation)
            for e in schema.core_schema.edge_config.values()
        }
        expected = expected_vertices | expected_edges
        overlap = existing & expected
        if overlap and not recreate:
            raise SchemaExistsError(
                f"PostgreSQL tables already exist in schema '{pg_schema}': "
                f"{sorted(overlap)}"
            )
        if recreate and overlap:
            self.delete_graph_structure(vertex_types=tuple(expected), delete_all=False)

    def init_db(
        self,
        schema: Schema,
        recreate_schema: bool = False,
        *,
        create_namespace: bool = True,
    ) -> None:
        """Convenience wrapper: ensure schema namespace then apply tables."""
        self.ensure_target_namespace(schema, create=create_namespace)
        self.apply_target_schema(
            schema, recreate=recreate_schema, create_namespace=create_namespace
        )

    def clear_data(self, schema: Schema) -> None:
        pg_schema = _pg_schema_name(self.config)
        table_names = [
            vertex_table_name(v.name) for v in schema.core_schema.vertex_config.vertices
        ]
        table_names.extend(
            edge_table_name(e.source, e.target, e.relation)
            for e in schema.core_schema.edge_config.values()
        )
        # One transaction per table, so a missing table aborts only its own
        # statement and no transaction holds every table's lock.
        for table in table_names:
            q = sql.SQL("TRUNCATE TABLE {}.{} CASCADE").format(
                sql.Identifier(pg_schema),
                sql.Identifier(table),
            )
            try:
                with self.conn.cursor() as cursor:
                    cursor.execute(q)
            except Exception:
                self.conn.rollback()
                logger.debug("Skipping truncate for missing table %s", table)
                continue
            self.conn.commit()

    def _define_postgres_tables(self, schema: Schema) -> None:
        self._define_vertex_tables(schema)
        self.define_edge_classes(list(schema.core_schema.edge_config.values()))

    def _define_vertex_tables(self, schema: Schema, *, keyed: bool = True) -> None:
        """Create the vertex tables; without *keyed*, no primary keys."""
        pg_schema = _pg_schema_name(self.config)
        for vertex in schema.core_schema.vertex_config.vertices:
            create, create_without_key = vertex_table_ddl(pg_schema, vertex)
            # One transaction per table: thousands of tables in one would
            # exceed the lock table (``max_locks_per_transaction``).
            with self.conn.cursor() as cursor:
                cursor.execute(create if keyed else create_without_key)
            self.conn.commit()

    def _create_edge_table(self, edge: Edge, *, keyed: bool = True) -> None:
        """Create *edge*'s table; without *keyed*, no foreign keys and no unique key."""
        pg_schema = _pg_schema_name(self.config)
        table = edge_table_name(edge.source, edge.target, edge.relation)
        schema = getattr(self, "_target_schema", None)
        create, create_without_keys = edge_table_ddl(
            pg_schema,
            table,
            source_table=vertex_table_name(edge.source),
            source_fields=_identity_properties(schema, edge.source),
            target_table=vertex_table_name(edge.target),
            target_fields=_identity_properties(schema, edge.target),
            properties=edge_table_properties(edge),
        )
        key = edge_table_key(schema, edge)
        with self.conn.cursor() as cursor:
            if keyed:
                # A failed statement aborts the transaction; the savepoint lets
                # the fallback run in it.
                cursor.execute("SAVEPOINT graflo_edge_table")
                try:
                    cursor.execute(create)
                except Exception as exc:
                    cursor.execute("ROLLBACK TO SAVEPOINT graflo_edge_table")
                    logger.warning(
                        "Edge table %s creation with FK failed: %s; creating without FK",
                        table,
                        exc,
                    )
                    cursor.execute(create_without_keys)
                else:
                    cursor.execute("RELEASE SAVEPOINT graflo_edge_table")
            else:
                cursor.execute(create_without_keys)
            _ensure_edge_comment(
                cursor,
                pg_schema,
                table,
                edge_table_comment(edge.source, edge.target, edge.relation),
            )
            if keyed:
                try:
                    _ensure_edge_key(cursor, pg_schema, table, key)
                except Exception:
                    self.conn.rollback()
                    raise
        self.conn.commit()

    def upsert_docs_batch(
        self,
        docs: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...],
        **kwargs: Any,
    ) -> None:
        """Insert or update vertex rows, keyed on *match_keys*.

        A column a document lacks is left as stored, and documents sharing a
        key are fused into one row, later values winning. Each distinct set of
        columns is written by its own statement, all in one transaction.
        """
        if kwargs.get("dry") or not docs:
            return
        pg_schema = _pg_schema_name(self.config)
        table = vertex_table_name(class_name)
        match_keys = tuple(match_keys) or ("id",)
        shapes: dict[frozenset[str], list[dict[str, Any]]] = {}
        for doc in _fuse_on_key(docs, match_keys, table):
            shape = frozenset(k for k in doc if not k.startswith("_"))
            shapes.setdefault(shape, []).append(doc)
        statements: list[tuple[sql.Composed, list[tuple]]] = []
        for shape, rows in shapes.items():
            if not shape:
                continue
            columns = sorted(shape)
            update = [c for c in columns if c not in match_keys]
            statements.append(
                (
                    _insert_on_conflict(pg_schema, table, columns, match_keys, update),
                    [tuple(row[c] for c in columns) for row in rows],
                )
            )
        _write_batches(self.conn, statements)

    def insert_edges_batch(
        self,
        docs_edges: list[list[dict[str, Any]]] | list[Any] | None,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        match_keys_source: tuple[str, ...],
        match_keys_target: tuple[str, ...],
        filter_uniques: bool = True,
        head: int | None = None,
        **kwargs: Any,
    ) -> None:
        """Write edge rows, keyed on their endpoints and merge properties.

        ``relationship_merge_properties`` names the weights that, with the
        endpoints, identify an edge -- the table's unique key. An existing
        edge gets the other weights a row carries. Rows sharing a key are fused,
        later weights winning, and rows missing an endpoint value are dropped.
        The first write to a table on this connection gives it that key if it
        lacks it. With ``collection_name`` (an edge whose relation is read from
        the data) the rows go to that table, *relation_name* in its
        ``relation`` column.

        Raises:
            RuntimeError: The table lacks the key and holds duplicate edges.
        """
        opts = consume_insert_edges_kwargs(kwargs)
        if opts.dry or not docs_edges:
            return
        if head is not None:
            docs_edges = docs_edges[:head]
        pg_schema = _pg_schema_name(self.config)
        table = opts.collection_name or edge_table_name(
            source_class, target_class, relation_name
        )
        match_keys_source = match_keys_source or ("id",)
        match_keys_target = match_keys_target or ("id",)
        merge: list[str] = list(opts.relationship_merge_properties or ())
        if opts.collection_name is not None and RELATION_COLUMN not in merge:
            merge.append(RELATION_COLUMN)
        endpoints = [
            *edge_endpoint_columns("source", match_keys_source),
            *edge_endpoint_columns("target", match_keys_target),
        ]

        rows: list[tuple[tuple, tuple, dict[str, Any]]] = []
        position: dict[tuple[str | None, ...], int] = {}
        for item in docs_edges:
            if not isinstance(item, (list, tuple)) or len(item) < 2:
                continue
            source_doc, target_doc = item[0], item[1]
            source = tuple(source_doc.get(k) for k in match_keys_source)
            target = tuple(target_doc.get(k) for k in match_keys_target)
            if None in source or None in target:
                continue
            raw = item[2] if len(item) > 2 and isinstance(item[2], dict) else {}
            weight = {k: v for k, v in raw.items() if not k.startswith("_")}
            if opts.collection_name is not None:
                weight[RELATION_COLUMN] = relation_name
            # A NULL merge property is part of the key (NULLS NOT DISTINCT).
            ident = tuple(
                _key_text(v)
                for v in (*source, *target, *(weight.get(k) for k in merge))
            )
            at = position.get(ident)
            if at is None:
                position[ident] = len(rows)
                rows.append((source, target, weight))
            else:
                rows[at] = (source, target, {**rows[at][2], **weight})
        if not rows:
            return

        shapes: dict[frozenset[str], list[tuple[tuple, tuple, dict[str, Any]]]] = {}
        for row in rows:
            shapes.setdefault(frozenset(row[2]), []).append(row)
        statements: list[tuple[sql.Composed, list[tuple]]] = []
        for shape, shaped in shapes.items():
            weights = sorted(shape)
            update = [w for w in weights if w not in merge]
            statements.append(
                (
                    _insert_on_conflict(
                        pg_schema,
                        table,
                        [*endpoints, *weights],
                        [*endpoints, *merge],
                        update,
                    ),
                    [
                        (*source, *target, *(weight[w] for w in weights))
                        for source, target, weight in shaped
                    ],
                )
            )
        keyed: set[str] = self.__dict__.setdefault("_edge_key_cache", set())
        prepare = (
            None
            if table in keyed
            else partial(
                _ensure_edge_key,
                schema=pg_schema,
                table=table,
                columns=[*endpoints, *merge],
            )
        )
        _write_batches(self.conn, statements, prepare)
        keyed.add(table)

    def delete_vertices(
        self,
        class_name: str,
        key_docs: list[dict[str, Any]],
        match_keys: tuple[str, ...],
        *,
        chunk_size: int = DEFAULT_DELETE_CHUNK_SIZE,
    ) -> None:
        """Remove vertex rows and, first, the rows of every edge table naming them.

        Edge tables are found by name, as :meth:`delete_graph_structure` finds
        them: a foreign key is not always there to follow.
        """
        keys = list(match_keys)
        rows = deletable_docs(key_docs, keys)
        if not rows:
            return
        pg_schema = _pg_schema_name(self.config)
        table = vertex_table_name(class_name)
        catalog = self.get_tables(pg_schema)
        present = [row["table_name"] for row in catalog]
        comments = {row["table_name"]: row.get("description") for row in catalog}
        vertex_tables = {t for t in present if not t.endswith(EDGE_TABLE_SUFFIX)}
        referencing: list[tuple[str, list[str]]] = []
        for other in present:
            parts = resolve_edge_table(other, comments[other], vertex_tables | {table})
            if parts is None:
                continue
            source, target, _ = parts
            for side, end in (("source", source), ("target", target)):
                if end == table:
                    referencing.append((other, edge_endpoint_columns(side, keys)))
        values = [tuple(doc[k] for k in keys) for doc in rows]
        with self.conn.cursor() as cursor:
            for start in range(0, len(values), chunk_size):
                chunk = values[start : start + chunk_size]
                for other, columns in referencing:
                    _psycopg2_extras.execute_values(
                        cursor,
                        delete_referencing_rows_query(
                            pg_schema, other, columns, table, keys
                        ),
                        chunk,
                    )
                _psycopg2_extras.execute_values(
                    cursor, delete_rows_query(pg_schema, table, keys), chunk
                )
        self.conn.commit()

    def delete_edges(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        endpoints: list[tuple[dict[str, Any], dict[str, Any]]],
        match_keys_source: tuple[str, ...],
        match_keys_target: tuple[str, ...],
        *,
        collection_name: str | None = None,
        chunk_size: int = DEFAULT_DELETE_CHUNK_SIZE,
    ) -> None:
        """Remove edge rows between endpoint pairs, by the values an insert stores."""
        source_keys = match_keys_source or ("id",)
        target_keys = match_keys_target or ("id",)
        pairs = deletable_endpoints(endpoints, source_keys, target_keys)
        if not pairs:
            return
        values = [
            (*(str(s[k]) for k in source_keys), *(str(t[k]) for k in target_keys))
            for s, t in pairs
        ]
        with self.conn.cursor() as cursor:
            query = delete_rows_query(
                _pg_schema_name(self.config),
                collection_name
                or edge_table_name(source_class, target_class, relation_name),
                [
                    *edge_endpoint_columns("source", source_keys),
                    *edge_endpoint_columns("target", target_keys),
                ],
                relation_clause(relation_name) if collection_name else "",
            )
            for start in range(0, len(values), chunk_size):
                _psycopg2_extras.execute_values(
                    cursor, query, values[start : start + chunk_size]
                )
        self.conn.commit()

    def fetch_edge_targets(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        sources: list[dict[str, Any]],
        match_keys_source: tuple[str, ...],
        match_keys_target: tuple[str, ...],
        *,
        collection_name: str | None = None,
        chunk_size: int = DEFAULT_DELETE_CHUNK_SIZE,
    ) -> dict[int, list[dict[str, Any]]]:
        """The stored targets of each source's edge rows, as the text an insert stores."""
        source_keys = match_keys_source or ("id",)
        target_keys = match_keys_target or ("id",)
        positions: dict[tuple[str, ...], list[int]] = {}
        for position, doc in enumerate(sources):
            if deletable_docs([doc], source_keys):
                key = tuple(str(doc[k]) for k in source_keys)
                positions.setdefault(key, []).append(position)
        found: dict[int, list[dict[str, Any]]] = {}
        if not positions:
            return found
        keys = list(positions)
        with self.conn.cursor() as cursor:
            query = select_edge_targets_query(
                _pg_schema_name(self.config),
                collection_name
                or edge_table_name(source_class, target_class, relation_name),
                edge_endpoint_columns("source", source_keys),
                edge_endpoint_columns("target", target_keys),
                relation_clause(relation_name) if collection_name else "",
            )
            for start in range(0, len(keys), chunk_size):
                rows = _psycopg2_extras.execute_values(
                    cursor, query, keys[start : start + chunk_size], fetch=True
                )
                for row in rows:
                    source = tuple(str(v) for v in row[: len(source_keys)])
                    target = dict(
                        zip(target_keys, row[len(source_keys) :], strict=True)
                    )
                    for position in positions.get(source, []):
                        found.setdefault(position, []).append(dict(target))
        self.conn.commit()
        return found

    def vertex_address(
        self, doc: dict[str, Any], identity_properties: Sequence[str]
    ) -> str | None:
        """The identity value, or :func:`composite_address` for a composite identity."""
        keys = list(identity_properties)
        if not keys or any(doc.get(k) is None for k in keys):
            return None
        if len(keys) == 1:
            return str(doc[keys[0]])
        return composite_address({k: doc[k] for k in keys})

    def fetch_vertices_at(
        self,
        class_name: str,
        identity_properties: Sequence[str],
        addresses: Sequence[str],
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """The rows of *class_name* at *addresses*, matched on every identity property."""
        keys = list(identity_properties)
        branches: list[dict[str, Any]] = []
        for address in dict.fromkeys(addresses):
            identity = (
                {keys[0]: address} if len(keys) == 1 else _composite_identity(address)
            )
            if set(identity) != set(keys):
                raise ValueError(
                    f"{address!r} does not address a vertex of {class_name!r} "
                    f"by its identity {keys}"
                )
            leaves = [
                {"property": f, "cmp_operator": "==", "value": identity.get(f)}
                for f in keys
            ]
            branches.append(leaves[0] if len(leaves) == 1 else {"AND": leaves})
        if not keys or not branches:
            return []
        # ``FilterExpression`` refuses a one-member OR.
        filters = branches[0] if len(branches) == 1 else {"OR": branches}
        return self.fetch_docs(class_name, filters=filters, **kwargs)

    def fetch_docs(
        self,
        class_name: str,
        filters: FilterExpression | list[Any] | dict[str, Any] | None = None,
        limit: int | None = None,
        return_keys: list[str] | None = None,
        unset_keys: list[str] | None = None,
        *,
        timeout_s: float | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """Rows of a vertex table; *timeout_s* is the ``statement_timeout``."""
        pg_schema = _pg_schema_name(self.config)
        table = vertex_table_name(class_name)

        if return_keys:
            keep = [k for k in return_keys if not unset_keys or k not in unset_keys]
            select_clause = ", ".join(_quote_ident(k) for k in keep) if keep else "*"
        else:
            select_clause = "*"

        where_clause = ""
        params = BoundParams(ExpressionFlavor.SQL)
        if filters is not None:
            expr = parse_filter_expression(filters)
            rendered = str(expr(kind=ExpressionFlavor.SQL, params=params))
            if rendered:
                where_clause = f" WHERE {rendered}"

        limit_clause = f" LIMIT {int(limit)}" if limit is not None else ""
        q = (
            f"SELECT {select_clause} FROM "
            f"{_quote_ident(pg_schema)}.{_quote_ident(table)}"
            f"{where_clause}{limit_clause}"
        )
        return self.read(q, params.values or None, **timeout_kwargs(timeout_s))

    def fetch_edges(
        self,
        from_type: str,
        from_id: str,
        edge_type: str | None = None,
        to_type: str | None = None,
        to_id: str | None = None,
        filters: list | dict | None = None,
        limit: int | None = None,
        return_keys: list | None = None,
        unset_keys: list | None = None,
        direction: EdgeDirection = EdgeDirection.OUT,
        *,
        timeout_s: float | None = None,
        **kwargs,
    ) -> list[dict[str, Any]]:
        """Edges incident to one vertex, read from the edge table.

        ``edge_type`` names the edge table (the storage name), matching
        ``fetch_all_edges``'s ``collection_name``. Endpoints live in
        ``source_id`` / ``target_id``; ``define_edge_indexes`` indexes the latter,
        so the inbound branch is not a sequential scan. *timeout_s* is the
        ``statement_timeout`` of the read.

        An edge table the catalogue does not list reads as no edges. A
        composite endpoint is addressed and reported by
        :func:`composite_address`, in ``source_id`` / ``target_id``.

        Raises:
            ValueError: An address does not fit its endpoint's identity.
        """
        if edge_type is None:
            raise ValueError(
                "PostgreSQL fetch_edges requires edge_type (the edge table name)"
            )
        pg_schema = _pg_schema_name(self.config)
        columns = _edge_table_columns(self, pg_schema, edge_type)
        if not columns:
            # A declared edge no write has created a table for has no edges,
            # as an absent relationship type reads empty on a graph backend.
            return []
        qualified = f"{_quote_ident(pg_schema)}.{_quote_ident(edge_type)}"

        extra = ""
        bound = BoundParams(ExpressionFlavor.SQL)
        if filters is not None:
            # Both branches of an ANY read name the same placeholders.
            # A column the table lacks reads as NULL, as an absent property
            # does on a graph backend: an edge type without the field fails
            # the condition instead of failing the read.
            rendered = str(
                parse_filter_expression(filters)(
                    kind=ExpressionFlavor.SQL, params=bound, columns=columns
                )
            )
            if rendered:
                extra = f" AND ({rendered})"
        params: dict[str, Any] = dict(bound.values)

        def branch(anchor_side: str, far_side: str) -> str:
            # Both branches of an ANY name the same placeholders for one side.
            anchor, anchor_params = _endpoint_match(
                anchor_side, "from_id", from_id, columns
            )
            params.update(anchor_params)
            clause = f" WHERE {anchor}"
            if to_id is not None:
                far, far_params = _endpoint_match(far_side, "to_id", to_id, columns)
                params.update(far_params)
                clause += f" AND {far}"
            return f"SELECT * FROM {qualified}{clause}{extra}"

        if direction is EdgeDirection.OUT:
            sql = branch("source", "target")
        elif direction is EdgeDirection.IN:
            sql = branch("target", "source")
        else:
            # No edge is both outgoing and incoming for the same anchor unless it
            # is a self-loop, so UNION (not UNION ALL) also dedupes that case.
            sql = f"{branch('source', 'target')} UNION {branch('target', 'source')}"

        if limit is not None:
            sql = f"{sql} LIMIT {int(limit)}"

        rows = [
            _with_endpoint_addresses(row)
            for row in self.read(sql, params, **timeout_kwargs(timeout_s))
        ]

        if return_keys or unset_keys:
            keep = set(return_keys) if return_keys else None
            drop = set(unset_keys) if unset_keys else set()
            rows = [
                {
                    k: v
                    for k, v in row.items()
                    if (keep is None or k in keep) and k not in drop
                }
                for row in rows
            ]
        return rows

    def fetch_present_documents(
        self,
        batch: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...],
        keep_keys: list[str] | tuple[str, ...] | None = None,
        flatten: bool = False,
        filters: list[Any] | dict[str, Any] | None = None,
    ) -> list[dict[str, Any]] | dict[int, list[dict[str, Any]]]:
        raise NotImplementedError(
            "fetch_present_documents is not implemented for PostgreSQL"
        )

    def _aggregate(
        self,
        class_name: str,
        aggregation_function: AggregationType,
        discriminant: str | None = None,
        aggregated_field: str | None = None,
        filters: FilterExpression | list | dict | None = None,
        *,
        timeout_s: float | None = None,
    ) -> Any:
        """Aggregate over a vertex table; the result is shaped as in :mod:`graflo.db.aggregation`.

        *timeout_s* is the ``statement_timeout`` of the read.

        Raises:
            ValueError: If *aggregated_field* is missing where it is required.
        """
        function = check_aggregation(aggregation_function, aggregated_field)
        pg_schema = _pg_schema_name(self.config)
        table = vertex_table_name(class_name)
        qualified = f"{_quote_ident(pg_schema)}.{_quote_ident(table)}"
        expression = _PG_AGGREGATIONS[function].format(
            _quote_ident(aggregated_field) if aggregated_field else ""
        )

        where_clause = ""
        params = BoundParams(ExpressionFlavor.SQL)
        if filters is not None:
            rendered = str(
                parse_filter_expression(filters)(
                    kind=ExpressionFlavor.SQL, params=params
                )
            )
            if rendered:
                where_clause = f" WHERE {rendered}"

        if discriminant is None:
            q = f"SELECT {expression} AS agg_value FROM {qualified}{where_clause}"
        else:
            column = _quote_ident(discriminant)
            q = (
                f"SELECT {column} AS group_key, {expression} AS agg_value "
                f"FROM {qualified}{where_clause} GROUP BY {column}"
            )
        rows = self.read(q, params.values or None, **timeout_kwargs(timeout_s))
        return aggregation_result(
            function,
            [(row.get("group_key"), row["agg_value"]) for row in rows],
            grouped=discriminant is not None,
        )

    def keep_absent_documents(
        self,
        batch: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...],
        keep_keys: list[str] | tuple[str, ...] | None = None,
        filters: list[Any] | dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        raise NotImplementedError(
            "keep_absent_documents is not implemented for PostgreSQL"
        )

    def define_vertex_indexes(
        self, vertex_config: VertexConfig, schema: Schema | None = None
    ) -> None:
        """Create the secondary indexes declared in the database profile.

        The primary identity is already covered by the table's PRIMARY KEY, so
        only profile-declared indexes (which include secondary identities) are
        created here.
        """
        if schema is None:
            logger.warning(
                "Schema is None: vertex secondary indexes cannot be ensured without schema"
            )
            return

        pg_schema = _pg_schema_name(self.config)
        for vertex_name in vertex_config.vertex_set:
            table = vertex_table_name(vertex_name)
            for index in schema.db_profile.vertex_secondary_indexes(vertex_name):
                fields = [str(f) for f in index.properties]
                if not fields:
                    continue
                index_name = _pg_index_name(f"ix_{table}_{'_'.join(fields)}")
                unique_clause = sql.SQL("UNIQUE ") if index.unique else sql.SQL("")
                q = sql.SQL("CREATE {}INDEX IF NOT EXISTS {} ON {}.{} ({})").format(
                    unique_clause,
                    sql.Identifier(index_name),
                    sql.Identifier(pg_schema),
                    sql.Identifier(table),
                    sql.SQL(", ").join(sql.Identifier(f) for f in fields),
                )
                try:
                    with self.conn.cursor() as cursor:
                        cursor.execute(q)
                    self.conn.commit()
                except Exception as error:
                    self.conn.rollback()
                    logger.warning(
                        "Failed to create index %s on %s.%s: %s",
                        index_name,
                        pg_schema,
                        table,
                        error,
                    )

    def define_edge_indexes(
        self, edges: list[Edge], schema: Schema | None = None
    ) -> None:
        """Index the target columns of every edge table, then its declared indexes.

        The only pre-existing edge index is the composite uniqueness constraint,
        whose leading columns are the source's — it cannot serve a lookup keyed
        on the target, so reaching an edge from its target end meant a sequential
        scan. That is the whole cost of an undirected edge on PostgreSQL, and it
        is one index per table.

        Each declared edge index becomes one index over its property columns.
        One compiled from the edge's ``identities`` is skipped: the edge key
        already covers it, scoped to the endpoints.

        Raises:
            ValueError: A declared edge index names a field that is not one of
                the edge's properties.
        """
        pg_schema = _pg_schema_name(self.config)
        for edge in edges:
            table = edge_table_name(edge.source, edge.target, edge.relation)
            if schema is not None:
                _define_declared_edge_indexes(self.conn, pg_schema, table, edge, schema)
            index_name = _pg_index_name(f"ix_{table}_target_id")
            columns = edge_endpoint_columns(
                "target",
                _identity_properties(
                    schema or getattr(self, "_target_schema", None), edge.target
                ),
            )
            q = (
                f"CREATE INDEX IF NOT EXISTS {_quote_ident(index_name)} ON "
                f"{_quote_ident(pg_schema)}.{_quote_ident(table)} "
                f"({', '.join(_quote_ident(c) for c in columns)})"
            )
            try:
                with self.conn.cursor() as cursor:
                    cursor.execute(q)
                self.conn.commit()
            except Exception as error:
                self.conn.rollback()
                logger.warning(
                    "Failed to create reverse-lookup index %s on %s.%s: %s",
                    index_name,
                    pg_schema,
                    table,
                    error,
                )

    def fetch_all_docs(
        self,
        class_name: str,
        *,
        limit: int | None = None,
        timeout_s: float | None = None,
    ) -> list[dict[str, Any]]:
        return self.fetch_docs(class_name, limit=limit, **timeout_kwargs(timeout_s))

    def introspect_graph_schema(
        self,
        schema_name: str | None = None,
        *,
        sample_limit: int = 100,
    ) -> Schema:
        """Recover a graflo Schema from a graph-shaped PostgreSQL namespace.

        Reads the catalogue rather than sampling rows: the graph shape lives in
        the table layout graflo writes -- one table per vertex type, and
        ``{source}_{target}_{relation}_edges`` with the endpoint columns of
        :func:`edge_endpoint_columns` for each edge type -- so ``information_schema`` answers the whole
        question and ``sample_limit`` is accepted only for interface symmetry.

        Distinct from :meth:`introspect_schema`, which infers a graph from an
        *arbitrary* relational database by following foreign keys. This one
        assumes the graflo layout and recovers exactly what was written.
        """
        from graflo.db.graph_introspection import (
            GraphEdgeIntrospection,
            GraphIntrospectionResult,
            GraphSchemaInferencer,
            GraphVertexIntrospection,
            infer_identity_properties,
        )

        pg_schema = _pg_schema_name(self.config)
        rows = self.get_tables(schema_name=pg_schema)
        present = [row["table_name"] for row in rows]
        comments = {row["table_name"]: row.get("description") for row in rows}
        vertex_tables = [t for t in present if not t.endswith(EDGE_TABLE_SUFFIX)]

        def columns(table: str) -> tuple[list[str], dict[str, PropertyType]]:
            names: list[str] = []
            types: dict[str, PropertyType] = {}
            for column in self.get_table_columns(table, schema_name=pg_schema):
                name = column.get("name")
                if not name:
                    continue
                names.append(name)
                declared = property_type_from_postgres(column.get("type"))
                if declared is not None:
                    types[name] = declared
            return names, types

        vertices: list[GraphVertexIntrospection] = []
        for table in vertex_tables:
            properties, types = columns(table)
            vertices.append(
                GraphVertexIntrospection(
                    name=table,
                    properties=properties,
                    identity=infer_identity_properties(properties),
                    property_types=types,
                )
            )

        edges: list[GraphEdgeIntrospection] = []
        for table in present:
            parts = resolve_edge_table(table, comments[table], vertex_tables)
            if parts is None:
                continue
            source, target, relation = parts
            names, types = columns(table)
            weights = [c for c in names if not is_edge_bookkeeping_column(c)]
            edges.append(
                GraphEdgeIntrospection(
                    source=source,
                    target=target,
                    relation=relation,
                    properties=weights,
                    property_types={
                        k: v for k, v in types.items() if k in set(weights)
                    },
                    collection_name=table,
                )
            )

        introspection = GraphIntrospectionResult(
            name=schema_name or pg_schema, vertices=vertices, edges=edges
        )
        return GraphSchemaInferencer(db_flavor=DBType.POSTGRES).infer_schema(
            introspection, schema_name=schema_name or pg_schema
        )

    def fetch_all_edges(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        *,
        match_keys_source: tuple[str, ...] | None = None,
        match_keys_target: tuple[str, ...] | None = None,
        limit: int | None = None,
        collection_name: str | None = None,
    ) -> list[list[dict[str, Any]]]:
        pg_schema = _pg_schema_name(self.config)
        table = collection_name or edge_table_name(
            source_class, target_class, relation_name
        )
        limit_clause = f" LIMIT {int(limit)}" if limit is not None else ""
        q = (
            f"SELECT * FROM {_quote_ident(pg_schema)}.{_quote_ident(table)}"
            f"{relation_where(collection_name, relation_name)}{limit_clause}"
        )
        return _edge_rows(
            self.read(q),
            source_class,
            target_class,
            relation_name,
            match_keys_source,
            match_keys_target,
            getattr(self, "_target_schema", None),
        )

    def edge_relations(
        self,
        source_class: str,
        target_class: str,
        *,
        collection_name: str | None = None,
    ) -> list[str | None]:
        """The relations stored in the table of an edge whose relation is read from the data."""
        pg_schema = _pg_schema_name(self.config)
        table = collection_name or edge_table_name(source_class, target_class, None)
        if RELATION_COLUMN not in _edge_table_columns(self, pg_schema, table):
            return []
        rows = self.read(
            f"SELECT DISTINCT {_quote_ident(RELATION_COLUMN)} AS relation "
            f"FROM {_quote_ident(pg_schema)}.{_quote_ident(table)}"
        )
        return sorted(
            (r["relation"] for r in rows), key=lambda r: (r is not None, r or "")
        )

    def _stream(self, query: str, page_size: int) -> Iterator[list[dict[str, Any]]]:
        """The rows of *query* in pages, from a server-side cursor.

        The server keeps the result and sends a page per fetch, so memory is
        bounded by a page. Decimals become floats, as :meth:`read` returns them.
        """
        from decimal import Decimal

        name = f"graflo_read_{uuid.uuid4().hex[:12]}"
        with self.conn.cursor(
            name=name, cursor_factory=_psycopg2_extras.RealDictCursor
        ) as cursor:
            cursor.itersize = page_size
            cursor.execute(query)
            while rows := cursor.fetchmany(page_size):
                yield [
                    {
                        k: float(v) if isinstance(v, Decimal) else v
                        for k, v in row.items()
                    }
                    for row in rows
                ]

    def iter_docs(
        self, class_name: str, *, page_size: int
    ) -> Iterator[list[dict[str, Any]]]:
        """Every row of a vertex table, from a server-side cursor."""
        pg_schema = _pg_schema_name(self.config)
        table = vertex_table_name(class_name)
        yield from self._stream(
            f"SELECT * FROM {_quote_ident(pg_schema)}.{_quote_ident(table)}",
            page_size,
        )

    def iter_edges(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        *,
        match_keys_source: tuple[str, ...] | None = None,
        match_keys_target: tuple[str, ...] | None = None,
        collection_name: str | None = None,
        page_size: int,
    ) -> Iterator[list[list[dict[str, Any]]]]:
        """Every row of an edge table, from a server-side cursor."""
        pg_schema = _pg_schema_name(self.config)
        table = collection_name or edge_table_name(
            source_class, target_class, relation_name
        )
        query = (
            f"SELECT * FROM {_quote_ident(pg_schema)}.{_quote_ident(table)}"
            f"{relation_where(collection_name, relation_name)}"
        )
        for rows in self._stream(query, page_size):
            yield _edge_rows(
                rows,
                source_class,
                target_class,
                relation_name,
                match_keys_source,
                match_keys_target,
                getattr(self, "_target_schema", None),
            )
