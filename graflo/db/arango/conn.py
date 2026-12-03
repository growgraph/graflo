"""ArangoDB connection implementation for graph database operations.

This module implements the Connection interface for ArangoDB, providing
specific functionality for graph operations in ArangoDB. It handles:

- Graph and vertex/edge class management (ArangoDB uses collections internally)
- Document and edge operations
- Index creation and management
- AQL query execution
- Batch operations with upsert support

Key Features:

    - Graph-based document organization
    - Vertex and edge class management
    - Persistent, hash, skiplist, and fulltext indexes
    - Batch document and edge operations
    - AQL query generation and execution

Example:
    >>> conn = ArangoConnection(config)
    >>> conn.init_db(schema, recreate_schema=True)
    >>> conn.upsert_docs_batch(docs, "users", match_keys=["email"])
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Iterator, Sequence
from typing import TYPE_CHECKING, Any, cast

from suthing import batched

from graflo.architecture.graph_types import (
    EdgeDirection,
    GraphContainer,
    Index,
    IndexType,
)
from graflo.architecture.query.timeout import QueryTimeoutError, check_timeout
from graflo.architecture.schema import Schema
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import VertexConfig
from graflo.connections.bulk import BulkConfig
from graflo.connections.onto import ArangoConfig
from graflo.db.aggregation import aggregation_result, check_aggregation
from graflo.db.arango.bulk import (
    ArangoImportError,
    check_import,
    edge_collections,
    edge_count_query,
    import_bodies,
    import_params,
)
from graflo.db.arango.keys import edge_documents, vertex_documents
from graflo.db.arango.query import fetch_fields_query
from graflo.db.arango.util import render_filters
from graflo.db.bulk import (
    BulkCounts,
    BulkEdgeChunk,
    BulkPlan,
    BulkVertexChunk,
    StoredEdgeId,
)
from graflo.db.conn import (
    DEFAULT_DELETE_CHUNK_SIZE,
    Connection,
    NamespaceNotFoundError,
    SchemaExistsError,
    consume_insert_edges_kwargs,
    deletable_docs,
    deletable_endpoints,
)
from graflo.db.field_type_support import assert_schema_supported
from graflo.db.graph_introspection import (
    GraphEdgeIntrospection,
    GraphIntrospectionResult,
    GraphSchemaInferencer,
    GraphVertexIntrospection,
    infer_identity_fields,
    strip_internal_properties,
)
from graflo.db.util import get_data_from_cursor, json_serializer
from graflo.filter.onto import BoundParams, FilterExpression
from graflo.onto import AggregationType, DBType, ExpressionFlavor
from graflo.util.extras import lazy_module
from graflo.util.transform import pick_unique_dict

if TYPE_CHECKING:
    import arango as _arango
    import arango.exceptions as _arango_exceptions
    import arango.graph as _arango_graph
    import arango.request as _arango_request
else:
    _arango = lazy_module("arango", "arango")
    _arango_exceptions = lazy_module("arango.exceptions", "arango")
    _arango_graph = lazy_module("arango.graph", "arango")
    _arango_request = lazy_module("arango.request", "arango")

logger = logging.getLogger(__name__)

#: ArangoDB's error number for a query it killed, as it does one past
#: ``maxRuntime``.
_QUERY_KILLED = 1500


def _timed_aql_rows(
    db: Any, query: str, bind_vars: dict[str, Any] | None, limit: float
) -> list[Any]:
    """Rows of an AQL read the server kills after *limit* seconds (``maxRuntime``)."""
    try:
        cursor = db.aql.execute(query, bind_vars=bind_vars or None, max_runtime=limit)
        return get_data_from_cursor(cursor)
    except _arango_exceptions.ArangoServerError as error:
        if error.error_code == _QUERY_KILLED:
            raise QueryTimeoutError(limit) from error
        raise


def _aql_rows(
    conn: Any, query: str, bind_vars: dict[str, Any] | None, timeout_s: float | None
) -> list[Any]:
    """Rows of an AQL read through *conn*, within *timeout_s* if set."""
    limit = check_timeout(timeout_s)
    if limit is None:
        return get_data_from_cursor(conn.execute(query, bind_vars=bind_vars))
    return _timed_aql_rows(conn.conn, query, bind_vars, limit)


def _all_docs_aql(class_name: str, limit: int | None) -> str:
    safe = _arango_safe_collection_name(class_name)
    limit_clause = f"LIMIT {limit}" if limit is not None else ""
    return f"FOR doc IN {safe} {limit_clause} RETURN UNSET(doc, '_id', '_rev')"


def _all_edges_aql(
    source_class: str,
    target_class: str,
    relation_name: str | None,
    collection_name: str | None,
    limit: int | None,
) -> tuple[str, dict[str, Any]]:
    """Every edge of *relation_name* between two collections, with its endpoints.

    Edges of several relations may share a collection, each carrying its
    ``relation``, so a named relation is filtered on.
    """
    coll = collection_name or f"{source_class}_{target_class}_edges"
    safe = _arango_safe_collection_name(coll)
    limit_clause = f"LIMIT {limit}" if limit is not None else ""
    bind_vars: dict[str, Any] = {
        "source": f"{source_class}/",
        "target": f"{target_class}/",
    }
    relation_filter = ""
    if relation_name:
        relation_filter = "FILTER edge.relation == @relation"
        bind_vars["relation"] = relation_name
    query = f"""
        FOR edge IN {safe}
            FILTER STARTS_WITH(edge._from, @source)
            FILTER STARTS_WITH(edge._to, @target)
            {relation_filter}
            {limit_clause}
            LET source = DOCUMENT(edge._from)
            LET target = DOCUMENT(edge._to)
            RETURN {{
                source: UNSET(source, '_id', '_rev'),
                target: UNSET(target, '_id', '_rev'),
                weight: UNSET(edge, '_id', '_key', '_rev', '_from', '_to')
            }}
    """
    return query, bind_vars


def _edge_row(row: dict[str, Any], relation_name: str | None) -> list[dict[str, Any]]:
    """``[source, target, properties]`` of one edge read by :func:`_all_edges_aql`."""
    edge_props = strip_internal_properties(row.get("weight") or {})
    if relation_name and "relation" not in edge_props:
        edge_props["relation"] = relation_name
    return [
        strip_internal_properties(row.get("source") or {}),
        strip_internal_properties(row.get("target") or {}),
        edge_props,
    ]


# Alias for backward compatibility
_json_serializer = json_serializer


def _arango_edge_uniq_weight_keys(
    uniq_weight_fields: Any,
    uniq_weight_collections: Any,
) -> list[str]:
    keys: list[str] = []
    if uniq_weight_fields is not None:
        keys.extend(uniq_weight_fields)
    if uniq_weight_collections is not None:
        keys.extend(uniq_weight_collections)
    return keys


def arango_upsert_edges_query(collection: str, docs_json: str) -> str:
    """AQL writing edge documents that carry their ``_key``.

    A new edge is inserted; a stored one takes the document's attributes, as
    ``UPDATE`` would. Keyed on ``_key``, the write is atomic per edge.
    """
    return (
        f"FOR doc IN {docs_json} INSERT doc INTO {collection} "
        'OPTIONS {overwriteMode: "update"}'
    )


def _arango_edge_anchor_clause(
    anchor_vertex_id: str,
    direction: EdgeDirection,
    to_type: str | None,
    to_vertex_id: str | None,
    bind_vars: dict[str, Any],
) -> str:
    """Build the AQL FILTER anchoring an edge read on one vertex.

    Endpoint filters follow the anchor to the *opposite* end, so ``to_type`` /
    ``to_vertex_id`` keep meaning "the other endpoint" in every direction. The
    edge index covers ``_from`` and ``_to``, so no branch is more expensive.
    The ids go into *bind_vars*, never into the query text.
    """
    bind_vars["anchor"] = anchor_vertex_id
    if to_type:
        bind_vars["far_prefix"] = f"{to_type}/"
    if to_vertex_id is not None:
        bind_vars["far"] = to_vertex_id

    def _branch(anchor_field: str, other_field: str) -> str:
        parts = [f"e.{anchor_field} == @anchor"]
        if to_type:
            # Not LIKE: `_` in a collection name is a LIKE wildcard.
            parts.append(f"STARTS_WITH(e.{other_field}, @far_prefix)")
        if to_vertex_id is not None:
            parts.append(f"e.{other_field} == @far")
        return " && ".join(parts)

    if direction is EdgeDirection.OUT:
        return _branch("_from", "_to")
    if direction is EdgeDirection.IN:
        return _branch("_to", "_from")
    return f"({_branch('_from', '_to')}) || ({_branch('_to', '_from')})"


#: ArangoDB's own numeric collection types, kept because the HTTP API reports
#: these while python-arango's ``collections()`` reports the string form. Testing
#: only the numbers made introspection silently recover *nothing* on every recent
#: driver: no collection matched, so the resulting schema was always empty.
_ARANGO_COLLECTION_TYPES: dict[int, str] = {2: "document", 3: "edge"}


def _arango_collection_kind(raw: Any) -> str | None:
    """Normalise a reported collection type to ``"document"`` / ``"edge"``."""
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return _ARANGO_COLLECTION_TYPES.get(raw)
    if isinstance(raw, str):
        value = raw.strip().lower()
        return value if value in ("document", "edge") else None
    return None


def _arango_safe_collection_name(name: str) -> str:
    """Validate collection name for safe AQL interpolation."""
    import re

    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_\-]*", name):
        raise ValueError(f"Unsafe ArangoDB collection name: {name!r}")
    return name


_AQL_DIRECTIONS = {
    EdgeDirection.OUT: "OUTBOUND",
    EdgeDirection.IN: "INBOUND",
    EdgeDirection.ANY: "ANY",
}


def _one_direction(followed: set[EdgeDirection]) -> EdgeDirection:
    """The direction a collection is walked in: its edges' one direction, or ANY."""
    return next(iter(followed)) if len(followed) == 1 else EdgeDirection.ANY


def _aql_step_direction(
    collection: str, steps: list[tuple[str, str, EdgeDirection]]
) -> str:
    """An AQL condition on a step ``e`` into ``v`` through *collection*.

    The step passes when it is in another collection, or when it matches one of
    *steps*: an edge from the source collection to the target collection,
    followed in its direction (``OUT`` reaches ``v`` at ``e._to``, ``IN`` at
    ``e._from``). Names are checked collection names, so they are written as
    literals.
    """
    alternatives = []
    for source, target, followed in steps:
        parts = [
            f'PARSE_IDENTIFIER(e._from).collection == "{source}"',
            f'PARSE_IDENTIFIER(e._to).collection == "{target}"',
        ]
        if followed is EdgeDirection.OUT:
            parts.append("e._to == v._id")
        elif followed is EdgeDirection.IN:
            parts.append("e._from == v._id")
        alternatives.append("(" + " AND ".join(parts) + ")")
    return f'PARSE_IDENTIFIER(e._id).collection != "{collection}" OR ' + " OR ".join(
        alternatives
    )


def _aql_attribute(name: str) -> str:
    """A backtick-quoted AQL attribute name."""
    return "`" + name.replace("`", "") + "`"


def arango_remove_documents_query(collection: str, match_keys: Sequence[str]) -> str:
    """AQL removing the documents that match a row of ``@rows``; returns their ``_id``."""
    condition = " AND ".join(
        f"doc.{_aql_attribute(key)} == row.{_aql_attribute(key)}" for key in match_keys
    )
    return (
        f"FOR row IN @rows FOR doc IN {collection} FILTER {condition} "
        f"REMOVE doc IN {collection} RETURN OLD._id"
    )


def arango_remove_incident_edges_query(edge_collection: str) -> str:
    """AQL removing the edges of *edge_collection* with an endpoint in ``@ids``."""
    return (
        f"FOR e IN {edge_collection} FILTER e._from IN @ids OR e._to IN @ids "
        f"REMOVE e IN {edge_collection}"
    )


def arango_remove_edges_query(
    edge_collection: str,
    source_collection: str,
    target_collection: str,
    source_keys: Sequence[str],
    target_keys: Sequence[str],
    *,
    with_relation: bool,
) -> str:
    """AQL removing the edges between the endpoint pairs of ``@rows``.

    A row is ``{"s": source keys, "t": target keys}``. With *with_relation*,
    only edges whose ``relation`` is ``@relation``.
    """
    source = " AND ".join(
        f"s.{_aql_attribute(k)} == row.s.{_aql_attribute(k)}" for k in source_keys
    )
    target = " AND ".join(
        f"t.{_aql_attribute(k)} == row.t.{_aql_attribute(k)}" for k in target_keys
    )
    relation = " AND e.relation == @relation" if with_relation else ""
    return (
        f"FOR row IN @rows "
        f"FOR s IN {source_collection} FILTER {source} "
        f"FOR t IN {target_collection} FILTER {target} "
        f"FOR e IN {edge_collection} FILTER e._from == s._id AND e._to == t._id{relation} "
        f"REMOVE e IN {edge_collection}"
    )


def arango_edge_targets_query(
    edge_collection: str,
    source_collection: str,
    source_keys: Sequence[str],
    *,
    with_relation: bool,
) -> str:
    """AQL returning the targets of the edges leaving each source of ``@rows``.

    A row is ``{"i": position, "s": source keys}``; each result is
    ``{"i": position, "t": target keys}``, the keys bound as ``@target_keys``
    and the target collection as ``@target``. With *with_relation*, only edges
    whose ``relation`` is ``@relation``.
    """
    source = " AND ".join(
        f"s.{_aql_attribute(k)} == row.s.{_aql_attribute(k)}" for k in source_keys
    )
    relation = " AND e.relation == @relation" if with_relation else ""
    return (
        f"FOR row IN @rows "
        f"FOR s IN {source_collection} FILTER {source} "
        f"FOR e IN {edge_collection} FILTER e._from == s._id{relation} "
        "FILTER IS_SAME_COLLECTION(@target, e._to) "
        "LET t = DOCUMENT(e._to) FILTER t != null "
        "RETURN {i: row.i, t: KEEP(t, @target_keys)}"
    )


class ArangoConnection(Connection):
    """ArangoDB-specific implementation of the Connection interface.

    This class provides ArangoDB-specific implementations for all database
    operations, including graph management, document operations, and query
    execution. It uses the ArangoDB Python driver for all operations.

    Attributes:
        conn: ArangoDB database connection instance
        flavor: Database type (ARANGO) for expression flavor mapping
    """

    flavor = DBType.ARANGO
    supports_instance_delete = True
    supports_edge_target_read = True
    supports_graph_export = True
    # A migration emitter is registered for this backend
    # (graflo/migrate/executor.py); the other six have none.
    supports_schema_ddl = True
    supports_schema_introspection = True
    supports_bulk_load = True
    # An AQL read takes a maxRuntime the server kills it at.
    supports_query_timeout = True
    #: The guard holds on the anchor and, through ``PRUNE`` and ``FILTER``, on
    #: every vertex and edge of a walk; document reads conjoin it as a filter.
    supports_read_guard = True

    def __init__(self, config: ArangoConfig):
        """Initialize ArangoDB connection.

        Args:
            config: ArangoDB connection configuration containing URL, credentials,
                and database name
        """
        super().__init__()
        # Store config for later use
        self.config = config
        # Validate required config values
        if config.url is None:
            raise ValueError("ArangoDB connection requires a URL to be configured")
        if config.database is None:
            raise ValueError(
                "ArangoDB connection requires a database name to be configured"
            )

        # ArangoDB accepts empty string for password if None
        password = config.password if config.password is not None else ""
        # ArangoDB has default username "root" if None
        username = config.username if config.username is not None else "root"

        # Store client for system operations
        self.client = _arango.ArangoClient(
            hosts=config.url, request_timeout=config.request_timeout
        )
        # Connect to the configured database for regular operations
        self.conn = self.client.db(
            config.database,
            username=username,
            password=password,
        )
        # Store credentials for system operations
        self._username = username
        self._password = password

    def create_database(self, name: str) -> None:
        """Create a new ArangoDB database.

        Database creation/deletion operations must be performed from the _system database.

        Args:
            name: Name of the database to create
        """
        try:
            # Connect to _system database for system operations
            system_db = self.client.db(
                "_system", username=self._username, password=self._password
            )
            if not system_db.has_database(name):
                try:
                    system_db.create_database(name)
                    logger.info(f"Successfully created ArangoDB database '{name}'")
                except Exception as create_error:
                    logger.error(
                        f"Failed to create ArangoDB database '{name}': {create_error}",
                        exc_info=True,
                    )
                    raise
            else:
                logger.debug(f"ArangoDB database '{name}' already exists")
        except Exception as e:
            logger.error(
                f"Error creating ArangoDB database '{name}': {e}",
                exc_info=True,
            )
            raise

    def delete_database(self, name: str) -> None:
        """Delete an ArangoDB database.

        Database creation/deletion operations must be performed from the _system database.

        Args:
            name: Name of the database to delete
        """
        try:
            # Connect to _system database for system operations
            system_db = self.client.db(
                "_system", username=self._username, password=self._password
            )
            if system_db.has_database(name):
                try:
                    system_db.delete_database(name)
                    logger.info(f"Successfully deleted ArangoDB database '{name}'")
                except Exception as delete_error:
                    logger.error(
                        f"Failed to delete ArangoDB database '{name}': {delete_error}",
                        exc_info=True,
                    )
                    raise
            else:
                logger.debug(
                    f"ArangoDB database '{name}' does not exist, skipping deletion"
                )
        except Exception as e:
            logger.error(
                f"Error deleting ArangoDB database '{name}': {e}",
                exc_info=True,
            )
            raise

    def execute(
        self, query: str, bind_vars: dict[str, Any] | None = None, **kwargs: Any
    ) -> Any:
        """Execute an AQL query.

        Args:
            query: AQL query string to execute
            bind_vars: Values the query names as ``@name``
            **kwargs: Additional query parameters

        Returns:
            Cursor: ArangoDB cursor for the query results
        """
        cursor = self.conn.aql.execute(query, bind_vars=bind_vars or None)
        return cursor

    def close(self) -> None:
        """Close the ArangoDB connection."""
        # self.conn.close()

    def _resolve_db_name(self, schema: Schema) -> str:
        db_name = self.config.database
        if not db_name:
            db_name = schema.effective_namespace(DBType.ARANGO)
            self.config.database = db_name
        return db_name

    def _connect_to_database(self, db_name: str) -> None:
        if (
            self.config.database != db_name
            or not hasattr(self, "_db_connected")
            or self._db_connected != db_name
        ):
            self.conn = self.client.db(
                db_name, username=self._username, password=self._password
            )
            self._db_connected = db_name
            logger.debug("Connected to database '%s'", db_name)

    def _database_exists(self, db_name: str) -> bool:
        system_db = self.client.db(
            "_system", username=self._username, password=self._password
        )
        return bool(system_db.has_database(db_name))

    def ensure_target_namespace(self, schema: Schema, *, create: bool) -> None:
        """Ensure the ArangoDB database exists and connect to it."""
        db_name = self._resolve_db_name(schema)
        try:
            if not self._database_exists(db_name):
                if not create:
                    raise NamespaceNotFoundError(
                        f"ArangoDB database '{db_name}' does not exist. "
                        "Create it manually or call with create_namespace=True."
                    )
                logger.info("Database '%s' does not exist, creating it...", db_name)
                system_db = self.client.db(
                    "_system", username=self._username, password=self._password
                )
                system_db.create_database(db_name)
                logger.info("Successfully created database '%s'", db_name)
            self._connect_to_database(db_name)
        except NamespaceNotFoundError:
            raise
        except Exception as e:
            logger.error("Error ensuring database '%s': %s", db_name, e, exc_info=True)
            raise

    def _schema_has_artifacts(self) -> bool:
        graphs_result = self.conn.graphs()
        collections_result = self.conn.collections()
        has_graphs = isinstance(graphs_result, list) and len(graphs_result) > 0
        non_system: list[str] = []
        if isinstance(collections_result, list):
            for c in collections_result:
                if isinstance(c, dict):
                    name_value = c.get("name")
                    if isinstance(name_value, str) and name_value[0] != "_":
                        non_system.append(name_value)
        return has_graphs or len(non_system) > 0

    def apply_target_schema(
        self,
        schema: Schema,
        *,
        recreate: bool,
        create_namespace: bool = True,
    ) -> None:
        """Define collections, graphs, and indexes in the connected database."""
        self.report_edge_direction_support(schema)
        db_name = self._resolve_db_name(schema)
        try:
            if self._schema_has_artifacts() and not recreate:
                raise SchemaExistsError(
                    f"Schema already exists in database '{db_name}'. "
                    "Set recreate_schema=True to replace, or use clear_data=True "
                    "before ingestion."
                )
            if recreate:
                try:
                    self.delete_graph_structure((), (), delete_all=True)
                    logger.debug("Cleaned database '%s' for fresh start", db_name)
                except Exception as clean_error:
                    logger.warning(
                        "Error during recreate for database '%s': %s",
                        db_name,
                        clean_error,
                        exc_info=True,
                    )
            self.define_schema(schema)
            self.define_indexes(schema)
        except SchemaExistsError:
            raise
        except Exception as e:
            logger.error(
                "Error applying schema to database '%s': %s",
                db_name,
                e,
                exc_info=True,
            )
            raise

    def init_db(
        self,
        schema: Schema,
        recreate_schema: bool = False,
        *,
        create_namespace: bool = True,
    ) -> None:
        """Convenience wrapper: ensure database then apply schema."""
        self.ensure_target_namespace(schema, create=create_namespace)
        self.apply_target_schema(
            schema, recreate=recreate_schema, create_namespace=create_namespace
        )

    def clear_data(self, schema: Schema) -> None:
        """Remove all data from collections without dropping the schema.

        Truncates vertex and edge collections that belong to the schema.
        """
        db_schema = schema.resolve_db_aware(DBType.ARANGO)
        vc = db_schema.vertex_config
        for v in vc.vertex_set:
            cname = vc.vertex_dbname(v)
            if self.conn.has_collection(cname):
                self.conn.collection(cname).truncate()
                logger.debug(f"Truncated vertex collection '{cname}'")
        for edge in db_schema.edge_config.values():
            variants = db_schema.edge_config.runtime(edge).physical_variants()
            for variant in variants:
                cname = cast(str | None, variant.get("storage_name"))
                if cname and self.conn.has_collection(cname):
                    self.conn.collection(cname).truncate()
                    logger.debug(f"Truncated edge collection '{cname}'")

    def define_schema(self, schema: Schema, *, identity_indexes: bool = True) -> None:
        """Define ArangoDB collections based on schema.

        Args:
            schema: Schema containing collection definitions
            identity_indexes: Index each new vertex collection on its identity.
        """
        assert_schema_supported(self.flavor, schema)
        self.define_vertex_classes(schema, identity_indexes=identity_indexes)
        self.define_edge_classes(
            list(schema.core_schema.edge_config.values()), schema=schema
        )

    def define_vertex_classes(
        self, schema: Schema, *, identity_indexes: bool = True
    ) -> None:
        """Define vertex collections in ArangoDB.

        Creates vertex collections for both connected and disconnected vertices,
        organizing them into appropriate graphs.

        Args:
            schema: Schema containing vertex definitions
            identity_indexes: Index each new collection on its vertex identity.
        """
        db_schema = schema.resolve_db_aware(DBType.ARANGO)
        vertex_config = db_schema.vertex_config

        def index(vertex: str) -> Index | None:
            return vertex_config.index(vertex) if identity_indexes else None

        disconnected_vertex_collections = (
            set(vertex_config.vertex_set) - db_schema.edge_config.vertices
        )
        for item in db_schema.edge_config.values():
            u, v = item.source, item.target
            gname = db_schema.edge_config.runtime(item).graph_name()
            if not gname:
                logger.warning(
                    f"Edge {item.source} -> {item.target} has no graph_name, skipping"
                )
                continue
            logger.info(f"{item.source}, {item.target}, {gname}")
            if self.conn.has_graph(gname):
                g_result = self.conn.graph(gname)
            else:
                g_result = self.conn.create_graph(gname)

            # Type narrowing: ensure g is a Graph instance
            g: _arango_graph.Graph | None = None
            if isinstance(g_result, _arango_graph.Graph):
                g = g_result
            elif g_result is not None:
                # If it's not a Graph, log warning and skip
                logger.warning(f"Graph {gname} is not a Graph instance, skipping")
                continue

            _ = self.create_collection(vertex_config.vertex_dbname(u), index(u), g)
            _ = self.create_collection(vertex_config.vertex_dbname(v), index(v), g)
        for v in disconnected_vertex_collections:
            _ = self.create_collection(vertex_config.vertex_dbname(v), index(v), None)

    def define_edge_classes(
        self, edges: list[Edge], schema: Schema | None = None
    ) -> None:
        """Define edge classes in ArangoDB.

        Creates edge collections and their definitions in the appropriate graphs.

        Args:
            edges: List of edge configurations to create
            schema: Optional schema used to expand purpose-based physical variants
        """
        db_schema = (
            schema.resolve_db_aware(DBType.ARANGO) if schema is not None else None
        )
        for item in edges:
            variants = (
                db_schema.edge_config.runtime(item).physical_variants()
                if db_schema is not None
                else [
                    {
                        "purpose": None,
                        "storage_name": f"{item.source}_{item.target}_edges",
                        "graph_name": f"{item.source}_{item.target}_edges",
                        "indexes": [],
                    }
                ]
            )
            for variant in variants:
                gname = cast(str | None, variant.get("graph_name"))
                if not gname:
                    logger.warning("Edge has no graph_name, skipping")
                    continue
                if self.conn.has_graph(gname):
                    g_result = self.conn.graph(gname)
                else:
                    g_result = self.conn.create_graph(gname)
                # Type guard: ensure g is a Graph instance
                if not isinstance(g_result, _arango_graph.Graph):
                    logger.warning(f"Graph {gname} is not a Graph instance, skipping")
                    continue
                g = g_result
                collection_name = cast(str | None, variant.get("storage_name"))
                if not collection_name:
                    logger.warning("Edge has no database_name, skipping")
                    continue
                if not g.has_edge_definition(collection_name):
                    if db_schema is None:
                        logger.warning(
                            "DB-aware schema is required, skipping edge definition"
                        )
                        continue
                    runtime = db_schema.edge_config.runtime(item)
                    _ = g.create_edge_definition(
                        edge_collection=collection_name,
                        from_vertex_collections=[runtime.source_storage],
                        to_vertex_collections=[runtime.target_storage],
                    )

    def _add_index(self, general_collection: Any, index: Index) -> Any | None:
        """Add an index to an ArangoDB collection.

        Supports persistent, hash, skiplist, and fulltext indexes.

        Args:
            general_collection: ArangoDB collection to add index to
            index: Index configuration to create

        Returns:
            IndexHandle: Handle to the created index, or None if index type is not supported
        """
        data = index.db_form(DBType.ARANGO)
        ih: Any | None = None
        if index.type == IndexType.PERSISTENT or index.type == IndexType.HASH:
            ih = general_collection.add_index(data)
        elif index.type == IndexType.SKIPLIST:
            ih = general_collection.add_skiplist_index(
                fields=index.fields, unique=index.unique
            )
        elif index.type == IndexType.FULLTEXT:
            ih = general_collection.add_index(
                data={"fields": index.fields, "type": "fulltext"}
            )
        return ih

    def define_vertex_indexes(
        self, vertex_config: VertexConfig, schema: Schema | None = None
    ) -> None:
        """Define indexes for vertex collections.

        Creates indexes for each vertex collection based on the configuration.
        Identity index is created at collection creation; this adds secondary indexes only.

        Args:
            vertex_config: Vertex configuration containing index definitions
        """
        db_vertex = (
            schema.resolve_db_aware(DBType.ARANGO).vertex_config if schema else None
        )
        for c in vertex_config.vertex_set:
            collection_name = db_vertex.vertex_dbname(c) if db_vertex else c
            general_collection = self.conn.collection(collection_name)
            ixs = general_collection.indexes()
            field_combinations: list[tuple[Any, ...]] = []
            if isinstance(ixs, list):
                for ix in ixs:
                    if isinstance(ix, dict):
                        fields_value = ix.get("fields")
                        if isinstance(fields_value, (list, tuple)):
                            field_combinations.append(tuple(fields_value))
            index_list = (
                schema.db_profile.vertex_secondary_indexes(c)
                if schema is not None
                else []
            )
            for index_obj in index_list:
                if tuple(index_obj.fields) not in field_combinations:
                    self._add_index(general_collection, index_obj)

    def define_edge_indexes(
        self, edges: list[Edge], schema: Schema | None = None
    ) -> None:
        """Define indexes for edge collections.

        Creates indexes for each edge collection based on the configuration.

        Args:
            edges: List of edge configurations containing index definitions
        """
        if schema is None:
            logger.warning("Schema required for edge index naming, skipping")
            return
        db_schema = schema.resolve_db_aware(DBType.ARANGO)
        for edge in edges:
            variants = db_schema.edge_config.runtime(edge).physical_variants()
            for variant in variants:
                collection_name = cast(str | None, variant.get("storage_name"))
                if not collection_name:
                    logger.warning("Edge has no database_name, skipping index creation")
                    continue
                general_collection = self.conn.collection(collection_name)
                index_list = cast(list[Index], variant.get("indexes", []))
                for index_obj in index_list:
                    self._add_index(general_collection, index_obj)

    def fetch_indexes(self, db_class_name: str | None = None) -> dict[str, Any]:
        """Fetch all indexes from the database.

        Args:
            db_class_name: Optional collection name to fetch indexes for

        Returns:
            dict: Mapping of collection names to their indexes
        """
        classes: list[Any] = []
        if db_class_name is None:
            classes_result = self.conn.collections()
            if isinstance(classes_result, list):
                classes = classes_result
        elif self.conn.has_collection(db_class_name):
            classes = [self.conn.collection(db_class_name)]

        r: dict[str, Any] = {}
        for cname in classes:
            if isinstance(cname, dict):
                cname_dict = cast(dict[str, Any], cname)
                name_value = cname_dict.get("name")
                if isinstance(name_value, str):
                    c = self.conn.collection(name_value)
                    r[name_value] = c.indexes()
        return r

    def create_collection(
        self,
        db_class_name: str,
        index: None | Index = None,
        g: _arango_graph.Graph | None = None,
    ) -> Any | None:
        """Create a new vertex or edge class (ArangoDB uses collections internally).

        Args:
            db_class_name: Name of the vertex/edge class to create (ArangoDB collection name)
            index: Optional index to create on the class
            g: Optional graph to create the class in

        Returns:
            IndexHandle: Handle to the created index if one was created, None otherwise
        """
        if not self.conn.has_collection(db_class_name):
            if g is not None:
                _ = g.create_vertex_collection(db_class_name)
            else:
                self.conn.create_collection(db_class_name)
            general_collection = self.conn.collection(db_class_name)
            if index is not None and index.fields != ["_key"]:
                ih = self._add_index(general_collection, index)
                return ih
            else:
                return None

    def delete_graph_structure(
        self,
        vertex_types: tuple[str, ...] | list[str] = (),
        graph_names: tuple[str, ...] | list[str] = (),
        delete_all: bool = False,
    ) -> None:
        """Delete graph structure (vertex/edge classes and graphs) from ArangoDB.

        In ArangoDB:
        - Collections (internal): Container for vertices (vertex collections) and edges (edge collections)
        - Graphs: Named graphs that connect vertex and edge collections

        Args:
            vertex_types: Vertex/edge class names to delete (ArangoDB collection names)
            graph_names: Graph names to delete
            delete_all: If True, delete all non-system vertex/edge classes and graphs
        """

        def _graph_name(graph_item: Any) -> str | None:
            if not isinstance(graph_item, dict):
                return None
            graph_dict = cast(dict[str, Any], graph_item)
            for key in ("name", "_key"):
                value = graph_dict.get(key)
                if isinstance(value, str) and value:
                    return value
            return None

        cnames: list[str] = list(vertex_types)
        gnames: list[str] = list(graph_names)
        logger.info("vertex/edge classes (non system, ArangoDB collections):")
        collections_result = self.conn.collections()
        if isinstance(collections_result, list):
            filtered_collections: list[dict[str, Any]] = []
            for c in collections_result:
                if isinstance(c, dict):
                    name_value = c.get("name")
                    if isinstance(name_value, str) and name_value[0] != "_":
                        filtered_collections.append(c)
            logger.info(filtered_collections)
        else:
            logger.info([])

        if delete_all:
            collections_result = self.conn.collections()
            graphs_result = self.conn.graphs()
            cnames = []
            if isinstance(collections_result, list):
                for c in collections_result:
                    if isinstance(c, dict):
                        name_value = c.get("name")
                        if isinstance(name_value, str) and name_value[0] != "_":
                            cnames.append(name_value)
            gnames = []
            if isinstance(graphs_result, list):
                for g in graphs_result:
                    name_value = _graph_name(g)
                    if name_value is not None:
                        gnames.append(name_value)

        # Delete graphs first. Retry because graph metadata can be stale after deletes.
        for _ in range(3):
            deleted_any = False
            for gn in gnames:
                if self.conn.has_graph(gn):
                    self.conn.delete_graph(gn)
                    deleted_any = True
            if not deleted_any:
                break
            # Refresh remaining graph names before next pass.
            refreshed_graphs = self.conn.graphs()
            gnames = []
            if isinstance(refreshed_graphs, list):
                for g in refreshed_graphs:
                    name_value = _graph_name(g)
                    if name_value is not None:
                        gnames.append(name_value)

        logger.info("graphs (after delete operation):")
        logger.info(self.conn.graphs())

        # Delete collections. If any collection is still attached to a graph,
        # remove graphs again and retry once.
        for attempt in range(2):
            blocked = False
            for cn in cnames:
                if not self.conn.has_collection(cn):
                    continue
                try:
                    self.conn.delete_collection(cn)
                except Exception as e:
                    if "ERR 1942" in str(e) and attempt == 0:
                        blocked = True
                        continue
                    raise
            if not blocked:
                break
            refreshed_graphs = self.conn.graphs()
            if isinstance(refreshed_graphs, list):
                for g in refreshed_graphs:
                    gn = _graph_name(g)
                    if gn is not None and self.conn.has_graph(gn):
                        self.conn.delete_graph(gn)

        logger.info(
            "vertex/edge classes (after delete operation, ArangoDB collections):"
        )
        collections_result = self.conn.collections()
        if isinstance(collections_result, list):
            collection_names: list[str] = []
            for c in collections_result:
                if isinstance(c, dict):
                    name_value = c.get("name")
                    if isinstance(name_value, str) and name_value[0] != "_":
                        collection_names.append(name_value)
            logger.info(collection_names)
        else:
            logger.info([])

        logger.info("graphs:")
        logger.info(self.conn.graphs())

    def get_collections(self) -> list[dict[str, Any]]:
        """Get all vertex and edge classes in the database (ArangoDB collections).

        Returns:
            list: List of class information dictionaries (ArangoDB collection info)
        """
        result = self.conn.collections()
        if isinstance(result, list):
            return [item if isinstance(item, dict) else {} for item in result]
        return []

    def upsert_docs_batch(
        self,
        docs: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...] = (),
        **kwargs: Any,
    ) -> None:
        """Upsert a batch of documents using AQL.

        Documents are matched on *match_keys*; each gets the ``_key`` those
        values determine (:func:`graflo.db.arango.keys.vertex_key`), so edges
        can name it without a lookup.

        Args:
            docs: List of documents to upsert
            class_name: Collection name to upsert into
            match_keys: Keys to match for upsert operation
            **kwargs: Additional options:
                - dry: If True, don't execute the query
                - update_keys: Keys to update on match
                - filter_uniques: If True, filter duplicate documents
        """
        dry = kwargs.pop("dry", False)
        update_keys = kwargs.pop("update_keys", None)
        filter_uniques = kwargs.pop("filter_uniques", True)

        if not docs:
            return
        if filter_uniques:
            docs = pick_unique_dict(docs)
        docs = vertex_documents(docs, match_keys, strict=False)
        docs_json = json.dumps(docs, default=json_serializer)
        if not match_keys:
            upsert_clause = ""
            update_clause = ""
        else:
            upsert_clause = ", ".join([f'"{k}": doc.{k}' for k in match_keys])
            upsert_clause = f"UPSERT {{{upsert_clause}}}"

            if isinstance(update_keys, list):
                update_clause = ", ".join([f'"{k}": doc.{k}' for k in update_keys])
                update_clause = f"{{{update_clause}}}"
            elif update_keys == "doc":
                update_clause = "doc"
            else:
                update_clause = "{}"
            update_clause = f"UPDATE {update_clause}"

        options = "OPTIONS {ignoreErrors: true}"

        q_update = f"""FOR doc in {docs_json}
                            {upsert_clause}
                            INSERT doc
                            {update_clause}
                                IN {class_name} {options}"""
        if not dry:
            self.execute(q_update)

    def insert_edges_batch(
        self,
        docs_edges: list[list[dict[str, Any]]] | list[Any] | None,
        source_class: str,
        target_class: str,
        relation_name: str,
        match_keys_source: tuple[str, ...] = ("_key",),
        match_keys_target: tuple[str, ...] = ("_key",),
        filter_uniques: bool = True,
        head: int | None = None,
        **kwargs: Any,
    ) -> None:
        """Upsert a batch of edges on their ``_key``.

        An edge is its endpoints, relation and identity fields, digested into
        its ``_key``; a row with the same identity updates the edge's other
        properties. ``_from`` and ``_to`` are built from the endpoints' match
        key values, so no vertex is looked up and an absent endpoint is not
        checked. Rows missing an endpoint value are dropped.

        Args:
            docs_edges: ``[source_doc, target_doc, props]`` rows
            source_class: Source vertex collection
            target_class: Target vertex collection
            relation_name: Relation stored on each edge, if any
            match_keys_source: The source's identity fields, in identity order
            match_keys_target: The target's identity fields, in identity order
            filter_uniques: If True, filter duplicate rows
            head: Optional limit on number of edges to insert
            **kwargs: Additional options:
                - dry: If True, don't execute the query
                - collection_name: Edge collection name (defaults to {source_class}_{target_class}_edges if not provided)
                - uniq_weight_fields: The edge's identity fields (parallel edges)
                - uniq_weight_collections: Extra identity fields (legacy; list of names)
                - relationship_merge_properties: Ignored (Cypher backends only)
        """
        opts = consume_insert_edges_kwargs(kwargs)
        collection_name = opts.collection_name or f"{source_class}_{target_class}_edges"

        if not isinstance(docs_edges, list):
            return
        if head is not None:
            docs_edges = docs_edges[:head]
        if filter_uniques:
            docs_edges = pick_unique_dict(docs_edges)
        docs = edge_documents(
            docs_edges,
            source_class,
            target_class,
            match_keys_source,
            match_keys_target,
            relation_name,
            _arango_edge_uniq_weight_keys(
                opts.uniq_weight_fields, opts.uniq_weight_collections
            ),
            strict=False,
            fuse=True,
        )
        if not docs or opts.dry:
            return
        self.execute(
            arango_upsert_edges_query(
                collection_name, json.dumps(docs, default=json_serializer)
            )
        )

    # -- bulk load ---------------------------------------------------------------

    def bulk_begin(
        self,
        schema: Schema,
        cfg: BulkConfig,
        *,
        recreate: bool = False,
        resume: bool = False,
    ) -> BulkPlan:
        """Guard the first write and create the collections, without their indexes.

        Identity and secondary indexes are built by :meth:`bulk_finish`; the
        primary index on ``_key`` is all an import needs.

        Raises:
            SchemaExistsError: The database holds collections or graphs and
                neither *recreate* nor *resume* is set.
        """
        assert_schema_supported(self.flavor, schema)
        self.report_edge_direction_support(schema)
        self.ensure_target_namespace(schema, create=True)
        if not resume:
            if recreate:
                self.delete_graph_structure((), (), delete_all=True)
            elif self._schema_has_artifacts():
                raise SchemaExistsError(
                    f"Schema already exists in database "
                    f"'{self._resolve_db_name(schema)}'. Set recreate_schema=True "
                    "to replace it."
                )
        self.define_schema(schema, identity_indexes=False)
        return BulkPlan()

    def bulk_write_vertices(self, schema: Schema, chunk: BulkVertexChunk) -> None:
        """Import the chunk's documents, each under the ``_key`` its identity gives."""
        docs = vertex_documents(chunk.rows, chunk.match_keys, strict=True)
        self._bulk_import(chunk.class_name, docs, replay=chunk.replay)

    def bulk_prepare_edges(self, schema: Schema) -> None:
        """Nothing: edges carry ``_from`` and ``_to`` built from endpoint keys."""

    def bulk_write_edges(self, schema: Schema, chunk: BulkEdgeChunk) -> None:
        """Import the chunk's edges, each under the ``_key`` its identity gives."""
        docs = edge_documents(
            chunk.rows,
            chunk.source_class,
            chunk.target_class,
            chunk.match_keys_source,
            chunk.match_keys_target,
            chunk.relation_name,
            chunk.merge_properties,
            strict=True,
            fuse=False,
        )
        collection = (
            chunk.collection_name or f"{chunk.source_class}_{chunk.target_class}_edges"
        )
        self._bulk_import(collection, docs, replay=chunk.replay)

    def bulk_finish(self, schema: Schema) -> BulkCounts:
        """Build the identity and secondary indexes; count what the database holds."""
        vc = schema.resolve_db_aware(DBType.ARANGO).vertex_config
        for vertex in vc.vertex_set:
            index = vc.index(vertex)
            if index.fields and index.fields != ["_key"]:
                # Idempotent: ArangoDB returns an index that already exists.
                self._add_index(self.conn.collection(vc.vertex_dbname(vertex)), index)
        self.define_indexes(schema)
        vertices = {
            vc.vertex_dbname(vertex): int(
                cast(int, self.conn.collection(vc.vertex_dbname(vertex)).count())
            )
            for vertex in vc.vertex_set
        }
        edges: dict[StoredEdgeId, int] = {}
        for collection, stored in edge_collections(schema).items():
            if len(stored) == 1 and stored[0][1] is not None:
                count = cast(int, self.conn.collection(collection).count())
                edges[stored[0]] = edges.get(stored[0], 0) + int(count)
                continue
            # Several edges, or a relation set per row, share the collection.
            query = edge_count_query(_arango_safe_collection_name(collection))
            for source, relation, target, n in get_data_from_cursor(
                self.execute(query)
            ):
                key = (source, relation, target)
                edges[key] = edges.get(key, 0) + int(n)
        return BulkCounts(vertices=vertices, edges=edges)

    def _bulk_import(
        self, collection: str, docs: list[dict[str, Any]], *, replay: bool
    ) -> None:
        """POST *docs* to ``/_api/import`` as JSON Lines, a few MiB per request.

        Raises:
            ArangoImportError: A request did not store every document it sent.
        """
        for body, sent in import_bodies(docs):
            request = _arango_request.Request(
                method="post",
                endpoint="/_api/import",
                params=import_params(collection),
                data=body,
                write=collection,
            )
            response = self.conn.conn.send_request(request)
            if not response.is_success:
                raise ArangoImportError(
                    f"import into {collection}: HTTP {response.status_code} "
                    f"{response.error_message or response.body}"
                )
            check_import(response.body, sent=sent, replay=replay, collection=collection)

    def insert_return_batch(self, docs: list[dict[str, Any]], class_name: str) -> str:
        """Insert documents and return the AQL query string.

        Note: ArangoDB-specific behavior - returns query string instead of executing.
        This allows for deferred execution and is used by caster.py and tests.

        Args:
            docs: Documents to insert
            class_name: Collection to insert into

        Returns:
            str: AQL query string for the operation (can be executed with execute())
        """
        docs_str = json.dumps(docs, default=json_serializer)
        query0 = f"""FOR doc in {docs_str}
              INSERT doc
              INTO {class_name}
              LET inserted = NEW
              RETURN {{_key: inserted._key}}
        """
        return query0

    def _edge_collection_names(self) -> list[str]:
        """Every non-system edge collection of the database."""
        names: list[str] = []
        collections = self.conn.collections()
        if not isinstance(collections, list):
            return names
        for collection in collections:
            if not isinstance(collection, dict):
                continue
            name = collection.get("name")
            if (
                isinstance(name, str)
                and not name.startswith("_")
                and _arango_collection_kind(collection.get("type")) == "edge"
            ):
                names.append(name)
        return names

    def delete_vertices(
        self,
        class_name: str,
        key_docs: list[dict[str, Any]],
        match_keys: tuple[str, ...],
        *,
        chunk_size: int = DEFAULT_DELETE_CHUNK_SIZE,
    ) -> None:
        """Remove documents and every edge, in any edge collection, that touches them."""
        rows = deletable_docs(key_docs, match_keys)
        if not rows:
            return
        edge_collections = self._edge_collection_names()
        collection = _arango_safe_collection_name(class_name)
        for start in range(0, len(rows), chunk_size):
            removed = list(
                get_data_from_cursor(
                    self.conn.aql.execute(
                        arango_remove_documents_query(collection, match_keys),
                        bind_vars={"rows": rows[start : start + chunk_size]},
                    )
                )
            )
            if not removed:
                continue
            for edges in edge_collections:
                self.conn.aql.execute(
                    arango_remove_incident_edges_query(
                        _arango_safe_collection_name(edges)
                    ),
                    bind_vars={"ids": removed},
                )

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
        """Remove edges between endpoint pairs, located by their keys."""
        pairs = deletable_endpoints(endpoints, match_keys_source, match_keys_target)
        if not pairs:
            return
        query = arango_remove_edges_query(
            _arango_safe_collection_name(
                collection_name or f"{source_class}_{target_class}_edges"
            ),
            _arango_safe_collection_name(source_class),
            _arango_safe_collection_name(target_class),
            match_keys_source,
            match_keys_target,
            with_relation=relation_name is not None,
        )
        rows = [{"s": source, "t": target} for source, target in pairs]
        for start in range(0, len(rows), chunk_size):
            bind_vars: dict[str, Any] = {"rows": rows[start : start + chunk_size]}
            if relation_name is not None:
                bind_vars["relation"] = relation_name
            self.conn.aql.execute(query, bind_vars=bind_vars)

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
        """The stored targets of each source's edges, located by their keys."""
        rows = [
            {"i": position, "s": keyed[0]}
            for position, doc in enumerate(sources)
            if (keyed := deletable_docs([doc], match_keys_source))
        ]
        found: dict[int, list[dict[str, Any]]] = {}
        if not rows or not match_keys_source or not match_keys_target:
            return found
        target = _arango_safe_collection_name(target_class)
        query = arango_edge_targets_query(
            _arango_safe_collection_name(
                collection_name or f"{source_class}_{target_class}_edges"
            ),
            _arango_safe_collection_name(source_class),
            match_keys_source,
            with_relation=relation_name is not None,
        )
        for start in range(0, len(rows), chunk_size):
            bind_vars: dict[str, Any] = {
                "rows": rows[start : start + chunk_size],
                "target": target,
                "target_keys": list(match_keys_target),
            }
            if relation_name is not None:
                bind_vars["relation"] = relation_name
            for item in get_data_from_cursor(self.execute(query, bind_vars=bind_vars)):
                found.setdefault(int(item["i"]), []).append(item["t"])
        return found

    def fetch_present_documents(
        self,
        batch: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...],
        keep_keys: list[str] | tuple[str, ...] | None = None,
        flatten: bool = False,
        filters: None | FilterExpression | list[Any] | dict[str, Any] = None,
    ) -> list[dict[str, Any]] | dict[int, list[dict[str, Any]]]:
        """Fetch documents that exist in the database.

        Args:
            batch: Batch of documents to check
            class_name: Collection to check in
            match_keys: Keys to match documents
            keep_keys: Keys to keep in result
            flatten: If True, flatten the result into a list
            filters: Additional query filters

        Returns:
            list | dict: Documents that exist in the database, either as a
                flat list or a dictionary mapping batch indices to documents
        """
        q0, bind_vars = fetch_fields_query(
            collection_name=class_name,
            docs=batch,
            match_keys=match_keys,
            keep_keys=keep_keys,
            filters=filters,
        )
        # {"__i": i, "_group": [doc]}
        cursor = self.execute(q0, bind_vars=bind_vars)

        if flatten:
            rdata = []
            for item in get_data_from_cursor(cursor):
                group = item.pop("_group", [])
                rdata += [sub_item for sub_item in group]
            return rdata
        else:
            rdata_dict: dict[int, list[dict[str, Any]]] = {}
            for item in get_data_from_cursor(cursor):
                __i = item.pop("__i")
                group = item.pop("_group", [])
                rdata_dict[__i] = group
            return rdata_dict

    def fetch_docs(
        self,
        class_name: str,
        filters: None | FilterExpression | list[Any] | dict[str, Any] = None,
        limit: int | None = None,
        return_keys: list[str] | None = None,
        unset_keys: list[str] | None = None,
        *,
        timeout_s: float | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """Fetch documents from a collection.

        Args:
            class_name: Collection to fetch from
            filters: Query filters
            limit: Maximum number of documents to return
            return_keys: Keys to return
            unset_keys: Keys to unset
            timeout_s: ``maxRuntime`` of the query; ``None`` for none.

        Returns:
            list: Fetched documents
        """
        params = BoundParams(ExpressionFlavor.AQL)
        filter_clause = render_filters(filters, doc_name="d", params=params)

        if return_keys is None:
            if unset_keys is None:
                return_clause = "d"
            else:
                tmp_clause = ", ".join([f'"{item}"' for item in unset_keys])
                return_clause = f"UNSET(d, {tmp_clause})"
        else:
            if unset_keys is None:
                tmp_clause = ", ".join([f'"{item}"' for item in return_keys])
                return_clause = f"KEEP(d, {tmp_clause})"
            else:
                raise ValueError("both return_keys and unset_keys are set")

        if limit is not None and isinstance(limit, int):
            limit_clause = f"LIMIT {limit}"
        else:
            limit_clause = ""

        q = (
            f"FOR d in {class_name}"
            f"  {filter_clause}"
            f"  {limit_clause}"
            f"  RETURN {return_clause}"
        )
        return _aql_rows(self, q, params.values, timeout_s)

    def fetch_edges(
        self,
        from_type: str,
        from_id: str,
        edge_type: str | None = None,
        to_type: str | None = None,
        to_id: str | None = None,
        filters: list[Any] | dict[str, Any] | FilterExpression | None = None,
        limit: int | None = None,
        return_keys: list[str] | None = None,
        unset_keys: list[str] | None = None,
        direction: EdgeDirection = EdgeDirection.OUT,
        *,
        timeout_s: float | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """Fetch edges from ArangoDB using AQL.

        Reverse lookup is free here: an edge collection's edge index covers
        ``_from`` *and* ``_to``, so ``IN`` and ``ANY`` cost the same as ``OUT``.

        Args:
            from_type: Anchor vertex collection name
            from_id: Anchor vertex ID (can be _key or _id)
            edge_type: Optional edge collection name to filter by
            to_type: Optional collection of the other endpoint
            to_id: Optional ID of the other endpoint
            filters: Additional query filters
            limit: Maximum number of edges to return
            return_keys: Keys to return (projection)
            unset_keys: Keys to exclude (projection)
            direction: Orientations to follow from the anchor
            timeout_s: ``maxRuntime`` of the query; ``None`` for none.
            **kwargs: Additional parameters

        Returns:
            list: List of fetched edges
        """
        # Convert from_id to _id format if needed
        if not from_id.startswith(from_type):
            # Assume it's a _key, convert to _id
            from_vertex_id = f"{from_type}/{from_id}"
        else:
            from_vertex_id = from_id

        # Build AQL query to fetch edges
        # Start with basic edge traversal
        if edge_type:
            edge_collection = edge_type
        else:
            # If no edge_type specified, we need to search all edge collections
            # This is a simplified version - in practice you might want to list all edge collections
            raise ValueError("edge_type is required for ArangoDB edge fetching")

        params = BoundParams(ExpressionFlavor.AQL)
        # Already a `FILTER ...` clause, or empty.
        filter_clause = render_filters(filters, doc_name="e", params=params)

        to_vertex_id: str | None = None
        if to_id and to_type:
            to_vertex_id = to_id if to_id.startswith(to_type) else f"{to_type}/{to_id}"

        bind_vars: dict[str, Any] = {}
        anchor_clause = _arango_edge_anchor_clause(
            from_vertex_id, direction, to_type, to_vertex_id, bind_vars
        )
        bind_vars.update(params.values)

        query = f"""
            FOR e IN {edge_collection}
                FILTER {anchor_clause}
                {filter_clause}
                {f"LIMIT {limit}" if limit else ""}
                RETURN e
        """

        result = list(_aql_rows(self, query, bind_vars, timeout_s))

        # Apply projection
        if return_keys is not None:
            result = [
                {k: doc.get(k) for k in return_keys if k in doc} for doc in result
            ]
        elif unset_keys is not None:
            result = [
                {k: v for k, v in doc.items() if k not in unset_keys} for doc in result
            ]

        return result

    def _aggregate(
        self,
        class_name: str,
        aggregation_function: AggregationType,
        discriminant: str | None = None,
        aggregated_field: str | None = None,
        filters: None | FilterExpression | list[Any] | dict[str, Any] = None,
        *,
        timeout_s: float | None = None,
    ) -> Any:
        """Aggregate over a collection; the result is shaped as in :mod:`graflo.db.aggregation`.

        Args:
            class_name: Collection to aggregate
            aggregation_function: Type of aggregation to perform
            discriminant: Field to group by
            aggregated_field: Field to aggregate. Required for everything but COUNT.
            filters: Query filters
            timeout_s: ``maxRuntime`` of the query; ``None`` for none.

        Raises:
            ValueError: If *aggregated_field* is missing where it is required.
        """
        function = check_aggregation(aggregation_function, aggregated_field)
        params = BoundParams(ExpressionFlavor.AQL)
        filter_clause = render_filters(filters, doc_name="doc", params=params)

        collect = "COLLECT"
        if discriminant is not None:
            collect += f" group_key = doc[{params.bind(discriminant)}]"
        if function == AggregationType.COUNT:
            collect += " WITH COUNT INTO agg_value"
        else:
            field = params.bind(aggregated_field)
            collect += f" AGGREGATE agg_value = {function.value}(doc[{field}])"
        key = "group_key" if discriminant is not None else "null"

        q = f"""FOR doc IN {class_name}
                    {filter_clause}
                    {collect}
                    RETURN [{key}, agg_value]"""

        rows = _aql_rows(self, q, params.values, timeout_s)
        return aggregation_result(
            function,
            [(row[0], row[1]) for row in rows],
            grouped=discriminant is not None,
        )

    def keep_absent_documents(
        self,
        batch: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...],
        keep_keys: list[str] | tuple[str, ...] | None = None,
        filters: None | FilterExpression | list[Any] | dict[str, Any] = None,
    ) -> list[dict[str, Any]]:
        """Keep documents that don't exist in the database.

        Args:
            batch: Batch of documents to check
            class_name: Collection to check in
            match_keys: Keys to match documents
            keep_keys: Keys to keep in result
            filters: Additional query filters

        Returns:
            list: Documents that don't exist in the database
        """
        present_docs_keys = self.fetch_present_documents(
            batch=batch,
            class_name=class_name,
            match_keys=match_keys,
            keep_keys=keep_keys,
            flatten=False,
            filters=filters,
        )

        if not isinstance(present_docs_keys, dict):
            raise TypeError(f"expected dict, got {type(present_docs_keys).__name__}")

        if any(len(v) > 1 for v in present_docs_keys.values()):
            logger.warning(
                "fetch_present_documents returned multiple docs per filtering condition"
            )

        absent_indices = sorted(set(range(len(batch))) - set(present_docs_keys.keys()))
        batch_absent = [batch[j] for j in absent_indices]
        return batch_absent

    def update_to_numeric(self, collection_name: str, field: str) -> str:
        """Update a field to numeric type in all documents.

        Args:
            collection_name: Vertex/edge class name to update (ArangoDB collection name)
            field: Field to convert to numeric

        Returns:
            str: AQL query string for the operation
        """
        s1 = f"FOR p IN {collection_name} FILTER p.{field} update p with {{"
        s2 = f"{field}: TO_NUMBER(p.{field}) "
        s3 = f"}} in {collection_name}"
        q0 = s1 + s2 + s3
        return q0

    def introspect_graph_schema(
        self,
        schema_name: str | None = None,
        *,
        sample_limit: int = 100,
    ) -> Schema:
        """Infer a graflo Schema from ArangoDB via collection sampling."""
        resolved_name = schema_name or self.config.database or "arango"
        collections = self.get_collections()
        vertex_collections: list[str] = []
        edge_collections: list[str] = []
        for coll in collections:
            name = coll.get("name")
            if not name or name.startswith("_"):
                continue
            kind = _arango_collection_kind(coll.get("type"))
            if kind == "edge":
                edge_collections.append(name)
            elif kind == "document":
                vertex_collections.append(name)

        vertices: list[GraphVertexIntrospection] = []
        for coll_name in vertex_collections:
            safe = _arango_safe_collection_name(coll_name)
            props_query = f"""
                FOR doc IN {safe}
                    LIMIT {sample_limit}
                    FOR key IN ATTRIBUTES(doc)
                        FILTER key NOT IN ['_id', '_key', '_rev']
                        RETURN DISTINCT key
            """
            prop_rows = get_data_from_cursor(self.execute(props_query))
            properties = [row for row in prop_rows if isinstance(row, str)]
            vertices.append(
                GraphVertexIntrospection(
                    name=coll_name,
                    properties=properties,
                    identity=infer_identity_fields(properties),
                )
            )

        edges: list[GraphEdgeIntrospection] = []
        for coll_name in edge_collections:
            safe = _arango_safe_collection_name(coll_name)
            pattern_query = f"""
                FOR edge IN {safe}
                    LIMIT {sample_limit}
                    COLLECT source = SPLIT(edge._from, '/')[0],
                            target = SPLIT(edge._to, '/')[0]
                    RETURN {{ source, target }}
            """
            pattern_rows = get_data_from_cursor(self.execute(pattern_query))
            edge_props_query = f"""
                FOR edge IN {safe}
                    LIMIT {sample_limit}
                    FOR key IN ATTRIBUTES(edge)
                        FILTER key NOT IN ['_id', '_key', '_rev', '_from', '_to']
                        RETURN DISTINCT key
            """
            edge_prop_rows = get_data_from_cursor(self.execute(edge_props_query))
            edge_properties = [row for row in edge_prop_rows if isinstance(row, str)]
            relation: str | None = None
            if "relation" in edge_properties:
                relation = "relation"
            seen_pairs: set[tuple[str, str]] = set()
            for row in pattern_rows:
                if not isinstance(row, dict):
                    continue
                source = row.get("source")
                target = row.get("target")
                if not source or not target:
                    continue
                pair = (source, target)
                if pair in seen_pairs:
                    continue
                seen_pairs.add(pair)
                edges.append(
                    GraphEdgeIntrospection(
                        source=source,
                        target=target,
                        relation=relation,
                        properties=edge_properties,
                        collection_name=coll_name,
                    )
                )

        introspection = GraphIntrospectionResult(
            name=resolved_name,
            vertices=vertices,
            edges=edges,
        )
        return GraphSchemaInferencer(db_flavor=DBType.ARANGO).infer_schema(
            introspection, schema_name=resolved_name
        )

    def _graph_neighbors(
        self,
        vertex_type: str,
        key: str | dict[str, Any],
        *,
        hops: int = 1,
        direction: EdgeDirection = EdgeDirection.OUT,
        edge_types: Sequence[str] | None = None,
        filters: Any | None = None,
        limit: int | None = None,
        schema: Schema | None = None,
        guard: FilterExpression | None = None,
        timeout_s: float | None = None,
    ) -> GraphContainer:
        """Bounded neighbourhood via AQL ``FOR v, e IN 1..k``.

        Native rather than composed from :meth:`fetch_edges`, because that method
        anchors on a document ``_id`` (``collection/key``) while callers hold a
        *logical* identity. Resolving the anchor inside the traversal query keeps
        Arango's internal key out of the agent-facing contract entirely.

        Returns the reached vertices and the edges of the paths that reached
        them, shaped as the default walk returns them: edge rows by edge id,
        their ends under ``source`` and ``target``, at most *limit* of each.
        The one query runs under ``maxRuntime`` *timeout_s*, if set.

        *filters* hold on every edge of a path, and *guard* on the anchor and
        every vertex and edge of it: a step that fails is pruned, so nothing
        is reached through it, and filtered, so it is not reached itself.
        """
        from graflo.architecture.graph_types import EdgeId
        from graflo.architecture.schema.edge_direction import reversed_direction
        from graflo.db.traversal import (
            _edge_direction_for,
            _row_marker,
            _vertex_identity_value,
            check_anchor_fields,
            edge_query_name,
            select_edges,
        )

        if hops < 1:
            raise ValueError(f"hops must be >= 1, got {hops}")
        if schema is None:
            raise ValueError(
                "graph_neighbors requires a schema: logical vertex and relation "
                "names cannot be resolved to storage names without one"
            )
        if vertex_type not in schema.core_schema.vertex_config.vertex_set:
            raise ValueError(
                f"Unknown vertex type {vertex_type!r}; declared: "
                f"{sorted(schema.core_schema.vertex_config.vertex_set)}"
            )

        db_aware = schema.resolve_db_aware(DBType.ARANGO)
        anchor_collection = _arango_safe_collection_name(
            db_aware.vertex_config.vertex_dbname(vertex_type)
        )
        identity_fields = db_aware.vertex_config.identity_fields(vertex_type)
        # The anchor's field names and values travel as bind parameters, and a
        # field name must be one the schema declares: both arrive with the
        # request, so neither may become query text.
        if isinstance(key, dict):
            anchor_fields = list(key.items())
            check_anchor_fields(schema, db_aware, vertex_type, key)
        else:
            anchor_fields = [(identity_fields[0] if identity_fields else "_key", key)]
        bind_vars: dict[str, Any] = {}
        clauses: list[str] = []
        for position, (field, value) in enumerate(anchor_fields):
            bind_vars[f"field{position}"] = field
            bind_vars[f"value{position}"] = value
            clauses.append(f"doc.@field{position} == @value{position}")
        params = BoundParams(ExpressionFlavor.AQL)
        edge_conditions: list[str] = []
        vertex_conditions: list[str] = []
        if filters is not None:
            from graflo.filter.onto import parse_filter_expression

            edge_filter = parse_filter_expression(filters)
            edge_conditions.append(
                str(edge_filter(doc_name="e", kind=ExpressionFlavor.AQL, params=params))
            )
        if guard is not None:
            edge_conditions.append(
                str(guard(doc_name="e", kind=ExpressionFlavor.AQL, params=params))
            )
            vertex_conditions.append(
                str(guard(doc_name="v", kind=ExpressionFlavor.AQL, params=params))
            )
            clauses.append(
                str(guard(doc_name="doc", kind=ExpressionFlavor.AQL, params=params))
            )
        bind_vars.update(params.values)
        anchor_filter = " AND ".join(clauses)

        # Every selected relation, not only those touching the anchor type: a
        # walk of more than one hop crosses relations (work_order -> machine <-
        # line <- product), and a traversal restricted to the anchor's own edge
        # collections stops at the first hop. Direction is decided per edge, as
        # in the default walk: an undirected edge is followed both ways, and a
        # relation read through its declared inverse from the other end.
        steps: list[tuple[str, Edge, str | None, EdgeDirection]] = []
        for edge, read_as in select_edges(schema, edge_types):
            name = edge_query_name(db_aware, edge, DBType.ARANGO)
            if name is None:
                continue
            followed = _edge_direction_for(
                edge, direction if read_as is None else reversed_direction(direction)
            )
            steps.append((_arango_safe_collection_name(name), edge, read_as, followed))
        if not steps:
            return GraphContainer()
        # A walked edge is matched back to the selected edges by its collection
        # and the collections of its two ends; one stored edge read under two
        # names is reported under both.
        by_collection_ends: dict[
            tuple[str, str, str], list[tuple[Edge, str | None]]
        ] = {}
        followed_in: dict[str, set[EdgeDirection]] = {}
        for collection, edge, read_as, followed in steps:
            by_collection_ends.setdefault(
                (collection, edge.source, edge.target), []
            ).append((edge, read_as))
            followed_in.setdefault(collection, set()).add(followed)
        traversed = ", ".join(
            f"{_AQL_DIRECTIONS[_one_direction(followed)]} {collection}"
            for collection, followed in followed_in.items()
        )
        # A collection whose edges are followed in different directions is
        # walked both ways, so each step through it must match one of them.
        for collection, followed in followed_in.items():
            if len(followed) > 1:
                edge_conditions.append(
                    _aql_step_direction(
                        collection,
                        [
                            (
                                _arango_safe_collection_name(
                                    db_aware.vertex_config.vertex_dbname(edge.source)
                                ),
                                _arango_safe_collection_name(
                                    db_aware.vertex_config.vertex_dbname(edge.target)
                                ),
                                step,
                            )
                            for name, edge, _read_as, step in steps
                            if name == collection
                        ],
                    )
                )

        # Rendered before the query runs: a condition that cannot be written
        # fails the read rather than narrowing it silently.
        step_ok = " AND ".join(
            [f"({c})" for c in vertex_conditions]
            + [f"(e == null OR ({c}))" for c in edge_conditions]
        )
        step_clauses = (
            f"PRUNE NOT ({step_ok})\n                    FILTER {step_ok}"
            if step_ok
            else ""
        )
        limit_clause = f"LIMIT {int(limit)}" if limit is not None else ""
        # One row per reached vertex, so a cycle that reaches it by several paths
        # counts once against LIMIT; its edges are those of every such path.
        query = f"""
            FOR doc IN {anchor_collection}
                FILTER {anchor_filter}
                LIMIT 1
                FOR v, e, p IN 1..{int(hops)} ANY doc {traversed}
                    {step_clauses}
                    FILTER v._id != doc._id
                    COLLECT far_id = v._id INTO walked = {{v: v, edges: p.edges}}
                    {limit_clause}
                    RETURN {{
                        far: FIRST(walked).v,
                        edges: (
                            FOR x IN UNIQUE(FLATTEN(walked[*].edges))
                                RETURN {{
                                    edge: x,
                                    start: DOCUMENT(x._from),
                                    end: DOCUMENT(x._to)
                                }}
                        )
                    }}
        """
        limit_s = check_timeout(timeout_s)
        rows = (
            get_data_from_cursor(self.conn.aql.execute(query, bind_vars=bind_vars))
            if limit_s is None
            else _timed_aql_rows(self.conn, query, bind_vars, limit_s)
        )

        # A reached document's type is the collection it lives in, read from its
        # ``_id`` (``collection/key``) before internal keys are stripped.
        by_collection = {
            db_aware.vertex_config.vertex_dbname(name): name
            for name in schema.core_schema.vertex_config.vertex_set
        }

        def type_of(doc: Any) -> str | None:
            if not isinstance(doc, dict):
                return None
            return by_collection.get(str(doc.get("_id", "")).split("/", 1)[0])

        container = GraphContainer()
        seen: set[tuple[str, str]] = set()
        seen_edges: set[tuple[EdgeId, str]] = set()
        for row in rows:
            if not isinstance(row, dict):
                continue
            for walked in row.get("edges") or []:
                if limit is not None and len(seen_edges) >= limit:
                    break
                found = walked.get("edge") or {}
                start_type = type_of(walked.get("start"))
                end_type = type_of(walked.get("end"))
                if start_type is None or end_type is None:
                    continue
                selected = by_collection_ends.get(
                    (str(found.get("_id", "")).split("/", 1)[0], start_type, end_type),
                    [],
                )
                if not selected:
                    continue
                start = _vertex_identity_value(
                    self, schema, start_type, strip_internal_properties(walked["start"])
                )
                end = _vertex_identity_value(
                    self, schema, end_type, strip_internal_properties(walked["end"])
                )
                for edge, read_as in selected:
                    if limit is not None and len(seen_edges) >= limit:
                        break
                    # Read through a declared inverse: reported under that name,
                    # its ends in that reading's order.
                    edge_id, source, target = (
                        (edge.edge_id, start, end)
                        if read_as is None
                        else ((edge.target, edge.source, read_as), end, start)
                    )
                    marker = (edge_id, _row_marker(found, None, None))
                    if marker in seen_edges:
                        continue
                    seen_edges.add(marker)
                    container.edges.setdefault(edge_id, []).append(
                        {
                            **strip_internal_properties(found),
                            "source": source,
                            "target": target,
                        }
                    )
            doc = row.get("far")
            far_type = type_of(doc)
            if far_type is None:
                continue
            cleaned = strip_internal_properties(doc)
            identity = _vertex_identity_value(self, schema, far_type, cleaned)
            if identity is None or (far_type, identity) in seen:
                continue
            seen.add((far_type, identity))
            container.vertices.setdefault(far_type, []).append(cleaned)
        container.pick_unique()
        return container

    def fetch_all_docs(
        self,
        class_name: str,
        *,
        limit: int | None = None,
        timeout_s: float | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch all documents from a vertex collection, within *timeout_s* if set."""
        rows = _aql_rows(self, _all_docs_aql(class_name, limit), None, timeout_s)
        return [strip_internal_properties(row) for row in rows if isinstance(row, dict)]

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
        """Fetch all edges between two vertex collections."""
        query, bind_vars = _all_edges_aql(
            source_class, target_class, relation_name, collection_name, limit
        )
        rows = get_data_from_cursor(self.execute(query, bind_vars))
        return [_edge_row(row, relation_name) for row in rows if isinstance(row, dict)]

    def _stream(
        self, query: str, bind_vars: dict[str, Any] | None, page_size: int
    ) -> Iterator[list[Any]]:
        """The rows of an AQL read in pages, from a streaming cursor.

        The server computes each batch as the cursor asks for it, so memory is
        bounded by a page on both sides.
        """
        # A stream cursor lives while it is read; ttl is its idle time in seconds.
        options: dict[str, Any] = {"stream": True, "ttl": 3600}
        cursor = self.conn.aql.execute(
            query, bind_vars=bind_vars, batch_size=page_size, **options
        )
        yield from batched(cast("Iterable[Any]", cursor), page_size)

    def iter_docs(
        self, class_name: str, *, page_size: int
    ) -> Iterator[list[dict[str, Any]]]:
        """Every document of a collection, from a streaming cursor."""
        for rows in self._stream(_all_docs_aql(class_name, None), None, page_size):
            yield [strip_internal_properties(r) for r in rows if isinstance(r, dict)]

    def edge_relations(
        self,
        source_class: str,
        target_class: str,
        *,
        collection_name: str | None = None,
    ) -> list[str | None]:
        """The ``relation`` values of the edges between two collections, sorted; ``None`` for none."""
        coll = _arango_safe_collection_name(
            collection_name or f"{source_class}_{target_class}_edges"
        )
        if not self.conn.has_collection(coll):
            return []
        query = f"""
            FOR edge IN {coll}
                FILTER STARTS_WITH(edge._from, @source)
                FILTER STARTS_WITH(edge._to, @target)
                RETURN DISTINCT edge.relation
        """
        cursor = self.conn.aql.execute(
            query,
            bind_vars={"source": f"{source_class}/", "target": f"{target_class}/"},
        )
        found = {r for r in cast("Iterable[Any]", cursor)}
        return sorted(found, key=lambda r: (r is not None, str(r or "")))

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
        """Every edge between two collections, from a streaming cursor."""
        query, bind_vars = _all_edges_aql(
            source_class, target_class, relation_name, collection_name, None
        )
        for rows in self._stream(query, bind_vars, page_size):
            yield [_edge_row(r, relation_name) for r in rows if isinstance(r, dict)]
