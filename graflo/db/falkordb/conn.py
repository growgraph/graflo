"""FalkorDB connection implementation for graph database operations.

This module implements the Connection interface for FalkorDB, providing
specific functionality for graph operations in FalkorDB. It handles:

- Node and relationship management
- Cypher query execution
- Index creation and management
- Batch operations
- Input sanitization and validation

Key Features:

    - Label-based node organization (like Neo4j)
    - Relationship type management
    - Property indexes
    - OpenCypher query execution
    - Batch node and relationship operations
    - Redis-based storage with graph namespacing

Example:
    >>> conn = FalkordbConnection(config)
    >>> conn.init_db(schema, recreate_schema=True)
    >>> conn.upsert_docs_batch(docs, "Person", match_keys=["id"])
"""

from __future__ import annotations

import logging
import math
import sys
from collections.abc import Iterator, Sequence
from typing import TYPE_CHECKING, Any, ClassVar
from urllib.parse import urlparse

from suthing import backoff, retry

from graflo.architecture.graph_types import EdgeDirection, GraphContainer, Index
from graflo.architecture.query.timeout import (
    Deadline,
    QueryTimeoutError,
    check_timeout,
)
from graflo.architecture.schema import Schema
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import VertexConfig
from graflo.connections.bulk import BulkConfig
from graflo.connections.onto import FalkordbConfig
from graflo.db.aggregation import (
    aggregation_result,
    check_aggregation,
    cypher_aggregation_return,
)
from graflo.db.bulk import BulkCounts, BulkEdgeChunk, BulkPlan, BulkVertexChunk
from graflo.db.conn import (
    DEFAULT_DELETE_CHUNK_SIZE,
    Connection,
    NamespaceNotFoundError,
    SchemaExistsError,
    consume_insert_edges_kwargs,
)
from graflo.db.cypher import (
    ROW_INDEX,
    cypher_key_equals,
    cypher_keyed_node,
    cypher_name,
    cypher_rel_pattern,
    indexed_rows,
    partition_by_absent_merge_props,
    rel_union_rows,
    rel_upsert_clause,
)
from graflo.db.cypher.bulk import bulk_counts
from graflo.db.cypher.delete import (
    delete_nodes,
    delete_relationships,
    delete_scoped_nodes,
    delete_scoped_relationships,
)
from graflo.db.cypher.scan import (
    all_relationships_query,
    nodes_page_query,
    relation_types_query,
    relationships_page_query,
)
from graflo.db.cypher.sync import (
    changed_owners,
    delete_statements,
    ensure_nodes_query,
    hash_rows,
    owner_statements,
    stored_hashes_query,
)
from graflo.db.cypher.targets import relationship_targets
from graflo.db.cypher.union import union_upsert_query, union_upsert_rows
from graflo.db.falkordb.bulk import bulk_args, edge_blob, node_blob
from graflo.db.graph_introspection import (
    GraphSchemaInferencer,
    strip_internal_properties,
)
from graflo.db.property_type_support import assert_schema_supported
from graflo.db.sync import (
    SyncDeleteChunk,
    SyncEdgeType,
    SyncOwnerChunk,
    SyncWritten,
)
from graflo.db.util import serialize_value
from graflo.filter.onto import (
    BoundParams,
    FilterExpression,
    parse_filter_expression,
    render_conjunct,
)
from graflo.onto import AggregationType, DBType
from graflo.util.extras import lazy_module

if TYPE_CHECKING:
    import falkordb as _falkordb
    import falkordb.graph as _falkordb_graph
    import falkordb.helpers as _falkordb_helpers
    import falkordb.query_result as _falkordb_query_result
    import redis.exceptions as _redis_exceptions
else:
    _falkordb = lazy_module("falkordb", "falkordb")
    _falkordb_graph = lazy_module("falkordb.graph", "falkordb")
    _falkordb_helpers = lazy_module("falkordb.helpers", "falkordb")
    _falkordb_query_result = lazy_module("falkordb.query_result", "falkordb")
    _redis_exceptions = lazy_module("redis.exceptions", "falkordb")

logger = logging.getLogger(__name__)


#: Wait between attempts of a query the server turned away: jittered, doubling, capped.
_OVERLOAD_WAIT = backoff(base=0.05, cap=2.0)


def _is_overloaded(error: BaseException) -> bool:
    """Whether *error* is the server refusing a query because its queue is full.

    The server rejects such a query before running it, so sending it again
    cannot apply a write twice.
    """
    return isinstance(error, _redis_exceptions.ResponseError) and (
        "max pending queries exceeded" in str(error).lower()
    )


def _read(
    db: FalkordbConnection, query: str, params: dict[str, Any], timeout_s: float | None
) -> _falkordb_query_result.QueryResult:
    """Run a read query; with *timeout_s*, as ``GRAPH.QUERY ... TIMEOUT ms``.

    The server aborts a query past its timeout, reported as
    :class:`QueryTimeoutError`; without one the query runs as before.
    """
    limit = check_timeout(timeout_s)
    if limit is None:
        return db.execute(query, **params)
    # Whole milliseconds, at least one: the server takes an integer.
    timeout_ms = max(1, math.ceil(limit * 1000))
    try:
        return db._query(query, params, timeout_ms=timeout_ms)
    except _redis_exceptions.ResponseError as error:
        if "timed out" in str(error).lower():
            raise QueryTimeoutError(limit) from error
        raise


class FalkordbConnection(Connection):
    """FalkorDB-specific implementation of the Connection interface.

    This class provides FalkorDB-specific implementations for all database
    operations, including node management, relationship operations, and
    Cypher query execution. It uses the FalkorDB Python client for all operations.

    Attributes:
        flavor: Database flavor identifier (FALKORDB)
        config: FalkorDB connection configuration (URI, database, credentials)
        client: Underlying FalkorDB client instance
        graph: Active graph object for query execution
        _graph_name: Name of the currently selected graph
    """

    flavor = DBType.FALKORDB
    supports_instance_delete = True
    supports_edge_target_read = True
    supports_scoped_delete = True
    supports_graph_export = True
    supports_schema_introspection = True
    #: The guard is rendered by the Cypher traversal shared with Neo4j, and
    #: conjoined into ``fetch_docs`` filters like any other predicate.
    supports_read_guard = True
    supports_union_merge = True
    supports_union_replace = True
    supports_membership_read = True
    supports_bulk_load = True
    # GRAPH.BULK addresses nodes by insertion order, which dense ids reproduce.
    bulk_dense_ids = True
    supports_sync = True
    # GRAPH.QUERY takes a TIMEOUT the server enforces.
    supports_query_timeout = True

    #: Calls of a query while the server reports its queue full
    #: ("Max pending queries exceeded"), with :data:`_OVERLOAD_WAIT` between them.
    OVERLOAD_ATTEMPTS: ClassVar[int] = 8

    # Type annotations for instance attributes
    client: _falkordb.FalkorDB | None
    graph: _falkordb_graph.Graph | None
    _graph_name: str

    def __init__(self, config: FalkordbConfig):
        """Initialize FalkorDB connection.

        Args:
            config: FalkorDB connection configuration containing URI, database,
                and optional password
        """
        super().__init__()
        self.config = config

        if config.uri is None:
            raise ValueError("FalkorDB connection requires a URI to be configured")

        # Parse URI to extract host and port
        parsed = urlparse(config.uri)
        host = parsed.hostname or "localhost"
        port = parsed.port or 6379

        # Initialize FalkorDB client
        if config.password:
            self.client = _falkordb.FalkorDB(
                host=host, port=port, password=config.password
            )
        else:
            self.client = _falkordb.FalkorDB(host=host, port=port)

        # Select the graph (database in config maps to graph name)
        graph_name = config.database or "default"
        self.graph = self.client.select_graph(graph_name)
        self._graph_name = graph_name

    def execute(self, query: str, **kwargs: Any) -> _falkordb_query_result.QueryResult:
        """Execute a raw OpenCypher query against the graph.

        Args:
            query: OpenCypher query string. Can include parameter placeholders
                using $name syntax (e.g., "MATCH (n) WHERE n.id = $id")
            **kwargs: Query parameters as keyword arguments

        Returns:
            QueryResult: FalkorDB result object containing result_set and statistics

        Raises:
            ValueError: A numeric parameter is unsupported or the server cannot
                parse a query parameter.
        """
        return self._query(query, kwargs)

    def _execute_sanitized(
        self, query: str, **params: Any
    ) -> _falkordb_query_result.QueryResult:
        """:meth:`execute` for parameters built from ``_sanitize_*`` output.

        Sanitizing already checks every number, so the batch is not walked again.
        """
        return self._query(query, params, checked=True)

    def _query(
        self,
        query: str,
        params: dict[str, Any],
        *,
        timeout_ms: int | None = None,
        checked: bool = False,
    ) -> _falkordb_query_result.QueryResult:
        """Validate parameters and execute a query with an optional server timeout.

        ``checked`` means every number in *params* has already passed
        :meth:`_check_parameter_number`.
        """
        graph = self.graph
        if graph is None:
            raise RuntimeError("Connection is closed")
        if not checked:
            self._check_parameter_number(params)

        def send() -> _falkordb_query_result.QueryResult:
            if timeout_ms is not None:
                return graph.query(query, params=params or None, timeout=timeout_ms)
            if not params:
                return graph.query(query)
            try:
                return graph.query(query, params=params)
            except TypeError:
                # Fall back to positional argument if params keyword not supported
                return graph.query(query, params)

        try:
            return retry(
                send,
                attempts=self.OVERLOAD_ATTEMPTS,
                should_retry=_is_overloaded,
                delay=_OVERLOAD_WAIT,
            )
        except _redis_exceptions.ResponseError as error:
            if "failed to parse the value of parameter" in str(error).lower():
                raise ValueError(
                    f"FalkorDB rejected a query parameter: {error}"
                ) from error
            raise

    def close(self):
        """Close the FalkorDB connection."""
        # FalkorDB client handles connection pooling internally
        # No explicit close needed, but we can delete the reference
        self.graph = None
        self.client = None

    @staticmethod
    def _is_valid_property_value(value) -> bool:
        """Validate that a value can be stored as a FalkorDB property.

        Rejects NaN and infinity values that cannot be stored.

        Args:
            value: Value to validate

        Returns:
            True if value can be safely stored, False otherwise
        """
        import math

        return not (
            isinstance(value, float) and (math.isnan(value) or math.isinf(value))
        )

    @staticmethod
    def _sanitize_string_value(value: str) -> str:
        """Remove characters that break the Cypher parser.

        Args:
            value: String value to sanitize

        Returns:
            Sanitized string with problematic characters removed
        """
        if "\x00" in value:
            value = value.replace("\x00", "")
        return value

    def _sanitize_value(self, value):
        """Recursively sanitize a value, handling nested structures.

        Args:
            value: Value to sanitize (can be dict, list, or primitive)

        Returns:
            Sanitized value with datetime, date and time objects as ISO-8601 strings
        """
        # Handle nested dictionaries recursively
        if isinstance(value, dict):
            sanitized_dict = {}
            for k, v in value.items():
                # Filter non-string keys in nested dicts too
                if not isinstance(k, str):
                    logger.warning(
                        f"Skipping non-string nested key: {k!r} (type: {type(k).__name__})"
                    )
                    continue
                sanitized_v = self._sanitize_value(v)
                # Check for invalid float values
                if self._is_valid_property_value(sanitized_v):
                    sanitized_dict[k] = sanitized_v
            return sanitized_dict

        # Handle lists recursively
        elif isinstance(value, list):
            sanitized_list = []
            for item in value:
                sanitized_item = self._sanitize_value(item)
                # Check for invalid float values
                if self._is_valid_property_value(sanitized_item):
                    sanitized_list.append(sanitized_item)
            return sanitized_list

        # Handle primitive values
        else:
            # Temporals are stored as ISO-8601 strings, as written; Decimal and
            # the other non-native types go through the same serializer.
            serialized = serialize_value(value)

            # Sanitize string values (remove null bytes that break Cypher)
            if isinstance(serialized, str):
                serialized = self._sanitize_string_value(serialized)

            self._check_parameter_number(serialized)
            return serialized

    @staticmethod
    def _check_parameter_number(value: Any) -> None:
        """Reject unsupported numbers anywhere in a FalkorDB query parameter.

        Older engines can clamp out-of-range integers. Reject those integers and
        subnormal floats consistently across engines.

        Raises:
            ValueError: If ``value`` is such a number.
        """
        if isinstance(value, bool):
            return
        if isinstance(value, int) and not -(2**63) <= value <= 2**63 - 1:
            raise ValueError(f"integer out of 64-bit range: {value}")
        if (
            isinstance(value, float)
            and value != 0.0
            and abs(value) < sys.float_info.min
        ):
            raise ValueError(f"a subnormal float cannot be stored: {value!r}")
        if isinstance(value, dict):
            for member in value.values():
                FalkordbConnection._check_parameter_number(member)
        elif isinstance(value, (list, tuple)):
            for member in value:
                FalkordbConnection._check_parameter_number(member)

    def _sanitize_document(
        self, doc: dict, match_keys: list[str] | None = None
    ) -> dict:
        """Sanitize a document for safe FalkorDB insertion.

        Filters invalid keys/values, serializes datetime objects (including nested ones),
        and validates required match keys.

        Args:
            doc: Document to sanitize
            match_keys: Optional list of keys that must be present with valid values

        Returns:
            Sanitized copy of the document

        Raises:
            ValueError: If a required match_key is missing or has None value
        """
        sanitized = {}

        for key, value in doc.items():
            # Filter non-string keys
            if not isinstance(key, str):
                logger.warning(
                    f"Skipping non-string property key: {key!r} (type: {type(key).__name__})"
                )
                continue

            # Recursively sanitize the value (handles nested dicts/lists and datetime objects)
            sanitized_value = self._sanitize_value(value)

            # Check for invalid float values
            if not self._is_valid_property_value(sanitized_value):
                logger.warning(
                    f"Skipping property '{key}' with invalid value: {sanitized_value}"
                )
                continue

            sanitized[key] = sanitized_value

        # Validate match_keys presence
        if match_keys:
            for key in match_keys:
                if key not in sanitized:
                    raise ValueError(
                        f"Required match key '{key}' is missing or has invalid value in document: {doc}"
                    )
                if sanitized[key] is None:
                    raise ValueError(
                        f"Match key '{key}' cannot be None in document: {doc}"
                    )

        return sanitized

    def _sanitize_batch(
        self, docs: list[dict], match_keys: list[str] | None = None
    ) -> list[dict]:
        """Sanitize a batch of documents.

        Args:
            docs: List of documents to sanitize
            match_keys: Optional list of required keys to validate

        Returns:
            List of sanitized documents
        """
        return [self._sanitize_document(doc, match_keys) for doc in docs]

    def create_database(self, name: str):
        """Create a new graph in FalkorDB.

        Note: In FalkorDB, graphs are created implicitly when data is first inserted.

        Args:
            name: Name of the graph to create
        """
        # In FalkorDB, graphs are created implicitly when you first insert data
        # We just need to select the graph
        if self.client is None:
            raise RuntimeError("Connection is closed")
        self.graph = self.client.select_graph(name)
        self._graph_name = name
        logger.info(f"Selected FalkorDB graph '{name}'")

    def delete_database(self, name: str):
        """Delete a graph from FalkorDB.

        Args:
            name: Name of the graph to delete (if empty, uses current graph)
        """
        graph_to_delete = name if name else self._graph_name
        if self.client is None:
            raise RuntimeError("Connection is closed")
        try:
            # Delete the graph using the FalkorDB API
            graph = self.client.select_graph(graph_to_delete)
            graph.delete()
            logger.info(f"Successfully deleted FalkorDB graph '{graph_to_delete}'")
        except Exception as e:
            logger.error(
                f"Failed to delete FalkorDB graph '{graph_to_delete}': {e}",
                exc_info=True,
            )
            raise

    def define_vertex_indexes(
        self, vertex_config: VertexConfig, schema: Schema | None = None
    ):
        """Define indexes for vertex labels.

        Creates indexes for each vertex label based on the configuration.
        FalkorDB supports range indexes on node properties. Identity index is
        prepended when schema is provided (FalkorDB has no implicit identity index)
        and is enforced unique.

        Args:
            vertex_config: Vertex configuration containing index definitions
        """
        if schema is None:
            logger.warning(
                "Schema is None: identity indexes cannot be ensured without schema"
            )
        db_vertex = (
            schema.resolve_db_aware(DBType.FALKORDB).vertex_config
            if schema is not None
            else None
        )
        for c in vertex_config.vertex_set:
            index_list = list(
                schema.db_profile.vertex_secondary_indexes(c)
                if schema is not None
                else []
            )
            if db_vertex:
                identity_properties = db_vertex.identity_properties(c)
                if identity_properties:
                    identity_idx = Index(properties=identity_properties, unique=True)
                    seen = {tuple(ix.properties) for ix in index_list}
                    if tuple(identity_idx.properties) not in seen:
                        index_list = [identity_idx, *index_list]
            label = db_vertex.vertex_dbname(c) if db_vertex else c
            identity = tuple(db_vertex.identity_properties(c)) if db_vertex else ()
            for index_obj in index_list:
                self._add_index(
                    label,
                    index_obj,
                    is_identity=tuple(index_obj.properties) == identity,
                )

    def define_edge_indexes(self, edges: list[Edge], schema: Schema | None = None):
        """Define indexes for relationship types.

        Creates indexes for each relationship type based on the configuration.
        FalkorDB supports range indexes on relationship properties.

        Args:
            edges: List of edge configurations containing index definitions
        """
        profile = (
            schema.resolve_db_aware(DBType.FALKORDB).db_profile
            if schema is not None
            else None
        )
        stored = (
            schema.resolve_db_aware(DBType.FALKORDB).edge_config
            if schema is not None
            else None
        )
        for edge in edges:
            index_list = (
                profile.edge_secondary_indexes(edge.edge_id)
                if profile is not None
                else []
            )
            # Indexed under the name the writer writes it as.
            relation = (
                stored.relation_dbname(edge) if stored is not None else edge.relation
            )
            for index_obj in index_list:
                if relation is not None:
                    self._add_index(relation, index_obj, is_vertex_index=False)

    def _add_index(
        self,
        obj_name: str,
        index: Index,
        is_vertex_index: bool = True,
        *,
        is_identity: bool = False,
    ):
        """Add an index, and a uniqueness constraint when unique, to a label or type.

        FalkorDB keeps one range index per label holding each indexed attribute,
        so the fields are added one at a time: an attribute indexed already does
        not abort the rest. ``Index.unique`` adds a constraint over all the
        fields together. One the server refuses raises, unless it is the
        identity's, which logs a warning that the identity is not enforced.

        Args:
            obj_name: Label or relationship type name
            index: Index configuration to create
            is_vertex_index: If True, create index on nodes, otherwise on relationships
            is_identity: Whether *index* is the vertex identity
        """
        label = cypher_name(obj_name)
        for field in index.properties:
            prop = cypher_name(field)
            if is_vertex_index:
                q = f"CREATE INDEX FOR (n:{label}) ON (n.{prop})"
            else:
                q = f"CREATE INDEX FOR ()-[r:{label}]-() ON (r.{prop})"
            try:
                self.execute(q)
                logger.debug(f"Created index on {obj_name}.{field}")
            except Exception as e:
                if "already indexed" in str(e).lower():
                    logger.debug(f"Index on {obj_name}.{field} already exists")
                else:
                    logger.warning(f"Could not create index on {obj_name}.{field}: {e}")
        if not (index.unique and index.properties):
            return
        if self.graph is None:
            raise RuntimeError("Connection is closed")
        create = (
            self.graph.create_node_unique_constraint
            if is_vertex_index
            else self.graph.create_edge_unique_constraint
        )
        try:
            create(obj_name, *index.properties)
        except Exception as e:
            if "already exists" in str(e).lower():
                return
            if not is_identity:
                raise
            logger.warning(
                f"FalkorDB refused a uniqueness constraint on {obj_name}"
                f"({', '.join(index.properties)}): {e}. The identity is not enforced as unique."
            )

    def _drop_unique_constraints(self, labels: set[str] | None) -> None:
        """Drop the unique constraints on *labels* (every constraint when ``None``).

        They outlive the nodes, and a later schema reusing a label with another
        identity would be refused by them.
        """
        if self.graph is None:
            raise RuntimeError("Connection is closed")
        try:
            constraints = self.graph.list_constraints()
        except Exception as e:
            logger.debug(f"Could not list constraints: {e}")
            return
        for constraint in constraints:
            label = str(constraint["label"])
            if str(constraint["type"]).upper() != "UNIQUE":
                continue
            if labels is not None and label not in labels:
                continue
            raw = constraint["properties"]
            properties = [str(p) for p in raw] if isinstance(raw, list) else []
            on_nodes = str(constraint["entitytype"]).upper() == "NODE"
            drop = (
                self.graph.drop_node_unique_constraint
                if on_nodes
                else self.graph.drop_edge_unique_constraint
            )
            try:
                drop(label, *properties)
            except Exception as e:
                logger.debug(f"Could not drop the unique constraint on {label}: {e}")

    def define_schema(self, schema: Schema):
        """Define vertex and edge classes based on schema.

        Note: Labels/relationship types are implicit in FalkorDB.
        Property types are still validated (LIST is storable; unsupported types raise).

        Args:
            schema: Schema containing vertex and edge class definitions
        """
        assert_schema_supported(self.flavor, schema)

    def define_vertex_classes(self, schema: Schema):
        """Define vertex classes based on schema.

        Note: This is a no-op in FalkorDB as vertex classes (labels) are implicit.

        Args:
            schema: Schema containing vertex definitions
        """

    def define_edge_classes(self, edges: list[Edge]):
        """Define edge classes based on schema.

        Note: This is a no-op in FalkorDB as edge classes (relationship types) are implicit.

        Args:
            edges: List of edge configurations
        """

    def delete_graph_structure(
        self,
        vertex_types: tuple[str, ...] | list[str] = (),
        graph_names: tuple[str, ...] | list[str] = (),
        delete_all: bool = False,
    ) -> None:
        """Delete graph structure (nodes and relationships) from FalkorDB.

        Args:
            vertex_types: Label names to delete nodes for
            graph_names: Graph names to delete entirely
            delete_all: If True, delete all nodes and relationships
        """
        if delete_all:
            try:
                self.execute("MATCH (n) DETACH DELETE n")
                logger.debug("Deleted all nodes and relationships from graph")
            except Exception as e:
                logger.debug(f"Graph may be empty or not exist: {e}")
            self._drop_unique_constraints(None)
        elif vertex_types:
            # Delete nodes with specific labels
            for label in vertex_types:
                try:
                    self.execute(f"MATCH (n:{cypher_name(label)}) DETACH DELETE n")
                    logger.debug(f"Deleted all nodes with label '{label}'")
                except Exception as e:
                    logger.warning(f"Failed to delete nodes with label '{label}': {e}")
            self._drop_unique_constraints(set(vertex_types))

        # Delete specific graphs
        if self.client is None:
            raise RuntimeError("Connection is closed")
        for graph_name in graph_names:
            try:
                graph = self.client.select_graph(graph_name)
                graph.delete()
                logger.debug(f"Deleted graph '{graph_name}'")
            except Exception as e:
                logger.warning(f"Failed to delete graph '{graph_name}': {e}")

    def _resolve_graph_name(self, schema: Schema) -> str:
        graph_name = self.config.database
        if not graph_name:
            graph_name = schema.effective_namespace(DBType.FALKORDB)
            self.config.database = graph_name
        return graph_name

    def _select_graph(self, graph_name: str) -> None:
        if self.client is None:
            raise RuntimeError("Connection is closed")
        self.graph = self.client.select_graph(graph_name)
        self._graph_name = graph_name

    def ensure_target_namespace(self, schema: Schema, *, create: bool) -> None:
        """Select the FalkorDB graph; without *create* it must exist.

        A graph is created by its first write, so nothing is written here.
        """
        graph_name = self._resolve_graph_name(schema)
        if not create and not self._graph_exists(graph_name):
            raise NamespaceNotFoundError(
                f"FalkorDB graph '{graph_name}' does not exist. "
                "Create it manually or call with create_namespace=True."
            )
        self._select_graph(graph_name)
        logger.info("Selected FalkorDB graph '%s'", graph_name)

    def _graph_exists(self, graph_name: str) -> bool:
        """Whether the graph key exists; selecting a graph never tells."""
        if self.client is None:
            raise RuntimeError("Connection is closed")
        names = self.client.list_graphs() or []
        return graph_name in {
            n.decode() if isinstance(n, bytes) else str(n) for n in names
        }

    def _node_count(self) -> int:
        """Number of nodes in the graph; 0 when the graph does not exist.

        A missing graph is checked first: a query would create its key.
        """
        if not self._graph_exists(self._graph_name):
            return 0
        result = self.execute("MATCH (n) RETURN count(n) AS c")
        rows = getattr(result, "result_set", None)
        if not rows or not rows[0]:
            return 0
        return int(rows[0][0] or 0)

    def apply_target_schema(
        self,
        schema: Schema,
        *,
        recreate: bool,
        create_namespace: bool = True,
    ) -> None:
        """Define property indexes for the FalkorDB graph."""
        assert_schema_supported(self.flavor, schema)
        self.report_edge_direction_support(schema)
        graph_name = self._resolve_graph_name(schema)
        if self._node_count() > 0 and not recreate:
            raise SchemaExistsError(
                f"Schema/data already exists in graph '{graph_name}'. "
                "Set recreate_schema=True to replace, or use clear_data=True "
                "before ingestion."
            )
        if recreate:
            try:
                self.delete_graph_structure(delete_all=True)
                logger.debug("Cleaned graph '%s' for fresh start", graph_name)
            except Exception as e:
                logger.debug("Recreate note for graph '%s': %s", graph_name, e)
        self.define_indexes(schema)

    def init_db(
        self,
        schema: Schema,
        recreate_schema: bool = False,
        *,
        create_namespace: bool = True,
    ) -> None:
        """Convenience wrapper: ensure graph then apply schema."""
        self.ensure_target_namespace(schema, create=create_namespace)
        self.apply_target_schema(
            schema, recreate=recreate_schema, create_namespace=create_namespace
        )

    def clear_data(self, schema: Schema) -> None:
        """Remove all data from the graph without dropping the schema.

        Deletes nodes and relationships for schema-managed labels only.
        """
        vc = schema.resolve_db_aware(DBType.FALKORDB).vertex_config
        vertex_types = tuple(vc.vertex_dbname(v) for v in vc.vertex_set)
        if vertex_types:
            self.delete_graph_structure(vertex_types=vertex_types)

    # -- bulk load: GRAPH.BULK into a new graph key ---------------------------

    def bulk_begin(
        self,
        schema: Schema,
        cfg: BulkConfig,
        *,
        recreate: bool = False,
        resume: bool = False,
    ) -> BulkPlan:
        """Start a load into a new graph key: an empty graph is dropped first.

        On resume, a missing graph means a failed batch dropped it (as
        FalkorDB 4 does), so every chunk is written again.
        """
        assert_schema_supported(self.flavor, schema)
        self.report_edge_direction_support(schema)
        graph_name = self._resolve_graph_name(schema)
        self._select_graph(graph_name)
        exists = self._graph_exists(graph_name)
        if resume:
            return BulkPlan(max_parallel=1, restart=not exists)
        if exists:
            if self._node_count() > 0 and not recreate:
                raise SchemaExistsError(
                    f"Schema/data already exists in graph '{graph_name}'. "
                    "Set recreate_schema=True to replace it."
                )
            self.delete_database(graph_name)
        return BulkPlan(max_parallel=1)

    def bulk_write_vertices(self, schema: Schema, chunk: BulkVertexChunk) -> None:
        """Send the chunk's nodes, which must be the next ones by dense id.

        A replayed chunk the graph already holds is skipped: node ids are
        consecutive, so the node count says whether it was applied.
        """
        dense = chunk.dense
        if dense is None:
            raise ValueError(f"vertex chunk {chunk.chunk_id} carries no dense ids")
        start, end = dense[0], dense[-1] + 1
        if dense != list(range(start, end)):
            raise ValueError(
                f"vertex chunk {chunk.chunk_id}: dense ids not consecutive"
            )
        held = self._node_count()
        if chunk.replay and held >= end:
            return
        if held != start:
            raise RuntimeError(
                f"graph '{self._graph_name}' holds {held} nodes; vertex chunk "
                f"{chunk.chunk_id} starts at node {start}"
            )
        blob = node_blob(
            chunk.class_name, self._sanitize_batch(chunk.rows, chunk.match_keys)
        )
        self._graph_bulk(
            bulk_args(
                begin=held == 0 and not self._graph_exists(self._graph_name),
                nodes=[(blob, len(chunk.rows))],
            )
        )

    def bulk_prepare_edges(self, schema: Schema) -> None:
        """Nothing to prepare: edges name their endpoints by node id."""

    def bulk_write_edges(self, schema: Schema, chunk: BulkEdgeChunk) -> None:
        """Send the chunk's edges; a replay ``MERGE``s them by node id."""
        if chunk.dense is None or chunk.relation_name is None:
            raise ValueError(
                f"edge chunk {chunk.chunk_id} needs dense ids and a relation name"
            )
        rows = [
            (source, target, self._sanitize_document(row[2] or {}))
            for (source, target), row in zip(chunk.dense, chunk.rows)
        ]
        if chunk.replay:
            self._merge_edges_by_id(chunk.relation_name, rows, chunk.merge_properties)
            return
        blob = edge_blob(chunk.relation_name, rows)
        self._graph_bulk(bulk_args(begin=False, edges=[(blob, len(rows))]))

    def bulk_finish(self, schema: Schema) -> BulkCounts:
        """Build the indexes; count what the graph holds."""
        self.define_indexes(schema)
        return bulk_counts(self._records)

    # -- record sync ---------------------------------------------------------------

    def sync_begin(self, schema: Schema, edge_types: list[SyncEdgeType]) -> BulkPlan:
        """Index every vertex identity, and each edge's owner property."""
        assert_schema_supported(self.flavor, schema)
        self._select_graph(self._resolve_graph_name(schema))
        self.define_vertex_indexes(schema.core_schema.vertex_config, schema=schema)
        for edge in edge_types:
            if edge.owner_property is not None:
                self._add_index(
                    edge.relation_name,
                    Index(properties=[edge.owner_property]),
                    is_vertex_index=False,
                )
        return BulkPlan()

    def sync_ensure_vertices(self, schema: Schema, chunk: BulkVertexChunk) -> None:
        """``MERGE`` each vertex on its key; only a created one takes the row."""
        self._execute_sanitized(
            ensure_nodes_query(chunk.class_name, chunk.match_keys),
            rows=self._sanitize_batch(chunk.rows, chunk.match_keys),
        )

    def sync_write_owners(self, schema: Schema, chunk: SyncOwnerChunk) -> SyncWritten:
        """Rewrite the changed owners in one ``MULTI``/``EXEC``, then store their hashes.

        FalkorDB has no transaction across queries, and Redis runs every queued
        command even after one fails, so the hashes are sent only once the
        rewrite succeeded. The rewrite clears each stored hash first, so an
        owner whose rewrite failed differs from its new hash and is rewritten
        by the next sync.
        """
        read = stored_hashes_query(chunk.class_name, chunk.match_keys, chunk.hash_field)
        result = self._execute_sanitized(
            read, rows=self._sanitize_value(hash_rows(chunk))
        )
        stored = {int(row[0]): row[1] for row in result.result_set}
        changed = changed_owners(chunk, stored)
        statements = owner_statements(chunk, changed)
        if statements:
            *rewrite, hashes = statements
            self._run_atomically(rewrite)
            self._execute_sanitized(hashes[0], **self._sanitize_value(hashes[1]))
        return SyncWritten(
            written=len(changed), skipped=len(chunk.owners) - len(changed)
        )

    def sync_delete_owners(self, schema: Schema, chunk: SyncDeleteChunk) -> None:
        """Delete the owners and what they own in one ``MULTI``/``EXEC``."""
        statements = delete_statements(chunk)
        if statements:
            self._run_atomically(statements)

    def _run_atomically(self, statements: list[tuple[str, dict[str, Any]]]) -> None:
        """Send *statements* in one ``MULTI``/``EXEC``; raise the first that failed."""
        if self.client is None:
            raise RuntimeError("Connection is closed")
        pipe = self.client.connection.pipeline(transaction=True)
        for query, params in statements:
            header = "CYPHER " + "".join(
                f"`{key}`={_falkordb_helpers.stringify_param_value(value)} "
                for key, value in self._sanitize_value(params).items()
            )
            pipe.execute_command(
                "GRAPH.QUERY", self._graph_name, header + query, "--compact"
            )
        pipe.execute(raise_on_error=True)

    def _graph_bulk(self, args: list[Any]) -> None:
        if self.client is None:
            raise RuntimeError("Connection is closed")
        self.client.execute_command("GRAPH.BULK", self._graph_name, *args)

    def _merge_edges_by_id(
        self,
        relation: str,
        rows: list[tuple[int, int, dict[str, Any]]],
        merge_properties: list[str],
    ) -> None:
        groups = partition_by_absent_merge_props(
            [list(row) for row in rows],
            merge_properties,
            props_of=lambda row: row[2],
            ends_of=lambda row: (row[0], row[1]),
        )
        for absent, group in groups:
            upsert = rel_upsert_clause(relation, merge_properties, absent)
            # Node ids are dense ints and the props were sanitized by the caller.
            self._execute_sanitized(
                "UNWIND $data AS row "
                "MATCH (source) WHERE id(source) = row[0] "
                "MATCH (target) WHERE id(target) = row[1] "
                f"{upsert}",
                data=group,
            )

    def _records(self, query: str) -> list[dict[str, Any]]:
        result = self.execute(query)
        names = [h[1] if isinstance(h, (list, tuple)) else h for h in result.header]
        names = [n.decode() if isinstance(n, bytes) else str(n) for n in names]
        return [dict(zip(names, row)) for row in result.result_set]

    def upsert_docs_batch(
        self,
        docs: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...],
        **kwargs: Any,
    ) -> None:
        """Upsert a batch of nodes using Cypher MERGE.

        Args:
            docs: List of node documents to upsert
            class_name: Label to upsert into
            match_keys: Keys to match for upsert operation
            **kwargs: Additional options:
                - dry (bool): If True, build query but don't execute
                - union_properties: List properties written as the union of the
                  stored and the given members rather than replaced.

        Raises:
            ValueError: If any document is missing a required match_key or has None value
        """
        dry = kwargs.pop("dry", False)
        union_properties: tuple[str, ...] = tuple(
            kwargs.pop("union_properties", ()) or ()
        )

        if not docs:
            return

        # Sanitize documents: filter invalid keys/values, validate match_keys
        match_keys_list = (
            list(match_keys) if isinstance(match_keys, tuple) else match_keys
        )
        sanitized_docs = self._sanitize_batch(docs, match_keys_list)

        if not sanitized_docs:
            return

        if union_properties:
            q = union_upsert_query(class_name, match_keys_list, union_properties)
            if not dry:
                self._execute_sanitized(
                    q, data=union_upsert_rows(sanitized_docs, union_properties)
                )
            return

        # Build the MERGE clause with match keys
        index_str = ", ".join([f"{k}: row.{k}" for k in map(cypher_name, match_keys)])
        # Use 'data' instead of 'batch' as parameter name (batch might be reserved)
        # Try direct UNWIND - FalkorDB may not support WITH $param AS alias
        # Datetime objects are converted to ISO-8601 strings during sanitization
        q = f"""
            UNWIND $data AS row
            MERGE (n:{cypher_name(class_name)} {{ {index_str} }})
            ON MATCH SET n += row
            ON CREATE SET n += row
        """
        if not dry:
            self._execute_sanitized(q, data=sanitized_docs)

    def insert_edges_batch(
        self,
        docs_edges: list[list[dict[str, Any]]] | list[Any] | None,
        source_class: str,
        target_class: str,
        relation_name: str,
        match_keys_source: tuple[str, ...],
        match_keys_target: tuple[str, ...],
        filter_uniques: bool = True,
        head: int | None = None,
        **kwargs: Any,
    ) -> int | None:
        """Create relationships between existing nodes; the rows matching no endpoint.

        Args:
            docs_edges: Edge specifications as list of [source, target, props] triples
            source_class: Label of source nodes
            target_class: Label of target nodes
            relation_name: Relationship type name
            match_keys_source: Properties to match source nodes
            match_keys_target: Properties to match target nodes
            filter_uniques: Unused in FalkorDB (MERGE handles uniqueness automatically)
            head: Optional limit on number of relationships to insert
            **kwargs: See :meth:`graflo.db.conn.Connection.insert_edges_batch` /
                :func:`graflo.db.conn.consume_insert_edges_kwargs`.
        """
        opts = consume_insert_edges_kwargs(kwargs)
        dry = opts.dry
        relationship_merge_properties_raw = opts.relationship_merge_properties
        union = opts.union_properties

        # Apply head limit if specified
        if head is not None and isinstance(docs_edges, list):
            docs_edges = docs_edges[:head]

        if not docs_edges:
            return 0

        # Note: filter_uniques is unused because FalkorDB's MERGE handles uniqueness automatically

        # Sanitize edge data: each edge is [source_dict, target_dict, props_dict]
        # We need to sanitize source, target, and props dictionaries
        sanitized_edges = []
        for edge in docs_edges:
            if len(edge) != 3:
                logger.warning(
                    f"Skipping invalid edge format: expected [source, target, props], got {edge}"
                )
                continue

            source_dict, target_dict, props_dict = edge

            # Sanitize source and target dictionaries (for match keys)
            sanitized_source = self._sanitize_document(
                source_dict if isinstance(source_dict, dict) else {},
                match_keys=list(match_keys_source),
            )
            sanitized_target = self._sanitize_document(
                target_dict if isinstance(target_dict, dict) else {},
                match_keys=list(match_keys_target),
            )

            # Sanitize props dictionary (may contain datetime objects)
            sanitized_props = self._sanitize_document(
                props_dict if isinstance(props_dict, dict) else {}
            )

            sanitized_edges.append(
                (sanitized_source, sanitized_target, sanitized_props)
            )

        if not sanitized_edges:
            return 0

        # Build match conditions for source and target nodes
        source_match_str = [
            f"source.{k} = row[0].{k}" for k in map(cypher_name, match_keys_source)
        ]
        target_match_str = [
            f"target.{k} = row[1].{k}" for k in map(cypher_name, match_keys_target)
        ]

        match_clause = "WHERE " + " AND ".join(source_match_str + target_match_str)

        merge_props: tuple[str, ...] = tuple(relationship_merge_properties_raw or ())
        groups = (
            partition_by_absent_merge_props(
                sanitized_edges,
                merge_props,
                props_of=lambda row: row[2],
                ends_of=lambda row: (row[0], row[1]),
                union=union,
            )
            if merge_props or union
            else [((), list(sanitized_edges))]
        )
        unmatched = 0
        for absent, group in groups:
            upsert = rel_upsert_clause(relation_name, merge_props, absent, union=union)
            if union:
                group = rel_union_rows(group, union)
            indexed = indexed_rows(group)
            # Datetime objects are converted to ISO-8601 strings during sanitization
            q = f"""
            UNWIND $data AS row
            MATCH (source:{cypher_name(source_class)}),
                  (target:{cypher_name(target_class)}) {match_clause}
            {upsert}
            RETURN count(DISTINCT {ROW_INDEX}) AS matched
            """
            if not dry:
                result = self._execute_sanitized(q, data=indexed)
                unmatched += len(indexed) - int(result.result_set[0][0])
        return unmatched

    def fetch_docs(
        self,
        class_name: str,
        filters: FilterExpression | list | dict | None = None,
        limit: int | None = None,
        return_keys: list | None = None,
        unset_keys: list | None = None,
        *,
        timeout_s: float | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """Fetch nodes from a label.

        Args:
            class_name: Label to fetch from
            filters: Query filters
            limit: Maximum number of nodes to return
            return_keys: Keys to return
            unset_keys: Unused in FalkorDB
            timeout_s: Query timeout the server enforces; ``None`` for none.
            **kwargs: Additional parameters

        Returns:
            List of fetched nodes as dictionaries
        """
        # Build filter clause
        params = BoundParams(self.expression_flavor())
        if filters is not None:
            ff = parse_filter_expression(filters)
            filter_clause = f"WHERE {ff(doc_name='n', kind=params.kind, params=params)}"
        else:
            filter_clause = ""

        # Build return clause
        if return_keys is not None:
            # Project specific keys
            keep_clause_ = ", ".join(
                [f"n.{k} AS {k}" for k in map(cypher_name, return_keys)]
            )
            return_clause = f"RETURN {keep_clause_}"
        else:
            return_clause = "RETURN n"

        # Build limit clause (must be positive integer)
        if limit is not None and isinstance(limit, int) and limit > 0:
            limit_clause = f"LIMIT {limit}"
        else:
            limit_clause = ""

        label = cypher_name(class_name)
        q = f"""
            MATCH (n:{label})
            {filter_clause}
            {return_clause}
            {limit_clause}
        """

        result = _read(self, q, params.values, timeout_s)

        # Convert FalkorDB results to list of dictionaries
        if return_keys is not None:
            # Results are already projected
            return [dict(zip(return_keys, row)) for row in result.result_set]
        else:
            # Results contain node objects
            return [self._node_to_dict(row[0]) for row in result.result_set]

    def _node_to_dict(self, node) -> dict:
        """Convert a FalkorDB node to a dictionary.

        Args:
            node: FalkorDB node object

        Returns:
            Node properties as dictionary
        """
        if hasattr(node, "properties"):
            return dict(node.properties)
        elif isinstance(node, dict):
            return node
        else:
            # Try to convert to dict
            return dict(node) if node else {}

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
        from_key: str = "id",
        to_key: str = "id",
        timeout_s: float | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """Fetch edges from FalkorDB using Cypher.

        Relationships are held in adjacency matrices stored alongside their
        transposes, so ``IN`` and ``ANY`` cost the same as ``OUT``.

        Args:
            from_type: Anchor node label
            from_id: Value of the anchor's *from_key* property
            edge_type: Optional relationship type to filter by
            to_type: Optional label of the other endpoint
            to_id: Optional value of the other endpoint's *to_key* property
            filters: Additional query filters
            limit: Maximum number of edges to return
            return_keys: Keys to return (projection)
            unset_keys: Keys to exclude (projection) - not supported in FalkorDB
            direction: Orientations to follow from the anchor
            from_key: Property the anchor is matched on, its identity property
            to_key: Property the other endpoint is matched on
            timeout_s: Query timeout the server enforces; ``None`` for none.
            **kwargs: Additional parameters

        Returns:
            List of fetched edges as dictionaries
        """
        # Build anchor node match
        # Ids come from callers and travel as parameters, never as query text.
        params: dict[str, Any] = {"from_id": from_id}
        source_match = cypher_keyed_node("source", from_type, from_key, "from_id")
        rel_pattern = cypher_rel_pattern(edge_type, direction)

        # Build target node match
        if to_type:
            target_match = f"(target:{cypher_name(to_type)})"
        else:
            target_match = "(target)"

        # Build WHERE clauses
        where_clauses: list[str] = []
        if to_id:
            where_clauses.append(cypher_key_equals("target", to_key, "to_id"))
            params["to_id"] = to_id

        # Add additional filters if provided
        if filters is not None:
            bound = BoundParams(self.expression_flavor())
            ff = parse_filter_expression(filters)
            where_clauses.append(
                render_conjunct(ff, doc_name="r", kind=bound.kind, params=bound)
            )
            params.update(bound.values)

        where_clause = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

        # Build return clause
        if return_keys is not None:
            return_parts = ", ".join(
                [f"r.{k} AS {k}" for k in map(cypher_name, return_keys)]
            )
            return_clause = f"RETURN {return_parts}"
        else:
            return_clause = "RETURN r"

        limit_clause = f"LIMIT {limit}" if limit and limit > 0 else ""

        query = f"""
            MATCH {source_match}{rel_pattern}{target_match}
            {where_clause}
            {return_clause}
            {limit_clause}
        """

        result = _read(self, query, params, timeout_s)

        # Convert results
        if return_keys is not None:
            return [dict(zip(return_keys, row)) for row in result.result_set]
        else:
            return [self._edge_to_dict(row[0]) for row in result.result_set]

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
        """Bounded neighbourhood via a variable-length OpenCypher pattern.

        Same reasoning as Neo4j: ``fetch_edges`` returns ``RETURN r``, and a bare
        relationship carries no endpoints, so the generic breadth-first default
        has nothing to walk to. A *guard* holds on every node and relationship
        of a path, as on Neo4j. Every query of the walk spends one *timeout_s*.
        """
        from graflo.db.cypher.traversal import (
            NEIGHBOR_COLUMNS,
            cypher_graph_neighbors,
        )

        deadline = Deadline(timeout_s)

        def run(query: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            # FalkorDB returns rows as positional lists.
            result = _read(self, query, params, deadline.remaining())
            return [dict(zip(NEIGHBOR_COLUMNS, row)) for row in result.result_set]

        return cypher_graph_neighbors(
            self,
            vertex_type=vertex_type,
            key=key,
            hops=hops,
            direction=direction,
            edge_types=edge_types,
            limit=limit,
            schema=schema,
            run=run,
            filters=filters,
            guard=guard,
        )

    def fetch_all_docs(
        self,
        class_name: str,
        *,
        limit: int | None = None,
        timeout_s: float | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch all nodes for a label, within *timeout_s* if set."""
        limit_clause = f"LIMIT {limit}" if limit is not None else ""
        query = f"MATCH (n:{cypher_name(class_name)}) RETURN n {limit_clause}"
        result = _read(self, query, {}, timeout_s)
        return [
            strip_internal_properties(self._node_to_dict(row[0]))
            for row in result.result_set
        ]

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
        """Fetch all relationships between two labels, as ``[source, target, props]``."""
        result = self.execute(
            all_relationships_query(
                source_class, target_class, relation_name, limit=limit
            )
        )
        return [
            [
                strip_internal_properties(self._node_to_dict(source)),
                strip_internal_properties(self._node_to_dict(target)),
                strip_internal_properties(self._edge_to_dict(edge)),
            ]
            for source, target, edge in result.result_set
        ]

    def _pages(self, query: str, page_size: int) -> Iterator[list[list[Any]]]:
        """The rows of a keyset page query, page after page.

        FalkorDB has no server cursor; each page is a query that seeks past
        the last internal id read.
        """
        start = 0
        while True:
            rows = _read(self, query, {"from": start, "page": page_size}, None)
            page = list(rows.result_set)
            if page:
                yield page
            if len(page) < page_size:
                return
            start = page[-1][0] + 1

    def iter_docs(
        self, class_name: str, *, page_size: int
    ) -> Iterator[list[dict[str, Any]]]:
        """Every document of a type, in pages by internal node id."""
        for page in self._pages(nodes_page_query(class_name), page_size):
            yield [strip_internal_properties(self._node_to_dict(n)) for _, n in page]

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
        """Every relationship between two labels, in pages by internal id."""
        query = relationships_page_query(source_class, target_class, relation_name)
        for page in self._pages(query, page_size):
            yield [
                [
                    strip_internal_properties(self._node_to_dict(source)),
                    strip_internal_properties(self._node_to_dict(target)),
                    strip_internal_properties(self._edge_to_dict(edge)),
                ]
                for _, source, target, edge in page
            ]

    def edge_relations(
        self,
        source_class: str,
        target_class: str,
        *,
        collection_name: str | None = None,
    ) -> list[str | None]:
        """The relationship types between two labels, sorted."""
        rows = [
            row[0]
            for row in _read(
                self, relation_types_query(source_class, target_class), {}, None
            ).result_set
        ]
        return [*sorted({str(r) for r in rows if r is not None})]

    def _edge_to_dict(self, edge) -> dict:
        """Convert a FalkorDB edge to a dictionary.

        Args:
            edge: FalkorDB edge object

        Returns:
            Edge properties as dictionary
        """
        if hasattr(edge, "properties"):
            return dict(edge.properties)
        elif isinstance(edge, dict):
            return edge
        else:
            return dict(edge) if edge else {}

    def delete_vertices(
        self,
        class_name: str,
        key_docs: list[dict[str, Any]],
        match_keys: tuple[str, ...],
        *,
        chunk_size: int = DEFAULT_DELETE_CHUNK_SIZE,
    ) -> None:
        """Remove nodes with ``DETACH DELETE``, which removes their relationships too."""
        delete_nodes(
            lambda query, rows: self.execute(query, data=rows),
            class_name,
            key_docs,
            match_keys,
            chunk_size,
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
        """Remove the relationships of one type between the given node pairs."""
        delete_relationships(
            lambda query, rows: self.execute(query, data=rows),
            source_class,
            target_class,
            relation_name,
            endpoints,
            match_keys_source,
            match_keys_target,
            chunk_size,
        )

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
        """The stored targets of each source's relationships of one type."""
        return relationship_targets(
            lambda query, rows: list(self.execute(query, data=rows).result_set),
            source_class,
            target_class,
            relation_name,
            sources,
            match_keys_source,
            match_keys_target,
            chunk_size,
        )

    def delete_scoped_vertices(self, class_name: str, field: str, value: Any) -> None:
        """Remove the nodes whose *field* equals *value*, with ``DETACH DELETE``."""
        delete_scoped_nodes(
            lambda query, params: self.execute(query, **params),
            class_name,
            field,
            value,
        )

    def delete_scoped_edges(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        field: str,
        value: Any,
        *,
        collection_name: str | None = None,
    ) -> None:
        """Remove the relationships of one type whose *field* equals *value*."""
        delete_scoped_relationships(
            lambda query, params: self.execute(query, **params),
            source_class,
            target_class,
            relation_name,
            field,
            value,
        )

    def introspect_graph_schema(
        self,
        schema_name: str | None = None,
        *,
        sample_limit: int = 100,
    ) -> Schema:
        """Infer a graflo Schema from FalkorDB via label and relationship sampling.

        Shares the Cypher-family sampling with Neo4j and Memgraph; only the row
        shape differs, since the FalkorDB client returns positional tuples that
        the runner pairs with the query's ``RETURN`` aliases.
        """
        from graflo.db.cypher.introspection import collect_cypher_introspection

        resolved_name = schema_name or self._graph_name or "falkordb"

        def run(query: str, keys: Sequence[str]) -> list[dict[str, Any]]:
            result = self.execute(query)
            return [dict(zip(keys, row)) for row in result.result_set]

        introspection = collect_cypher_introspection(
            name=resolved_name, run=run, sample_limit=sample_limit
        )
        return GraphSchemaInferencer(db_flavor=DBType.FALKORDB).infer_schema(
            introspection, schema_name=resolved_name
        )

    def _aggregate(
        self,
        class_name: str,
        aggregation_function: AggregationType,
        discriminant: str | None = None,
        aggregated_field: str | None = None,
        filters: FilterExpression | list[Any] | dict[str, Any] | None = None,
        *,
        timeout_s: float | None = None,
    ) -> Any:
        """Aggregate over nodes of a label; the result is shaped as in :mod:`graflo.db.aggregation`.

        Raises:
            ValueError: If *aggregated_field* is missing where it is required.
        """
        function = check_aggregation(aggregation_function, aggregated_field)
        params = BoundParams(self.expression_flavor())
        if filters is not None:
            ff = parse_filter_expression(filters)
            filter_clause = (
                f" WHERE {ff(doc_name='n', kind=params.kind, params=params)}"
            )
        else:
            filter_clause = ""
        value = f"n.{cypher_name(aggregated_field)}" if aggregated_field else None
        key = f"n.{cypher_name(discriminant)}" if discriminant else None
        q = f"MATCH (n:{cypher_name(class_name)}){filter_clause} " + (
            cypher_aggregation_return(function, value, key)
        )
        result = _read(self, q, params.values, timeout_s)
        pairs = [
            (row[0], row[1]) if key else (None, row[0]) for row in result.result_set
        ]
        return aggregation_result(function, pairs, grouped=key is not None)
