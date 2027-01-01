"""Database connection manager for graph and source databases.

This module provides a connection manager for handling database connections
to different database implementations (ArangoDB, Neo4j, PostgreSQL, etc.).
It manages connection lifecycle and configuration.

Key Components:
    - ConnectionManager: Main class for managing database connections
    - DBType: Enum for supported database types

The manager supports:
    - Target databases (ArangoDB, Neo4j, TigerGraph) - OUTPUT
    - Source databases (PostgreSQL, MySQL, MongoDB, etc.) - INPUT
    - Connection configuration
    - Context manager interface
    - Automatic connection cleanup

Example:
    >>> from graflo.connections.onto import ArangoConfig
    >>> config = ArangoConfig.from_env()
    >>> with ConnectionManager(connection_config=config) as conn:
    ...     # ArangoDB-specific AQL query (collection is ArangoDB terminology)
    ...     conn.execute("FOR doc IN vertex_class RETURN doc")
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from types import TracebackType
from typing import TYPE_CHECKING, Any, cast

from graflo.connections.abilities import ConnectionAbility
from graflo.connections.onto import DBConfig
from graflo.db.arango.conn import ArangoConnection
from graflo.db.conn import Connection, ConnectionCapability
from graflo.db.falkordb.conn import FalkordbConnection
from graflo.db.grafeo.conn import GrafeoConnection
from graflo.db.graph_tables.connection import GraphTablesConnection
from graflo.db.hydradb.conn import HydraDBConnection
from graflo.db.memgraph.conn import MemgraphConnection
from graflo.db.nebula.conn import NebulaConnection
from graflo.db.neo4j.conn import Neo4jConnection
from graflo.db.postgres.conn import PostgresConnection
from graflo.db.tigergraph.conn import TigerGraphConnection
from graflo.onto import DBType

if TYPE_CHECKING:
    from pathlib import Path

    from graflo.architecture.schema.document import Schema
    from graflo.architecture.tables.manifest import RunScope


_GRAPH_ABILITIES = frozenset(
    {ConnectionAbility.READ_GRAPH, ConnectionAbility.WRITE_GRAPH}
)


class ConnectionManager:
    """Manager for database connections (both graph and source databases).

    This class manages database connections to different database
    implementations. It provides a context manager interface for safe
    connection handling and automatic cleanup.

    Supports:
    - Target databases (OUTPUT): ArangoDB, Neo4j, TigerGraph
    - Source databases (INPUT): PostgreSQL, MySQL, MongoDB, etc.

    Attributes:
        target_conn_mapping: Mapping of target database types to connection classes
        config: Connection configuration
        working_db: Current working database name
        conn: Active database connection
    """

    # Target database connections (OUTPUT)
    target_conn_mapping = {
        DBType.ARANGO: ArangoConnection,
        DBType.NEO4J: Neo4jConnection,
        DBType.TIGERGRAPH: TigerGraphConnection,
        DBType.FALKORDB: FalkordbConnection,
        DBType.MEMGRAPH: MemgraphConnection,
        DBType.NEBULA: NebulaConnection,
        DBType.POSTGRES: PostgresConnection,
        DBType.GRAFEO: GrafeoConnection,
        DBType.HYDRADB: HydraDBConnection,
        DBType.GRAPH_TABLES: GraphTablesConnection,
    }

    @classmethod
    def flavors_supporting(cls, capability: ConnectionCapability) -> list[DBType]:
        """Database types whose connection class declares *capability*."""
        return [
            db_type
            for db_type, conn_cls in cls.target_conn_mapping.items()
            if getattr(conn_cls, capability.value, False)
        ]

    @classmethod
    def declares(
        cls, connection_config: DBConfig, capability: ConnectionCapability
    ) -> bool:
        """Whether the connection class for *connection_config* declares *capability*.

        ``False`` for a flavor with no implementation.
        """
        conn_cls = cls.target_conn_mapping.get(connection_config.connection_type)
        return bool(getattr(conn_cls, capability.value, False))

    @classmethod
    def graph_export_flavors(cls) -> list[DBType]:
        """Database types that support bulk graph export."""
        return cls.flavors_supporting(ConnectionCapability.GRAPH_EXPORT)

    @classmethod
    def open_read_connection(
        cls,
        connection_config: DBConfig,
        *,
        require: ConnectionCapability,
    ):
        """Open a connection for reading, gated on the capability actually needed.

        Replaces ``open_graph_connection``, which gated every read path on
        ``supports_graph_export`` -- "can dump the whole graph". That is a far
        stronger claim than "can describe itself" or "can answer a bounded
        read", and asking for it is why introspection reached three of eight
        backends. Callers now name the capability they use, so a backend that
        can introspect but not export is no longer turned away.

        The caller is responsible for closing the connection.

        Args:
            connection_config: Which database to open.
            require: The capability the caller is about to exercise.

        Raises:
            ValueError: If the flavor has no implementation, or does not declare
                *require*.
        """
        conn_cls = cls.require(connection_config, require)
        return conn_cls(config=cast(Any, connection_config))

    @classmethod
    def require(
        cls, connection_config: DBConfig, capability: ConnectionCapability
    ) -> Any:
        """The connection class for *connection_config*, if it declares *capability*.

        Lets a caller refuse an unsupported backend by name before opening a
        connection.

        Raises:
            ValueError: If the flavor has no implementation, or does not declare
                *capability*.
        """
        db_type = connection_config.connection_type
        conn_cls = cls.target_conn_mapping.get(db_type)
        if conn_cls is None:
            raise ValueError(
                f"No graph connection implementation for database type {db_type!r}"
            )
        if not getattr(conn_cls, capability.value, False):
            supported = [t.value for t in cls.flavors_supporting(capability)]
            raise ValueError(
                f"Database type {db_type!r} does not support {capability.label}. "
                f"Supported types: {supported}"
            )
        return conn_cls

    def __init__(
        self,
        connection_config: DBConfig,
        **kwargs: Any,
    ) -> None:
        """Initialize the connection manager.

        Args:
            connection_config: Database connection configuration
            **kwargs: Additional configuration parameters
        """
        self.config: DBConfig = connection_config
        self.working_db = kwargs.pop("working_db", None)
        self.conn = None

    def __enter__(self) -> Any:
        """Enter the context manager.

        Creates and returns a new database connection.

        Returns:
            Connection: Database connection instance
        """
        # A live connection serves a database that holds a graph, read or written.
        if not self.config.abilities & _GRAPH_ABILITIES:
            raise ValueError(
                f"a {self.config.connection_type.value} connection neither reads nor "
                "writes a graph; graph connections open only to "
                + ", ".join(sorted(t.value for t in self.target_conn_mapping))
            )

        db_type = self.config.connection_type
        cls = self.target_conn_mapping[db_type]

        config = self.config
        if self.working_db is not None:
            # Work on a copy: the caller's config may be shared across concurrent
            # connection managers, and mutating it here would leak working_db.
            config = config.model_copy(update={"database": self.working_db})
        self.conn = cls(config=cast(Any, config))
        return self.conn

    def close(self):
        """Close the database connection.

        Closes the active connection and performs any necessary cleanup.
        """
        if self.conn is not None:
            self.conn.close()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        """Exit the context manager.

        Ensures the connection is properly closed when exiting the context.

        Args:
            exc_type: Exception type if an exception occurred
            exc_value: Exception value if an exception occurred
            exc_traceback: Exception traceback if an exception occurred
        """
        if exc_type is not None and self.conn is not None:
            self.conn.abandon()
        self.close()


def elements_per_statement(conn_conf: DBConfig) -> int:
    """Most elements one write statement carries for *conn_conf*'s backend."""
    conn_cls = ConnectionManager.target_conn_mapping.get(conn_conf.connection_type)
    # Read like the capability flags (`declares`): a class without it takes the default.
    return getattr(
        conn_cls, "elements_per_statement", Connection.elements_per_statement
    )


@contextmanager
def write_run(
    conn_conf: DBConfig,
    schema: Schema,
    *,
    rebuild: bool = False,
    maintained: bool | None = None,
    scope: RunScope | None = None,
    resume_in: Path | None = None,
) -> Generator[Any]:
    """Hold a run of writes on *conn_conf*: kept when the block ends, dropped when it raises.

    A database writes as it goes, so this does nothing there; a graph-tables
    store commits the block's writes, from every connection, as one version,
    collected in *resume_in* when given, so that a stopped run resumes there.
    Yields an open connection to *conn_conf*. *maintained* is as for
    :meth:`~graflo.db.conn.Connection.begin_run`.

    Raises:
        RunDroppedError: The block ended, but a run nested in it had failed.
    """
    with ConnectionManager(connection_config=conn_conf) as db:
        db.begin_run(
            schema,
            rebuild=rebuild,
            maintained=maintained,
            scope=scope,
            resume_in=resume_in,
        )
        kept = False
        try:
            yield db
            kept = True
        finally:
            db.end_run(commit=kept)
