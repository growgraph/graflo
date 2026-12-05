"""Graph engine for orchestrating schema inference, connector creation, and ingestion.

This module provides the GraphEngine class which serves as the main orchestrator
for graph database operations, coordinating between inference, connector mapping,
and data ingestion.
"""

import asyncio
import inspect
import logging
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from graflo.architecture.contract.bindings import Bindings
from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.sanitize import physical_schema
from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.onto_sample import DEFAULT_MAX_DOCS, SourceSample
from graflo.architecture.onto_sql import SchemaIntrospectionResult
from graflo.architecture.schema import GraFloOutput, Schema
from graflo.connections.onto import DBConfig, PostgresConfig, SparqlEndpointConfig
from graflo.connections.provider import (
    ConnectionProvider,
    EmptyConnectionProvider,
    InMemoryConnectionProvider,
)
from graflo.connections.sources import FilesConnConfig
from graflo.data_source.registry import DataSourceRegistry
from graflo.db.conn import ConnectionCapability
from graflo.db.manager import ConnectionManager, write_run
from graflo.db.postgres.conn import PostgresConnection
from graflo.hq.caster import Caster, IngestionParams
from graflo.hq.db_writer import DBWriter
from graflo.hq.discovery import DEFAULT_DISCOVERY_LIMIT
from graflo.hq.resource_mapper import ResourceMapper
from graflo.hq.sanitizer import Sanitizer
from graflo.hq.sql_inferencer import SQLInferenceManager
from graflo.onto import DBType

if TYPE_CHECKING:
    from graflo.architecture.tables.manifest import VersionDiff
    from graflo.connections.kinds import AnyConnection
    from graflo.hq.discovery import Discovery
    from graflo.migrate.drift import LiveSchemaDrift

logger = logging.getLogger(__name__)


def _graph_target_namespace_unset(target_db_config: DBConfig) -> bool:
    """Return True if the connection has no graph/database/space name yet (per DB kind)."""
    db_type = target_db_config.connection_type
    if db_type == DBType.MEMGRAPH:
        return target_db_config.database is None
    if db_type in (DBType.TIGERGRAPH, DBType.NEBULA):
        return target_db_config.schema_name is None
    return target_db_config.database is None


def _assign_graph_target_namespace(target_db_config: DBConfig, namespace: str) -> None:
    """Write ``namespace`` to the DB-specific field that names the target graph/space."""
    db_type = target_db_config.connection_type
    if db_type in (DBType.TIGERGRAPH, DBType.NEBULA):
        target_db_config.schema_name = namespace
    else:
        target_db_config.database = namespace


def _resolve_graph_target_namespace(
    schema: Schema,
    graph_target_namespace: str | None,
    db_flavor: DBType | None = None,
) -> str:
    """Prefer explicit call arg, then profile target_namespace, then sanitized metadata name."""
    return schema.effective_namespace(db_flavor, graph_target_namespace)


def _ensure_graph_target_namespace(
    schema: Schema,
    target_db_config: DBConfig,
    graph_target_namespace: str | None,
) -> None:
    if not target_db_config.can_be_target():
        return
    if not _graph_target_namespace_unset(target_db_config):
        return
    if (
        graph_target_namespace is None
        and target_db_config.connection_type == DBType.NEO4J
    ):
        # Neo4j uses the schema's namespace only where that database exists or
        # can be created (not on Community); its connection decides.
        return
    resolved = _resolve_graph_target_namespace(
        schema, graph_target_namespace, target_db_config.connection_type
    )
    _assign_graph_target_namespace(target_db_config, resolved)


class GraphEngine:
    """Orchestrator for graph database operations.

    GraphEngine coordinates schema inference, connector creation, schema definition,
    and data ingestion, providing a unified interface for working with graph databases.

    The typical workflow is:
    1. infer_schema() - Infer schema from source database (if possible)
    2. create_bindings() - Create bindings mapping resources to data sources (if possible)
    3. create_target_namespace() / define_schema() - Ensure namespace (optional) and define schema
    4. ingest() - Ingest data into the target database

    Attributes:
        target_db_flavor: Target database flavor for schema sanitization
        resource_mapper: ResourceMapper instance for connector creation
    """

    def __init__(
        self,
        target_db_flavor: DBType = DBType.ARANGO,
    ):
        """Initialize the GraphEngine.

        Args:
            target_db_flavor: Target database flavor for schema sanitization
        """
        self.target_db_flavor = target_db_flavor
        self.resource_mapper = ResourceMapper()
        self.connection_provider: ConnectionProvider = EmptyConnectionProvider()

    def introspect(
        self,
        postgres_config: PostgresConfig,
        schema_name: str | None = None,
        include_raw_tables: bool = True,
        entity_tables: list[str] | None = None,
    ) -> SchemaIntrospectionResult:
        """Introspect PostgreSQL schema and return a serializable result.

        Args:
            postgres_config: PostgresConfig instance
            schema_name: Schema name to introspect (defaults to config schema_name or 'public')
            entity_tables: Tables that are entities whatever their shape; a
                table with two foreign keys is otherwise read as a relationship.

        Returns:
            SchemaIntrospectionResult: Introspection result (vertex_tables, edge_tables,
                raw_tables, schema_name, reference_edges, skipped_tables) suitable
                for serialization.
        """
        with PostgresConnection(postgres_config) as postgres_conn:
            inferencer = SQLInferenceManager(
                conn=postgres_conn,
                target_db_flavor=self.target_db_flavor,
            )
            return inferencer.introspect(
                schema_name=schema_name,
                include_raw_tables=include_raw_tables,
                entity_tables=entity_tables,
            )

    def discover(
        self, connection: "AnyConnection", *, limit: int = DEFAULT_DISCOVERY_LIMIT
    ) -> "Discovery":
        """What *connection* offers to read: tables, classes, topics or files.

        A pick of the result becomes bindings (``Discovery.bindings``), sampled
        with :meth:`sample_resources`. See :func:`graflo.hq.discovery.discover`.
        """
        from graflo.hq.discovery import discover

        return discover(connection, limit=limit)

    def sample_resources(
        self,
        bindings: Bindings,
        *,
        connection_provider: ConnectionProvider,
        resources: list[str] | None = None,
        max_docs: int = DEFAULT_MAX_DOCS,
        source_name: str = "bindings",
    ) -> "SourceSample":
        """Sample documents from every resource *bindings* wire up.

        The returned :class:`~graflo.architecture.onto_sample.SourceSample` holds
        pure JSON documents per resource, each recording its connector. It is
        the shared input for schema inference — algorithmic or agentic — and
        ``SourceSample.samples_by_resource`` is the shape cross-resource identity
        inference consumes directly.

        Args:
            bindings: Connectors, their resources and their ``conn_proxy`` wiring.
            connection_provider: Resolves each ``conn_proxy`` (and its
                credentials) the way ingestion does.
            resources: Restrict sampling to these resource names.
            max_docs: Cap on documents fetched per resource.
            source_name: The logical source name recorded on the sample.

        Returns:
            SourceSample: Per-resource samples with connector provenance.
        """
        from graflo.hq.sampler import ResourceSampler

        return ResourceSampler(max_docs=max_docs).sample_bindings(
            bindings,
            connection_provider=connection_provider,
            resources=resources,
            source_name=source_name,
        )

    def infer_manifest(
        self,
        postgres_config: PostgresConfig,
        schema_name: str | None = None,
        fuzzy_threshold: float = 0.8,
        discard_disconnected_vertices: bool = False,
        entity_tables: list[str] | None = None,
    ) -> GraphManifest:
        """Infer a GraphManifest from PostgreSQL database.

        Args:
            postgres_config: PostgresConfig instance
            schema_name: Schema name to introspect (defaults to config schema_name or 'public')
            fuzzy_threshold: Similarity threshold for fuzzy matching (0.0 to 1.0, default 0.8)
            discard_disconnected_vertices: If True, remove vertices that do not take part in
                any relation (and resources/actors that reference them). Default False.
            entity_tables: Tables that are entities whatever their shape; a
                table with two foreign keys is otherwise read as a relationship.

        Returns:
            GraphManifest: Inferred manifest with schema, ingestion model, and bindings.
        """
        with PostgresConnection(postgres_config) as postgres_conn:
            inferencer = SQLInferenceManager(
                conn=postgres_conn,
                target_db_flavor=self.target_db_flavor,
                fuzzy_threshold=fuzzy_threshold,
            )
            artifacts = inferencer.infer_artifacts(
                schema_name=schema_name, entity_tables=entity_tables
            )
            schema, ingestion_model = artifacts.schema, artifacts.ingestion_model
            bindings, provider = (
                self.resource_mapper.create_bindings_with_provider_from_introspection(
                    introspection_result=artifacts.introspection_result,
                    conn=postgres_conn,
                    schema_name=schema_name,
                )
            )
            self.connection_provider = provider
        if discard_disconnected_vertices:
            disconnected = schema.remove_disconnected_vertices()
            ingestion_model.prune_to_graph(
                schema.core_schema, disconnected=disconnected
            )
            connected_resources = {
                resource.name for resource in ingestion_model.resources
            }
            connectors = list(bindings.connectors)
            resource_connector = list(bindings.resource_connector)
            connector_connection = list(bindings.connector_connection)

            connector_refs_all = set()
            for connector in connectors:
                connector_refs_all.add(connector.hash)
                if connector.name:
                    connector_refs_all.add(connector.name)
            filtered_resource_connector = []
            mapped_connector_refs = set()
            for mapping in resource_connector:
                if isinstance(mapping, dict):
                    resource_name = mapping.get("resource")
                    connector_ref = mapping.get("connector")
                else:
                    resource_name = mapping.resource
                    connector_ref = mapping.connector
                if (
                    resource_name in connected_resources
                    and isinstance(connector_ref, str)
                    and connector_ref in connector_refs_all
                ):
                    filtered_resource_connector.append(mapping)
                    mapped_connector_refs.add(connector_ref)
            filtered_connectors = [
                connector
                for connector in connectors
                if connector.resource_name in connected_resources
                or connector.hash in mapped_connector_refs
                or (
                    connector.name is not None
                    and connector.name in mapped_connector_refs
                )
            ]
            valid_connector_refs = set()
            for connector in filtered_connectors:
                valid_connector_refs.add(connector.hash)
                if connector.name:
                    valid_connector_refs.add(connector.name)
            filtered_connector_connection = []
            for mapping in connector_connection:
                if isinstance(mapping, dict):
                    connector_ref = mapping.get("connector")
                else:
                    connector_ref = mapping.connector
                if connector_ref in valid_connector_refs:
                    filtered_connector_connection.append(mapping)
            bindings_dict = bindings.to_dict(skip_defaults=False)
            bindings_dict["connectors"] = filtered_connectors
            bindings_dict["resource_connector"] = filtered_resource_connector
            bindings_dict["connector_connection"] = filtered_connector_connection
            bindings = Bindings.from_dict(bindings_dict)
        manifest = GraphManifest(
            graph_schema=schema, ingestion_model=ingestion_model, bindings=bindings
        )
        # Apply DB-flavor-specific sanitization a posteriori (reserved words,
        # TigerGraph identity normalization, etc.). Sanitizer is the single
        # entry point that maps `target_db_flavor` to the corresponding
        # evolution ops.
        Sanitizer(self.target_db_flavor).sanitize_manifest(manifest)
        return manifest

    def create_bindings(
        self,
        postgres_config: PostgresConfig,
        schema_name: str | None = None,
        datetime_columns: dict[str, str] | None = None,
        type_lookup_overrides: dict[str, dict] | None = None,
        include_raw_tables: bool = False,
    ) -> Bindings:
        """Create Bindings from PostgreSQL tables.

        Args:
            postgres_config: PostgresConfig instance
            schema_name: Schema name to introspect
            datetime_columns: Optional mapping of resource/table name to datetime
                column name for date-range filtering (sets ``time_filter.column`` per
                ``TableConnector``). Use with IngestionParams.datetime_after /
                datetime_before.
            type_lookup_overrides: Optional mapping of table name to type_lookup
                spec for edge tables where source/target types come from a
                lookup table. Each value: {table, identity, type_column,
                source, target, relation?}.

        Returns:
            Bindings: Bindings object with TableConnector instances for all tables
        """
        with PostgresConnection(postgres_config) as postgres_conn:
            bindings, provider = (
                self.resource_mapper.create_bindings_with_provider_from_postgres(
                    conn=postgres_conn,
                    schema_name=schema_name,
                    datetime_columns=datetime_columns,
                    type_lookup_overrides=type_lookup_overrides,
                    include_raw_tables=include_raw_tables,
                )
            )
        self.connection_provider = provider
        return bindings

    def _prepare_target_schema(
        self,
        manifest: GraphManifest,
        target_db_config: DBConfig,
        graph_target_namespace: str | None,
    ) -> Schema:
        """*manifest*'s schema as the target stores it, on a copy.

        The copy is pointed at the target's flavor and has the target's
        physical names folded in, which is what DDL declares; the manifest's
        own schema is not changed.
        """
        authored = manifest.require_schema()
        _ensure_graph_target_namespace(
            authored, target_db_config, graph_target_namespace
        )
        schema = authored.model_copy(deep=True)
        schema.db_profile.db_flavor = target_db_config.connection_type
        schema.finish_init()
        return physical_schema(schema, target_db_config.connection_type)

    def create_target_namespace(
        self,
        manifest: GraphManifest,
        target_db_config: DBConfig,
        graph_target_namespace: str | None = None,
    ) -> None:
        """Create the target graph/database/space namespace if absent (op 1 only).

        Args:
            manifest: GraphManifest with schema block (used for namespace resolution).
            target_db_config: Target database connection configuration.
            graph_target_namespace: Optional override for the namespace name.
        """
        schema = self._prepare_target_schema(
            manifest, target_db_config, graph_target_namespace
        )
        with ConnectionManager(connection_config=target_db_config) as db_client:
            db_client.ensure_target_namespace(schema, create=True)

    def define_schema(
        self,
        manifest: GraphManifest,
        target_db_config: DBConfig,
        *,
        recreate_schema: bool = False,
        create_namespace: bool = True,
        graph_target_namespace: str | None = None,
    ) -> None:
        """Ensure namespace (optional) and define schema in the target database.

        By default GraFlo creates the graph/database/space if missing, then applies
        vertex/edge DDL and indexes. Set ``create_namespace=False`` when the
        namespace was pre-provisioned by an administrator.

        Args:
            manifest: GraphManifest with schema block.
            target_db_config: Target database connection configuration
            recreate_schema: If True, drop existing schema artifacts and define anew.
                If False and schema artifacts already exist, raises SchemaExistsError.
            create_namespace: If True (default), create the namespace when missing.
                If False, require an existing namespace or raise NamespaceNotFoundError.
            graph_target_namespace: Optional target graph/database/space name.
        """
        schema = self._prepare_target_schema(
            manifest, target_db_config, graph_target_namespace
        )

        with ConnectionManager(connection_config=target_db_config) as db_client:
            db_client.ensure_target_namespace(schema, create=create_namespace)
            db_client.apply_target_schema(
                schema,
                recreate=recreate_schema,
                create_namespace=create_namespace,
            )

    def define_and_ingest(
        self,
        manifest: GraphManifest,
        target_db_config: DBConfig,
        ingestion_params: IngestionParams | None = None,
        connection_provider: ConnectionProvider | None = None,
        recreate_schema: bool | None = None,
        clear_data: bool | None = None,
        create_namespace: bool = True,
        graph_target_namespace: str | None = None,
    ) -> None:
        """Define schema and ingest data into the graph database in one operation.

        This is a convenience method that chains define_schema() and ingest().
        It's the recommended way to set up and populate a graph database.

        Args:
            manifest: GraphManifest with schema/ingestion/bindings blocks.
            target_db_config: Target database connection configuration
            ingestion_params: IngestionParams instance with ingestion configuration.
                If None, uses default IngestionParams()
            recreate_schema: If True, drop existing schema and define new one.
                If None, defaults to False. When False and schema already exists,
                define_schema raises SchemaExistsError and the script halts.
            clear_data: If True, remove existing data before ingestion (schema unchanged).
                If None, uses ingestion_params.clear_data.
            create_namespace: Passed to ``define_schema`` (default True).
            graph_target_namespace: Optional target graph/database/space name; passed
                to both ``define_schema`` and ``ingest`` for consistent resolution.
        """
        ingestion_params = ingestion_params or IngestionParams()
        if clear_data is None:
            clear_data = ingestion_params.clear_data
        if recreate_schema is None:
            recreate_schema = False

        self._validated_caster(manifest, target_db_config, ingestion_params)
        if ingestion_params.mode == "bulk":
            # A bulk run defines the schema itself, through the first-write guard.
            self.ingest(
                manifest=manifest,
                target_db_config=target_db_config,
                ingestion_params=ingestion_params,
                connection_provider=connection_provider,
                graph_target_namespace=graph_target_namespace,
                recreate_schema=recreate_schema,
            )
            return

        # Define schema first (halts with SchemaExistsError if schema exists and recreate_schema is False)
        self.define_schema(
            manifest=manifest,
            target_db_config=target_db_config,
            recreate_schema=recreate_schema,
            create_namespace=create_namespace,
            graph_target_namespace=graph_target_namespace,
        )

        # Then ingest data (clear_data is applied inside ingest() when ingestion_params.clear_data)
        ingestion_params = ingestion_params.model_copy(
            update={"clear_data": clear_data}
        )
        self.ingest(
            manifest=manifest,
            target_db_config=target_db_config,
            ingestion_params=ingestion_params,
            connection_provider=connection_provider,
            graph_target_namespace=graph_target_namespace,
        )

    def ingest(
        self,
        manifest: GraphManifest,
        target_db_config: DBConfig | None,
        ingestion_params: IngestionParams | None = None,
        connection_provider: ConnectionProvider | None = None,
        graph_target_namespace: str | None = None,
        data_source_registry: DataSourceRegistry | None = None,
        *,
        recreate_schema: bool = False,
    ) -> None:
        """Ingest data into the graph database.

        If ingestion_params.clear_data is True, removes all existing data
        (without touching the schema) before ingestion.

        Args:
            manifest: GraphManifest with schema/ingestion/bindings blocks.
            target_db_config: The target: a database, or a graph-tables
                store, into which the run writes one version.
            ingestion_params: IngestionParams instance with ingestion configuration.
                If None, uses default IngestionParams()
            graph_target_namespace: Same semantics as ``define_schema``; use when
                calling ``ingest`` without a prior ``define_schema`` on this config.
            data_source_registry: Sources to read, by resource, instead of the
                ones the manifest's bindings declare.
            recreate_schema: Bulk mode only: drop the target's schema before the
                run defines it, instead of refusing an existing one.
        """
        schema = manifest.require_schema()
        bindings = manifest.bindings

        if target_db_config is not None:
            _ensure_graph_target_namespace(
                schema, target_db_config, graph_target_namespace
            )

        ingestion_params = ingestion_params or IngestionParams()
        caster = self._validated_caster(manifest, target_db_config, ingestion_params)
        if ingestion_params.clear_data and target_db_config is not None:
            with ConnectionManager(connection_config=target_db_config) as db_client:
                clear_result = db_client.clear_data(
                    physical_schema(schema, target_db_config.connection_type)
                )
                if inspect.isawaitable(clear_result):
                    raise TypeError(
                        "clear_data must be synchronous so ingestion only starts "
                        "after data clearing has completed."
                    )

        caster.ingest(
            target_db_config=target_db_config,
            bindings=bindings or Bindings(),
            ingestion_params=ingestion_params,
            connection_provider=connection_provider or self.connection_provider,
            data_source_registry=data_source_registry,
            recreate_schema=recreate_schema,
        )

    @staticmethod
    def _validated_caster(
        manifest: GraphManifest,
        target_db_config: DBConfig | None,
        ingestion_params: IngestionParams,
    ) -> Caster:
        """A caster for this run, its references already checked.

        Runs before ``clear_data`` or ``define_schema`` touch the target, so a
        manifest the run refuses leaves the database as it was.
        """
        caster = Caster(
            schema=manifest.require_schema(),
            ingestion_model=manifest.require_ingestion_model(),
            ingestion_params=ingestion_params,
        )
        caster.validate_run(
            target_db_config, manifest.bindings or Bindings(), ingestion_params
        )
        return caster

    # ------------------------------------------------------------------
    # RDF / SPARQL inference
    # ------------------------------------------------------------------

    def infer_schema_from_rdf(
        self,
        source: str | Path,
        *,
        endpoint_url: str | None = None,
        graph_uri: str | None = None,
        schema_name: str | None = None,
    ) -> tuple[Schema, IngestionModel]:
        """Infer a graflo Schema from an RDF / OWL ontology.

        Reads the TBox (class and property declarations) and produces
        vertices (from ``owl:Class``), fields (from ``owl:DatatypeProperty``),
        and edges (from ``owl:ObjectProperty`` with domain/range).

        Args:
            source: Path to an RDF file (e.g. ``ontology.ttl``) or a base
                URL when using *endpoint_url*.
            endpoint_url: Optional SPARQL endpoint to CONSTRUCT the
                ontology from.
            graph_uri: Named graph containing the ontology.
            schema_name: Name for the resulting schema.

        Returns:
            tuple[Schema, IngestionModel]: fully initialised schema and ingestion model.
        """
        from graflo.hq.rdf_inferencer import RdfInferenceManager

        mgr = RdfInferenceManager(target_db_flavor=self.target_db_flavor)
        return mgr.infer_schema(
            source,
            endpoint_url=endpoint_url,
            graph_uri=graph_uri,
            schema_name=schema_name,
        )

    def create_bindings_from_rdf(
        self,
        source: str | Path,
        *,
        endpoint_url: str | None = None,
        graph_uri: str | None = None,
        sparql_config: SparqlEndpointConfig | None = None,
    ) -> Bindings:
        """Create :class:`Bindings` from an RDF ontology.

        One :class:`SparqlConnector` is created per ``owl:Class`` found in the
        ontology.

        Args:
            source: Path to an RDF file or base URL.
            endpoint_url: SPARQL endpoint for the *data* (ABox).
            graph_uri: Named graph containing the data.
            sparql_config: Optional :class:`SparqlEndpointConfig` to attach
                to the resulting connectors for authentication.

        Returns:
            Bindings with SPARQL connectors for each class.
        """
        from graflo.hq.rdf_inferencer import RdfInferenceManager

        mgr = RdfInferenceManager(target_db_flavor=self.target_db_flavor)
        bindings = mgr.create_bindings(
            source,
            endpoint_url=endpoint_url,
            graph_uri=graph_uri,
        )

        provider: ConnectionProvider
        if sparql_config:
            conn_proxy = "sparql_source"
            provider = InMemoryConnectionProvider({conn_proxy: sparql_config})

            # Wire all SPARQL connectors to the same credential proxy.
            from graflo.architecture.contract.bindings import SparqlConnector

            for connector in bindings.connectors:
                if isinstance(connector, SparqlConnector):
                    bindings.bind_connector_to_conn_proxy(connector, conn_proxy)
        else:
            provider = EmptyConnectionProvider()
        self.connection_provider = provider
        return bindings

    # ------------------------------------------------------------------
    # Graph source export / migration
    # ------------------------------------------------------------------

    def _introspect_and_export_from_graph(
        self,
        source_config: DBConfig,
        *,
        schema_name: str | None = None,
        sample_limit: int = 100,
        data_limit: int | None = None,
    ) -> tuple[Schema, GraphContainer]:
        """Open one source connection, introspect schema, and export data."""
        # Export is the stronger of the two capabilities used here, so it is the
        # one to require: a backend that can introspect but not dump the graph
        # cannot satisfy this call.
        conn = ConnectionManager.open_read_connection(
            source_config, require=ConnectionCapability.GRAPH_EXPORT
        )
        try:
            schema = conn.introspect_graph_schema(
                schema_name=schema_name, sample_limit=sample_limit
            )
            data = conn.export_graph_container(schema, limit=data_limit)
        finally:
            conn.close()
        return schema, data

    def _export_from_graph(
        self, source_config: DBConfig, schema: Schema, *, data_limit: int | None
    ) -> GraphContainer:
        """Export the source graph described by *schema*."""
        conn = ConnectionManager.open_read_connection(
            source_config, require=ConnectionCapability.GRAPH_EXPORT
        )
        try:
            return conn.export_graph_container(schema, limit=data_limit)
        finally:
            conn.close()

    def _sanitize_schema_for_target(
        self, schema: Schema, target_db_flavor: DBType
    ) -> Schema:
        """Apply target DB flavor and sanitization to an introspected schema."""
        schema.db_profile.db_flavor = target_db_flavor
        manifest = GraphManifest(
            graph_schema=schema,
            ingestion_model=IngestionModel(resources=[]),
        )
        Sanitizer(target_db_flavor).sanitize_manifest(manifest)
        return manifest.require_schema()

    def _resolve_target_schema(self, schema: Schema, target_config: DBConfig) -> Schema:
        """*schema* sanitized for the target; a graph-tables store keeps it as authored."""
        if target_config.connection_type == DBType.GRAPH_TABLES:
            return schema
        return self._sanitize_schema_for_target(schema, target_config.connection_type)

    def infer_schema_from_graph(
        self,
        source_config: DBConfig,
        *,
        schema_name: str | None = None,
        sample_limit: int = 100,
        target_db_flavor: DBType | None = None,
    ) -> Schema:
        """Infer a graflo Schema from a graph database source.

        Requires only schema introspection, which every backend provides.
        """
        conn = ConnectionManager.open_read_connection(
            source_config, require=ConnectionCapability.SCHEMA_INTROSPECTION
        )
        try:
            schema = conn.introspect_graph_schema(
                schema_name=schema_name, sample_limit=sample_limit
            )
        finally:
            conn.close()
        flavor = (
            target_db_flavor if target_db_flavor is not None else self.target_db_flavor
        )
        return self._sanitize_schema_for_target(schema, flavor)

    def diff_live_schema(
        self,
        conn_conf: DBConfig,
        schema: Schema,
        *,
        sample_limit: int = 100,
    ) -> "LiveSchemaDrift":
        """What the live database holds that *schema* does not declare, and back.

        Introspects the database behind *conn_conf* and compares it with
        *schema* by presence only: vertex types, edge types and property names.
        See :mod:`graflo.migrate.drift` for why types, identities and indexes
        are left out.

        Args:
            conn_conf: The database to inspect.
            schema: The schema it is supposed to follow.
            sample_limit: Rows examined per type on backends that sample.

        Returns:
            LiveSchemaDrift: the differences, flagged as sampled when the
            backend's introspection samples rows.
        """
        from graflo.migrate.drift import compare_live_schema

        conn = ConnectionManager.open_read_connection(
            conn_conf, require=ConnectionCapability.SCHEMA_INTROSPECTION
        )
        try:
            observed = conn.introspect_graph_schema(sample_limit=sample_limit)
            sampled = conn.schema_introspection_is_sampled
            flavor = conn.flavor
        finally:
            conn.close()
        return compare_live_schema(schema, observed, db_flavor=flavor, sampled=sampled)

    def delete_vertices(
        self,
        target_db_config: DBConfig,
        schema: Schema,
        vertex: str,
        key_docs: list[dict[str, Any]],
    ) -> None:
        """Remove vertices of type *vertex*, with every edge incident to them.

        Args:
            target_db_config: The database to remove them from.
            schema: The schema the graph was written with.
            vertex: Logical vertex type name.
            key_docs: One document per vertex, carrying its identity fields
                under logical names. A document missing one removes nothing.

        Raises:
            ValueError: If the target does not support deleting vertices.
        """
        writer = DBWriter(schema=schema, ingestion_model=IngestionModel(resources=[]))
        with write_run(target_db_config, schema):
            writer.delete_vertices(target_db_config, vertex, key_docs)

    def delete_edges(
        self,
        target_db_config: DBConfig,
        schema: Schema,
        edge_id: tuple[str, str, str | None],
        endpoints: list[tuple[dict[str, Any], dict[str, Any]]],
    ) -> None:
        """Remove the edges *edge_id* between the given endpoint pairs.

        Args:
            target_db_config: The database to remove them from.
            schema: The schema the graph was written with.
            edge_id: Logical ``(source, target, relation)`` of a declared edge.
            endpoints: ``(source, target)`` documents carrying each vertex's
                identity fields under logical names.

        Raises:
            ValueError: If the target does not support deleting edges, or the
                schema does not declare *edge_id*.
        """
        writer = DBWriter(schema=schema, ingestion_model=IngestionModel(resources=[]))
        with write_run(target_db_config, schema):
            writer.delete_edges(target_db_config, edge_id, endpoints)

    def delete_scoped(
        self,
        target_db_config: DBConfig,
        schema: Schema,
        field: str,
        value: Any,
        *,
        vertices: Sequence[str] = (),
        edges: Sequence[tuple[str, str, str | None]] = (),
    ) -> None:
        """Remove the vertices and edges of the given types whose *field* equals *value*.

        A removed vertex takes every edge incident to it, scoped or not.

        Args:
            target_db_config: The database to remove them from.
            schema: The schema the graph was written with.
            field: Logical scope field, declared on every type named.
            value: The scope; never ``None``.
            vertices: Logical vertex types.
            edges: Logical ``(source, target, relation)`` of declared edges.

        Raises:
            ValueError: If the target does not support scoped deletes, *value*
                is ``None``, an edge is not declared, or a type does not
                declare *field*.
        """
        writer = DBWriter(schema=schema, ingestion_model=IngestionModel(resources=[]))
        with write_run(target_db_config, schema):
            writer.delete_scoped(
                target_db_config, field, value, vertices=vertices, edges=edges
            )

    def export_graph(
        self,
        source_config: DBConfig,
        *,
        schema_name: str | None = None,
        sample_limit: int = 100,
        data_limit: int | None = None,
    ) -> GraFloOutput:
        """Export schema and data from a graph database into typed GraFlo output."""
        schema, data = self._introspect_and_export_from_graph(
            source_config,
            schema_name=schema_name,
            sample_limit=sample_limit,
            data_limit=data_limit,
        )
        return GraFloOutput(graph_schema=schema, data=data)

    def migrate_graph(
        self,
        source_config: DBConfig,
        target_config: DBConfig,
        *,
        recreate_schema: bool = True,
        create_namespace: bool = True,
        graph_target_namespace: str | None = None,
        sample_limit: int = 100,
        data_limit: int | None = None,
        clear_data: bool = False,
        schema: Schema | None = None,
    ) -> None:
        """Migrate schema and data from one graph-capable database to another.

        Reserved fields (an access label, a sync hash) are copied as stored on
        each element, never stamped anew, and stay reserved on the target.

        Args:
            source_config: The database to read.
            target_config: The database to write.
            recreate_schema: Drop and redefine the target schema.
            create_namespace: Create the target namespace if missing.
            graph_target_namespace: The target namespace, if not the default.
            sample_limit: Documents sampled per type to introspect the source.
            data_limit: At most this many elements per type.
            clear_data: Clear the target's data before writing.
            schema: The source's governed schema, read with instead of one
                introspected by sampling. Needed for a graph with reserved
                fields whose source does not record them as reserved.

        Raises:
            ValueError: The source schema is introspected, and a field named
                like a reserved aspect field is not marked reserved; pass the
                governed *schema* instead.
        """
        if schema is None:
            raw_schema, data = self._introspect_and_export_from_graph(
                source_config,
                sample_limit=sample_limit,
                data_limit=data_limit,
            )
            _refuse_unflagged_reserved(raw_schema)
        else:
            raw_schema = schema.model_copy(deep=True)
            data = self._export_from_graph(
                source_config, raw_schema, data_limit=data_limit
            )
        schema = self._resolve_target_schema(raw_schema, target_config)

        manifest = GraphManifest(
            graph_schema=schema,
            ingestion_model=IngestionModel(resources=[]),
        )

        self.define_schema(
            manifest=manifest,
            target_db_config=target_config,
            recreate_schema=recreate_schema,
            create_namespace=create_namespace,
            graph_target_namespace=graph_target_namespace,
        )

        if clear_data:
            with ConnectionManager(connection_config=target_config) as db_client:
                db_client.clear_data(
                    physical_schema(schema, target_config.connection_type)
                )

        ingestion_model = IngestionModel(resources=[])
        ingestion_model.finish_init(schema.core_schema)
        writer = DBWriter(schema=schema, ingestion_model=ingestion_model)
        with write_run(target_config, schema):
            try:
                asyncio.run(writer._write_trusted_copy(data, target_config))
            finally:
                writer.close()

    def load_version(
        self,
        root: str | Path | FilesConnConfig,
        target_db_config: DBConfig,
        snapshot_id: str | None = None,
        *,
        schema: Schema | None = None,
        mode: Literal["upsert", "bulk"] = "upsert",
        staging_dir: str | Path | None = None,
        batch_size: int = 10_000,
        recreate_schema: bool = False,
        graph_target_namespace: str | None = None,
    ) -> str:
        """Load a graph-tables version into a database; return the version's id.

        ``bulk`` writes into an empty target through its bulk writer and
        defines the schema itself; it needs a *staging_dir*, and the same one
        again resumes a stopped load. ``upsert`` writes into a target that may
        already hold a graph, whose schema the caller has defined. Reserved
        fields are written as the version holds them. Once the load completes,
        the store records that the target holds the version
        (``targets/<target-id>.yaml``).

        Args:
            root: The graph-tables store: a local directory, an ``s3://``
                URL (credentials from boto3's standard chain) or a files
                connection naming endpoint and credentials.
            target_db_config: The database to write.
            snapshot_id: The version; the store's latest when None.
            schema: A schema to write under instead of the version's own,
                for example to store the tables differently; it must give the
                version's tables.
            mode: ``bulk`` or ``upsert``.
            staging_dir: Bulk only: a new or resumable staging directory.
            batch_size: Upsert only: rows per write.
            recreate_schema: Bulk only: drop the target's schema first
                instead of refusing an existing one.
            graph_target_namespace: As for :meth:`ingest`.

        Raises:
            ValueError: The store holds no such version; *schema* gives other
                tables; or the mode's options do not fit.
        """
        from graflo.hq.tables.load import (
            holds_a_graph,
            load_bulk,
            load_schema,
            load_upsert,
        )
        from graflo.hq.tables.store import TablesStore, target_identity

        if mode == "bulk" and staging_dir is None:
            raise ValueError("a bulk load needs a staging directory")
        if mode == "upsert" and (staging_dir is not None or recreate_schema):
            raise ValueError(
                "staging_dir and recreate_schema are for a bulk load; for an "
                "upsert load, call define_schema first"
            )
        store = TablesStore(root).open()
        found = snapshot_id or store.latest()
        if found is None:
            raise ValueError(f"the store {store.root} holds no version")
        chosen = load_schema(store, found, target_db_config.connection_type, schema)
        _ensure_graph_target_namespace(chosen, target_db_config, graph_target_namespace)
        if mode == "bulk":
            assert staging_dir is not None
            load_bulk(
                chosen,
                store,
                found,
                target_db_config,
                Path(staging_dir),
                recreate=recreate_schema,
            )
            store.record_holds(target_identity(target_db_config), found, mode, chosen)
            return found
        target = target_identity(target_db_config)
        held_a_graph = holds_a_graph(chosen, target_db_config)
        load_upsert(chosen, store, found, target_db_config, batch_size=batch_size)
        if held_a_graph:
            # The target now holds the version and what it held before: no
            # version of the store, so an apply has nothing to start from.
            store.forget_holds(target)
            logger.warning(
                "%s held a graph before this load, so the store records no "
                "version for it; export it to a version before applying to it",
                target.target_id(),
            )
        else:
            store.record_holds(target, found, mode, chosen)
        return found

    def apply_version(
        self,
        root: str | Path | FilesConnConfig,
        target_db_config: DBConfig,
        snapshot_id: str | None = None,
        *,
        base: str | None = None,
        assume_holds: bool = False,
        schema: Schema | None = None,
        batch_size: int = 10_000,
        graph_target_namespace: str | None = None,
    ) -> "VersionDiff":
        """Bring a database from the graph-tables version it holds to *snapshot_id*.

        Only what changed between the two versions is written: inserted and
        updated rows are upserted as the new version holds them, then removed
        edges and vertices are deleted. The version the target holds is the
        one the store's watermark names (``targets/<target-id>.yaml``), which
        a completed load or apply records. Once the apply completes, the store
        records that the target holds *snapshot_id*. An interrupted apply is
        safe to run again.

        Args:
            root: The graph-tables store: a local directory, an ``s3://``
                URL (credentials from boto3's standard chain) or a files
                connection naming endpoint and credentials.
            target_db_config: The database to bring up to date; it must
                support deleting vertices and edges.
            snapshot_id: The version to bring it to; the store's latest when None.
            base: The version the target holds; it must be the one the
                watermark names, unless *assume_holds*.
            assume_holds: Take *base* as held whatever the watermark says,
                for a target written outside the store's loads and applies.
            schema: A schema to write under instead of the version's own; it
                must give the version's tables.
            batch_size: Rows per write.
            graph_target_namespace: As for :meth:`ingest`.

        Returns:
            The diff that was applied, with counts per table.

        Raises:
            ValueError: No watermark names what the target holds, or another
                version than *base*; the two versions give other tables; or
                the target cannot delete vertices and edges.
        """
        from graflo.hq.tables.apply import apply_to_target
        from graflo.hq.tables.load import load_schema
        from graflo.hq.tables.store import TablesStore

        store = TablesStore(root).open()
        found = snapshot_id or store.latest()
        if found is None:
            raise ValueError(f"the store {store.root} holds no version")
        chosen = load_schema(store, found, target_db_config.connection_type, schema)
        _ensure_graph_target_namespace(chosen, target_db_config, graph_target_namespace)
        return apply_to_target(
            chosen,
            store,
            found,
            target_db_config,
            base=base,
            assume_holds=assume_holds,
            batch_size=batch_size,
        )

    def export_version(
        self,
        root: str | Path | FilesConnConfig,
        source_db_config: DBConfig,
        staging_dir: str | Path,
        *,
        schema: Schema | None = None,
        page_size: int = 10_000,
        graph_target_namespace: str | None = None,
    ) -> str:
        """Write what a database holds as a new graph-tables version; return its id.

        The database is read type by type, a page at a time, and its rows are
        written as an emit writes them, so the version diffs against emitted
        ones. The store then records that the database holds the version.
        A stopped export resumes from the same *staging_dir*.

        Args:
            root: The graph-tables store: a local directory, an ``s3://``
                URL (credentials from boto3's standard chain) or a files
                connection naming endpoint and credentials.
            source_db_config: The database to read; it must support graph export.
            staging_dir: A new or resumable staging directory.
            schema: The schema the database was written under; by default the
                schema of the version the store records the database holds.
            page_size: Rows read per page.
            graph_target_namespace: As for :meth:`ingest`.

        Raises:
            ValueError: No schema is given and no version is recorded for the
                database; the database cannot export; or an edge takes its
                relation from the data.
            UndeclaredFieldsError: The database holds fields the schema does
                not declare.
        """
        from graflo.hq.tables.export import export_schema, export_version
        from graflo.hq.tables.store import TablesStore

        store = TablesStore(root).open(create=True)
        chosen = export_schema(store, source_db_config, schema)
        _ensure_graph_target_namespace(chosen, source_db_config, graph_target_namespace)
        manifest = export_version(
            chosen, store, source_db_config, Path(staging_dir), page_size=page_size
        )
        return manifest.id


def _refuse_unflagged_reserved(schema: Schema) -> None:
    """Refuse an introspected schema with an aspect's reserved field unmarked.

    Sampling sees a reserved field as an ordinary property; migrated as one, it
    would become readable and settable on the target while a read guard still
    trusts it.

    Raises:
        ValueError: A vertex type or edge declares such a field unmarked.
    """
    # Deferred: the aspects sit in evolution, and most migrations carry none.
    from graflo.architecture.evolution.aspects.access.plan import ACCESS_ZONES
    from graflo.architecture.evolution.aspects.sync.plan import SYNC_HASH

    names = {ACCESS_ZONES, SYNC_HASH}
    core = schema.core_schema
    found = sorted(
        {
            f"{owner}.{field.name}"
            for owner, fields in [
                *(
                    (name, core.vertex_config.properties(name))
                    for name in core.vertex_config.vertex_set
                ),
                *(
                    (f"{e.source}-{e.relation or ''}-{e.target}", e.properties)
                    for e in core.edge_config.values()
                ),
            ]
            for field in fields
            if field.name in names and not field.reserved
        }
    )
    if found:
        raise ValueError(
            f"the source schema was introspected, and {found} look like reserved "
            "fields it does not mark reserved; migrated as they are they would "
            "become readable. Pass the governed source schema as schema="
        )
