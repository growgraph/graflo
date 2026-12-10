"""Build a :class:`DataSourceRegistry` from :class:`Bindings` and schema models.

Handles file discovery, SQL table source creation (with auto-JOIN
enrichment and datetime filtering), and connector dispatch by bound source kind.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar

from graflo.architecture.contract.bindings import (
    APIConnector,
    BoundSourceKind,
    FileConnector,
    KafkaConnector,
    PushConnector,
    SparqlConnector,
    TableConnector,
    TemplatedConnector,
)
from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.ingestion.resource import iter_steps
from graflo.architecture.contract.ingestion.routing import (
    RoutedRecordFilter,
    routed_record_filter,
    routers_keep_subset,
)
from graflo.architecture.contract.ingestion.steps import VertexRouterActorConfig
from graflo.architecture.graph_types import EncodingType
from graflo.architecture.schema import Schema
from graflo.connections.onto import PostgresConfig, SparqlEndpointConfig
from graflo.connections.provider import (
    ConnectionProvider,
    EmptyConnectionProvider,
    connector_config,
)
from graflo.connections.sources import (
    FilesConnConfig,
    KafkaConnConfig,
    RestApiConnConfig,
)
from graflo.data_source.base import AbstractDataSource
from graflo.data_source.enumerated import EnumeratedDataSource, EnumeratedMember
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.data_source.sql import SQLConfig, SQLDataSource
from graflo.filter.sql import datetime_range_filter, values_in_filter

if TYPE_CHECKING:
    from graflo.architecture.contract.bindings import Bindings
    from graflo.data_source.api import APIConfig
    from graflo.filter.onto import FilterExpression
    from graflo.hq.caster import IngestionParams

logger = logging.getLogger(__name__)

_Templated = TypeVar("_Templated", bound=TemplatedConnector)


class RegistryBuilder:
    """Create a :class:`DataSourceRegistry` from :class:`Bindings`.

    Attributes:
        schema: Schema providing the resource definitions and vertex/edge config.
    """

    def __init__(self, schema: Schema, ingestion_model: IngestionModel):
        self.schema = schema
        self.ingestion_model = ingestion_model

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def build(
        self,
        bindings: Bindings,
        ingestion_params: IngestionParams,
        connection_provider: ConnectionProvider | None = None,
        *,
        strict: bool = False,
        pushed: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
    ) -> DataSourceRegistry:
        """Return a populated :class:`DataSourceRegistry`.

        For each ingestion resource, registers every bound connector (same
        resource may have multiple physical sources).

        A source that cannot be built -- no connector bound, no connection
        configuration registered, a registration error -- is logged and
        skipped; with *strict* the build raises once every resource has been
        tried, listing them all.

        *pushed* holds the records for push connectors, keyed by connector
        name. A push connector with nothing pushed is a source that cannot be
        built.
        """
        registry = DataSourceRegistry()
        provider = connection_provider or EmptyConnectionProvider()
        failures: list[str] = []

        resources_filter: set[str] | None = None
        if ingestion_params.resources is not None:
            resources_filter = set(ingestion_params.resources)

        connectors_filter: set[str] | None = None
        if ingestion_params.connectors is not None:
            connectors_filter = bindings.resolve_connector_refs_to_hashes(
                ingestion_params.connectors
            )

        for resource in self.ingestion_model.resources:
            resource_name = resource.name
            if resources_filter is not None and resource_name not in resources_filter:
                continue
            connectors = bindings.get_connectors_for_resource(resource_name)
            if not connectors:
                msg = f"No connectors bound for resource '{resource_name}'"
                logger.warning("%s, skipping", msg)
                failures.append(msg)
                continue

            for connector in connectors:
                if (
                    connectors_filter is not None
                    and connector.hash not in connectors_filter
                ):
                    continue
                cref = connector.name or connector.hash
                kind = connector.bound_source_kind()
                if not isinstance(connector, TableConnector):
                    self._report_unnarrowed(resource_name, connector)

                if kind == BoundSourceKind.FILE:
                    if not isinstance(connector, FileConnector):
                        msg = (
                            f"Connector '{cref}' for resource '{resource_name}' "
                            f"is not a FileConnector"
                        )
                        logger.warning("%s, skipping", msg)
                        failures.append(msg)
                        continue
                    try:
                        self._register_file_sources(
                            registry,
                            resource_name,
                            connector,
                            bindings,
                            ingestion_params,
                            provider,
                        )
                    except Exception as e:
                        msg = (
                            f"Failed to register FILE source for resource "
                            f"'{resource_name}' (connector '{cref}'): {e}"
                        )
                        if not strict:
                            logger.warning("%s, skipping", msg)
                        failures.append(msg)

                elif kind == BoundSourceKind.SQL_TABLE:
                    if not isinstance(connector, TableConnector):
                        msg = (
                            f"Connector '{cref}' for resource '{resource_name}' "
                            f"is not a TableConnector"
                        )
                        logger.warning("%s, skipping", msg)
                        failures.append(msg)
                        continue
                    try:
                        self._register_sql_table_sources(
                            registry,
                            resource_name,
                            connector,
                            bindings,
                            ingestion_params,
                            provider,
                        )
                    except Exception as e:
                        msg = (
                            f"Failed to register SQL source for resource "
                            f"'{resource_name}' (connector '{cref}'): {e}"
                        )
                        if not strict:
                            logger.warning("%s, skipping", msg)
                        failures.append(msg)

                elif kind == BoundSourceKind.SPARQL:
                    if not isinstance(connector, SparqlConnector):
                        msg = (
                            f"Connector '{cref}' for resource '{resource_name}' "
                            f"is not a SparqlConnector"
                        )
                        logger.warning("%s, skipping", msg)
                        failures.append(msg)
                        continue
                    try:
                        self._register_sparql_sources(
                            registry,
                            resource_name,
                            connector,
                            bindings,
                            ingestion_params,
                            provider,
                        )
                    except Exception as e:
                        msg = (
                            f"Failed to register SPARQL source for resource "
                            f"'{resource_name}' (connector '{cref}'): {e}"
                        )
                        if not strict:
                            logger.warning("%s, skipping", msg)
                        failures.append(msg)

                elif kind == BoundSourceKind.API:
                    if not isinstance(connector, APIConnector):
                        msg = (
                            f"Connector '{cref}' for resource '{resource_name}' "
                            f"is not an APIConnector"
                        )
                        logger.warning("%s, skipping", msg)
                        failures.append(msg)
                        continue
                    try:
                        self._register_api_sources(
                            registry,
                            resource_name,
                            connector,
                            bindings,
                            ingestion_params,
                            provider,
                        )
                    except Exception as e:
                        msg = (
                            f"Failed to register API source for resource "
                            f"'{resource_name}' (connector '{cref}'): {e}"
                        )
                        if not strict:
                            logger.warning("%s, skipping", msg)
                        failures.append(msg)

                elif kind == BoundSourceKind.KAFKA:
                    if not isinstance(connector, KafkaConnector):
                        msg = (
                            f"Connector '{cref}' for resource '{resource_name}' "
                            f"is not a KafkaConnector"
                        )
                        logger.warning("%s, skipping", msg)
                        failures.append(msg)
                        continue
                    try:
                        self._register_kafka_sources(
                            registry,
                            resource_name,
                            connector,
                            bindings,
                            provider,
                        )
                    except Exception as e:
                        msg = (
                            f"Failed to register Kafka source for resource "
                            f"'{resource_name}' (connector '{cref}'): {e}"
                        )
                        if not strict:
                            logger.warning("%s, skipping", msg)
                        failures.append(msg)

                elif kind == BoundSourceKind.PUSH:
                    if not isinstance(connector, PushConnector):
                        msg = (
                            f"Connector '{cref}' for resource '{resource_name}' "
                            f"is not a PushConnector"
                        )
                        logger.warning("%s, skipping", msg)
                        failures.append(msg)
                        continue
                    records = (pushed or {}).get(connector.name)
                    if not records:
                        msg = (
                            f"Push connector '{cref}' for resource "
                            f"'{resource_name}': nothing was pushed"
                        )
                        if not strict:
                            logger.warning("%s, skipping", msg)
                        failures.append(msg)
                        continue
                    self._register_push_source(
                        registry, resource_name, connector, records
                    )

                else:
                    msg = (
                        f"Unsupported bound source kind '{kind}' "
                        f"for resource '{resource_name}' (connector '{cref}')"
                    )
                    logger.warning("%s, skipping", msg)
                    failures.append(msg)

        if strict and failures:
            details = "\n".join(f"- {item}" for item in failures)
            raise ValueError(f"Registry build failed in strict mode:\n{details}")

        return registry

    # ------------------------------------------------------------------
    # File sources
    # ------------------------------------------------------------------

    @staticmethod
    def discover_files(
        fpath: Path | str, connector: FileConnector, limit_files: int | None = None
    ) -> list[Path]:
        """Discover files matching *connector* in a directory.

        Args:
            fpath: Directory to search in.
            connector: Connector used to match files.
            limit_files: Optional cap on the number of files returned.

        Returns:
            Matching file paths.
        """
        if connector.sub_path is None:
            raise ValueError("connector.sub_path is required")
        path = Path(fpath) if isinstance(fpath, str) else fpath

        candidates = path.rglob("*") if connector.recursive else path.iterdir()
        files = sorted(
            f
            for f in candidates
            if f.is_file()
            and (
                True
                if connector.regex is None
                else re.search(connector.regex, f.name) is not None
            )
        )

        if limit_files is not None:
            files = files[:limit_files]

        return files

    def _register_file_sources(
        self,
        registry: DataSourceRegistry,
        resource_name: str,
        connector: FileConnector,
        bindings: Bindings,
        ingestion_params: IngestionParams,
        connection_provider: ConnectionProvider,
    ) -> None:
        encoding = self.ingestion_model.fetch_resource_config(resource_name).encoding
        sources = self.file_sources(
            connector,
            bindings,
            connection_provider,
            limit_files=ingestion_params.limit_files,
            encoding=encoding,
        )
        logger.info(
            "For resource name %s %d files were found", resource_name, len(sources)
        )
        for file_source in sources:
            registry.register(file_source, resource_name=resource_name)

    @classmethod
    def file_sources(
        cls,
        connector: FileConnector,
        bindings: Bindings,
        connection_provider: ConnectionProvider,
        *,
        limit_files: int | None = None,
        encoding: EncodingType = EncodingType.UTF_8,
    ) -> list[AbstractDataSource]:
        """One data source per file *connector* matches.

        With a ``conn_proxy`` the files are found under that files connection's
        root, a local directory or an S3 prefix; without one, under the local
        ``sub_path``.
        """
        if bindings.get_conn_proxy_for_connector(connector) is None:
            return [
                DataSourceFactory.create_file_data_source(
                    path=path, file_type=connector.file_type, encoding=encoding
                )
                for path in cls.discover_files(
                    connector.sub_path.expanduser(),
                    connector=connector,
                    limit_files=limit_files,
                )
            ]
        from graflo.data_source.files import file_data_source, list_files

        files = connector_config(
            connector, bindings, connection_provider, FilesConnConfig
        )
        return [
            file_data_source(
                files, relative, file_type=connector.file_type, encoding=encoding
            )
            for relative in list_files(files, connector, limit=limit_files)
        ]

    # ------------------------------------------------------------------
    # SQL / table sources
    # ------------------------------------------------------------------

    def _register_sql_table_sources(
        self,
        registry: DataSourceRegistry,
        resource_name: str,
        connector: TableConnector,
        bindings: Bindings,
        ingestion_params: IngestionParams,
        connection_provider: ConnectionProvider,
    ) -> None:
        """Register SQL table data sources for a resource.

        Uses SQLDataSource with batch processing (cursors) instead of loading
        all data into memory.

        When the matching Resource has edge actors with ``match_source`` /
        ``match_target`` and the source/target vertex types have known
        table connectors, JoinClauses and IS_NOT_NULL filters are auto-generated
        on the connector before building the SQL query.
        """
        postgres_config = connector_config(
            connector, bindings, connection_provider, PostgresConfig
        )

        table_name = connector.table_name
        schema_name = connector.schema_name
        effective_schema = schema_name or postgres_config.schema_name or "public"

        try:
            # The run's date range is one more condition on the connector's
            # query: it applies whether the column comes from the connector or
            # from the run, beside any window the connector declares itself.
            date_column = connector.date_field or ingestion_params.datetime_column
            run_filters = []
            if ingestion_params.datetime_after or ingestion_params.datetime_before:
                if date_column:
                    date_range = datetime_range_filter(
                        ingestion_params.datetime_after,
                        ingestion_params.datetime_before,
                        date_column,
                    )
                    if date_range is not None:
                        run_filters.append(date_range)
                else:
                    logger.warning(
                        "datetime_after/datetime_before set but no date column: "
                        "set TableConnector.date_field or IngestionParams.datetime_column for resource %s",
                        resource_name,
                    )

            statement = self.table_statement(
                connector,
                resource_name,
                bindings,
                effective_schema,
                run_filters=run_filters,
            )
            if statement is None:
                return
            query, params = statement

            connection_string = postgres_config.to_sqlalchemy_connection_string()

            sql_config = SQLConfig(
                connection_string=connection_string,
                query=query,
                params=params,
            )
            sql_source = SQLDataSource(config=sql_config)

            registry.register(sql_source, resource_name=resource_name)

            logger.info(
                f"Created SQL data source for table '{effective_schema}.{table_name}' "
                f"mapped to resource '{resource_name}' "
                f"(will process in batches of {ingestion_params.batch_size})"
            )
        except Exception as e:
            logger.error(
                f"Failed to create data source for PostgreSQL table '{resource_name}': {e}",
                exc_info=True,
            )
            raise

    def table_statement(
        self,
        connector: TableConnector,
        resource_name: str,
        bindings: Bindings,
        effective_schema: str,
        *,
        run_filters: Sequence[FilterExpression] = (),
    ) -> tuple[str, dict[str, Any]] | None:
        """The statement ingestion runs for *connector* feeding *resource_name*.

        The connector's own query, with the joins an edge resource's
        ``match_source`` / ``match_target`` need (added to *connector*), the
        condition its routers keep, and *run_filters*, as
        :meth:`TableConnector.build_statement` gives it: the query and its
        bound values. ``None`` when the resource routes none of its records,
        so nothing is to be read.

        Raises:
            ValueError: A router routes on a field the connector does not output.
        """
        from graflo.hq.auto_join import enrich_edge_connector_with_joins

        if connector.view is None and not connector.joins:
            enrich_edge_connector_with_joins(
                resource=self.ingestion_model.fetch_resource(resource_name),
                connector=connector,
                bindings=bindings,
                vertex_config=self.schema.core_schema.vertex_config,
            )

        routed = self._routed_records(resource_name).fields
        if routed == {}:
            logger.warning(
                "Connector '%s' is not read: resource '%s' routes no value "
                "of its records to a class",
                connector.name or connector.hash,
                resource_name,
            )
            return None

        filters = list(run_filters)
        if routed is not None:
            missing = sorted(f for f in routed if connector.lacks_output(f))
            if missing:
                raise ValueError(
                    f"resource '{resource_name}' routes on {missing}, which "
                    f"connector '{connector.name or connector.hash}' does not "
                    "output; a vertex_router's type_field names a field of "
                    "the source"
                )
            pushed = self._routed_filter(connector, routed)
            if pushed is not None:
                filters.append(pushed)
                logger.info(
                    "Connector '%s' reads only the records resource '%s' routes: %s",
                    connector.name or connector.hash,
                    resource_name,
                    _describe(routed),
                )
            else:
                self._report_unnarrowed(resource_name, connector)
        else:
            self._report_unnarrowed(resource_name, connector)

        return connector.build_statement(effective_schema, extra_filters=filters)

    def _routed_records(self, resource_name: str) -> RoutedRecordFilter:
        """Which records of *resource_name* its routers keep; see :func:`routed_record_filter`."""
        pipeline = self.ingestion_model.fetch_resource_config(resource_name).pipeline
        return routed_record_filter(
            pipeline,
            self.schema.core_schema.vertex_config.vertex_set,
            self.ingestion_model.transforms_by_name,
        )

    @staticmethod
    def _routed_filter(
        connector: TableConnector, routed: Mapping[str, frozenset[Any]]
    ) -> FilterExpression | None:
        """*routed* as a condition on *connector*'s query; ``None`` if it cannot be one."""
        columns: dict[str, set[Any]] = {}
        for field, values in routed.items():
            column = connector.source_column(field)
            if column is None:
                return None
            columns.setdefault(column, set()).update(values)
        return values_in_filter(columns)

    def _report_unnarrowed(self, resource_name: str, connector: Any) -> None:
        """Say when *connector* reads records its resource's routers drop.

        When routing cannot narrow the resource (a step produces records
        without a router, or a routed ``type_field`` is not a field of the
        source, or the routers sit below the top level), the step that
        prevents it is named: at WARNING when a router at any level keeps a
        chosen subset (closed, or bounded by ``vertex_types``), at INFO
        otherwise. When it can, a warning is given
        for a router keeping a subset whose fields the connector fixes on none
        of its requests. A table connector reaches here only when its query
        cannot carry the condition.
        """
        verdict = self._routed_records(resource_name)
        pipeline = self.ingestion_model.fetch_resource_config(resource_name).pipeline
        if verdict.fields is None:
            routers = [
                step
                for step in iter_steps(pipeline)
                if isinstance(step, VertexRouterActorConfig)
            ]
            if not routers:
                return
            logger.log(
                logging.WARNING
                if any(router.keeps_subset for router in routers)
                else logging.INFO,
                "Connector '%s' reads every record of resource '%s': its routers "
                "cannot narrow the read, because %s",
                connector.name or connector.hash,
                resource_name,
                verdict.blocked_by,
            )
            return
        routed = verdict.fields
        if routed and not routers_keep_subset(pipeline):
            return
        if routed and not isinstance(connector, TableConnector):
            requests = connector.row_constants()
            if requests and all(set(routed) <= set(c) for c in requests):
                return
        logger.warning(
            "Connector '%s' reads every record, but resource '%s' keeps only records "
            "with %s; the others are read and dropped",
            connector.name or connector.hash,
            resource_name,
            _describe(routed) if routed else "no routed value",
        )

    # ------------------------------------------------------------------
    # SPARQL / RDF sources
    # ------------------------------------------------------------------

    def _register_sparql_sources(
        self,
        registry: DataSourceRegistry,
        resource_name: str,
        connector: SparqlConnector,
        bindings: Bindings,
        ingestion_params: IngestionParams,
        connection_provider: ConnectionProvider,
    ) -> None:
        """Register the SPARQL data source of *connector* for a resource."""
        try:
            source = self.sparql_source(
                connector,
                bindings,
                resource_name=resource_name,
                page_size=ingestion_params.batch_size,
                connection_provider=connection_provider,
            )
        except Exception as e:
            logger.error(
                "Failed to create data source for SPARQL resource '%s': %s",
                resource_name,
                e,
                exc_info=True,
            )
            raise
        registry.register(source, resource_name=resource_name)
        logger.info(
            "Created SPARQL data source for class <%s> (%d request template(s)) "
            "from '%s' mapped to resource '%s'",
            connector.rdf_class,
            len(connector.value_combinations()),
            connector.endpoint_url or connector.rdf_file,
            resource_name,
        )

    @classmethod
    def sparql_source(
        cls,
        connector: SparqlConnector,
        bindings: Bindings,
        *,
        resource_name: str,
        page_size: int,
        connection_provider: ConnectionProvider,
    ) -> AbstractDataSource:
        """Return the data source that reads *connector*'s instances.

        * **Endpoint mode** (``connector.endpoint_url`` is set, or its
          ``conn_proxy`` names a SPARQL endpoint): a
          :class:`SparqlEndpointDataSource` that queries the remote endpoint.
        * **File mode** (``connector.rdf_file`` is set): an
          :class:`RdfFileDataSource` that parses a local RDF file.

        A connector with ``values`` becomes one source per value combination,
        read in order, its rows carrying the values.
        """
        if connector.values:
            return cls._enumerated(
                connector,
                lambda one: cls.sparql_source(
                    one,
                    bindings,
                    resource_name=resource_name,
                    page_size=page_size,
                    connection_provider=connection_provider,
                ),
            )
        # A public endpoint needs no conn_proxy; a declared one must resolve, and
        # gives the endpoint when the connector does not name one.
        endpoint_url = connector.endpoint_url
        username: str | None = None
        password: str | None = None
        if bindings.get_conn_proxy_for_connector(connector) is not None:
            cfg = connector_config(
                connector, bindings, connection_provider, SparqlEndpointConfig
            )
            username = cfg.username
            password = cfg.password
            endpoint_url = endpoint_url or cfg.query_endpoint
        if endpoint_url:
            from graflo.data_source.rdf import (
                SparqlEndpointDataSource,
                SparqlSourceConfig,
            )

            return SparqlEndpointDataSource(
                config=SparqlSourceConfig(
                    endpoint_url=endpoint_url,
                    rdf_class=connector.rdf_class,
                    graph_uri=connector.graph_uri,
                    sparql_query=connector.sparql_query,
                    username=username,
                    password=password,
                    page_size=page_size,
                ),
                same_as=connector.same_as,
                typed_objects=connector.typed_objects,
            )
        if connector.rdf_file:
            from graflo.data_source.rdf import RdfFileDataSource

            return RdfFileDataSource(
                path=connector.rdf_file,
                rdf_class=connector.rdf_class,
                same_as=connector.same_as,
                typed_objects=connector.typed_objects,
            )
        raise ValueError(
            "SparqlConnector has no endpoint_url, no rdf_file and no conn_proxy "
            "naming a SPARQL endpoint"
        )

    @staticmethod
    def _enumerated(
        connector: _Templated,
        source_for: Callable[[_Templated], AbstractDataSource],
    ) -> EnumeratedDataSource:
        """One source per value combination of *connector*, read in order."""
        members = [
            EnumeratedMember(
                values=values, source=source_for(connector.rendered(values))
            )
            for values in connector.value_combinations()
        ]
        return EnumeratedDataSource(
            members=members, source_type=members[0].source.source_type
        )

    @staticmethod
    def api_config(
        connector: APIConnector,
        bindings: Bindings,
        connection_provider: ConnectionProvider,
        *,
        page_size_override: int | None = None,
    ) -> APIConfig:
        """Resolve *connector*'s connection and return its runtime request config.

        Raises:
            ValueError: No REST API connection is registered for the connector.
        """
        runtime = connector_config(
            connector, bindings, connection_provider, RestApiConnConfig
        )
        return connector.build_api_config(
            base_url=runtime.base_url,
            auth=runtime.auth,
            default_headers=runtime.default_headers,
            page_size_override=page_size_override,
        )

    #: Request settings a child connector takes from its parent unless it sets them.
    _INHERITED_REQUEST_SETTINGS = (
        "headers",
        "timeout",
        "retries",
        "retry_backoff_factor",
        "retry_status_forcelist",
        "verify",
    )

    @classmethod
    def api_source(
        cls,
        connector: APIConnector,
        bindings: Bindings,
        connection_provider: ConnectionProvider,
        *,
        page_size_override: int | None = None,
    ) -> AbstractDataSource:
        """Return the data source that fetches *connector*'s records.

        A connector with ``values`` becomes one source per value combination,
        read in order, its rows carrying the values. A connector with a
        ``parent`` becomes one request per parent record; *bindings* name the
        parent. It uses its own ``conn_proxy`` connection when it has one, else
        its parent's, and takes the parent's request settings it does not set.

        Raises:
            ValueError: No REST API connection is registered for the connector
                or any of its parents.
        """
        from graflo.data_source.api import APIDataSource, DependentAPIDataSource

        if connector.values:
            return cls._enumerated(
                connector,
                lambda one: cls.api_source(
                    one,
                    bindings,
                    connection_provider,
                    page_size_override=page_size_override,
                ),
            )
        parent = (
            None
            if connector.parent is None
            else bindings.get_parent_connector(connector)
        )
        if parent is None or connector.parent is None:
            return APIDataSource(
                config=cls.api_config(
                    connector,
                    bindings,
                    connection_provider,
                    page_size_override=page_size_override,
                )
            )
        unset = [
            name
            for name in cls._INHERITED_REQUEST_SETTINGS
            if name not in connector.model_fields_set
        ]
        effective = connector.model_copy(
            update={name: getattr(parent, name) for name in unset}
        )
        runtime = cls._runtime_connection(connector, bindings, connection_provider)
        config = effective.build_api_config(
            base_url=runtime.base_url,
            auth=runtime.auth,
            default_headers=runtime.default_headers,
            page_size_override=page_size_override,
        )
        return DependentAPIDataSource(
            parent=cls.api_source(parent, bindings, connection_provider),
            config=config,
            fields=dict(connector.parent.fields),
        )

    @staticmethod
    def _runtime_connection(
        connector: APIConnector,
        bindings: Bindings,
        connection_provider: ConnectionProvider,
    ) -> RestApiConnConfig:
        """The REST connection of *connector*, else of its nearest parent with a ``conn_proxy``."""
        current: APIConnector | None = connector
        while current is not None:
            if bindings.get_conn_proxy_for_connector(current) is not None:
                return connector_config(
                    current, bindings, connection_provider, RestApiConnConfig
                )
            current = bindings.get_parent_connector(current)
        raise ValueError(
            f"API connector {connector.name or connector.path!r} and its parents "
            "have no conn_proxy"
        )

    def _register_api_sources(
        self,
        registry: DataSourceRegistry,
        resource_name: str,
        connector: APIConnector,
        bindings: Bindings,
        ingestion_params: IngestionParams,
        connection_provider: ConnectionProvider,
    ) -> None:
        """Register REST API data sources for a resource."""
        # The connector's declared page size is what the endpoint accepts; the
        # global batch size replaces it only when the caller set one explicitly.
        page_size_override = (
            ingestion_params.batch_size
            if connector.pagination is not None
            and "batch_size" in ingestion_params.model_fields_set
            else None
        )
        api_source = self.api_source(
            connector,
            bindings,
            connection_provider,
            page_size_override=page_size_override,
        )
        registry.register(api_source, resource_name=resource_name)

        logger.info(
            "Created API data source for path '%s' (%d request template(s)) "
            "mapped to resource '%s'",
            connector.path,
            len(connector.value_combinations()),
            resource_name,
        )

    @staticmethod
    def _register_push_source(
        registry: DataSourceRegistry,
        resource_name: str,
        connector: PushConnector,
        records: Sequence[Mapping[str, Any]],
    ) -> None:
        """Register pushed records as an in-memory source for a resource."""
        from graflo.data_source.api_response import get_at_path
        from graflo.data_source.memory import InMemoryDataSource

        rows: list[dict] = []
        for record in records:
            if connector.records_path is None:
                items: list[Any] = [record]
            else:
                found = get_at_path(record, connector.records_path)
                items = found if isinstance(found, list) else []
            rows.extend(
                {**connector.row_annotations, **item}
                for item in items
                if isinstance(item, Mapping)
            )
        registry.register(InMemoryDataSource(data=rows), resource_name)

    def _register_kafka_sources(
        self,
        registry: DataSourceRegistry,
        resource_name: str,
        connector: KafkaConnector,
        bindings: Bindings,
        connection_provider: ConnectionProvider,
    ) -> None:
        """Register Kafka topic data sources for a resource."""
        kafka_conn = connector_config(
            connector, bindings, connection_provider, KafkaConnConfig
        )

        from graflo.data_source.kafka import KafkaDataSource

        kafka_config = connector.build_kafka_config(conn=kafka_conn)
        kafka_source = KafkaDataSource(config=kafka_config)
        registry.register(kafka_source, resource_name=resource_name)

        logger.info(
            "Created Kafka data source for topics %s (group=%s) mapped to resource '%s'",
            connector.topics,
            connector.group_id,
            resource_name,
        )


def _describe(routed: Mapping[str, frozenset[Any]]) -> str:
    """Routed values per field, for a log line."""
    return " or ".join(
        f"{field} in {len(values)} value{'s' if len(values) != 1 else ''}"
        for field, values in sorted(routed.items())
    )
