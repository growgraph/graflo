"""What RegistryBuilder hands each source, and what it does with one it cannot build."""

from __future__ import annotations

import gzip
import logging
import pathlib
from collections.abc import Callable

import pytest

from graflo.architecture.contract.bindings import (
    APIConnector,
    Bindings,
    ColumnTimeFilter,
    FileConnector,
    KafkaConnector,
    SparqlConnector,
    TableConnector,
)
from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.graph_types.enums import EncodingType
from graflo.architecture.schema import Schema
from graflo.connections.onto import PostgresConfig
from graflo.connections.provider import InMemoryConnectionProvider
from graflo.data_source.file import TableFileDataSource
from graflo.data_source.sql import SQLDataSource
from graflo.filter import JoinClause
from graflo.filter.onto import (
    ComparisonOperator,
    FilterExpression,
    LogicalOperator,
    record_filter_payload,
)
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.registry_builder import RegistryBuilder
from test.hq.test_registry_routed import inlined


def _schema() -> Schema:
    return Schema.model_validate(
        {
            "metadata": {"name": "kg"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {"name": "event", "properties": ["id"], "identity": ["id"]},
                    ]
                },
                "edge_config": {"edges": []},
            },
        }
    )


def _ingestion_model(**resource: object) -> IngestionModel:
    model = IngestionModel.model_validate(
        {
            "resources": [
                {
                    "name": "events",
                    "pipeline": [{"vertex": "event", "from": {"id": "id"}}],
                    **resource,
                },
            ],
            "transforms": [],
        }
    )
    model.finish_init(_schema().core_schema)
    return model


def _provider() -> InMemoryConnectionProvider:
    return InMemoryConnectionProvider(
        {
            "events_db": PostgresConfig(
                uri="postgresql://localhost:5432", database="db", username="u"
            )
        }
    )


def _query(connector: TableConnector, params: IngestionParams) -> str:
    bindings = Bindings(
        connectors=[connector],
        resource_connector=[{"resource": "events", "connector": "events"}],
        connector_connection=[{"connector": "events", "conn_proxy": "events_db"}],
    )
    registry = RegistryBuilder(_schema(), _ingestion_model()).build(
        bindings, params, _provider(), strict=True
    )
    (source,) = registry.get_data_sources("events")
    assert isinstance(source, SQLDataSource)
    return inlined(source.config)


def _june(datetime_column: str | None = None) -> IngestionParams:
    """A run over June 2020, optionally naming the date column itself."""
    return IngestionParams(
        datetime_after="2020-06-01",
        datetime_before="2020-07-01",
        datetime_column=datetime_column,
    )


class TestRunTimeDateRange:
    def test_applies_when_the_connector_names_the_date_column(self) -> None:
        connector = TableConnector(
            name="events",
            table_name="events",
            time_filter=ColumnTimeFilter(column="dt"),
        )

        assert _query(connector, _june()) == (
            'SELECT * FROM "public"."events" '
            "WHERE \"dt\" >= '2020-06-01' AND \"dt\" < '2020-07-01'"
        )

    def test_applies_with_the_column_from_the_run(self) -> None:
        connector = TableConnector(name="events", table_name="events")

        query = _query(connector, _june(datetime_column="dt"))

        assert query.endswith("WHERE \"dt\" >= '2020-06-01' AND \"dt\" < '2020-07-01'")

    def test_narrows_a_window_the_connector_already_declares(self) -> None:
        connector = TableConnector(
            name="events",
            table_name="events",
            time_filter=ColumnTimeFilter(column="dt", not_equals="2020-06-15"),
        )

        query = _query(connector, _june())

        assert query.endswith(
            "WHERE \"dt\" != '2020-06-15' "
            "AND \"dt\" >= '2020-06-01' AND \"dt\" < '2020-07-01'"
        )

    def test_is_qualified_with_the_base_alias_under_joins(self) -> None:
        connector = TableConnector(
            name="events",
            table_name="events",
            joins=[JoinClause(table="users", alias="u", on_self="uid", on_other="id")],
        )

        query = _query(connector, _june(datetime_column="dt"))

        assert query.endswith(
            "WHERE base.\"dt\" >= '2020-06-01' AND base.\"dt\" < '2020-07-01'"
        )

    def test_an_or_filter_beside_the_range_is_parenthesised(self) -> None:
        def leaf(field: str) -> FilterExpression:
            return FilterExpression(
                kind="leaf",
                property=field,
                cmp_operator=ComparisonOperator.EQ,
                value=[1],
            )

        connector = TableConnector(
            name="events",
            table_name="events",
            filters=[
                FilterExpression(
                    kind="composite",
                    operator=LogicalOperator.OR,
                    deps=[leaf("a"), leaf("b")],
                )
            ],
        )

        query = _query(connector, _june(datetime_column="dt"))

        assert query.endswith(
            'WHERE ("a" = 1 OR "b" = 1) '
            "AND \"dt\" >= '2020-06-01' AND \"dt\" < '2020-07-01'"
        )

    def test_no_range_leaves_the_query_alone(self) -> None:
        connector = TableConnector(
            name="events",
            table_name="events",
            time_filter=ColumnTimeFilter(column="dt"),
        )

        assert _query(connector, IngestionParams()) == 'SELECT * FROM "public"."events"'


class TestFileSources:
    def _source(
        self, tmp_path: pathlib.Path, filename: str, **resource: object
    ) -> TableFileDataSource:
        (tmp_path / filename).write_text("id\n1\n")
        bindings = Bindings(
            connectors=[
                FileConnector(name="events", sub_path=tmp_path, resource_name="events")
            ],
        )
        registry = RegistryBuilder(_schema(), _ingestion_model(**resource)).build(
            bindings, IngestionParams(), strict=True
        )
        (source,) = registry.get_data_sources("events")
        assert isinstance(source, TableFileDataSource)
        return source

    def test_a_tsv_file_is_read_with_a_tab_separator(
        self, tmp_path: pathlib.Path
    ) -> None:
        assert self._source(tmp_path, "events.tsv").sep == "\t"

    def test_a_csv_file_is_read_with_a_comma_separator(
        self, tmp_path: pathlib.Path
    ) -> None:
        assert self._source(tmp_path, "events.csv").sep == ","

    def test_the_resource_encoding_reaches_the_file_source(
        self, tmp_path: pathlib.Path
    ) -> None:
        source = self._source(tmp_path, "events.csv", encoding="ISO-8859-1")

        assert source.encoding == EncodingType.ISO_8859


Connector = (
    APIConnector | FileConnector | KafkaConnector | SparqlConnector | TableConnector
)

#: A connector of each kind that needs something the run did not supply, and
#: the words the refusal names it with.
UNBUILDABLE: list[tuple[Callable[[], Connector], str]] = [
    (
        lambda: APIConnector(path="/events", resource_name="events"),
        "has no conn_proxy; a RestApiConnConfig is needed",
    ),
    (
        lambda: KafkaConnector(topics=["events"], group_id="g", resource_name="events"),
        "has no conn_proxy; a KafkaConnConfig is needed",
    ),
    (
        lambda: TableConnector(table_name="events", resource_name="events"),
        "has no conn_proxy; a PostgresConfig is needed",
    ),
    (
        lambda: SparqlConnector(
            rdf_class="http://example.org/E", resource_name="events"
        ),
        "no endpoint_url, no rdf_file and no conn_proxy",
    ),
]
UNBUILDABLE_IDS = ["api-source", "kafka-source", "table-source", "sparql-source"]


class TestSourceThatCannotBeBuilt:
    @staticmethod
    def _build(connector: Connector, *, strict: bool) -> list:
        registry = RegistryBuilder(_schema(), _ingestion_model()).build(
            Bindings(connectors=[connector]), IngestionParams(), strict=strict
        )
        return registry.get_data_sources("events")

    @pytest.mark.parametrize("make,reason", UNBUILDABLE, ids=UNBUILDABLE_IDS)
    def test_strict_build_refuses(
        self, make: Callable[[], Connector], reason: str
    ) -> None:
        with pytest.raises(ValueError, match=reason):
            self._build(make(), strict=True)

    @pytest.mark.parametrize("make,reason", UNBUILDABLE, ids=UNBUILDABLE_IDS)
    def test_lenient_build_skips_and_logs(
        self,
        make: Callable[[], Connector],
        reason: str,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="graflo.hq.registry_builder"):
            sources = self._build(make(), strict=False)

        assert sources == []
        assert reason in caplog.text

    def test_lenient_build_logs_a_source_that_fails_to_register(
        self, tmp_path: pathlib.Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        missing = FileConnector(sub_path=tmp_path / "absent", resource_name="events")

        with caplog.at_level(logging.WARNING, logger="graflo.hq.registry_builder"):
            sources = self._build(missing, strict=False)

        assert sources == []
        assert "Failed to register FILE source for resource 'events'" in caplog.text


class TestSparqlSources:
    @staticmethod
    def _source(connector: SparqlConnector):
        registry = RegistryBuilder(_schema(), _ingestion_model()).build(
            Bindings(connectors=[connector]), IngestionParams(), strict=True
        )
        (source,) = registry.get_data_sources("events")
        return source

    @pytest.mark.parametrize(
        "location",
        [{"rdf_file": pathlib.Path("facts.ttl")}, {"endpoint_url": "http://h/ds"}],
        ids=["file", "endpoint"],
    )
    def test_same_as_reaches_the_source(self, location: dict) -> None:
        def connector(**options: str) -> SparqlConnector:
            return SparqlConnector(
                rdf_class="http://example.org/E",
                resource_name="events",
                **location,
                **options,
            )

        assert self._source(connector()).same_as == "collapse"
        assert self._source(connector(same_as="keep")).same_as == "keep"

    def test_the_default_does_not_change_the_connector_hash(self) -> None:
        connector = SparqlConnector(
            rdf_class="http://example.org/E", rdf_file=pathlib.Path("facts.ttl")
        )

        assert "same_as" not in connector._hash_payload()
        assert (
            connector.hash
            != SparqlConnector(
                rdf_class="http://example.org/E",
                rdf_file=pathlib.Path("facts.ttl"),
                same_as="keep",
            ).hash
        )


class TestPushedRecords:
    @staticmethod
    def _bindings(**connector: object) -> Bindings:
        return Bindings.model_validate(
            {
                "connectors": [{"name": "pushed", "kind": "push", **connector}],
                "resource_connector": [{"resource": "events", "connector": "pushed"}],
            }
        )

    def _rows(
        self, registry_bindings: Bindings, pushed: dict, *, strict: bool = False
    ) -> list:
        registry = RegistryBuilder(_schema(), _ingestion_model()).build(
            registry_bindings, IngestionParams(), pushed=pushed, strict=strict
        )
        return [
            row
            for source in registry.get_data_sources("events")
            for batch in source.iter_batches()
            for row in batch
        ]

    def test_pushed_rows_feed_the_bound_resource(self) -> None:
        rows = self._rows(
            self._bindings(row_annotations={"origin": "cast"}),
            {"pushed": [{"id": "e1"}, {"id": "e2", "origin": "own"}]},
        )
        assert rows == [{"origin": "cast", "id": "e1"}, {"origin": "own", "id": "e2"}]

    def test_an_envelope_is_opened_at_the_records_path(self) -> None:
        rows = self._rows(
            self._bindings(records_path="data.items"),
            {"pushed": [{"data": {"items": [{"id": "e1"}, {"id": "e2"}]}}]},
        )
        assert rows == [{"id": "e1"}, {"id": "e2"}]

    def test_nothing_pushed_skips_the_resource(self) -> None:
        assert self._rows(self._bindings(), {}) == []

    def test_nothing_pushed_fails_a_strict_build(self) -> None:
        with pytest.raises(ValueError, match="nothing was pushed"):
            self._rows(self._bindings(), {}, strict=True)


class TestNestedFiles:
    """A tree of directories whose files carry no format in their names."""

    @staticmethod
    def _chunk(path: pathlib.Path, *ids: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        lines = "".join(f'{{"id": "{id_}"}}\n' for id_ in ids)
        path.write_bytes(gzip.compress(lines.encode()))

    @pytest.fixture
    def tree(self, tmp_path: pathlib.Path) -> pathlib.Path:
        self._chunk(tmp_path / "b" / "chunk_1.gz", "e3")
        self._chunk(tmp_path / "b" / "chunk_0.gz", "e2")
        self._chunk(tmp_path / "a" / "chunk_0.gz", "e1")
        (tmp_path / "notes.json").write_text("{}")
        (tmp_path / "other.csv.gz").write_bytes(gzip.compress(b"id\n"))
        return tmp_path

    @staticmethod
    def _rows(connector: FileConnector, limit_files: int | None = None) -> list[dict]:
        bindings = Bindings(
            connectors=[connector.model_copy(update={"resource_name": "events"})]
        )
        registry = RegistryBuilder(_schema(), _ingestion_model()).build(
            bindings, IngestionParams(limit_files=limit_files), strict=True
        )
        return [
            row
            for source in registry.get_data_sources("events")
            for batch in source.iter_batches()
            for row in batch
        ]

    def test_reads_every_directory_in_path_order(self, tree: pathlib.Path) -> None:
        rows = self._rows(
            FileConnector(
                regex=r"^chunk_\d+\.gz$",
                sub_path=tree,
                recursive=True,
                file_type="jsonl",
            )
        )
        assert rows == [{"id": "e1"}, {"id": "e2"}, {"id": "e3"}]

    def test_the_file_limit_takes_the_first_paths(self, tree: pathlib.Path) -> None:
        rows = self._rows(
            FileConnector(
                regex=r"^chunk_\d+\.gz$",
                sub_path=tree,
                recursive=True,
                file_type="jsonl",
            ),
            limit_files=1,
        )
        assert rows == [{"id": "e1"}]

    def test_stays_in_the_directory_unless_recursive(self, tree: pathlib.Path) -> None:
        connector = FileConnector(regex=r"^chunk_\d+\.gz$", sub_path=tree)
        assert RegistryBuilder.discover_files(tree, connector=connector) == []

    def test_a_declared_type_is_needed_for_a_name_with_no_format(
        self, tree: pathlib.Path
    ) -> None:
        connector = FileConnector(
            regex=r"^chunk_\d+\.gz$", sub_path=tree, recursive=True
        )
        with pytest.raises(ValueError, match="Registry build failed in strict mode"):
            self._rows(connector)

    def test_an_unknown_file_type_is_refused(self, tree: pathlib.Path) -> None:
        with pytest.raises(ValueError, match="file_type"):
            FileConnector(sub_path=tree, file_type="xml")  # ty: ignore[invalid-argument-type]

    def test_recursive_and_file_type_move_the_hash_only_when_set(
        self, tree: pathlib.Path
    ) -> None:
        plain = FileConnector(regex="^a", sub_path=tree)
        assert (
            FileConnector(regex="^a", sub_path=tree, recursive=False).hash == plain.hash
        )
        assert (
            FileConnector(regex="^a", sub_path=tree, recursive=True).hash != plain.hash
        )
        assert (
            FileConnector(regex="^a", sub_path=tree, file_type="jsonl").hash
            != plain.hash
        )


class TestFilterValuesAreBound:
    QUOTED = "O'Brien'); DROP TABLE events; --"

    def _leaf(self, field: str, value: object) -> FilterExpression:
        return FilterExpression(
            kind="leaf",
            property=field,
            cmp_operator=ComparisonOperator.EQ,
            value=[value],
        )

    def _config(self, connector: TableConnector, params: IngestionParams):
        bindings = Bindings(
            connectors=[connector],
            resource_connector=[{"resource": "events", "connector": "events"}],
            connector_connection=[{"connector": "events", "conn_proxy": "events_db"}],
        )
        registry = RegistryBuilder(_schema(), _ingestion_model()).build(
            bindings, params, _provider(), strict=True
        )
        (source,) = registry.get_data_sources("events")
        assert isinstance(source, SQLDataSource)
        return source.config

    def test_declared_filters_and_the_run_range_reach_the_query_as_placeholders(
        self,
    ) -> None:
        connector = TableConnector(
            name="events",
            table_name="events",
            filters=[self._leaf("who", self.QUOTED)],
        )

        config = self._config(connector, _june(datetime_column="dt"))

        assert config.query == (
            'SELECT * FROM "public"."events" '
            'WHERE "who" = :f0 AND "dt" >= :f1 AND "dt" < :f2'
        )
        assert config.params == {
            "f0": self.QUOTED,
            "f1": "2020-06-01",
            "f2": "2020-07-01",
        }

    def test_a_view_where_is_bound_beside_the_connector_filters(self) -> None:
        from graflo.filter.select import SelectSpec

        view = SelectSpec.model_validate(
            {
                "select": [{"base": "id"}, {"base": "who"}],
                "where": record_filter_payload(self._leaf("who", "ann").model_dump()),
            }
        )
        connector = TableConnector(
            name="events",
            table_name="events",
            view=view,
            filters=[self._leaf("id", 7)],
        )

        config = self._config(connector, IngestionParams())

        assert "'ann'" not in config.query and "7" not in config.query
        assert sorted(config.params.values(), key=str) == [7, "ann"]

    def test_a_quoted_value_reads_its_rows(self, tmp_path: pathlib.Path) -> None:
        import sqlite3

        path = tmp_path / "events.db"
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE events (id INTEGER, who TEXT)")
            db.executemany(
                "INSERT INTO events VALUES (?, ?)", [(1, self.QUOTED), (2, "ann")]
            )
        connector = TableConnector(
            name="events",
            table_name="events",
            schema_name="main",
            filters=[self._leaf("who", self.QUOTED)],
        )
        config = self._config(connector, IngestionParams()).model_copy(
            update={"connection_string": f"sqlite:///{path}"}
        )

        rows = [
            row
            for batch in SQLDataSource(config=config).iter_batches()
            for row in batch
        ]

        assert rows == [{"id": 1, "who": self.QUOTED}]
