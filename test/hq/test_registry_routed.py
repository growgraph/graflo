"""A table connector reads only the records its resource's routers keep."""

from __future__ import annotations

import logging
import pathlib
import re
import sqlite3
from typing import Any

import pytest

from graflo.architecture.contract.bindings import (
    APIConnector,
    Bindings,
    FileConnector,
    TableConnector,
)
from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.schema import Schema
from graflo.connections.onto import PostgresConfig
from graflo.connections.provider import InMemoryConnectionProvider
from graflo.data_source.sql import SQLConfig, SQLDataSource
from graflo.filter.select import SelectSpec
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.registry_builder import RegistryBuilder

LOGGER = "graflo.hq.registry_builder"
CLOSED = {"type_field": "kind", "type_map": {"mch": "machine"}, "type_map_only": True}


def _schema() -> Schema:
    return Schema.model_validate(
        {
            "metadata": {"name": "kg"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {"name": name, "properties": ["id"], "identity": ["id"]}
                        for name in ("machine", "sensor", "line")
                    ]
                },
                "edge_config": {"edges": []},
            },
        }
    )


#: A named transform writing a field other than the routed one.
LABEL = {
    "name": "label_of",
    "function": "python:builtins.str",
    "input": ["name"],
    "output": ["label"],
}


def _model(*pipeline: dict[str, Any], strict_references: bool = True) -> IngestionModel:
    model = IngestionModel.model_validate(
        {
            "resources": [{"name": "items", "pipeline": list(pipeline)}],
            "transforms": [LABEL],
        }
    )
    model.finish_init(_schema().core_schema, strict_references=strict_references)
    return model


def _router(**options: Any) -> dict[str, Any]:
    return {"vertex_router": {**CLOSED, **options}}


def _sources(
    connector: TableConnector | FileConnector | APIConnector,
    *pipeline: dict[str, Any],
    params: IngestionParams | None = None,
    strict: bool = True,
    strict_references: bool = True,
) -> list:
    bindings = Bindings(
        connectors=[connector],
        resource_connector=[{"resource": "items", "connector": "items"}],
        connector_connection=[{"connector": "items", "conn_proxy": "db"}]
        if isinstance(connector, TableConnector)
        else [],
    )
    provider = InMemoryConnectionProvider(
        {"db": PostgresConfig(uri="postgresql://localhost:5432", database="d")}
    )
    registry = RegistryBuilder(
        _schema(), _model(*pipeline, strict_references=strict_references)
    ).build(bindings, params or IngestionParams(), provider, strict=strict)
    return registry.get_data_sources("items")


def inlined(config: SQLConfig) -> str:
    """*config*'s query with each bound value written in as a SQL literal."""

    def literal(match: re.Match[str]) -> str:
        value = config.params[match.group(1)]
        if isinstance(value, str):
            return "'" + value.replace("'", "''") + "'"
        return str(value)

    return re.sub(r":(f\d+)\b", literal, config.query)


def _query(connector: TableConnector, *pipeline: dict[str, Any], **kw: Any) -> str:
    """The registered query, its bound values written in for reading."""
    (source,) = _sources(connector, *pipeline, **kw)
    assert isinstance(source, SQLDataSource)
    return inlined(source.config)


class TestTheQueryCarriesTheRoutedValues:
    def test_a_closed_router_narrows_a_plain_table(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        connector = TableConnector(name="items", table_name="items")

        with caplog.at_level(logging.INFO, logger=LOGGER):
            query = _query(connector, _router())

        assert query == 'SELECT * FROM "public"."items" WHERE "kind" IN (\'mch\')'
        assert "reads only the records resource 'items' routes: kind in 1 value" in (
            caplog.text
        )

    def test_a_router_in_a_keyless_descend_narrows_the_read(self) -> None:
        connector = TableConnector(name="items", table_name="items")

        query = _query(
            connector,
            {"descend": {"pipeline": [{"descend": {"pipeline": [_router()]}}]}},
        )

        assert query.endswith("WHERE \"kind\" IN ('mch')")

    def test_a_keyless_descend_is_traced_through_its_own_transforms(self) -> None:
        connector = TableConnector(name="items", table_name="items")
        inner = [{"transform": {"rename": {"category": "kind"}}}, _router()]

        query = _query(
            connector,
            # The outer rename reaches only its own level's steps.
            {"transform": {"rename": {"other": "kind"}}},
            {"descend": {"pipeline": inner}},
        )

        assert query.endswith("WHERE \"category\" IN ('mch')")

    def test_a_step_without_a_router_in_a_keyless_descend_reads_every_record(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        connector = TableConnector(name="items", table_name="items")
        vertex = {"vertex": "line"}

        with caplog.at_level(logging.WARNING, logger=LOGGER):
            query = _query(connector, {"descend": {"pipeline": [_router(), vertex]}})

        assert "WHERE" not in query
        assert "of a key-less descend: it produces records without a router" in (
            caplog.text
        )

    def test_an_open_router_narrows_to_mapped_and_declared_names(self) -> None:
        connector = TableConnector(name="items", table_name="items")

        query = _query(connector, _router(type_map_only=False))

        assert query.endswith("WHERE \"kind\" IN ('line', 'machine', 'mch', 'sensor')")

    def test_a_view_is_narrowed_on_the_joined_column(self) -> None:
        view = SelectSpec.model_validate(
            {
                "joins": [
                    {
                        "table": "all_classes",
                        "alias": "machine_types",
                        "on_self": "machine_id",
                        "on_other": "entity_id",
                    }
                ],
                "select": [
                    "all_base",
                    {"base": "machine_id"},
                    {
                        "from_join": "machine_types",
                        "column": "type_name",
                        "as": "machine_type",
                    },
                ],
            }
        )
        connector = TableConnector(name="items", table_name="equipment", view=view)

        query = _query(connector, _router(type_field="machine_type"))

        assert query.endswith("WHERE machine_types.\"type_name\" IN ('mch')")

    def test_the_date_range_and_the_routed_values_both_apply(self) -> None:
        connector = TableConnector(name="items", table_name="items")

        query = _query(
            connector,
            _router(),
            params=IngestionParams(
                datetime_after="2020-06-01", datetime_column="updated"
            ),
        )

        assert query.endswith(
            "WHERE \"updated\" >= '2020-06-01' AND \"kind\" IN ('mch')"
        )

    def test_the_declared_manifest_is_left_alone(self) -> None:
        connector = TableConnector(name="items", table_name="items")
        before = connector.hash

        _query(connector, _router())

        assert connector.filters == []
        assert connector.hash == before


class TestTransformsBesideTheRouter:
    """Transforms at the router's level keep the read narrowed unless they write its field."""

    def test_merge_derived_keys_guarded_on_the_field_keep_the_filter(self) -> None:
        connector = TableConnector(name="items", table_name="items")
        derived = {
            "transform": {
                "call": {
                    "function": "tagged_key",
                    "params": {"tag": "a", "sep": ":"},
                    "input": ["id"],
                    "output": ["machine_key"],
                },
                "when": {"field": "kind", "in": ["mch"]},
            }
        }

        query = _query(connector, derived, _router())

        assert query.endswith("WHERE \"kind\" IN ('mch')")

    def test_a_named_transform_writing_elsewhere_keeps_the_filter(self) -> None:
        connector = TableConnector(name="items", table_name="items")

        query = _query(
            connector, {"transform": {"call": {"use": "label_of"}}}, _router()
        )

        assert query.endswith("WHERE \"kind\" IN ('mch')")

    def test_a_transform_rewriting_the_field_is_named_in_the_log(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        connector = TableConnector(name="items", table_name="items")
        in_place = {
            "transform": {
                "call": {"function": "python:builtins.str", "input": ["kind"]}
            }
        }

        with caplog.at_level(logging.WARNING, logger=LOGGER):
            query = _query(connector, in_place, _router())

        assert "WHERE" not in query
        assert (
            "Connector 'items' reads every record of resource 'items': its routers "
            "cannot narrow the read, because step 0 (transform python:builtins.str): it "
            "writes ['kind']"
        ) in caplog.text


#: A call renaming keys; ``str`` stands for any key function.
KEYS = {"function": "python:builtins.str", "target": "keys"}


def _joined_view() -> SelectSpec:
    return SelectSpec.model_validate(
        {
            "joins": [
                {
                    "table": "all_classes",
                    "alias": "machine_types",
                    "on_self": "machine_id",
                    "on_other": "entity_id",
                }
            ],
            "select": [
                "all_base",
                {
                    "from_join": "machine_types",
                    "column": "type_name",
                    "as": "machine_type",
                },
            ],
        }
    )


class TestRelabellingBesideTheRouter:
    """A rename or a key-renaming call leaves the read narrowed, on the source column."""

    @pytest.mark.parametrize(
        "transform,where",
        [
            pytest.param({"call": KEYS}, "\"kind\" IN ('mch')", id="keys-all"),
            pytest.param(
                {"call": {**KEYS, "keys": {"mode": "exclude", "names": ["kind"]}}},
                "\"kind\" IN ('mch')",
                id="keys-exclude",
            ),
            pytest.param(
                {"rename": {"kind": "kind", "first_name": "firstName"}},
                "\"kind\" IN ('mch')",
                id="identity-entry",
            ),
        ],
    )
    def test_the_filter_stays_on_the_routed_column(
        self, transform: dict[str, Any], where: str
    ) -> None:
        connector = TableConnector(name="items", table_name="items")

        query = _query(connector, {"transform": transform}, _router())

        assert query.endswith(f"WHERE {where}")

    def test_a_rename_onto_the_field_filters_the_renamed_column(self) -> None:
        connector = TableConnector(name="items", table_name="items")

        query = _query(
            connector, {"transform": {"rename": {"category": "kind"}}}, _router()
        )

        assert query.endswith("WHERE \"category\" IN ('mch')")

    @pytest.mark.parametrize(
        "transform,type_field",
        [
            pytest.param({"call": KEYS}, "machine_type", id="keys-all"),
            pytest.param({"rename": {"machine_type": "kind"}}, "kind", id="rename"),
        ],
    )
    def test_a_joined_column_is_filtered_under_its_alias(
        self, transform: dict[str, Any], type_field: str
    ) -> None:
        connector = TableConnector(
            name="items", table_name="equipment", view=_joined_view()
        )

        query = _query(
            connector, {"transform": transform}, _router(type_field=type_field)
        )

        assert query.endswith("WHERE machine_types.\"type_name\" IN ('mch')")

    def test_a_view_without_the_routed_field_is_refused(self) -> None:
        view = SelectSpec.model_validate({"select": [{"base": "id"}]})
        connector = TableConnector(name="items", table_name="items", view=view)

        with pytest.raises(ValueError, match=r"routes on \['kind'\]"):
            _sources(connector, _router())


class TestNothingIsPushed:
    def test_a_static_vertex_step_leaves_the_query_whole(self) -> None:
        connector = TableConnector(name="items", table_name="items")

        query = _query(connector, _router(), {"vertex": "line"})

        assert query == 'SELECT * FROM "public"."items"'

    def test_an_unresolved_field_under_a_closed_router_is_reported(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        connector = TableConnector(
            name="items", table_name="items", select_columns=["*"]
        )

        with caplog.at_level(logging.WARNING, logger=LOGGER):
            query = _query(connector, _router())

        assert "WHERE" not in query
        assert (
            "Connector 'items' reads every record, but resource 'items' keeps only "
            "records with kind in 1 value"
        ) in caplog.text

    @pytest.mark.parametrize(
        ("router", "level"),
        [(_router(), logging.WARNING), (_router(type_map_only=False), logging.INFO)],
        ids=["closed", "open"],
    )
    def test_a_router_below_a_keyed_descend_is_reported(
        self, caplog: pytest.LogCaptureFixture, router: dict[str, Any], level: int
    ) -> None:
        connector = TableConnector(name="items", table_name="items")

        with caplog.at_level(logging.INFO, logger=LOGGER):
            query = _query(
                connector, {"descend": {"key": "parts", "pipeline": [router]}}
            )

        assert "WHERE" not in query
        (record,) = [
            r for r in caplog.records if "reads every record of resource" in r.message
        ]
        assert record.levelno == level
        assert "step 0 (descend): it produces records without a router" in (
            record.message
        )

    def test_an_unresolved_field_under_an_open_router_is_quiet(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        connector = TableConnector(
            name="items", table_name="items", select_columns=["*"]
        )

        with caplog.at_level(logging.WARNING, logger=LOGGER):
            _query(connector, _router(type_map_only=False))

        assert "reads every record" not in caplog.text

    def test_a_router_routing_nothing_registers_no_source(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        connector = TableConnector(name="items", table_name="items")

        with caplog.at_level(logging.WARNING, logger=LOGGER):
            # 'valve' is deliberately undeclared: the router then routes nothing.
            sources = _sources(
                connector,
                _router(type_map={"valve": "valve"}),
                strict_references=False,
            )

        assert sources == []
        assert "Connector 'items' is not read" in caplog.text


class TestOtherConnectors:
    def test_a_file_under_a_closed_router_is_reported(
        self, tmp_path: pathlib.Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        (tmp_path / "items.csv").write_text("id,kind\n1,mch\n")
        connector = FileConnector(name="items", sub_path=tmp_path, regex=r"items\.csv")

        with caplog.at_level(logging.WARNING, logger=LOGGER):
            _sources(connector, _router())

        assert "Connector 'items' reads every record" in caplog.text

    @pytest.mark.parametrize(
        "annotations,reported",
        [
            pytest.param({}, True, id="field-open"),
            pytest.param({"kind": "mch"}, False, id="field-fixed"),
        ],
    )
    def test_an_api_request_fixing_the_field_is_quiet(
        self,
        annotations: dict[str, str],
        reported: bool,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        connector = APIConnector(
            name="items", path="/items", row_annotations=annotations
        )

        with caplog.at_level(logging.WARNING, logger=LOGGER):
            _sources(connector, _router(), strict=False)

        assert ("Connector 'items' reads every record" in caplog.text) is reported


def test_a_capped_read_returns_kept_rows_only(tmp_path: pathlib.Path) -> None:
    path = tmp_path / "items.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE items (id INTEGER, kind TEXT)")
        db.executemany(
            "INSERT INTO items VALUES (?, ?)",
            [(1, "sen"), (2, "ln"), (3, "sen"), (4, "mch"), (5, "ln"), (6, "mch")],
        )
    connector = TableConnector(name="items", table_name="items", schema_name="main")
    (registered,) = _sources(connector, _router())
    assert isinstance(registered, SQLDataSource)

    source = SQLDataSource(
        config=registered.config.model_copy(
            update={"connection_string": f"sqlite:///{path}"}
        )
    )
    rows = [row for batch in source.iter_batches(limit=2) for row in batch]

    assert rows == [{"id": 4, "kind": "mch"}, {"id": 6, "kind": "mch"}]
