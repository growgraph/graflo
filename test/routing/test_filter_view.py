"""Tests for SelectSpec / TableConnector views and edge pipeline row contract."""

from __future__ import annotations

import os
import tempfile
from collections import Counter
from unittest.mock import MagicMock

import pytest

from graflo.architecture.contract.bindings import TableConnector
from graflo.architecture.graph_types import ExtractionContext, LocationIndex
from graflo.architecture.pipeline.runtime.actor.base import ActorInitContext
from graflo.architecture.pipeline.runtime.actor.wrapper import ActorWrapper
from graflo.architecture.schema.edge import EdgeConfig
from graflo.architecture.schema.vertex import Property as VertexProperty
from graflo.architecture.schema.vertex import Vertex, VertexConfig
from graflo.connections.onto import PostgresConfig
from graflo.data_source.sql import SQLConfig, SQLDataSource
from graflo.filter.onto import ComparisonOperator, FilterExpression
from graflo.filter.select import ALL_BASE_COLUMNS, SelectSpec
from graflo.hq.resource_mapper import ResourceMapper


def _setup_test_db() -> str:
    """Create SQLite DB with generic entity/relation tables."""
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    conn_str = f"sqlite:///{path}"
    from sqlalchemy import create_engine, text

    engine = create_engine(conn_str)
    with engine.connect() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE entity_types (
                    entity_id TEXT PRIMARY KEY,
                    type_name TEXT NOT NULL
                )
                """
            )
        )
        conn.execute(
            text(
                """
                INSERT INTO entity_types (entity_id, type_name) VALUES
                    ('a1', 'project'),
                    ('a2', 'task'),
                    ('a3', 'project'),
                    ('a4', 'task'),
                    ('a5', 'milestone')
                """
            )
        )
        conn.execute(
            text(
                """
                CREATE TABLE entity_links (
                    id INTEGER PRIMARY KEY,
                    parent TEXT NOT NULL,
                    child TEXT NOT NULL,
                    link_type TEXT NOT NULL
                )
                """
            )
        )
        conn.execute(
            text(
                """
                INSERT INTO entity_links (id, parent, child, link_type) VALUES
                    (1, 'a1', 'a2', 'contains'),
                    (2, 'a3', 'a4', 'contains'),
                    (3, 'a1', 'a5', 'depends_on')
                """
            )
        )
        conn.commit()
    return conn_str


def _sql_for_sqlite(sql: str) -> str:
    """Strip schema prefix for SQLite (mirrors resource loaders)."""
    return sql.replace('"main".', "").replace("main.", "")


def _fetch_rows(conn_str: str, sql: str) -> list[dict[str, object]]:
    ds = SQLDataSource(
        config=SQLConfig(
            connection_string=conn_str,
            query=sql,
        )
    )
    return list(ds)


def _vertex_config_fixture() -> VertexConfig:
    id_field = VertexProperty(name="id")
    return VertexConfig(
        vertices=[
            Vertex(name="project", properties=[id_field], identity=["id"]),
            Vertex(name="task", properties=[id_field], identity=["id"]),
            Vertex(name="milestone", properties=[id_field], identity=["id"]),
        ]
    )


def _init_ctx() -> ActorInitContext:
    # Loose: the pipelines register the edges the rows name, over an empty edge config.
    return ActorInitContext(
        vertex_config=_vertex_config_fixture(),
        edge_config=EdgeConfig(),
        transforms={},
        strict_references=False,
    )


def _make_symmetric_pipeline() -> ActorWrapper:
    """vertex_router(source_type) + vertex_router(target_type) + dynamic edge."""
    wrapper = ActorWrapper(
        pipeline=[
            {
                "vertex_router": {
                    "type_field": "source_type",
                    "from": {"id": "source_id"},
                }
            },
            {
                "vertex_router": {
                    "type_field": "target_type",
                    "from": {"id": "target_id"},
                }
            },
            {
                "edge": {
                    "source_role": "source_type",
                    "target_role": "target_type",
                    "relation_field": "relation",
                }
            },
        ]
    )
    wrapper.finish_init(_init_ctx())
    return wrapper


def _run_pipeline_on_rows(
    wrapper: ActorWrapper, rows: list[dict[str, object]]
) -> list[tuple[str, str, str | None]]:
    ctx = ExtractionContext()
    base = LocationIndex()
    for i, row in enumerate(rows):
        wrapper(ctx, base.extend((i,)), doc=dict(row))
    return [
        (intent.edge.source, intent.edge.target, intent.edge.relation)
        for intent in ctx.edge_intents
    ]


_TYPE_LOOKUP_VIEW: dict[str, object] = {
    "kind": "type_lookup",
    "table": "entity_types",
    "identity": "entity_id",
    "type_column": "type_name",
    "source": "parent",
    "target": "child",
    "relation": "link_type",
}


def _setup_split_lookup_tables_db() -> str:
    """Edge table with separate source/target lookup tables (same column names)."""
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    conn_str = f"sqlite:///{path}"
    from sqlalchemy import create_engine, text

    engine = create_engine(conn_str)
    with engine.connect() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE src_entity_types (
                    entity_id TEXT PRIMARY KEY,
                    type_name TEXT NOT NULL
                )
                """
            )
        )
        conn.execute(
            text(
                """
                CREATE TABLE tgt_entity_types (
                    entity_id TEXT PRIMARY KEY,
                    type_name TEXT NOT NULL
                )
                """
            )
        )
        conn.execute(
            text(
                """
                INSERT INTO src_entity_types (entity_id, type_name) VALUES
                    ('a1', 'project'),
                    ('a2', 'task'),
                    ('a3', 'project'),
                    ('a4', 'task'),
                    ('a5', 'milestone')
                """
            )
        )
        conn.execute(
            text(
                """
                INSERT INTO tgt_entity_types (entity_id, type_name) VALUES
                    ('a1', 'project'),
                    ('a2', 'task'),
                    ('a3', 'project'),
                    ('a4', 'task'),
                    ('a5', 'milestone')
                """
            )
        )
        conn.execute(
            text(
                """
                CREATE TABLE mix_links (
                    id INTEGER PRIMARY KEY,
                    parent TEXT NOT NULL,
                    child TEXT NOT NULL,
                    link_type TEXT NOT NULL
                )
                """
            )
        )
        conn.execute(
            text(
                """
                INSERT INTO mix_links (id, parent, child, link_type) VALUES
                    (1, 'a1', 'a2', 'contains'),
                    (2, 'a3', 'a4', 'contains'),
                    (3, 'a1', 'a5', 'depends_on')
                """
            )
        )
        conn.commit()
    return conn_str


def _setup_mismatched_join_keys_db() -> str:
    """One lookup table; source FK joins by_uuid, target FK joins by_code."""
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    conn_str = f"sqlite:///{path}"
    from sqlalchemy import create_engine, text

    engine = create_engine(conn_str)
    with engine.connect() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE wide_types (
                    by_uuid TEXT PRIMARY KEY,
                    by_code TEXT NOT NULL UNIQUE,
                    type_name TEXT NOT NULL
                )
                """
            )
        )
        conn.execute(
            text(
                """
                INSERT INTO wide_types (by_uuid, by_code, type_name) VALUES
                    ('a1', 'PU-A1', 'project'),
                    ('a2', 'CH-A2', 'task'),
                    ('a3', 'PU-A3', 'project'),
                    ('a4', 'CH-A4', 'task'),
                    ('a5', 'MS-A5', 'milestone')
                """
            )
        )
        conn.execute(
            text(
                """
                CREATE TABLE wide_links (
                    id INTEGER PRIMARY KEY,
                    parent_uuid TEXT NOT NULL,
                    child_code TEXT NOT NULL,
                    link_type TEXT NOT NULL
                )
                """
            )
        )
        conn.execute(
            text(
                """
                INSERT INTO wide_links (id, parent_uuid, child_code, link_type) VALUES
                    (1, 'a1', 'CH-A2', 'contains'),
                    (2, 'a3', 'CH-A4', 'contains'),
                    (3, 'a1', 'MS-A5', 'depends_on')
                """
            )
        )
        conn.commit()
    return conn_str


def _setup_split_distinct_type_columns_db() -> str:
    """Separate lookup tables with different discriminator column names."""
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    conn_str = f"sqlite:///{path}"
    from sqlalchemy import create_engine, text

    engine = create_engine(conn_str)
    with engine.connect() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE src_kind (entity_id TEXT PRIMARY KEY, vertex_kind TEXT NOT NULL)
                """
            )
        )
        conn.execute(
            text(
                """
                CREATE TABLE tgt_kind (entity_id TEXT PRIMARY KEY, label TEXT NOT NULL)
                """
            )
        )
        conn.execute(
            text(
                """
                INSERT INTO src_kind (entity_id, vertex_kind) VALUES
                    ('a1', 'project'),
                    ('a2', 'task'),
                    ('a3', 'project'),
                    ('a4', 'task'),
                    ('a5', 'milestone')
                """
            )
        )
        conn.execute(
            text(
                """
                INSERT INTO tgt_kind (entity_id, label) VALUES
                    ('a1', 'project'),
                    ('a2', 'task'),
                    ('a3', 'project'),
                    ('a4', 'task'),
                    ('a5', 'milestone')
                """
            )
        )
        conn.execute(
            text(
                """
                CREATE TABLE typecol_links (
                    id INTEGER PRIMARY KEY,
                    parent TEXT NOT NULL,
                    child TEXT NOT NULL,
                    link_type TEXT NOT NULL
                )
                """
            )
        )
        conn.execute(
            text(
                """
                INSERT INTO typecol_links (id, parent, child, link_type) VALUES
                    (1, 'a1', 'a2', 'contains'),
                    (2, 'a3', 'a4', 'contains'),
                    (3, 'a1', 'a5', 'depends_on')
                """
            )
        )
        conn.commit()
    return conn_str


class TestSelectSpecFromDict:
    """Parsing SelectSpec from declarative dicts."""

    def test_type_lookup_from_dict(self):
        """type_lookup fields round-trip via from_dict."""
        spec = SelectSpec.from_dict(_TYPE_LOOKUP_VIEW)
        assert spec.kind == "type_lookup"
        assert spec.table == "entity_types"
        assert spec.identity == "entity_id"
        assert spec.type_column == "type_name"
        assert spec.source == "parent"
        assert spec.target == "child"
        assert spec.relation == "link_type"


class TestTypeLookupSqlFeedsPipeline:
    """type_lookup SQL rows match vertex_router+edge pipeline field mapping."""

    def test_type_lookup_rows_produce_expected_edges(self):
        """Rows from type_lookup view are consumed directly by the new pipeline."""
        conn_str = _setup_test_db()
        spec = SelectSpec.from_dict(_TYPE_LOOKUP_VIEW)
        sql = _sql_for_sqlite(spec.build_sql(schema="main", base_table="entity_links"))
        rows = _fetch_rows(conn_str, sql)

        assert len(rows) == 3
        first = rows[0]
        assert first["source_type"] == "project"
        assert first["target_type"] == "task"
        assert first["relation"] == "contains"

        triples = _run_pipeline_on_rows(_make_symmetric_pipeline(), rows)
        assert Counter(triples) == Counter(
            [
                ("project", "task", "contains"),
                ("project", "task", "contains"),
                ("project", "milestone", "depends_on"),
            ]
        )


class TestTableConnectorViewFeedsPipeline:
    """TableConnector.view build_query produces the same edge contract."""

    def test_table_connector_query_rows_match_pipeline(self):
        connector = TableConnector(
            table_name="entity_links",
            schema_name="main",
            view=_TYPE_LOOKUP_VIEW,
        )
        conn_str = _setup_test_db()
        sql = _sql_for_sqlite(connector.build_query("main"))
        rows = _fetch_rows(conn_str, sql)

        triples = _run_pipeline_on_rows(_make_symmetric_pipeline(), rows)
        assert Counter(triples) == Counter(
            [
                ("project", "task", "contains"),
                ("project", "task", "contains"),
                ("project", "milestone", "depends_on"),
            ]
        )


class TestTypeLookupPerSideConfiguration:
    """Per-side lookup table and join key overrides."""

    def test_split_source_target_lookup_tables(self):
        conn_str = _setup_split_lookup_tables_db()
        spec = SelectSpec(
            kind="type_lookup",
            source_table="src_entity_types",
            target_table="tgt_entity_types",
            identity="entity_id",
            type_column="type_name",
            source="parent",
            target="child",
            relation="link_type",
        )
        sql = _sql_for_sqlite(spec.build_sql(schema="main", base_table="mix_links"))
        assert '"src_entity_types" s' in sql
        assert '"tgt_entity_types" t' in sql
        rows = _fetch_rows(conn_str, sql)
        triples = _run_pipeline_on_rows(_make_symmetric_pipeline(), rows)
        assert Counter(triples) == Counter(
            [
                ("project", "task", "contains"),
                ("project", "task", "contains"),
                ("project", "milestone", "depends_on"),
            ]
        )

    def test_mismatched_join_keys_same_lookup_table(self):
        conn_str = _setup_mismatched_join_keys_db()
        spec = SelectSpec(
            kind="type_lookup",
            table="wide_types",
            type_column="type_name",
            source="parent_uuid",
            target="child_code",
            source_identity="by_uuid",
            target_identity="by_code",
            relation="link_type",
        )
        sql = _sql_for_sqlite(spec.build_sql(schema="main", base_table="wide_links"))
        assert 'base."parent_uuid" = s."by_uuid"' in sql
        assert 'base."child_code" = t."by_code"' in sql
        rows = _fetch_rows(conn_str, sql)
        triples = _run_pipeline_on_rows(_make_symmetric_pipeline(), rows)
        assert Counter(triples) == Counter(
            [
                ("project", "task", "contains"),
                ("project", "task", "contains"),
                ("project", "milestone", "depends_on"),
            ]
        )

    def test_per_side_type_column_names(self):
        conn_str = _setup_split_distinct_type_columns_db()
        spec = SelectSpec(
            kind="type_lookup",
            source_table="src_kind",
            target_table="tgt_kind",
            identity="entity_id",
            source_type_column="vertex_kind",
            target_type_column="label",
            source="parent",
            target="child",
            relation="link_type",
        )
        sql = _sql_for_sqlite(spec.build_sql(schema="main", base_table="typecol_links"))
        assert 's."vertex_kind" AS source_type' in sql
        assert 't."label" AS target_type' in sql
        rows = _fetch_rows(conn_str, sql)
        triples = _run_pipeline_on_rows(_make_symmetric_pipeline(), rows)
        assert Counter(triples) == Counter(
            [
                ("project", "task", "contains"),
                ("project", "task", "contains"),
                ("project", "milestone", "depends_on"),
            ]
        )


class TestSelectKindSelectAsymmetricLookup:
    """kind=select with a single type join: static source vertex, dynamic target type."""

    def test_single_join_select_static_source_dynamic_target(self):
        """Inline SQL fallback when type_lookup shorthand is not enough."""
        conn_str = _setup_test_db()
        spec = SelectSpec(
            kind="select",
            from_="entity_links",
            joins=[
                {
                    "table": "entity_types",
                    "alias": "t",
                    "on_self": "child",
                    "on_other": "entity_id",
                    "join_type": "LEFT",
                }
            ],
            select=[
                'base."parent" AS source_id',
                "'project' AS source_type",
                'base."child" AS target_id',
                't."type_name" AS target_type',
                'base."link_type" AS relation',
            ],
            where=FilterExpression(
                kind="leaf",
                property="t.entity_id",
                cmp_operator=ComparisonOperator.IS_NOT_NULL,
                value=[],
            ),
        )
        sql = _sql_for_sqlite(spec.build_sql(schema="main", base_table="entity_links"))
        rows = _fetch_rows(conn_str, sql)

        assert len(rows) == 3
        assert rows[0]["target_type"] == "task"

        # Mixed-mode pipeline: static source "project" + dynamic target from slot.
        mixed = ActorWrapper(
            pipeline=[
                {"vertex": "project", "from": {"id": "source_id"}},
                {
                    "vertex_router": {
                        "type_field": "target_type",
                        "from": {"id": "target_id"},
                    }
                },
                {
                    "edge": {
                        "from": "project",
                        "target_role": "target_type",
                        "relation_field": "relation",
                    }
                },
            ]
        )
        mixed.finish_init(_init_ctx())
        triples = _run_pipeline_on_rows(mixed, rows)
        assert Counter(triples) == Counter(
            [
                ("project", "task", "contains"),
                ("project", "task", "contains"),
                ("project", "milestone", "depends_on"),
            ]
        )


class TestSelectStructuredItemsAndConcat:
    """Ergonomic select items (base / from_join) and concat_select_parts."""

    def test_double_type_lookup_via_structured_select_matches_type_lookup_rows(self):
        """Two joins to the same lookup table without raw ``r.`` / ``expr`` noise."""
        conn_str = _setup_test_db()
        spec = SelectSpec(
            kind="select",
            joins=[
                {
                    "table": "entity_types",
                    "alias": "s",
                    "on_self": "parent",
                    "on_other": "entity_id",
                    "join_type": "LEFT",
                },
                {
                    "table": "entity_types",
                    "alias": "t",
                    "on_self": "child",
                    "on_other": "entity_id",
                    "join_type": "LEFT",
                },
            ],
            select=[
                {"base": "parent", "as": "source_id"},
                {"from_join": "s", "column": "type_name", "as": "source_type"},
                {"base": "child", "as": "target_id"},
                {"from_join": "t", "column": "type_name", "as": "target_type"},
                {"base": "link_type", "as": "relation"},
            ],
        )
        sql = _sql_for_sqlite(spec.build_sql(schema="main", base_table="entity_links"))
        assert 'base."parent"' in sql
        assert 's."type_name" AS source_type' in sql
        rows = _fetch_rows(conn_str, sql)
        triples = _run_pipeline_on_rows(_make_symmetric_pipeline(), rows)
        assert Counter(triples) == Counter(
            [
                ("project", "task", "contains"),
                ("project", "task", "contains"),
                ("project", "milestone", "depends_on"),
            ]
        )

    def test_concat_select_parts_equivalent_to_single_spec(self):
        """Two SelectSpec fragments merge to the same SQL as one inline spec."""
        one = SelectSpec(
            kind="select",
            joins=[
                {
                    "table": "entity_types",
                    "alias": "s",
                    "on_self": "parent",
                    "on_other": "entity_id",
                    "join_type": "LEFT",
                },
                {
                    "table": "entity_types",
                    "alias": "t",
                    "on_self": "child",
                    "on_other": "entity_id",
                    "join_type": "LEFT",
                },
            ],
            select=[
                {"base": "parent", "as": "source_id"},
                {"from_join": "s", "column": "type_name", "as": "source_type"},
                {"base": "child", "as": "target_id"},
                {"from_join": "t", "column": "type_name", "as": "target_type"},
                {"base": "link_type", "as": "relation"},
            ],
        )
        head = SelectSpec(
            kind="select",
            joins=[
                {
                    "table": "entity_types",
                    "alias": "s",
                    "on_self": "parent",
                    "on_other": "entity_id",
                    "join_type": "LEFT",
                }
            ],
            select=[
                {"base": "parent", "as": "source_id"},
                {"from_join": "s", "column": "type_name", "as": "source_type"},
            ],
        )
        tail = SelectSpec(
            kind="select",
            joins=[
                {
                    "table": "entity_types",
                    "alias": "t",
                    "on_self": "child",
                    "on_other": "entity_id",
                    "join_type": "LEFT",
                }
            ],
            select=[
                {"base": "child", "as": "target_id"},
                {"from_join": "t", "column": "type_name", "as": "target_type"},
                {"base": "link_type", "as": "relation"},
            ],
        )
        merged = SelectSpec.concat_select_parts(head, tail)
        assert one.build_sql("main", "entity_links") == merged.build_sql(
            "main", "entity_links"
        )

    def test_from_join_bad_alias_raises(self):
        with pytest.raises(ValueError, match="not among join aliases"):
            SelectSpec(
                kind="select",
                joins=[
                    {
                        "table": "entity_types",
                        "alias": "s",
                        "on_self": "parent",
                        "on_other": "entity_id",
                    }
                ],
                select=[{"from_join": "unknown", "column": "type_name"}],
            ).build_sql("main", "entity_links")

    def test_custom_base_alias_used_in_sql(self):
        spec = SelectSpec(
            kind="select",
            base_alias="row",
            joins=[
                {
                    "table": "entity_types",
                    "alias": "t",
                    "on_self": "child",
                    "on_other": "entity_id",
                    "join_type": "LEFT",
                }
            ],
            select=[ALL_BASE_COLUMNS, {"from_join": "t", "column": "type_name"}],
        )
        sql = _sql_for_sqlite(spec.build_sql(schema="main", base_table="entity_links"))
        assert '"entity_links" row ' in sql
        assert "row.*" in sql


class TestSelectColumnSet:
    """A view's ``select`` stands for a set of named columns."""

    _JOINS = [
        {
            "table": "all_classes",
            "alias": "machine_types",
            "on_self": "machine_id",
            "on_other": "entity_id",
        },
        {
            "table": "all_classes",
            "alias": "line_types",
            "on_self": "line_id",
            "on_other": "entity_id",
        },
    ]

    def test_all_base_holds_the_base_columns_named_beside_it(self):
        spec = SelectSpec.from_dict(
            {
                "joins": self._JOINS,
                "select": [
                    ALL_BASE_COLUMNS,
                    {"base": "machine_id"},
                    {"base": "line_id"},
                    {
                        "from_join": "machine_types",
                        "column": "type_name",
                        "as": "machine_type",
                    },
                    {
                        "from_join": "line_types",
                        "column": "type_name",
                        "as": "line_type",
                    },
                ],
            }
        )

        sql = spec.build_sql("public", "assets")

        assert sql.startswith(
            'SELECT base.*, machine_types."type_name" AS machine_type, '
            'line_types."type_name" AS line_type FROM'
        )

    def test_a_base_column_under_a_new_name_stays(self):
        spec = SelectSpec(
            joins=self._JOINS[:1],
            select=[ALL_BASE_COLUMNS, {"base": "machine_id", "as": "machine"}],
        )

        assert spec.build_sql("public", "assets").startswith(
            'SELECT base.*, base."machine_id" AS machine FROM'
        )

    def test_a_repeated_item_is_one_column(self):
        head = SelectSpec(joins=self._JOINS[:1])
        tail = SelectSpec(joins=self._JOINS[1:])
        merged = SelectSpec.concat_select_parts(head, tail)

        assert merged.build_sql("public", "assets").startswith("SELECT base.* FROM")

    def test_two_columns_under_one_name_are_refused(self):
        with pytest.raises(ValueError, match="two columns are named 'kind'"):
            SelectSpec(
                joins=self._JOINS,
                select=[
                    {"from_join": "machine_types", "column": "type_name", "as": "kind"},
                    {"from_join": "line_types", "column": "type_name", "as": "kind"},
                ],
            )


class TestResourceMapperTypeLookupOverride:
    """type_lookup_overrides attach a view to introspected edge tables."""

    def test_type_lookup_overrides_sets_view_on_connector(self):
        from graflo.db.postgres.conn import PostgresConnection

        mock_conn = MagicMock(spec=PostgresConnection)
        mock_result = MagicMock()
        mock_result.schema_name = "public"
        mock_result.vertex_tables = []
        mock_edge = MagicMock()
        mock_edge.name = "entity_links"
        mock_result.edge_tables = [mock_edge]
        mock_conn.introspect_schema.return_value = mock_result
        mock_conn.config = PostgresConfig(
            uri="postgresql://localhost:5432/db",
            username="u",
            password="p",
            database="db",
            schema_name="public",
        )

        mapper = ResourceMapper()
        bindings = mapper.create_bindings_from_postgres(
            conn=mock_conn,
            schema_name="public",
            type_lookup_overrides={
                "entity_links": {
                    "table": "entity_types",
                    "identity": "entity_id",
                    "type_column": "type_name",
                    "source": "parent",
                    "target": "child",
                    "relation": "link_type",
                },
            },
        )

        tp = bindings.get_connectors_for_resource("entity_links")[0]
        assert isinstance(tp, TableConnector)
        assert tp.view is not None
        assert tp.view.kind == "type_lookup"
        assert tp.view.table == "entity_types"
        assert tp.view.identity == "entity_id"
