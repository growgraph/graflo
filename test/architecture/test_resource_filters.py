"""Unit tests for resource-level query enhancements.

Tests cover:
- FilterExpression IS_NULL / IS_NOT_NULL across all flavours
- TableConnector.build_query() with joins and filters
- Auto-JOIN generation helper (enrich_edge_pattern_with_joins)
"""

from __future__ import annotations

import os
import tempfile

import pytest

from graflo.architecture.contract.bindings import (
    Bindings,
    ColumnTimeFilter,
    TableConnector,
)
from graflo.data_source.sql import SQLConfig, SQLDataSource
from graflo.filter import JoinClause
from graflo.filter.onto import ComparisonOperator, FilterExpression, LogicalOperator
from graflo.filter.select import SelectSpec
from graflo.onto import ExpressionFlavor

# ---------------------------------------------------------------
# Phase 1: IS_NULL / IS_NOT_NULL operators
# ---------------------------------------------------------------


class TestIsNullIsNotNull:
    """FilterExpression rendering of IS_NULL / IS_NOT_NULL across flavours."""

    def _leaf(self, field: str, op: ComparisonOperator) -> FilterExpression:
        return FilterExpression(kind="leaf", property=field, cmp_operator=op)

    # --- SQL ---

    def test_is_null_sql(self):
        expr = self._leaf("class_name", ComparisonOperator.IS_NULL)
        assert expr(kind=ExpressionFlavor.SQL) == '"class_name" IS NULL'

    def test_is_not_null_sql(self):
        expr = self._leaf("class_name", ComparisonOperator.IS_NOT_NULL)
        assert expr(kind=ExpressionFlavor.SQL) == '"class_name" IS NOT NULL'

    def test_is_not_null_sql_aliased_field(self):
        """Dotted field ``s.id`` should render as ``s."id" IS NOT NULL``."""
        expr = self._leaf("s.id", ComparisonOperator.IS_NOT_NULL)
        assert expr(kind=ExpressionFlavor.SQL) == 's."id" IS NOT NULL'

    # --- AQL ---

    def test_is_null_aql(self):
        expr = self._leaf("name", ComparisonOperator.IS_NULL)
        assert expr(doc_name="d", kind=ExpressionFlavor.AQL) == 'd["name"] == null'

    def test_is_not_null_aql(self):
        expr = self._leaf("name", ComparisonOperator.IS_NOT_NULL)
        assert expr(doc_name="d", kind=ExpressionFlavor.AQL) == 'd["name"] != null'

    # --- Cypher ---

    def test_is_null_cypher(self):
        expr = self._leaf("age", ComparisonOperator.IS_NULL)
        assert expr(doc_name="n", kind=ExpressionFlavor.CYPHER) == "n.age IS NULL"

    def test_is_not_null_cypher(self):
        expr = self._leaf("age", ComparisonOperator.IS_NOT_NULL)
        assert expr(doc_name="n", kind=ExpressionFlavor.CYPHER) == "n.age IS NOT NULL"

    # --- GSQL (TigerGraph) ---

    def test_is_null_gsql(self):
        expr = self._leaf("status", ComparisonOperator.IS_NULL)
        assert expr(doc_name="v", kind=ExpressionFlavor.GSQL) == "v.status IS NULL"

    def test_is_not_null_gsql(self):
        expr = self._leaf("status", ComparisonOperator.IS_NOT_NULL)
        assert expr(doc_name="v", kind=ExpressionFlavor.GSQL) == "v.status IS NOT NULL"

    # --- REST++ (TigerGraph with empty doc_name) ---

    def test_is_null_restpp(self):
        expr = self._leaf("x", ComparisonOperator.IS_NULL)
        result = expr(doc_name="", kind=ExpressionFlavor.GSQL)
        assert result == 'x=""'

    def test_is_not_null_restpp(self):
        expr = self._leaf("x", ComparisonOperator.IS_NOT_NULL)
        result = expr(doc_name="", kind=ExpressionFlavor.GSQL)
        assert result == 'x!=""'

    # --- Python ---

    def test_is_null_python_true(self):
        expr = self._leaf("col", ComparisonOperator.IS_NULL)
        assert expr(kind=ExpressionFlavor.PYTHON, col=None) is True

    def test_is_null_python_false(self):
        expr = self._leaf("col", ComparisonOperator.IS_NULL)
        assert expr(kind=ExpressionFlavor.PYTHON, col="val") is False

    def test_is_not_null_python_true(self):
        expr = self._leaf("col", ComparisonOperator.IS_NOT_NULL)
        assert expr(kind=ExpressionFlavor.PYTHON, col="val") is True

    def test_is_not_null_python_false(self):
        expr = self._leaf("col", ComparisonOperator.IS_NOT_NULL)
        assert expr(kind=ExpressionFlavor.PYTHON, col=None) is False

    # --- Composite with IS_NOT_NULL ---

    def test_and_with_is_not_null_sql(self):
        expr = FilterExpression(
            kind="composite",
            operator=LogicalOperator.AND,
            deps=[
                self._leaf("s.id", ComparisonOperator.IS_NOT_NULL),
                self._leaf("t.id", ComparisonOperator.IS_NOT_NULL),
            ],
        )
        result = expr(kind=ExpressionFlavor.SQL)
        assert isinstance(result, str)
        assert 's."id" IS NOT NULL' in result
        assert 't."id" IS NOT NULL' in result
        assert " AND " in result

    # --- value list is cleared for null ops ---

    def test_value_cleared(self):
        expr = FilterExpression(
            kind="leaf",
            property="f",
            cmp_operator=ComparisonOperator.IS_NULL,
            value=["should_be_cleared"],
        )
        assert expr.value == []


# ---------------------------------------------------------------
# Phase 2: TableConnector.build_query
# ---------------------------------------------------------------


class TestTableConnectorBuildQuery:
    """TableConnector.build_query() generates correct SQL."""

    def test_simple_select_star(self):
        tp = TableConnector(table_name="users")
        q = tp.build_query("public")
        assert q == 'SELECT * FROM "public"."users"'

    def test_with_date_filter(self):
        tp = TableConnector(
            table_name="events",
            time_filter=ColumnTimeFilter(
                column="created_at",
                start="2020-01-01",
                start_inclusive=False,
            ),
        )
        q = tp.build_query("public")
        assert 'WHERE "created_at" >' in q

    def test_with_filter_expression(self):
        f = FilterExpression(
            kind="leaf",
            property="class_name",
            cmp_operator=ComparisonOperator.EQ,
            value=["machine"],
        )
        tp = TableConnector(table_name="classes", filters=[f])
        q = tp.build_query("myschema")
        assert "WHERE" in q
        assert "\"class_name\" = 'machine'" in q

    def test_with_multiple_filters(self):
        f1 = FilterExpression(
            kind="leaf",
            property="status",
            cmp_operator=ComparisonOperator.EQ,
            value=["active"],
        )
        f2 = FilterExpression(
            kind="leaf",
            property="age",
            cmp_operator=ComparisonOperator.GE,
            value=[18],
        )
        tp = TableConnector(table_name="people", filters=[f1, f2])
        q = tp.build_query("public")
        assert "AND" in q
        assert '"status"' in q
        assert '"age"' in q

    def test_with_single_join(self):
        jc = JoinClause(
            table="addresses",
            alias="a",
            on_self="address_id",
            on_other="id",
        )
        tp = TableConnector(table_name="users", joins=[jc])
        q = tp.build_query("public")
        assert "LEFT JOIN" in q
        assert '"public"."addresses" a' in q
        assert 'base."address_id" = a."id"' in q
        # base table aliased as 'base'
        assert "base.*" in q

    def test_with_two_joins_same_table(self):
        """Relation-table style: two joins to same table with different aliases."""
        jc_s = JoinClause(
            table="classes",
            alias="s",
            on_self="parent",
            on_other="id",
        )
        jc_t = JoinClause(
            table="classes",
            alias="t",
            on_self="child",
            on_other="id",
        )
        f1 = FilterExpression(
            kind="leaf",
            property="s.id",
            cmp_operator=ComparisonOperator.IS_NOT_NULL,
        )
        f2 = FilterExpression(
            kind="leaf",
            property="t.id",
            cmp_operator=ComparisonOperator.IS_NOT_NULL,
        )
        tp = TableConnector(
            table_name="asset_relation",
            joins=[jc_s, jc_t],
            filters=[f1, f2],
        )
        q = tp.build_query("mx")
        # Both JOINs present
        assert '"mx"."classes" s' in q
        assert '"mx"."classes" t' in q
        assert 'base."parent" = s."id"' in q
        assert 'base."child" = t."id"' in q
        # IS NOT NULL filters
        assert 's."id" IS NOT NULL' in q
        assert 't."id" IS NOT NULL' in q

    def test_join_with_select_fields(self):
        jc = JoinClause(
            table="classes",
            alias="s",
            on_self="parent",
            on_other="id",
            select_fields=["id", "class_name"],
        )
        tp = TableConnector(table_name="rel", joins=[jc])
        q = tp.build_query("public")
        assert 's."id" AS "s__id"' in q
        assert 's."class_name" AS "s__class_name"' in q

    def test_explicit_select_columns(self):
        tp = TableConnector(
            table_name="t",
            select_columns=["a", "b"],
        )
        q = tp.build_query("public")
        assert q.startswith("SELECT a, b FROM")

    def test_schema_defaults_to_public(self):
        tp = TableConnector(table_name="t")
        q = tp.build_query()
        assert '"public"."t"' in q

    def test_view_query_includes_connector_filters(self):
        view = SelectSpec(
            kind="select",
            select=[{"base": "id"}],
        )
        filt = FilterExpression(
            kind="leaf",
            property="status",
            cmp_operator=ComparisonOperator.EQ,
            value=["active"],
        )
        tp = TableConnector(table_name="users", view=view, filters=[filt])
        q = tp.build_query("public")
        # The whole query: a join-less view declares no `base` alias, so the
        # condition must not be qualified with one.
        assert q == 'SELECT "id" FROM "public"."users" WHERE "status" = \'active\''

    def test_view_query_appends_connector_filters_to_existing_where(self):
        view = SelectSpec(
            kind="select",
            select=[{"base": "id"}],
            where=FilterExpression(
                kind="leaf",
                property="role",
                cmp_operator=ComparisonOperator.EQ,
                value=["admin"],
            ),
        )
        filt = FilterExpression(
            kind="leaf",
            property="status",
            cmp_operator=ComparisonOperator.EQ,
            value=["active"],
        )
        tp = TableConnector(table_name="users", view=view, filters=[filt])
        q = tp.build_query("public")
        assert q == (
            'SELECT "id" FROM "public"."users" '
            "WHERE \"role\" = 'admin' AND \"status\" = 'active'"
        )

    def test_view_query_supports_dict_filter_entries(self):
        view = SelectSpec(
            kind="select",
            select=[{"base": "id"}],
        )
        tp = TableConnector(
            table_name="users",
            view=view,
            filters=[
                {
                    "kind": "leaf",
                    "field": "status",
                    "cmp_operator": ComparisonOperator.EQ,
                    "value": ["active"],
                }
            ],
        )
        q = tp.build_query("public")
        assert q == 'SELECT "id" FROM "public"."users" WHERE "status" = \'active\''

    def test_dict_filter_without_kind_model_validates_as_leaf(self):
        """Pushdown dicts from YAML often omit ``kind``; model_validate must infer leaf."""
        expr = FilterExpression.model_validate(
            {
                "cmp_operator": ComparisonOperator.IS_NOT_NULL,
                "property": "source.record_id",
            }
        )
        assert expr.kind == "leaf"
        assert expr(kind=ExpressionFlavor.SQL) == 'source."record_id" IS NOT NULL'

    def test_untagged_composite_operator_not_consumed_as_unary(self):
        """Logical ``operator`` + ``deps`` must stay composite (not unary_op)."""
        inner = {"property": "a", "cmp_operator": ComparisonOperator.EQ, "value": [1]}
        expr = FilterExpression.model_validate(
            {"operator": "AND", "deps": [inner, dict(inner)]}
        )
        assert expr.kind == "composite"
        assert expr.operator == LogicalOperator.AND
        assert len(expr.deps) == 2

    def test_joined_query_qualifies_date_and_filter_columns(self):
        filt = FilterExpression(
            kind="leaf",
            property="status",
            cmp_operator=ComparisonOperator.EQ,
            value=["active"],
        )
        tp = TableConnector(
            table_name="events",
            time_filter=ColumnTimeFilter(
                column="created_at",
                start="2024-01-01",
                start_inclusive=True,
            ),
            filters=[filt],
            joins=[
                JoinClause(
                    table="users",
                    alias="u",
                    on_self="user_id",
                    on_other="id",
                )
            ],
        )
        q = tp.build_query("public")
        assert q.endswith(
            "WHERE base.\"created_at\" >= '2024-01-01' AND base.\"status\" = 'active'"
        )

    def test_date_range_query_runs_on_sqlite_without_interval(self):
        fd, path = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        conn_str = f"sqlite:///{path}"
        from sqlalchemy import create_engine, text

        engine = create_engine(conn_str)
        with engine.connect() as conn:
            conn.execute(
                text(
                    """
                    CREATE TABLE events (
                        id INTEGER PRIMARY KEY,
                        dt TEXT NOT NULL
                    )
                    """
                )
            )
            conn.execute(
                text(
                    """
                    INSERT INTO events (id, dt) VALUES
                        (1, '2024-01-01'),
                        (2, '2024-01-02'),
                        (3, '2024-01-03')
                    """
                )
            )
            conn.commit()

        tp = TableConnector(
            table_name="events",
            schema_name="main",
            time_filter=ColumnTimeFilter(
                column="dt",
                start="2024-01-01",
                interval="2D",
            ),
        )
        query = tp.build_query("main")
        assert "INTERVAL" not in query

        ds = SQLDataSource(
            config=SQLConfig(
                connection_string=conn_str,
                query=query.replace('"main".', ""),
            )
        )
        rows = list(ds)
        assert len(rows) == 2


# ---------------------------------------------------------------
# Phase 3: Auto-JOIN generation
# ---------------------------------------------------------------


class TestAutoJoin:
    """enrich_edge_pattern_with_joins adds JoinClauses from edge defs."""

    def _make_schema_and_patterns(self):
        """Build a minimal Schema + Connectors for the relation-table scenario."""
        from graflo.architecture.contract.ingestion import IngestionModel
        from graflo.architecture.schema import Schema

        schema = Schema.model_validate(
            {
                "metadata": {"name": "test", "version": "0.0.1"},
                "core_schema": {
                    "vertex_config": {
                        "vertices": [
                            {"name": "machine", "properties": ["id", "class_name"]},
                            {"name": "line", "properties": ["id", "class_name"]},
                        ],
                    },
                    "edge_config": {
                        "edges": [
                            {"source": "machine", "target": "line"},
                        ],
                    },
                },
                "db_profile": {},
            }
        )
        ingestion_model = IngestionModel.model_validate(
            {
                "resources": [
                    {
                        "name": "abc_relations",
                        "pipeline": [
                            {
                                "edge": {
                                    "from": "machine",
                                    "to": "line",
                                    "match_source": "parent",
                                    "match_target": "child",
                                }
                            }
                        ],
                    }
                ]
            }
        )
        ingestion_model.finish_init(schema.core_schema)

        bindings = Bindings()
        machine_connector = TableConnector(table_name="classes", schema_name="mx")
        bindings.add_connector(machine_connector)
        bindings.bind_resource("machine", machine_connector)
        line_connector = TableConnector(table_name="classes", schema_name="mx")
        bindings.add_connector(line_connector)
        bindings.bind_resource("line", line_connector)
        relations_connector = TableConnector(
            table_name="asset_relation", schema_name="mx"
        )
        bindings.add_connector(relations_connector)
        bindings.bind_resource("abc_relations", relations_connector)
        return schema, ingestion_model, bindings

    def test_enrichment_adds_joins(self):
        from graflo.hq.auto_join import enrich_edge_connector_with_joins

        schema, ingestion_model, bindings = self._make_schema_and_patterns()
        resource = ingestion_model.fetch_resource("abc_relations")
        connector = bindings.get_connectors_for_resource("abc_relations")[0]
        assert isinstance(connector, TableConnector)

        enrich_edge_connector_with_joins(
            resource=resource,
            connector=connector,
            bindings=bindings,
            vertex_config=schema.core_schema.vertex_config,
        )

        assert len(connector.joins) == 2

    def test_enrichment_accepts_resource_config_without_finish_init(self):
        from graflo.hq.auto_join import enrich_edge_connector_with_joins

        schema, ingestion_model, bindings = self._make_schema_and_patterns()
        resource_config = ingestion_model.resources[0]
        connector = bindings.get_connectors_for_resource("abc_relations")[0]
        assert isinstance(connector, TableConnector)
        connector.joins = []
        connector.filters = []

        enrich_edge_connector_with_joins(
            resource=resource_config,
            connector=connector,
            bindings=bindings,
            vertex_config=schema.core_schema.vertex_config,
        )

        assert len(connector.joins) == 2
        aliases = {j.alias for j in connector.joins}
        assert aliases == {"s", "t"}
        # The on_self fields come from edge match_source / match_target
        on_self_cols = {j.on_self for j in connector.joins}
        assert on_self_cols == {"parent", "child"}

    def test_enrichment_adds_is_not_null_filters(self):
        from graflo.hq.auto_join import enrich_edge_connector_with_joins

        schema, ingestion_model, bindings = self._make_schema_and_patterns()
        resource = ingestion_model.fetch_resource("abc_relations")
        connector = bindings.get_connectors_for_resource("abc_relations")[0]
        assert isinstance(connector, TableConnector)

        enrich_edge_connector_with_joins(
            resource=resource,
            connector=connector,
            bindings=bindings,
            vertex_config=schema.core_schema.vertex_config,
        )

        assert len(connector.filters) == 2
        rendered = [f(kind=ExpressionFlavor.SQL) for f in connector.filters]
        assert 's."id" IS NOT NULL' in rendered
        assert 't."id" IS NOT NULL' in rendered

    def test_enrichment_noop_when_joins_already_set(self):
        from graflo.hq.auto_join import enrich_edge_connector_with_joins

        schema, ingestion_model, bindings = self._make_schema_and_patterns()
        resource = ingestion_model.fetch_resource("abc_relations")
        connector = bindings.get_connectors_for_resource("abc_relations")[0]
        assert isinstance(connector, TableConnector)
        connector.joins = [JoinClause(table="x", alias="x", on_self="a", on_other="b")]

        enrich_edge_connector_with_joins(
            resource=resource,
            connector=connector,
            bindings=bindings,
            vertex_config=schema.core_schema.vertex_config,
        )

        # Should not have modified the existing join
        assert len(connector.joins) == 1
        assert connector.joins[0].table == "x"

    def test_full_query_after_enrichment(self):
        from graflo.hq.auto_join import enrich_edge_connector_with_joins

        schema, ingestion_model, bindings = self._make_schema_and_patterns()
        resource = ingestion_model.fetch_resource("abc_relations")
        connector = bindings.get_connectors_for_resource("abc_relations")[0]
        assert isinstance(connector, TableConnector)

        enrich_edge_connector_with_joins(
            resource=resource,
            connector=connector,
            bindings=bindings,
            vertex_config=schema.core_schema.vertex_config,
        )

        q = connector.build_query("mx")
        assert "LEFT JOIN" in q
        assert "IS NOT NULL" in q
        assert '"mx"."asset_relation"' in q

    def test_enrichment_raises_when_vertex_has_multiple_sql_sources(self):
        from graflo.hq.auto_join import enrich_edge_connector_with_joins

        schema, ingestion_model, bindings = self._make_schema_and_patterns()
        extra = TableConnector(
            name="machine_alt", table_name="classes_alt", schema_name="mx"
        )
        bindings.add_connector(extra)
        bindings.bind_resource("machine", extra)
        resource = ingestion_model.fetch_resource("abc_relations")
        connector = bindings.get_connectors_for_resource("abc_relations")[0]
        with pytest.raises(ValueError, match="Multiple TableConnectors"):
            enrich_edge_connector_with_joins(
                resource=resource,
                connector=connector,
                bindings=bindings,
                vertex_config=schema.core_schema.vertex_config,
            )
