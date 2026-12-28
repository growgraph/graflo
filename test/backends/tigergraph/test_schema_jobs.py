"""The schema-change jobs that define a schema and its indexes, and how a refusal is reported."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from typing import Any, cast

import pytest

from graflo.architecture.evolution.sanitize import physical_schema
from graflo.architecture.schema import Schema
from graflo.db.property_type_support import UnsupportedIndexError
from graflo.db.tigergraph.conn import TigerGraphConnection
from graflo.db.tigergraph.schema_ddl import SchemaDdlBuilder
from graflo.onto import DBType

SUCCEEDED = "Local schema change succeeded."


def _schema(indexes: dict[str, list[list[str]]] | None = None, **person: Any) -> Schema:
    return Schema.model_validate(
        {
            "metadata": {"name": "people"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "person",
                            "properties": [
                                "id",
                                "name",
                                {"name": "age", "type": "INT"},
                                {"name": "score", "type": "FLOAT"},
                            ],
                            "identity": ["id"],
                            **person,
                        },
                        {
                            "name": "city",
                            "properties": ["cid", "label"],
                            "identity": ["cid"],
                        },
                    ]
                },
                "edge_config": {
                    "edges": [
                        {"source": "person", "target": "city", "relation": "lives_in"}
                    ]
                },
            },
            "db_profile": {
                "db_flavor": "tigergraph",
                "vertex_storage_names": {"person": "Person"},
                "vertex_indexes": {
                    vertex: [{"properties": p} for p in declared]
                    for vertex, declared in (indexes or {}).items()
                },
            },
        }
    )


def _connection(reply: str = SUCCEEDED) -> tuple[TigerGraphConnection, list[str]]:
    """A connection that records the jobs sent, answering each with *reply*."""
    sent: list[str] = []
    conn = TigerGraphConnection.__new__(TigerGraphConnection)
    stub = cast(Any, conn)
    stub.config = SimpleNamespace(max_job_size=15000, database="g", schema_name=None)
    stub._require_configured_graph_name = lambda: "g"

    def execute(command: str) -> str:
        if "CREATE SCHEMA_CHANGE JOB" not in command:
            return ""
        sent.append(command)
        return reply

    stub._execute_gsql = execute
    return conn, sent


def _define_indexes(conn: TigerGraphConnection, schema: Schema) -> None:
    conn.define_vertex_indexes(schema.core_schema.vertex_config, schema=schema)


def test_a_small_schema_is_one_job_with_vertices_first() -> None:
    builder = SchemaDdlBuilder()
    vertices, edges = builder.schema_statements(_schema())

    ((name, gsql),) = builder.schema_change_jobs("g", [*vertices, *edges], 15000)

    assert name == "schema_change_g"
    assert gsql.count("RUN SCHEMA_CHANGE JOB") == 1
    assert gsql.index("ADD VERTEX city") < gsql.index("ADD DIRECTED EDGE lives_in")


def test_a_schema_past_the_job_size_is_split_in_order() -> None:
    builder = SchemaDdlBuilder()
    statements = ["vertex:1", "vertex:2" + "x" * 5000, "vertex:3", "edge:1", "edge:2"]

    jobs = builder.schema_change_jobs("g", statements, 3000)

    assert [name for name, _ in jobs] == [
        f"schema_change_g_batch_{i}" for i in range(len(jobs))
    ]
    assert len(jobs) > 1
    body = "\n".join(gsql for _, gsql in jobs)
    assert sorted(statements, key=body.index) == statements


def test_every_index_is_added_by_one_job_run_in_its_graph() -> None:
    conn, sent = _connection()

    _define_indexes(conn, _schema({"person": [["name"], ["age"]], "city": [["label"]]}))

    (job,) = sent
    assert job.startswith("USE GRAPH g\n")
    assert "ALTER VERTEX Person ADD INDEX Person_name_index ON (name)" in job
    assert "ALTER VERTEX Person ADD INDEX Person_age_index ON (age)" in job
    assert "ALTER VERTEX city ADD INDEX city_label_index ON (label)" in job
    assert job.endswith("RUN SCHEMA_CHANGE JOB add_indexes_g")


def test_a_schema_without_indexes_runs_no_index_job() -> None:
    conn, sent = _connection()

    _define_indexes(conn, _schema())

    assert sent == []


def test_a_refused_index_job_is_an_error() -> None:
    conn, _ = _connection("Semantic Check Fails: no graph is used")

    with pytest.raises(RuntimeError, match="no graph is used"):
        conn.define_indexes(_schema({"person": [["name"]]}))


def test_the_primary_key_gets_no_second_index() -> None:
    conn, sent = _connection()

    _define_indexes(conn, _schema({"person": [["id"]]}))

    assert sent == []


def test_an_index_follows_a_property_stored_under_another_name() -> None:
    schema = physical_schema(
        _schema({"person": [["key"]]}, properties=["id", "key"]), DBType.TIGERGRAPH
    )
    conn, sent = _connection()

    _define_indexes(conn, schema)

    (job,) = sent
    stored = next(
        p.name
        for p in schema.core_schema.vertex_config["person"].properties
        if p.name.startswith("key")
    )
    assert stored != "key"
    assert f"ON ({stored})" in job


def test_a_declared_index_on_a_type_tigergraph_cannot_index_is_refused() -> None:
    with pytest.raises(UnsupportedIndexError, match="FLOAT.*'person'"):
        SchemaDdlBuilder().schema_statements(_schema({"person": [["score"]]}))


def test_an_index_derived_from_a_secondary_identity_is_skipped_when_it_cannot_be_built(
    caplog: pytest.LogCaptureFixture,
) -> None:
    schema = _schema(
        secondary_identities=[
            {"name": "by_score", "properties": ["score"]},
            {"name": "by_two", "properties": ["name", "age"]},
            {"name": "by_name", "properties": ["name"]},
        ]
    )
    conn, sent = _connection()

    SchemaDdlBuilder().schema_statements(schema)
    with caplog.at_level(logging.WARNING):
        _define_indexes(conn, schema)

    (job,) = sent
    assert job.count("ADD INDEX") == 1
    assert "['score']" in caplog.text and "['name', 'age']" in caplog.text
