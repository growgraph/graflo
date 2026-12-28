"""Clearing a graph's data: one delete per vertex type, and what a refused one leads to."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import pytest

from graflo.architecture.schema import Schema
from graflo.db.tigergraph.conn import TigerGraphConnection

REFUSED = "Semantic Check Fails: The vertex type Person does not exist!"


def _schema() -> Schema:
    return Schema.model_validate(
        {
            "metadata": {"name": "people"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {"name": "person", "properties": ["id"], "identity": ["id"]},
                        {"name": "city", "properties": ["id"], "identity": ["id"]},
                    ]
                },
                "edge_config": {"edges": []},
            },
            "db_profile": {
                "db_flavor": "tigergraph",
                "vertex_storage_names": {"person": "Person"},
            },
        }
    )


def _connection(
    refused: str | None = None, rest_reply: dict[str, Any] | None = None
) -> tuple[TigerGraphConnection, list[str], list[str]]:
    """A connection refusing the GSQL delete of *refused*; the GSQL and REST deletes sent."""
    gsql: list[str] = []
    rest: list[str] = []
    conn = TigerGraphConnection.__new__(TigerGraphConnection)
    stub = cast(Any, conn)
    stub.config = SimpleNamespace(database="g", schema_name=None)

    def execute(command: str) -> str:
        gsql.append(command)
        return REFUSED if command.endswith(f" {refused}") else "Deleted 3 vertices."

    def delete(vertex_type: str, graph_name: str) -> dict[str, Any]:
        rest.append(vertex_type)
        return rest_reply or {"error": False}

    stub._execute_gsql = execute
    stub._delete_vertices = delete
    return conn, gsql, rest


def test_each_type_is_deleted_by_one_statement() -> None:
    conn, gsql, rest = _connection()

    conn.clear_data(_schema())

    assert sorted(gsql) == [
        "USE GRAPH g\nDELETE FROM Person",
        "USE GRAPH g\nDELETE FROM city",
    ]
    assert rest == []


def test_a_refused_delete_is_tried_over_rest() -> None:
    conn, _, rest = _connection(refused="Person")

    conn.clear_data(_schema())

    assert rest == ["Person"]


def test_a_type_that_cannot_be_deleted_is_an_error() -> None:
    conn, _, _ = _connection(
        refused="Person", rest_reply={"error": True, "message": "no such type"}
    )

    with pytest.raises(RuntimeError, match="Person: no such type"):
        conn.clear_data(_schema())
