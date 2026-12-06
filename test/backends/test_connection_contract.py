"""What every backend implements, and what a declared capability promises.

An abstract method of ``Connection`` is one every backend implements, so none
may implement one by raising. A capability flag a backend declares names
methods it must then override; the base versions raise.
"""

from __future__ import annotations

import ast
import importlib
import inspect
import re
import textwrap
from pathlib import Path

import pytest

from graflo.db.conn import Connection

BACKENDS = {
    "arango": "graflo.db.arango.conn:ArangoConnection",
    "falkordb": "graflo.db.falkordb.conn:FalkordbConnection",
    "grafeo": "graflo.db.grafeo.conn:GrafeoConnection",
    "graph_tables": "graflo.db.graph_tables.connection:GraphTablesConnection",
    "memgraph": "graflo.db.memgraph.conn:MemgraphConnection",
    "nebula": "graflo.db.nebula.conn:NebulaConnection",
    "neo4j": "graflo.db.neo4j.conn:Neo4jConnection",
    "postgres": "graflo.db.postgres.conn:PostgresConnection",
    "tigergraph": "graflo.db.tigergraph.conn:TigerGraphConnection",
}

#: Each capability flag and the methods a backend declaring it must override.
CAPABILITY_METHODS = {
    "supports_bulk_load": (
        "bulk_begin",
        "bulk_write_vertices",
        "bulk_prepare_edges",
        "bulk_write_edges",
        "bulk_finish",
    ),
    "supports_sync": ("sync_begin", "sync_ensure_vertices", "sync_write_owners"),
    "supports_instance_delete": ("delete_vertices", "delete_edges"),
    "supports_edge_target_read": ("fetch_edge_targets",),
    "supports_scoped_delete": ("delete_scoped_vertices", "delete_scoped_edges"),
    "supports_schema_introspection": ("introspect_graph_schema",),
    "supports_graph_export": ("fetch_all_docs", "fetch_all_edges"),
}

GUIDE = Path(__file__).resolve().parents[2] / "docs/guides/adding_a_backend.md"


def _backend(name: str) -> type[Connection]:
    module, cls = BACKENDS[name].split(":")
    return getattr(importlib.import_module(module), cls)


def _only_raises_not_implemented(method: object) -> bool:
    source = textwrap.dedent(inspect.getsource(method))  # ty: ignore[invalid-argument-type]
    function = ast.parse(source).body[0]
    assert isinstance(function, ast.FunctionDef)
    body = [
        statement
        for statement in function.body
        if not (
            isinstance(statement, ast.Expr)
            and isinstance(statement.value, ast.Constant)
        )
    ]
    return (
        len(body) == 1
        and isinstance(body[0], ast.Raise)
        and "NotImplementedError" in ast.unparse(body[0])
    )


@pytest.mark.parametrize("name", sorted(BACKENDS))
def test_no_backend_implements_an_abstract_method_by_raising(name: str) -> None:
    backend = _backend(name)
    raising = sorted(
        method
        for method in Connection.__abstractmethods__
        if _only_raises_not_implemented(getattr(backend, method))
    )
    assert raising == []


@pytest.mark.parametrize("name", sorted(BACKENDS))
def test_a_declared_capability_has_its_methods(name: str) -> None:
    backend = _backend(name)
    missing = sorted(
        (flag, method)
        for flag, methods in CAPABILITY_METHODS.items()
        if getattr(backend, flag)
        for method in methods
        if getattr(backend, method) is getattr(Connection, method)
    )
    assert missing == []


def test_the_backend_guide_lists_the_abstract_methods() -> None:
    text = GUIDE.read_text()
    count = re.search(r"declares (\d+) abstract methods", text)
    assert count is not None
    table = text[count.end() : text.index("\n\n", text.index("| Group |"))]
    listed = set(re.findall(r"`(\w+)`", table))
    assert listed == set(Connection.__abstractmethods__)
    assert int(count.group(1)) == len(Connection.__abstractmethods__)
