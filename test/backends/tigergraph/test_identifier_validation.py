"""TigerGraph identifier validation: reserved words and attribute names."""

from __future__ import annotations

import json
from importlib.resources import files
from types import SimpleNamespace
from typing import Any, cast

import pytest

from graflo.architecture.schema.database_features import DatabaseProfile
from graflo.architecture.schema.db_aware import EdgeConfigDBAware, VertexConfigDBAware
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    Vertex,
    VertexConfig,
)
from graflo.db.tigergraph.conn import (
    TigerGraphConnection,
    _load_tigergraph_identifier_rules,
    _validate_tigergraph_schema_name,
)
from graflo.onto import DBType


def test_name_rules_cached() -> None:
    _load_tigergraph_identifier_rules.cache_clear()
    _load_tigergraph_identifier_rules()
    info = _load_tigergraph_identifier_rules.cache_info()
    assert info.currsize == 1
    _load_tigergraph_identifier_rules()
    assert _load_tigergraph_identifier_rules.cache_info().hits >= 1


def test_reserved_word_rejected_for_vertex_property_label() -> None:
    with pytest.raises(ValueError, match="reserved"):
        _validate_tigergraph_schema_name("INT", "vertex property")


@pytest.mark.parametrize(
    "name",
    [
        "FILE",
        "file",
        "EDGE",
        "GROUP",
        "NAMESPACE",
        "PACKAGE",
        "NOW",
        "HEADER",
        "ROW",
        "NULLABLE",
        "DATETIME_DIFF",
        "INT32",
    ],
)
def test_ddl_reserved_words_rejected_case_insensitively(name: str) -> None:
    """Words TigerGraph documents as DDL-reserved cannot name an attribute."""
    with pytest.raises(ValueError, match="reserved"):
        _validate_tigergraph_schema_name(name, "vertex property")


def test_reserved_word_lists_are_uppercase_and_duplicate_free() -> None:
    """Guard the hand-maintained word list against merge slips."""
    raw = json.loads(
        (files("graflo.db.tigergraph") / "reserved_words.json").read_text()
    )
    declared = raw["reserved_words"]
    assert set(declared) == {"gsql_keywords", "cpp_keywords"}
    for key, words in declared.items():
        assert words == [w.upper() for w in words], f"{key} has non-uppercase entries"
        duplicates = sorted({w for w in words if words.count(w) > 1})
        assert not duplicates, f"{key} repeats {duplicates}"


def test_validate_vertex_properties_helper() -> None:
    conn = TigerGraphConnection.__new__(TigerGraphConnection)
    vertex = Vertex(
        name="v",
        properties=[
            Property(name="id", type=PropertyType.STRING),
            Property(name="FROM", type=PropertyType.STRING),
        ],
        identity=["id"],
    )
    with pytest.raises(ValueError, match="reserved"):
        conn._validate_tigergraph_vertex_properties(vertex)


def test_validate_edge_property_names_helper() -> None:
    conn = TigerGraphConnection.__new__(TigerGraphConnection)
    vertex = Vertex(
        name="a",
        properties=[Property(name="id", type=PropertyType.STRING)],
        identity=["id"],
    )
    vc = VertexConfig(vertices=[vertex])
    profile = DatabaseProfile(db_flavor=DBType.TIGERGRAPH)
    vc_db = VertexConfigDBAware(vc, profile)
    edge = Edge(
        source="a",
        target="a",
        relation="knows",
        properties=[Property(name="FLOAT", type=PropertyType.STRING)],
    )
    ec = EdgeConfig(edges=[edge])
    edge.finish_init(vertex_config=vc)
    ec_db = EdgeConfigDBAware(ec, vc_db, profile)
    with pytest.raises(ValueError, match="reserved"):
        conn._validate_tigergraph_edge_property_names(edge, ec_db)


def test_configured_graph_name_prefers_database_then_schema_name() -> None:
    conn = TigerGraphConnection.__new__(TigerGraphConnection)
    cast(Any, conn).config = SimpleNamespace(
        database="db_graph", schema_name="schema_graph"
    )
    assert conn._configured_graph_name() == "db_graph"

    cast(Any, conn).config = SimpleNamespace(database=None, schema_name="schema_graph")
    assert conn._configured_graph_name() == "schema_graph"


def test_require_configured_graph_name_raises_when_unset() -> None:
    conn = TigerGraphConnection.__new__(TigerGraphConnection)
    cast(Any, conn).config = SimpleNamespace(database=None, schema_name=None)
    with pytest.raises(ValueError, match="config.database or config.schema_name"):
        conn._require_configured_graph_name()
