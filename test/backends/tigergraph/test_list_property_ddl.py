"""TigerGraph DDL: typed LIST attributes."""

from __future__ import annotations

from graflo.architecture.schema.database_features import DatabaseProfile
from graflo.architecture.schema.db_aware import VertexConfigDBAware
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    Vertex,
    VertexConfig,
)
from graflo.db.property_type_support import tigergraph_type_for_property
from graflo.db.tigergraph.conn import TigerGraphConnection
from graflo.onto import DBType


def _bare_tg_conn() -> TigerGraphConnection:
    return TigerGraphConnection.__new__(TigerGraphConnection)


def test_tigergraph_type_for_list_field() -> None:
    field = Property(name="tags", type=PropertyType.LIST, item_type=PropertyType.STRING)
    assert tigergraph_type_for_property(field) == "LIST<STRING>"


def test_vertex_add_statement_emits_list_string() -> None:
    conn = _bare_tg_conn()
    vertex = Vertex(
        name="Article",
        properties=[
            Property(name="id", type=PropertyType.STRING),
            Property(
                name="tags", type=PropertyType.LIST, item_type=PropertyType.STRING
            ),
        ],
        identity=["id"],
    )
    profile = DatabaseProfile(db_flavor=DBType.TIGERGRAPH)
    vc = VertexConfigDBAware(VertexConfig(vertices=[vertex]), profile)
    stmt = conn._get_vertex_add_statement(vertex, vc, db_profile=profile)
    assert "tags LIST<STRING>" in stmt.replace("\n", " ")
