"""A vertex with a composite identity is addressed, and read back, on every field."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import pytest

from graflo.architecture.graph_types import EdgeDirection
from graflo.db.nebula.conn import NebulaConnection
from graflo.db.postgres.conn import PostgresConnection
from graflo.db.postgres.target_write import composite_address
from graflo.db.tigergraph.conn import TigerGraphConnection
from graflo.db.tigergraph.data_ops import TigerGraphDataOps
from graflo.db.traversal import normalize_edge_row
from graflo.onto import DBType

IDENTITY = ["region", "code"]
DOC = {"region": "eu", "code": 7, "name": "Lyon"}


# -- NebulaGraph: the VID is the tag and every identity value ------------------


class _NebulaResult:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def rows_as_dicts(self) -> list[dict[str, Any]]:
        return self._rows


def _nebula(statements: list[str]) -> Any:
    conn = cast(Any, object.__new__(NebulaConnection))

    def execute(statement: str) -> _NebulaResult:
        statements.append(statement)
        return _NebulaResult([{"props": dict(DOC)}])

    conn._execute = execute
    return conn


def test_nebula_reads_far_ends_by_their_whole_vid() -> None:
    statements: list[str] = []
    conn = _nebula(statements)
    address = conn.vertex_address(DOC, IDENTITY)

    docs = conn.fetch_vertices_at("site", IDENTITY, [address, address])

    assert address == "eu::7"
    assert docs == [DOC]
    assert statements == [
        'FETCH PROP ON `site` "site::eu::7" YIELD properties(vertex) AS props'
    ]


# -- TigerGraph: the primary id joins the identity values with "_" -------------


def test_tigergraph_addresses_a_composite_identity_by_its_primary_id() -> None:
    conn = cast(Any, object.__new__(TigerGraphConnection))

    assert conn.vertex_address(DOC, IDENTITY) == "eu_7"
    assert conn.vertex_address({"region": "eu"}, IDENTITY) is None
    assert conn.vertex_address(DOC, ["code"]) == "7"


def test_tigergraph_reads_far_ends_by_primary_id() -> None:
    paths: list[str] = []

    def call(endpoint: str, **_: Any) -> dict[str, Any]:
        paths.append(endpoint)
        return {"error": False, "results": [{"v_id": "eu_7", "attributes": DOC}]}

    data = cast(Any, object.__new__(TigerGraphDataOps))
    data._conn = SimpleNamespace(
        _require_configured_graph_name=lambda: "g", _call_restpp_api=call
    )
    conn = cast(Any, object.__new__(TigerGraphConnection))
    conn._data_impl = data

    docs = conn.fetch_vertices_at("site", IDENTITY, ["eu_7", "eu_7", "us/1"])

    assert docs == [DOC, DOC]
    assert paths == ["/graph/g/vertices/site/eu_7", "/graph/g/vertices/site/us%2F1"]


def test_tigergraph_reports_a_failed_read() -> None:
    data = cast(Any, object.__new__(TigerGraphDataOps))
    data._conn = SimpleNamespace(
        _require_configured_graph_name=lambda: "g",
        _call_restpp_api=lambda endpoint, **_: {"error": True, "message": "no"},
    )

    with pytest.raises(RuntimeError, match="no"):
        data.fetch_vertices_at("site", ["eu_7"])


# -- PostgreSQL: a composite endpoint is a JSON object of its key texts --------


def _postgres(columns: list[str], rows: list[dict[str, Any]], reads: list[Any]) -> Any:
    conn = cast(Any, object.__new__(PostgresConnection))
    conn.config = SimpleNamespace(schema_name=None)
    conn.get_table_columns = lambda table, schema_name: [{"name": c} for c in columns]

    def read(sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        reads.append((sql, params))
        return [dict(row) for row in rows]

    conn.read = read
    return conn


COMPOSITE_EDGE = [
    "id",
    "source__region",
    "source__code",
    "target__region",
    "target__code",
    "since",
]
EDGE_ROW = {
    "id": 1,
    "source__region": "eu",
    "source__code": 7,
    "target__region": "us",
    "target__code": 2,
    "since": 2020,
}


def test_postgres_addresses_a_composite_identity_as_its_key_texts() -> None:
    conn = cast(Any, object.__new__(PostgresConnection))

    assert conn.vertex_address(DOC, IDENTITY) == '{"code": "7", "region": "eu"}'
    assert conn.vertex_address(DOC, ["code"]) == "7"
    assert conn.vertex_address({"code": 7}, IDENTITY) is None


def test_postgres_matches_a_composite_endpoint_on_every_field() -> None:
    reads: list[Any] = []
    conn = _postgres(COMPOSITE_EDGE, [EDGE_ROW], reads)
    anchor = conn.vertex_address(DOC, IDENTITY)

    rows = conn.fetch_edges("site", anchor, edge_type="route")

    ((sql, params),) = reads
    assert '"source__region" = %(source_from_' in sql
    assert '"source__code" = %(source_from_' in sql
    assert sorted(params.values()) == ["7", "eu"]
    assert rows == [
        {
            "id": 1,
            "since": 2020,
            "source_id": anchor,
            "target_id": composite_address({"region": "us", "code": 2}),
        }
    ]


def test_postgres_any_direction_reads_both_endpoint_sides() -> None:
    reads: list[Any] = []
    conn = _postgres(COMPOSITE_EDGE, [], reads)

    conn.fetch_edges(
        "site",
        conn.vertex_address(DOC, IDENTITY),
        edge_type="route",
        direction=EdgeDirection.ANY,
    )

    ((sql, _),) = reads
    assert '"source__code"' in sql and '"target__code"' in sql
    assert " UNION " in sql


def test_postgres_refuses_an_address_of_another_identity() -> None:
    conn = _postgres(COMPOSITE_EDGE, [], [])

    with pytest.raises(ValueError, match="'name'"):
        conn.fetch_edges("site", composite_address({"name": "x"}), edge_type="route")
    with pytest.raises(ValueError, match="composite identity"):
        conn.fetch_edges("site", "7", edge_type="route")


def test_postgres_reads_far_ends_on_every_identity_field() -> None:
    reads: list[Any] = []
    conn = _postgres([], [DOC], reads)
    address = conn.vertex_address(DOC, IDENTITY)

    assert conn.fetch_vertices_at("site", IDENTITY, [address]) == [DOC]
    ((sql, params),) = reads
    assert '"region" =' in sql and '"code" =' in sql and " AND " in sql
    assert sorted(params.values()) == ["7", "eu"]


# -- Endpoint keys: only an ArangoDB handle is split on "/" --------------------


def test_an_address_holding_a_slash_is_read_whole() -> None:
    iri = "http://example.org/site/1"

    _, source, target = normalize_edge_row(
        {"source_id": iri, "target_id": composite_address({"a": "x/y"})},
        DBType.POSTGRES,
    )
    _, cypher_source, _ = normalize_edge_row(
        ({"id": iri}, {}, {"id": "2"}), DBType.NEO4J
    )
    _, handle, _ = normalize_edge_row(
        {"_from": "site/1", "_to": "site/2"}, DBType.ARANGO
    )

    assert (source, target) == (iri, '{"a": "x/y"}')
    assert cypher_source == iri
    assert handle == "1"
