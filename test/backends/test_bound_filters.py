"""A filter value reaches each backend as a bound parameter or an escaped literal."""

from __future__ import annotations

from typing import Any, cast

import pytest

from graflo.architecture.graph_types import EdgeDirection
from graflo.db.arango.conn import ArangoConnection
from graflo.db.falkordb.conn import FalkordbConnection
from graflo.db.memgraph.conn import MemgraphConnection
from graflo.db.nebula.conn import NebulaConnection
from graflo.db.neo4j.conn import Neo4jConnection
from graflo.db.postgres.conn import PostgresConnection
from graflo.onto import AggregationType, ExpressionFlavor

HOSTILE = 'x" OR 1 == 1 OR "'
FILTER = ["==", HOSTILE, "name"]


class _Recorder:
    """Records ``(query, parameters)`` for each statement a connection sends."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    def assert_bound(self) -> None:
        assert self.sent
        for query, params in self.sent:
            assert HOSTILE not in query
        assert any(HOSTILE in params.values() for _, params in self.sent)


# -- ArangoDB -------------------------------------------------------------------


class _Arango(_Recorder):
    def __init__(self) -> None:
        super().__init__()
        outer = self

        class _Aql:
            def execute(self, query: str, bind_vars: dict | None = None) -> Any:
                outer.sent.append((query, dict(bind_vars or {})))
                return iter([])

        self.conn = type("C", (), {"aql": _Aql()})()

    def execute(self, query: str, bind_vars: dict | None = None) -> Any:
        return ArangoConnection.execute(cast(Any, self), query, bind_vars=bind_vars)


def test_arango_binds_filter_values() -> None:
    fake = _Arango()
    conn = cast(Any, fake)

    ArangoConnection.fetch_docs(conn, "people", filters=FILTER)
    ArangoConnection._aggregate(conn, "people", AggregationType.COUNT, filters=FILTER)
    ArangoConnection.fetch_edges(conn, "people", "1", edge_type="knows", filters=FILTER)
    ArangoConnection.fetch_present_documents(
        conn, [{"name": HOSTILE}], "people", ["name"]
    )

    fake.assert_bound()
    edge_query, edge_vars = fake.sent[2]
    assert "FILTER FILTER" not in edge_query
    assert edge_vars["anchor"] == "people/1"
    _, present_vars = fake.sent[3]
    assert present_vars["docs"] == [{"name": HOSTILE, "__i": 0}]


# -- Cypher ---------------------------------------------------------------------


class _Neo4j(_Recorder):
    def expression_flavor(self) -> ExpressionFlavor:
        return ExpressionFlavor.CYPHER

    def execute(self, query: str, **params: Any) -> Any:
        self.sent.append((query, params))
        return type("R", (), {"data": lambda _self: [], "result_set": []})()


def test_neo4j_binds_filter_values() -> None:
    fake = _Neo4j()
    conn = cast(Any, fake)

    Neo4jConnection.fetch_docs(conn, "Person", filters=FILTER)
    Neo4jConnection.fetch_edges(conn, "Person", "1", edge_type="KNOWS", filters=FILTER)

    fake.assert_bound()
    assert fake.sent[1][1]["from_id"] == "1"


def test_falkordb_binds_filter_values() -> None:
    fake = _Neo4j()
    conn = cast(Any, fake)

    FalkordbConnection.fetch_docs(conn, "Person", filters=FILTER)
    FalkordbConnection.fetch_edges(
        conn, "Person", "1", edge_type="KNOWS", filters=FILTER
    )
    FalkordbConnection._aggregate(conn, "Person", AggregationType.COUNT, filters=FILTER)

    fake.assert_bound()


class _Memgraph(_Recorder):
    def __init__(self) -> None:
        super().__init__()
        outer = self

        class _Cursor:
            description: list = []

            def execute(self, query: str, params: dict | None = None) -> None:
                outer.sent.append((query, dict(params or {})))

            def fetchall(self) -> list:
                return [(0,)]

            def close(self) -> None:
                return None

        self.conn = type("C", (), {"cursor": lambda _self: _Cursor()})()

    def expression_flavor(self) -> ExpressionFlavor:
        return ExpressionFlavor.CYPHER


def test_memgraph_binds_filter_values() -> None:
    fake = _Memgraph()
    conn = cast(Any, fake)

    MemgraphConnection.fetch_docs(conn, "Person", filters=FILTER)
    MemgraphConnection.fetch_edges(
        conn, "Person", "1", edge_type="KNOWS", filters=FILTER
    )
    MemgraphConnection._aggregate(conn, "Person", AggregationType.COUNT, filters=FILTER)

    fake.assert_bound()


_CYPHER_EDGE_READERS = [
    pytest.param(Neo4jConnection, _Neo4j, id="neo4j"),
    pytest.param(FalkordbConnection, _Neo4j, id="falkordb"),
    pytest.param(MemgraphConnection, _Memgraph, id="memgraph"),
]


@pytest.mark.parametrize(("connection", "recorder"), _CYPHER_EDGE_READERS)
def test_cypher_fetch_edges_matches_each_end_on_its_key(connection, recorder) -> None:
    fake = recorder()

    connection.fetch_edges(
        cast(Any, fake),
        "Software",
        "d1",
        edge_type="RUNS_ON",
        to_type="Host",
        to_id="h1",
        from_key="uid",
        to_key="host_key",
    )

    ((query, params),) = fake.sent
    assert "{uid: $from_id}" in query
    assert ".host_key = $to_id" in query
    assert ".id" not in query and "{id:" not in query
    assert (params["from_id"], params["to_id"]) == ("d1", "h1")


@pytest.mark.parametrize(("connection", "recorder"), _CYPHER_EDGE_READERS)
def test_cypher_fetch_edges_matches_on_id_by_default(connection, recorder) -> None:
    fake = recorder()

    connection.fetch_edges(cast(Any, fake), "Person", "p1", to_id="p2")

    ((query, _params),) = fake.sent
    assert "{id: $from_id}" in query
    assert ".id = $to_id" in query


# -- PostgreSQL -----------------------------------------------------------------


class _Pg(_Recorder):
    def __init__(self) -> None:
        super().__init__()
        self.config = type("C", (), {"schema_name": "g"})()

    def read(self, query: str, params: Any = None) -> list:
        self.sent.append((query, dict(params or {})))
        return []

    def get_table_columns(self, table: str, schema_name: str | None = None) -> list:
        return [{"name": c} for c in ("id", "source_id", "target_id", "name")]


def test_postgres_binds_filter_values() -> None:
    fake = _Pg()
    conn = cast(Any, fake)

    PostgresConnection.fetch_docs(conn, "person", filters=FILTER)
    PostgresConnection._aggregate(conn, "person", AggregationType.COUNT, filters=FILTER)
    PostgresConnection.fetch_edges(
        conn,
        "person",
        "1",
        edge_type="person_person_knows_edges",
        filters=FILTER,
        direction=EdgeDirection.ANY,
    )

    fake.assert_bound()
    query, params = fake.sent[2]
    assert query.count("%(f0)s") == 2
    assert params == {"from_id": "1", "f0": HOSTILE}


def test_postgres_edge_filter_on_a_column_the_table_lacks_reads_as_null() -> None:
    """The edge table has no ``installation``: the condition is unknown, not an error."""
    fake = _Pg()

    PostgresConnection.fetch_edges(
        cast(Any, fake),
        "person",
        "1",
        edge_type="person_person_rated_edges",
        filters=["==", "i1", "installation"],
    )

    query, params = fake.sent[0]
    assert query.endswith('WHERE "source_id" = %(from_id)s AND (NULL)')
    assert params == {"from_id": "1"}


# -- NebulaGraph: no parameters, so an escaped literal ---------------------------


class _Nebula:
    def __init__(self, is_v3: bool = True) -> None:
        self.sent: list[tuple[str, dict[str, Any] | None]] = []
        self.config = type("C", (), {"is_v3": is_v3})()

    def _execute(self, statement: str, params: Any = None) -> Any:
        self.sent.append((statement, params.values if params else None))
        return type("R", (), {"rows_as_dicts": lambda _self: []})()

    def _filter_params(self) -> Any:
        return NebulaConnection._filter_params(cast(Any, self))

    def _expression_flavor(self) -> ExpressionFlavor:
        return NebulaConnection._expression_flavor(cast(Any, self))

    def _render_filter(self, filters: Any, doc_name: str, params: Any = None) -> str:
        return NebulaConnection._render_filter(
            cast(Any, self), filters, doc_name, params
        )

    @property
    def statements(self) -> list[str]:
        return [statement for statement, _ in self.sent]


@pytest.mark.parametrize(
    ("read", "kwargs"),
    [
        ("fetch_docs", {"class_name": "Person"}),
        ("fetch_edges", {"from_type": "Person", "from_id": "p1", "edge_type": "knows"}),
        (
            "_aggregate",
            {"class_name": "Person", "aggregation_function": AggregationType.COUNT},
        ),
    ],
)
def test_nebula_3_binds_the_value(read, kwargs) -> None:
    fake = _Nebula()

    getattr(NebulaConnection, read)(cast(Any, fake), **kwargs, filters=FILTER)

    [(statement, params)] = fake.sent
    assert HOSTILE not in statement and "$f0" in statement
    assert params == {"f0": HOSTILE}


def test_nebula_5_writes_an_escaped_literal() -> None:
    fake = _Nebula(is_v3=False)

    NebulaConnection.fetch_docs(cast(Any, fake), "Person", filters=FILTER)

    [(statement, params)] = fake.sent
    assert '"x\\" OR 1 == 1 OR \\""' in statement and params is None


@pytest.mark.parametrize("value", [float("inf"), object()])
def test_nebula_refuses_a_value_with_no_literal_it_cannot_bind(value) -> None:
    with pytest.raises(ValueError, match="literal"):
        NebulaConnection.fetch_docs(
            cast(Any, _Nebula()), "Person", filters=["==", value, "name"]
        )


def test_nebula_escapes_the_vid_it_looks_up() -> None:
    fake = _Nebula()

    NebulaConnection.fetch_present_documents(
        cast(Any, fake), [{"name": HOSTILE}], "Person", ["name"]
    )

    [statement] = fake.statements
    assert '"Person::x\\" OR 1 == 1 OR \\""' in statement


class _PgCatalogue:
    """Counts catalogue reads; ``delete_database`` runs against a no-op driver."""

    def __init__(self) -> None:
        self.asked = 0
        cursor = type(
            "Cur",
            (),
            {
                "__enter__": lambda s: s,
                "__exit__": lambda s, *a: None,
                "execute": lambda s, q: None,
            },
        )
        self.conn = type(
            "Db", (), {"cursor": lambda s: cursor(), "commit": lambda s: None}
        )()

    def get_table_columns(self, table: str, schema_name: str | None = None) -> list:
        self.asked += 1
        return [{"name": c} for c in ("id", "source_id", "target_id")]


def test_postgres_forgets_edge_columns_when_a_namespace_is_dropped() -> None:
    from graflo.db.postgres.target_write import _edge_table_columns

    fake = _PgCatalogue()
    _edge_table_columns(fake, "g", "t")
    _edge_table_columns(fake, "g", "t")
    PostgresConnection.delete_database(cast(Any, fake), "g")
    _edge_table_columns(fake, "g", "t")

    assert fake.asked == 2
