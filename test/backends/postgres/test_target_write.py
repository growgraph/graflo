"""Tests for PostgreSQL graph target helpers."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Self

from psycopg2 import sql

from graflo.architecture.schema.document import Schema
from graflo.db.postgres.target_write import (
    PostgresTargetWriteMixin,
    edge_table_comment,
    edge_table_name,
    resolve_edge_table,
    split_edge_table_name,
    vertex_table_name,
)


def test_vertex_table_name() -> None:
    assert vertex_table_name("person") == "person"


def test_edge_table_name_with_relation() -> None:
    assert edge_table_name("person", "department", "works_in") == (
        "person_department_works_in_edges"
    )


def test_edge_table_name_without_relation() -> None:
    assert edge_table_name("person", "department", None) == (
        "person_department_relates_edges"
    )


LONG_SOURCE = "regulatory_reporting_obligation"
LONG_TARGET = "consolidated_legal_entity"


def test_a_long_edge_table_name_fits_postgres_and_keeps_its_suffix() -> None:
    table = edge_table_name(LONG_SOURCE, LONG_TARGET, "is_filed_on_behalf_of")

    assert len(table.encode("utf-8")) <= 63
    assert table.endswith("_edges")
    assert table == edge_table_name(LONG_SOURCE, LONG_TARGET, "is_filed_on_behalf_of")


def test_long_triples_sharing_a_prefix_get_distinct_tables() -> None:
    first = edge_table_name(LONG_SOURCE, LONG_TARGET, "is_filed_on_behalf_of_a")
    second = edge_table_name(LONG_SOURCE, LONG_TARGET, "is_filed_on_behalf_of_b")

    assert first != second


def test_a_table_comment_resolves_a_shortened_edge_table() -> None:
    table = edge_table_name(LONG_SOURCE, LONG_TARGET, "is_filed_on_behalf_of")
    comment = edge_table_comment(LONG_SOURCE, LONG_TARGET, "is_filed_on_behalf_of")

    assert split_edge_table_name(table, [LONG_SOURCE, LONG_TARGET]) is None
    assert resolve_edge_table(table, comment, [LONG_SOURCE, LONG_TARGET]) == (
        LONG_SOURCE,
        LONG_TARGET,
        "is_filed_on_behalf_of",
    )


def test_a_relationless_comment_resolves_like_the_name() -> None:
    table = edge_table_name("person", "department", None)
    comment = edge_table_comment("person", "department", None)
    vertices = ["person", "department"]

    assert resolve_edge_table(table, comment, vertices) == split_edge_table_name(
        table, vertices
    )


def test_without_a_comment_an_edge_table_resolves_by_name() -> None:
    table = edge_table_name("person", "department", "works_in")

    assert resolve_edge_table(table, "", ["person", "department"]) == (
        "person",
        "department",
        "works_in",
    )


def test_split_edge_table_name_round_trips() -> None:
    vertices = ["person", "department"]
    table = edge_table_name("person", "department", "works_in")
    assert split_edge_table_name(table, vertices) == (
        "person",
        "department",
        "works_in",
    )


def test_split_edge_table_name_handles_underscored_components() -> None:
    vertices = ["legal_entity", "cost_center"]
    table = edge_table_name("legal_entity", "cost_center", "charged_to")
    assert split_edge_table_name(table, vertices) == (
        "legal_entity",
        "cost_center",
        "charged_to",
    )


def test_split_edge_table_name_prefers_the_longest_vertex_match() -> None:
    """`person` is a prefix of `person_group`; the longer name must win."""
    vertices = ["person", "person_group"]
    table = edge_table_name("person_group", "person", "contains")
    assert split_edge_table_name(table, vertices) == (
        "person_group",
        "person",
        "contains",
    )


def test_split_edge_table_name_rejects_vertex_tables() -> None:
    assert split_edge_table_name("person", ["person"]) is None


def test_split_edge_table_name_returns_none_for_unknown_endpoints() -> None:
    """Unparseable is not a licence to guess -- callers must leave it alone."""
    assert split_edge_table_name("a_b_c_edges", ["person"]) is None


class _FakeCursor:
    def __init__(self, sink: list[Any]) -> None:
        self._sink = sink

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, query: Any, params: Any = None) -> None:
        self._sink.append(query)


class _FakeConn:
    def __init__(self) -> None:
        self.executed: list[Any] = []
        self.commits = 0

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self.executed)

    def commit(self) -> None:
        self.commits += 1

    def close(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def get_transaction_status(self) -> int:
        return 0  # idle


class _Target(PostgresTargetWriteMixin):
    """Minimal harness exposing only what `delete_graph_structure` touches."""

    def __init__(
        self, present: list[str], comments: dict[str, str] | None = None
    ) -> None:
        self._fake = _FakeConn()
        self.conn = self._fake
        self.config = SimpleNamespace(schema_name="gf_test")
        self._present = present
        self._comments = comments or {}

    def get_tables(self, schema_name: str | None = None) -> list[dict[str, Any]]:
        return [
            {"table_name": t, "description": self._comments.get(t, "")}
            for t in self._present
        ]

    def dropped(self) -> set[str]:
        names: set[str] = set()
        for query in self._fake.executed:
            idents = [p for p in query.seq if isinstance(p, sql.Identifier)]
            names.add(idents[-1].strings[0])
        return names


def test_delete_graph_structure_drops_incident_edge_tables() -> None:
    """Regression: edge tables outlived every vertex drop and accumulated.

    PostgreSQL keeps edges in freestanding tables with no foreign key back to
    the vertex table, so nothing cascaded. Every other backend detaches them.
    """
    target = _Target(
        [
            "node",
            "other",
            "node_node_links_edges",
            "node_other_owns_edges",
            "other_other_peers_edges",
        ]
    )
    target.delete_graph_structure(vertex_types=("node",), delete_all=False)
    assert target.dropped() == {
        "node",
        "node_node_links_edges",
        "node_other_owns_edges",
    }


def test_delete_graph_structure_leaves_unrelated_edge_tables() -> None:
    target = _Target(["node", "other", "other_other_peers_edges"])
    target.delete_graph_structure(vertex_types=("node",), delete_all=False)
    assert target.dropped() == {"node"}


def test_delete_graph_structure_delete_all_drops_everything() -> None:
    present = ["node", "other", "node_other_owns_edges"]
    target = _Target(present)
    target.delete_graph_structure(delete_all=True)
    assert target.dropped() == set(present)


def test_dropping_a_vertex_drops_its_shortened_edge_tables() -> None:
    table = edge_table_name(LONG_SOURCE, LONG_TARGET, "is_filed_on_behalf_of")
    comment = edge_table_comment(LONG_SOURCE, LONG_TARGET, "is_filed_on_behalf_of")
    target = _Target([LONG_SOURCE, LONG_TARGET, table], comments={table: comment})

    target.delete_graph_structure(vertex_types=(LONG_SOURCE,), delete_all=False)

    assert target.dropped() == {LONG_SOURCE, table}


def test_each_dropped_table_is_committed_on_its_own() -> None:
    present = ["node", "other", "node_other_owns_edges"]
    target = _Target(present)

    target.delete_graph_structure(delete_all=True)

    assert target._fake.commits == len(present)


def test_a_list_of_ints_is_stored_as_64_bit_integers() -> None:
    from graflo.architecture.schema.vertex import Property
    from graflo.db.postgres.target_write import _pg_column_type_for_property

    zones = Property(name="access_zones", type="LIST", item_type="INT", reserved=True)
    assert _pg_column_type_for_property(zones) == "BIGINT[]"


def test_rows_whose_keys_one_text_column_holds_alike_fuse() -> None:
    from graflo.db.postgres.target_write import _fuse_on_key

    rows = [
        {"k": True, "a": 1},
        {"k": "true", "b": 2},
        {"k": 1, "c": 3},
        {"k": "1", "d": 4},
    ]
    assert _fuse_on_key(rows, ["k"], "t") == [
        {"k": "true", "a": 1, "b": 2},
        {"k": "1", "c": 3, "d": 4},
    ]


def test_extending_a_schema_adds_every_column_a_table_lacks() -> None:
    """``CREATE TABLE IF NOT EXISTS`` leaves an existing table without a new column."""
    from graflo.db.postgres.target_write import (
        add_columns_ddl,
        edge_table_properties,
        vertex_table_columns,
    )

    schema = Schema.model_validate(
        {
            "metadata": {"name": "grown", "version": "1.0.0"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "person",
                            "properties": [
                                "pid",
                                {"name": "ages", "type": "LIST", "item_type": "INT"},
                            ],
                            "identity": ["pid"],
                        }
                    ]
                },
                "edge_config": {
                    "edges": [
                        {
                            "source": "person",
                            "target": "person",
                            "relation": "knows",
                            "properties": ["since"],
                        }
                    ]
                },
            },
        }
    )
    schema.finish_init()
    (person,) = schema.core_schema.vertex_config.vertices
    (knows,) = schema.core_schema.edge_config.values()

    assert add_columns_ddl(
        "s", "person", list(vertex_table_columns(person).items())
    ) == (
        'ALTER TABLE "s"."person" ADD COLUMN IF NOT EXISTS "pid" TEXT, '
        'ADD COLUMN IF NOT EXISTS "ages" BIGINT[]'
    )
    assert add_columns_ddl("s", "e", edge_table_properties(knows)) == (
        'ALTER TABLE "s"."e" ADD COLUMN IF NOT EXISTS "since" TEXT'
    )

    calls: list[str] = []

    class _Extended(_Target):
        def define_schema(self, schema: Schema) -> None:
            calls.append("tables")

        def define_indexes(self, schema: Schema) -> None:
            calls.append("indexes")

    target = _Extended([])
    target.__dict__["_edge_table_column_cache"] = {"person_person_knows_edges": {}}
    target.extend_schema(schema)
    assert calls == ["tables", "indexes"]
    altered = [q.split(" ADD COLUMN")[0] for q in target._fake.executed]
    assert altered == [
        'ALTER TABLE "gf_test"."person"',
        'ALTER TABLE "gf_test"."person_person_knows_edges"',
    ]
    assert "_edge_table_column_cache" not in target.__dict__
