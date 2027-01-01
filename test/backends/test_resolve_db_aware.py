"""Resolving a schema for a database never changes the schema.

The indexes a flavor compiles from edge ``identities`` live on the resolved
view only, and the DDL paths read them from there.
"""

from __future__ import annotations

from typing import Any, cast

import pytest

from graflo.architecture.schema import Schema
from graflo.db.falkordb.conn import FalkordbConnection
from graflo.db.nebula.conn import edge_index_specs
from graflo.db.neo4j.conn import Neo4jConnection
from graflo.hq.tables.bundles.neo4j import index_rules
from graflo.onto import DBType

EDGE_ID = ("Person", "City", "lives_in")


def _schema(flavor: DBType) -> Schema:
    schema = Schema.model_validate(
        {
            "metadata": {"name": "people"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {"name": "Person", "properties": ["pid"], "identity": ["pid"]},
                        {"name": "City", "properties": ["cid"], "identity": ["cid"]},
                    ]
                },
                "edge_config": {
                    "edges": [
                        {
                            "source": "Person",
                            "target": "City",
                            "relation": "lives_in",
                            "properties": ["role"],
                            "identities": [["source", "target", "role"]],
                        }
                    ]
                },
            },
            "db_profile": {"db_flavor": flavor.value},
        }
    )
    schema.finish_init()
    return schema


@pytest.mark.parametrize(
    "flavor",
    [
        DBType.ARANGO,
        DBType.NEO4J,
        DBType.FALKORDB,
        DBType.MEMGRAPH,
        DBType.NEBULA,
        DBType.POSTGRES,
        DBType.GRAFEO,
        DBType.HYDRADB,
        DBType.GRAPH_TABLES,
    ],
)
def test_resolving_for_the_schemas_own_flavor_leaves_it_unchanged(
    flavor: DBType,
) -> None:
    schema = _schema(flavor)
    before = schema.to_yaml_str()

    view = schema.resolve_db_aware()

    assert schema.to_yaml_str() == before
    assert schema.db_profile.edge_secondary_indexes(EDGE_ID) == []
    assert view.db_profile.edge_secondary_indexes(EDGE_ID) != []


def test_the_view_holds_the_index_its_flavor_compiles() -> None:
    schema = _schema(DBType.NEO4J)

    arango = schema.resolve_db_aware(DBType.ARANGO).db_profile
    neo4j = schema.resolve_db_aware(DBType.NEO4J).db_profile

    [on_arango] = arango.edge_secondary_indexes(EDGE_ID)
    [on_neo4j] = neo4j.edge_secondary_indexes(EDGE_ID)
    assert (on_arango.properties, on_arango.unique) == (["_from", "_to", "role"], True)
    assert (on_neo4j.properties, on_neo4j.unique) == (["role"], False)


class _Recorder:
    """Stands in for a connection: records the indexes it is asked to add."""

    def __init__(self) -> None:
        self.added: list[tuple[str, list[str]]] = []

    def _add_index(self, label: str, index: Any, **_: Any) -> None:
        self.added.append((label, list(index.properties)))


@pytest.mark.parametrize(
    ("connection", "flavor"),
    [(Neo4jConnection, DBType.NEO4J), (FalkordbConnection, DBType.FALKORDB)],
)
def test_edge_index_ddl_builds_the_identity_index_of_an_unresolved_schema(
    connection: Any, flavor: DBType
) -> None:
    schema = _schema(flavor)
    recorder = _Recorder()

    connection.define_edge_indexes(
        cast(Any, recorder), list(schema.core_schema.edge_config.values()), schema
    )

    assert recorder.added == [("lives_in", ["role"])]


def test_nebula_edge_index_specs_include_the_identity_index() -> None:
    schema = _schema(DBType.NEBULA)

    specs = edge_index_specs(list(schema.core_schema.edge_config.values()), schema)

    assert [name for _, name, _ in specs] == ["idx_lives_in_role"]


def test_the_neo4j_bundle_creates_the_edge_identity_index() -> None:
    schema = _schema(DBType.NEO4J)

    edge_rules = [
        (label, index.properties)
        for label, index, on_nodes, _ in index_rules(schema)
        if not on_nodes
    ]

    assert edge_rules == [("lives_in", ["role"])]
