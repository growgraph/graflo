"""A declared index is a lookup index unless it says ``unique: true``."""

from __future__ import annotations

from typing import Any, cast

import pytest

from graflo.architecture.graph_types.enums import IndexType
from graflo.architecture.graph_types.index_config import Index
from graflo.architecture.schema import CoreSchema, GraphMetadata, Schema
from graflo.architecture.schema.edge import EdgeConfig
from graflo.architecture.schema.vertex import Property, Vertex, VertexConfig
from graflo.db.neo4j.conn import Neo4jConnection
from graflo.onto import DBType


def _schema() -> Schema:
    return Schema(
        metadata=GraphMetadata(name="people"),
        core_schema=CoreSchema(
            vertex_config=VertexConfig(
                vertices=[
                    Vertex(
                        name="person",
                        properties=[Property(name="id"), Property(name="email")],
                        identity=["id"],
                    )
                ]
            ),
            edge_config=EdgeConfig(edges=[]),
        ),
    )


def test_a_declared_index_is_not_unique_by_default() -> None:
    assert Index(properties=["email"]).unique is False
    assert (
        Index.model_validate({"properties": ["email"]}).db_form(DBType.ARANGO)["unique"]
        is False
    )


def test_the_identity_index_stays_unique() -> None:
    vertex_config = _schema().resolve_db_aware(DBType.ARANGO).vertex_config

    assert vertex_config.index("person").unique is True


class _Recorder:
    def __init__(self) -> None:
        self.queries: list[str] = []

    def execute(self, query: str) -> None:
        self.queries.append(query)


def test_a_declared_relationship_index_is_a_plain_index_on_neo4j() -> None:
    fake = _Recorder()

    Neo4jConnection._add_index(
        cast(Any, fake), "KNOWS", Index(properties=["since"]), is_vertex_index=False
    )
    Neo4jConnection._add_index(
        cast(Any, fake),
        "KNOWS",
        Index(properties=["since"], unique=True),
        is_vertex_index=False,
    )

    plain, constraint = fake.queries
    assert plain.startswith("CREATE INDEX")
    assert constraint.startswith("CREATE CONSTRAINT")


# -- vertex uniqueness on Neo4j ----------------------------------------------------


def _client_error(code: str) -> Exception:
    from neo4j.exceptions import Neo4jError

    return Neo4jError._hydrate_neo4j(code=code, message="refused")


class _Refusing(_Recorder):
    """Refuses every constraint with *code*; indexes go through."""

    def __init__(self, code: str) -> None:
        super().__init__()
        self._code = code

    def execute(self, query: str) -> None:
        if query.startswith("CREATE CONSTRAINT"):
            raise _client_error(self._code)
        super().execute(query)


def test_a_single_field_vertex_identity_is_a_uniqueness_constraint() -> None:
    fake = _Recorder()

    Neo4jConnection._add_index(
        cast(Any, fake), "person", Index(properties=["id"], unique=True)
    )

    assert fake.queries == [
        (
            "CREATE CONSTRAINT person_id IF NOT EXISTS "
            "FOR (x:person) REQUIRE x.id IS UNIQUE;"
        )
    ]


def test_a_composite_vertex_identity_is_a_composite_constraint() -> None:
    fake = _Recorder()

    Neo4jConnection._add_index(
        cast(Any, fake), "person", Index(properties=["name", "born"], unique=True)
    )

    assert fake.queries == [
        (
            "CREATE CONSTRAINT person_name_born IF NOT EXISTS "
            "FOR (x:person) REQUIRE (x.name, x.born) IS UNIQUE;"
        )
    ]


def test_a_refused_composite_identity_falls_back_to_an_index(caplog) -> None:
    fake = _Refusing("Neo.ClientError.Statement.UnsupportedAdministrationCommand")

    Neo4jConnection._add_index(
        cast(Any, fake),
        "person",
        Index(properties=["name", "born"], unique=True),
        is_identity=True,
    )

    assert fake.queries == [
        (
            "CREATE INDEX person_name_born IF NOT EXISTS FOR (x:person) "
            "ON (x.name, x.born);"
        )
    ]
    assert "not enforced as unique" in caplog.text


def test_a_refused_single_field_constraint_raises() -> None:
    import pytest

    fake = _Refusing("Neo.ClientError.Schema.ConstraintCreationFailed")

    with pytest.raises(Exception, match="refused"):
        Neo4jConnection._add_index(
            cast(Any, fake), "person", Index(properties=["id"], unique=True)
        )


def test_a_non_unique_vertex_index_stays_an_index() -> None:
    fake = _Recorder()

    Neo4jConnection._add_index(cast(Any, fake), "person", Index(properties=["email"]))

    (query,) = fake.queries
    assert query.startswith("CREATE INDEX person_email")


def test_a_refused_declared_composite_constraint_raises() -> None:
    """Only the identity falls back: a declared unique index is never weakened."""
    from neo4j.exceptions import ClientError

    fake = _Refusing("Neo.ClientError.Statement.UnsupportedAdministrationCommand")

    with pytest.raises(ClientError):
        Neo4jConnection._add_index(
            cast(Any, fake), "person", Index(properties=["name", "born"], unique=True)
        )


class _ArangoCollection:
    """The index calls python-arango 8 has; anything else raises AttributeError."""

    def __init__(self) -> None:
        self.added: list[dict] = []

    def add_index(self, data: dict) -> dict:
        self.added.append(data)
        return data


@pytest.mark.parametrize(
    "kind", [IndexType.PERSISTENT, IndexType.HASH, IndexType.SKIPLIST]
)
def test_a_plain_index_kind_is_a_persistent_index_on_arango(kind) -> None:
    from graflo.db.arango.conn import ArangoConnection

    collection = _ArangoCollection()
    ArangoConnection._add_index(
        cast(Any, None), collection, Index(properties=["email"], type=kind, unique=True)
    )

    (data,) = collection.added
    assert data["type"] == "persistent"
    assert data["fields"] == ["email"]
    assert data["unique"] is True
