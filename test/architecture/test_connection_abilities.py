"""Every connection config declares its abilities, and the live backends agree.

A config's abilities say what a connection can be used for without a driver;
the live connection class says what the backend implements. The two are kept
equal here: reading a graph back is ``supports_graph_export``, and writing a
graph is a registered graph connection.
"""

from __future__ import annotations

import types
import typing
from typing import Annotated, Any, Union

import pytest

from graflo.connections.abilities import ConnectionAbility
from graflo.connections.kinds import Connection, Role, flavors_with, roles
from graflo.connections.mapping import DB_TYPE_MAPPING
from graflo.connections.sources import (
    FilesConnConfig,
    KafkaConnConfig,
    RestApiConnConfig,
)
from graflo.db.manager import ConnectionManager
from graflo.onto import DBType

R = ConnectionAbility.READ_RECORDS
WR = ConnectionAbility.WRITE_RECORDS
G = ConnectionAbility.READ_GRAPH
WG = ConnectionAbility.WRITE_GRAPH

#: The declaration every kind and flavour is expected to make.
EXPECTED: dict[Any, frozenset[ConnectionAbility]] = {
    FilesConnConfig: frozenset({R, WR}),
    RestApiConnConfig: frozenset({R}),
    KafkaConnConfig: frozenset({R}),
    DBType.POSTGRES: frozenset({R, G, WG}),
    DBType.SPARQL: frozenset({R}),
    DBType.GRAPHDB: frozenset({R}),
    DBType.NEO4J: frozenset({G, WG}),
    DBType.ARANGO: frozenset({G, WG}),
    DBType.FALKORDB: frozenset({G, WG}),
    DBType.GRAFEO: frozenset({G, WG}),
    DBType.HYDRADB: frozenset({G, WG}),
    DBType.GRAPH_TABLES: frozenset({G, WG}),
    DBType.MEMGRAPH: frozenset({WG}),
    DBType.TIGERGRAPH: frozenset({WG}),
    DBType.NEBULA: frozenset({WG}),
}


def _members(tp: Any) -> list[Any]:
    """The config classes of a (possibly annotated, possibly nested) union."""
    if typing.get_origin(tp) is Annotated:
        return _members(typing.get_args(tp)[0])
    if typing.get_origin(tp) in (Union, types.UnionType):
        return [cls for arg in typing.get_args(tp) for cls in _members(arg)]
    return [tp]


def _config_class(key: Any) -> Any:
    return DB_TYPE_MAPPING[key] if isinstance(key, DBType) else key


@pytest.mark.parametrize("key", list(EXPECTED), ids=str)
def test_each_kind_declares_what_it_can_be_used_for(key) -> None:
    assert _config_class(key).abilities == EXPECTED[key]


def test_every_connection_in_the_union_declares_its_abilities() -> None:
    members = set(_members(Connection))
    declared = {_config_class(key) for key in EXPECTED}

    assert members == declared
    assert all(cls.abilities for cls in members)


@pytest.mark.parametrize("db_type", sorted(DB_TYPE_MAPPING), ids=str)
def test_reading_a_graph_back_is_what_the_backend_exports(db_type) -> None:
    live = ConnectionManager.target_conn_mapping.get(db_type)
    declared = G in DB_TYPE_MAPPING[db_type].abilities

    assert declared == bool(getattr(live, "supports_graph_export", False))


def test_writing_a_graph_is_a_registered_graph_connection() -> None:
    assert flavors_with(WG) == set(ConnectionManager.target_conn_mapping)


def test_a_role_is_derived_from_the_abilities() -> None:
    for key in EXPECTED:
        cls = _config_class(key)
        expected = {Role.SOURCE} if R in cls.abilities else set()
        expected |= {Role.TARGET} if WG in cls.abilities else set()
        conn = cls.model_construct()
        assert roles(conn) == expected, cls.__name__
