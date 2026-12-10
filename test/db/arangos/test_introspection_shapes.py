"""Which ArangoDB shapes leave an introspected edge's endpoint outside the vertex types.

Each case writes one shape into an empty database, introspects it, and states
whether the edge survives. A failure names the shape whose outcome differs.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

import pytest

from graflo.db.manager import ConnectionManager

LOGGER = "graflo.db.graph_introspection"


def _plain(db: Any) -> None:
    db.create_collection("node")
    db.conn.create_collection("links", edge=True)
    db.conn.collection("node").insert_many([{"_key": "a"}, {"_key": "b"}])
    db.conn.collection("links").insert({"_from": "node/a", "_to": "node/b"})


def _into_an_absent_collection(db: Any) -> None:
    db.create_collection("node")
    db.conn.create_collection("links", edge=True)
    db.conn.collection("node").insert({"_key": "a"})
    db.conn.collection("links").insert({"_from": "node/a", "_to": "gone/b"})


def _into_a_system_collection(db: Any) -> None:
    db.create_collection("node")
    # Not dropped with the database's graph structure: created once.
    if not db.conn.has_collection("_node_system"):
        db.conn.create_collection("_node_system", system=True)
    db.conn.collection("_node_system").truncate()
    db.conn.create_collection("links", edge=True)
    db.conn.collection("node").insert({"_key": "a"})
    db.conn.collection("_node_system").insert({"_key": "b"})
    db.conn.collection("links").insert({"_from": "node/a", "_to": "_node_system/b"})


def _into_an_edge_collection(db: Any) -> None:
    _plain(db)
    db.conn.create_collection("notes", edge=True)
    [edge] = list(db.conn.collection("links").all())
    db.conn.collection("notes").insert({"_from": "node/a", "_to": edge["_id"]})


def _into_an_empty_collection(db: Any) -> None:
    db.create_collection("node")
    db.create_collection("empty")
    db.conn.create_collection("links", edge=True)
    db.conn.collection("node").insert({"_key": "a"})
    db.conn.collection("links").insert({"_from": "node/a", "_to": "empty/b"})


SHAPES: list[tuple[str, Callable[[Any], None], set[tuple[str, str]], bool]] = [
    # name, writer, edge endpoints kept, whether a drop is reported
    ("plain", _plain, {("node", "node")}, False),
    ("absent collection", _into_an_absent_collection, set(), True),
    ("system collection", _into_a_system_collection, set(), True),
    ("edge collection", _into_an_edge_collection, {("node", "node")}, True),
    ("empty collection", _into_an_empty_collection, {("node", "empty")}, False),
]


@pytest.mark.parametrize(
    ("writer", "kept", "reported"),
    [shape[1:] for shape in SHAPES],
    ids=[shape[0] for shape in SHAPES],
)
def test_an_introspected_edge_keeps_its_endpoints(
    conn_conf, create_db, test_db_name, caplog, writer, kept, reported
) -> None:
    _ = create_db
    conn_conf.database = test_db_name
    with ConnectionManager(connection_config=conn_conf) as db:
        writer(db)
        with caplog.at_level(logging.WARNING, logger=LOGGER):
            schema = db.introspect_graph_schema()

    endpoints = {(e.source, e.target) for e in schema.core_schema.edge_config.edges}
    dropped = [r.getMessage() for r in caplog.records if r.name == LOGGER]
    assert endpoints == kept, (
        sorted(schema.core_schema.vertex_config.vertex_set),
        dropped,
    )
    assert bool(dropped) == reported, dropped
