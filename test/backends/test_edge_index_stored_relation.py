"""An edge index lands on the relationship type the writer writes to (no database)."""

from __future__ import annotations

from typing import Any, cast

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema.document import Schema
from graflo.db.falkordb.conn import FalkordbConnection
from graflo.db.memgraph.conn import MemgraphConnection
from graflo.db.nebula.conn import edge_index_specs, edge_types

#: ``knows`` is written as ``KNOWS_V2``; its ``since`` property is indexed.
STORED = "KNOWS_V2"


def _schema() -> Schema:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "people", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Person",
                                "properties": ["pid"],
                                "identity": ["pid"],
                            }
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {
                                "source": "Person",
                                "target": "Person",
                                "relation": "knows",
                                "properties": [{"name": "since", "type": "INT"}],
                            }
                        ]
                    },
                },
                "db_profile": {
                    "edge_specs": [
                        {
                            "source": "Person",
                            "target": "Person",
                            "relation": "knows",
                            "relation_name": STORED,
                            "indexes": [{"properties": ["since"]}],
                        }
                    ]
                },
            }
        }
    )
    manifest.finish_init()
    return manifest.require_schema()


def test_falkordb_indexes_the_stored_relation() -> None:
    schema = _schema()
    added: list[str] = []
    fake = type(
        "F",
        (),
        {
            "_add_index": lambda self, name, index, is_vertex_index=True: added.append(
                name
            )
        },
    )()

    FalkordbConnection.define_edge_indexes(
        cast(Any, fake), list(schema.core_schema.edge_config.values()), schema
    )

    assert added == [STORED]


def test_memgraph_indexes_the_stored_relation() -> None:
    schema = _schema()
    sent: list[str] = []
    cursor = type(
        "C", (), {"execute": lambda s, q: sent.append(q), "close": lambda s: None}
    )
    fake = type("M", (), {"conn": type("D", (), {"cursor": lambda s: cursor()})()})()

    MemgraphConnection.define_edge_indexes(
        cast(Any, fake), list(schema.core_schema.edge_config.values()), schema
    )

    (query,) = sent
    assert STORED in query and "knows" not in query


def test_nebula_creates_and_indexes_the_stored_edge_type() -> None:
    schema = _schema()
    edges = list(schema.core_schema.edge_config.values())

    (spec,) = edge_index_specs(edges, schema)
    created = edge_types(edges, schema)

    assert spec[0] == STORED
    assert STORED in spec[2]
    assert list(created) == [STORED]


def test_nebula_gives_a_length_only_to_string_fields_of_an_edge_index() -> None:
    """``since`` is an INT: an index length on it is refused by NebulaGraph."""
    schema = _schema()

    (spec,) = edge_index_specs(list(schema.core_schema.edge_config.values()), schema)

    assert spec[2].endswith("(`since`)")
