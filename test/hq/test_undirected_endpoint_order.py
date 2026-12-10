"""An undirected edge between one type is written with its ends in one order."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.schema.edge import Edge
from graflo.hq.db_writer import DBWriter
from graflo.hq.tables.store import TablesStore
from graflo.hq.tables.view import VersionView
from graflo.hq.tables.writer import VersionWriter
from graflo.hq.write_prepare import canonical_endpoint_order

KNOWS = ("Person", "Person", "knows")


def _manifest(*, directed: bool = False) -> GraphManifest:
    out = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "people", "version": "1.0.0"},
                "core_schema": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Person",
                                "properties": ["pid", "name"],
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
                                "directed": directed,
                                "properties": ["since"],
                            }
                        ]
                    },
                },
                "db_profile": {"db_flavor": "neo4j"},
            },
        }
    )
    out.finish_init()
    return out


def _ends(rows: list) -> list[tuple[Any, Any]]:
    return [(row[0]["pid"], row[1]["pid"]) for row in rows]


class TestCanonicalEndpointOrder:
    def test_the_lesser_end_becomes_the_source(self) -> None:
        edge = Edge(source="P", target="P", relation="knows", directed=False)
        rows = [({"pid": 2}, {"pid": 1}, {"since": 2001}), ({"pid": 1}, {"pid": 2}, {})]

        ordered = canonical_endpoint_order(edge, ["pid"], rows)

        assert _ends(ordered) == [(1, 2), (1, 2)]
        assert ordered[0][2] == {"since": 2001}

    @pytest.mark.parametrize(
        "edge",
        [
            Edge(source="P", target="P", relation="knows"),
            Edge(source="P", target="Q", relation="knows", directed=False),
        ],
        ids=["directed", "two-types"],
    )
    def test_ends_that_are_not_interchangeable_keep_their_order(
        self, edge: Edge
    ) -> None:
        rows = [({"pid": 2}, {"pid": 1}, {})]
        assert canonical_endpoint_order(edge, ["pid"], rows) == rows

    def test_a_row_whose_ends_cannot_be_keyed_is_left_as_it_is(self) -> None:
        edge = Edge(source="P", target="P", relation="knows", directed=False)
        rows = [({"pid": 2}, {"name": "Ann"}, {})]
        assert canonical_endpoint_order(edge, ["pid"], rows) == rows


def test_replace_on_an_undirected_edge_between_one_type_is_refused() -> None:
    with pytest.raises(ValueError, match="has no source"):
        Edge(source="P", target="P", relation="spouse", directed=False, merge="replace")


class _RecordingDB:
    def __init__(self) -> None:
        self.rows: list = []

    def insert_edges_batch(self, **kwargs: Any) -> None:
        self.rows.extend(kwargs["docs_edges"])


class _Manager:
    db = _RecordingDB()

    def __init__(self, connection_config: Any) -> None:
        pass

    def __enter__(self) -> _RecordingDB:
        return self.db

    def __exit__(self, *exc: object) -> bool:
        return False


@pytest.mark.parametrize("directed", [False, True])
def test_the_upsert_writer_orders_the_ends(
    monkeypatch: pytest.MonkeyPatch, directed: bool
) -> None:
    from graflo.connections.onto import Neo4jConfig

    schema = _manifest(directed=directed).require_schema()
    ingestion_model = IngestionModel(resources=[])
    ingestion_model.finish_init(schema.core_schema)
    writer = DBWriter(schema=schema, ingestion_model=ingestion_model)
    _Manager.db = _RecordingDB()
    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _Manager)
    gc = GraphContainer(
        edges={
            KNOWS: [
                ({"pid": "p2"}, {"pid": "p1"}, {}),
                ({"pid": "p1"}, {"pid": "p2"}, {}),
            ]
        }
    )

    asyncio.run(writer._push_edges(gc, Neo4jConfig(uri="bolt://localhost:7687")))

    expected = [("p2", "p1"), ("p1", "p2")] if directed else [("p1", "p2")] * 2
    assert _ends(_Manager.db.rows) == expected


def _records(store: TablesStore, version: str) -> list[list[Any]]:
    view = VersionView(store, version, None)
    return [[r[0]["pid"], r[1]["pid"], r[2]] for r in view.edge_records(KNOWS)]


def test_graph_tables_hold_both_orientations_as_one_edge(tmp_path: Path) -> None:
    store = TablesStore(tmp_path / "store").open(create=True)
    schema = _manifest().require_schema()
    with VersionWriter(store, schema, staging_dir=tmp_path / "run") as writer:
        writer.stage(
            GraphContainer(vertices={"Person": [{"pid": "p1"}, {"pid": "p2"}]})
        )
        writer.stage(
            GraphContainer(
                edges={KNOWS: [({"pid": "p2"}, {"pid": "p1"}, {"since": 1})]}
            )
        )
        writer.stage(
            GraphContainer(
                edges={KNOWS: [({"pid": "p1"}, {"pid": "p2"}, {"since": 2})]}
            )
        )
        version = writer.commit()

    assert _records(store, version.id) == [["p1", "p2", {"since": 2}]]

    with VersionWriter(store, schema, staging_dir=tmp_path / "next") as writer:
        writer.delete_edges(KNOWS, [({"pid": "p2"}, {"pid": "p1"})])
        dropped = writer.commit()

    assert _records(store, dropped.id) == []
