"""Works, their topics and authorships, bulk-loaded into the in-memory graph.

The ``at`` edge carries the work it was listed under as an identity property,
so one author at one place is several edges.
"""

from __future__ import annotations

import copy
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.connections.onto import Neo4jConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.db.manager import ConnectionManager
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.onto import DBType
from test.bulk.memory_graph import MemoryGraph

MANIFEST: dict[str, Any] = {
    "schema": {
        "metadata": {"name": "works", "version": "1.0.0"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "Work",
                        "properties": ["wid", "title"],
                        "identity": ["wid"],
                    },
                    {"name": "Topic", "properties": ["tid"], "identity": ["tid"]},
                    {
                        "name": "Author",
                        "properties": ["aid", "name"],
                        "identity": ["aid"],
                    },
                    {"name": "Place", "properties": ["pid"], "identity": ["pid"]},
                ]
            },
            "edge_config": {
                "edges": [
                    {"source": "Work", "target": "Topic", "relation": "about"},
                    {"source": "Author", "target": "Work", "relation": "wrote"},
                    {
                        "source": "Author",
                        "target": "Place",
                        "relation": "at",
                        "properties": ["work"],
                        "identities": [["source", "target", "relation", "work"]],
                    },
                ]
            },
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "works",
                "infer_edges": False,
                "pipeline": [
                    {"vertex": "Work", "from": {"wid": "wid", "title": "title"}},
                    {
                        "descend": {
                            "key": "topics",
                            "pipeline": [{"vertex": "Topic", "from": {"tid": "tid"}}],
                        }
                    },
                    {
                        "descend": {
                            "key": "authorships",
                            "pipeline": [
                                {"vertex": "Author", "from": {"aid": "aid"}},
                                {"vertex": "Place", "from": {"pid": "pid"}},
                                {
                                    "edge": {
                                        "from": "Author",
                                        "to": "Place",
                                        "relation": "at",
                                        "properties": ["work"],
                                    }
                                },
                            ],
                        }
                    },
                    {"edge": {"from": "Work", "to": "Topic", "relation": "about"}},
                    {"edge": {"from": "Author", "to": "Work", "relation": "wrote"}},
                ],
            },
            {
                "name": "authors",
                "infer_edges": False,
                "pipeline": [
                    {"vertex": "Author", "from": {"aid": "aid", "name": "name"}}
                ],
            },
        ],
        "transforms": [],
    },
}


def work(
    wid: str, title: str | None, topics: list[str], authors: list[tuple[str, str]]
) -> dict[str, Any]:
    return {
        "wid": wid,
        "title": title,
        "topics": [{"tid": t} for t in topics],
        "authorships": [{"aid": a, "pid": p, "work": wid} for a, p in authors],
    }


RELEASE: dict[str, list[dict[str, Any]]] = {
    "works": [
        work("w1", "One", ["t1", "t2"], [("a1", "p1"), ("a2", "p1")]),
        work("w2", "Two", ["t1"], [("a1", "p2")]),
        work("w3", "Three", ["t3"], [("a3", "p3")]),
    ],
    "authors": [
        {"aid": "a1", "name": "Ann"},
        {"aid": "a2", "name": "Bo"},
        {"aid": "a3", "name": "Cy"},
    ],
}


@pytest.fixture
def memory(monkeypatch) -> None:
    """The in-memory graph in place of Neo4j, emptied."""
    MemoryGraph.graphs.clear()
    monkeypatch.setitem(
        ConnectionManager.target_conn_mapping, DBType.NEO4J, MemoryGraph
    )


def manifest() -> GraphManifest:
    out = GraphManifest.from_config(copy.deepcopy(MANIFEST))
    out.finish_init()
    return out


def run(
    uri: str, release: dict[str, list[dict[str, Any]]], params: IngestionParams
) -> dict[str, list[str]]:
    """Ingest *release* into the in-memory graph *uri*; what it then holds."""
    registry = DataSourceRegistry()
    for resource, rows in release.items():
        registry.register(
            DataSourceFactory.create_in_memory_data_source(data=copy.deepcopy(rows)),
            resource_name=resource,
        )
    conf = Neo4jConfig(uri=uri)
    GraphEngine(target_db_flavor=DBType.NEO4J).ingest(
        manifest(), conf, params, data_source_registry=registry
    )
    return MemoryGraph.export(uri)
