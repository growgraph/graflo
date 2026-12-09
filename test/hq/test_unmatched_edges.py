"""An edge row whose endpoint is not stored is counted, not dropped silently."""

from __future__ import annotations

import asyncio
from uuid import uuid4

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.schema import Schema
from graflo.connections.grafeo import GrafeoConfig
from graflo.db.manager import ConnectionManager
from graflo.hq.db_writer import DBWriter
from graflo.hq.graph_engine import GraphEngine
from graflo.onto import DBType

HAS = ("Unit", "Part", "has")


def _schema() -> Schema:
    return Schema.model_validate(
        {
            "metadata": {"name": "fleet"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "Unit",
                            "properties": ["serial"],
                            "identity": ["serial"],
                        },
                        {"name": "Part", "properties": ["pn"], "identity": ["pn"]},
                    ]
                },
                "edge_config": {
                    "edges": [{"source": "Unit", "target": "Part", "relation": "has"}]
                },
            },
        }
    )


def test_a_writer_counts_the_edge_rows_whose_endpoint_is_not_stored() -> None:
    schema = _schema()
    model = IngestionModel(resources=[])
    conf = GrafeoConfig(database=f"gf_unmatched_{uuid4().hex[:8]}")
    GraphEngine(target_db_flavor=DBType.GRAFEO).define_schema(
        manifest=GraphManifest(graph_schema=schema, ingestion_model=model),
        target_db_config=conf,
    )
    model.finish_init(schema.core_schema)
    writer = DBWriter(schema=schema, ingestion_model=model)
    gc = GraphContainer(
        vertices={"Unit": [{"serial": "U1"}], "Part": [{"pn": "P1"}]},
        edges={
            HAS: [
                ({"serial": "U1"}, {"pn": "P1"}, {}),
                ({"serial": "U1"}, {"pn": "P2"}, {}),
                ({"serial": "U2"}, {"pn": "P1"}, {}),
            ]
        },
    )
    try:
        asyncio.run(writer.write(gc=gc, conn_conf=conf, resource_name=None))
        assert writer.stats.unmatched == {HAS: 2}
        assert "2 rows not written" in writer.stats.summary()
    finally:
        with ConnectionManager(connection_config=conf) as db:
            db.delete_database(conf.database)
