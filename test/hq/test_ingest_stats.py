"""An ingest returns its writer's stats, refusals included."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.refusal import WriteRefusal
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.hq.db_writer import DBWriter
from graflo.hq.endpoint_resolve import WriteStats
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.onto import DBType


def _manifest() -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "people", "version": "1.0.0"},
                "core_schema": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Person",
                                "properties": ["pid"],
                                "identity": ["pid"],
                            }
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "people",
                        "pipeline": [{"vertex": "Person", "from": {"pid": "pid"}}],
                    }
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _registry() -> DataSourceRegistry:
    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source(
            data=[{"pid": "p1"}, {"pid": "p2"}]
        ),
        resource_name="people",
    )
    return registry


def test_an_upsert_ingest_returns_what_the_writer_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write = DBWriter.write

    async def refusing(self: DBWriter, *args: Any, **kwargs: Any) -> Any:
        result = await write(self, *args, **kwargs)
        self.stats.add_refusals(
            [
                WriteRefusal(
                    "refused", check="exclusive-conflict", subjects=("Person p1",)
                )
            ]
        )
        return result

    monkeypatch.setattr(DBWriter, "write", refusing)
    conf = GraphTablesConfig(root=tmp_path / "db")
    engine = GraphEngine(target_db_flavor=DBType.GRAPH_TABLES)
    engine.define_schema(_manifest(), conf)

    stats = engine.ingest(
        _manifest(), conf, IngestionParams(), data_source_registry=_registry()
    )

    assert isinstance(stats, WriteStats)
    assert stats.refused == ["Person p1"]


def test_a_bulk_ingest_returns_empty_stats(tmp_path: Path) -> None:
    conf = GraphTablesConfig(root=tmp_path / "db")
    stats = GraphEngine(target_db_flavor=DBType.GRAPH_TABLES).ingest(
        _manifest(),
        conf,
        IngestionParams(mode="bulk", staging_dir=tmp_path / "staging"),
        data_source_registry=_registry(),
    )
    assert stats.is_empty()
