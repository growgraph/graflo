"""A maintained manifest writes a graph-tables store only; a database gets its versions.

A write to a database is refused before anything is touched; the database is
fed from the store, loaded from one version, then applied to the next. A
maintained run reads a finite input: a stream to the data present at its start.
"""

from __future__ import annotations

import copy
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from pydantic import PrivateAttr

from graflo.architecture.contract.bindings import Bindings
from graflo.architecture.contract.manifest import GraphManifest
from graflo.connections.grafeo import GrafeoConfig
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.data_source.base import AbstractDataSource, DataSourceType
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.db.manager import ConnectionManager
from graflo.hq.caster import Caster
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams

CONFIG: dict[str, Any] = {
    "maintained": True,
    "schema": {
        "metadata": {"name": "people", "version": "1.0.0"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "Person",
                        "properties": [
                            {"name": "pid", "type": "INT"},
                            {"name": "name", "type": "STRING"},
                        ],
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
                "pipeline": [
                    {"vertex": "Person", "from": {"pid": "pid", "name": "name"}}
                ],
                "aggregate": {"defines": [{"type": "Person", "properties": ["name"]}]},
            }
        ]
    },
}


def _manifest(maintained: bool = True) -> GraphManifest:
    config = copy.deepcopy(CONFIG)
    if not maintained:
        del config["maintained"]
        del config["ingestion_model"]["resources"][0]["aggregate"]
    out = GraphManifest.from_config(config)
    out.finish_init()
    return out


def _registry(rows: list[dict[str, Any]]) -> DataSourceRegistry:
    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source(data=copy.deepcopy(rows)),
        resource_name="people",
    )
    return registry


def _grafeo() -> GrafeoConfig:
    return GrafeoConfig(database=f"gf_maintained_{uuid4().hex[:8]}")


def _names(conf: GrafeoConfig) -> list[str]:
    with ConnectionManager(connection_config=conf) as db:
        return sorted(d["name"] for d in db.fetch_all_docs("Person"))


def test_a_maintained_manifest_refuses_a_database_before_writing(
    tmp_path: Path,
) -> None:
    conf = _grafeo()
    engine = GraphEngine()
    engine.define_schema(_manifest(), conf)

    for params in (
        IngestionParams(),
        IngestionParams(mode="bulk", staging_dir=tmp_path / "bulk"),
    ):
        with pytest.raises(
            ValueError, match="maintained manifest .* graph-tables store"
        ):
            engine.ingest(
                _manifest(),
                conf,
                params,
                data_source_registry=_registry([{"pid": 1, "name": "Ann"}]),
            )
    assert _names(conf) == []


def test_a_caster_of_a_maintained_manifest_refuses_a_database() -> None:
    manifest = _manifest()
    caster = Caster(
        manifest.require_schema(), manifest.require_ingestion_model(), maintained=True
    )
    with pytest.raises(ValueError, match="maintained manifest"):
        caster.validate_run(_grafeo(), Bindings(), IngestionParams())


def test_a_plain_manifest_still_upserts_into_a_database() -> None:
    conf = _grafeo()
    engine = GraphEngine()
    engine.define_schema(_manifest(maintained=False), conf)
    engine.ingest(
        _manifest(maintained=False),
        conf,
        IngestionParams(),
        data_source_registry=_registry([{"pid": 1, "name": "Ann"}]),
    )
    assert _names(conf) == ["Ann"]


def test_a_database_gets_a_maintained_graph_by_load_then_apply(tmp_path: Path) -> None:
    store = GraphTablesConfig(root=tmp_path / "store")
    engine = GraphEngine()
    engine.define_schema(_manifest(), store)
    engine.ingest(
        _manifest(),
        store,
        IngestionParams(),
        data_source_registry=_registry(
            [{"pid": 1, "name": "Ann"}, {"pid": 2, "name": "Bob"}]
        ),
    )
    target = _grafeo()
    engine.define_schema(_manifest(), target)
    engine.tables(store.root).load(target)
    assert _names(target) == ["Ann", "Bob"]

    engine.ingest(
        _manifest(),
        store,
        IngestionParams(),
        data_source_registry=_registry(
            [{"pid": 2, "name": "Bo"}, {"pid": 3, "name": "Cy"}]
        ),
    )
    engine.tables(store.root).apply(target)
    assert _names(target) == ["Ann", "Bo", "Cy"]


class _Stream(AbstractDataSource):
    """A source that ends only when bound to the data present at its start."""

    source_type: DataSourceType = DataSourceType.IN_MEMORY
    rows: list[dict[str, Any]]
    can_bound: bool = True
    _bound: bool = PrivateAttr(default=False)

    @property
    def bounded(self) -> bool:
        return self._bound

    def bound_to_present(self) -> None:
        self._bound = self.can_bound

    def iter_batches(
        self, batch_size: int = 1000, limit: int | None = None
    ) -> Iterator[list[dict]]:
        assert self._bound, "an unbounded read would never end"
        yield copy.deepcopy(self.rows)


def _stream_registry(source: _Stream) -> DataSourceRegistry:
    registry = DataSourceRegistry()
    registry.register(source, resource_name="people")
    return registry


def test_a_maintained_run_reads_a_stream_to_the_data_present_at_its_start(
    tmp_path: Path,
) -> None:
    store = GraphTablesConfig(root=tmp_path / "store")
    engine = GraphEngine()
    engine.define_schema(_manifest(), store)

    engine.ingest(
        _manifest(),
        store,
        IngestionParams(),
        data_source_registry=_stream_registry(
            _Stream(rows=[{"pid": 1, "name": "Ann"}])
        ),
    )

    target = _grafeo()
    engine.define_schema(_manifest(), target)
    engine.tables(store.root).load(target)
    assert _names(target) == ["Ann"]


def test_a_maintained_run_refuses_a_source_that_never_ends(tmp_path: Path) -> None:
    store = GraphTablesConfig(root=tmp_path / "store")
    engine = GraphEngine()
    engine.define_schema(_manifest(), store)
    source = _Stream(rows=[{"pid": 1, "name": "Ann"}], can_bound=False)

    with pytest.raises(ValueError, match="reads a finite input, but the _Stream"):
        engine.ingest(
            _manifest(),
            store,
            IngestionParams(),
            data_source_registry=_stream_registry(source),
        )


def test_a_maintained_run_does_not_write_tombstones_yet(tmp_path: Path) -> None:
    config = copy.deepcopy(CONFIG)
    config["ingestion_model"]["resources"][0]["aggregate"]["deleted"] = "gone"
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()
    store = GraphTablesConfig(root=tmp_path / "store")
    engine = GraphEngine()
    engine.define_schema(manifest, store)

    with pytest.raises(NotImplementedError, match="yields 1 tombstones"):
        engine.ingest(
            manifest,
            store,
            IngestionParams(),
            data_source_registry=_registry(
                [{"pid": 1, "name": "Ann"}, {"pid": 2, "gone": True}]
            ),
        )
