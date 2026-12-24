"""A run never changes the manifest it is given.

The target's flavor, its physical names and the edges a run registers live on
the run's own copy of the schema, so one manifest can drive several targets.
"""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.architecture.graph_types.container import GraphContainer
from graflo.connections.grafeo import GrafeoConfig
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.hq.container_write import write_container
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from test.bulk.contract import _registry, export, ingest, manifest


def test_runs_on_several_targets_leave_the_manifest_unchanged(
    tmp_path: Path,
) -> None:
    m = manifest()
    text, digest = m.to_yaml_str(), manifest_hash(m)
    grafeo = GrafeoConfig(database=f"upsert_{uuid4().hex[:8]}")
    files = GraphTablesConfig(root=tmp_path / "bulk")

    engine = GraphEngine(target_db_flavor=grafeo.connection_type)
    engine.define_schema(m, grafeo)
    engine.ingest(
        m, grafeo, IngestionParams(batch_size=2), data_source_registry=_registry()
    )
    assert (m.to_yaml_str(), manifest_hash(m)) == (text, digest)

    GraphEngine(target_db_flavor=files.connection_type).ingest(
        m,
        files,
        IngestionParams(mode="bulk", staging_dir=tmp_path / "staging", batch_size=2),
        data_source_registry=_registry(),
    )
    assert (m.to_yaml_str(), manifest_hash(m)) == (text, digest)

    GraphEngine().ingest(
        m,
        GraphTablesConfig(root=tmp_path / "store"),
        IngestionParams(mode="bulk", staging_dir=tmp_path / "emit", batch_size=2),
        data_source_registry=_registry(),
    )
    assert (m.to_yaml_str(), manifest_hash(m)) == (text, digest)

    # Each target holds what a run from a fresh manifest gives it.
    fresh_grafeo = GrafeoConfig(database=f"fresh_{uuid4().hex[:8]}")
    ingest(fresh_grafeo, IngestionParams(batch_size=2))
    fresh_files = GraphTablesConfig(root=tmp_path / "fresh")
    ingest(
        fresh_files,
        IngestionParams(mode="bulk", staging_dir=tmp_path / "fresh_staging"),
    )
    assert export(grafeo) == export(fresh_grafeo)
    assert export(files) == export(fresh_files)


def test_write_container_leaves_the_schema_unchanged(tmp_path: Path) -> None:
    import asyncio

    schema = manifest().require_schema()
    text = schema.to_yaml_str()
    conf = GraphTablesConfig(root=tmp_path / "db")
    container = GraphContainer(vertices={"Person": [{"pid": "p1"}]}, edges={})

    asyncio.run(write_container(GraphManifest(graph_schema=schema), container, conf))
    asyncio.run(write_container(GraphManifest(graph_schema=schema), container, conf))

    assert schema.to_yaml_str() == text


_ASSIGNED = {
    "schema": {
        "metadata": {"name": "events"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {"name": "Event", "properties": ["name"], "assigned": True}
                ]
            },
            "edge_config": {"edges": []},
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "events",
                "pipeline": [{"vertex": "Event", "from": {"name": "name"}}],
            }
        ]
    },
}


def test_runs_sharing_a_manifest_cast_with_their_own_runtimes(tmp_path: Path) -> None:
    """Each run builds runtimes on its own ingestion model, never on the manifest's.

    An upsert run mints a UUID for an assigned vertex; a graph-tables run never
    does. Validated one after the other from one manifest, each still casts as
    its own run says, and the manifest's runtimes are the ones it built itself.
    """
    import asyncio

    from graflo.architecture.contract.manifest import GraphManifest

    m = GraphManifest.from_config(_ASSIGNED)
    m.finish_init()
    own = m.require_ingestion_model().fetch_resource("events")
    engine = GraphEngine()

    upsert = engine._validated_caster(
        m, GrafeoConfig(database=f"ev_{uuid4().hex[:8]}"), IngestionParams()
    )
    version = engine._validated_caster(
        m,
        GraphTablesConfig(root=tmp_path / "store"),
        IngestionParams(mode="bulk", staging_dir=tmp_path / "emit"),
    )

    minted = asyncio.run(upsert.cast_normal_resource([{"name": "a"}], "events"))
    refused = asyncio.run(version.cast_normal_resource([{"name": "a"}], "events"))
    assert not minted.failures and minted.graph.vertices["Event"][0]["id"]
    assert len(refused.failures) == 1
    assert m.require_ingestion_model().fetch_resource("events") is own
