"""Silver first agrees with a direct write.

One source flow is run twice:

- **direct:** into a Grafeo database;
- **silver first:** into a graph-tables store, each run then applied to
  another Grafeo database.

The flow is: release A upserted (releases with their notes, zoned per record),
then statements and reconcile in one run, then release B and a second round of
statements and reconcile. The two databases must hold the same graph, zones
included, and the applied one must export to a version whose diff against the
store's head is empty.
"""

from __future__ import annotations

import asyncio
import copy
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.aspects import LiftSpec, plan_lift
from graflo.architecture.graph_types.container import GraphContainer
from graflo.connections.grafeo import GrafeoConfig
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.connections.onto import DBConfig
from graflo.data_source import DataSourceFactory, DataSourceRegistry
from graflo.db.manager import ConnectionManager, write_run
from graflo.hq.container_write import write_container
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.diff import diff_versions
from graflo.hq.tables.store import TablesStore
from graflo.hq.write_prepare import WriteContext, project_edges
from graflo.link.assertions import statement_container
from graflo.link.reconcile import reconcile
from graflo.link.statements import Statement, entity_key

HAS_NOTE = {"source": "Release", "target": "Note", "relation": "hasNote"}
RUNS = {"source": "Unit", "target": "Release", "relation": "runs", "merge": "replace"}

#: Releases are connector rows, each with its notes.
CONFIG: dict[str, Any] = {
    "schema": {
        "metadata": {"name": "fleet", "version": "1.0.0"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "Unit",
                        "properties": [{"name": "serial", "type": "STRING"}],
                        "identity": ["serial"],
                    },
                    {
                        "name": "Release",
                        "properties": [
                            {"name": "rid", "type": "STRING"},
                            {"name": "build", "type": "INT"},
                        ],
                        "identity": ["rid"],
                    },
                    {
                        "name": "Note",
                        "properties": [
                            {"name": "nid", "type": "STRING"},
                            {"name": "text", "type": "STRING"},
                        ],
                        "identity": ["nid"],
                    },
                ]
            },
            "edge_config": {"edges": [dict(RUNS), dict(HAS_NOTE)]},
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "releases",
                "infer_edges": False,
                "pipeline": [
                    {"vertex": "Release", "from": {"rid": "rid", "build": "build"}},
                    {
                        "descend": {
                            "key": "notes",
                            "pipeline": [
                                {
                                    "vertex": "Note",
                                    "from": {"nid": "nid", "text": "text"},
                                }
                            ],
                        }
                    },
                    {"edge": {"from": "Release", "to": "Note", "relation": "hasNote"}},
                ],
            }
        ],
        "transforms": [],
    },
}

ZONED_VERTICES = ("Unit", "Release", "Note", "SourceRecord", "Assertion")
ZONED_EDGES = ("runs", "hasNote", "subject", "object", "wasDerivedFrom")


def _manifest() -> GraphManifest:
    """The fleet manifest with provenance and access lifted."""
    manifest = GraphManifest.from_config(copy.deepcopy(CONFIG))
    manifest.finish_init()
    for spec, aspect in (
        (LiftSpec(mentions_for=["Unit", "Release"]), "provenance"),
        (
            LiftSpec(
                access_for=dict.fromkeys(ZONED_VERTICES, "replace"),
                access_edges=dict.fromkeys(ZONED_EDGES, "replace"),
            ),
            "access",
        ),
    ):
        manifest = apply_evolution(
            manifest, plan_lift(manifest, spec, aspects=[aspect])
        )
        manifest.finish_init()
    return manifest


def _release(rid: str, build: int, notes: list[tuple[str, str]]) -> dict[str, Any]:
    return {
        "rid": rid,
        "build": build,
        "notes": [{"nid": n, "text": t} for n, t in notes],
    }


RELEASES_A = [
    _release("R-1", 1, [("n1", "first"), ("n2", "second")]),
    _release("R-2", 2, [("n3", "third")]),
]
#: R-1 rebuilt with a new note; R-2 unchanged; R-3 new.
RELEASES_B = [
    _release("R-1", 11, [("n4", "rebuilt")]),
    _release("R-2", 2, [("n3", "third")]),
    _release("R-3", 3, []),
]

UNIT = entity_key({"serial": "U-1"}, ["serial"])


def _runs(rid: str, record: str, **kw: Any) -> Statement:
    return Statement(
        vertex_type="Unit",
        key=UNIT,
        slot="runs",
        kind="relation",
        value=entity_key({"rid": rid}, ["rid"]),
        target_type="Release",
        record=record,
        quote=f"runs {rid}",
        span_start=0,
        span_end=8,
        **kw,
    )


#: A first message says U-1 runs R-1; a later one takes it back and says R-3.
ROUNDS: list[tuple[list[dict[str, Any]], list[Statement]]] = [
    (
        [{"source_record_id": "m1", "written_at": "2026-10-13T11:00:00+00:00"}],
        [_runs("R-1", "m1")],
    ),
    (
        [{"source_record_id": "m2", "written_at": "2026-10-14T11:00:00+00:00"}],
        [_runs("R-1", "m2", polarity="denied"), _runs("R-3", "m2")],
    ),
]

CONNECTOR_ZONE = {"access_zones": [1]}
MESSAGE_ZONE = {"access_zones": [2]}


def _upsert(
    manifest: GraphManifest, conf: DBConfig, rows: list[dict[str, Any]]
) -> None:
    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source(data=copy.deepcopy(rows)),
        resource_name="releases",
    )
    params = IngestionParams(
        batch_size=2, stamp_for=lambda resource, record: CONNECTOR_ZONE
    )
    GraphEngine(target_db_flavor=conf.connection_type).ingest(
        manifest, conf, params, data_source_registry=registry
    )


def _statements(
    manifest: GraphManifest,
    conf: DBConfig,
    records: list[dict[str, Any]],
    statements: list[Statement],
) -> None:
    """The unit, the messages and their statements, then reconcile, in one run."""
    schema = manifest.require_schema()
    graph = GraphContainer(
        vertices={"Unit": [{"serial": "U-1"}], "SourceRecord": records}
    )
    with write_run(conf, schema):
        asyncio.run(write_container(manifest, graph, conf, stamp=MESSAGE_ZONE))
        asyncio.run(
            write_container(
                manifest,
                statement_container(schema, statements),
                conf,
                stamp=MESSAGE_ZONE,
            )
        )
        asyncio.run(reconcile(manifest, conf, as_of=datetime(2026, 10, 20, tzinfo=UTC)))


def _flow(manifest: GraphManifest, conf: DBConfig, after_run) -> None:
    """Release A, a round of statements, release B, a second round; *after_run* after each."""
    steps = [
        lambda: _upsert(manifest, conf, RELEASES_A),
        lambda: _statements(manifest, conf, *ROUNDS[0]),
        lambda: _upsert(manifest, conf, RELEASES_B),
        lambda: _statements(manifest, conf, *ROUNDS[1]),
    ]
    for step in steps:
        step()
        after_run()


def export(conf: DBConfig, manifest: GraphManifest) -> dict[str, list[str]]:
    """Every vertex and edge *conf* holds, as sorted canonical JSON."""
    schema = manifest.require_schema()
    ctx = WriteContext.for_flavor(schema, conf.connection_type)
    vc = ctx.db_aware.vertex_config
    out: dict[str, list[str]] = {}
    with ConnectionManager(connection_config=conf) as db:
        for vertex in sorted(schema.core_schema.vertex_config.vertex_set):
            docs = db.fetch_all_docs(vc.vertex_dbname(vertex))
            out[vertex] = sorted(
                json.dumps(d, sort_keys=True, default=str) for d in docs
            )
        for edge in schema.core_schema.edge_config.values():
            stored = project_edges(ctx, edge, edge.relation, [])
            rows = db.fetch_all_edges(
                stored.source_class,
                stored.target_class,
                stored.relation_name,
                match_keys_source=stored.match_keys_source,
                match_keys_target=stored.match_keys_target,
            )
            out[str(edge.edge_id)] = sorted(
                json.dumps(
                    [
                        [row[0].get(k) for k in stored.match_keys_source],
                        [row[1].get(k) for k in stored.match_keys_target],
                        row[2],
                    ],
                    sort_keys=True,
                    default=str,
                )
                for row in rows
            )
    return out


def _grafeo(label: str) -> GrafeoConfig:
    return GrafeoConfig(database=f"gf_silver_{label}_{uuid4().hex[:8]}")


def test_silver_first_gives_the_graph_a_direct_write_gives(tmp_path: Path) -> None:
    manifest = _manifest()
    engine = GraphEngine()

    direct = _grafeo("direct")
    engine.define_schema(manifest, direct)
    _flow(manifest, direct, lambda: None)

    store = GraphTablesConfig(root=tmp_path / "silver")
    gold = _grafeo("gold")
    engine.define_schema(manifest, store)
    engine.define_schema(manifest, gold)
    tables = engine.tables(store.root)
    tables.load(gold)

    def apply() -> None:
        (applied,) = tables.apply_all([gold])
        assert applied.error is None, applied.error

    _flow(manifest, store, apply)

    held = export(gold, manifest)
    assert held == export(direct, manifest)
    # The flow's end state, so the comparison is not of two empty graphs.
    with ConnectionManager(connection_config=gold) as conn:
        runs = conn.fetch_all_edges("Unit", "Release", "runs")
        notes = conn.fetch_all_edges("Release", "Note", "hasNote")
    assert [(r[1]["rid"], r[2].get("access_zones")) for r in runs] == [("R-3", [2])]
    assert sorted((r[0]["rid"], r[1]["nid"]) for r in notes) == [
        ("R-1", "n1"),
        ("R-1", "n2"),
        ("R-1", "n4"),
        ("R-2", "n3"),
    ]

    # The schema's empty version, then one version per run of the flow.
    versions = TablesStore(store.root).versions()
    assert len(versions) == 5
    head = versions[-1]
    exported = tables.export(gold, tmp_path / "export", page_size=2)
    diff = diff_versions(TablesStore(store.root), head, exported)
    assert not diff.changed, diff.dumps()
