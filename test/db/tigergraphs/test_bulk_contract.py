"""The bulk contract on a live TigerGraph, resume, edge types sharing a relation, and bundles.

TigerGraph's upsert writes no ``merge: union`` field, so the contract manifest
is run without the union.
"""

from __future__ import annotations

import copy
import json
import os
import subprocess
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.connections.env import docker_env
from graflo.connections.onto import TigergraphConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.db.manager import ConnectionManager
from graflo.db.tigergraph.conn import TigerGraphConnection
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.bundles import write_bundle
from graflo.hq.tables.store import TablesStore
from graflo.hq.write_prepare import WriteContext, project_edges
from test.bulk import contract
from test.bulk.contract import (
    assert_apply_equals_load,
    assert_bulk_equals_upsert,
    assert_bundle_equals_load,
    assert_typed_paths_agree,
    assert_version_loads_equal_bulk,
    export,
    ingest,
)
from test.db.backends import config_for
from test.db.tigergraphs.conftest import (
    TEST_GRAPH_PREFIX,
    _delete_test_graph_best_effort,
)

# Every test here needs a live TigerGraph, whose schema DDL runs 15-40s per graph.
pytestmark = pytest.mark.tigergraph


@pytest.fixture(autouse=True)
def tigergraph_contract(monkeypatch) -> None:
    monkeypatch.setattr(contract, "MANIFEST", contract.without_union(contract.MANIFEST))


@pytest.fixture
def fresh_graphs(
    tg_test_graph_registry: set[str],
) -> Iterator[Callable[[str], TigergraphConfig]]:
    """New, empty graphs, one per label, deleted after the test."""
    made: list[TigergraphConfig] = []

    def fresh(label: str) -> TigergraphConfig:
        # A TigerGraph graph name takes no hyphen; the contract's labels may.
        name = (
            f"{TEST_GRAPH_PREFIX}bulk_{label.replace('-', '_')}_{uuid.uuid4().hex[:8]}"
        )
        conf = config_for("tigergraph", space=name)
        if not conf.password:
            conf.password = os.environ.get("GSQL_PASSWORD", "tigergraph")
        tg_test_graph_registry.add(name)
        made.append(conf)
        return conf

    yield fresh
    for conf in made:
        assert conf.database is not None
        _delete_test_graph_best_effort(conf, conf.database)


def test_a_bulk_load_holds_the_graph_an_upsert_holds(
    fresh_graphs: Callable[[str], TigergraphConfig], tmp_path: Path
) -> None:
    graph = assert_bulk_equals_upsert(fresh_graphs, tmp_path / "staging")
    assert len(graph[str(("Person", "City", "lives_in"))]) == 5


def test_an_interrupted_bulk_write_resumes_to_the_same_graph(
    fresh_graphs: Callable[[str], TigergraphConfig],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    upsert_conf = fresh_graphs("upsert")
    ingest(upsert_conf, IngestionParams(batch_size=2))
    bulk_conf = fresh_graphs("bulk")
    params = IngestionParams(
        mode="bulk", staging_dir=tmp_path / "staging", batch_size=2
    )

    real = TigerGraphConnection.bulk_write_edges

    def _fail(self, schema, chunk) -> None:
        real(self, schema, chunk)
        raise RuntimeError("connection lost")

    monkeypatch.setattr(TigerGraphConnection, "bulk_write_edges", _fail)
    with pytest.raises(RuntimeError, match="connection lost"):
        ingest(bulk_conf, params)
    monkeypatch.setattr(TigerGraphConnection, "bulk_write_edges", real)
    ingest(bulk_conf, params)

    assert export(bulk_conf) == export(upsert_conf)


# -- edge types sharing a relation --------------------------------------------

SHARED: dict[str, Any] = {
    "schema": {
        "metadata": {"name": "bulk_shared", "version": "1.0.0"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {"name": "Person", "properties": ["pid", "name"], "identity": ["pid"]},
                    {"name": "Robot", "properties": ["rid", "model"], "identity": ["rid"]},
                    {"name": "City", "properties": ["cid"], "identity": ["cid"]},
                ]
            },
            "edge_config": {
                "edges": [
                    {"source": "Person", "target": "City", "relation": "lives_in",
                     "properties": ["since"]},
                    {"source": "Robot", "target": "City", "relation": "lives_in",
                     "properties": ["unit"]},
                ]
            },
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "people",
                "pipeline": [
                    {"vertex": "Person", "from": {"pid": "pid", "name": "name"}},
                    {"vertex": "City", "from": {"cid": "cid"}},
                    {"edge": {"from": "Person", "to": "City", "relation": "lives_in",
                              "properties": ["since"]}},
                ],
            },
            {
                "name": "robots",
                "pipeline": [
                    {"vertex": "Robot", "from": {"rid": "rid", "model": "model"}},
                    {"vertex": "City", "from": {"cid": "cid"}},
                    {"edge": {"from": "Robot", "to": "City", "relation": "lives_in",
                              "properties": ["unit"]}},
                ],
            },
        ],
        "transforms": [],
    },
}  # fmt: skip

PEOPLE = [
    {"pid": "p1", "name": "Ann", "cid": "c1", "since": "2001"},
    {"pid": "p2", "name": "Bo", "cid": "c2", "since": "2010"},
]
ROBOTS = [
    {"rid": "r1", "model": "T1", "cid": "c1", "unit": "u7"},
    {"rid": "r2", "model": "T2", "cid": "c1", "unit": "u8"},
    {"rid": "r3", "model": "T2", "cid": "c3", "unit": "u9"},
]


def _shared_manifest() -> GraphManifest:
    out = GraphManifest.from_config(json.loads(json.dumps(SHARED)))
    out.finish_init()
    return out


def _ingest_shared(conf: TigergraphConfig, params: IngestionParams) -> None:
    registry = DataSourceRegistry()
    for name, rows in (("people", PEOPLE), ("robots", ROBOTS)):
        registry.register(
            DataSourceFactory.create_in_memory_data_source(
                data=[dict(r) for r in rows]
            ),
            resource_name=name,
        )
    engine = GraphEngine(target_db_flavor=conf.connection_type)
    manifest = _shared_manifest()
    if params.mode != "bulk":
        engine.define_schema(manifest, conf)
    engine.ingest(manifest, conf, params, data_source_registry=registry)


def _export_shared(conf: TigergraphConfig) -> dict[str, list[str]]:
    schema = _shared_manifest().require_schema()
    ctx = WriteContext.for_flavor(schema, conf.connection_type)
    out: dict[str, list[str]] = {}
    with ConnectionManager(connection_config=conf) as db:
        for vertex in schema.core_schema.vertex_config.vertex_set:
            docs = db.fetch_all_docs(ctx.db_aware.vertex_config.vertex_dbname(vertex))
            out[vertex] = sorted(json.dumps(d, sort_keys=True) for d in docs)
        for edge in schema.core_schema.edge_config.values():
            stored = project_edges(ctx, edge, edge.relation, [])
            rows = db.fetch_all_edges(
                stored.source_class,
                stored.target_class,
                stored.relation_name,
                collection_name=stored.collection_name,
            )
            out[str(edge.edge_id)] = sorted(json.dumps(r, sort_keys=True) for r in rows)
    return out


def test_edge_types_sharing_a_relation_load_per_endpoint_pair(
    fresh_graphs: Callable[[str], TigergraphConfig], tmp_path: Path
) -> None:
    upsert_conf = fresh_graphs("upsert")
    _ingest_shared(upsert_conf, IngestionParams(batch_size=2))
    upserted = _export_shared(upsert_conf)

    bulk_conf = fresh_graphs("bulk")
    _ingest_shared(
        bulk_conf,
        IngestionParams(mode="bulk", staging_dir=tmp_path / "staging", batch_size=2),
    )
    assert _export_shared(bulk_conf) == upserted

    people = [json.loads(r) for r in upserted[str(("Person", "City", "lives_in"))]]
    robots = [json.loads(r) for r in upserted[str(("Robot", "City", "lives_in"))]]
    assert sorted(e[2]["since"] for e in people) == ["2001", "2010"]
    assert sorted(e[2]["unit"] for e in robots) == ["u7", "u8", "u9"]


def test_a_bulk_load_refuses_a_graph_that_holds_a_schema(
    fresh_graphs: Callable[[str], TigergraphConfig], tmp_path: Path
) -> None:
    conf = fresh_graphs("held")
    ingest(conf, IngestionParams())
    with pytest.raises(Exception, match="already exists"):
        ingest(conf, IngestionParams(mode="bulk", staging_dir=tmp_path / "staging"))


def test_a_loaded_version_holds_the_graph_a_bulk_load_holds(
    fresh_graphs: Callable[[str], TigergraphConfig], tmp_path: Path, monkeypatch
) -> None:
    """With ``since`` typed: a load pins the type the version infers for it.

    Untyped, the direct load stores ``since`` as STRING and the version's
    load as INT, so the two graphs could not hold equal values.
    """
    typed = copy.deepcopy(contract.MANIFEST)
    (edge,) = typed["schema"]["core_schema"]["edge_config"]["edges"]
    edge["properties"] = ["role", {"name": "since", "type": "INT"}]
    monkeypatch.setattr(contract, "MANIFEST", typed)
    assert_version_loads_equal_bulk(fresh_graphs, tmp_path / "version")


def test_an_applied_diff_gives_the_graph_a_load_gives(
    fresh_graphs: Callable[[str], TigergraphConfig], tmp_path: Path
) -> None:
    assert_apply_equals_load(fresh_graphs, tmp_path / "apply")


def test_an_imported_bundle_holds_the_graph_a_bulk_load_holds(
    fresh_graphs: Callable[[str], TigergraphConfig], tmp_path: Path
) -> None:
    """The bundle runs inside the container, as the user that owns gsql.

    The input's name holding a newline goes to a REST++ upsert, so the run
    covers both paths of the bundle.
    """
    container = docker_env("tigergraph")["CONTAINER_NAME"]
    # gsql is on the PATH of tigergraph's interactive shell only (its .bashrc).
    gsql = subprocess.run(
        [
            "docker",
            "exec",
            "-u",
            "tigergraph",
            container,
            "bash",
            "-ic",
            "command -v gsql",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()[-1]

    def import_bundle(store: TablesStore, version: str, out: Path) -> TigergraphConfig:
        conf = fresh_graphs("bundle")
        manifest = write_bundle(
            store, version, "tigergraph", out, database=conf.database
        )
        assert any(f.startswith("upserts/") for f in manifest.files)
        with ConnectionManager(connection_config=conf) as db:
            token = db.api_token
        dest = f"/tmp/graflo-bundle-{uuid.uuid4().hex[:8]}"
        subprocess.run(["docker", "cp", str(out), f"{container}:{dest}"], check=True)
        subprocess.run(
            ["docker", "exec", "-u", "root", container, "chmod", "-R", "a+rwX", dest],
            check=True,
        )
        try:
            subprocess.run(
                [
                    "docker", "exec", "-u", "tigergraph",
                    "-e", f"GSQL={gsql} -u {conf.username or 'tigergraph'} -p {conf.password}",
                    "-e", "RESTPP_URL=http://localhost:9000",
                    "-e", f"RESTPP_TOKEN={token or ''}",
                    container, "bash", "-lc", f"{dest}/load.sh",
                ],
                check=True,
            )  # fmt: skip
        finally:
            subprocess.run(
                ["docker", "exec", "-u", "root", container, "rm", "-rf", dest],
                check=False,
            )
        return conf

    assert_bundle_equals_load(fresh_graphs, tmp_path / "bundle", import_bundle)


def test_upsert_bulk_and_a_version_store_typed_values_alike(
    fresh_graphs: Callable[[str], TigergraphConfig], tmp_path: Path
) -> None:
    assert_typed_paths_agree(fresh_graphs, tmp_path / "typed")
