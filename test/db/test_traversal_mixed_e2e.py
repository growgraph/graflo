"""A multi-hop neighbourhood must cross relation types on every backend.

The question an impact analysis asks -- which products does this work order
reach? -- walks work_order -> machine <- line <- product, three different
relations. A backend that follows one relation per pattern answers "only the
machine", which is wrong rather than partial, so the assertions compare exact
reached sets.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from graflo.architecture.contract.bindings import Bindings, FileConnector
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import EdgeDirection, GraphContainer
from graflo.db.manager import ConnectionManager
from graflo.hq.caster import IngestionParams
from graflo.hq.graph_engine import GraphEngine
from test.db.backends import backend_params, config_for

SPACE = "gf_traversal_mixed_e2e"
TYPES = ("work_order", "machine", "line", "product")

# work_order W1 -targets-> machine M1; line L1 -uses-> M1; product P1 -depends_on-> L1
#   hops=1 from W1 (any): {M1}
#   hops=2 from W1 (any): {M1, L1}
#   hops=3 from W1 (any): {M1, L1, P1}
LINKS: dict[str, tuple[str, str, str]] = {
    # resource: (source type, target type, relation)
    "targets": ("work_order", "machine", "targets"),
    "uses": ("line", "machine", "uses"),
    "depends_on": ("product", "line", "depends_on"),
}
ROWS: dict[str, str] = {
    "targets": "src,dst\nW1,M1\n",
    "uses": "src,dst\nL1,M1\n",
    "depends_on": "src,dst\nP1,L1\n",
}


def _link_resource(name: str) -> dict[str, Any]:
    source, target, relation = LINKS[name]
    return {
        "name": name,
        "pipeline": [
            {
                "vertex": source,
                "role": "a",
                "from": {"key": "src"},
                "keep_properties": ["key"],
            },
            {
                "vertex": target,
                "role": "b",
                "from": {"key": "dst"},
                "keep_properties": ["key"],
            },
            {
                "edge": {
                    "links": [
                        {"source_role": "a", "target_role": "b", "relation": relation}
                    ]
                }
            },
        ],
    }


MANIFEST: dict[str, Any] = {
    "schema": {
        "metadata": {"name": SPACE, "version": "1.0.0"},
        "graph": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": name,
                        "properties": [{"name": "key", "type": "STRING"}],
                        "identity": ["key"],
                    }
                    for name in TYPES
                ]
            },
            "edge_config": {
                "edges": [
                    {"source": s, "target": t, "relation": r}
                    for s, t, r in LINKS.values()
                ]
            },
        },
    },
    "ingestion_model": {"resources": [_link_resource(name) for name in LINKS]},
    "bindings": {},
}

#: TigerGraph is excluded for the same reason as the single-relation suite:
#: its reverse reachability is decided at DDL time.
BACKENDS = backend_params(
    [
        "neo4j",
        "arango",
        "memgraph",
        "falkordb",
        "postgres",
        "nebula",
        "grafeo",
        "hydradb",
    ]
)


def _manifest(root: Path) -> GraphManifest:
    manifest = GraphManifest.model_validate(MANIFEST)
    bindings = Bindings()
    for resource in manifest.require_ingestion_model().resources:
        connector = FileConnector(regex=f"^{resource.name}\\.csv$", sub_path=root)
        bindings.add_connector(connector)
        bindings.bind_resource(resource.name, connector)
    manifest.bindings = bindings
    manifest.finish_init()
    return manifest


@pytest.fixture(scope="module", params=BACKENDS)
def ingested(request: pytest.FixtureRequest, tmp_path_factory) -> Iterator[Any]:
    flavor = request.param
    root = tmp_path_factory.mktemp(SPACE)
    for name, rows in ROWS.items():
        (root / f"{name}.csv").write_text(rows)

    try:
        config = config_for(flavor, space=SPACE)
    except Exception as error:  # pragma: no cover - environment dependent
        pytest.skip(f"{flavor} config unavailable: {error}")
    try:
        ConnectionManager(connection_config=config).__enter__().close()
    except Exception as error:  # pragma: no cover - environment dependent
        pytest.skip(f"{flavor} unreachable: {error}")

    manifest = _manifest(root)
    engine = GraphEngine(target_db_flavor=config.connection_type)
    engine.define_schema(
        manifest=manifest, target_db_config=config, recreate_schema=True
    )
    engine.ingest(
        manifest=manifest,
        target_db_config=config,
        ingestion_params=IngestionParams(n_cores=1, clear_data=False),
    )

    with ConnectionManager(connection_config=config) as db:
        yield db, manifest

    try:
        with ConnectionManager(connection_config=config) as db:
            db.delete_graph_structure(vertex_types=TYPES, delete_all=False)
    except Exception:
        pass


def reached(container: GraphContainer) -> dict[str, set[str]]:
    """Reached identities by logical type, ignoring backend-internal keys."""
    return {
        vertex_type: {str(doc["key"]) for doc in docs if doc.get("key") is not None}
        for vertex_type, docs in container.vertices.items()
        if docs
    }


@pytest.mark.parametrize(
    "hops,expected",
    [
        (1, {"machine": {"M1"}}),
        (2, {"machine": {"M1"}, "line": {"L1"}}),
        (3, {"machine": {"M1"}, "line": {"L1"}, "product": {"P1"}}),
    ],
)
def test_a_walk_crosses_relation_types(ingested, hops, expected):
    db, manifest = ingested
    container = db.graph_neighbors(
        "work_order",
        "W1",
        hops=hops,
        direction=EdgeDirection.ANY,
        schema=manifest.require_schema(),
    )
    assert reached(container) == expected


def test_a_mapping_key_on_a_declared_property_anchors_the_walk(ingested):
    db, manifest = ingested
    container = db.graph_neighbors(
        "work_order",
        {"key": "W1"},
        hops=1,
        direction=EdgeDirection.ANY,
        schema=manifest.require_schema(),
    )
    assert reached(container) == {"machine": {"M1"}}


def test_a_mapping_key_on_an_undeclared_property_is_refused(ingested):
    """The field name reaches the query text, so it must name a declared key."""
    db, manifest = ingested
    with pytest.raises(ValueError, match="not a key"):
        db.graph_neighbors(
            "work_order",
            {"key` == 1 RETURN 1 //": "W1"},
            hops=1,
            schema=manifest.require_schema(),
        )


def test_the_relation_filter_bounds_the_walk(ingested):
    db, manifest = ingested
    container = db.graph_neighbors(
        "work_order",
        "W1",
        hops=3,
        direction=EdgeDirection.ANY,
        edge_types=["targets", "uses"],
        schema=manifest.require_schema(),
    )
    assert reached(container) == {"machine": {"M1"}, "line": {"L1"}}
