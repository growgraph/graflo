"""Each runtime copies only the edges its resource can touch.

The reference is the full copy every runtime used to take. The scoped copy must
agree with it on every edge between vertices the resource can produce, on the
edge derivation, on what inference may write, and on the schema a manifest
leaves behind; it differs only by leaving out edges with an endpoint the
resource never produces.
"""

from __future__ import annotations

import contextlib
from pathlib import Path
from typing import Any
from unittest import mock

import pytest
import yaml
from hypothesis import HealthCheck, given, settings

import graflo.architecture.pipeline.runtime.resource as runtime_module
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.pipeline.runtime.resource import (
    ResourceRuntime,
    filter_vertex_config_for_resource,
)
from graflo.architecture.schema.edge import EdgeConfig
from graflo.architecture.schema.vertex import VertexConfig
from test.architecture.test_evolution_laws import manifests

EXAMPLES = Path(__file__).resolve().parents[2] / "examples"


def _full_copy(edge_config: EdgeConfig, vertex_names: set[str]) -> EdgeConfig:
    return EdgeConfig.model_validate(edge_config.to_dict(skip_defaults=False))


def _example_payloads() -> list[tuple[str, dict[str, Any]]]:
    found = []
    for path in sorted(EXAMPLES.glob("**/*.yaml")):
        data = yaml.safe_load(path.read_text())
        if isinstance(data, dict) and "schema" in data and "ingestion_model" in data:
            found.append((str(path.relative_to(EXAMPLES)), data))
    return found


EXAMPLE_PAYLOADS = _example_payloads()


def _built(payload: dict[str, Any], *, scoped: bool) -> GraphManifest | None:
    manifest = GraphManifest.from_dict(payload)
    patch = (
        contextlib.nullcontext()
        if scoped
        else mock.patch.object(runtime_module, "edge_config_for_resource", _full_copy)
    )
    with patch:
        try:
            manifest.finish_init()
        except (ValueError, TypeError, ImportError):
            return None
    return manifest


def _edges(edge_config: EdgeConfig) -> dict[Any, dict[str, Any]]:
    return {eid: edge.to_dict(skip_defaults=False) for eid, edge in edge_config.items()}


def _assert_runtime_parity(full: ResourceRuntime, scoped: ResourceRuntime) -> None:
    reach = scoped.collect_vertex_names()
    full_edges, scoped_edges = _edges(full.edge_config), _edges(scoped.edge_config)
    assert set(scoped_edges) <= set(full_edges)
    for eid in set(full_edges) - set(scoped_edges):
        assert not {eid[0], eid[1]} <= reach, f"in-scope edge {eid} not copied"
    for eid, edge in scoped_edges.items():
        assert edge == full_edges[eid], f"edge {eid} differs"
    assert scoped.edge_config.inverses == full.edge_config.inverses
    assert scoped.edge_config.symmetric == full.edge_config.symmetric
    assert scoped.vertex_config.to_dict() == full.vertex_config.to_dict()
    assert vars(scoped.edge_derivation) == vars(full.edge_derivation)
    assert scoped.attached_selectors == full.attached_selectors
    assert scoped.has_dynamic_edge_steps == full.has_dynamic_edge_steps
    inferable_full = full.root.__dict__["_inferable_edge_ids"]
    inferable_scoped = scoped.root.__dict__["_inferable_edge_ids"]
    assert inferable_scoped == inferable_full & set(scoped_edges)


def _check(payload: dict[str, Any]) -> bool:
    full = _built(payload, scoped=False)
    scoped = _built(payload, scoped=True)
    assert (full is None) == (scoped is None), "one copy refused, the other not"
    if full is None or scoped is None:
        return False
    assert scoped.to_dict() == full.to_dict(), "schema after init differs"
    assert full.ingestion_model is not None
    assert scoped.ingestion_model is not None
    for resource in full.ingestion_model.resources:
        _assert_runtime_parity(
            full.ingestion_model.fetch_resource(resource.name),
            scoped.ingestion_model.fetch_resource(resource.name),
        )
    return True


@pytest.mark.parametrize(
    "payload", [p for _, p in EXAMPLE_PAYLOADS], ids=[n for n, _ in EXAMPLE_PAYLOADS]
)
def test_examples_scoped_copy_matches_full_copy(payload):
    if not _check(payload):
        pytest.skip("manifest does not initialise offline")


@settings(
    max_examples=150,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
)
@given(manifests())
def test_generated_scoped_copy_matches_full_copy(manifest):
    if manifest.ingestion_model is None or manifest.graph_schema is None:
        return
    _check(manifest.to_dict(skip_defaults=False))


def test_runtime_copies_only_edges_in_reach():
    payload = {
        "schema": {
            "metadata": {"name": "scope"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {"name": n, "properties": ["id"], "identity": ["id"]}
                        for n in ("a", "b", "c")
                    ]
                },
                "edge_config": {
                    "edges": [
                        {"source": "a", "target": "b"},
                        {"source": "b", "target": "c"},
                    ]
                },
            },
        },
        "ingestion_model": {
            "resources": [
                {
                    "name": "ab",
                    "pipeline": [
                        {"vertex": "a", "from": {"id": "a"}},
                        {"vertex": "b", "from": {"id": "b"}},
                    ],
                }
            ]
        },
    }
    manifest = GraphManifest.from_dict(payload)
    manifest.finish_init()
    assert manifest.ingestion_model is not None
    runtime = manifest.ingestion_model.fetch_resource("ab")
    assert [eid[:2] for eid, _ in runtime.edge_config.items()] == [("a", "b")]
    assert _check(payload)


def test_a_runtime_keeps_its_vertices_in_declaration_order() -> None:
    names = ["delta", "alpha", "echo", "bravo", "charlie"]
    declared = VertexConfig.from_dict(
        {
            "vertices": [
                {"name": name, "properties": ["id"], "identity": ["id"]}
                for name in names
            ],
            "force_types": {"echo": ["id"], "bravo": ["id"]},
        }
    )
    scoped = filter_vertex_config_for_resource(
        declared,
        resource_vertex_names={"alpha", "charlie", "delta", "echo", "undeclared"},
        allowed_vertex_names={"alpha", "charlie", "echo", "bravo"},
    )
    assert [v.name for v in scoped.vertices] == ["alpha", "echo", "charlie"]
    assert scoped.force_types == {"echo": ["id"]}
