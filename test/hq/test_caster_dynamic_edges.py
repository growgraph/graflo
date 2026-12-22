"""A run with ``dynamic_edges`` declares what its pipelines emit on its own schema copy."""

from __future__ import annotations

from pathlib import Path

import pytest

from graflo.architecture.contract.bindings import Bindings
from graflo.architecture.contract.manifest import GraphManifest
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.hq.caster import Caster
from graflo.hq.ingestion_parameters import IngestionParams

EMITTED = ("b", "a", None)


def _manifest() -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "t"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {"name": "a", "properties": ["x"], "identity": ["x"]},
                            {"name": "b", "properties": ["z"], "identity": ["z"]},
                        ]
                    },
                    "edge_config": {"edges": [{"source": "a", "target": "b"}]},
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "r",
                        "pipeline": [
                            {"vertex": "a"},
                            {"vertex": "b"},
                            {"edge": {"from": "b", "to": "a"}},
                        ],
                    }
                ]
            },
        }
    )
    # The emitted edge is deliberately undeclared: the run declares it on request.
    manifest.finish_init(strict_references=False)
    return manifest


@pytest.mark.parametrize("dynamic", [True, False])
def test_a_run_declares_the_emitted_edges_only_when_asked(
    tmp_path: Path, dynamic: bool
) -> None:
    manifest = _manifest()
    params = IngestionParams(dynamic_edges=dynamic, strict_references=False)
    caster = Caster(
        manifest.require_schema(),
        manifest.require_ingestion_model(),
        ingestion_params=params,
    )

    caster.validate_run(GraphTablesConfig(root=tmp_path), Bindings(), params)

    assert (EMITTED in caster.schema.core_schema.edge_config) is dynamic
    assert caster.ingestion_model.undeclared_pipeline_edges(
        caster.schema.core_schema
    ) == ([] if dynamic else manifest.undeclared_pipeline_edges())
    assert EMITTED not in manifest.require_schema().core_schema.edge_config
