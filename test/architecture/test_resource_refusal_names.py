"""A step refusing while its resource initialises names that resource."""

from __future__ import annotations

import pytest
from pydantic import BaseModel, ValidationError

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.pipeline.runtime import resource as runtime_resource


class _Step(BaseModel):
    n: int


def test_a_step_model_refusing_at_init_names_its_resource(monkeypatch) -> None:
    def refuse(self, init_ctx) -> None:
        _Step.model_validate({"n": "x"})

    monkeypatch.setattr(runtime_resource.ActorWrapper, "finish_init", refuse)
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "t"},
                "graph": {
                    "vertex_config": {
                        "vertices": [{"name": "a", "properties": ["id"]}]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [{"name": "orders", "pipeline": [{"vertex": "a"}]}]
            },
        }
    )
    with pytest.raises(ValidationError) as info:
        manifest.finish_init()
    assert "in resource 'orders'" in info.value.__notes__
    assert info.value.errors()[0]["loc"] == ("n",)
