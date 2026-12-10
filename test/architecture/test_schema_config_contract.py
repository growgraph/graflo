import pytest

from graflo.architecture.contract.ingestion.steps import EdgeActorConfig
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema import Schema


def _minimal_graph() -> dict:
    return {
        "vertex_config": {
            "vertices": [{"name": "person", "properties": ["id"], "identity": ["id"]}]
        },
        "edge_config": {"edges": []},
    }


def test_manifest_requires_nested_schema_block():
    cfg = {
        "metadata": {"name": "kg"},
        "core_schema": _minimal_graph(),
    }
    with pytest.raises(ValueError):
        GraphManifest.from_config(cfg)


def test_manifest_requires_at_least_one_block():
    with pytest.raises(ValueError, match="GraphManifest requires at least one block"):
        GraphManifest.from_config({})


def test_manifest_accepts_nested_schema_and_ingestion():
    cfg = {
        "schema": {"metadata": {"name": "kg"}, "core_schema": _minimal_graph()},
        "ingestion_model": {
            "resources": [{"name": "r", "pipeline": [{"vertex": "person"}]}]
        },
    }
    manifest = GraphManifest.from_config(cfg)
    assert manifest.graph_schema is not None
    assert manifest.ingestion_model is not None


def test_an_ingestion_block_holding_nothing_loads_as_no_block():
    cfg = {
        "schema": {"metadata": {"name": "kg"}, "core_schema": _minimal_graph()},
        "ingestion_model": {"resources": [], "transforms": []},
    }
    assert GraphManifest.from_config(cfg).ingestion_model is None


def test_manifest_accepts_ingestion_transform_list():
    cfg = {
        "schema": {"metadata": {"name": "kg"}, "core_schema": _minimal_graph()},
        "ingestion_model": {
            "resources": [],
            "transforms": [
                {
                    "name": "normalize_id",
                    "foo": "split_keep_part",
                    "module": "graflo.util.transform",
                    "input": ["id"],
                    "output": ["_key"],
                    "params": {"sep": "/", "keep": -1},
                }
            ],
        },
    }
    manifest = GraphManifest.from_config(cfg)
    assert manifest.ingestion_model is not None
    assert len(manifest.ingestion_model.transforms) == 1


def test_manifest_rejects_ingestion_transform_without_name():
    cfg = {
        "schema": {"metadata": {"name": "kg"}, "core_schema": _minimal_graph()},
        "ingestion_model": {
            "resources": [],
            "transforms": [
                {
                    "foo": "split_keep_part",
                    "module": "graflo.util.transform",
                    "input": ["id"],
                    "output": ["_key"],
                }
            ],
        },
    }
    with pytest.raises(ValueError, match="must define a non-empty name"):
        GraphManifest.from_config(cfg)


def test_manifest_rejects_duplicate_ingestion_transform_names():
    cfg = {
        "schema": {"metadata": {"name": "kg"}, "core_schema": _minimal_graph()},
        "ingestion_model": {
            "resources": [],
            "transforms": [
                {
                    "name": "normalize_id",
                    "foo": "split_keep_part",
                    "module": "graflo.util.transform",
                    "input": ["id"],
                    "output": ["_key"],
                },
                {
                    "name": "normalize_id",
                    "foo": "split_keep_part",
                    "module": "graflo.util.transform",
                    "input": ["other_id"],
                    "output": ["_key"],
                },
            ],
        },
    }
    with pytest.raises(ValueError, match="Duplicate ingestion transform names found"):
        GraphManifest.from_config(cfg)


def test_schema_rejects_edges_with_undefined_vertices():
    with pytest.raises(
        ValueError,
        match=r"edge_config references undefined vertices: \['company', 'person'\]",
    ) as exc_info:
        Schema.model_validate(
            {
                "metadata": {"name": "kg"},
                "core_schema": {
                    "vertex_config": {
                        "vertices": [
                            {"name": "user", "properties": ["id"], "identity": ["id"]},
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {"source": "user", "target": "person"},
                            {"source": "company", "target": "user"},
                        ]
                    },
                },
            }
        )

    # Error details should include currently declared vertices for easier debugging.
    assert "Declared vertices: ['user']" in str(exc_info.value)


def test_edge_actor_requires_source():
    """EdgeActorConfig rejects a step with no source or source_type_field."""
    with pytest.raises(
        ValueError,
        match="edge step requires 'from' \\(source\\), source_role, or source_type_field",
    ):
        EdgeActorConfig.model_validate(
            {
                "type": "edge",
                "to": "institution",
            }
        )


def test_edge_step_properties_and_weights_load_as_models():
    step = EdgeActorConfig.model_validate(
        {
            "type": "edge",
            "from": "person",
            "to": "team",
            "properties": ["since", {"name": "role", "type": "STRING"}],
            "vertex_weights": [{"name": "person", "fields": ["id"]}],
        }
    )
    assert [p.name for p in step.properties] == ["since", "role"]
    assert step.vertex_weights[0].fields == ["id"]


@pytest.mark.parametrize(
    "bad",
    [
        {"properties": [{"type": "STRING"}]},
        {"properties": [{"name": "since", "kind": "date"}]},
        {"vertex_weights": [{"name": "person", "feilds": ["id"]}]},
    ],
    ids=["property without name", "unknown property key", "unknown weight key"],
)
def test_a_malformed_edge_step_entry_is_refused_at_load(bad: dict):
    with pytest.raises(ValueError):
        EdgeActorConfig.model_validate(
            {"type": "edge", "from": "person", "to": "team", **bad}
        )
