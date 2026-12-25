"""Merging maintained manifests: both sides maintained, one writer per element, marks agreed."""

from __future__ import annotations

import copy
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.contract.origins import origins
from graflo.architecture.evolution.merge import merge_manifests
from graflo.architecture.evolution.merge_core import (
    EdgeMergeError,
    VertexMergeError,
    merge_edge_pair,
    merge_vertex_models,
)
from graflo.architecture.evolution.merge_errors import MergeAggregateError
from graflo.architecture.evolution.ops.merge import MergeManifestsOp
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import Vertex
from test.architecture.test_aggregate_lift import _config as _library_config
from test.hq.test_aggregate_parts import (
    CONFIG,
    alternatives_config,
    every_writer_config,
)

UNION = MergeManifestsOp(name_conflict="union_right")


def _load(config: dict[str, Any]) -> GraphManifest:
    manifest = GraphManifest.from_config(copy.deepcopy(config))
    manifest.finish_init()
    return manifest


def _works() -> dict[str, Any]:
    config = copy.deepcopy(CONFIG)
    config["ingestion_model"]["resources"] = config["ingestion_model"]["resources"][:1]
    return config


def _metrics(*group: str) -> dict[str, Any]:
    """Work with only the metrics resource, writing ``cited_by`` and *group*."""
    config = copy.deepcopy(CONFIG)
    core = config["schema"]["core_schema"]
    core["vertex_config"]["vertices"] = core["vertex_config"]["vertices"][:1]
    core["edge_config"]["edges"] = []
    config["schema"]["metadata"]["name"] = "metrics"
    metrics = config["ingestion_model"]["resources"][1]
    metrics["pipeline"][0]["from"].update({name: name for name in group})
    metrics["aggregate"]["defines"][0]["properties"] += list(group)
    config["ingestion_model"]["resources"] = [metrics]
    return config


def test_two_maintained_manifests_merge_into_one() -> None:
    merged = merge_manifests(_load(_works()), _load(_metrics()), UNION)
    merged.finish_init()

    assert merged.maintained
    assert origins(merged).vertices["Work"].writers == {
        "metrics": ["cited_by"],
        "works": ["title", "year"],
    }


def test_a_maintained_and_a_plain_manifest_are_refused() -> None:
    with pytest.raises(MergeAggregateError, match="right manifest is plain") as caught:
        merge_manifests(_load(_works()), _load(_library_config()), UNION)

    assert caught.value.check == "maintained-disagreement"


def test_a_property_written_on_both_sides_is_refused() -> None:
    with pytest.raises(MergeAggregateError, match=r"Work\.title") as caught:
        merge_manifests(_load(_works()), _load(_metrics("title")), UNION)

    assert caught.value.check == "two-writers"
    assert caught.value.subjects == ("left:Work.title", "right:Work.title")


def _side(kept: str, *, alternative: bool = True) -> GraphManifest:
    """The library with *kept* of its two alternative writers, and no metrics."""
    config = alternatives_config()
    model = config["ingestion_model"]
    model["resources"] = [r for r in model["resources"] if r["name"] == kept]
    if not alternative:
        del model["resources"][0]["aggregate"]["defines"][0]["alternative"]
    return _load(config)


def test_alternative_writers_on_the_two_sides_merge() -> None:
    merged = merge_manifests(_side("works"), _side("imports"), UNION)
    merged.finish_init()

    found = origins(merged)
    assert found.vertices["Work"].alternatives == ["imports", "works"]
    located = found.edge(("Work", "Location", "LOCATED_AT"))
    assert located is not None and located.writers == ["imports", "works"]


def test_a_side_whose_writer_is_no_alternative_is_refused() -> None:
    with pytest.raises(MergeAggregateError, match="alternative in both") as caught:
        merge_manifests(_side("works"), _side("imports", alternative=False), UNION)

    assert caught.value.subjects == ("left:Work.title", "right:Work.title")


def test_an_edge_root_written_on_both_sides_is_refused() -> None:
    right = every_writer_config()
    for resource in right["ingestion_model"]["resources"]:
        if resource["name"] == "citations":
            resource["name"] = "cited"

    with pytest.raises(MergeAggregateError, match="Work-CITES-Work"):
        merge_manifests(_load(every_writer_config()), _load(right), UNION)


def test_marks_are_carried_through_a_merge() -> None:
    config = every_writer_config()
    merged = merge_manifests(_load(config), _load(config), UNION)
    merged.finish_init()

    vc = merged.require_schema().core_schema.vertex_config
    assert vc["Location"].member_of is not None
    assert vc["Topic"].derived
    (landing,) = merged.require_ingestion_model().container_writers
    assert landing.aggregate.root_types == ["SourceRecord"]


def test_one_container_writer_declared_differently_on_two_sides_is_refused() -> None:
    right = every_writer_config()
    (landing,) = right["ingestion_model"]["container_writers"]
    landing["aggregate"]["defines"][0]["properties"] = []

    with pytest.raises(ValueError, match="landing"):
        merge_manifests(_load(every_writer_config()), _load(right), UNION)


def test_vertices_disagreeing_on_a_mark_are_refused() -> None:
    plain = Vertex(name="Topic", properties=["name"], identity=["name"])
    derived = plain.model_copy(update={"derived": True})

    with pytest.raises(VertexMergeError) as caught:
        merge_vertex_models([plain, derived], "Topic")

    assert caught.value.check == "mark-disagreement"


def test_edges_disagreeing_on_derived_are_refused() -> None:
    edge = Edge(source="Work", target="Topic", relation="HAS_TOPIC")

    with pytest.raises(EdgeMergeError) as caught:
        merge_edge_pair(edge, edge.model_copy(update={"derived": True}))

    assert caught.value.check == "mark-disagreement"
