"""Tests for :class:`~graflo.architecture.evolution.ops.ProjectManifestOp`."""

from __future__ import annotations

import pytest

from graflo.architecture.contract.ingestion.steps import EdgeActorConfig
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    EdgeSelector,
    ProjectManifestOp,
    apply_evolution,
)
from graflo.architecture.graph_types import EdgeDirection
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.metadata import GraphMetadata
from graflo.architecture.schema.vertex import Property, Vertex, VertexConfig
from graflo.migrate.io import manifest_hash
from test.architecture.test_manifest_rename import _sample_manifest_payload


def _three_vertex_manifest() -> GraphManifest:
    meta = GraphMetadata(name="three_vertex", version="1.0.0")
    vc = VertexConfig(
        vertices=[
            Vertex(name="a", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="b", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="c", properties=[Property(name="id")], identity=["id"]),
        ],
        force_types={},
    )
    ec = EdgeConfig(
        edges=[
            Edge(source="a", target="b", relation="linked"),
        ]
    )
    schema = Schema(
        metadata=meta, core_schema=CoreSchema(vertex_config=vc, edge_config=ec)
    )
    ingestion = {
        "resources": [
            {"name": "r_a", "pipeline": [{"vertex": "a"}]},
            {"name": "r_b", "pipeline": [{"vertex": "b"}]},
            {"name": "r_c", "pipeline": [{"vertex": "c"}]},
        ],
        "transforms": [],
    }
    return GraphManifest.from_config(
        {"schema": schema.to_dict(skip_defaults=False), "ingestion_model": ingestion}
    )


def _same_relation_two_dyads_manifest() -> GraphManifest:
    meta = GraphMetadata(name="dyads", version="1.0.0")
    vc = VertexConfig(
        vertices=[
            Vertex(name="person", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="company", properties=[Property(name="id")], identity=["id"]),
            Vertex(
                name="department", properties=[Property(name="id")], identity=["id"]
            ),
        ],
        force_types={},
    )
    ec = EdgeConfig(
        edges=[
            Edge(source="person", target="company", relation="works_at"),
            Edge(source="person", target="department", relation="works_at"),
        ]
    )
    schema = Schema(
        metadata=meta, core_schema=CoreSchema(vertex_config=vc, edge_config=ec)
    )
    ingestion = {
        "resources": [
            {
                "name": "links",
                "pipeline": [
                    {
                        "edge": {
                            "from": "person",
                            "to": "company",
                            "relation": "works_at",
                        }
                    },
                    {
                        "edge": {
                            "from": "person",
                            "to": "department",
                            "relation": "works_at",
                        }
                    },
                ],
            }
        ],
        "transforms": [],
    }
    return GraphManifest.from_config(
        {"schema": schema.to_dict(skip_defaults=False), "ingestion_model": ingestion}
    )


def test_project_keep_edges_by_triple() -> None:
    manifest = GraphManifest.from_dict(_sample_manifest_payload())
    manifest.finish_init()
    h_before = manifest_hash(manifest)

    out = apply_evolution(
        manifest,
        [
            ProjectManifestOp(
                keep_vertices=["person", "company"],
                keep_edges=[
                    EdgeSelector(source="person", target="company", relation="works_at")
                ],
            )
        ],
        bump_version=False,
    )

    schema = out.require_schema()
    assert schema.core_schema.vertex_config.vertex_set == {"person", "company"}
    assert [edge.edge_id for edge in schema.core_schema.edge_config.edges] == [
        ("person", "company", "works_at")
    ]
    assert len(schema.db_profile.edge_specs) == 1
    assert schema.db_profile.edge_specs[0].relation == "works_at"

    resource = out.require_ingestion_model().resources[0]
    assert len(resource.pipeline) == 3
    edge_step = resource.pipeline[2]
    assert isinstance(edge_step, EdgeActorConfig)
    assert edge_step.relation == "works_at"
    assert resource.infer_edge_only[0].edge_id == (
        "person",
        "company",
        "works_at",
    )
    assert resource.extra_weights[0].edge.edge_id == (
        "person",
        "company",
        "works_at",
    )
    assert manifest_hash(out) != h_before
    out.finish_init()


def test_project_keep_vertices_induced_prune() -> None:
    manifest = _three_vertex_manifest()
    manifest.finish_init()

    out = apply_evolution(
        manifest,
        [ProjectManifestOp(keep_vertices=["a", "b", "c"])],
        bump_version=False,
    )

    schema = out.require_schema()
    assert schema.core_schema.vertex_config.vertex_set == {"a", "b"}
    assert [edge.relation for edge in schema.core_schema.edge_config.edges] == [
        "linked"
    ]
    resources = out.require_ingestion_model().resources
    assert {resource.name for resource in resources} == {"r_a", "r_b"}


def test_project_same_relation_different_dyads() -> None:
    manifest = _same_relation_two_dyads_manifest()
    manifest.finish_init()

    out = apply_evolution(
        manifest,
        [
            ProjectManifestOp(
                keep_edges=[
                    EdgeSelector(source="person", target="company", relation="works_at")
                ]
            )
        ],
        bump_version=False,
    )

    schema = out.require_schema()
    assert [edge.edge_id for edge in schema.core_schema.edge_config.edges] == [
        ("person", "company", "works_at")
    ]
    pipeline = out.require_ingestion_model().resources[0].pipeline
    assert len(pipeline) == 1
    edge_step = pipeline[0]
    assert isinstance(edge_step, EdgeActorConfig)
    assert edge_step.target == "company"


def test_project_strict_unknown_vertex_raises() -> None:
    manifest = _three_vertex_manifest()
    manifest.finish_init()
    with pytest.raises(ValueError, match="Unknown vertices"):
        apply_evolution(
            manifest,
            [ProjectManifestOp(keep_vertices=["a", "nope"])],
            bump_version=False,
        )


def test_project_strict_unknown_edge_raises() -> None:
    manifest = _three_vertex_manifest()
    manifest.finish_init()
    with pytest.raises(ValueError, match="Unknown edges"):
        apply_evolution(
            manifest,
            [
                ProjectManifestOp(
                    keep_edges=[
                        EdgeSelector(source="a", target="b", relation="missing")
                    ]
                )
            ],
            bump_version=False,
        )


def test_a_projection_leaving_no_resource_drops_the_block() -> None:
    manifest = GraphManifest.from_config(
        {
            "schema": Schema(
                metadata=GraphMetadata(name="solo", version="1.0.0"),
                core_schema=CoreSchema(
                    vertex_config=VertexConfig(
                        vertices=[
                            Vertex(
                                name="only",
                                properties=[Property(name="id")],
                                identity=["id"],
                            )
                        ]
                    ),
                    edge_config=EdgeConfig(edges=[]),
                ),
            ).to_dict(skip_defaults=False),
            "ingestion_model": {
                "resources": [{"name": "r1", "pipeline": [{"vertex": "only"}]}],
                "transforms": [],
            },
        }
    )
    manifest.finish_init()
    out = apply_evolution(
        manifest,
        [ProjectManifestOp(keep_vertices=["only"])],
        bump_version=False,
    )
    assert out.ingestion_model is None


def test_project_keep_resources_filters_bindings() -> None:
    manifest = _three_vertex_manifest()
    manifest.finish_init()

    out = apply_evolution(
        manifest,
        [
            ProjectManifestOp(
                keep_vertices=["a", "b", "c"],
                keep_resources=["r_a"],
            )
        ],
        bump_version=False,
    )

    assert len(out.require_ingestion_model().resources) == 1
    assert out.require_ingestion_model().resources[0].name == "r_a"


def test_project_op_requires_at_least_one_selector() -> None:
    with pytest.raises(ValueError, match="at least one"):
        ProjectManifestOp()


def _neighborhood_manifest() -> GraphManifest:
    """A hub with two mutually-linked neighbours and one type two hops out.

    ``hub`` reaches ``left`` and ``right`` in one hop; ``left`` and ``right`` are
    linked to each other, which is the edge a breadth-first tree would drop and an
    induced slice must keep. ``far`` sits one hop beyond ``right``.
    """
    meta = GraphMetadata(name="neighborhood", version="1.0.0")
    vc = VertexConfig(
        vertices=[
            Vertex(name=name, properties=[Property(name="id")], identity=["id"])
            for name in ("hub", "left", "right", "far")
        ],
        force_types={},
    )
    ec = EdgeConfig(
        edges=[
            Edge(source="hub", target="left", relation="hl"),
            Edge(source="hub", target="right", relation="hr"),
            Edge(source="left", target="right", relation="lr"),
            Edge(source="right", target="far", relation="rf"),
        ]
    )
    schema = Schema(
        metadata=meta, core_schema=CoreSchema(vertex_config=vc, edge_config=ec)
    )
    ingestion = {
        "resources": [
            {"name": f"r_{name}", "pipeline": [{"vertex": name}]}
            for name in ("hub", "left", "right", "far")
        ],
        "transforms": [],
    }
    return GraphManifest.from_config(
        {"schema": schema.to_dict(skip_defaults=False), "ingestion_model": ingestion}
    )


def _project(manifest: GraphManifest, **kwargs) -> GraphManifest:
    return apply_evolution(manifest, [ProjectManifestOp(**kwargs)], bump_version=False)


def _surviving(manifest: GraphManifest) -> tuple[set[str], set]:
    schema = manifest.require_schema()
    return (
        schema.core_schema.vertex_config.vertex_set,
        {edge.edge_id for edge in schema.core_schema.edge_config.edges},
    )


def test_project_depth_zero_is_the_literal_selection() -> None:
    """The default leaves the flat behaviour exactly as it was."""
    manifest = _neighborhood_manifest()
    manifest.finish_init()

    vertices, edges = _surviving(_project(manifest, keep_vertices=["hub", "left"]))
    assert vertices == {"hub", "left"}
    assert edges == {("hub", "left", "hl")}


def test_project_depth_one_keeps_the_induced_ball() -> None:
    """`left--right` survives although no walk needed it to reach either type."""
    manifest = _neighborhood_manifest()
    manifest.finish_init()

    out = _project(manifest, keep_vertices=["hub"], depth=1)
    vertices, edges = _surviving(out)
    assert vertices == {"hub", "left", "right"}
    assert edges == {
        ("hub", "left", "hl"),
        ("hub", "right", "hr"),
        ("left", "right", "lr"),
    }
    assert {r.name for r in out.require_ingestion_model().resources} == {
        "r_hub",
        "r_left",
        "r_right",
    }
    out.finish_init()


def test_project_depth_two_reaches_further() -> None:
    manifest = _neighborhood_manifest()
    manifest.finish_init()

    vertices, _ = _surviving(_project(manifest, keep_vertices=["hub"], depth=2))
    assert vertices == {"hub", "left", "right", "far"}


def test_project_depth_honours_direction() -> None:
    """OUT from `right` reaches only `far`; ANY also reaches `hub` and `left`."""
    manifest = _neighborhood_manifest()
    manifest.finish_init()

    out_only, _ = _surviving(
        _project(
            manifest, keep_vertices=["right"], depth=1, direction=EdgeDirection.OUT
        )
    )
    assert out_only == {"right", "far"}

    either, _ = _surviving(_project(manifest, keep_vertices=["right"], depth=1))
    assert either == {"right", "far", "hub", "left"}


def test_project_depth_is_bounded_by_keep_edges() -> None:
    """`keep_edges` restricts the walk, so `left` is never reached."""
    manifest = _neighborhood_manifest()
    manifest.finish_init()

    vertices, edges = _surviving(
        _project(
            manifest,
            keep_vertices=["hub"],
            depth=2,
            keep_edges=[
                EdgeSelector(source="hub", target="right", relation="hr"),
                EdgeSelector(source="right", target="far", relation="rf"),
            ],
        )
    )
    assert vertices == {"hub", "right", "far"}
    assert edges == {("hub", "right", "hr"), ("right", "far", "rf")}


def test_project_depth_still_prunes_an_isolated_seed() -> None:
    """`induced_prune` is unchanged by depth: `c` has no edges, so it goes."""
    manifest = _three_vertex_manifest()
    manifest.finish_init()

    vertices, _ = _surviving(_project(manifest, keep_vertices=["a", "b", "c"], depth=1))
    assert vertices == {"a", "b"}


def test_project_depth_ignores_unknown_seeds_when_not_strict() -> None:
    manifest = _neighborhood_manifest()
    manifest.finish_init()

    vertices, _ = _surviving(
        _project(manifest, keep_vertices=["hub", "nope"], depth=1, strict=False)
    )
    assert vertices == {"hub", "left", "right"}


def test_project_depth_requires_keep_vertices() -> None:
    with pytest.raises(ValueError, match="depth > 0 requires keep_vertices"):
        ProjectManifestOp(
            keep_edges=[EdgeSelector(source="hub", target="left", relation="hl")],
            depth=1,
        )


def test_project_depth_rejects_negative() -> None:
    with pytest.raises(ValueError):
        ProjectManifestOp(keep_vertices=["hub"], depth=-1)
