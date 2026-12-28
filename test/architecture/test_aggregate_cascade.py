"""Evolving a maintained manifest: its declarations follow what its resources write.

After an op, each block's property groups, member edges and edge roots, and the
member marks of ``hash`` and ``blank`` types, are read again from the ingestion
model; the author's choices are kept. The differ expresses changes of marks,
natural member marks and choices with the aggregate ops.
"""

from __future__ import annotations

import copy
from typing import Any

import pytest

from graflo.architecture.contract.ingestion.aggregate import AggregateChoices
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution, invert_ops
from graflo.architecture.evolution.aspects import LiftSpec, plan_lift
from graflo.architecture.evolution.autogenerate import diff_manifests_verified
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.architecture.evolution.ops import (
    AddVertexPropertiesOp,
    EdgeMarks,
    RenameEdgePropertiesOp,
    ReplaceResourcesOp,
    SetMaintainedOp,
    SetTypeMarksOp,
    VertexMarks,
)
from graflo.architecture.refusal import OpRefusal
from test.architecture.test_aggregate_lift import (
    SPEC,
    _block,
    _config,
    _lifted,
    _lifted_config,
    _manifest,
    _resource,
)


def _resources(manifest: GraphManifest, *names: str) -> list[dict[str, Any]]:
    model = manifest.require_ingestion_model()
    return [
        copy.deepcopy(r.to_dict())
        for name in names
        for r in model.resources
        if r.name == name
    ]


def _moved_title() -> ReplaceResourcesOp:
    """``title`` moves from the works file to the authorship rows."""
    works, authorship = _resources(_lifted(), "works", "authorship")
    works["pipeline"][0] = {"vertex": "Work", "keep_properties": ["id", "year"]}
    authorship["pipeline"][1] = {
        "vertex": "Work",
        "from": {"id": "work_id", "title": "work_title"},
    }
    return ReplaceResourcesOp.model_validate({"resources": [works, authorship]})


def _with_topic(*, derived: bool) -> GraphManifest:
    config = _lifted_config()
    config["schema"]["core_schema"]["vertex_config"]["vertices"].append(
        {
            "name": "Topic",
            "properties": ["tid"],
            "identity": ["tid"],
            "derived": derived,
        }
    )
    return _manifest(config)


# ── the cascade ────────────────────────────────────────────────────────────


def test_a_property_added_to_a_type_written_by_name_joins_its_group() -> None:
    out = apply_evolution(
        _lifted(),
        [AddVertexPropertiesOp(additions={"Work": ["abstract"]})],
        bump_version=False,
    )
    works = _block(out, "works")
    assert works.vertex_roots[0].properties == ["abstract", "title", "year"]
    assert (works.deleted, works.version) == ("withdrawn", "updated_at")
    assert _block(out, "authorship") == _block(_lifted(), "authorship")


def test_moving_a_property_to_another_resource_is_one_replace_resources() -> None:
    out = apply_evolution(_lifted(), [_moved_title()], bump_version=False)
    groups = {
        (name, root.type): root.properties
        for name in ("works", "authorship")
        for root in _block(out, name).vertex_roots
    }
    assert groups == {
        ("works", "Work"): ["year"],
        ("authorship", "Author"): ["name"],
        ("authorship", "Work"): ["title"],
    }


def test_an_edge_root_stays_one_when_its_resource_gains_a_vertex_root() -> None:
    config = _config()
    config["schema"]["graph"]["vertex_config"]["vertices"].append(
        {"name": "Reviewer", "properties": ["rid", "name"], "identity": ["rid"]}
    )
    reviewed = {"source": "Reviewer", "target": "Work", "relation": "REVIEWED"}
    config["schema"]["graph"]["edge_config"]["edges"].append(dict(reviewed))
    reviews = {
        "name": "reviews",
        "pipeline": [
            {
                "vertex": "Reviewer",
                "from": {"rid": "rid"},
                "extraction_scope": "mapped_only",
            },
            {
                "vertex": "Work",
                "from": {"id": "work_id"},
                "extraction_scope": "mapped_only",
            },
        ],
    }
    config["ingestion_model"]["resources"].append(reviews)
    plain = _manifest(config)
    lifted = apply_evolution(plain, plan_lift(plain, SPEC, aspects=["aggregate"]))
    assert [r.edge_id for r in _block(lifted, "reviews").edge_roots] == [
        ("Reviewer", "Work", "REVIEWED")
    ]

    (gained,) = _resources(lifted, "reviews")
    gained["pipeline"][0]["from"]["name"] = "name"
    out = apply_evolution(
        lifted,
        [ReplaceResourcesOp.model_validate({"resources": [gained]})],
        bump_version=False,
    )

    block = _block(out, "reviews")
    assert [(r.type, r.properties) for r in block.vertex_roots] == [
        ("Reviewer", ["name"])
    ]
    assert [r.edge_id for r in block.edge_roots] == [("Reviewer", "Work", "REVIEWED")]
    assert block.edges == []


def test_an_op_giving_one_property_two_writers_is_refused() -> None:
    (authorship,) = _moved_title().resources[1:]
    op = ReplaceResourcesOp(resources=[authorship])
    with pytest.raises(OpRefusal, match="Work.title is written by") as raised:
        apply_evolution(_lifted(), [op], bump_version=False)
    assert raised.value.check == "invalid-result"


def test_an_op_that_changes_nothing_a_block_places_keeps_the_block() -> None:
    lifted = _lifted()
    out = apply_evolution(
        lifted,
        [AddVertexPropertiesOp(additions={"Author": ["orcid"]})],
        bump_version=False,
    )
    assert _block(out, "works") == _block(lifted, "works")
    assert _block(out, "citations") == _block(lifted, "citations")


AFFILIATED = {"source": "Author", "target": "Institution", "relation": "AFFILIATED"}


def _affiliations() -> GraphManifest:
    """Rows naming a work, an author and an institution: the edge joins two
    references and belongs to the work through its ``work`` property."""
    manifest = _manifest(
        {
            "schema": {
                "metadata": {"name": "affiliations"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Work",
                                "properties": ["id", "venue"],
                                "identity": ["id"],
                            },
                            {
                                "name": "Author",
                                "properties": ["aid"],
                                "identity": ["aid"],
                            },
                            {
                                "name": "Institution",
                                "properties": ["iid"],
                                "identity": ["iid"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {
                                **AFFILIATED,
                                "properties": ["work"],
                                "identities": [["source", "target", "work"]],
                            }
                        ]
                    },
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "affiliations",
                        "infer_edges": False,
                        "pipeline": [
                            {
                                "vertex": "Work",
                                "from": {"id": "work", "venue": "venue"},
                            },
                            {"vertex": "Author", "from": {"aid": "aid"}},
                            {"vertex": "Institution", "from": {"iid": "iid"}},
                            {
                                "edge": {
                                    "from": "Author",
                                    "to": "Institution",
                                    "relation": "AFFILIATED",
                                    "properties": ["work"],
                                }
                            },
                        ],
                    }
                ]
            },
        }
    )
    spec = LiftSpec(
        aggregate={
            "affiliations": AggregateChoices.model_validate(
                {"owner_properties": [{**AFFILIATED, "owner_property": "work"}]}
            )
        }
    )
    return apply_evolution(manifest, plan_lift(manifest, spec, aspects=["aggregate"]))


def test_an_edge_property_rename_reaches_owner_property() -> None:
    out = apply_evolution(
        _affiliations(),
        [RenameEdgePropertiesOp(renames={"AFFILIATED": {"work": "paper"}})],
        bump_version=False,
    )
    (edge,) = _block(out, "affiliations").edges
    assert (edge.relation, edge.owner_property) == ("AFFILIATED", "paper")


# ── the marks ──────────────────────────────────────────────────────────────


def test_marking_a_type_and_its_edge_derived_takes_them_out_of_the_block() -> None:
    op = SetTypeMarksOp(
        vertices={"Author": VertexMarks(derived=True)},
        edges=[
            EdgeMarks(source="Author", target="Work", relation="AUTHORED", derived=True)
        ],
    )
    lifted = _lifted()
    out = apply_evolution(lifted, [op], bump_version=False)
    authorship = _block(out, "authorship")
    assert authorship.root_types == ["Work"]
    assert authorship.edges == []

    undo, blockers = invert_ops([op], manifest=lifted)
    assert not blockers
    restored = apply_evolution(out, undo, bump_version=False)
    assert manifest_hash(restored) == manifest_hash(lifted)


def test_marking_a_type_derived_leaves_its_edge_with_the_writer() -> None:
    op = SetTypeMarksOp(vertices={"Author": VertexMarks(derived=True)})
    out = apply_evolution(_lifted(), [op], bump_version=False)
    authorship = _block(out, "authorship")
    # Both of its ends are references now, so the edge is its root.
    assert [e.edge_id for e in authorship.edge_roots] == [
        ("Author", "Work", "AUTHORED")
    ]


def test_the_marks_ops_refuse_a_plain_manifest() -> None:
    op = SetTypeMarksOp(vertices={"Work": VertexMarks(derived=True)})
    with pytest.raises(OpRefusal, match="edits a maintained manifest"):
        apply_evolution(_manifest(), [op], bump_version=False)


def test_set_type_marks_names_a_type() -> None:
    with pytest.raises(ValueError, match="name at least one"):
        SetTypeMarksOp()


# ── the differ ─────────────────────────────────────────────────────────────


def _diff(base: GraphManifest, target: GraphManifest) -> list[Any]:
    ops, warnings = diff_manifests_verified(base, target)
    assert not warnings
    return ops


def test_a_changed_choice_is_one_set_resource_aggregates() -> None:
    config = _lifted_config()
    _resource(config, "works")["aggregate"]["version"] = "rev"
    ops = _diff(_lifted(), _manifest(config))
    assert [op.op for op in ops] == ["set_resource_aggregates"]


def test_a_changed_mark_is_one_set_type_marks() -> None:
    ops = _diff(_with_topic(derived=False), _with_topic(derived=True))
    assert [op.op for op in ops] == ["set_type_marks"]


def test_a_moved_property_is_one_replace_resources() -> None:
    moved = apply_evolution(_lifted(), [_moved_title()], bump_version=False)
    assert [op.op for op in _diff(_lifted(), moved)] == ["replace_resources"]


def test_making_a_manifest_maintained_ends_with_one_set_maintained() -> None:
    ops = _diff(_manifest(), _with_topic(derived=True))
    last = ops[-1]
    assert isinstance(last, SetMaintainedOp) and last.maintained
    assert set(last.marks.vertices) == {"Topic"}
    assert sum(isinstance(op, SetMaintainedOp) for op in ops) == 1


def test_making_a_manifest_plain_starts_with_set_maintained() -> None:
    ops = _diff(_with_topic(derived=True), _manifest())
    assert ops[0] == SetMaintainedOp(maintained=False)


def test_an_op_that_changes_no_declaration_builds_and_infers_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Per op one runtime build and one inference, plus one of each per batch."""
    import graflo.architecture.contract.aggregate_inference as inference
    from graflo.architecture.contract.ingestion.model import IngestionModel
    from graflo.architecture.evolution.ops import SetVertexDescriptionsOp

    lifted = _lifted()
    counts = {"builds": 0, "inferences": 0}
    build, infer = IngestionModel._build_runtimes, inference.infer_aggregates

    def counted_build(self: IngestionModel, *args: Any, **kwargs: Any) -> Any:
        counts["builds"] += 1
        return build(self, *args, **kwargs)

    def counted_infer(*args: Any, **kwargs: Any) -> Any:
        counts["inferences"] += 1
        return infer(*args, **kwargs)

    monkeypatch.setattr(IngestionModel, "_build_runtimes", counted_build)
    monkeypatch.setattr(inference, "infer_aggregates", counted_infer)
    apply_evolution(
        lifted,
        [
            SetVertexDescriptionsOp(descriptions={"Work": "a work"}),
            SetVertexDescriptionsOp(descriptions={"Author": "an author"}),
        ],
        bump_version=False,
    )

    assert counts == {"builds": 3, "inferences": 3}


def _claims(via: str) -> GraphManifest:
    """A container writer's root; the minted ``Claim`` is its member through *via*."""
    return _manifest(
        {
            "maintained": True,
            "schema": {
                "metadata": {"name": "claims", "version": "1.0.0"},
                "core_schema": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "SourceRecord",
                                "properties": ["uid"],
                                "identity": ["uid"],
                            },
                            {
                                "name": "Claim",
                                "properties": [{"name": "text", "type": "STRING"}],
                                "hash_identity_properties": ["text"],
                                "member_of": {
                                    "type": "SourceRecord",
                                    "via": {
                                        "source": "Claim",
                                        "target": "SourceRecord",
                                        "relation": via,
                                    },
                                },
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {"source": "Claim", "target": "SourceRecord", "relation": r}
                            for r in ("DERIVED_FROM", "QUOTED_IN")
                        ]
                    },
                },
            },
            "ingestion_model": {
                "container_writers": [
                    {
                        "name": "landing",
                        "aggregate": {
                            "defines": [{"type": "SourceRecord"}],
                            "edges": [
                                {
                                    "source": "Claim",
                                    "target": "SourceRecord",
                                    "relation": via,
                                }
                            ],
                        },
                    }
                ]
            },
        }
    )


def test_a_minted_member_s_changed_mark_is_one_set_maintained() -> None:
    ops = _diff(_claims("DERIVED_FROM"), _claims("QUOTED_IN"))

    assert [op.op for op in ops] == ["set_maintained"]
    (op,) = ops
    assert op.maintained and op.member_of["Claim"].via.relation == "QUOTED_IN"
