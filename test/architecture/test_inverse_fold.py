"""Withdrawing a materialized pair keeps every record that fed the inverse.

An inverse a resource writes with a step of its own is folded into the
relation that stays stored: its edges are reversed and merged, so the edges
those records give are written as the forward relation with the endpoints swapped.
"""

from __future__ import annotations

import copy
from typing import Any

from graflo.architecture.contract import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.inverse_plan import (
    plan_switch_realization,
    plan_withdraw_realization,
)
from graflo.architecture.profile.inverses import audit_inverses

OWNS = {"source": "person", "target": "company", "relation": "owns"}
OWNED_BY = {"source": "company", "target": "person", "relation": "owned_by"}
VERTICES = [{"vertex": "person"}, {"vertex": "company"}]
OWNS_STEP = {"edge": {"from": "person", "to": "company", "relation": "owns"}}
OWNED_BY_STEP = {"edge": {"from": "company", "to": "person", "relation": "owned_by"}}


def _manifest(
    resources: dict[str, list[dict[str, Any]]],
    *,
    edges: list[dict[str, Any]] | None = None,
    flavor: str | None = None,
) -> GraphManifest:
    schema: dict[str, Any] = {
        "metadata": {"name": "fold", "version": "1.0.0"},
        "graph": {
            "vertex_config": {
                "vertices": [
                    {"name": "person", "identity": ["pid"], "properties": ["pid"]},
                    {"name": "company", "identity": ["cid"], "properties": ["cid"]},
                ]
            },
            "edge_config": {
                "edges": copy.deepcopy(
                    edges if edges is not None else [OWNS, OWNED_BY]
                ),
                "inverses": [{"relation": "owns", "inverse": "owned_by"}],
            },
        },
    }
    if flavor is not None:
        schema["db_profile"] = {"db_flavor": flavor}
    manifest = GraphManifest.from_dict(
        {
            "schema": schema,
            "ingestion_model": {
                "resources": [
                    {"name": name, "pipeline": pipeline, "infer_edges": False}
                    for name, pipeline in resources.items()
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _two_sources() -> GraphManifest:
    return _manifest(
        {
            "left_intake": [*VERTICES, OWNS_STEP],
            "right_intake": [*VERTICES, OWNED_BY_STEP],
        }
    )


def _relations_cast(manifest: GraphManifest, resource: str) -> set[tuple[Any, ...]]:
    record = {"pid": "p1", "cid": "c1"}
    entities = manifest.require_ingestion_model().fetch_resource(resource)(record)
    return {key for key, docs in entities.items() if isinstance(key, tuple) and docs}


class TestFold:
    def test_the_second_source_still_writes_its_rows(self) -> None:
        manifest = _two_sources()
        assert _relations_cast(manifest, "right_intake") == {
            ("company", "person", "owned_by")
        }
        plan = plan_withdraw_realization(manifest, ["owns"])
        assert [op.op for op in plan.ops] == [
            "retarget_edges",
            "retract_edge_inverses",
            "merge_edges",
            "declare_edge_inverses",
        ]
        folded = apply_evolution(manifest, plan.ops)
        assert _relations_cast(folded, "right_intake") == {
            ("person", "company", "owns")
        }
        assert _relations_cast(folded, "left_intake") == {("person", "company", "owns")}

    def test_the_pair_stays_declared_and_nothing_is_left_to_report(self) -> None:
        manifest = _two_sources()
        folded = apply_evolution(
            manifest, plan_withdraw_realization(manifest, ["owns"]).ops
        )
        report = audit_inverses(folded)
        assert [(p.relation, p.inverse, p.state) for p in report.pairs] == [
            ("owned_by", "owns", "declared")
        ]
        assert report.findings == []

    def test_mirroring_flags_are_cleared(self) -> None:
        emitting = {"edge": {**OWNS_STEP["edge"], "emit_inverse": True}}
        manifest = _manifest(
            {
                "left_intake": [*VERTICES, emitting],
                "right_intake": [*VERTICES, OWNED_BY_STEP],
            }
        )
        plan = plan_withdraw_realization(manifest, ["owns"])
        assert plan.ops[0].op == "set_inverse_emission"
        folded = apply_evolution(manifest, plan.ops)
        assert _relations_cast(folded, "left_intake") == {("person", "company", "owns")}
        assert [f.kind for f in audit_inverses(folded).findings] == []

    def test_an_inverse_fed_only_by_mirroring_is_removed_as_before(self) -> None:
        emitting = {"edge": {**OWNS_STEP["edge"], "emit_inverse": True}}
        manifest = _manifest({"left_intake": [*VERTICES, emitting]})
        plan = plan_withdraw_realization(manifest, ["owns"])
        assert [op.op for op in plan.ops] == ["remove_edges"]

    def test_switching_to_native_folds_first(self) -> None:
        manifest = _manifest(
            {
                "left_intake": [*VERTICES, OWNS_STEP],
                "right_intake": [*VERTICES, OWNED_BY_STEP],
            },
            flavor="tigergraph",
        )
        plan = plan_switch_realization(manifest, ["owns"], to="native")
        assert [op.op for op in plan.ops][-1] == "set_native_inverses"
        switched = apply_evolution(manifest, plan.ops)
        assert _relations_cast(switched, "right_intake") == {
            ("person", "company", "owns")
        }


class TestSkipped:
    def test_a_data_driven_writer_is_skipped(self) -> None:
        dynamic = {
            "edge": {"from": "company", "to": "person", "relation_field": "kind"}
        }
        manifest = _manifest(
            {
                "left_intake": [*VERTICES, OWNS_STEP],
                "right_intake": [*VERTICES, dynamic],
            }
        )
        plan = plan_withdraw_realization(manifest, ["owns"])
        assert plan.ops == []
        assert [s.code for s in plan.skipped] == ["data_driven_writer"]

    def test_a_self_loop_writer_is_skipped(self) -> None:
        parent = {"source": "person", "target": "person", "relation": "owns"}
        child = {"source": "person", "target": "person", "relation": "owned_by"}
        step = {"edge": {"from": "person", "to": "person", "relation": "owned_by"}}
        manifest = _manifest(
            {"intake": [{"vertex": "person"}, step]}, edges=[parent, child]
        )
        plan = plan_withdraw_realization(manifest, ["owns"])
        assert plan.ops == []
        assert [s.code for s in plan.skipped] == ["self_loop_writer"]
