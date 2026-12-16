"""One planner from a relation vocabulary to primitive ops."""

from __future__ import annotations

import copy
from typing import Any

import pytest

from graflo.architecture.contract import GraphManifest
from graflo.architecture.evolution import (
    CanonicalMap,
    MergeCanonicalConflictError,
    apply_evolution,
    canonical_map_to_ops,
    plan_realize_inverses,
    plan_relation_vocabulary,
    trim_canonical_map,
)
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.architecture.evolution.ops import DeclareEdgeInversesOp
from graflo.architecture.evolution.ops.accept import AcceptEntry
from graflo.architecture.refusal import OpRefusal

WORKS_AT = {"source": "person", "target": "company", "relation": "works_at"}
STAFFS = {"source": "company", "target": "person", "relation": "staffs"}
KNOWS = {"source": "person", "target": "person", "relation": "knows"}
VERTICES = [{"vertex": "person"}, {"vertex": "company"}]


def _manifest(
    edges: list[dict[str, Any]],
    *,
    pipelines: dict[str, list[dict[str, Any]]] | None = None,
    inverses: dict[str, str] | None = None,
) -> GraphManifest:
    steps = pipelines or {
        "intake": [
            *VERTICES,
            {"edge": {"from": "person", "to": "company", "relation": "works_at"}},
        ]
    }
    manifest = GraphManifest.from_dict(
        {
            "schema": {
                "metadata": {"name": "vocab", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "person",
                                "identity": ["pid"],
                                "properties": ["pid"],
                            },
                            {
                                "name": "company",
                                "identity": ["cid"],
                                "properties": ["cid"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": copy.deepcopy(edges),
                        "inverses": [
                            {"relation": a, "inverse": b}
                            for a, b in (inverses or {}).items()
                        ],
                    },
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": name, "pipeline": pipeline, "infer_edges": False}
                    for name, pipeline in steps.items()
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


VOCABULARY = CanonicalMap(
    relations={"works_at": "employed_by"},
    inverses={"employed_by": "employs", "owns": "owned_by"},
)


def _declared(manifest: GraphManifest) -> set[frozenset[str]]:
    assert manifest.graph_schema is not None
    config = manifest.graph_schema.core_schema.edge_config
    return {frozenset((p.relation, p.inverse)) for p in config.inverses} | {
        frozenset((name,)) for name in config.symmetric
    }


class TestOneCall:
    def test_it_replaces_the_five_steps(self) -> None:
        manifest = _manifest([WORKS_AT])

        # By hand: trim, rename, declare, plan the realization, apply.
        trimmed, _dropped = trim_canonical_map(VOCABULARY, manifest)
        names = canonical_map_to_ops(
            trimmed.model_copy(update={"inverses": {}, "symmetric": []})
        )
        declare = [DeclareEdgeInversesOp(inverses=dict(trimmed.inverses))]
        declared = apply_evolution(manifest, [*names, *declare], bump_version=False)
        realize = plan_realize_inverses(
            declared, strategy="materialized", relations=["employed_by"]
        )
        by_hand = apply_evolution(manifest, [*names, *declare, *realize.ops])

        plan = plan_relation_vocabulary(
            manifest, VOCABULARY, trim=True, realize="materialized"
        )
        # A pair is keyed by its code-point-lesser name (spec Appendix F, D2).
        assert [entry.source for entry in plan.trimmed] == ["owned_by"]
        assert manifest_hash(apply_evolution(manifest, plan.ops)) == manifest_hash(
            by_hand
        )

    def test_planning_against_the_result_plans_nothing(self) -> None:
        manifest = _manifest([WORKS_AT])
        plan = plan_relation_vocabulary(
            manifest, VOCABULARY, trim=True, realize="materialized"
        )
        result = apply_evolution(manifest, plan.ops)
        again = plan_relation_vocabulary(
            result, VOCABULARY, trim=True, realize="materialized"
        )
        assert again.ops == []

    def test_the_manifest_is_not_changed(self) -> None:
        manifest = _manifest([WORKS_AT])
        before = manifest_hash(manifest)
        plan_relation_vocabulary(manifest, VOCABULARY, trim=True)
        assert manifest_hash(manifest) == before

    def test_a_names_only_vocabulary(self) -> None:
        manifest = _manifest([WORKS_AT])
        vocabulary = CanonicalMap(relations={"works_at": "employed_by"})
        plan = plan_relation_vocabulary(manifest, vocabulary)
        assert [op.op for op in plan.ops] == ["canonicalize"]

    def test_a_dangling_entry_is_refused_unless_trimmed(self) -> None:
        with pytest.raises(MergeCanonicalConflictError) as info:
            plan_relation_vocabulary(_manifest([WORKS_AT]), VOCABULARY)
        assert info.value.check == "dangling-entry"


class TestConflicts:
    def test_another_declared_inverse_is_refused(self) -> None:
        manifest = _manifest([WORKS_AT, STAFFS], inverses={"works_at": "staffs"})
        with pytest.raises(OpRefusal) as info:
            plan_relation_vocabulary(manifest, VOCABULARY, trim=True)
        assert info.value.check == "semantics-conflict"
        assert "subjects: [employed_by]" in str(info.value)

    def test_forced_retracts_the_manifest_declaration(self) -> None:
        manifest = _manifest([WORKS_AT, STAFFS], inverses={"works_at": "staffs"})
        plan = plan_relation_vocabulary(
            manifest,
            VOCABULARY,
            trim=True,
            accept=[AcceptEntry(kind="semantics-conflict", subjects=["employed_by"])],
        )
        assert [op.op for op in plan.ops] == [
            "canonicalize",
            "retract_edge_inverses",
            "declare_edge_inverses",
        ]
        assert _declared(apply_evolution(manifest, plan.ops)) == {
            frozenset({"employed_by", "employs"})
        }

    def test_symmetric_on_directed_edges_is_forced_explicitly(self) -> None:
        manifest = _manifest([WORKS_AT, KNOWS])
        vocabulary = CanonicalMap(symmetric=["knows"])
        with pytest.raises(OpRefusal) as info:
            plan_relation_vocabulary(manifest, vocabulary)
        assert "stores it directed" in str(info.value)
        plan = plan_relation_vocabulary(
            manifest,
            vocabulary,
            accept=[AcceptEntry(kind="semantics-conflict", subjects=["knows"])],
        )
        assert [op.op for op in plan.ops] == [
            "set_edge_directed",
            "declare_edge_inverses",
        ]
        assert _declared(apply_evolution(manifest, plan.ops)) == {frozenset({"knows"})}

    def test_a_pair_on_an_undirected_relation_cannot_be_forced(self) -> None:
        manifest = _manifest([{**WORKS_AT, "directed": False}])
        with pytest.raises(OpRefusal) as info:
            plan_relation_vocabulary(
                manifest,
                VOCABULARY,
                trim=True,
                accept=[
                    AcceptEntry(kind="semantics-conflict", subjects=["employed_by"])
                ],
            )
        assert "cannot be forced" in str(info.value)

    def test_a_stale_override_is_refused(self) -> None:
        with pytest.raises(OpRefusal) as info:
            plan_relation_vocabulary(
                _manifest([WORKS_AT]),
                VOCABULARY,
                trim=True,
                accept=[
                    AcceptEntry(kind="semantics-conflict", subjects=["employed_by"])
                ],
            )
        assert "settles no forceable conflict" in str(info.value)


class TestRealize:
    def test_declared_folds_a_reversed_relation(self) -> None:
        manifest = _manifest(
            [WORKS_AT, STAFFS],
            pipelines={
                "left_intake": [
                    *VERTICES,
                    {
                        "edge": {
                            "from": "person",
                            "to": "company",
                            "relation": "works_at",
                        }
                    },
                ],
                "right_intake": [
                    *VERTICES,
                    {"edge": {"from": "company", "to": "person", "relation": "staffs"}},
                ],
            },
        )
        vocabulary = CanonicalMap(
            relations={"works_at": "employed_by", "staffs": "employs"},
            inverses={"employed_by": "employs"},
        )
        plan = plan_relation_vocabulary(manifest, vocabulary, realize="declared")
        result = apply_evolution(manifest, plan.ops)
        assert result.graph_schema is not None
        edges = result.graph_schema.core_schema.edge_config.edges
        assert [e.edge_id for e in edges] == [("person", "company", "employed_by")]
        assert _declared(result) == {frozenset({"employed_by", "employs"})}


class TestFindings:
    def test_reviewed_findings_are_reported_apart(self) -> None:
        manifest = _manifest([WORKS_AT, {**WORKS_AT, "relation": "staffs"}])
        vocabulary = CanonicalMap(inverses={"works_at": "staffs"})
        plan = plan_relation_vocabulary(manifest, vocabulary)
        [raised] = [f for f in plan.findings.new if f.kind == "same-side-pair"]
        again = plan_relation_vocabulary(manifest, vocabulary, reviewed=[raised.id])
        assert raised.id in {f.id for f in again.findings.reviewed}
        assert raised.id not in {f.id for f in again.findings.new}

    def test_an_unsuppressible_reviewed_id_is_refused(self) -> None:
        with pytest.raises(OpRefusal) as info:
            plan_relation_vocabulary(
                _manifest([WORKS_AT]),
                CanonicalMap(),
                reviewed=["identity-drift:abc"],
            )
        assert info.value.check == "unsuppressible-finding"
