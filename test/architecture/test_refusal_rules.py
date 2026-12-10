"""Every refusal and inverse-finding kind has a rule, and its remedies match what lifts it."""

from __future__ import annotations

from typing import get_args

import pytest
from pydantic import ValidationError

from graflo.architecture.evolution.ops import (
    CanonicalizeOp,
    CanonicalMap,
    MergeManifestsOp,
    MergeVerticesOp,
    VertexEquivalence,
)
from graflo.architecture.refusal import (
    INVERSE_FINDING_KINDS,
    REFUSAL_KINDS,
    InverseFindingKind,
    Refusal,
    RefusalKind,
    kinds_with,
    remedies_of,
    rule_of,
)
from graflo.architecture.schema.inverse_realization import (
    SUPPRESSIBLE_KINDS,
    NativeInverseCode,
)


def test_every_refusal_kind_has_a_rule():
    assert set(REFUSAL_KINDS) == set(get_args(RefusalKind))


def test_every_inverse_finding_kind_has_a_rule():
    assert set(INVERSE_FINDING_KINDS) == set(get_args(InverseFindingKind))
    assert {rule.layer for rule in INVERSE_FINDING_KINDS.values()} == {"inverse"}
    assert "inverse" not in {rule.layer for rule in REFUSAL_KINDS.values()}


def test_refusal_and_finding_kinds_are_disjoint():
    assert not set(REFUSAL_KINDS) & set(INVERSE_FINDING_KINDS)


def test_fix_stands_alone():
    for kind, rule in {**REFUSAL_KINDS, **INVERSE_FINDING_KINDS}.items():
        assert rule.remedies, kind
        assert len(set(rule.remedies)) == len(rule.remedies), kind
        if "fix" in rule.remedies:
            assert rule.remedies == ("fix",), kind


def test_review_is_what_a_reviewer_may_silence():
    # The suppressible set is derived from the rules; pin what it holds.
    assert set(SUPPRESSIBLE_KINDS) == kinds_with("review")
    assert SUPPRESSIBLE_KINDS == {
        "same-side-pair",
        "property-drift",
        "partial-endpoint-pairs",
        "symmetric-on-directed",
        "undirected-not-symmetric",
        "reverse-unreadable",
        "idle-emit-inverse",
        "double-fed",
    }


def test_native_inverse_codes_are_finding_kinds():
    native = {
        f"native-{code.replace('_', '-')}" for code in get_args(NativeInverseCode)
    }
    assert native <= set(INVERSE_FINDING_KINDS)
    assert all(remedies_of(kind) == ("fix",) for kind in native)  # ty: ignore[invalid-argument-type]


def test_what_the_accept_sites_take_is_what_acknowledge_and_force_lift():
    sites = (
        VertexEquivalence,
        CanonicalMap,
        CanonicalizeOp,
        MergeVerticesOp,
        MergeManifestsOp,
    )
    acceptable = set().union(*(site.ACCEPTABLE for site in sites))
    assert acceptable == kinds_with("acknowledge") | kinds_with("force")
    assert kinds_with("acknowledge") == {
        "self-relation",
        "observation-fusion",
        "dangling-entry",
        "map-merge",
        "key-union",
    }


@pytest.mark.parametrize(
    "site",
    [
        VertexEquivalence,
        CanonicalMap,
        CanonicalizeOp,
        MergeVerticesOp,
        MergeManifestsOp,
    ],
    ids=lambda site: site.__name__,
)
def test_a_site_accepts_only_what_an_entry_can_lift(site):
    liftable = kinds_with("acknowledge") | kinds_with("force")
    assert site.ACCEPTABLE <= liftable
    assert site.ACCEPTABLE <= set(REFUSAL_KINDS)


def test_only_inverse_findings_are_reviewed():
    assert kinds_with("review") <= set(INVERSE_FINDING_KINDS)
    assert not any("review" in rule.remedies for rule in REFUSAL_KINDS.values())


def test_forced_and_policy_kinds():
    assert kinds_with("force") == {"semantics-conflict"}
    assert kinds_with("policy") == {"near-collision", "exact-collision"}
    assert remedies_of("near-collision") == ("declare", "policy")
    # A name both sides hold is the merge's own kind; a rename landing on a
    # taken name is fixed by changing the op.
    assert remedies_of("exact-collision") == ("declare", "policy")
    assert remedies_of("name-collision") == ("fix",)


def test_rule_of_reads_both_families():
    assert rule_of("map-merge").layer == "merge-names"
    assert rule_of("same-side-pair").remedies == ("review",)


def test_a_collapsing_vocabulary_map_is_a_map_merge_refusal():
    with pytest.raises(ValidationError) as info:
        CanonicalizeOp(vertices={"Press": "Machine", "Lathe": "Machine"})
    cause = info.value.errors()[0]["ctx"]["error"]
    assert isinstance(cause, Refusal)
    assert cause.check == "map-merge"
    assert cause.subjects == ("Machine",)
