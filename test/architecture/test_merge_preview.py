"""The merge preview: every conflict at once, and agreement with merge.

The invariant these are really about: **whatever merge refuses, the
structural pass has a finding of a matching kind for.** The preview re-walks
the declarations through the same checks merge uses, one unit at a time, so
if the two ever disagree one of them is wrong — and since merge is the one
that decides, a disagreement is a defect here.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

import pytest
from suthing import FileHandle

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.ops import (
    CanonicalMap,
    DerivationSpec,
    DerivedKey,
    MergeManifestsOp,
    MergePropertyTypes,
    PropertyEquivalence,
    PropertyTypeSpec,
    VertexEquivalence,
)
from graflo.architecture.evolution.ops.accept import AcceptEntry, accept_of
from graflo.architecture.evolution.preview import (
    MergeOutcome,
    MergePreview,
    expected_kinds,
    kind_for_check,
    preview_merge,
    routing_table,
)
from graflo.architecture.schema.vertex import PropertyType
from test.architecture.identity_decl import split_identity

#: Two manifests with overlapping vertex types, a canonical map and an op.
FIXTURES = Path(__file__).resolve().parents[1] / "data" / "merge_union"


def _load(name: str) -> GraphManifest:
    manifest = GraphManifest.from_config(FileHandle.load(FIXTURES / name))
    manifest.finish_init()
    return manifest


@pytest.fixture(scope="module")
def left() -> GraphManifest:
    """Source A: ``Firm`` and ``Shop``, each on its own natural key."""
    return _load("manifest_a.yaml")


@pytest.fixture(scope="module")
def right() -> GraphManifest:
    """Source B: ``Org`` and ``Branch``."""
    return _load("manifest_b.yaml")


@pytest.fixture(scope="module")
def canonical_map() -> CanonicalMap:
    """``Firm`` is ``Company``; ``firm_id`` is ``company_id``."""
    return CanonicalMap.model_validate(FileHandle.load(FIXTURES / "canonical_map.yaml"))


def _boundary(canonical_map: CanonicalMap, **updates) -> MergeManifestsOp:
    """The n-ary boundary cluster: ``{Firm, Shop} ~ {Org, Branch}``."""
    payload: dict = {
        "vertex_equivalences": [
            VertexEquivalence(left=["Firm", "Shop"], right=["Org", "Branch"])
        ],
        "canonical_maps": {"left": canonical_map},
        # A declared key, standing in for the example's derived identity:
        # without one the members disagree, which is its own test below.
        **updates,
    }
    return MergeManifestsOp(**payload)


#: Each member keyed on the key it carries. No field is common to all four, so
#: a single natural key would leave three members completing no key.
_EACH_OWN_KEY: list = ["company_id", "shop_id", "org_id", "branch_id"]


def _keyed(canonical_map: CanonicalMap, **updates) -> MergeManifestsOp:
    """The boundary cluster with its identity settled, so it merges.

    Each member's own key is demoted beside the funnel and named by its
    origin; the fixtures' schema names (``source-a``) are not identifiers.
    """
    payload: dict = {
        "vertex_equivalences": [
            VertexEquivalence(
                left=["Firm", "Shop"],
                right=["Org", "Branch"],
                **split_identity(_EACH_OWN_KEY),
            )
        ],
        "canonical_maps": {"left": canonical_map},
        "origins": {"left": "source_a", "right": "source_b"},
        **updates,
    }
    return MergeManifestsOp(**payload)


# ── the graph ───────────────────────────────────────────────────────────────


def test_the_declaration_graph_carries_both_sides_and_their_attributes(
    left, right, canonical_map
):
    preview = preview_merge(left, right, _keyed(canonical_map), attempt=False)

    classes = {n.id for n in preview.nodes if n.kind == "class"}
    assert classes == {
        "left:Firm",
        "left:Shop",
        "left:Agreement",
        "right:Org",
        "right:Branch",
    }
    assert {n.name for n in preview.properties_of("left:Firm")} == {
        "firm_id",
        "secondary_key",
        "shared_raw",
    }
    firm_id = preview.node("left:Firm.firm_id")
    shared_raw = preview.node("left:Firm.shared_raw")
    assert firm_id is not None and shared_raw is not None
    assert firm_id.identity, "firm_id is Firm's natural key"
    assert not shared_raw.identity


def test_the_composed_class_carries_the_union_of_its_members_attributes(
    left, right, canonical_map
):
    preview = preview_merge(left, right, _keyed(canonical_map), attempt=False)

    assert {n.name for n in preview.properties_of("merged:Company")} == {
        # firm_id arrives under its canonical name
        "company_id",
        "secondary_key",
        "shared_raw",
        "shop_id",
        "org_id",
        "branch_id",
        # the funnel's digest, which keys the merged class
        "id",
    }


def test_one_cluster_with_a_member_edge_per_member(left, right, canonical_map):
    preview = preview_merge(left, right, _keyed(canonical_map), attempt=False)

    (cluster,) = preview.clusters
    assert cluster.into == "Company"
    assert cluster.left == ["Firm", "Shop"]
    assert cluster.right == ["Org", "Branch"]
    assert cluster.declared_identity

    members = {(e.source, e.target) for e in preview.edges if e.kind == "member"}
    assert members == {
        ("left:Firm", "merged:Company"),
        ("left:Shop", "merged:Company"),
        ("right:Org", "merged:Company"),
        ("right:Branch", "merged:Company"),
    }


def test_a_declared_attribute_rename_is_an_attribute_level_edge(
    left, right, canonical_map
):
    preview = preview_merge(left, right, _keyed(canonical_map), attempt=False)

    renames = [e for e in preview.edges if e.kind == "property_map"]
    assert [(e.source, e.target) for e in renames] == [
        ("left:Firm.firm_id", "merged:Company.company_id")
    ]


def test_every_edge_lands_on_a_node_the_preview_declares(left, right, canonical_map):
    """A picture cannot draw an edge to a name that is not in the graph."""
    for op in (
        _keyed(canonical_map),
        _boundary(canonical_map),
        MergeManifestsOp(
            vertex_equivalences=[VertexEquivalence(left="Frim", right="Org")]
        ),
    ):
        preview = preview_merge(left, right, op, attempt=False)
        ids = {n.id for n in preview.nodes}
        for edge in preview.edges:
            assert edge.source in ids, edge
            assert edge.target in ids, edge
        for node in preview.nodes:
            if node.owner is not None:
                assert node.owner in ids, node


# ── the happy path is silent ────────────────────────────────────────────────


def test_a_clean_compose_reports_nothing(left, right, canonical_map):
    preview = preview_merge(left, right, _keyed(canonical_map))

    assert preview.outcome.status == "merged"
    # The cluster, plus the class only the canonical map knows (Contract).
    assert preview.outcome.vertices == 2
    assert not preview.findings
    assert not preview.blocking
    assert not preview.refused


def test_each_dangling_entry_is_its_own_finding(left, right):
    """The preview classifies one entry at a time; merge batches them.

    Merge refuses a whole side at once, which is what an author of a large
    map wants from a refusal. The preview must not inherit that: a finding is
    per declaration, and collapsing four entries into one would cost it the
    only number it exists to report.
    """
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(left="Firm", right="Org", into="Company")
        ],
        canonical_maps={
            "left": CanonicalMap(
                vertices={"Nope": "Whatever", "AlsoNope": "Something"},
                relations={"never": "ever"},
            )
        },
    )
    preview = preview_merge(left, right, op, attempt=False)

    dangling = [f for f in preview.findings if f.kind == "dangling-entry"]
    assert len(dangling) == 3
    # A dangling source names nothing, so it is no node of the declaration
    # graph and the finding carries it in the message rather than in `nodes`.
    for name in ("Nope", "AlsoNope", "never"):
        assert sum(repr(name) in f.message for f in dangling) == 1


def test_not_attempting_leaves_the_outcome_open(left, right, canonical_map):
    preview = preview_merge(left, right, _keyed(canonical_map), attempt=False)

    assert preview.outcome.status == "not_attempted"
    assert preview.outcome.message is None
    assert expected_kinds(preview.outcome) == frozenset()


# ── one refusal at a time from merge, all of them from the preview ────────


def test_an_unnamed_cluster_is_found_and_refused(left, right):
    """No `into`, no map, no shared spelling: the cluster has no name."""
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(left=["Firm", "Shop"], right=["Org", "Branch"])
        ],
    )
    preview = preview_merge(left, right, op)

    assert preview.outcome.status == "refused"
    assert preview.outcome.check == "unnamed-cluster"
    (finding,) = [f for f in preview.findings if f.severity == "refusal"]
    assert finding.kind == "unnamed-cluster"
    assert set(finding.nodes) == {
        "left:Firm",
        "left:Shop",
        "right:Org",
        "right:Branch",
    }


def test_into_overriding_the_map_is_a_note_not_a_refusal(left, right, canonical_map):
    """The map says ``Firm`` is ``Company``; ``into`` names the group ``Party``."""
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left=["Firm", "Shop"], right=["Org", "Branch"], into="Party"
            )
        ],
        canonical_maps={"left": canonical_map},
    )
    preview = preview_merge(left, right, op)

    (override,) = [f for f in preview.findings if f.kind == "vocabulary_override"]
    assert override.severity == "note"
    assert "left:Firm" in override.nodes and "merged:Party" in override.nodes
    assert "disagreement" not in {f.kind for f in preview.findings}
    # What merge does stop on is the members' keys, a separate problem.
    assert preview.outcome.check == "identity-disagreement"


def test_a_member_the_map_merges_joins_the_group(left, right, canonical_map):
    """The map sends ``Firm`` and ``Shop`` to ``Company``; the group takes both."""
    extended = canonical_map.model_copy(
        update={
            "vertices": {**canonical_map.vertices, "Shop": "Company"},
            "accept": [AcceptEntry(kind="map-merge")],
        }
    )
    op = MergeManifestsOp(
        vertex_equivalences=[VertexEquivalence(left="Firm", right=["Org", "Branch"])],
        canonical_maps={"left": extended},
    )
    preview = preview_merge(left, right, op, attempt=False)

    (cluster,) = preview.clusters
    assert (cluster.into, cluster.left) == ("Company", ["Firm", "Shop"])
    joined = preview.edges_between("left:Shop", "merged:Company")
    assert [(e.kind, e.label) for e in joined] == [("map", "vocabulary")]
    assert not [f for f in preview.findings if f.kind == "incomplete"]


def test_overlapping_clusters_report_every_problem_not_only_the_first(
    left, right, canonical_map
):
    """The point of the preview: merge stops at one, this does not.

    Two declarations claim ``right:Org``. Merge refuses on that and never
    reaches the identity of the group they link; the preview reports both,
    so one run tells the author everything to fix.
    """
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(left="Firm", right=["Org", "Branch"]),
            VertexEquivalence(left="Shop", right="Org", into="Party"),
        ],
        canonical_maps={"left": canonical_map},
    )
    preview = preview_merge(left, right, op)

    assert preview.outcome.error_type == "MergeNamingError"
    kinds = [f.kind for f in preview.findings]
    assert kinds.count("cluster-overlap") == 1, "the refusal folds into its finding"
    assert "identity-disagreement" in kinds, "merge never reached it; the preview did"
    overlap = next(f for f in preview.findings if f.kind == "cluster-overlap")
    assert overlap.severity == "refusal"
    assert "right:Org" in overlap.nodes


def test_a_shared_name_under_error_is_refused_with_its_equivalences(
    left, right, canonical_map
):
    """Both sides canonicalize a class to ``Outlet`` and no cluster merges it."""
    left_map = canonical_map.model_copy(
        update={
            "vertices": {**canonical_map.vertices, "Shop": "Outlet"},
            "properties": {
                **canonical_map.properties,
                "Shop": {"shop_id": "outlet_id"},
            },
        }
    )
    right_map = CanonicalMap(
        vertices={"Branch": "Outlet"},
        properties={
            "Branch": {"branch_id": "outlet_id"},
            "Org": {"org_id": "company_id"},
        },
    )
    op = MergeManifestsOp(
        vertex_equivalences=[VertexEquivalence(left="Firm", right="Org")],
        canonical_maps={"left": left_map, "right": right_map},
    )
    preview = preview_merge(left, right, op)

    refusal = next(f for f in preview.findings if f.severity == "refusal")
    assert refusal.kind == "name-collision"
    assert refusal.completion is not None
    assert "merged:Outlet" in refusal.nodes


def test_union_right_composes_the_shared_name_through_a_synthesized_cluster(
    left, right, canonical_map
):
    left_map = canonical_map.model_copy(
        update={
            "vertices": {**canonical_map.vertices, "Shop": "Outlet"},
            "properties": {
                **canonical_map.properties,
                "Shop": {"shop_id": "outlet_id"},
            },
        }
    )
    right_map = CanonicalMap(
        vertices={"Branch": "Outlet"},
        properties={
            "Branch": {"branch_id": "outlet_id"},
            "Org": {"org_id": "company_id"},
        },
    )
    op = MergeManifestsOp(
        vertex_equivalences=[VertexEquivalence(left="Firm", right="Org")],
        canonical_maps={"left": left_map, "right": right_map},
        name_conflict="union_right",
    )
    preview = preview_merge(left, right, op)

    assert preview.outcome.status == "merged"
    assert not preview.blocking
    assert any(c.synthesized for c in preview.clusters), (
        "the shared name becomes a real cluster"
    )


def test_an_unknown_member_becomes_a_ghost_with_a_spelling_hint(left, right):
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(left="Frim", right="Org", into="Company")
        ]
    )
    preview = preview_merge(left, right, op, attempt=False)

    ghost = preview.node("left:Frim")
    assert ghost is not None
    assert ghost.kind == "ghost"
    assert not ghost.exists
    finding = next(f for f in preview.findings if f.kind == "unknown-member")
    assert "left:Frim" in finding.nodes


def test_an_unresolved_identity_is_found_before_compose_reaches_it(
    left, right, canonical_map
):
    preview = preview_merge(left, right, _boundary(canonical_map), attempt=False)

    finding = next(f for f in preview.findings if f.kind == "identity-disagreement")
    assert "merged:Company" in finding.nodes
    assert "left:Firm" in finding.nodes


def test_a_derived_branch_settles_it(left, right, canonical_map):
    """A class whose identity a derived branch supplies is not a disagreement."""
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left=["Firm", "Shop"],
                right=["Org", "Branch"],
                **split_identity(
                    [
                        DerivedKey(
                            name="match_key",
                            sources={"r_a": DerivationSpec(input=["shared_raw"])},
                        )
                    ]
                ),
            )
        ],
        canonical_maps={"left": canonical_map},
    )
    preview = preview_merge(left, right, op, attempt=False)

    assert "identity-disagreement" not in {f.kind for f in preview.findings}


def test_derived_keys_are_identity_properties_of_the_merged_class(
    left, right, canonical_map
):
    """A composite over ``derive`` attributes keys the class on both of them."""
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left=["Firm", "Shop"],
                right=["Org", "Branch"],
                derive={
                    "part_a": {"r_a": DerivationSpec(input=["shared_raw"])},
                    "part_b": {"r_a": DerivationSpec(input=["firm_id"])},
                },
                identity=[["part_a", "part_b"]],
            )
        ],
        canonical_maps={"left": canonical_map},
    )
    preview = preview_merge(left, right, op, attempt=False)

    assert "identity-disagreement" not in {f.kind for f in preview.findings}
    keyed = {n.name for n in preview.properties_of("merged:Company") if n.identity}
    assert {"part_a", "part_b"} <= keyed


def test_a_property_every_member_carries_settles_it(left, right, canonical_map):
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left=["Firm", "Shop"],
                right=["Org", "Branch"],
                properties=[
                    PropertyEquivalence(
                        left={"Firm": "shared_raw", "Shop": "shared_raw"},
                        right={"Org": "shared_raw", "Branch": "shared_raw"},
                        into="match_key",
                    )
                ],
                identity=["match_key"],
            )
        ],
        canonical_maps={"left": canonical_map},
    )
    preview = preview_merge(left, right, op, attempt=False)

    assert "identity-disagreement" not in {f.kind for f in preview.findings}


# ── the invariant ───────────────────────────────────────────────────────────


def _cases(canonical_map: CanonicalMap) -> dict[str, MergeManifestsOp]:
    extended = canonical_map.model_copy(
        update={
            "vertices": {**canonical_map.vertices, "Shop": "Company"},
            "accept": [AcceptEntry(kind="map-merge")],
        }
    )
    return {
        "clean": _keyed(canonical_map),
        "uncovered-key": MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(
                    left=["Firm", "Shop"],
                    right=["Org", "Branch"],
                    identity=["company_id"],
                )
            ],
            canonical_maps={"left": canonical_map},
        ),
        "unnamed": MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(left=["Firm", "Shop"], right=["Org", "Branch"])
            ],
        ),
        "disagreeing-map": MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(
                    left=["Firm", "Shop"], right=["Org", "Branch"], into="Party"
                )
            ],
            canonical_maps={"left": canonical_map},
        ),
        "overlap": MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(left="Firm", right=["Org", "Branch"]),
                VertexEquivalence(left="Shop", right="Org", into="Party"),
            ],
            canonical_maps={"left": canonical_map},
        ),
        "forgotten-member": MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(left="Firm", right=["Org", "Branch"])
            ],
            canonical_maps={"left": extended},
        ),
        "unknown-member": MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(left="Frim", right="Org", into="Company")
            ]
        ),
        "dangling": MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(left="Firm", right="Org", into="Company")
            ],
            canonical_maps={"left": CanonicalMap(vertices={"Nope": "Whatever"})},
        ),
        "unresolved-identity": _boundary(canonical_map),
    }


# ── what the schema union itself refuses ────────────────────────────────────
#
# These cannot be expressed against the fixture manifests: `manifest_a` and
# `manifest_b` are untyped, natural-identity and carry no edges, so none of the
# identity modes, types, units or edge kinds below has anywhere to live. They
# get purpose-built pairs instead, and the invariant covers them all the same.


def _schema_manifest(
    name: str, vertices: list[dict], edges: list[dict]
) -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": name, "version": "1.0.0"},
                "graph": {
                    "vertex_config": {"vertices": vertices},
                    "edge_config": {"edges": edges},
                },
            }
        }
    )
    manifest.finish_init()
    return manifest


def _pair(
    left_vertex: dict,
    right_vertex: dict,
    *,
    left_edges: list[dict] | None = None,
    right_edges: list[dict] | None = None,
    equivalences: list[VertexEquivalence] | None = None,
    name_conflict: Literal["error", "prefix_right", "union_right"] = "error",
) -> tuple[GraphManifest, GraphManifest, MergeManifestsOp]:
    """One cluster over one vertex per side, and the op that merges them."""
    return (
        _schema_manifest("union-left", [left_vertex], left_edges or []),
        _schema_manifest("union-right", [right_vertex], right_edges or []),
        MergeManifestsOp(
            vertex_equivalences=equivalences
            or [
                VertexEquivalence(
                    left=left_vertex["name"], right=right_vertex["name"], into="Party"
                )
            ],
            name_conflict=name_conflict,
        ),
    )


def _natural(name: str, **overrides) -> dict:
    return {
        "name": name,
        "properties": [
            {"name": "p", "type": "STRING"},
            {"name": "q", "type": "STRING"},
        ],
        "identity": ["p"],
        **overrides,
    }


def _funnel(name: str, branch_id: str, field: str) -> dict:
    return {
        "name": name,
        "properties": [
            {"name": "p", "type": "STRING"},
            {"name": "q", "type": "STRING"},
        ],
        "identity_funnel": {"branches": [{"id": branch_id, "properties": [field]}]},
    }


#: Two vertices per side that a pair of clusters renames onto one pair of
#: endpoints, which is what makes two edges collide by ``edge_id`` at all.
_EDGE_LEFT = [
    _natural("A"),
    {"name": "X", "properties": [{"name": "k", "type": "STRING"}], "identity": ["k"]},
]
_EDGE_RIGHT = [
    _natural("B"),
    {"name": "Y", "properties": [{"name": "k", "type": "STRING"}], "identity": ["k"]},
]
_EDGE_CLUSTERS = [
    VertexEquivalence(left="A", right="B", into="Party"),
    VertexEquivalence(left="X", right="Y", into="Place"),
]


def _edge_pair(
    left_edge: dict, right_edge: dict
) -> tuple[GraphManifest, GraphManifest, MergeManifestsOp]:
    """``union_right`` so the shared relation name is a cluster, not a collision.

    Under the default ``error`` the merge refuses on the relation name before
    the union ever folds the two edges, which tests the wrong rule.
    """
    return (
        _schema_manifest("union-left", _EDGE_LEFT, [left_edge]),
        _schema_manifest("union-right", _EDGE_RIGHT, [right_edge]),
        MergeManifestsOp(
            vertex_equivalences=_EDGE_CLUSTERS,
            name_conflict="union_right",
        ),
    )


def _rekeyed_pair(
    left_name: str, right_name: str, *, left_vertex: dict | None = None
) -> tuple[GraphManifest, GraphManifest, MergeManifestsOp]:
    """``A ~ B`` re-keyed on ``q``: each member's ``p`` is named by its origin."""
    return (
        _schema_manifest(left_name, [left_vertex or _natural("A")], []),
        _schema_manifest(right_name, [_natural("B")], []),
        MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(left="A", right="B", into="Party", identity=["q"])
            ]
        ),
    )


def _key_space_pair(
    left_space: str | None,
    other_left_space: str | None,
    *,
    l1_secondaries: list[dict] | None = None,
    both_router: bool = False,
    fallback: bool = True,
    lid_branch: bool = False,
    r_secondaries: list[dict] | None = None,
) -> tuple[GraphManifest, GraphManifest, MergeManifestsOp]:
    """``[L1, L2] ~ R`` on a derived name, falling back on each member's own key.

    ``L1`` and ``L2`` key on ``lid``, in the key spaces given (``None``: the
    origin's, unnamed); ``R`` keys on ``rid``, in its origin's.

    *both_router* adds ``r_both``, a router writing both left members that no
    derived branch names: without *fallback*, it is attached by their keys. *lid_branch* also
    lists ``lid`` as a property branch, so both left keys keep its spelling.
    *r_secondaries* are declared on ``R``, which then also carries ``lid``.
    """

    def side(
        name: str, vertices: list[dict], extra: list[dict] | None = None
    ) -> GraphManifest:
        manifest = GraphManifest.from_config(
            {
                "schema": {
                    "metadata": {"name": name, "version": "1.0.0"},
                    "graph": {
                        "vertex_config": {"vertices": vertices},
                        "edge_config": {"edges": []},
                    },
                },
                "ingestion_model": {
                    "resources": [
                        {
                            "name": f"r_{v['name'].lower()}",
                            "pipeline": [{"vertex": v["name"]}],
                        }
                        for v in vertices
                    ]
                    + (extra or [])
                },
            }
        )
        manifest.finish_init()
        return manifest

    def keyed(name: str, key: str, **extra: object) -> dict:
        return {
            "name": name,
            "properties": [{"name": key, "type": "STRING"}, "name"],
            "identity": [key],
            **extra,
        }

    l1 = keyed("L1", "lid", secondary_identities=l1_secondaries or [])
    router = {
        "name": "r_both",
        "pipeline": [
            {
                "vertex_router": {
                    "type_field": "kind",
                    "type_map": {"l1": "L1", "l2": "L2"},
                    "type_map_only": True,
                }
            }
        ],
    }
    return (
        side("kl", [l1, keyed("L2", "lid")], [router] if both_router else None),
        side(
            "kr",
            [
                keyed(
                    "R",
                    "rid",
                    properties=[
                        {"name": "rid", "type": "STRING"},
                        "name",
                        {"name": "lid", "type": "STRING"},
                    ],
                    secondary_identities=r_secondaries,
                )
                if r_secondaries is not None
                else keyed("R", "rid")
            ],
        ),
        MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(
                    left=["L1", "L2"],
                    right="R",
                    into="Asset",
                    **split_identity(
                        [
                            DerivedKey(
                                name="name_key",
                                sources={
                                    r: DerivationSpec(input=["name"])
                                    for r in ("r_l1", "r_l2", "r_r")
                                },
                            ),
                            *(["lid"] if lid_branch else []),
                        ]
                    ),
                    fallback="own_key" if fallback else None,
                    key_spaces={
                        "left": {
                            member: space
                            for member, space in (
                                ("L1", left_space),
                                ("L2", other_left_space),
                            )
                            if space is not None
                        }
                    },
                )
            ]
        ),
    )


def _fallback_key_pair(
    *, right_secondaries: list[dict] | None = None
) -> tuple[GraphManifest, GraphManifest, MergeManifestsOp]:
    """``[A, C] ~ B`` re-keyed on ``q``: origin ``l`` demotes ``p`` and ``k``."""
    right = _natural(
        "B",
        properties=[
            {"name": "p", "type": "STRING"},
            {"name": "q", "type": "STRING"},
            "s",
        ],
    )
    if right_secondaries is not None:
        right["secondary_identities"] = right_secondaries
    return (
        _schema_manifest(
            "l",
            [
                _natural("A"),
                {
                    "name": "C",
                    "properties": [
                        {"name": "k", "type": "STRING"},
                        {"name": "q", "type": "STRING"},
                    ],
                    "identity": ["k"],
                },
            ],
            [],
        ),
        _schema_manifest("r", [right], []),
        MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(
                    left=["A", "C"],
                    right="B",
                    into="Party",
                    identity=["q"],
                    accept=accept_of("observation-fusion"),
                )
            ]
        ),
    )


def _authored_reuse_pair() -> tuple[GraphManifest, GraphManifest, MergeManifestsOp]:
    """``A ~ B`` keyed on branches ``p`` and ``k``; ``B`` declares ``by_p`` over ``p``.

    ``A``'s demoted key ``p`` answers to that declaration rather than to its
    origin.
    """
    return (
        _schema_manifest("l", [_natural("A")], []),
        _schema_manifest(
            "r",
            [
                {
                    "name": "B",
                    "properties": [
                        {"name": "p", "type": "STRING"},
                        {"name": "q", "type": "STRING"},
                        {"name": "k", "type": "STRING"},
                    ],
                    "identity": ["k"],
                    "secondary_identities": [
                        {
                            "name": "by_p",
                            "properties": ["p"],
                        }
                    ],
                }
            ],
            [],
        ),
        MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(
                    left="A", right="B", into="Party", identity=["p", "k"]
                )
            ]
        ),
    )


def _union_cases() -> dict[str, tuple[GraphManifest, GraphManifest, MergeManifestsOp]]:
    """One case per rule ``merge_core`` and ``union_property_lists`` refuse on."""
    shared_left, shared_right, union_op = _edge_pair(
        {"source": "A", "target": "X", "relation": "r"},
        {"source": "B", "target": "Y", "relation": "r"},
    )
    return {
        # A relation name both sides use, no equivalence for it, and clusters
        # that merge both endpoints: refused as a relation name collision.
        "relation-name-collision": (
            shared_left,
            shared_right,
            union_op.model_copy(update={"name_conflict": "error"}),
        ),
        "blank-x-assigned": _pair(
            _natural("A", blank=True), _natural("B", assigned=True)
        ),
        "assigned-x-hash": _pair(
            _natural("A", assigned=True), _natural("B", hash_identity_properties=["q"])
        ),
        # The pair neither the kernel nor Vertex.set_identity used to refuse.
        "blank-x-hash": _pair(
            _natural("A", blank=True), _natural("B", hash_identity_properties=["q"])
        ),
        "funnel-x-hash": _pair(
            _funnel("A", "b1", "p"), _natural("B", hash_identity_properties=["q"])
        ),
        "funnel-x-blank": _pair(_funnel("A", "b1", "p"), _natural("B", blank=True)),
        "divergent-funnels": _pair(_funnel("A", "b1", "p"), _funnel("B", "b2", "q")),
        "blank-x-secondary": _pair(
            _natural("A", blank=True),
            _natural(
                "B",
                secondary_identities=[{"name": "k", "properties": ["q"]}],
            ),
        ),
        "secondary-name-clash": _pair(
            _natural(
                "A",
                secondary_identities=[{"name": "k", "properties": ["q"]}],
            ),
            _natural(
                "B",
                secondary_identities=[
                    {
                        "name": "k",
                        "properties": [
                            "p",
                            "q",
                        ],
                    }
                ],
            ),
        ),
        "type-clash": _pair(
            {
                "name": "A",
                "properties": [{"name": "p", "type": "STRING"}],
                "identity": ["p"],
            },
            {
                "name": "B",
                "properties": [{"name": "p", "type": "INT"}],
                "identity": ["p"],
            },
        ),
        "unit-clash": _pair(
            {
                "name": "A",
                "properties": ["p", {"name": "s", "semantics": {"unit": "m/s"}}],
                "identity": ["p"],
            },
            {
                "name": "B",
                "properties": ["p", {"name": "s", "semantics": {"unit": "km/h"}}],
                "identity": ["p"],
            },
        ),
        # A `key_spaces` name names the key space of a member's ids: `o:ne` cannot.
        "key-space-invalid-name": _key_space_pair("o:ne", "two"),
        # A key space named like a secondary identity a member declares.
        "key-space-named-like-a-secondary": _key_space_pair(
            "sec", "sec", l1_secondaries=[{"name": "sec", "properties": ["name"]}]
        ),
        # A router writing members in two key spaces cannot find by one key.
        "attached-across-key-spaces": _key_space_pair(
            "one", "two", both_router=True, fallback=False
        ),
        # Two members of one side falling back on one key, `kl__lid`, named
        # in no `key_spaces` entry: their ids would fuse unasked.
        "fallback-branches-coincide": _key_space_pair(None, None),
        # Two key spaces of one side whose key is one property-branch field
        # would share its lookup column.
        "key-spaces-share-a-branch-key": _key_space_pair("one", "two", lid_branch=True),
        # ... even when a member declares that field as a secondary identity.
        "key-spaces-share-an-authored-branch-key": _key_space_pair(
            "one",
            "two",
            lid_branch=True,
            r_secondaries=[{"name": "legacy", "properties": ["lid"]}],
        ),
        # One origin demotes two key field sets, so each is named
        # `<origin>__<field>`, and a member already declares `l__p`.
        "fallback-key-name-like-a-secondary": _fallback_key_pair(
            right_secondaries=[{"name": "l__p", "properties": ["s"]}]
        ),
        # A re-keyed cluster demotes both members' `p`, named by the origins.
        "origin-invalid-name": _rekeyed_pair("union-left", "union-right"),
        "origin-equal-names": _rekeyed_pair("same", "same"),
        "origin-named-like-a-secondary": _rekeyed_pair(
            "l",
            "r",
            left_vertex=_natural(
                "A",
                secondary_identities=[{"name": "l", "properties": ["q"]}],
            ),
        ),
        "edge-kind-clash": _edge_pair(
            {"source": "A", "target": "X", "relation": "r"},
            {
                "source": "B",
                "target": "Y",
                "relation": "r",
                "type": "indirect",
                "by": "M",
            },
        ),
        "edge-property-type-clash": _edge_pair(
            {
                "source": "A",
                "target": "X",
                "relation": "r",
                "properties": [{"name": "w", "type": "INT"}],
            },
            {
                "source": "B",
                "target": "Y",
                "relation": "r",
                "properties": [{"name": "w", "type": "STRING"}],
            },
        ),
    }


#: Merges that must succeed *and* draw no objection. The preview reporting a
#: problem where merge has none is the other half of the invariant, and the
#: name-conflict policies are where the union passes can most easily
#: over-report: they rename the right side after the composite relabel, so a
#: pass that models only one of the two sees collisions that do not happen.
def _clean_cases() -> dict[str, tuple[GraphManifest, GraphManifest, MergeManifestsOp]]:
    agreeing_edge_left = {"source": "A", "target": "X", "relation": "r"}
    agreeing_edge_right = {"source": "B", "target": "Y", "relation": "r"}
    cases = {}
    for policy in ("prefix_right", "union_right"):
        cases[f"agreeing-edges-{policy}"] = (
            _schema_manifest("union-left", _EDGE_LEFT, [agreeing_edge_left]),
            _schema_manifest("union-right", _EDGE_RIGHT, [agreeing_edge_right]),
            MergeManifestsOp(
                vertex_equivalences=_EDGE_CLUSTERS,
                name_conflict=policy,
            ),
        )
    cases["shared-name-prefixed"] = (
        _schema_manifest("union-left", [_natural("Same")], []),
        _schema_manifest("union-right", [_natural("Same")], []),
        MergeManifestsOp(name_conflict="prefix_right"),
    )
    cases["key-space-names-agree"] = _key_space_pair("kl", "kl")
    cases["key-space-names-differ"] = _key_space_pair("one", "two")
    # Under the fallback, the router's records complete each member's own
    # branch: nothing is attached, so two key spaces are no ambiguity.
    cases["fallback-router-across-key-spaces"] = _key_space_pair(
        "one", "two", both_router=True
    )
    cases["key-spaces-agree-on-a-branch-key"] = _key_space_pair(
        "kl", "kl", lid_branch=True
    )
    cases["fallback-key-names"] = _fallback_key_pair()
    cases["demoted-key-reuses-an-authored-secondary"] = _authored_reuse_pair()
    rekeyed_left, rekeyed_right, rekeyed_op = _rekeyed_pair("same", "same")
    cases["origin-equal-names-set-on-the-op"] = (
        rekeyed_left,
        rekeyed_right,
        rekeyed_op.model_copy(update={"origins": {"left": "l", "right": "r"}}),
    )
    cases["untyped-side-gives-way"] = _pair(
        {
            "name": "A",
            "properties": [{"name": "p", "type": "STRING"}],
            "identity": ["p"],
        },
        {
            "name": "B",
            "properties": [{"name": "p", "type": "STRING"}],
            "identity": ["p"],
        },
    )
    type_left, type_right, type_op = _union_cases()["type-clash"]
    cases["type-clash-declared"] = (
        type_left,
        type_right,
        type_op.model_copy(
            update={
                "property_types": MergePropertyTypes(
                    vertices={"Party": {"p": PropertyTypeSpec(type=PropertyType.INT)}}
                )
            }
        ),
    )
    edge_left, edge_right, edge_op = _union_cases()["edge-property-type-clash"]
    cases["edge-type-clash-declared"] = (
        edge_left,
        edge_right,
        edge_op.model_copy(
            update={
                "property_types": MergePropertyTypes(
                    edges={"r": {"w": PropertyTypeSpec(type=PropertyType.INT)}}
                )
            }
        ),
    )
    return cases


#: Refusals the structural pass is deliberately not asked to anticipate, keyed
#: by exception type, with the reason. An entry here is a documented exemption;
#: anything else that classifies to nothing **fails** the invariant below
#: rather than skipping it, which is how every union refusal stayed invisible
#: while the suite was green.
NOT_ANTICIPATED: dict[str, str] = {}


def _all_cases(
    left: GraphManifest, right: GraphManifest, canonical_map: CanonicalMap
) -> dict[str, tuple[GraphManifest, GraphManifest, MergeManifestsOp]]:
    """Every case as a ``(left, right, op)`` triple.

    The example-backed rows share one pair of manifests; the union rows each
    bring their own, because the example pair cannot express what they test.
    """
    cases: dict[str, tuple[GraphManifest, GraphManifest, MergeManifestsOp]] = {
        name: (left, right, op) for name, op in _cases(canonical_map).items()
    }
    cases.update(_union_cases())
    cases.update(_clean_cases())
    return cases


@pytest.mark.parametrize(
    "case", sorted([*_cases(CanonicalMap()), *_union_cases(), *_clean_cases()])
)
def test_whatever_compose_refuses_the_structural_pass_also_found(
    case, left, right, canonical_map
):
    """The one invariant holding the preview and merge together.

    Both call the same checks, so a refusal the structural pass missed means
    the preview stopped somewhere merge did not — and a preview that says
    "nothing wrong" about a pair merge refuses is worse than no preview.
    """
    manifests = _all_cases(left, right, canonical_map)[case]
    case_left, case_right, op = manifests

    attempted = preview_merge(case_left, case_right, op)
    # The structural pass on its own: what the preview reports when merge is
    # never run, which is how `--plot` on a refused run uses it.
    alone = preview_merge(case_left, case_right, op, attempt=False)
    structural = {f.kind for f in alone.findings if f.severity == "possible"}

    if attempted.outcome.status == "merged":
        assert not [f for f in attempted.findings if f.severity == "refusal"]
        assert not structural, f"{case} merges but the preview objected"
        return

    wanted = expected_kinds(attempted.outcome)
    assert wanted, (
        f"{case}: merge refused with an unclassifiable "
        f"{attempted.outcome.error_type} (check={attempted.outcome.check!r}). "
        "Give the refusal a typed error carrying `check`, or record it in "
        "NOT_ANTICIPATED with the reason it is exempt — an empty expectation "
        "used to skip this assertion, which is how a whole class of refusals "
        f"stayed invisible. Message: {attempted.outcome.message}"
    )
    assert wanted & structural, (
        f"{case}: merge refused with {sorted(wanted)}, "
        f"the structural pass saw {sorted(structural)}"
    )


@pytest.mark.parametrize(
    "case",
    ["origin-invalid-name", "origin-equal-names", "origin-named-like-a-secondary"],
)
def test_an_origin_no_demoted_key_can_be_named_by_is_refused_and_found(case):
    case_left, case_right, op = _union_cases()[case]

    attempted = preview_merge(case_left, case_right, op)
    alone = preview_merge(case_left, case_right, op, attempt=False)

    assert attempted.outcome.status == "refused"
    assert attempted.outcome.check == "origin"
    assert "origin" in {f.kind for f in alone.findings if f.severity == "possible"}


def test_an_invalid_origin_finding_is_about_the_classes_it_names_keys_of():
    """``C ~ D`` agrees on its key ``k``, so neither origin names anything there."""
    shared = {
        "name": "C",
        "properties": [
            {"name": "k", "type": "STRING"},
            {"name": "q", "type": "STRING"},
        ],
        "identity": ["k"],
    }
    preview = preview_merge(
        _schema_manifest("union-left", [_natural("A"), shared], []),
        _schema_manifest("union-right", [_natural("B"), {**shared, "name": "D"}], []),
        MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(left="A", right="B", into="Party", identity=["q"]),
                VertexEquivalence(left="C", right="D", into="Place", identity=["k"]),
            ]
        ),
        attempt=False,
    )

    origin = [f for f in preview.findings if f.kind == "origin"]
    assert len(origin) == 2
    assert all(f.nodes == ["merged:Party"] for f in origin)


def test_a_name_that_cannot_name_a_key_space_is_refused_and_found():
    case_left, case_right, op = _union_cases()["key-space-invalid-name"]

    attempted = preview_merge(case_left, case_right, op)
    alone = preview_merge(case_left, case_right, op, attempt=False)

    assert attempted.outcome.status == "refused"
    assert attempted.outcome.check == "key-space"
    assert "key-space" in {f.kind for f in alone.findings if f.severity == "possible"}


@pytest.mark.parametrize(
    ("case", "check", "kind"),
    [
        ("key-space-named-like-a-secondary", "key-space", "key-space"),
        ("attached-across-key-spaces", "ambiguous-reference", "ambiguous-reference"),
        ("fallback-branches-coincide", "key-space", "key-space"),
        ("key-spaces-share-a-branch-key", "key-space", "key-space"),
        ("key-spaces-share-an-authored-branch-key", "key-space", "key-space"),
        ("fallback-key-name-like-a-secondary", "key-space", "key-space"),
    ],
)
def test_a_key_space_refusal_is_found_without_merging(case, check, kind):
    case_left, case_right, op = _union_cases()[case]

    attempted = preview_merge(case_left, case_right, op)
    alone = preview_merge(case_left, case_right, op, attempt=False)

    assert attempted.outcome.status == "refused"
    assert attempted.outcome.check == check
    assert kind in {f.kind for f in alone.findings if f.severity == "possible"}


@pytest.mark.parametrize("case", sorted(_cases(CanonicalMap())))
def test_a_preview_survives_a_round_trip_through_json(case, left, right, canonical_map):
    """It is an API payload as much as a picture, so it has to serialize."""
    preview = preview_merge(left, right, _cases(canonical_map)[case])

    payload = preview.to_dict()
    restored = MergePreview.model_validate(json.loads(json.dumps(payload)))

    assert restored.to_dict() == payload
    assert len(restored.nodes) == len(preview.nodes)
    assert restored.outcome.status == preview.outcome.status


# ── attached producers and the routing table ────────────────────────────────


def _attach_triple() -> tuple[GraphManifest, GraphManifest, MergeManifestsOp]:
    """``[L1, L2] ~ R`` on a derived name, with a resource of every role.

    ``r_l1``, ``r_l2`` and ``r_r`` own the key; ``r_both`` routes both left
    members without a derived branch, so it is attached; ``r_ref`` only looks
    ``L1`` up, so it is a pinned reference. ``r_both`` also writes ``Z``, which
    ``r_l1`` looks up: owner before attacher and writer before referrer form a
    cycle, so the declared order is kept.
    """

    def side(
        name: str, vertices: list[dict], resources: list[dict], edges: list[dict]
    ) -> GraphManifest:
        manifest = GraphManifest.from_config(
            {
                "schema": {
                    "metadata": {"name": name, "version": "1.0.0"},
                    "graph": {
                        "vertex_config": {"vertices": vertices},
                        "edge_config": {"edges": edges},
                    },
                },
                "ingestion_model": {"resources": resources},
            }
        )
        manifest.finish_init()
        return manifest

    def keyed(name: str, key: str) -> dict:
        return {"name": name, "properties": [key, "name"], "identity": [key]}

    left = side(
        "kl",
        [keyed("L1", "lid"), keyed("L2", "lid"), keyed("Z", "zid")],
        [
            {
                "name": "r_both",
                "pipeline": [
                    {
                        "vertex_router": {
                            "type_field": "kind",
                            "type_map": {"l1": "L1", "l2": "L2"},
                            "type_map_only": True,
                        }
                    },
                    {"vertex": "Z"},
                ],
            },
            {
                "name": "r_l1",
                "pipeline": [{"vertex": "L1"}, {"vertex": "Z", "lookup_only": True}],
            },
            {"name": "r_l2", "pipeline": [{"vertex": "L2"}]},
            {
                "name": "r_ref",
                "pipeline": [
                    {"vertex": "Z"},
                    {"vertex": "L1", "lookup_only": True},
                    {"source": "L1", "target": "Z"},
                ],
            },
        ],
        [{"source": "L1", "target": "Z"}],
    )
    right = side(
        "kr", [keyed("R", "rid")], [{"name": "r_r", "pipeline": [{"vertex": "R"}]}], []
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left=["L1", "L2"],
                right="R",
                into="Asset",
                **split_identity(
                    [
                        DerivedKey(
                            name="name_key",
                            sources={
                                r: DerivationSpec(input=["name"])
                                for r in ("r_l1", "r_l2", "r_r")
                            },
                        ),
                    ]
                ),
            )
        ]
    )
    return left, right, op


def test_an_attaching_merge_notes_attached_resources_shared_spaces_and_unmet_order():
    left, right, op = _attach_triple()

    preview = preview_merge(left, right, op)

    assert preview.outcome.status == "merged", preview.outcome.message
    assert not preview.blocking, [f.message for f in preview.blocking]
    notes = {f.kind: f for f in preview.findings if f.severity == "note"}
    assert "r_both" in notes["attached"].message
    assert "'kl'" in notes["attached"].message
    assert "L1" in notes["shared_key_space"].message
    assert "L2" in notes["shared_key_space"].message
    order = [f.message for f in preview.findings if f.kind == "attach_order"]
    assert any(m.startswith("resource 'r_both' runs before 'r_l1'") for m in order)


def test_the_routing_table_names_every_producer_of_a_merged_class_by_role():
    left, right, op = _attach_triple()

    preview = preview_merge(left, right, op)

    routes = {
        (row.resource, row.side): (row.vertex, row.members, row.role, row.key)
        for row in preview.routing
    }
    assert routes[("r_l1", "left")] == ("Asset", ("L1",), "owner", "id")
    assert routes[("r_l2", "left")] == ("Asset", ("L2",), "owner", "id")
    assert routes[("r_r", "right")] == ("Asset", ("R",), "owner", "id")
    assert routes[("r_both", "left")] == ("Asset", ("L1", "L2"), "attached", "kl")
    assert routes[("r_ref", "left")] == ("Asset", ("L1",), "reference", "kl")


def test_the_routing_table_renders_one_block_per_merged_class():
    left, right, op = _attach_triple()

    lines = routing_table(preview_merge(left, right, op).routing)

    assert lines[0].split() == ["merged", "resource", "side", "members", "role", "key"]
    assert lines[1].split()[0] == "Asset", "a block opens with its class"
    attached = next(line for line in lines if "r_both" in line)
    assert attached.split()[-5:] == ["left", "L1,", "L2", "attached", "kl"]
    assert routing_table([]) == []


def test_routing_rows_survive_a_round_trip_through_json():
    left, right, op = _attach_triple()
    preview = preview_merge(left, right, op)

    payload = preview.to_dict()
    restored = MergePreview.model_validate(json.loads(json.dumps(payload)))

    assert restored.routing == preview.routing
    assert restored.to_dict() == payload


# ── classification ──────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("check", "expected"),
    [
        ("near-collision", "near-collision"),
        ("canonical-split", "name-collision"),
        ("ambiguous-reference", "ambiguous-reference"),
        ("identity-disagreement", "identity-disagreement"),
        ("identity-coverage", "identity-coverage"),
        ("identity-collision", "identity-collision"),
        ("origin", "origin"),
        ("key-space", "key-space"),
        # A name too long for the target.
        ("identifier", "key-space"),
        # What the schema union refuses.
        ("property-type-conflict", "property-type-conflict"),
        ("property-units-conflict", "property-units-conflict"),
        ("property-type-declaration", "dangling-entry"),
        ("identity-mode-conflict", "identity-mode-conflict"),
        ("identity-funnel-conflict", "identity-funnel-conflict"),
        ("secondary-identity-conflict", "secondary-identity-conflict"),
        ("edge-type-disagreement", "edge-type-disagreement"),
    ],
)
def test_a_refusals_check_names_its_finding_kind(check, expected):
    assert kind_for_check(check) == expected


def test_a_check_with_no_finding_kind_falls_back_to_the_type():
    assert (
        kind_for_check("dangling-entry", "MergeIdentityError") == "ambiguous-reference"
    )
    assert kind_for_check("not-a-kind") == "disagreement"


def test_a_naming_refusal_carries_the_kind_of_every_problem():
    """Classified by its findings, never by its message."""
    outcome = MergeOutcome(
        status="refused",
        error_type="MergeNamingError",
        message="2 problems with the declarations",
        kinds=["unnamed-cluster", "dangling-entry"],
    )
    assert expected_kinds(outcome) == frozenset({"unnamed-cluster", "dangling-entry"})


def test_an_unclassifiable_refusal_asserts_nothing():
    outcome = MergeOutcome(
        status="refused", error_type="ValueError", message="something deeper"
    )
    assert expected_kinds(outcome) == frozenset()


def test_every_type_keyed_expectation_is_a_refusal_class():
    """``_KINDS_BY_TYPE`` is keyed by the exception classes themselves.

    A renamed or deleted refusal class is now a ``NameError`` when this module
    is imported, so the old failure -- a key matching nothing, and refusals
    quietly classifying to nothing -- cannot happen. What still needs asserting
    is the derived index: ``error_type`` arrives as a serialized string, and it
    is looked up by name.
    """
    from graflo.architecture.evolution.preview import (
        _KINDS_BY_TYPE,
        _KINDS_BY_TYPE_NAME,
    )

    for exc in _KINDS_BY_TYPE:
        assert isinstance(exc, type) and issubclass(exc, BaseException), (
            f"_KINDS_BY_TYPE is keyed on {exc!r}, which is not an exception class"
        )

    assert _KINDS_BY_TYPE_NAME == {
        exc.__name__: kinds for exc, kinds in _KINDS_BY_TYPE.items()
    }
    assert len(_KINDS_BY_TYPE_NAME) == len(_KINDS_BY_TYPE), (
        "two refusal classes share a name; the serialized error_type is ambiguous"
    )


def test_every_union_refusal_carries_a_check():
    """A refusal without one classifies to nothing, and the invariant skips it.

    The kernel's own guard: ``merge_vertex_models`` and ``merge_edge_pair``
    raise only typed refusals, and every one of them names its rule. The single
    exception is the empty-input guard, which is a programming error rather
    than an authoring one.
    """
    import inspect

    from graflo.architecture.evolution import merge_core

    source = inspect.getsource(merge_core)
    bare = [
        line.strip()
        for line in source.splitlines()
        if line.strip().startswith("raise ValueError(")
    ]
    assert len(bare) == 1, (
        f"expected only the empty-input guard to raise a bare ValueError, found {bare}"
    )
