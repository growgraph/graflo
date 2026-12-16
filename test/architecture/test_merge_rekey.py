"""Re-keying a merged class: how a cluster's identity is replaced, and what survives.

Two classes aligned on a property that is neither side's key -- ``X`` on
``name``, ``Y`` on ``cname`` -- merged into ``Z``. Each test states one rule of
how the merged identity is chosen, which pre-merge keys stay addressable as
secondary identities, and what happens to resources that only reference the
merged class.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Literal

import pytest

from graflo.architecture.contract.ingestion.steps.models import (
    ActorConfig,
    EdgeActorConfig,
    VertexActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    AlignmentConflictError,
    CanonicalMap,
    DerivationSpec,
    DerivedKey,
    IdentityReplacement,
    MergeIdentityError,
    MergeManifestsOp,
    NaturalIdentityTarget,
    PropertyEquivalence,
    ReplaceIdentityOp,
    VertexEquivalence,
    apply_evolution,
    merge_manifests,
)
from graflo.architecture.evolution.ops.accept import accept_of
from graflo.architecture.evolution.preview import preview_merge
from graflo.architecture.evolution.rewrite import collect_endpoint_selectors
from graflo.hq.document_caster import DocumentCaster
from graflo.hq.ingestion_parameters import IngestionParams
from test.architecture.identity_decl import identity_plan, split_identity

NAME_EQUIVALENCE = PropertyEquivalence(left="name", right="cname", into="name")


def _side_a(*, reference_step: dict | None = None) -> GraphManifest:
    """X keyed by ``x_id``; ``Ap`` relates to X through a reference-only resource."""
    x_step = (
        reference_step
        if reference_step is not None
        else {
            "vertex": "X",
            "lookup_only": True,
        }
    )
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "a", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "X",
                                "properties": [
                                    {"name": "x_id", "type": "STRING"},
                                    {"name": "name", "type": "STRING"},
                                ],
                                "identity": ["x_id"],
                            },
                            {
                                "name": "Ap",
                                "properties": [{"name": "ap_id", "type": "STRING"}],
                                "identity": ["ap_id"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": [{"source": "Ap", "target": "X", "relation": "owns"}]
                    },
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": "r_x", "pipeline": [{"vertex": "X"}]},
                    {
                        "name": "r_ap",
                        "pipeline": [
                            {"vertex": "Ap"},
                            x_step,
                            {"source": "Ap", "target": "X", "relation": "owns"},
                        ],
                    },
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _side_b(*, properties: list[str | dict[str, str]] | None = None) -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "b", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Y",
                                "properties": [
                                    {"name": p, "type": "STRING"} if p == "y_id" else p
                                    for p in properties or ["y_id", "cname"]
                                ],
                                "identity": ["y_id"],
                            }
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [{"name": "r_y", "pipeline": [{"vertex": "Y"}]}]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _name_key(name: str = "name_key", **sources: DerivationSpec) -> DerivedKey:
    """A derived branch each side computes from its own raw name column."""
    return DerivedKey(
        name=name,
        sources=sources
        or {
            "r_x": DerivationSpec(input=["name"]),
            "r_y": DerivationSpec(input=["cname"]),
        },
    )


def _derived_identity(name: str = "name_key") -> list[Any]:
    """``Z`` keyed on a normalized name; ``fallback: own_key`` adds the members' keys."""
    return [_name_key(name)]


def _merge(
    *equivalences: VertexEquivalence,
    left: GraphManifest | None = None,
    right: GraphManifest | None = None,
) -> GraphManifest:
    return merge_manifests(
        left if left is not None else _side_a(),
        right if right is not None else _side_b(),
        MergeManifestsOp(
            vertex_equivalences=[
                e.model_copy(update={"accept": accept_of("self-relation")})
                for e in equivalences
            ],
            canonical_maps={"left": CanonicalMap(vertices={"Ap": "Zp"})},
        ),
        bump_version=False,
    )


def _z(manifest: GraphManifest):
    assert manifest.graph_schema is not None
    return manifest.graph_schema.core_schema.vertex_config["Z"]


def _secondaries(manifest: GraphManifest) -> dict[str, list[str]]:
    return {s.name: list(s.properties) for s in _z(manifest).secondary_identities}


def _pipeline(manifest: GraphManifest, resource: str) -> list[ActorConfig]:
    assert manifest.ingestion_model is not None
    return next(
        r.pipeline for r in manifest.ingestion_model.resources if r.name == resource
    )


def _vertex_step(pipeline: list[ActorConfig], vertex: str) -> VertexActorConfig:
    return next(
        step
        for step in pipeline
        if isinstance(step, VertexActorConfig) and step.vertex == vertex
    )


def _edge_steps(pipeline: list[ActorConfig], relation: str) -> list[EdgeActorConfig]:
    return [
        step
        for step in pipeline
        if isinstance(step, EdgeActorConfig) and step.relation == relation
    ]


def _router_and_edge(
    pipeline: list[ActorConfig],
) -> tuple[VertexRouterActorConfig, EdgeActorConfig]:
    """The ``RA`` resource: a router, a ``WorkOrder`` vertex and one edge."""
    router, _work_order, edge = pipeline
    assert isinstance(router, VertexRouterActorConfig)
    assert isinstance(edge, EdgeActorConfig)
    return router, edge


class TestDeclaredIdentityCoverage:
    def test_natural_key_a_member_does_not_declare_is_refused(self) -> None:
        """``Y`` has no ``name``: every ``Y`` record would complete no key."""
        with pytest.raises(MergeIdentityError, match="right:Y") as excinfo:
            _merge(VertexEquivalence(left="X", right="Y", into="Z", identity=["name"]))
        assert excinfo.value.check == "identity-coverage"

    def test_natural_key_every_member_carries_is_accepted(self) -> None:
        """The one field-set every member carries replaces their disagreeing keys.

        Appending it to ``[x_id, y_id]`` would build a key no record carries.
        """
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                identity=["name"],
                properties=[NAME_EQUIVALENCE],
            )
        )
        assert _z(merged).identity == ["name"]
        assert _secondaries(merged) == {"a": ["a__x_id"], "b": ["b__y_id"]}

    def test_natural_key_honours_retire_keep(self) -> None:
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                retire="keep",
                identity=["name"],
                properties=[NAME_EQUIVALENCE],
            )
        )
        assert _z(merged).identity == ["name"]
        assert _secondaries(merged) == {}

    def test_a_single_property_branch_is_a_natural_key_not_a_funnel(self) -> None:
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                identity=["name"],
                properties=[NAME_EQUIVALENCE],
            )
        )
        assert _z(merged).identity_funnel is None
        assert _z(merged).identity == ["name"]

    def test_funnel_a_member_completes_no_branch_of_is_refused(self) -> None:
        """``Y`` carries neither ``name`` (it has ``cname``) nor ``x_id``."""
        with pytest.raises(MergeIdentityError, match="right:Y") as excinfo:
            _merge(
                VertexEquivalence(
                    left="X", right="Y", into="Z", identity=["name", "x_id"]
                )
            )
        assert excinfo.value.check == "identity-coverage"

    def test_funnel_every_member_completes_a_branch_of_is_accepted(self) -> None:
        merged = _merge(
            VertexEquivalence(left="X", right="Y", into="Z", identity=["name", "y_id"])
        )
        funnel = _z(merged).identity_funnel
        assert funnel is not None
        assert [b.id for b in funnel.branches] == ["name", "y_id"]

    def test_a_funnel_over_a_member_declaring_id_is_refused(self) -> None:
        """A funnel's synthetic key is ``id``; a real ``id`` column would be lost."""
        with pytest.raises(MergeIdentityError, match="right:Y") as excinfo:
            _merge(
                VertexEquivalence(
                    left="X", right="Y", into="Z", identity=["x_id", "y_id"]
                ),
                right=_side_b(
                    properties=[
                        {"name": "y_id", "type": "STRING"},
                        "cname",
                        {"name": "id", "type": "STRING"},
                    ]
                ),
            )
        assert excinfo.value.check == "identity-collision"


class TestDerivedIdentityDemotesMemberKeys:
    def test_member_keys_become_secondaries_without_being_listed(self) -> None:
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                **split_identity(_derived_identity()),
                fallback="own_key",
            )
        )
        assert _z(merged).identity == ["id"]
        assert _secondaries(merged) == {"a": ["a__x_id"], "b": ["b__y_id"]}

    def test_retire_keep_opts_out(self) -> None:
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                retire="keep",
                **split_identity(_derived_identity()),
            )
        )
        assert _secondaries(merged) == {}

    def test_target_named_like_a_members_own_key_is_a_collision(self) -> None:
        """Deriving ``x_id`` would overwrite the key ``X`` records carry."""
        with pytest.raises(AlignmentConflictError, match="identity collision"):
            _merge(
                VertexEquivalence(
                    left="X",
                    right="Y",
                    into="Z",
                    **split_identity(_derived_identity(name="x_id")),
                    fallback="own_key",
                )
            )

    def test_a_property_branch_may_name_a_members_own_key(self) -> None:
        """Keying on a member's own key is a property branch, not a collision."""
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                **split_identity([_name_key("match_key"), "x_id", "y_id"]),
            )
        )
        funnel = _z(merged).identity_funnel
        assert funnel is not None
        assert [b.id for b in funnel.branches] == ["match_key", "x_id", "y_id"]

    def test_raw_column_named_like_the_other_sides_rename_target_is_accepted(
        self,
    ) -> None:
        """``r_x`` reads its own raw ``name``; B renaming ``cname`` onto it is B's affair."""
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                properties=[NAME_EQUIVALENCE],
                **split_identity(_derived_identity()),
                fallback="own_key",
            )
        )
        assert _z(merged).identity == ["id"]


class TestDigestField:
    """Where a funnel stores its digest: ``id`` by default, or ``digest_property``."""

    def test_a_member_keeps_id_when_the_digest_is_stored_elsewhere(self) -> None:
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                identity=["x_id", "y_id"],
                digest_property="cid",
            ),
            right=_side_b(
                properties=[
                    {"name": "y_id", "type": "STRING"},
                    "cname",
                    {"name": "id", "type": "STRING"},
                ]
            ),
        )
        assert _z(merged).identity == ["cid"]
        assert _z(merged).identity_funnel is not None
        assert "id" in _z(merged).property_names

    def test_a_derived_identity_stores_its_digest_in_digest_field(self) -> None:
        """A derived branch names the digest's input; ``id`` stays a real column."""
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                **split_identity(_derived_identity(name="new_id")),
                fallback="own_key",
                digest_property="cid",
            ),
            right=_side_b(
                properties=[
                    {"name": "y_id", "type": "STRING"},
                    "cname",
                    {"name": "id", "type": "STRING"},
                ]
            ),
        )
        assert _z(merged).identity == ["cid"]
        caster = DocumentCaster(merged.require_ingestion_model())
        result = asyncio.run(
            caster.cast_batch(
                [{"y_id": "y1", "cname": "Acme", "id": "own-1"}],
                "r_y",
                params=IngestionParams(),
            )
        )
        [doc] = result.graph.vertices["Z"]
        assert doc["id"] == "own-1"
        assert doc["cid"] and doc["cid"] != "own-1"

    def test_a_digest_field_a_member_declares_is_refused(self) -> None:
        with pytest.raises(MergeIdentityError, match="`cname`") as excinfo:
            _merge(
                VertexEquivalence(
                    left="X",
                    right="Y",
                    into="Z",
                    identity=["x_id", "y_id"],
                    digest_property="cname",
                )
            )
        assert excinfo.value.check == "identity-collision"

    @pytest.mark.parametrize(
        "identity",
        [[_name_key("cid"), "x_id"], ["cid", "x_id"], [["cid", "name"], "x_id"]],
        ids=["derived", "property", "composite"],
    )
    def test_a_digest_field_named_like_a_branch_is_refused(
        self, identity: list[Any]
    ) -> None:
        """The cast drops the digest property from records: that branch could not fire."""
        with pytest.raises(ValueError, match="not where it is stored"):
            VertexEquivalence(
                left="X", right="Y", **split_identity(identity), digest_property="cid"
            )

    @pytest.mark.parametrize(
        "identity", [None, ["name"], [["name", "x_id"]]], ids=["none", "one", "pair"]
    )
    def test_digest_field_without_a_funnel_is_refused(
        self, identity: list[Any] | None
    ) -> None:
        with pytest.raises(ValueError, match="digest_property 'cid'"):
            VertexEquivalence(
                left="X", right="Y", **split_identity(identity), digest_property="cid"
            )

    def test_the_default_digest_field_is_id(self) -> None:
        merged = _merge(
            VertexEquivalence(left="X", right="Y", into="Z", identity=["x_id", "y_id"])
        )
        assert _z(merged).identity == ["id"]

    @pytest.mark.parametrize(
        ("digest_property", "colliding"),
        [("id", True), ("cid", False)],
        ids=["default", "elsewhere"],
    )
    def test_the_preview_tests_the_declared_digest_field(
        self, digest_property: str, colliding: bool
    ) -> None:
        preview = preview_merge(
            _side_a(),
            _side_b(
                properties=[
                    {"name": "y_id", "type": "STRING"},
                    "cname",
                    {"name": "id", "type": "STRING"},
                ]
            ),
            MergeManifestsOp(
                vertex_equivalences=[
                    VertexEquivalence(
                        left="X",
                        right="Y",
                        into="Z",
                        identity=["x_id", "y_id"],
                        digest_property=digest_property,
                        accept=accept_of("self-relation"),
                    )
                ],
                canonical_maps={"left": CanonicalMap(vertices={"Ap": "Zp"})},
            ),
        )
        kinds = {f.kind for f in preview.findings}
        assert ("identity-collision" in kinds) is colliding


def _keyed_side(
    name: str,
    vertex: dict,
    metadata: str,
    resource: str,
    *,
    step: dict | None = None,
) -> GraphManifest:
    """One side holding *vertex* (named *name*) and a resource creating it."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": metadata, "version": "1.0.0"},
                "graph": {
                    "vertex_config": {"vertices": [{"name": name, **vertex}]},
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": resource, "pipeline": [step or {"vertex": name}]}
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _merge_sides(
    equivalence: VertexEquivalence, left: GraphManifest, right: GraphManifest
) -> GraphManifest:
    """Merge two single-class sides, with no canonical map."""
    return merge_manifests(
        left,
        right,
        MergeManifestsOp(vertex_equivalences=[equivalence]),
        bump_version=False,
    )


def _y_side(**vertex: Any) -> GraphManifest:
    return _keyed_side(
        "Y",
        {
            "properties": [
                {"name": "y_id", "type": "STRING"},
                {"name": "cname", "type": "STRING"},
            ],
            **vertex,
        },
        "b",
        "r_y",
    )


_DIGEST_MODES = {
    "funnel": {
        "identity_funnel": {"branches": [{"id": "by_y", "properties": ["y_id"]}]}
    },
    "hash": {"hash_identity_properties": ["y_id"]},
}
_GENERATED_MODES = {"blank": {"blank": True}, "assigned": {"assigned": True}}


class TestSyntheticMemberKeys:
    """A digest member's key field is no property its records carry.

    The cast replaces a record's own value there with the digest, and a re-key
    sets the member's digest aside, so the field reaches no record of the
    merged class. A blank or assigned key is different: the cast keeps a value
    the record supplies, so it stays a carried property.
    """

    @pytest.mark.parametrize("mode", _DIGEST_MODES.values(), ids=_DIGEST_MODES)
    def test_a_derived_identity_over_a_digest_member_keyed_in_id_is_accepted(
        self, mode: dict
    ) -> None:
        """``Y`` keys on a digest in ``id``; the merged digest may go there too."""
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                **split_identity(_derived_identity()),
                fallback="own_key",
            ),
            right=_y_side(**mode),
        )
        assert _z(merged).identity == ["id"]
        assert _z(merged).identity_funnel is not None

    @pytest.mark.parametrize("mode", _GENERATED_MODES.values(), ids=_GENERATED_MODES)
    def test_a_digest_over_a_supplied_blank_or_assigned_key_is_refused(
        self, mode: dict
    ) -> None:
        """``Y``'s records may supply their ``id``; the digest would replace it."""
        with pytest.raises(MergeIdentityError, match="right:Y") as excinfo:
            _merge(
                VertexEquivalence(
                    left="X",
                    right="Y",
                    into="Z",
                    **split_identity(_derived_identity()),
                    fallback="own_key",
                ),
                right=_y_side(**mode),
            )
        assert excinfo.value.check == "identity-collision"

    @pytest.mark.parametrize("mode", _DIGEST_MODES.values(), ids=_DIGEST_MODES)
    def test_a_funnel_over_a_digest_member_with_a_real_id_is_refused(
        self, mode: dict
    ) -> None:
        """``Y``'s digest is in ``uid``; its ``id`` is a real column the digest would replace."""
        with pytest.raises(MergeIdentityError, match="right:Y") as excinfo:
            _merge(
                VertexEquivalence(
                    left="X", right="Y", into="Z", identity=["x_id", "y_id"]
                ),
                right=_y_side(
                    properties=[
                        {"name": "y_id", "type": "STRING"},
                        "cname",
                        {"name": "id", "type": "STRING"},
                    ],
                    identity=["uid"],
                    **mode,
                ),
            )
        assert excinfo.value.check == "identity-collision"

    @pytest.mark.parametrize("mode", _DIGEST_MODES.values(), ids=_DIGEST_MODES)
    def test_the_preview_finds_the_same_collision(self, mode: dict) -> None:
        preview = preview_merge(
            _side_a(),
            _y_side(
                properties=[
                    {"name": "y_id", "type": "STRING"},
                    "cname",
                    {"name": "id", "type": "STRING"},
                ],
                identity=["uid"],
                **mode,
            ),
            MergeManifestsOp(
                vertex_equivalences=[
                    VertexEquivalence(
                        left="X",
                        right="Y",
                        into="Z",
                        identity=["x_id", "y_id"],
                        accept=accept_of("self-relation"),
                    )
                ],
                canonical_maps={"left": CanonicalMap(vertices={"Ap": "Zp"})},
            ),
        )
        assert "identity-collision" in {f.kind for f in preview.findings}

    def test_the_preview_finds_no_collision_with_a_members_own_key(self) -> None:
        preview = preview_merge(
            _side_a(),
            _y_side(**_DIGEST_MODES["funnel"]),
            MergeManifestsOp(
                vertex_equivalences=[
                    VertexEquivalence(
                        left="X",
                        right="Y",
                        into="Z",
                        **split_identity(_derived_identity()),
                        fallback="own_key",
                        accept=accept_of("self-relation"),
                    )
                ],
                canonical_maps={"left": CanonicalMap(vertices={"Ap": "Zp"})},
            ),
        )
        assert "identity-collision" not in {f.kind for f in preview.findings}

    @pytest.mark.parametrize("mode", _DIGEST_MODES.values(), ids=_DIGEST_MODES)
    def test_a_members_old_digest_field_leaves_the_merged_class(
        self, mode: dict
    ) -> None:
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                identity=["x_id", "y_id"],
                digest_property="cid",
            ),
            right=_y_side(identity=["uid"], **mode),
        )
        assert _z(merged).identity == ["cid"]
        assert "uid" not in _z(merged).property_names

    def test_a_step_mapping_into_the_old_digest_field_loses_that_entry(self) -> None:
        """The field leaves the class, so a ``from`` entry into it leaves the step."""
        right = _keyed_side(
            "Y",
            {
                "properties": [{"name": "y_id", "type": "STRING"}, "cname"],
                "identity": ["uid"],
                **_DIGEST_MODES["hash"],
            },
            "b",
            "r_y",
            step={
                "vertex": "Y",
                "from": {"uid": "legacy_uid", "y_id": "y_id", "cname": "cname"},
            },
        )
        merged = merge_manifests(
            _side_a(),
            right,
            MergeManifestsOp(
                vertex_equivalences=[
                    VertexEquivalence(
                        left="X",
                        right="Y",
                        into="Z",
                        identity=["x_id", "y_id"],
                        digest_property="cid",
                        accept=accept_of("self-relation"),
                    )
                ],
                canonical_maps={"left": CanonicalMap(vertices={"Ap": "Zp"})},
            ),
            bump_version=False,
            strict_references=True,
        )
        step = _vertex_step(_pipeline(merged, "r_y"), "Z")
        assert step.from_doc == {"y_id": "y_id", "cname": "cname"}

    def test_a_derived_identity_over_digest_members_only_lowers_to_the_funnel(
        self,
    ) -> None:
        """No member has a natural key: the class is keyed by the funnel alone."""
        x = _keyed_side(
            "X",
            {
                "properties": [
                    {"name": "x_id", "type": "STRING"},
                    {"name": "name", "type": "STRING"},
                ],
                "hash_identity_properties": ["x_id"],
            },
            "a",
            "r_x",
        )
        merged = _merge_sides(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                **split_identity(_derived_identity()),
                fallback="own_key",
            ),
            x,
            _y_side(**_DIGEST_MODES["hash"]),
        )
        funnel = _z(merged).identity_funnel
        assert funnel is not None
        assert _z(merged).identity == ["id"]
        assert funnel.branches[0].id == "name_key"

    @pytest.mark.parametrize("mode", _GENERATED_MODES.values(), ids=_GENERATED_MODES)
    def test_a_blank_or_assigned_key_covers_a_declared_key(self, mode: dict) -> None:
        """``Y``'s records may supply their ``id``, so a key over it covers them."""
        x = _keyed_side(
            "X",
            {
                "properties": [
                    {"name": "id", "type": "UUID"},
                    {"name": "name", "type": "STRING"},
                ],
                "identity": ["id"],
            },
            "a",
            "r_x",
        )
        merged = _merge_sides(
            VertexEquivalence(left="X", right="Y", into="Z", identity=["id"]),
            x,
            _y_side(**mode),
        )
        assert _z(merged).identity == ["id"]

    def test_a_field_beside_an_assigned_key_is_carried(self) -> None:
        """Only an assigned vertex's first key field is generated; ``tenant`` is real."""
        x = _keyed_side(
            "X",
            {
                "properties": [
                    {"name": "x_id", "type": "STRING"},
                    {"name": "tenant", "type": "STRING"},
                ],
                "identity": ["x_id"],
            },
            "a",
            "r_x",
        )
        merged = _merge_sides(
            VertexEquivalence(left="X", right="Y", into="Z", identity=["tenant"]),
            x,
            _keyed_side(
                "Y",
                {
                    "properties": [{"name": "tenant", "type": "STRING"}],
                    "identity": ["id", "tenant"],
                    "assigned": True,
                },
                "b",
                "r_y",
            ),
        )
        assert _z(merged).identity == ["tenant"]


def _owns_edge(pipeline: list[ActorConfig]) -> EdgeActorConfig:
    (edge,) = _edge_steps(pipeline, "owns")
    return edge


def _cast_graph(merged: GraphManifest, resource: str, rows: list[dict]):
    caster = DocumentCaster(merged.require_ingestion_model())
    return asyncio.run(
        caster.cast_batch(rows, resource, params=IngestionParams())
    ).graph


class TestResourcesOutsideTheDerivedBranches:
    def test_an_upserting_producer_no_derived_branch_names_is_attached(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """``r_ap`` carries ``X``'s own key and nothing of the new one.

        It finds ``Z`` by that key -- the secondary named by its origin -- and
        writes onto the node it finds; its edge follows without a selector.
        """
        with caplog.at_level(logging.INFO):
            merged = _merge(
                VertexEquivalence(
                    left="X", right="Y", into="Z", **split_identity(_derived_identity())
                ),
                left=_side_a(reference_step={"vertex": "X"}),
            )
        pipeline = _pipeline(merged, "r_ap")
        z_step = _vertex_step(pipeline, "Z")
        assert z_step.find == "a"
        assert not z_step.lookup_only
        assert collect_endpoint_selectors([_owns_edge(pipeline)]) == []
        assert "r_ap" in caplog.text and "'a'" in caplog.text

    def test_a_resource_completing_a_property_branch_is_not_attached(self) -> None:
        """``r_ap`` derives no ``match_key``, but its ``X`` records carry ``x_id``.

        They key on the ``x_id`` branch, so the resource keeps upserting ``Z``.
        """
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                **split_identity([_name_key("match_key"), "x_id", "y_id"]),
            ),
            left=_side_a(reference_step={"vertex": "X"}),
        )
        z_step = _vertex_step(_pipeline(merged, "r_ap"), "Z")
        assert not z_step.lookup_only
        assert not z_step.find
        graph = _cast_graph(merged, "r_ap", [{"ap_id": "p1", "x_id": "x1"}])
        assert [doc["x_id"] for doc in graph.vertices["Z"]] == ["x1"]

    def test_under_fallback_a_producer_carrying_the_kept_key_upserts(self) -> None:
        """``r_ap``'s ``X`` records complete the ``a__x_id`` fallback branch."""
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                **split_identity(_derived_identity()),
                fallback="own_key",
            ),
            left=_side_a(reference_step={"vertex": "X"}),
        )
        z_step = _vertex_step(_pipeline(merged, "r_ap"), "Z")
        assert not z_step.lookup_only
        assert not z_step.find
        graph = _cast_graph(merged, "r_ap", [{"ap_id": "p1", "x_id": "x1"}])
        assert [doc["a__x_id"] for doc in graph.vertices["Z"]] == ["x1"]
        assert not graph.attached.get("Z")

    def test_an_attached_record_and_its_edge_use_the_prefixed_key(self) -> None:
        merged = _merge(
            VertexEquivalence(
                left="X", right="Y", into="Z", **split_identity(_derived_identity())
            ),
            left=_side_a(reference_step={"vertex": "X"}),
        )
        graph = _cast_graph(merged, "r_ap", [{"ap_id": "p1", "x_id": "x1"}])
        assert not graph.vertices.get("Z")
        assert graph.attached["Z"] == [{"a__x_id": "x1"}]
        targets = [
            dict(target) for docs in graph.edges.values() for _s, target, *_ in docs
        ]
        assert targets == [{"a__x_id": "x1"}]

    def test_a_resource_that_finds_the_class_creates_none_of_it(self) -> None:
        """Re-reading the union: an attached resource is not an uncovered producer."""
        from graflo.architecture.evolution.alignment import uncovered_producers

        merged = _merge(
            VertexEquivalence(
                left="X", right="Y", into="Z", **split_identity(_derived_identity())
            ),
            left=_side_a(reference_step={"vertex": "X"}),
        )
        plan = identity_plan("Z", *_derived_identity())
        assert uncovered_producers(plan, merged) == []

    def test_retire_keep_leaves_an_uncovered_producer_nothing_to_attach_by(
        self,
    ) -> None:
        with pytest.raises(AlignmentConflictError, match="retire: keep"):
            _merge(
                VertexEquivalence(
                    left="X",
                    right="Y",
                    into="Z",
                    retire="keep",
                    **split_identity(_derived_identity()),
                ),
                left=_side_a(reference_step={"vertex": "X"}),
            )

    def test_members_demoted_to_different_secondaries_are_not_attached(
        self,
    ) -> None:
        """``RA`` routes ``X`` (keyed ``x_id``) and ``C`` (keyed ``c_id``).

        Their keys are two secondaries of ``Z``; one ``find`` cannot serve both.
        """
        with pytest.raises(MergeIdentityError, match="RA") as refused:
            merge_manifests(
                _side_a_two_keyed_members(),
                _side_b(),
                MergeManifestsOp(
                    vertex_equivalences=[
                        VertexEquivalence(
                            left=["X", "C"],
                            right="Y",
                            into="Z",
                            **split_identity(
                                [
                                    _name_key(
                                        r_x=DerivationSpec(input=["name"]),
                                        r_c=DerivationSpec(input=["name"]),
                                        r_y=DerivationSpec(input=["cname"]),
                                    ),
                                ]
                            ),
                            accept=accept_of("self-relation"),
                        )
                    ]
                ),
                bump_version=False,
            )
        assert refused.value.check == "ambiguous-reference"
        assert "find" in str(refused.value)

    def test_a_reference_is_pinned_to_the_demoted_member_key(self) -> None:
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                **split_identity(_derived_identity()),
                fallback="own_key",
            )
        )
        assert collect_endpoint_selectors(_pipeline(merged, "r_ap")) == [("Z", "a")]

    def test_a_pinned_reference_still_emits_its_edge(self) -> None:
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                **split_identity(_derived_identity()),
                fallback="own_key",
            )
        )
        graph = _cast_graph(merged, "r_ap", [{"ap_id": "p1", "x_id": "x1"}])
        assert sum(len(edges) for edges in graph.edges.values()) == 1

    def test_a_declared_identity_change_pins_references_too(self) -> None:
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                identity=["name"],
                properties=[NAME_EQUIVALENCE],
            )
        )
        assert collect_endpoint_selectors(_pipeline(merged, "r_ap")) == [("Z", "a")]


def _side_a_two_keyed_members() -> GraphManifest:
    """``X`` keyed ``x_id`` and ``C`` keyed ``c_id``; ``RA`` routes rows to either."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "a", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "X",
                                "properties": [
                                    {"name": "x_id", "type": "STRING"},
                                    {"name": "name", "type": "STRING"},
                                ],
                                "identity": ["x_id"],
                            },
                            {
                                "name": "C",
                                "properties": [
                                    {"name": "c_id", "type": "STRING"},
                                    {"name": "name", "type": "STRING"},
                                ],
                                "identity": ["c_id"],
                            },
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": "r_x", "pipeline": [{"vertex": "X"}]},
                    {"name": "r_c", "pipeline": [{"vertex": "C"}]},
                    {
                        "name": "RA",
                        "pipeline": [
                            {
                                "type": "vertex_router",
                                "type_field": "assetType",
                                "vertex_from_map": {
                                    "X": {"x_id": "blaId"},
                                    "C": {"c_id": "blaId"},
                                },
                            }
                        ],
                    },
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


# ── owners and attached resources: the shape merge attach is built for ──────


def _left_members() -> GraphManifest:
    """``L1``, ``L2`` keyed ``lid``; only ``left_resource_A`` carries the match columns.

    ``left_resource_B`` is declared first and writes ``L1`` with a property.
    """
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "left", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "L1",
                                "properties": [
                                    {"name": "lid", "type": "STRING"},
                                    "l1_note",
                                ],
                                "identity": ["lid"],
                            },
                            {
                                "name": "L2",
                                "properties": [
                                    {"name": "lid", "type": "STRING"},
                                    "l2_note",
                                ],
                                "identity": ["lid"],
                            },
                            {
                                "name": "Site",
                                "properties": [{"name": "site_id", "type": "STRING"}],
                                "identity": ["site_id"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {"source": "L1", "target": "Site", "relation": "located_in"}
                        ]
                    },
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "left_resource_B",
                        "pipeline": [
                            {"vertex": "L1"},
                            {"vertex": "Site"},
                            {
                                "source": "L1",
                                "target": "Site",
                                "relation": "located_in",
                            },
                        ],
                    },
                    {
                        "name": "left_resource_A",
                        "pipeline": [
                            {
                                "type": "vertex_router",
                                "type_field": "kind",
                                "vertex_types": ["L1", "L2"],
                            }
                        ],
                    },
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _right_member() -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "right", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "R",
                                "properties": [
                                    {"name": "rid", "type": "STRING"},
                                    "r_note",
                                ],
                                "identity": ["rid"],
                            }
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": "right_resource_B", "pipeline": [{"vertex": "R"}]},
                    {"name": "right_resource_A", "pipeline": [{"vertex": "R"}]},
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


#: ``L1`` and ``L2`` both key on ``lid``: their ids are one registry.
SHARED_LEFT_KEY_SPACE = {"left": {"L1": "left", "L2": "left"}}


def _asset_op(
    key_spaces: dict[str, dict[str, str]] | None = None,
    *,
    fallback: Literal["own_key"] | None = None,
) -> MergeManifestsOp:
    """``[L1, L2] ~ R`` keyed on two match columns only the ``_A`` resources carry.

    *key_spaces* defaults to :data:`SHARED_LEFT_KEY_SPACE`.
    """
    return MergeManifestsOp.model_validate(
        {
            "vertex_equivalences": [
                {
                    "left": ["L1", "L2"],
                    "right": "R",
                    "into": "Asset",
                    "digest_property": "asset_key",
                    "accept": ["observation-fusion"],
                    "derive": {
                        "phys_a": {
                            "left_resource_A": {"input": ["left_attr_a"]},
                            "right_resource_A": {"input": ["r_attr_a"]},
                        },
                        "phys_b": {
                            "left_resource_A": {
                                "L1": {
                                    "function": "affix_gated_key",
                                    "input": ["left_attr_b"],
                                    "params": {"prefix": "l1_"},
                                },
                                "L2": {
                                    "function": "affix_gated_key",
                                    "input": ["left_attr_b"],
                                    "params": {"prefix": "l2_"},
                                },
                            },
                            "right_resource_A": {"input": ["r_attr_b"]},
                        },
                    },
                    "identity": [["phys_a", "phys_b"]],
                    "fallback": fallback,
                    "key_spaces": SHARED_LEFT_KEY_SPACE
                    if key_spaces is None
                    else key_spaces,
                }
            ]
        }
    )


def _asset_union(**kwargs):
    from graflo.architecture.evolution import merge_manifests_with_report

    return merge_manifests_with_report(
        _left_members(), _right_member(), _asset_op(**kwargs), bump_version=False
    )


class TestOwnersAndAttachedResources:
    def test_other_resources_attach_by_their_sides_origin(self) -> None:
        merged, report = _asset_union()
        left_b = _pipeline(merged, "left_resource_B")
        assert _vertex_step(left_b, "Asset").find == "left"
        right_b = _pipeline(merged, "right_resource_B")
        assert _vertex_step(right_b, "Asset").find == "right"
        assert collect_endpoint_selectors(_edge_steps(left_b, "located_in")) == []
        assert {(a.resource, a.side, a.members, a.key) for a in report.attached} == {
            ("left_resource_B", "left", ("L1",), "left"),
            ("right_resource_B", "right", ("R",), "right"),
        }

    def test_key_owners_are_the_resources_the_identity_names(self) -> None:
        _merged, report = _asset_union()
        assert {(o.resource, o.vertex, o.side, o.members) for o in report.owners} == {
            ("left_resource_A", "Asset", "left", ("L1", "L2")),
            ("right_resource_A", "Asset", "right", ("R",)),
        }

    def test_owners_run_before_the_resources_attached_to_them(self) -> None:
        merged, report = _asset_union()
        order = [r.name for r in merged.require_ingestion_model().resources]
        assert order == [
            "left_resource_A",
            "left_resource_B",
            "right_resource_A",
            "right_resource_B",
        ]
        assert report.order_cycles == []

    def test_same_side_members_sharing_a_key_field_share_one_key_space(self) -> None:
        _merged, report = _asset_union()
        assert [
            (s.vertex, s.side, s.members, s.key) for s in report.shared_key_spaces
        ] == [("Asset", "left", ("L1", "L2"), "left")]

    def test_same_side_members_sharing_a_key_field_unnamed_are_refused(
        self,
    ) -> None:
        """Without ``key_spaces``, ``L1`` and ``L2`` would fall back on one ``lid``."""
        from graflo.architecture.evolution.naming_graph import MergeNamingError

        with pytest.raises(MergeNamingError, match="left:L1 and left:L2") as refused:
            _asset_union(key_spaces={}, fallback="own_key")
        assert "key-space" in {f.check for f in refused.value.findings}
        assert "`key_spaces`" in str(refused.value)

    def test_members_in_one_key_space_fall_back_on_one_branch(self) -> None:
        merged, _report = _asset_union(fallback="own_key")
        asset = merged.require_schema().core_schema.vertex_config["Asset"]
        assert asset.identity_funnel is not None
        assert [b.id for b in asset.identity_funnel.branches] == [
            "phys_a_phys_b",
            "left__lid",
            "right__rid",
        ]

    def test_same_side_members_in_two_key_spaces_are_named_by_them(
        self,
    ) -> None:
        merged, report = _asset_union(key_spaces={"left": {"L1": "l1", "L2": "l2"}})
        asset = merged.require_schema().core_schema.vertex_config["Asset"]
        assert {s.name: list(s.properties) for s in asset.secondary_identities} == {
            "l1": ["l1__lid"],
            "l2": ["l2__lid"],
            "right": ["right__rid"],
        }
        assert report.shared_key_spaces == []
        left_b = _pipeline(merged, "left_resource_B")
        assert _vertex_step(left_b, "Asset").find == "l1"

    def test_a_key_space_both_sides_name_is_refused(self) -> None:
        """A left key space named like the right side's origin joins two id spaces."""
        with pytest.raises(MergeIdentityError, match="different sides") as refused:
            _asset_union(key_spaces={"left": {"L1": "right", "L2": "right"}})
        assert refused.value.check == "key-space"

    def test_an_attached_record_is_cast_onto_its_origin_key(self) -> None:
        merged, _report = _asset_union()
        graph = _cast_graph(
            merged,
            "left_resource_B",
            [{"lid": "7", "l1_note": "n", "site_id": "s1"}],
        )
        assert graph.attached["Asset"] == [{"left__lid": "7", "l1_note": "n"}]
        targets = [dict(source) for docs in graph.edges.values() for source, *_ in docs]
        assert targets == [{"left__lid": "7"}]


def _cyclic_side() -> GraphManifest:
    """``r1`` writes ``P`` and references ``Q``; ``r2`` writes ``Q`` and references ``P``."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "cyclic", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "P",
                                "properties": [{"name": "p_id", "type": "STRING"}],
                                "identity": ["p_id"],
                            },
                            {
                                "name": "Q",
                                "properties": [{"name": "q_id", "type": "STRING"}],
                                "identity": ["q_id"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {"source": "P", "target": "Q", "relation": "pq"},
                            {"source": "Q", "target": "P", "relation": "qp"},
                        ]
                    },
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "r1",
                        "pipeline": [
                            {"vertex": "P"},
                            {"vertex": "Q", "lookup_only": True},
                            {"source": "P", "target": "Q", "relation": "pq"},
                        ],
                    },
                    {
                        "name": "r2",
                        "pipeline": [
                            {"vertex": "Q"},
                            {"vertex": "P", "lookup_only": True},
                            {"source": "Q", "target": "P", "relation": "qp"},
                        ],
                    },
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def test_a_sides_own_order_is_kept_with_its_referrer_first() -> None:
    """``r_ap`` looks ``X`` up before ``r_x`` writes it, as its side declares."""
    from graflo.architecture.evolution import merge_manifests_with_report

    left = _side_a()
    reordered = GraphManifest.from_config(
        {
            **left.to_dict(skip_defaults=True),
            "ingestion_model": {
                "resources": list(
                    reversed(
                        left.to_dict(skip_defaults=True)["ingestion_model"]["resources"]
                    )
                )
            },
        }
    )
    reordered.finish_init()
    merged, report = merge_manifests_with_report(
        reordered, _side_b(), MergeManifestsOp(), bump_version=False
    )
    assert [r.name for r in merged.require_ingestion_model().resources] == [
        "r_ap",
        "r_x",
        "r_y",
    ]
    assert report.order_cycles == []


def test_a_resource_order_cycle_across_sides_keeps_the_declared_order() -> None:
    """``r1`` on the left and ``r2`` on the right each reference what the other writes."""
    from graflo.architecture.evolution import merge_manifests_with_report

    def only(name: str) -> GraphManifest:
        doc = _cyclic_side().to_dict(skip_defaults=True)
        resources = doc["ingestion_model"]["resources"]
        doc["ingestion_model"]["resources"] = [
            r for r in resources if r["name"] == name
        ]
        manifest = GraphManifest.from_config(doc)
        manifest.finish_init()
        return manifest

    merged, report = merge_manifests_with_report(
        only("r1"),
        only("r2"),
        MergeManifestsOp(name_conflict="union_right"),
        bump_version=False,
    )
    assert [r.name for r in merged.require_ingestion_model().resources] == [
        "r1",
        "r2",
    ]
    assert [(c.resource, c.before, c.vertex) for c in report.order_cycles] == [
        ("r1", "r2", "Q")
    ]


def _side_a_routed() -> GraphManifest:
    """``X`` and ``C`` keyed on ``x_id``; ``RA`` routes work-order rows to either by type."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "a", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "X",
                                "properties": [
                                    {"name": "x_id", "type": "STRING"},
                                    {"name": "name", "type": "STRING"},
                                ],
                                "identity": ["x_id"],
                            },
                            {
                                "name": "C",
                                "properties": [{"name": "x_id", "type": "STRING"}],
                                "identity": ["x_id"],
                            },
                            {
                                "name": "WorkOrder",
                                "properties": [
                                    {"name": "work_order_id", "type": "STRING"}
                                ],
                                "identity": ["work_order_id"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {
                                "source": "WorkOrder",
                                "target": "X",
                                "relation": "targets",
                            },
                            {
                                "source": "WorkOrder",
                                "target": "C",
                                "relation": "targets",
                            },
                        ]
                    },
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": "r_x", "pipeline": [{"vertex": "X"}]},
                    {
                        "name": "RA",
                        "pipeline": [
                            {
                                "from": {"x_id": "blaId"},
                                "type": "vertex_router",
                                "type_field": "assetType",
                            },
                            {
                                "role": "work_order",
                                "type": "vertex",
                                "vertex": "WorkOrder",
                            },
                            {
                                "relation": "targets",
                                "source": "WorkOrder",
                                "target_role": "assetType",
                                "type": "edge",
                            },
                        ],
                    },
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _side_a_routed_with(resources: list[dict]) -> GraphManifest:
    """:func:`_side_a_routed`'s schema, ingested by *resources*."""
    left = _side_a_routed()
    side = GraphManifest.from_config(
        {
            **left.to_dict(skip_defaults=True),
            "ingestion_model": {"resources": resources},
        }
    )
    side.finish_init()
    return side


def _merge_routed(
    *, right: GraphManifest | None = None, router_scope: str = "side"
) -> GraphManifest:
    return merge_manifests(
        _side_a_routed(),
        right if right is not None else _side_b(),
        MergeManifestsOp.model_validate(
            {
                "vertex_equivalences": [
                    VertexEquivalence(
                        left="X",
                        right="Y",
                        into="Z",
                        **split_identity(_derived_identity()),
                        accept=accept_of("self-relation"),
                    )
                ],
                "router_scope": router_scope,
            }
        ),
        bump_version=False,
    )


def _side_b_with_org() -> GraphManifest:
    """``Y``, plus ``Org``: a class only this side declares, keyed like A's machines."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "b", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Y",
                                "properties": [
                                    {"name": "y_id", "type": "STRING"},
                                    "cname",
                                ],
                                "identity": ["y_id"],
                            },
                            {
                                "name": "Org",
                                "properties": [{"name": "x_id", "type": "STRING"}],
                                "identity": ["x_id"],
                            },
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": "r_y", "pipeline": [{"vertex": "Y"}]},
                    {"name": "r_org", "pipeline": [{"vertex": "Org"}]},
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _cast_ra(merged: GraphManifest, rows: list[dict]):
    caster = DocumentCaster(merged.require_ingestion_model())
    return asyncio.run(caster.cast_batch(rows, "RA", params=IngestionParams())).graph


class TestRoutersKeepToTheirSide:
    """After the union, a value passed through could name the other side's classes."""

    ORG_ROW = [{"blaId": "o7", "assetType": "Org", "work_order_id": "w1"}]

    def test_a_router_is_closed_over_its_own_side(self) -> None:
        """Renamed classes keep their entries; the rest are listed as themselves."""
        router, _edge = _router_and_edge(_pipeline(_merge_routed(), "RA"))
        assert router.type_map == {"X": "Z", "C": "C", "WorkOrder": "WorkOrder"}
        assert router.type_map_only is True

    def test_a_value_only_the_other_side_declares_is_skipped(self) -> None:
        graph = _cast_ra(_merge_routed(right=_side_b_with_org()), self.ORG_ROW)
        assert not graph.vertices.get("Org")
        assert not [edge_id for edge_id, docs in graph.edges.items() if docs]

    def test_router_scope_union_keeps_the_router_open(self) -> None:
        merged = _merge_routed(right=_side_b_with_org(), router_scope="union")
        router, _edge = _router_and_edge(_pipeline(merged, "RA"))
        assert not router.type_map_only
        graph = _cast_ra(merged, self.ORG_ROW)
        assert [dict(d) for d in graph.vertices["Org"]] == [{"x_id": "o7"}]


class TestOpenRoutersInResourceOrder:
    """Under ``router_scope: union`` a router reaches every class by pass-through."""

    @staticmethod
    def _ra(*extra: dict) -> dict:
        router, work_order, edge = _side_a_routed().to_dict(skip_defaults=True)[
            "ingestion_model"
        ]["resources"][1]["pipeline"]
        return {"name": "RA", "pipeline": [router, *extra, work_order, edge]}

    @staticmethod
    def _order(left: GraphManifest) -> tuple[list[str], list]:
        from graflo.architecture.evolution import merge_manifests_with_report

        merged, report = merge_manifests_with_report(
            left,
            _side_b_with_org(),
            MergeManifestsOp.model_validate(
                {
                    "vertex_equivalences": [
                        VertexEquivalence(
                            left="X",
                            right="Y",
                            into="Z",
                            **split_identity(_derived_identity()),
                            accept=accept_of("self-relation"),
                        )
                    ],
                    "router_scope": "union",
                }
            ),
            bump_version=False,
        )
        router = next(
            step
            for step in _pipeline(merged, "RA")
            if isinstance(step, VertexRouterActorConfig)
        )
        assert not router.type_map_only
        assert router.find == {"Z": "a"}
        return [r.name for r in merged.require_ingestion_model().resources], [
            (c.resource, c.before, c.vertex) for c in report.order_cycles
        ]

    def test_its_lookup_declared_before_the_writer_keeps_its_sides_order(
        self,
    ) -> None:
        """``RA`` looks ``C`` up before ``r_c`` writes it, as its side declares."""
        order, cycles = self._order(
            _side_a_routed_with(
                [
                    {"name": "r_x", "pipeline": [{"vertex": "X"}]},
                    self._ra({"vertex": "C", "lookup_only": True}),
                    {"name": "r_c", "pipeline": [{"vertex": "C"}]},
                ]
            )
        )
        assert order == ["r_x", "RA", "r_c", "r_y", "r_org"]
        assert cycles == []

    def test_it_runs_after_the_writers_of_the_class_it_finds(self) -> None:
        """``RA`` finds ``Z`` by ``a``, the key its own side's ``r_x`` writes."""
        order, cycles = self._order(
            _side_a_routed_with(
                [self._ra(), {"name": "r_x", "pipeline": [{"vertex": "X"}]}]
            )
        )
        assert order == ["r_x", "RA", "r_y", "r_org"]
        assert cycles == []

    def test_it_is_not_a_writer_of_the_classes_it_passes_through(self) -> None:
        """``r_c_ref`` only references ``C``; ``RA`` need not run before it."""
        order, cycles = self._order(
            _side_a_routed_with(
                [
                    {"name": "r_x", "pipeline": [{"vertex": "X"}]},
                    {
                        "name": "r_c_ref",
                        "pipeline": [
                            {"vertex": "WorkOrder"},
                            {"vertex": "C", "lookup_only": True},
                            {
                                "source": "WorkOrder",
                                "target": "C",
                                "relation": "targets",
                            },
                        ],
                    },
                    self._ra(),
                ]
            )
        )
        assert order == ["r_x", "r_c_ref", "RA", "r_y", "r_org"]
        assert cycles == []


class TestRoutedReferences:
    """A router that references ``X`` among other classes it routes to."""

    def test_only_the_merged_class_is_attached(self) -> None:
        router, edge = _router_and_edge(_pipeline(_merge_routed(), "RA"))
        assert router.find == {"Z": "a"}
        assert not router.lookup_only
        assert not edge.target_match

    def test_the_merged_class_is_attached_and_the_rest_still_written(self) -> None:
        caster = DocumentCaster(_merge_routed().require_ingestion_model())
        rows = [
            {"blaId": "x1", "assetType": "X", "work_order_id": "w1"},
            {"blaId": "k9", "assetType": "C", "work_order_id": "w1"},
        ]
        graph = asyncio.run(
            caster.cast_batch(rows, "RA", params=IngestionParams())
        ).graph
        assert not graph.vertices.get("Z")
        assert graph.attached["Z"] == [{"a__x_id": "x1"}]
        assert [dict(d) for d in graph.vertices["C"]] == [{"x_id": "k9"}]
        targets = {
            edge_id[1]: [dict(t) for _s, t, *_ in docs]
            for edge_id, docs in graph.edges.items()
        }
        assert targets == {"Z": [{"a__x_id": "x1"}], "C": [{"x_id": "k9"}]}

    def test_members_sharing_a_demoted_key_are_one_reference(self) -> None:
        """A router reaches every member on its side; one key serves them all."""
        left = _side_a_routed()
        side = GraphManifest.from_config(
            {
                **left.to_dict(skip_defaults=True),
                "ingestion_model": {
                    "resources": [
                        {
                            "name": "RA",
                            "pipeline": [
                                {
                                    "from": {"x_id": "blaId"},
                                    "type": "vertex_router",
                                    "type_field": "assetType",
                                    "lookup_only": True,
                                },
                                {"role": "work_order", "vertex": "WorkOrder"},
                                {
                                    "relation": "targets",
                                    "source": "WorkOrder",
                                    "target_role": "assetType",
                                    "type": "edge",
                                },
                            ],
                        }
                    ]
                },
            }
        )
        side.finish_init()
        merged = merge_manifests(
            side,
            _side_b(properties=[{"name": "y_id", "type": "STRING"}, "cname"]),
            MergeManifestsOp(
                vertex_equivalences=[
                    VertexEquivalence(
                        left=["X", "C"],
                        right="Y",
                        into="Z",
                        identity=["x_id", "y_id"],
                        accept=accept_of("self-relation"),
                    )
                ],
            ),
            bump_version=False,
        )
        _router, edge = _router_and_edge(_pipeline(merged, "RA"))
        assert edge.target_match == {"Z": "a"}


def _side_a_linked() -> GraphManifest:
    """``LT`` is a link table: a router per role, each reaching ``X`` and ``C``."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "a", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "X",
                                "properties": [
                                    {"name": "x_id", "type": "STRING"},
                                    {"name": "name", "type": "STRING"},
                                ],
                                "identity": ["x_id"],
                            },
                            {
                                "name": "C",
                                "properties": [{"name": "x_id", "type": "STRING"}],
                                "identity": ["x_id"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": [{"source": "X", "target": "C", "relation": "linked"}]
                    },
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": "r_x", "pipeline": [{"vertex": "X"}]},
                    {
                        "name": "LT",
                        "pipeline": [
                            {
                                "type": "vertex_router",
                                "role": "source",
                                "type_field": "source_type",
                                "from": {"x_id": "source_id"},
                            },
                            {
                                "type": "vertex_router",
                                "role": "target",
                                "type_field": "target_type",
                                "from": {"x_id": "target_id"},
                            },
                            {
                                "type": "edge",
                                "source_role": "source",
                                "target_role": "target",
                                "relation": "linked",
                            },
                        ],
                    },
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def test_a_link_table_attaches_the_merged_class_in_both_roles() -> None:
    """One derivation cannot serve two roles; attaching needs none."""
    merged = merge_manifests(
        _side_a_linked(),
        _side_b(),
        MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(
                    left="X",
                    right="Y",
                    into="Z",
                    **split_identity(_derived_identity()),
                    accept=accept_of("self-relation"),
                )
            ]
        ),
        bump_version=False,
    )
    source, target, edge = _pipeline(merged, "LT")
    assert isinstance(source, VertexRouterActorConfig)
    assert isinstance(target, VertexRouterActorConfig)
    assert source.find == {"Z": "a"}
    assert target.find == {"Z": "a"}
    assert not source.lookup_only and not target.lookup_only
    assert collect_endpoint_selectors([edge]) == []

    graph = _cast_graph(
        merged,
        "LT",
        [
            {
                "source_type": "X",
                "source_id": "x1",
                "target_type": "C",
                "target_id": "c1",
            }
        ],
    )
    assert not graph.vertices.get("Z")
    assert [dict(d) for d in graph.attached["Z"]] == [{"a__x_id": "x1"}]
    assert [dict(d) for d in graph.vertices["C"]] == [{"x_id": "c1"}]
    ((z, c, _props),) = graph.edges[("Z", "C", "linked")]
    assert (dict(z), dict(c)) == ({"a__x_id": "x1"}, {"x_id": "c1"})


class TestDerivedBranchDerivations:
    def test_a_derivation_that_cannot_bind_its_inputs_is_refused(self) -> None:
        """``normalized_key`` (the default) takes one value; two inputs cannot bind."""
        with pytest.raises(AlignmentConflictError, match="derivation signature"):
            _merge(
                VertexEquivalence(
                    left="X",
                    right="Y",
                    into="Z",
                    **split_identity(
                        [
                            _name_key(
                                r_x=DerivationSpec(input=["name", "x_id"]),
                                r_y=DerivationSpec(input=["cname"]),
                            ),
                        ]
                    ),
                    fallback="own_key",
                )
            )

    def test_derived_records_fuse_on_the_normalized_name(self) -> None:
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                **split_identity(_derived_identity()),
                fallback="own_key",
            )
        )
        caster = DocumentCaster(merged.require_ingestion_model())
        ids = []
        for resource, row in (
            ("r_x", {"x_id": "x1", "name": "Acme"}),
            ("r_y", {"y_id": "y1", "cname": " ACME "}),
        ):
            result = asyncio.run(
                caster.cast_batch([row], resource, params=IngestionParams())
            )
            ids.extend(doc["id"] for doc in result.graph.vertices["Z"])
        assert len(ids) == 2
        assert ids[0] == ids[1]


def test_pin_to_retired_rewrites_flat_edge_steps() -> None:
    """A flat ``{source, target}`` edge step is an edge step too."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "a", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "X",
                                "properties": [
                                    {"name": "x_id", "type": "STRING"},
                                    {"name": "name", "type": "STRING"},
                                ],
                                "identity": ["x_id"],
                            },
                            {
                                "name": "P",
                                "properties": [{"name": "p_id", "type": "STRING"}],
                                "identity": ["p_id"],
                            },
                        ]
                    },
                    "edge_config": {"edges": [{"source": "P", "target": "X"}]},
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "flat",
                        "pipeline": [
                            {"vertex": "P"},
                            {"vertex": "X", "lookup_only": True},
                            {"source": "P", "target": "X"},
                        ],
                    }
                ]
            },
        }
    )
    manifest.finish_init()
    out = apply_evolution(
        manifest,
        [
            ReplaceIdentityOp(
                replacements={
                    "X": IdentityReplacement(
                        to=NaturalIdentityTarget(identity=["name"]),
                        retire_as="by_x_id",
                        endpoints="pin_to_retired",
                    )
                }
            )
        ],
    )
    assert out.ingestion_model is not None
    assert collect_endpoint_selectors(out.ingestion_model.resources[0].pipeline) == [
        ("X", "by_x_id")
    ]


def _preview(identity: list[Any], *, fallback: Literal["own_key"] | None = None):
    from graflo.architecture.evolution.preview import preview_merge

    return preview_merge(
        _side_a(),
        _side_b(),
        MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(
                    left="X",
                    right="Y",
                    into="Z",
                    **split_identity(identity),
                    fallback=fallback,
                    accept=accept_of("self-relation"),
                )
            ],
            canonical_maps={"left": CanonicalMap(vertices={"Ap": "Zp"})},
        ),
    )


def test_preview_notes_a_demoted_key_is_now_a_lookup() -> None:
    """A member whose records complete two funnel branches loses its dedup key.

    ``X`` records derive ``name_key`` and carry ``x_id`` alike, so one seen with
    and without a name keys twice; ``x_id`` is only a lookup now. One property
    branch per member leaves each member a single completable branch.
    """
    preview = _preview(_derived_identity(), fallback="own_key")
    assert preview.outcome.status == "merged"
    notes = [f for f in preview.findings if f.kind == "lookup_demotion"]
    assert len(notes) == 2
    assert any("secondary 'a'" in n.message for n in notes)
    assert any("secondary 'b'" in n.message for n in notes)
    assert all(n.severity == "note" and n not in preview.blocking for n in notes)

    per_member = _preview(["x_id", "y_id"])
    assert per_member.outcome.status == "merged"
    assert not [f for f in per_member.findings if f.kind == "lookup_demotion"]


def test_a_merge_that_pins_a_left_reference_is_recordable() -> None:
    """The pinned left pipeline is an edit a merge commit has to express."""
    from graflo.architecture.evolution.merge3 import build_merge_recipe
    from graflo.architecture.evolution.merge_commit import build_merge_commit

    left, right = _side_a(), _side_b()
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                **split_identity(_derived_identity()),
                fallback="own_key",
                accept=accept_of("self-relation"),
            )
        ],
        canonical_maps={"left": CanonicalMap(vertices={"Ap": "Zp"})},
    )
    merged = merge_manifests(left, right, op, bump_version=False)
    assert collect_endpoint_selectors(_pipeline(merged, "r_ap")) == [("Z", "a")]

    entry = build_merge_commit(
        left,
        merged,
        parents=["a" * 12, "b" * 12],
        recipe=build_merge_recipe(left, right, op),
        right=right,
    )

    assert "replace_resources" in [o.op for o in entry.ops]


# ── demoted keys are named by their origin ──────────────────────────────────


def _named_side(
    side: GraphManifest, name: str, *, secondaries: list[dict] | None = None
) -> GraphManifest:
    """*side* with its schema renamed, and *secondaries* authored on its first class."""
    payload = side.to_dict(skip_defaults=True)
    payload["schema"]["metadata"]["name"] = name
    if secondaries is not None:
        vertex = payload["schema"]["core_schema"]["vertex_config"]["vertices"][0]
        vertex["secondary_identities"] = secondaries
    manifest = GraphManifest.from_config(payload)
    manifest.finish_init()
    return manifest


def _side_a_two_keys() -> GraphManifest:
    """``X`` keyed ``x_id`` and ``W`` keyed ``w_id``: one origin, two key field sets."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "a", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "X",
                                "properties": [
                                    {"name": "x_id", "type": "STRING"},
                                    {"name": "name", "type": "STRING"},
                                ],
                                "identity": ["x_id"],
                            },
                            {
                                "name": "W",
                                "properties": [
                                    {"name": "w_id", "type": "STRING"},
                                    {"name": "name", "type": "STRING"},
                                ],
                                "identity": ["w_id"],
                            },
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": "r_x", "pipeline": [{"vertex": "X"}]},
                    {"name": "r_w", "pipeline": [{"vertex": "W"}]},
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _side_a_two_members_on(key: str) -> GraphManifest:
    """``X`` and ``W`` both keyed on *key*, each written by its own resource."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "a", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": member,
                                "properties": [key, "name"],
                                "identity": [key],
                            }
                            for member in ("X", "W")
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": "r_x", "pipeline": [{"vertex": "X"}]},
                    {"name": "r_w", "pipeline": [{"vertex": "W"}]},
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _side_b_composite() -> GraphManifest:
    """``Y`` keyed on the composite ``[y_id, site]``."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "b", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Y",
                                "properties": [
                                    {"name": "y_id", "type": "STRING"},
                                    {"name": "site", "type": "STRING"},
                                    "cname",
                                ],
                                "identity": ["y_id", "site"],
                            }
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [{"name": "r_y", "pipeline": [{"vertex": "Y"}]}]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _two_cluster_sides(
    *, w_secondaries: list[dict] | None = None
) -> tuple[GraphManifest, GraphManifest]:
    """``X ~ Y`` and ``W ~ V``: ``W`` and ``V`` share their key ``w_id``.

    Re-keyed on ``w_id``, ``W ~ V`` demotes nothing; *w_secondaries* are
    declared on ``W``.
    """

    def side(name: str, vertices: list[dict]) -> GraphManifest:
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
                },
            }
        )
        manifest.finish_init()
        return manifest

    w = {
        "name": "W",
        "properties": [{"name": "w_id", "type": "STRING"}],
        "identity": ["w_id"],
    }
    if w_secondaries is not None:
        w["properties"] = ["w_id", "label"]
        w["secondary_identities"] = w_secondaries
    return (
        side(
            "a",
            [
                {
                    "name": "X",
                    "properties": [
                        {"name": "x_id", "type": "STRING"},
                        {"name": "name", "type": "STRING"},
                    ],
                    "identity": ["x_id"],
                },
                w,
            ],
        ),
        side(
            "b",
            [
                {
                    "name": "Y",
                    "properties": [{"name": "y_id", "type": "STRING"}, "cname"],
                    "identity": ["y_id"],
                },
                {
                    "name": "V",
                    "properties": [{"name": "w_id", "type": "STRING"}],
                    "identity": ["w_id"],
                },
            ],
        ),
    )


def _rekey(**updates) -> VertexEquivalence:
    """``X ~ Y`` re-keyed on ``name``, so both members' own keys are demoted."""
    payload: dict = {
        "left": "X",
        "right": "Y",
        "into": "Z",
        "identity": ["name"],
        "properties": [NAME_EQUIVALENCE],
        **updates,
    }
    payload.update(split_identity(payload.pop("identity"), payload.pop("derive", None)))
    return VertexEquivalence(**payload)


def _on_postgres(side: GraphManifest) -> GraphManifest:
    """*side* targeting PostgreSQL."""
    payload = side.to_dict(skip_defaults=True)
    payload["schema"]["db_profile"] = {"db_flavor": "postgres"}
    manifest = GraphManifest.from_config(payload)
    manifest.finish_init()
    return manifest


def _long_origin_op(left_origin: str) -> MergeManifestsOp:
    """``X ~ Y`` re-keyed on ``name``, the left's demoted key named by *left_origin*."""
    return MergeManifestsOp(
        vertex_equivalences=[_rekey(accept=accept_of("self-relation"))],
        origins={"left": left_origin, "right": "b"},
    )


def _two_clusters(left_origin: str | None = None) -> MergeManifestsOp:
    """``X ~ Y`` re-keyed on ``name``, and ``W ~ V`` on their shared key."""
    return MergeManifestsOp(
        vertex_equivalences=[
            _rekey(accept=accept_of("self-relation")),
            VertexEquivalence(left="W", right="V", into="U", identity=["w_id"]),
        ],
        origins=None if left_origin is None else {"left": left_origin, "right": "b"},
    )


class TestOriginNaming:
    """A demoted key is named by the side it came from: property and secondary."""

    def test_a_demoted_key_field_is_prefixed_by_its_origin(self) -> None:
        merged = _merge(_rekey())
        names = set(_z(merged).property_names)
        assert {"a__x_id", "b__y_id"} <= names
        assert not {"x_id", "y_id"} & names

    def test_the_prefixed_property_reads_the_raw_column(self) -> None:
        """The prefix is a property rename: pipelines map it from the raw field."""
        merged = _merge(_rekey())
        from_doc = _vertex_step(_pipeline(merged, "r_x"), "Z").from_doc
        assert from_doc is not None
        assert from_doc["a__x_id"] == "x_id"
        caster = DocumentCaster(merged.require_ingestion_model())
        result = asyncio.run(
            caster.cast_batch(
                [{"x_id": "x1", "name": "n1"}], "r_x", params=IngestionParams()
            )
        )
        (doc,) = result.graph.vertices["Z"]
        assert doc["a__x_id"] == "x1"

    def test_every_field_of_a_composite_key_is_prefixed(self) -> None:
        merged = _merge(_rekey(), right=_side_b_composite())
        assert _secondaries(merged)["b"] == ["b__y_id", "b__site"]

    def test_two_key_field_sets_from_one_origin_are_named_by_their_fields(
        self,
    ) -> None:
        merged = merge_manifests(
            _side_a_two_keys(),
            _side_b(),
            MergeManifestsOp(
                vertex_equivalences=[
                    VertexEquivalence(
                        left=["X", "W"],
                        right="Y",
                        into="Z",
                        identity=["name"],
                        properties=[NAME_EQUIVALENCE],
                        accept=accept_of("observation-fusion"),
                    )
                ]
            ),
            bump_version=False,
        )
        assert _secondaries(merged) == {
            "a__x_id": ["a__x_id"],
            "a__w_id": ["a__w_id"],
            "b": ["b__y_id"],
        }

    def test_a_field_named_key_an_authored_secondary_already_takes_is_refused(
        self,
    ) -> None:
        """``a__x_id`` names ``X``'s demoted key, but ``Y`` declares it over ``extra``."""
        right = _named_side(
            _side_b(properties=[{"name": "y_id", "type": "STRING"}, "cname", "extra"]),
            "b",
            secondaries=[{"name": "a__x_id", "properties": ["extra"]}],
        )
        with pytest.raises(MergeIdentityError, match="'a__x_id'") as excinfo:
            merge_manifests(
                _side_a_two_keys(),
                right,
                MergeManifestsOp(
                    vertex_equivalences=[
                        VertexEquivalence(
                            left=["X", "W"],
                            right="Y",
                            into="Z",
                            identity=["name"],
                            properties=[NAME_EQUIVALENCE],
                            accept=accept_of("observation-fusion"),
                        )
                    ]
                ),
                bump_version=False,
            )
        assert excinfo.value.check == "key-space"

    def test_two_key_spaces_of_one_side_on_one_branch_key_are_refused(
        self,
    ) -> None:
        """``X`` and ``W`` both key on ``lid``, a property branch, in two key spaces.

        The branch keeps ``lid``'s spelling, so both keys would be one lookup
        column: an id of one key space would find a node of the other.
        """
        with pytest.raises(MergeIdentityError, match="'one'") as excinfo:
            merge_manifests(
                _side_a_two_members_on("lid"),
                _side_b(),
                MergeManifestsOp(
                    vertex_equivalences=[
                        VertexEquivalence(
                            left=["X", "W"],
                            right="Y",
                            into="Z",
                            identity=["lid", "y_id"],
                            key_spaces={"left": {"X": "one", "W": "two"}},
                            properties=[NAME_EQUIVALENCE],
                            accept=accept_of("observation-fusion"),
                        )
                    ]
                ),
                bump_version=False,
            )
        assert excinfo.value.check == "key-space"
        assert "'two'" in str(excinfo.value)

    def test_a_demoted_key_answers_to_an_authored_secondary_over_its_fields(
        self,
    ) -> None:
        """``Y`` declares ``legacy`` over ``x_id``: ``X``'s demoted key takes it."""
        right = _named_side(
            _side_b(
                properties=[
                    {"name": "y_id", "type": "STRING"},
                    "cname",
                    {"name": "x_id", "type": "STRING"},
                ]
            ),
            "b",
            secondaries=[{"name": "legacy", "properties": ["x_id"]}],
        )
        merged = _merge(
            VertexEquivalence(left="X", right="Y", into="Z", identity=["x_id", "y_id"]),
            right=right,
        )
        assert _secondaries(merged) == {"legacy": ["x_id"], "b": ["y_id"]}
        assert collect_endpoint_selectors(_pipeline(merged, "r_ap")) == [
            ("Z", "legacy")
        ]

    def test_two_sides_on_one_branch_key_share_the_first_secondary(self) -> None:
        from graflo.architecture.evolution.merge import plan_demoted_key_names

        plan = plan_demoted_key_names(
            "Z",
            [("left", "X", ("lid",), ("lid",)), ("right", "Y", ("lid",), ("lid",))],
            {},
            {"left": "a", "right": "b"},
            {},
        )
        assert plan.names == {("left", "X"): "a", ("right", "Y"): "a"}
        assert [(e.name, e.properties) for e in plan.additions] == [("a", ["lid"])]
        assert not plan.refusals

    def test_key_spaces_of_one_side_on_an_authored_secondary_are_refused(
        self,
    ) -> None:
        """An authored ``legacy`` over ``lid`` is still one column for two key spaces."""
        from graflo.architecture.evolution.merge import plan_demoted_key_names

        plan = plan_demoted_key_names(
            "Z",
            [("left", "X", ("lid",), ("lid",)), ("left", "W", ("lid",), ("lid",))],
            {("left", "X"): "one", ("left", "W"): "two"},
            {"left": "a", "right": "b"},
            {"legacy": ["lid"]},
        )
        assert [refusal.check for refusal in plan.refusals] == ["key-space"]
        assert not plan.additions

    def test_a_key_a_property_branch_names_keeps_its_name(self) -> None:
        """``x_id`` is part of the merged key: renaming it would empty that branch.

        It is still demoted, unprefixed, so a lookup by it finds the node
        whichever branch keyed it.
        """
        merged = _merge(
            VertexEquivalence(left="X", right="Y", into="Z", identity=["x_id", "y_id"])
        )
        assert {"x_id", "y_id"} <= set(_z(merged).property_names)
        assert _secondaries(merged) == {"a": ["x_id"], "b": ["y_id"]}

    def test_a_reference_carrying_a_branch_key_is_pinned_to_its_origin(
        self,
    ) -> None:
        """``r_ap`` carries only ``x_id``; ``X`` owners may key on ``match_key``.

        The primary digest it would compute from the ``x_id`` branch misses an
        owner keyed on the earlier branch; the unprefixed secondary finds it.
        """
        identity: list[Any] = [_name_key("match_key"), "x_id", "y_id"]
        merged = _merge(
            VertexEquivalence(left="X", right="Y", into="Z", **split_identity(identity))
        )

        assert _secondaries(merged) == {"a": ["x_id"], "b": ["y_id"]}
        assert collect_endpoint_selectors(_pipeline(merged, "r_ap")) == [("Z", "a")]
        notes = [
            f
            for f in _preview(identity).findings
            if f.kind == "lookup_demotion" and "secondary 'a'" in f.message
        ]
        assert len(notes) == 1

    def test_origins_on_the_op_override_the_schema_names(self) -> None:
        merged = merge_manifests(
            _side_a(),
            _side_b(),
            MergeManifestsOp(
                vertex_equivalences=[_rekey(accept=accept_of("self-relation"))],
                origins={"left": "maint", "right": "sens"},
            ),
            bump_version=False,
        )
        assert _secondaries(merged) == {
            "maint": ["maint__x_id"],
            "sens": ["sens__y_id"],
        }

    def test_equal_schema_names_without_origins_are_refused(self) -> None:
        with pytest.raises(MergeIdentityError, match="origins") as excinfo:
            _merge(_rekey(), right=_named_side(_side_b(), "a"))
        assert excinfo.value.check == "origin"

    def test_an_invalid_schema_name_without_origins_is_refused(self) -> None:
        with pytest.raises(MergeIdentityError, match="origins") as excinfo:
            _merge(_rekey(), right=_named_side(_side_b(), "source-b"))
        assert excinfo.value.check == "origin"

    @pytest.mark.parametrize(
        ("origin", "reason"),
        [
            ("a__x", "contains '__'"),
            ("identity", "is the selector word 'identity'"),
            ("secondary", "is the selector word 'secondary'"),
            ("1abc", "is not a letter followed by letters, digits or underscores"),
        ],
    )
    def test_an_origin_that_cannot_name_a_key_is_refused_with_its_reason(
        self, origin: str, reason: str
    ) -> None:
        """``__`` would split ambiguously; a selector word names no secondary."""
        with pytest.raises(
            MergeIdentityError,
            match=f"names the left side's demoted keys, but {reason}",
        ) as excinfo:
            merge_manifests(
                _side_a(),
                _side_b(),
                MergeManifestsOp(
                    vertex_equivalences=[_rekey(accept=accept_of("self-relation"))],
                    origins={"left": origin, "right": "b"},
                ),
            )
        assert excinfo.value.check == "origin"

    def test_an_invalid_origin_is_about_the_classes_it_names_keys_of(self) -> None:
        """``W ~ V`` demotes nothing, so the origin names nothing on ``U``."""
        left, right = _two_cluster_sides()
        with pytest.raises(MergeIdentityError, match="contains '__'") as excinfo:
            merge_manifests(left, right, _two_clusters("a__x"))
        assert excinfo.value.subjects == ("merged:Z",)

    def test_an_origin_naming_fallback_keys_is_checked(self) -> None:
        with pytest.raises(
            MergeIdentityError,
            match="names the left side's demoted keys, but is not a letter",
        ) as excinfo:
            merge_manifests(
                _side_a(),
                _side_b(),
                MergeManifestsOp(
                    vertex_equivalences=[
                        _rekey(
                            identity=[_name_key()],
                            fallback="own_key",
                            accept=accept_of("self-relation"),
                        )
                    ],
                    origins={"left": "1abc", "right": "b"},
                ),
            )
        assert excinfo.value.check == "origin"

    def test_an_origin_every_member_overrides_in_key_spaces_names_nothing(
        self,
    ) -> None:
        """``X``'s key space is named, so the invalid left origin names no key."""
        merged = merge_manifests(
            _side_a(),
            _side_b(),
            MergeManifestsOp(
                vertex_equivalences=[
                    _rekey(
                        identity=[_name_key()],
                        fallback="own_key",
                        key_spaces={"left": {"X": "a"}},
                        accept=accept_of("self-relation"),
                    )
                ],
                origins={"left": "1abc", "right": "b"},
                canonical_maps={"left": CanonicalMap(vertices={"Ap": "Zp"})},
            ),
            bump_version=False,
        )
        assert _secondaries(merged) == {"a": ["a__x_id"], "b": ["b__y_id"]}

    def test_an_origin_clash_with_a_secondary_is_about_its_authors_classes(
        self,
    ) -> None:
        """``Z`` demotes ``X``'s key by origin ``a``; ``W`` on ``U`` declares ``a``."""
        left, right = _two_cluster_sides(
            w_secondaries=[{"name": "a", "properties": ["label"]}]
        )
        with pytest.raises(MergeIdentityError, match="left:W declare") as excinfo:
            merge_manifests(left, right, _two_clusters())
        assert excinfo.value.check == "origin"
        assert excinfo.value.subjects == ("merged:U",)

    def test_an_origin_named_like_an_authored_secondary_is_refused(self) -> None:
        left = _named_side(
            _side_a(),
            "a",
            secondaries=[{"name": "a", "properties": ["name"]}],
        )
        with pytest.raises(MergeIdentityError, match="'a'") as excinfo:
            _merge(_rekey(), left=left)
        assert excinfo.value.check == "origin"

    def test_a_union_naming_nothing_by_origin_needs_no_valid_origin(self) -> None:
        """The members agree on their key, so none is demoted: any schema names do."""
        merged = merge_manifests(
            _named_side(_side_a(), "same-name"),
            _named_side(_side_b(), "same-name"),
            MergeManifestsOp(
                vertex_equivalences=[
                    VertexEquivalence(
                        left="X",
                        right="Y",
                        into="Z",
                        properties=[
                            NAME_EQUIVALENCE,
                            PropertyEquivalence(left="x_id", right="y_id", into="x_id"),
                        ],
                        accept=accept_of("self-relation"),
                    )
                ],
                canonical_maps={"left": CanonicalMap(vertices={"Ap": "Zp"})},
            ),
            bump_version=False,
        )
        assert _z(merged).identity == ["x_id"]
        assert _secondaries(merged) == {}

    def test_a_demoted_key_name_too_long_for_postgres_is_refused(self) -> None:
        """``<origin>__x_id`` past 63 bytes would be truncated by PostgreSQL."""
        origin = "a" * 60
        with pytest.raises(MergeIdentityError, match="63") as excinfo:
            merge_manifests(
                _on_postgres(_side_a()),
                _side_b(),
                _long_origin_op(origin),
                bump_version=False,
            )
        assert excinfo.value.check == "identifier"
        assert f"'{origin}__x_id'" in str(excinfo.value)
        assert "66 bytes" in str(excinfo.value)
        assert "set a shorter `origins.left`" in str(excinfo.value)
        assert excinfo.value.subjects == ("merged:Z",)

    def test_a_key_space_too_long_for_postgres_names_key_spaces(self) -> None:
        """The refusal points at what named the key space: here ``key_spaces``."""
        space = "k" * 60
        with pytest.raises(MergeIdentityError, match="63") as excinfo:
            merge_manifests(
                _on_postgres(_side_a()),
                _side_b(),
                MergeManifestsOp(
                    vertex_equivalences=[
                        _rekey(
                            accept=accept_of("self-relation"),
                            key_spaces={"left": {"X": space}},
                        )
                    ]
                ),
                bump_version=False,
            )
        assert excinfo.value.check == "identifier"
        assert f"'{space}__x_id'" in str(excinfo.value)
        assert "`key_spaces` name for the member" in str(excinfo.value)
        assert "origins" not in str(excinfo.value)

    def test_a_demoted_key_name_too_long_for_postgres_is_found_by_preview(
        self,
    ) -> None:
        left, right, op = _on_postgres(_side_a()), _side_b(), _long_origin_op("a" * 60)

        attempted = preview_merge(left, right, op)
        alone = preview_merge(left, right, op, attempt=False)

        assert attempted.outcome.status == "refused"
        assert attempted.outcome.check == "identifier"
        found = [f for f in alone.findings if f.check == "identifier"]
        assert len(found) == 1
        assert found[0].kind == "key-space"
        assert found[0].nodes == ["merged:Z"]

    def test_a_demoted_key_name_within_63_bytes_merges_on_postgres(self) -> None:
        merged = merge_manifests(
            _on_postgres(_side_a()),
            _side_b(),
            _long_origin_op("a" * 57),
            bump_version=False,
        )
        assert f"{'a' * 57}__x_id" in _z(merged).property_names

    def test_a_long_demoted_key_name_merges_off_postgres(self) -> None:
        """Only PostgreSQL truncates: the default target keeps the name whole."""
        merged = merge_manifests(
            _side_a(), _side_b(), _long_origin_op("a" * 60), bump_version=False
        )
        assert f"{'a' * 60}__x_id" in _z(merged).property_names

    def test_an_authored_rename_of_a_demoted_key_is_refused(self) -> None:
        from graflo.architecture.evolution.naming_graph import MergeNamingError

        with pytest.raises(MergeNamingError, match="named by its key space") as excinfo:
            _merge(
                _rekey(
                    properties=[
                        NAME_EQUIVALENCE,
                        PropertyEquivalence(left="x_id", right="y_id", into="key"),
                    ]
                )
            )
        assert "double-home" in {f.kind for f in excinfo.value.findings}

    def test_an_equivalence_keeping_a_demoted_keys_spelling_is_refused(
        self,
    ) -> None:
        """``into: x_id`` would fuse ``Y.ref`` with a key that is renamed away."""
        from graflo.architecture.evolution.naming_graph import MergeNamingError

        with pytest.raises(MergeNamingError, match="named by its key space") as excinfo:
            _merge(
                _rekey(
                    properties=[
                        NAME_EQUIVALENCE,
                        PropertyEquivalence(left="x_id", right="ref", into="x_id"),
                    ]
                ),
                right=_side_b(
                    properties=[{"name": "y_id", "type": "STRING"}, "cname", "ref"]
                ),
            )
        assert "double-home" in {f.kind for f in excinfo.value.findings}
        assert "property branch" in str(excinfo.value)

    def test_a_vocabulary_self_entry_for_a_demoted_key_is_tolerated(self) -> None:
        merged = merge_manifests(
            _side_a(),
            _side_b(),
            MergeManifestsOp(
                vertex_equivalences=[_rekey(accept=accept_of("self-relation"))],
                canonical_maps={
                    "left": CanonicalMap(
                        vertices={"Ap": "Zp"}, properties={"X": {"x_id": "x_id"}}
                    )
                },
            ),
            bump_version=False,
        )
        assert _secondaries(merged)["a"] == ["a__x_id"]

    def test_an_explicit_empty_origin_is_refused(self) -> None:
        with pytest.raises(MergeIdentityError, match="is empty") as excinfo:
            merge_manifests(
                _side_a(),
                _side_b(),
                MergeManifestsOp(
                    vertex_equivalences=[_rekey(accept=accept_of("self-relation"))],
                    origins={"left": "", "right": "b"},
                ),
            )
        assert excinfo.value.check == "origin"

    def test_a_property_already_named_like_the_prefixed_key_is_refused(
        self,
    ) -> None:
        from graflo.architecture.evolution.naming_graph import MergeNamingError

        with pytest.raises(MergeNamingError) as excinfo:
            _merge(
                _rekey(),
                right=_side_b(
                    properties=[{"name": "y_id", "type": "STRING"}, "cname", "b__y_id"]
                ),
            )
        assert "property-rename-collision" in {f.kind for f in excinfo.value.findings}

    def test_a_key_space_is_the_origin_unless_key_spaces_names_it(self) -> None:
        merged = _merge(
            VertexEquivalence(
                left="X",
                right="Y",
                into="Z",
                **split_identity([_name_key()]),
                fallback="own_key",
                key_spaces={"right": {"Y": "legacy"}},
            )
        )
        funnel = _z(merged).identity_funnel
        assert funnel is not None
        assert [b.id for b in funnel.branches] == [
            "name_key",
            "a__x_id",
            "legacy__y_id",
        ]
        assert _secondaries(merged) == {
            "a": ["a__x_id"],
            "legacy": ["legacy__y_id"],
        }
        caster = DocumentCaster(merged.require_ingestion_model())
        x = asyncio.run(
            caster.cast_batch(
                [{"x_id": "x1", "name": "n"}], "r_x", params=IngestionParams()
            )
        )
        y = asyncio.run(
            caster.cast_batch(
                [{"y_id": "y1", "cname": "m"}], "r_y", params=IngestionParams()
            )
        )
        (x_doc,) = x.graph.vertices["Z"]
        (y_doc,) = y.graph.vertices["Z"]
        assert x_doc["a__x_id"] == "x1"
        assert y_doc["legacy__y_id"] == "y1"
        assert "local_key" not in x_doc and "local_key" not in y_doc


def _funnel_side(name: str, vertex: str, branch_order: list[str]) -> GraphManifest:
    """*vertex* keyed by a funnel over ``email`` and ``phone``, in *branch_order*."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": name, "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": vertex,
                                "properties": [
                                    {"name": "email", "type": "STRING"},
                                    {"name": "phone", "type": "STRING"},
                                ],
                                "identity_funnel": {
                                    "branches": [
                                        {"id": f, "properties": [f]}
                                        for f in branch_order
                                    ]
                                },
                            }
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [{"name": f"r_{name}", "pipeline": [{"vertex": vertex}]}]
            },
        }
    )
    manifest.finish_init()
    return manifest


class TestADeclaredIdentitySettlesMemberFunnels:
    """Members keyed by different funnels: the declared identity replaces both."""

    def _op(self) -> MergeManifestsOp:
        return MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(
                    left="P", right="Q", into="Z", identity=["email", "phone"]
                )
            ]
        )

    def test_the_merge_keys_on_the_declared_funnel(self) -> None:
        merged = merge_manifests(
            _funnel_side("a", "P", ["email", "phone"]),
            _funnel_side("b", "Q", ["phone", "email"]),
            self._op(),
            bump_version=False,
        )

        funnel = _z(merged).identity_funnel
        assert funnel is not None
        assert [b.id for b in funnel.branches] == ["email", "phone"]

    def test_the_preview_reports_no_funnel_conflict(self) -> None:
        preview = preview_merge(
            _funnel_side("a", "P", ["email", "phone"]),
            _funnel_side("b", "Q", ["phone", "email"]),
            self._op(),
        )

        assert preview.outcome.status == "merged"
        assert not [f for f in preview.findings if f.kind == "identity-funnel-conflict"]

    def test_without_a_declared_identity_the_funnels_still_conflict(self) -> None:
        with pytest.raises(ValueError, match="identity funnels"):
            merge_manifests(
                _funnel_side("a", "P", ["email", "phone"]),
                _funnel_side("b", "Q", ["phone", "email"]),
                MergeManifestsOp(
                    vertex_equivalences=[
                        VertexEquivalence(left="P", right="Q", into="Z")
                    ]
                ),
                bump_version=False,
            )
