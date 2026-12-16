"""End-to-end: union of two manifests with conditional entity equivalence.

The full recipe merged from fundamental ops — canonicalize the left
manifest, then merge with a derived identity declared on the equivalence:
ordered funnel branches over canonical attributes each source derives from
its own columns, and ``fallback: own_key`` after them. Merge lowers them into
per-resource derivation transforms and a priority funnel, demotes each
member's own key to a lookup-only secondary, and appends that kept key
(``<key space>__<field>``) as one more branch per member. Records that pass a
derivation gate fuse with the right-hand entities (same synthetic id); records
that fail it key on their member's kept key.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

import pytest

from graflo.architecture.contract.ingestion.steps import as_actor_step
from graflo.architecture.contract.ingestion.steps.models import (
    ActorConfig,
    DescendActorConfig,
    TransformActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    AddResourceTransformsOp,
    AddVertexPropertiesOp,
    CanonicalMap,
    DerivationSpec,
    DerivedKey,
    MergeManifestsOp,
    ReplaceIdentityOp,
    VertexEquivalence,
    apply_evolution,
    canonical_map_to_ops,
    merge_manifests,
)
from graflo.architecture.evolution.alignment import (
    AlignmentConflictError,
    identity_to_ops,
)
from graflo.architecture.evolution.preview import preview_merge
from graflo.hq.document_caster import DocumentCaster
from graflo.hq.ingestion_parameters import IngestionParams
from test.architecture.identity_decl import identity_plan, split_identity


def _manifest_a() -> GraphManifest:
    """Source A, pure: no derived properties, no transforms."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "a", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Firm",
                                "properties": [
                                    {"name": "firm_id", "type": "STRING"},
                                    "secondary_key",
                                    "shared_raw",
                                ],
                                "identity": ["firm_id"],
                            }
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [{"name": "r_a", "pipeline": [{"vertex": "Firm"}]}],
                "transforms": [],
            },
        }
    )
    manifest.finish_init()
    return manifest


def _manifest_b() -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "b", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Org",
                                "properties": [
                                    {"name": "org_id", "type": "STRING"},
                                    "shared_raw",
                                ],
                                "identity": ["org_id"],
                            }
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [{"name": "r_b", "pipeline": [{"vertex": "Org"}]}],
                "transforms": [],
            },
        }
    )
    manifest.finish_init()
    return manifest


_CANONICAL = CanonicalMap(
    vertices={"Firm": "Company"},
    properties={"Firm": {"firm_id": "company_id"}},
)

_IDENTITY: list[Any] = [
    DerivedKey(
        name="match_key",
        sources={
            # Two inputs (gate, value): the gated function, named explicitly.
            "r_a": DerivationSpec(
                input=["secondary_key", "shared_raw"],
                function="gated_normalized_key",
                params={"prefix": "abc_", "strip_prefix": "ABC-"},
            ),
            "r_b": DerivationSpec(
                input=["org_id", "shared_raw"],
                function="gated_normalized_key",
                params={"prefix": "", "strip_prefix": "ABC-"},
            ),
        },
    ),
]


def _compose_union() -> GraphManifest:
    """A merged union *without* the derived identity applied yet.

    Declares a throwaway identity on the cluster -- each member keyed on its
    own key: `Company` and `Org` disagree on their raw identity property, and
    nothing here promises to resolve it (callers that want the resolved
    identity use :func:`_build_union` instead, which declares the derived
    branches on the same equivalence), so an explicit placeholder is what this
    underived union needs in order to merge at all. Each branch must be one
    some member carries, or merge refuses it.
    """
    canonical_a = apply_evolution(_manifest_a(), canonical_map_to_ops(_CANONICAL))
    right = _manifest_b()
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left="Company",
                right="Org",
                into="Company",
                identity=["company_id", "org_id"],
            )
        ]
    )
    return merge_manifests(
        canonical_a, right, op, canonical_maps=[("left", _CANONICAL)]
    )


def _merge_op(identity: list[Any] = _IDENTITY) -> MergeManifestsOp:
    return MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left="Company",
                right="Org",
                into="Company",
                **split_identity(list(identity)),
                fallback="own_key",
            )
        ],
    )


def _build_union(identity: list[Any] = _IDENTITY) -> GraphManifest:
    canonical_a = apply_evolution(_manifest_a(), canonical_map_to_ops(_CANONICAL))
    return merge_manifests(
        canonical_a,
        _manifest_b(),
        _merge_op(identity),
        canonical_maps=[("left", _CANONICAL)],
    )


def _cast(manifest: GraphManifest, resource: str, rows: list[dict]) -> list[dict]:
    caster = DocumentCaster(manifest.require_ingestion_model())
    result = asyncio.run(caster.cast_batch(rows, resource, params=IngestionParams()))
    return list(result.graph.vertices.get("Company", []))


class TestComposedSchema:
    def test_union_schema_is_side_agnostic(self) -> None:
        union = _build_union()
        assert union.graph_schema is not None
        vc = union.graph_schema.core_schema.vertex_config
        assert vc.vertex_set == {"Company"}
        assert vc.identity_properties("Company") == ["id"]
        vertex = next(v for v in vc.vertex_list if v.name == "Company")
        assert vertex.identity_funnel is not None
        # The declared branch references ONLY canonical attributes; the raw
        # side keys (company_id / org_id) do not appear in the funnel, only
        # the fallback's kept keys, each named by its key space.
        assert [b.id for b in vertex.identity_funnel.branches] == [
            "match_key",
            "a__company_id",
            "b__org_id",
        ]
        funnel_fields = {
            f for b in vertex.identity_funnel.branches for f in b.properties
        }
        assert funnel_fields == {"match_key", "a__company_id", "b__org_id"}
        assert "local_key" not in vertex.property_names
        # The retired side keys survive as lookup-only secondary identities,
        # named by the side each came from.
        assert {s.name for s in vc.secondary_identities("Company")} == {"a", "b"}

    def test_identity_validates_against_the_union(self) -> None:
        """The lowering runs validate_identity when handed the manifest."""
        union = _compose_union()
        ops = identity_to_ops(
            identity_plan("Company", *_IDENTITY),
            manifest=union,
            canonical_maps=[_CANONICAL],
        )
        # No router restricts extraction, so no EnsureExtractedPropertiesOp; and
        # secondaries are merge's to demote, not the lowering's.
        assert [type(op) for op in ops] == [
            AddVertexPropertiesOp,
            AddResourceTransformsOp,
            ReplaceIdentityOp,
        ]


class TestConditionalFusion:
    def test_gated_record_fuses_and_non_gated_keys_locally(self) -> None:
        union = _build_union()

        # RAW source vocabulary: r_a rows carry firm_id, not company_id.
        a_rows = [
            {"firm_id": "f1", "secondary_key": "abc_7", "shared_raw": "ABC-Alpha"},
            {"firm_id": "f2", "secondary_key": "zz9", "shared_raw": "ABC-Alpha"},
        ]
        b_rows = [{"org_id": "o1", "shared_raw": "ABC-ALPHA"}]

        a_docs = _cast(union, "r_a", a_rows)
        b_docs = _cast(union, "r_b", b_rows)

        assert len(a_docs) == 2, "non-gated record must still be ingested"
        assert len(b_docs) == 1

        by_company = {doc["a__company_id"]: doc for doc in a_docs}
        gated, non_gated = by_company["f1"], by_company["f2"]
        b_doc = b_docs[0]

        assert all("id" in doc for doc in (gated, non_gated, b_doc))

        # Conditional equivalence: the gated record and B share the digest...
        assert gated["match_key"] == "alpha"
        assert gated["id"] == b_doc["id"]

        # ...while the non-gated record keys off its kept own key, despite
        # carrying the same raw shared value.
        assert non_gated.get("match_key") is None
        assert non_gated["a__company_id"] == "f2"
        assert non_gated["id"] != gated["id"]
        assert non_gated["id"] != b_doc["id"]
        assert b_doc["b__org_id"] == "o1"
        assert not any("local_key" in doc for doc in (gated, non_gated, b_doc))


class TestPrefixMarkerAdmission:
    """The marker on the value admits it; an unmarked value falls through.

    Contrast the gated idiom above, whose ``strip_prefix`` is a silent no-op
    when the prefix is absent — there, a marked and an unmarked spelling of the
    same name normalize alike and fuse.
    """

    def _marker_identity(self) -> list[Any]:
        spec = DerivationSpec(
            input=["shared_raw"], function="affix_gated_key", params={"prefix": "ABC-"}
        )
        return [
            # Literally the same call on both sides: one normal form.
            DerivedKey(name="match_key", sources={"r_a": spec, "r_b": spec}),
        ]

    def test_marked_values_fuse_across_sources(self) -> None:
        union = _build_union(self._marker_identity())

        a = _cast(union, "r_a", [{"firm_id": "f1", "shared_raw": "ABC-Alpha"}])
        b = _cast(union, "r_b", [{"org_id": "o1", "shared_raw": "ABC-ALPHA"}])

        assert a[0]["match_key"] == "alpha"
        assert b[0]["match_key"] == "alpha"
        assert a[0]["id"] == b[0]["id"]

    def test_an_unmarked_value_falls_through_instead_of_fusing(self) -> None:
        """Same business name, no marker: not admitted, and not dropped."""
        union = _build_union(self._marker_identity())

        a = _cast(union, "r_a", [{"firm_id": "f2", "shared_raw": "Alpha"}])
        b = _cast(union, "r_b", [{"org_id": "o1", "shared_raw": "ABC-ALPHA"}])

        assert a[0].get("match_key") is None
        assert a[0]["a__company_id"] == "f2"
        assert a[0]["id"] != b[0]["id"]


class TestPriorityFunnel:
    """Two derived branches: priority semantics, including the known trap."""

    def _two_branch_identity(self) -> list[Any]:
        return [
            DerivedKey(
                name="c1",
                sources={
                    "r_a": DerivationSpec(
                        input=["secondary_key", "shared_raw"],
                        function="gated_normalized_key",
                        params={"prefix": "abc_", "strip_prefix": "ABC-"},
                    ),
                    "r_b": DerivationSpec(
                        input=["org_id", "shared_raw"],
                        function="gated_normalized_key",
                        params={"prefix": "", "strip_prefix": "ABC-"},
                    ),
                },
            ),
            DerivedKey(
                name="c2",
                sources={
                    "r_a": DerivationSpec(
                        input=["firm_id", "tax_no"],
                        function="gated_normalized_key",
                        params={"prefix": ""},
                    ),
                    "r_b": DerivationSpec(
                        input=["org_id", "tax_no"],
                        function="gated_normalized_key",
                        params={"prefix": ""},
                    ),
                },
            ),
        ]

    def test_same_top_priority_attribute_fuses(self) -> None:
        union = _build_union(self._two_branch_identity())
        a = _cast(
            union,
            "r_a",
            [
                {
                    "firm_id": "f1",
                    "secondary_key": "abc_7",
                    "shared_raw": "ABC-Alpha",
                    "tax_no": "T1",
                }
            ],
        )
        b = _cast(
            union, "r_b", [{"org_id": "o1", "shared_raw": "ABC-ALPHA", "tax_no": "T9"}]
        )
        # Both carry c1 (their strongest evidence) with equal values -> fuse,
        # even though their c2 values differ.
        assert a[0]["id"] == b[0]["id"]

    def test_lower_priority_match_does_not_fuse_when_stronger_present(self) -> None:
        """The documented priority-funnel trap, pinned deliberately.

        X carries {c1, c2}; Y carries only {c2}. They match on c2, but X keys
        by its strongest present attribute (c1) while Y keys by c2 — no
        fusion. Equivalence holds by ONE attribute only when that attribute
        is the strongest evidence both records carry.

        Merge's preview reports this hazard as a ``lookup_demotion`` note: a
        member whose records can complete two or more branches no longer has
        its own key deduplicating them (see
        :meth:`test_preview_notes_the_demoted_key_no_longer_deduplicates`).
        """
        union = _build_union(self._two_branch_identity())
        x = _cast(
            union,
            "r_a",
            [
                {
                    "firm_id": "f1",
                    "secondary_key": "abc_7",  # gate passes -> c1 present
                    "shared_raw": "ABC-Alpha",
                    "tax_no": "T1",  # c2 present too
                }
            ],
        )
        y = _cast(
            union,
            "r_b",
            [
                {
                    "org_id": "o1",
                    # no shared_raw -> c1 absent
                    "tax_no": "T1",  # same c2 value as X
                }
            ],
        )
        assert x[0]["c2"] is not None
        assert x[0]["c2"] == y[0]["c2"]
        assert x[0]["id"] != y[0]["id"]  # no fusion: X keyed by c1, Y by c2

    def test_preview_notes_the_demoted_key_no_longer_deduplicates(self) -> None:
        """A derived branch plus the fallback: each member's records reach two
        branches, so its demoted own key is flagged as no longer unique."""
        canonical_a = apply_evolution(_manifest_a(), canonical_map_to_ops(_CANONICAL))

        preview = preview_merge(
            canonical_a,
            _manifest_b(),
            _merge_op(),
            canonical_maps=[("left", _CANONICAL)],
        )

        assert not preview.refused
        notes = [f for f in preview.findings if f.kind == "lookup_demotion"]
        assert {f.severity for f in notes} == {"note"}
        messages = " ".join(f.message for f in notes)
        assert "secondary 'a'" in messages
        assert "secondary 'b'" in messages
        assert not preview.blocking


class TestOrderingRationale:
    def test_identity_cannot_lower_before_compose(self) -> None:
        """The derived branches reference both sides' resources — only the
        union carries them, so lowering against one side fails loudly."""
        canonical_a = apply_evolution(_manifest_a(), canonical_map_to_ops(_CANONICAL))
        with pytest.raises(AlignmentConflictError, match="unknown resources"):
            identity_to_ops(
                identity_plan("Company", *_IDENTITY),
                manifest=canonical_a,
            )


# --------------------------------------------------------------------------- #
# A routed source: one vertex_router, nested, two branches collapsing onto the
# merged class. This is the shape that silently dropped every routed record
# before derivations became level-aware — the manifest looked right while the
# emitted graph had no identities at all.
# --------------------------------------------------------------------------- #

_ROUTED_CANONICAL = CanonicalMap(
    vertices={"Firm": "Company"},
    properties={"Firm": {"firm_id": "company_id"}},
)

_ROUTED_IDENTITY: list[Any] = [
    DerivedKey(
        name="match_key",
        sources={
            # Each member of the view carries the shared key in its own
            # column; keyed by member, the router decides which one runs. The
            # left member is `Company` because the canonical map renamed
            # `Firm` before the merge.
            "r_view": {
                "Company": DerivationSpec(
                    input=["secondary_key", "firm_ref"],
                    function="gated_normalized_key",
                    params={"prefix": "abc_", "strip_prefix": "ABC-"},
                ),
                "Shop": DerivationSpec(
                    input=["secondary_key", "shop_ref"],
                    function="gated_normalized_key",
                    params={"prefix": "abc_", "strip_prefix": "ABC-"},
                ),
            },
            "r_b": DerivationSpec(
                input=["org_id", "shared_raw"],
                function="gated_normalized_key",
                params={"prefix": "", "strip_prefix": "ABC-"},
            ),
        },
    ),
]

#: The two left members keep their own keys in key spaces of their own; the
#: right member's is its side's origin, ``b``.
_MEMBER_KEY_SPACES: dict[str, str] = {"Company": "firm", "Shop": "shop"}

#: Each kept key field, to the key space that names it.
_KEPT_KEYS = {"firm__company_id": "firm", "shop__shop_id": "shop", "b__org_id": "b"}


def _by_kept_key(docs: list[dict]) -> dict[str, dict]:
    """Each record by the member key it keeps, spelled ``<key space>:<value>``."""
    out: dict[str, dict] = {}
    for doc in docs:
        (field,) = [f for f in _KEPT_KEYS if doc.get(f) is not None]
        out[f"{_KEPT_KEYS[field]}:{doc[field]}"] = doc
    return out


def _routed_manifest_a() -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "a", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Firm",
                                "properties": [
                                    {"name": "firm_id", "type": "STRING"},
                                    "secondary_key",
                                ],
                                "identity": ["firm_id"],
                            },
                            {
                                "name": "Shop",
                                "properties": [
                                    {"name": "shop_id", "type": "STRING"},
                                    "secondary_key",
                                ],
                                "identity": ["shop_id"],
                            },
                            {
                                "name": "Person",
                                "properties": [{"name": "person_id", "type": "STRING"}],
                                "identity": ["person_id"],
                            },
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "r_view",
                        "pipeline": [
                            {
                                "descend": {
                                    "key": "records",
                                    "pipeline": [
                                        {
                                            "vertex_router": {
                                                "type_field": "kind",
                                                "keep_properties": [
                                                    "firm_id",
                                                    "shop_id",
                                                    "person_id",
                                                    "secondary_key",
                                                ],
                                                "type_map": {
                                                    "firm": "Firm",
                                                    "shop": "Shop",
                                                    "person": "Person",
                                                },
                                            }
                                        }
                                    ],
                                }
                            }
                        ],
                    }
                ],
                "transforms": [],
            },
        }
    )
    manifest.finish_init()
    return manifest


def _member_equivalence(identity: list[Any]) -> VertexEquivalence:
    return VertexEquivalence(
        left=["Company", "Shop"],
        right="Org",
        into="Company",
        **split_identity(list(identity)),
        fallback="own_key",
        key_spaces={"left": dict(_MEMBER_KEY_SPACES)},
    )


def _build_routed_union() -> GraphManifest:
    left = apply_evolution(
        _routed_manifest_a(), canonical_map_to_ops(_ROUTED_CANONICAL)
    )
    op = MergeManifestsOp(
        vertex_equivalences=[_member_equivalence(_ROUTED_IDENTITY)],
    )
    return merge_manifests(
        left, _manifest_b(), op, canonical_maps=[("left", _ROUTED_CANONICAL)]
    )


_VIEW = [
    {
        "records": [
            {
                "kind": "firm",
                "firm_id": "f1",
                "secondary_key": "abc_7",
                "firm_ref": "ABC-Alpha",
            },
            {
                "kind": "firm",
                "firm_id": "f2",
                "secondary_key": "zz9",
                "firm_ref": "ABC-Alpha",
            },
            {
                "kind": "shop",
                "shop_id": "s1",
                "secondary_key": "abc_1",
                "shop_ref": "ABC-Beta",
            },
            {"kind": "person", "person_id": "p1", "secondary_key": "abc_9"},
        ]
    }
]


class TestRoutedSourceFusion:
    def test_both_router_branches_fuse_with_their_b_side_peers(self) -> None:
        union = _build_routed_union()

        view = _cast(union, "r_view", _VIEW)
        b = _cast(union, "r_b", [{"org_id": "o1", "shared_raw": "ABC-ALPHA"}])

        by_local = _by_kept_key(view)
        assert set(by_local) == {"firm:f1", "firm:f2", "shop:s1"}
        # The gated firm row and B's row key alike on the shared match_key.
        assert by_local["firm:f1"]["match_key"] == "alpha"
        assert by_local["firm:f1"]["id"] == b[0]["id"]
        # The non-gated firm row carries the same raw value but no match_key,
        # so it falls through to its kept own key and stays separate.
        assert by_local["firm:f2"].get("match_key") is None
        assert by_local["firm:f2"]["id"] != b[0]["id"]

    def test_the_shop_branch_derives_from_its_own_column(self) -> None:
        union = _build_routed_union()

        view = _cast(union, "r_view", _VIEW)
        branch = _cast(union, "r_b", [{"org_id": "br1", "shared_raw": "ABC-BETA"}])

        shop = _by_kept_key(view)["shop:s1"]
        assert shop["match_key"] == "beta"
        assert shop["id"] == branch[0]["id"]

    def test_the_unaligned_branch_still_flows_through_the_same_router(self) -> None:
        """The router is never split: `person` keeps being routed, unpolluted."""
        union = _build_routed_union()
        caster = DocumentCaster(union.require_ingestion_model())

        result = asyncio.run(
            caster.cast_batch(_VIEW, "r_view", params=IngestionParams())
        )

        people = result.graph.vertices["Person"]
        assert [p["person_id"] for p in people] == ["p1"]
        assert "match_key" not in people[0]
        assert not set(_KEPT_KEYS) & set(people[0])

    def test_every_routed_record_gets_an_identity(self) -> None:
        """The regression: root-level derivations left all of these keyless."""
        union = _build_routed_union()

        view = _cast(union, "r_view", _VIEW)

        assert len(view) == 3
        assert all(doc.get("id") for doc in view)


# --------------------------------------------------------------------------- #
# Member-keyed derivations: the members share one key column, each with its
# own marker, and which member a document *is* decides the derivation.
# --------------------------------------------------------------------------- #


def _marker(prefix: str) -> DerivationSpec:
    return DerivationSpec(
        input=["secondary_key"], function="affix_gated_key", params={"prefix": prefix}
    )


_MEMBER_IDENTITY: list[Any] = [
    DerivedKey(
        name="match_key",
        sources={
            # One column for every kind; the member decides which marker
            # admits a value. The left member is `Company` because the
            # canonical map renamed `Firm` before the merge.
            "r_view": {"Company": _marker("abc_"), "Shop": _marker("def_")},
            "r_b": DerivationSpec(
                input=["shared_raw"], function="affix_gated_key", params={"prefix": ""}
            ),
        },
    ),
]


def _build_member_union(
    identity: list[Any] = _MEMBER_IDENTITY,
) -> GraphManifest:
    left = apply_evolution(
        _routed_manifest_a(), canonical_map_to_ops(_ROUTED_CANONICAL)
    )
    op = MergeManifestsOp(
        vertex_equivalences=[_member_equivalence(identity)],
    )
    return merge_manifests(
        left, _manifest_b(), op, canonical_maps=[("left", _ROUTED_CANONICAL)]
    )


def _map_branches(identity: list[Any], rewrite: Callable[[dict], dict]) -> list[Any]:
    """*identity* with each stepped branch's per-resource entries rewritten."""
    out: list[Any] = []
    for branch in identity:
        if isinstance(branch, DerivedKey):
            branch = branch.model_copy(
                update={"sources": rewrite(dict(branch.sources))}, deep=True
            )
        out.append(branch)
    return out


def _renamed_resource(identity: list[Any], old: str, new: str) -> list[Any]:
    """*identity* with resource *old* spelled *new* in every stepped branch."""

    def rename(entries: dict) -> dict:
        return {
            (new if name == old else name): entry for name, entry in entries.items()
        }

    return _map_branches(identity, rename)


_SHARED_COLUMN_VIEW = [
    {
        "records": [
            {"kind": "firm", "firm_id": "f1", "secondary_key": "abc_alpha"},
            {"kind": "firm", "firm_id": "f2", "secondary_key": "alpha"},
            {"kind": "shop", "shop_id": "s1", "secondary_key": "def_beta"},
            # A shop row carrying the *firm* marker: same bytes as f1's key.
            {"kind": "shop", "shop_id": "s2", "secondary_key": "abc_alpha"},
            {"kind": "person", "person_id": "p1", "secondary_key": "abc_9"},
        ]
    }
]


class TestMemberKeyedRoutedFusion:
    def test_each_member_fuses_through_its_own_marker(self) -> None:
        union = _build_member_union()

        view = _cast(union, "r_view", _SHARED_COLUMN_VIEW)
        orgs = _cast(
            union,
            "r_b",
            [
                {"org_id": "o1", "shared_raw": "alpha"},
                {"org_id": "o2", "shared_raw": "beta"},
            ],
        )

        by_local = _by_kept_key(view)
        assert by_local["firm:f1"]["match_key"] == "alpha"
        assert by_local["firm:f1"]["id"] == orgs[0]["id"]
        assert by_local["shop:s1"]["match_key"] == "beta"
        assert by_local["shop:s1"]["id"] == orgs[1]["id"]

    def test_the_member_not_the_marker_decides(self) -> None:
        """A shop row with the firm marker does not become that firm.

        Under a value-only gate ``abc_alpha`` would admit it and strip the
        marker, fusing s2 with f1 and o1. Keyed by member, the shop derivation
        requires ``def_``, so s2 falls through to its own kept key.
        """
        union = _build_member_union()

        view = _cast(union, "r_view", _SHARED_COLUMN_VIEW)

        by_local = _by_kept_key(view)
        assert by_local["shop:s2"].get("match_key") is None
        assert by_local["shop:s2"]["id"] != by_local["firm:f1"]["id"]

    def test_an_unmarked_value_still_falls_through(self) -> None:
        union = _build_member_union()

        view = _cast(union, "r_view", _SHARED_COLUMN_VIEW)

        by_local = _by_kept_key(view)
        assert by_local["firm:f2"].get("match_key") is None
        assert by_local["firm:f2"]["id"] != by_local["firm:f1"]["id"]

    def test_the_unaligned_member_never_runs_the_derivations(self) -> None:
        union = _build_member_union()
        caster = DocumentCaster(union.require_ingestion_model())

        result = asyncio.run(
            caster.cast_batch(_SHARED_COLUMN_VIEW, "r_view", params=IngestionParams())
        )

        people = result.graph.vertices["Person"]
        assert [p["person_id"] for p in people] == ["p1"]
        assert "match_key" not in people[0]
        assert not set(_KEPT_KEYS) & set(people[0])

    def test_records_collapse_to_the_expected_vertices(self) -> None:
        union = _build_member_union()

        view = _cast(union, "r_view", _SHARED_COLUMN_VIEW)
        orgs = _cast(
            union,
            "r_b",
            [
                {"org_id": "o1", "shared_raw": "alpha"},
                {"org_id": "o2", "shared_raw": "beta"},
            ],
        )

        ids = [doc["id"] for doc in [*view, *orgs]]
        assert len(ids) == 6
        assert len(set(ids)) == 4

    def test_the_rename_policy_is_honoured_when_resolving_members(self) -> None:
        """Member keys name resources as the union names them."""
        left = apply_evolution(
            _routed_manifest_a(), canonical_map_to_ops(_ROUTED_CANONICAL)
        )
        right = _manifest_b()
        right.require_ingestion_model().resources[0].name = "r_view"
        op = MergeManifestsOp(
            vertex_equivalences=[
                _member_equivalence(
                    _renamed_resource(_MEMBER_IDENTITY, "r_b", "r_orgs")
                )
            ],
            renames={"right": {"resources": {"r_view": "r_orgs"}}},
        )

        union = merge_manifests(
            left, right, op, canonical_maps=[("left", _ROUTED_CANONICAL)]
        )

        names = {r.name for r in union.require_ingestion_model().resources}
        assert names == {"r_view", "r_orgs"}
        view = _cast(union, "r_view", _SHARED_COLUMN_VIEW)
        assert set(_by_kept_key(view)) >= {"firm:f1", "shop:s1"}


def _rekeyed(identity: list[Any], key: str) -> list[Any]:
    """*identity* with its ``Company`` member key spelled *key*."""

    def rekey(entries: dict) -> dict:
        entry = entries["r_view"]
        assert isinstance(entry, dict)
        return {
            **entries,
            "r_view": {
                (key if member == "Company" else member): spec
                for member, spec in entry.items()
            },
        }

    return _map_branches(identity, rekey)


def _raw_member_union(identity: list[Any], company: str = "Company") -> GraphManifest:
    """The member union authored against the raw left side: `Firm`, no `into`.

    The vocabulary renames the class only: `firm_id` is a key the union
    demotes, which is named by its key space rather than by the vocabulary.
    *company* spells the `Firm` member in `key_spaces`.
    """
    spaces = {company: _MEMBER_KEY_SPACES["Company"], "Shop": "shop"}
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left=["Firm", "Shop"],
                right="Org",
                **split_identity(list(identity)),
                fallback="own_key",
                key_spaces={"left": spaces},
            )
        ],
        canonical_maps={"left": CanonicalMap(vertices={"Firm": "Company"})},
    )
    return merge_manifests(_routed_manifest_a(), _manifest_b(), op)


def _keyed_by(docs: list[dict]) -> list[dict]:
    """What each cast record is keyed by, whatever its demoted key is called.

    A record with a ``match_key`` keys on it: its id is compared. One without
    keys on its member's kept key, a branch named by the member's own field
    (``firm__firm_id`` on the raw side, ``firm__company_id`` after the
    vocabulary): it is compared as key space and value.
    """
    out: list[dict] = []
    for doc in docs:
        if doc.get("match_key") is not None:
            out.append({"id": doc["id"], "match_key": doc["match_key"]})
            continue
        (kept,) = [(f.split("__")[0], v) for f, v in doc.items() if "__" in f]
        out.append({"kept": kept})
    return out


class TestMemberKeysResolveThroughTheMap:
    """A member key is the member's own name on its side, or its canonical one."""

    @pytest.mark.parametrize("key", ["Firm", "Company"])
    def test_a_raw_side_takes_the_own_or_the_canonical_key(self, key: str) -> None:
        union = _raw_member_union(_rekeyed(_MEMBER_IDENTITY, key), company=key)
        reference = _build_member_union()
        assert _keyed_by(_cast(union, "r_view", _SHARED_COLUMN_VIEW)) == _keyed_by(
            _cast(reference, "r_view", _SHARED_COLUMN_VIEW)
        )

    def test_two_spellings_of_one_member_are_refused(self) -> None:
        identity = _rekeyed(_MEMBER_IDENTITY, "Firm")
        derived = identity[0]
        assert isinstance(derived, DerivedKey)
        entry = derived.sources["r_view"]
        assert isinstance(entry, dict)
        identity[0] = derived.model_copy(
            update={
                "sources": {
                    **derived.sources,
                    "r_view": {**entry, "Company": _marker("abc_")},
                }
            }
        )
        with pytest.raises(AlignmentConflictError, match="keyed twice"):
            _raw_member_union(identity)


def _dynamic_manifest_a() -> GraphManifest:
    """:func:`_routed_manifest_a` with no table: ``kind`` *is* the class name."""
    manifest = _routed_manifest_a()
    manifest.require_ingestion_model().resources[0].pipeline = [
        as_actor_step(
            {
                "descend": {
                    "key": "records",
                    "pipeline": [
                        {
                            "vertex_router": {
                                "type_field": "kind",
                                "keep_properties": [
                                    "firm_id",
                                    "shop_id",
                                    "person_id",
                                    "secondary_key",
                                ],
                            }
                        }
                    ],
                }
            }
        )
    ]
    manifest.finish_init()
    return manifest


def _build_dynamic_member_union() -> GraphManifest:
    left = apply_evolution(
        _dynamic_manifest_a(), canonical_map_to_ops(_ROUTED_CANONICAL)
    )
    op = MergeManifestsOp(
        vertex_equivalences=[_member_equivalence(_MEMBER_IDENTITY)],
    )
    return merge_manifests(
        left, _manifest_b(), op, canonical_maps=[("left", _ROUTED_CANONICAL)]
    )


_DYNAMIC_VIEW = [
    {
        "records": [
            {"kind": "Firm", "firm_id": "f1", "secondary_key": "abc_alpha"},
            {"kind": "Firm", "firm_id": "f2", "secondary_key": "alpha"},
            {"kind": "Shop", "shop_id": "s1", "secondary_key": "def_beta"},
            {"kind": "Shop", "shop_id": "s2", "secondary_key": "abc_alpha"},
            {"kind": "Person", "person_id": "p1", "secondary_key": "abc_9"},
        ]
    }
]


class TestDynamicRouterFusion:
    """The router has no table; the source's own class names are its raw values.

    The canonical map and the merge each rename a class the router passed
    through, and each writes the entry that keeps the raw value routing.
    """

    def test_the_renames_are_written_into_the_table(self) -> None:
        pipeline = (
            _build_dynamic_member_union()
            .require_ingestion_model()
            .resources[0]
            .pipeline
        )
        descend = pipeline[0]
        assert isinstance(descend, DescendActorConfig)
        routers = [
            step
            for step in descend.pipeline
            if isinstance(step, VertexRouterActorConfig)
        ]

        # Firm projects its demoted key from firm_id and Shop from shop_id, so
        # merging them splits the router: one closed router per projection.
        assert [r.type_map for r in routers] == [
            # Merge then closes the router over the left side as handed in:
            # its other classes, as themselves.
            {"Firm": "Company", "Company": "Company", "Person": "Person"},
            {"Shop": "Company"},
        ]
        assert [r.vertex_from_map for r in routers] == [
            # Each demoted key is named by its member's `key_spaces` name.
            {"Company": {"firm__company_id": "firm_id"}},
            {"Company": {"shop__shop_id": "shop_id"}},
        ]
        assert all(r.type_map_only is True for r in routers)
        # The pieces of the record's own router stay its subject.
        assert [r.extraction_scope for r in routers] == [None, "full"]

    def test_each_member_fuses_through_its_own_marker(self) -> None:
        union = _build_dynamic_member_union()

        view = _cast(union, "r_view", _DYNAMIC_VIEW)
        orgs = _cast(
            union,
            "r_b",
            [
                {"org_id": "o1", "shared_raw": "alpha"},
                {"org_id": "o2", "shared_raw": "beta"},
            ],
        )

        by_local = _by_kept_key(view)
        assert by_local["firm:f1"]["match_key"] == "alpha"
        assert by_local["firm:f1"]["id"] == orgs[0]["id"]
        assert by_local["shop:s1"]["match_key"] == "beta"
        assert by_local["shop:s1"]["id"] == orgs[1]["id"]
        assert by_local["shop:s2"].get("match_key") is None
        assert by_local["firm:f2"].get("match_key") is None

    def test_the_unaligned_class_still_routes_and_derives_nothing(self) -> None:
        union = _build_dynamic_member_union()
        caster = DocumentCaster(union.require_ingestion_model())

        result = asyncio.run(
            caster.cast_batch(_DYNAMIC_VIEW, "r_view", params=IngestionParams())
        )

        people = result.graph.vertices["Person"]
        assert [p["person_id"] for p in people] == ["p1"]
        assert "match_key" not in people[0]
        assert not set(_KEPT_KEYS) & set(people[0])


# --------------------------------------------------------------------------- #
# Composite keys over derived keys: an inventory router on one side,
# one open router for every class on the other.
# --------------------------------------------------------------------------- #


def _inventory_manifest() -> GraphManifest:
    """Left: one router for machines and devices, each keyed by its own id."""
    member = {
        "properties": [{"name": "aid", "type": "STRING"}, "machine", "group"],
        "identity": ["aid"],
    }
    return GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "inventory", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {"name": "MachineA", **member},
                            {"name": "DevA", **member},
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "all_classes",
                        "pipeline": [
                            {
                                "vertex_router": {
                                    "type_field": "cls",
                                    "type_map": {"h": "MachineA", "d": "DevA"},
                                }
                            }
                        ],
                    }
                ]
            },
        }
    )


def _api_manifest(*, extra_vertices: list[dict] | None = None) -> GraphManifest:
    """Right: one open router reads every class from ``_class``."""
    member = {
        "properties": [
            {"name": "key", "type": "STRING"},
            "machine_name",
            "group_id",
            "name",
        ],
        "identity": ["key"],
    }
    vertices = [
        {"name": "Press", **member},
        {"name": "Gauge", **member},
        {
            "name": "Other",
            "properties": [{"name": "key", "type": "STRING"}, "name"],
            "identity": ["key"],
        },
        *(extra_vertices or []),
    ]
    return GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "api", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {"vertices": vertices},
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "api_vertex",
                        "pipeline": [
                            {
                                "vertex_router": {
                                    "role": "source",
                                    "type_field": "_class",
                                    "from": {"key": "vertex_id"},
                                }
                            }
                        ],
                        "infer_edges": False,
                    }
                ]
            },
        }
    )


def _physical_equivalence(left: str, right: str, into: str, marker: str):
    """*left* and *right* are one *into*, matched on machine and group together.

    The inventory marks the machines that take part with *marker* on the machine
    value; the API reports plain values.
    """
    return VertexEquivalence(
        left=left,
        right=right,
        into=into,
        derive={
            "machine_key": {
                "all_classes": {
                    left: DerivationSpec(
                        function="affix_gated_key",
                        input=["machine"],
                        params={"prefix": marker},
                    )
                },
                "api_vertex": DerivationSpec(input=["machine_name"]),
            },
            "group_key": {
                "all_classes": {left: DerivationSpec(input=["group"])},
                "api_vertex": DerivationSpec(input=["group_id"]),
            },
        },
        identity=[["machine_key", "group_key"]],
        fallback="own_key",
    )


def _physical_union(right: GraphManifest | None = None) -> GraphManifest:
    op = MergeManifestsOp(
        vertex_equivalences=[
            _physical_equivalence("MachineA", "Press", "Machine", "h_"),
            _physical_equivalence("DevA", "Gauge", "Dev", "d_"),
        ]
    )
    return merge_manifests(
        _inventory_manifest(), right if right is not None else _api_manifest(), op
    )


def _cast_all(
    manifest: GraphManifest, resource: str, rows: list[dict]
) -> dict[str, list[dict]]:
    caster = DocumentCaster(manifest.require_ingestion_model())
    result = asyncio.run(caster.cast_batch(rows, resource, params=IngestionParams()))
    return {name: list(docs) for name, docs in result.graph.vertices.items()}


def _pipeline(union: GraphManifest, resource: str) -> list[ActorConfig]:
    found = next(
        r for r in union.require_ingestion_model().resources if r.name == resource
    )
    return list(found.pipeline)


def _derivations(steps: list[ActorConfig]) -> list[tuple[str, dict | None]]:
    return [
        (
            step.call.output[0],
            None if step.when is None else step.when.model_dump(by_alias=True),
        )
        for step in steps
        if isinstance(step, TransformActorConfig)
        and step.call is not None
        and step.call.output
    ]


_INVENTORY_ROWS = [
    {"cls": "h", "aid": "a1", "machine": "h_Press-01", "group": "AG-7"},
    {"cls": "h", "aid": "a2", "machine": "x_press-01", "group": "AG-7"},
    {"cls": "d", "aid": "a3", "machine": "d_GA-01", "group": "AG-7"},
]

_API_ROWS = [
    {
        "_class": "Press",
        "vertex_id": "v1",
        "machine_name": "press-01",
        "group_id": "ag-7",
    },
    {"_class": "Press", "vertex_id": "v2", "machine_name": "lathe-02"},
    {"_class": "Gauge", "vertex_id": "v3", "machine_name": "ga-01", "group_id": "ag-7"},
    {"_class": "Other", "vertex_id": "v4", "name": "other"},
]


class TestCompositeDerivedKey:
    """``derive`` computes each part; one composite branch keys on all of them."""

    def test_the_funnel_branch_spans_every_derived_part(self) -> None:
        union = _physical_union()
        vc = union.require_schema().core_schema.vertex_config

        for name in ("Machine", "Dev"):
            funnel = vc[name].identity_funnel
            assert funnel is not None
            assert [(b.id, b.properties) for b in funnel.branches] == [
                ("machine_key_group_key", ["machine_key", "group_key"]),
                ("inventory__aid", ["inventory__aid"]),
                ("api__key", ["api__key"]),
            ]

    def test_each_part_is_derived_behind_its_member_and_class_guard(self) -> None:
        union = _physical_union()

        machine = {"field": "cls", "in": ["MachineA", "h"]}
        dev = {"field": "cls", "in": ["DevA", "d"]}
        assert _derivations(_pipeline(union, "all_classes")) == [
            ("machine_key", machine),
            ("group_key", machine),
            ("machine_key", dev),
            ("group_key", dev),
        ]
        press = {"field": "_class", "in": ["Machine", "Press"]}
        gauge = {"field": "_class", "in": ["Dev", "Gauge"]}
        assert _derivations(_pipeline(union, "api_vertex")) == [
            ("machine_key", press),
            ("group_key", press),
            ("machine_key", gauge),
            ("group_key", gauge),
        ]

    def test_records_fuse_when_every_part_matches(self) -> None:
        union = _physical_union()

        inventory = _cast_all(union, "all_classes", _INVENTORY_ROWS)
        api = _cast_all(union, "api_vertex", _API_ROWS)

        machines = {doc["inventory__aid"]: doc for doc in inventory["Machine"]}
        presses = {doc["api__key"]: doc for doc in api["Machine"]}
        assert machines["a1"]["id"] == presses["v1"]["id"]
        assert inventory["Dev"][0]["id"] == api["Dev"][0]["id"]
        assert presses["v1"]["id"] != api["Dev"][0]["id"]

    def test_a_record_failing_a_part_falls_back_to_its_own_key(self) -> None:
        union = _physical_union()

        inventory = _cast_all(union, "all_classes", _INVENTORY_ROWS)
        api = _cast_all(union, "api_vertex", _API_ROWS)

        unmarked = next(
            doc for doc in inventory["Machine"] if doc["inventory__aid"] == "a2"
        )
        assert unmarked.get("machine_key") is None
        assert "local_key" not in unmarked
        partial = next(doc for doc in api["Machine"] if doc["api__key"] == "v2")
        assert partial.get("group_key") is None
        assert "local_key" not in partial
        ids = [doc["id"] for doc in [*inventory["Machine"], *api["Machine"]]]
        assert len(set(ids)) == 3

    def test_a_class_in_no_equivalence_keeps_its_own_key(self) -> None:
        union = _physical_union()

        others = _cast_all(union, "api_vertex", _API_ROWS)["Other"]

        assert others == [{"key": "v4", "name": "other"}]

    def test_a_derived_branch_is_one_attribute_and_a_name_branch(self) -> None:
        spec = DerivationSpec(input=["machine_name"])
        sources = {"all_classes": {"MachineA": DerivationSpec(input=["machine"])}}
        sources["api_vertex"] = spec  # type: ignore[assignment]

        def union(equivalence: VertexEquivalence) -> dict:
            op = MergeManifestsOp(vertex_equivalences=[equivalence])
            return merge_manifests(_inventory_manifest(), _api_manifest(), op).to_dict()

        as_branch = union(
            VertexEquivalence(
                left="MachineA",
                right="Press",
                into="Machine",
                **split_identity([DerivedKey(name="machine_key", sources=sources)]),
                fallback="own_key",
            )
        )
        as_derive = union(
            VertexEquivalence(
                left="MachineA",
                right="Press",
                into="Machine",
                derive={"machine_key": sources},
                identity=["machine_key"],
                fallback="own_key",
            )
        )
        assert as_branch == as_derive

    def test_a_routed_class_without_the_shared_from_target_still_loads(
        self,
    ) -> None:
        line = {
            "name": "Line",
            "properties": [{"name": "line_no", "type": "STRING"}, "name"],
            "identity": ["line_no"],
        }
        _api_manifest(extra_vertices=[line]).finish_init(strict_references=True)

        union = _physical_union(_api_manifest(extra_vertices=[line]))
        union.finish_init(strict_references=True)

        router = _pipeline(union, "api_vertex")[0]
        assert isinstance(router, VertexRouterActorConfig)
        # The demoted keys of the merged classes read the router's `from`
        # target under their origin-prefixed names.
        assert router.vertex_from_map == {
            "Machine": {"api__key": "vertex_id"},
            "Dev": {"api__key": "vertex_id"},
            "Line": {},
        }
        lines = _cast_all(
            union,
            "api_vertex",
            [{"_class": "Line", "vertex_id": "v9", "line_no": "r1", "name": "line"}],
        )["Line"]
        assert lines == [{"line_no": "r1", "name": "line"}]

    def test_a_renamed_routed_class_without_the_target_still_loads(self) -> None:
        line = {
            "name": "Line",
            "properties": ["line_no", "name"],
            "identity": ["line_no"],
        }
        op = MergeManifestsOp.model_validate(
            {
                "vertex_equivalences": [
                    _physical_equivalence(
                        "MachineA", "Press", "Machine", "h_"
                    ).to_dict()
                ],
                "renames": {"right": {"vertices": {"Line": "Cell"}}},
            }
        )

        union = merge_manifests(
            _inventory_manifest(), _api_manifest(extra_vertices=[line]), op
        )
        union.finish_init(strict_references=True)

        router = _pipeline(union, "api_vertex")[0]
        assert isinstance(router, VertexRouterActorConfig)
        assert router.type_map is not None
        assert router.type_map["Line"] == "Cell"
        assert router.vertex_from_map == {
            "Machine": {"api__key": "vertex_id"},
            "Cell": {},
        }
