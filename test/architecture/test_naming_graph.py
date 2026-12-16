"""One naming graph over the original class names: groups, merged names, findings.

A vocabulary (``canonical_maps``) and the merge op are resolved together, over
the classes each manifest actually declares. A group is everything linked by a
merge: a vocabulary sending several classes to one name, an equivalence, or a
name union. Per-member keys are keyed by the members' own names, so they
survive the relabel.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any, Literal

import pytest

from graflo.architecture.contract.ingestion.steps.normalize import (
    normalize_actor_step,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    CanonicalMap,
    DerivationSpec,
    DerivedKey,
    MergeIdentityError,
    MergeManifestsOp,
    PropertyEquivalence,
    VertexEquivalence,
    merge_manifests,
    merge_manifests_with_report,
    resolve_clusters,
)
from graflo.architecture.evolution.alignment import AlignmentConflictError
from graflo.architecture.evolution.naming_graph import (
    MergeNamingError,
    NamingFinding,
    apply_repair,
    build_naming,
    naming_table,
    suggest_merge_op,
)
from graflo.architecture.evolution.ops.accept import accept_of
from graflo.architecture.evolution.preview import preview_merge
from graflo.architecture.refusal import RefusalKind
from graflo.hq.document_caster import DocumentCaster
from graflo.hq.ingestion_parameters import IngestionParams
from test.architecture.identity_decl import split_identity

# --------------------------------------------------------------------------- #
# A vocabulary merging several classes, and an equivalence naming only some.
# --------------------------------------------------------------------------- #


def _register_manifest(*, bench_identity: list[str] | None = None) -> GraphManifest:
    """One register routing rows to three classes by their ``kind`` column."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "maintenance", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Press",
                                "properties": [
                                    {"name": "asset_id", "type": "STRING"},
                                    "press_serial",
                                    "name",
                                ],
                                "identity": ["asset_id"],
                            },
                            {
                                "name": "Lathe",
                                "properties": [
                                    {"name": "asset_id", "type": "STRING"},
                                    "lathe_serial",
                                    "name",
                                ],
                                "identity": ["asset_id"],
                            },
                            {
                                "name": "Bench",
                                "properties": [
                                    {"name": "asset_id", "type": "STRING"},
                                    {"name": "name", "type": "STRING"},
                                ],
                                "identity": bench_identity or ["asset_id"],
                            },
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "register",
                        "pipeline": [
                            {
                                "vertex_router": {
                                    "type_field": "kind",
                                    "type_map": {
                                        "press": "Press",
                                        "lathe": "Lathe",
                                        "bench": "Bench",
                                    },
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


def _devices_manifest(*, gauges: bool = False) -> GraphManifest:
    vertices = [
        {
            "name": "Device",
            "properties": [
                {"name": "device_id", "type": "STRING"},
                {"name": "serial", "type": "STRING"},
            ],
            "identity": ["device_id"],
        }
    ]
    resources = [{"name": "devices", "pipeline": [{"vertex": "Device"}]}]
    if gauges:
        vertices.append(
            {
                "name": "Gauge",
                "properties": [
                    {"name": "gauge_id", "type": "STRING"},
                    {"name": "serial", "type": "STRING"},
                ],
                "identity": ["gauge_id"],
            }
        )
        resources.append({"name": "gauges", "pipeline": [{"vertex": "Gauge"}]})
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "sensors", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {"vertices": vertices},
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {"resources": resources, "transforms": []},
        }
    )
    manifest.finish_init()
    return manifest


_VOCABULARY = CanonicalMap(
    vertices={"Press": "Machine", "Lathe": "Machine", "Bench": "Machine"},
    accept=accept_of("map-merge"),
)

#: Class-specific triage: each member derives its match key from its own
#: column, and keeps its own key in its own key space. Bench is named nowhere.
_TRIAGE: list[Any] = [
    DerivedKey(
        name="match_key",
        sources={
            "register": {
                "Press": DerivationSpec(input=["press_serial"]),
                "Lathe": DerivationSpec(input=["lathe_serial"]),
            },
            "devices": DerivationSpec(input=["serial"]),
        },
    ),
]

#: A record that derives no match key keys on its member's own key.
_OWN_KEYS: dict[str, object] = {
    "fallback": "own_key",
    "key_spaces": {
        "left": {"Press": "press", "Lathe": "lathe"},
        "right": {"Device": "device"},
    },
}

_SERIALS = [
    PropertyEquivalence(
        left={"Press": "press_serial", "Lathe": "lathe_serial"},
        right="serial",
        into="serial",
    )
]


def _engineer_op(**equivalence: object) -> MergeManifestsOp:
    fields: dict[str, Any] = {
        "left": ["Press", "Lathe"],
        "right": "Device",
        "identity": _TRIAGE,
        "properties": _SERIALS,
        **_OWN_KEYS,
    }
    fields.update(equivalence)
    fields.update(split_identity(fields.pop("identity"), fields.pop("derive", None)))
    return MergeManifestsOp(
        vertex_equivalences=[VertexEquivalence.model_validate(fields)],
        canonical_maps={"left": _VOCABULARY},
    )


_REGISTER_ROWS = [
    {"kind": "press", "asset_id": "P1", "press_serial": "HP-1", "name": "Press"},
    {"kind": "lathe", "asset_id": "L1", "lathe_serial": "LT-7", "name": "Lathe"},
    # A bench row carrying a value a press serial could match. Bench is not in
    # the equivalence, so it is never matched against a device.
    {"kind": "bench", "asset_id": "B1", "press_serial": "HP-1", "name": "Bench"},
]
_DEVICE_ROWS = [
    {"device_id": "D1", "serial": "hp-1"},
    {"device_id": "D2", "serial": "lt-7"},
]


def _cast(
    manifest: GraphManifest, resource: str, rows: list[dict], vertex: str
) -> list[dict]:
    caster = DocumentCaster(manifest.require_ingestion_model())
    result = asyncio.run(caster.cast_batch(rows, resource, params=IngestionParams()))
    return list(result.graph.vertices.get(vertex, []))


def _vertex_set(manifest: GraphManifest) -> set[str]:
    schema = manifest.graph_schema
    assert schema is not None
    return set(schema.core_schema.vertex_config.vertex_set)


def _notes(findings: tuple[NamingFinding, ...], kind: str) -> list[NamingFinding]:
    return [f for f in findings if f.kind == kind and f.severity == "note"]


class TestVocabularyGroupWithPartialEquivalence:
    """Vocabulary ``Press, Lathe, Bench -> Machine``; equivalence ``[Press, Lathe] ~ Device``."""

    def test_the_group_closes_over_the_vocabulary(self) -> None:
        resolution = resolve_clusters(
            _engineer_op(), left=_register_manifest(), right=_devices_manifest()
        )

        (cluster,) = resolution.index.vertices
        assert cluster.into == "Machine"
        assert set(cluster.left) == {"Press", "Lathe", "Bench"}
        assert cluster.right == ("Device",)
        assert set(cluster.declared_left) == {"Press", "Lathe"}

    def test_the_union_has_one_class(self) -> None:
        union = merge_manifests(
            _register_manifest(), _devices_manifest(), _engineer_op()
        )

        assert _vertex_set(union) == {"Machine"}

    def test_each_member_derives_from_its_own_column(self) -> None:
        union = merge_manifests(
            _register_manifest(), _devices_manifest(), _engineer_op()
        )

        register = _cast(union, "register", _REGISTER_ROWS, "Machine")
        devices = _cast(union, "devices", _DEVICE_ROWS, "Machine")

        press = next(doc for doc in register if doc.get("press__asset_id") == "P1")
        lathe = next(doc for doc in register if doc.get("lathe__asset_id") == "L1")
        device_ids = {doc["device__device_id"]: doc["id"] for doc in devices}
        assert press["match_key"] == "hp-1"
        assert press["id"] == device_ids["D1"]
        assert lathe["match_key"] == "lt-7"
        assert lathe["id"] == device_ids["D2"]

    def test_a_members_key_space_names_its_demoted_key(self) -> None:
        """``press`` and ``lathe`` are two key spaces; Bench keeps the origin's."""
        union, report = merge_manifests_with_report(
            _register_manifest(), _devices_manifest(), _engineer_op()
        )

        machine = union.require_schema().core_schema.vertex_config["Machine"]
        assert {s.name: list(s.properties) for s in machine.secondary_identities} == {
            "press": ["press__asset_id"],
            "lathe": ["lathe__asset_id"],
            "maintenance": ["maintenance__asset_id"],
            "device": ["device__device_id"],
        }
        register = _cast(union, "register", _REGISTER_ROWS, "Machine")
        assert sorted(
            (k, v) for doc in register for k, v in doc.items() if k.endswith("asset_id")
        ) == [
            ("lathe__asset_id", "L1"),
            ("maintenance__asset_id", "B1"),
            ("press__asset_id", "P1"),
        ]
        assert report.shared_key_spaces == []

    @staticmethod
    def _register_with(*resources: dict) -> GraphManifest:
        left = _register_manifest()
        manifest = GraphManifest.from_config(
            {
                **left.to_dict(skip_defaults=True),
                "ingestion_model": {
                    "resources": [
                        *left.require_ingestion_model().to_dict(skip_defaults=True)[
                            "resources"
                        ],
                        *resources,
                    ]
                },
            }
        )
        manifest.finish_init()
        return manifest

    def test_a_reference_to_one_member_is_pinned_to_its_key_space(self) -> None:
        left = self._register_with(
            {
                "name": "press_refs",
                "pipeline": [{"vertex": "Press", "lookup_only": True}],
            }
        )
        _union, report = merge_manifests_with_report(
            left, _devices_manifest(), _engineer_op()
        )

        assert [(r.resource, r.members, r.key) for r in report.references] == [
            ("press_refs", ("Press",), "press")
        ]

    def test_a_router_referencing_members_in_two_key_spaces_is_refused(
        self,
    ) -> None:
        """One reference cannot select both ``press`` and ``lathe``."""
        left = self._register_with(
            {
                "name": "refs",
                "pipeline": [
                    {
                        "vertex_router": {
                            "type_field": "kind",
                            "type_map": {"press": "Press", "lathe": "Lathe"},
                            "type_map_only": True,
                            "lookup_only": True,
                        }
                    }
                ],
            }
        )
        with pytest.raises(MergeIdentityError, match="refs") as refused:
            merge_manifests(left, _devices_manifest(), _engineer_op())
        assert refused.value.check == "ambiguous-reference"

    def test_a_member_put_in_two_key_spaces_is_refused(self) -> None:
        """``Device`` and its canonical spelling ``Sensor`` name one member."""
        op = _engineer_op(
            into="Machine",
            key_spaces={
                "left": {"Press": "press", "Lathe": "lathe"},
                "right": {"Device": "device", "Sensor": "iot"},
            },
        )
        op = op.model_copy(
            update={
                "canonical_maps": {
                    "left": _VOCABULARY,
                    "right": CanonicalMap(vertices={"Device": "Sensor"}),
                }
            }
        )

        with pytest.raises(MergeIdentityError, match="right:Device") as refused:
            merge_manifests(_register_manifest(), _devices_manifest(), op)
        assert refused.value.check == "key-space"
        assert "several key spaces" in str(refused.value)

    def test_a_member_named_nowhere_falls_back_in_the_origins_key_space(
        self,
    ) -> None:
        """Press and Bench both keep ``asset_id`` under ``maintenance``: one key."""
        op = _engineer_op(
            key_spaces={"left": {"Lathe": "lathe"}, "right": {"Device": "device"}}
        )

        with pytest.raises(MergeNamingError) as refused:
            merge_manifests(_register_manifest(), _devices_manifest(), op)
        (finding,) = refused.value.findings
        assert finding.check == "key-space"
        assert {"left:Press", "left:Bench"} <= set(finding.subjects)
        assert "['maintenance__asset_id']" in finding.message

    def test_members_named_alike_share_one_fallback_branch(self) -> None:
        op = _engineer_op(
            key_spaces={
                "left": {
                    "Press": "maintenance",
                    "Bench": "maintenance",
                    "Lathe": "lathe",
                },
                "right": {"Device": "device"},
            }
        )
        union = merge_manifests(_register_manifest(), _devices_manifest(), op)

        machine = union.require_schema().core_schema.vertex_config["Machine"]
        secondaries = {s.name: list(s.properties) for s in machine.secondary_identities}
        assert secondaries["maintenance"] == ["maintenance__asset_id"]
        assert secondaries["lathe"] == ["lathe__asset_id"]
        assert "press" not in secondaries
        funnel = machine.identity_funnel
        assert funnel is not None
        assert [b.id for b in funnel.branches] == [
            "match_key",
            "maintenance__asset_id",
            "lathe__asset_id",
            "device__device_id",
        ]

    def test_a_key_space_that_cannot_be_one_is_refused(self) -> None:
        op = _engineer_op(
            key_spaces={
                "left": {"Press": "p:1", "Lathe": "lathe", "Bench": "bench"},
                "right": {"Device": "device"},
            }
        )
        with pytest.raises(MergeIdentityError, match="left:Press") as refused:
            merge_manifests(_register_manifest(), _devices_manifest(), op)
        assert refused.value.check == "key-space"

    def test_a_vocabulary_only_member_keeps_its_own_key_and_never_matches(
        self,
    ) -> None:
        union = merge_manifests(
            _register_manifest(), _devices_manifest(), _engineer_op()
        )

        register = _cast(union, "register", _REGISTER_ROWS, "Machine")
        devices = _cast(union, "devices", _DEVICE_ROWS, "Machine")

        bench = next(
            doc for doc in register if doc.get("maintenance__asset_id") == "B1"
        )
        assert bench.get("match_key") is None
        assert bench["id"] not in {doc["id"] for doc in devices}

    def test_a_member_no_branch_keys_is_refused_without_fallback(self) -> None:
        result = build_naming(
            _engineer_op(fallback=None),
            left=_register_manifest(),
            right=_devices_manifest(),
        )

        (finding,) = result.blocking
        assert finding.kind == "identity-coverage"
        assert "left:Bench" in finding.subjects
        assert "fallback: own_key" in finding.message
        (repair,) = finding.repairs
        assert repair.kind == "set_fallback"
        assert repair.replaces == 0
        (payload,) = repair.vertex_equivalences
        assert payload["fallback"] == "own_key"
        assert VertexEquivalence.model_validate(payload).identity == ["match_key"]

    def test_the_fallback_key_space_is_the_op_origin(self) -> None:
        op = _engineer_op().model_copy(
            update={"origins": {"left": "plant", "right": "iot"}}
        )
        resolution = resolve_clusters(
            op, left=_register_manifest(), right=_devices_manifest()
        )

        assert resolution.fallback_branches["Machine"] == (
            ("left", "Press", ("press__asset_id",)),
            ("left", "Lathe", ("lathe__asset_id",)),
            ("left", "Bench", ("plant__asset_id",)),
            ("right", "Device", ("device__device_id",)),
        )

    def test_a_derive_attribute_is_keyed_like_the_derived_branch(self) -> None:
        (derived,) = _TRIAGE
        assert isinstance(derived, DerivedKey)
        op = _engineer_op(derive={"match_key": derived.sources}, identity=["match_key"])

        refused = build_naming(
            _engineer_op(
                derive={"match_key": derived.sources},
                identity=["match_key"],
                fallback=None,
            ),
            left=_register_manifest(),
            right=_devices_manifest(),
        )
        (finding,) = refused.blocking
        assert finding.kind == "identity-coverage"
        assert "left:Bench" in finding.subjects
        union = merge_manifests(_register_manifest(), _devices_manifest(), op)
        reference = merge_manifests(
            _register_manifest(), _devices_manifest(), _engineer_op()
        )
        assert union.to_dict() == reference.to_dict()

    @pytest.mark.parametrize(
        "equivalence",
        [
            pytest.param({"into": "Machine"}, id="into-agrees"),
            pytest.param({"left": "Machine"}, id="canonical-spelling"),
            pytest.param({"left": "Press"}, id="one-member-named"),
        ],
    )
    def test_every_spelling_yields_the_same_records(
        self, equivalence: dict[str, object]
    ) -> None:
        reference = merge_manifests(
            _register_manifest(), _devices_manifest(), _engineer_op()
        )
        union = merge_manifests(
            _register_manifest(), _devices_manifest(), _engineer_op(**equivalence)
        )

        assert _vertex_set(union) == {"Machine"}
        assert _cast(union, "register", _REGISTER_ROWS, "Machine") == _cast(
            reference, "register", _REGISTER_ROWS, "Machine"
        )

    @pytest.mark.parametrize("into", ["Equipment", "Device"])
    def test_into_names_the_whole_group_and_says_it_overrides(self, into: str) -> None:
        op = _engineer_op(into=into)
        resolution = resolve_clusters(
            op, left=_register_manifest(), right=_devices_manifest()
        )
        union = merge_manifests(_register_manifest(), _devices_manifest(), op)

        assert _vertex_set(union) == {into}
        (note,) = _notes(resolution.findings, "vocabulary_override")
        assert "Machine" in note.message

    def test_triage_may_key_a_member_the_equivalence_does_not_list(self) -> None:
        triage = [
            DerivedKey(
                name="match_key",
                sources={
                    "register": {
                        "Press": DerivationSpec(input=["press_serial"]),
                        "Lathe": DerivationSpec(input=["lathe_serial"]),
                        "Bench": DerivationSpec(input=["press_serial"]),
                    },
                    "devices": DerivationSpec(input=["serial"]),
                },
            ),
        ]
        union = merge_manifests(
            _register_manifest(), _devices_manifest(), _engineer_op(identity=triage)
        )

        register = _cast(union, "register", _REGISTER_ROWS, "Machine")
        bench = next(
            doc for doc in register if doc.get("maintenance__asset_id") == "B1"
        )
        assert bench["match_key"] == "hp-1"

    def test_a_composite_own_key_is_one_fallback_branch(self) -> None:
        union = merge_manifests(
            _register_manifest(bench_identity=["asset_id", "name"]),
            _devices_manifest(),
            _engineer_op(),
        )

        machine = union.require_schema().core_schema.vertex_config["Machine"]
        funnel = machine.identity_funnel
        assert funnel is not None
        assert [b.properties for b in funnel.branches][3] == [
            "maintenance__asset_id",
            "maintenance__name",
        ]

    def test_a_composite_own_key_is_refused_without_fallback(self) -> None:
        with pytest.raises(MergeNamingError) as excinfo:
            merge_manifests(
                _register_manifest(bench_identity=["asset_id", "name"]),
                _devices_manifest(),
                _engineer_op(fallback=None),
            )

        (finding,) = excinfo.value.findings
        assert finding.kind == "identity-coverage"
        assert "left:Bench" in finding.subjects
        assert finding.repairs and finding.repairs[0].kind == "set_fallback"

    def test_two_vocabulary_names_need_into(self) -> None:
        op = _engineer_op()
        op = op.model_copy(
            update={
                "canonical_maps": {
                    "left": _VOCABULARY,
                    "right": CanonicalMap(vertices={"Device": "Sensor"}),
                }
            }
        )
        with pytest.raises(MergeNamingError) as excinfo:
            resolve_clusters(op, left=_register_manifest(), right=_devices_manifest())

        (finding,) = excinfo.value.findings
        assert finding.kind == "unnamed-cluster"
        assert {r.kind for r in finding.repairs} == {"set_into"}
        assert {r.vertex_equivalences[0]["into"] for r in finding.repairs} == {
            "Machine",
            "Sensor",
        }

    def test_two_equivalences_in_one_group_share_one_identity(self) -> None:
        op = MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence.model_validate(
                    {
                        "left": "Press",
                        "right": "Device",
                        **split_identity(_TRIAGE),
                        "properties": _SERIALS,
                        **_OWN_KEYS,
                    }
                ),
                VertexEquivalence(left="Lathe", right="Gauge"),
            ],
            canonical_maps={"left": _VOCABULARY},
        )

        resolution = resolve_clusters(
            op, left=_register_manifest(), right=_devices_manifest(gauges=True)
        )

        (cluster,) = resolution.index.vertices
        assert set(cluster.right) == {"Device", "Gauge"}

    def test_two_identities_in_one_group_are_refused(self) -> None:
        op = MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence.model_validate(
                    {
                        "left": "Press",
                        "right": "Device",
                        **split_identity(_TRIAGE),
                        **_OWN_KEYS,
                    }
                ),
                VertexEquivalence(left="Lathe", right="Gauge", identity=["serial"]),
            ],
            canonical_maps={"left": _VOCABULARY},
        )

        with pytest.raises(MergeNamingError) as excinfo:
            resolve_clusters(
                op, left=_register_manifest(), right=_devices_manifest(gauges=True)
            )

        (finding,) = excinfo.value.findings
        assert finding.kind == "identity-disagreement"


# --------------------------------------------------------------------------- #
# Reusing names: any name from either side may be a name in the union.
# --------------------------------------------------------------------------- #


def _maintenance() -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "maintenance", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Asset",
                                "properties": [
                                    {"name": "asset_id", "type": "STRING"},
                                    "serial_number",
                                ],
                                "identity": ["asset_id"],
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
                                "target": "Asset",
                                "relation": "targets",
                            }
                        ]
                    },
                },
            },
        }
    )
    manifest.finish_init()
    return manifest


def _sensors() -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "sensors", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Device",
                                "properties": [
                                    {"name": "asset_id", "type": "STRING"},
                                    "serial_number",
                                ],
                                "identity": ["asset_id"],
                            }
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
        }
    )
    manifest.finish_init()
    return manifest


def _asset_device(**fields: object) -> VertexEquivalence:
    return VertexEquivalence.model_validate(
        {"left": "Asset", "right": "Device", **fields}
    )


class TestReusingNames:
    def test_into_reuses_a_name_the_vocabulary_vacates(self) -> None:
        op = MergeManifestsOp(
            vertex_equivalences=[_asset_device(into="WorkOrder")],
            canonical_maps={"left": CanonicalMap(vertices={"WorkOrder": "Ticket"})},
        )

        union = merge_manifests(_maintenance(), _sensors(), op)

        assert _vertex_set(union) == {"WorkOrder", "Ticket"}

    def test_renames_chain_simultaneously(self) -> None:
        op = MergeManifestsOp.model_validate(
            {
                "renames": {
                    "left": {"vertices": {"Asset": "WorkOrder", "WorkOrder": "Ticket"}}
                }
            }
        )

        union = merge_manifests(_maintenance(), _sensors(), op)

        assert _vertex_set(union) == {"WorkOrder", "Ticket", "Device"}

    def test_a_swap_through_the_vocabulary(self) -> None:
        op = MergeManifestsOp(
            vertex_equivalences=[_asset_device(into="WorkOrder")],
            canonical_maps={"left": CanonicalMap(vertices={"WorkOrder": "Asset"})},
        )

        union = merge_manifests(_maintenance(), _sensors(), op)

        assert _vertex_set(union) == {"WorkOrder", "Asset"}
        schema = union.graph_schema
        assert schema is not None
        (edge,) = schema.core_schema.edge_config.edges
        assert (edge.source, edge.target) == ("Asset", "WorkOrder")

    def test_into_is_never_translated_by_the_vocabulary(self) -> None:
        op = MergeManifestsOp(
            vertex_equivalences=[_asset_device(into="Asset")],
            canonical_maps={"left": CanonicalMap(vertices={"Asset": "Machine"})},
        )

        resolution = resolve_clusters(op, left=_maintenance(), right=_sensors())
        union = merge_manifests(_maintenance(), _sensors(), op)

        assert "Asset" in _vertex_set(union)
        assert "Machine" not in _vertex_set(union)
        assert _notes(resolution.findings, "vocabulary_override")

    def test_an_occupied_name_is_one_finding_with_the_whole_fiber(self) -> None:
        op = MergeManifestsOp(vertex_equivalences=[_asset_device(into="WorkOrder")])

        with pytest.raises(MergeNamingError) as excinfo:
            merge_manifests(_maintenance(), _sensors(), op)

        (finding,) = excinfo.value.findings
        assert finding.kind == "occupied-into"
        assert set(finding.subjects) >= {
            "left:Asset",
            "right:Device",
            "left:WorkOrder",
            "merged:WorkOrder",
        }
        assert finding.repairs[0].kind == "rename_away"
        assert finding.repairs[-1].kind == "extend_cluster"

    def test_a_rename_of_a_group_member_is_refused(self) -> None:
        op = MergeManifestsOp.model_validate(
            {
                "vertex_equivalences": [{"left": "Asset", "right": "Device"}],
                "renames": {"left": {"vertices": {"Asset": "Machine"}}},
            }
        )

        with pytest.raises(MergeNamingError) as excinfo:
            merge_manifests(_maintenance(), _sensors(), op)

        kinds = {f.kind for f in excinfo.value.findings}
        assert "double-home" in kinds

    def test_every_fault_is_reported_at_once(self) -> None:
        op = MergeManifestsOp.model_validate(
            {
                "vertex_equivalences": [
                    {"left": "Asset", "right": "Device", "into": "WorkOrder"},
                    {"left": "Assett", "right": "Device2", "into": "Spare"},
                ],
                "renames": {"left": {"vertices": {"Ghost": "Spectre"}}},
            }
        )

        with pytest.raises(MergeNamingError) as excinfo:
            merge_manifests(_maintenance(), _sensors(), op)

        kinds = sorted(f.kind for f in excinfo.value.findings if f.severity != "note")
        assert kinds == [
            "dangling-entry",
            "occupied-into",
            "unknown-member",
            "unknown-member",
        ]
        for finding in excinfo.value.findings:
            assert finding.message in str(excinfo.value)


# --------------------------------------------------------------------------- #
# Showing the graph, and suggesting the declarations that settle it.
# --------------------------------------------------------------------------- #


def _customers(*names: str) -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "-".join(names), "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": n,
                                "properties": [{"name": "id", "type": "STRING"}],
                                "identity": ["id"],
                            }
                            for n in names
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            }
        }
    )
    manifest.finish_init()
    return manifest


class TestTheNamingTable:
    def test_one_row_per_union_name_and_provenance(self) -> None:
        result = build_naming(
            _engineer_op(), left=_register_manifest(), right=_devices_manifest()
        )

        rows = result.graph.rows("vertex")

        assert rows == [
            ("Machine", ["Lathe", "Press"], ["Device"], "equivalence"),
            ("Machine", ["Bench"], [], "vocabulary"),
        ]

    def test_the_table_is_text_with_a_header(self) -> None:
        result = build_naming(
            _engineer_op(), left=_register_manifest(), right=_devices_manifest()
        )

        lines = naming_table(result.graph)

        assert lines[0].split() == ["merged", "left", "right", "via"]
        assert "Bench" in lines[2] and lines[2].rstrip().endswith("vocabulary")


class TestSuggestions:
    def test_a_scaffold_declares_every_shared_name_and_guesses_none(self) -> None:
        left = _customers("Customer", "OrderLine")
        right = _customers("Customer", "order_line")

        op = suggest_merge_op(left, right)

        assert [(e.left, e.right, e.into) for e in op.vertex_equivalences] == [
            ("Customer", "Customer", "Customer")
        ]

    def test_an_occupied_name_is_settled_by_renaming_it_away(self) -> None:
        op = MergeManifestsOp(vertex_equivalences=[_asset_device(into="WorkOrder")])

        suggested = suggest_merge_op(_maintenance(), _sensors(), op)
        union = merge_manifests(_maintenance(), _sensors(), suggested)

        assert suggested.renames.left.vertices == {"WorkOrder": "WorkOrder_left"}
        assert _vertex_set(union) == {"WorkOrder", "WorkOrder_left"}

    def test_an_uncovered_member_is_settled_by_setting_the_fallback(self) -> None:
        suggested = suggest_merge_op(
            _register_manifest(), _devices_manifest(), _engineer_op(fallback=None)
        )

        (equivalence,) = suggested.vertex_equivalences
        assert equivalence.fallback == "own_key"
        assert equivalence.key_spaces == _OWN_KEYS["key_spaces"]
        assert (
            merge_manifests(
                _register_manifest(), _devices_manifest(), suggested
            ).to_dict()
            == merge_manifests(
                _register_manifest(), _devices_manifest(), _engineer_op()
            ).to_dict()
        )


class TestThePreview:
    def test_every_problem_merge_lists_is_a_refusal(self) -> None:
        op = MergeManifestsOp.model_validate(
            {
                "vertex_equivalences": [
                    {"left": "Asset", "right": "Device", "into": "WorkOrder"},
                    {"left": "Assett", "right": "Device2", "into": "Spare"},
                ],
                "renames": {"left": {"vertices": {"Ghost": "Spectre"}}},
            }
        )

        preview = preview_merge(_maintenance(), _sensors(), op)

        refusals = sorted(f.kind for f in preview.findings if f.severity == "refusal")
        assert refusals == [
            "dangling-entry",
            "occupied-into",
            "unknown-member",
            "unknown-member",
        ]

    def test_a_vocabulary_joined_member_is_drawn_as_a_map_edge(self) -> None:
        preview = preview_merge(
            _register_manifest(), _devices_manifest(), _engineer_op(), attempt=False
        )

        declared = preview.edges_between("left:Press", "merged:Machine")
        joined = preview.edges_between("left:Bench", "merged:Machine")
        assert [e.kind for e in declared] == ["member"]
        assert [(e.kind, e.label) for e in joined] == [("map", "vocabulary")]

    def test_a_demoted_key_lists_only_the_branches_its_member_can_reach(self) -> None:
        """Bench joins by the vocabulary alone: no derivation keys it, so its
        records complete only their own key's fallback branch."""
        preview = preview_merge(
            _register_manifest(), _devices_manifest(), _engineer_op()
        )

        notes = {
            f.message.split(" key on ")[0]: f.message
            for f in preview.findings
            if f.kind == "lookup_demotion"
        }
        assert "records of left:Bench" not in notes
        assert "['match_key', 'press__asset_id']" in notes["records of left:Press"]
        assert "['match_key', 'device__device_id']" in notes["records of right:Device"]


class TestAVocabularyAcknowledgesItsOwnMerges:
    """A merge only the vocabulary makes has no equivalence to carry `allow`."""

    @staticmethod
    def _parts() -> GraphManifest:
        manifest = GraphManifest.from_config(
            {
                "schema": {
                    "metadata": {"name": "parts", "version": "1.0.0"},
                    "graph": {
                        "vertex_config": {
                            "vertices": [
                                {
                                    "name": n,
                                    "properties": [{"name": "id", "type": "STRING"}],
                                    "identity": ["id"],
                                }
                                for n in ("Engine", "Pump")
                            ]
                        },
                        "edge_config": {
                            "edges": [
                                {
                                    "source": "Engine",
                                    "target": "Pump",
                                    "relation": "drives",
                                }
                            ]
                        },
                    },
                }
            }
        )
        manifest.finish_init()
        return manifest

    def test_a_self_relation_needs_the_map_to_accept_it(self) -> None:
        def op(*accepted: RefusalKind) -> MergeManifestsOp:
            return MergeManifestsOp(
                canonical_maps={
                    "left": CanonicalMap(
                        vertices={"Engine": "Part", "Pump": "Part"},
                        accept=accept_of("map-merge", *accepted),
                    )
                }
            )

        with pytest.raises(ValueError, match="self-relation"):
            merge_manifests(self._parts(), _customers("Customer"), op())
        union = merge_manifests(
            self._parts(), _customers("Customer"), op("self-relation")
        )
        assert _vertex_set(union) == {"Part", "Customer"}


# --------------------------------------------------------------------------- #
# An acknowledgement covers its own group, never another.
# --------------------------------------------------------------------------- #


_Accept = Literal["self-relation", "observation-fusion"]


def _two_pairs() -> GraphManifest:
    """Two pairs of types, each pair joined by an edge."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "pairs", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": n,
                                "properties": [{"name": "id", "type": "STRING"}],
                                "identity": ["id"],
                            }
                            for n in ("Engine", "Pump", "Valve", "Pipe")
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {
                                "source": "Engine",
                                "target": "Pump",
                                "relation": "drives",
                            },
                            {"source": "Valve", "target": "Pipe", "relation": "seals"},
                        ]
                    },
                },
            }
        }
    )
    manifest.finish_init()
    return manifest


class TestAnAcknowledgementIsPerGroup:
    @staticmethod
    def _op(
        first: list[_Accept], second: list[_Accept], map_accept: Sequence[_Accept] = ()
    ) -> MergeManifestsOp:
        return MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(
                    left=["Engine", "Pump"],
                    right="Motor",
                    into="Motor",
                    accept=accept_of(*first),
                ),
                VertexEquivalence(
                    left=["Valve", "Pipe"],
                    right="Fitting",
                    into="Fitting",
                    accept=accept_of(*second),
                ),
            ],
            canonical_maps=(
                {"left": CanonicalMap(accept=accept_of(*map_accept))}
                if map_accept
                else {}
            ),
        )

    def test_one_groups_allow_does_not_license_the_others(self) -> None:
        with pytest.raises(MergeNamingError) as excinfo:
            merge_manifests(
                _two_pairs(),
                _customers("Motor", "Fitting"),
                self._op(["self-relation"], []),
            )

        (finding,) = excinfo.value.findings
        assert finding.kind == "self-relation"
        assert "merged:Fitting" in finding.subjects
        (repair,) = finding.repairs
        assert repair.kind == "acknowledge"
        assert repair.replaces == 1
        assert repair.vertex_equivalences[0]["accept"] == ["self-relation"]

    def test_each_group_accepting_its_own_merges(self) -> None:
        union = merge_manifests(
            _two_pairs(),
            _customers("Motor", "Fitting"),
            self._op(["self-relation"], ["self-relation"]),
        )

        assert _vertex_set(union) == {"Motor", "Fitting"}

    def test_a_map_flag_does_not_license_an_equivalences_merge(self) -> None:
        with pytest.raises(MergeNamingError, match="self-relation") as excinfo:
            merge_manifests(
                _two_pairs(),
                _customers("Motor", "Fitting"),
                self._op([], [], ["self-relation"]),
            )

        assert {f.kind for f in excinfo.value.findings} == {"self-relation"}
        assert len(excinfo.value.findings) == 2

    def test_the_preview_reports_it_without_running_the_union(self) -> None:
        preview = preview_merge(
            _two_pairs(),
            _customers("Motor", "Fitting"),
            self._op(["self-relation"], []),
            attempt=False,
        )

        assert [f.kind for f in preview.blocking] == ["self-relation"]


# --------------------------------------------------------------------------- #
# An edge resource whose role routers reach a member the vocabulary joins.
# --------------------------------------------------------------------------- #


def _links_manifest() -> GraphManifest:
    """Presses and benches, plus a link table routing both ends by type.

    The link resource's two open routers reach every class of the side, so
    the pipeline says it produces ``Bench``; but one level has one transform
    buffer, which cannot hold a different derived value per role.
    """
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "plant", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": name,
                                "properties": [
                                    {"name": "asset_id", "type": "STRING"},
                                    "name",
                                ],
                                "identity": ["asset_id"],
                            }
                            for name in ("Press", "Bench")
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {"source": "Press", "target": "Bench", "relation": "feeds"}
                        ]
                    },
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": "presses", "pipeline": [{"vertex": "Press"}]},
                    {"name": "benches", "pipeline": [{"vertex": "Bench"}]},
                    {
                        "name": "links",
                        "pipeline": [
                            {
                                "vertex_router": {
                                    "role": "source",
                                    "type_field": "source_type",
                                    "from": {"asset_id": "source_id"},
                                }
                            },
                            {
                                "vertex_router": {
                                    "role": "target",
                                    "type_field": "target_type",
                                    "from": {"asset_id": "target_id"},
                                }
                            },
                            {
                                "edge": {
                                    "source_role": "source",
                                    "target_role": "target",
                                    "relation_field": "relation",
                                }
                            },
                        ],
                    },
                ],
                "transforms": [],
            },
        }
    )
    manifest.finish_init()
    return manifest


_LINKS_VOCABULARY = CanonicalMap(
    vertices={"Press": "Machine", "Bench": "Machine"}, accept=accept_of("map-merge")
)


#: Devices derive a match key from their serial; presses and benches have none.
_LINKS_MATCH = DerivedKey(
    name="match_key", sources={"devices": DerivationSpec(input=["serial"])}
)


def _links_op(
    identity: list[object] | None = None,
    *,
    left: tuple[str, ...] = ("Press",),
    fallback: str | None = "own_key",
    key_spaces: dict[str, dict[str, str]] | None = None,
) -> MergeManifestsOp:
    """``Press, Bench -> Machine``; ``[Press] ~ Device``, each in its own key space."""
    fields: dict[str, Any] = {
        "left": list(left),
        "right": "Device",
        "into": "Machine",
        "accept": ["self-relation"],
        "identity": [_LINKS_MATCH] if identity is None else identity,
        "key_spaces": (
            {"left": {"Press": "press"}, "right": {"Device": "device"}}
            if key_spaces is None
            else key_spaces
        ),
    }
    if fallback is not None:
        fields["fallback"] = fallback
    fields.update(split_identity(fields.pop("identity")))
    return MergeManifestsOp(
        vertex_equivalences=[VertexEquivalence.model_validate(fields)],
        canonical_maps={"left": _LINKS_VOCABULARY},
    )


def _links_steps(union: GraphManifest) -> list[dict]:
    resource = next(
        r for r in union.require_ingestion_model().resources if r.name == "links"
    )
    return [normalize_actor_step(dict(step)) for step in resource.pipeline]


class TestAnEdgeResourceReferencesAJoinedMember:
    def test_the_edge_resource_gets_no_key_of_its_own(self) -> None:
        """Bench's records lack a key in ``benches``; ``links`` only references it."""
        result = build_naming(
            _links_op(fallback=None), left=_links_manifest(), right=_devices_manifest()
        )

        (finding,) = result.blocking
        assert finding.kind == "identity-coverage"
        assert "left:Bench" in finding.subjects
        assert "'benches'" in finding.message and "links" not in finding.message
        (note,) = _notes(result.findings, "reference_only")
        assert "left:Bench" in note.subjects
        assert "links" in note.message

    def test_the_fallback_adds_one_branch_per_member_not_per_resource(self) -> None:
        resolution = resolve_clusters(
            _links_op(), left=_links_manifest(), right=_devices_manifest()
        )

        assert resolution.fallback_branches["Machine"] == (
            ("left", "Press", ("press__asset_id",)),
            ("left", "Bench", ("plant__asset_id",)),
            ("right", "Device", ("device__device_id",)),
        )
        assert not _notes(resolution.findings, "reference_only")

    def test_members_in_different_key_spaces_cannot_be_attached_by_one_router(
        self,
    ) -> None:
        """``Press`` ids are in ``press``, ``Bench`` ids in the origin's ``plant``."""
        op = _links_op(left=("Press", "Bench"), fallback=None)
        with pytest.raises(MergeIdentityError, match="links") as refused:
            merge_manifests(_links_manifest(), _devices_manifest(), op)
        assert refused.value.check == "ambiguous-reference"
        alone = preview_merge(_links_manifest(), _devices_manifest(), op, attempt=False)
        assert "ambiguous-reference" in {
            f.kind for f in alone.findings if f.severity == "possible"
        }

    def test_under_fallback_each_router_keys_its_member_on_its_own_key(
        self,
    ) -> None:
        """A link endpoint completes its member's fallback branch, as its node does."""
        union = merge_manifests(_links_manifest(), _devices_manifest(), _links_op())

        row = {
            "source_type": "Press",
            "source_id": "P1",
            "target_type": "Bench",
            "target_id": "B1",
            "relation": "feeds",
        }
        ends = _cast(union, "links", [row], "Machine")
        nodes = [
            *_cast(union, "presses", [{"asset_id": "P1"}], "Machine"),
            *_cast(union, "benches", [{"asset_id": "B1"}], "Machine"),
        ]
        assert sorted(d["id"] for d in ends) == sorted(d["id"] for d in nodes)
        assert not any(step.get("find") for step in _links_steps(union))

    def test_the_union_attaches_the_merged_class_in_both_roles(self) -> None:
        """``Press`` left in the origin shares the key space ``plant`` with ``Bench``."""
        union = merge_manifests(
            _links_manifest(),
            _devices_manifest(),
            _links_op(left=("Press", "Bench"), fallback=None, key_spaces={}),
        )

        source, target, edge = _links_steps(union)
        assert source["find"] == {"Machine": "plant"}
        assert target["find"] == {"Machine": "plant"}
        assert not source.get("lookup_only") and not target.get("lookup_only")
        assert not edge.get("source_match") and not edge.get("target_match")

    def test_keying_the_edge_resource_by_member_is_refused(self) -> None:
        op = _links_op(
            [
                _LINKS_MATCH.model_copy(
                    update={
                        "sources": {
                            **_LINKS_MATCH.sources,
                            "links": {"Bench": DerivationSpec(input=["source_id"])},
                        }
                    }
                )
            ]
        )

        with pytest.raises(AlignmentConflictError, match="shared by every router"):
            merge_manifests(_links_manifest(), _devices_manifest(), op)

    def test_a_property_key_repair_does_not_name_the_edge_resource(self) -> None:
        result = build_naming(
            _links_op(identity=["device_id"], fallback=None),
            left=_links_manifest(),
            right=_devices_manifest(),
        )

        finding = next(
            f
            for f in result.blocking
            if f.kind == "identity-coverage" and "left:Bench" in f.subjects
        )
        (repair,) = finding.repairs
        assert repair.kind == "set_fallback"
        assert repair.vertex_equivalences == (
            {
                "left": ["Press"],
                "right": "Device",
                "into": "Machine",
                "identity": ["device_id"],
                "key_spaces": {
                    "left": {"Press": "press"},
                    "right": {"Device": "device"},
                },
                "accept": ["self-relation"],
                "fallback": "own_key",
            },
        )


# --------------------------------------------------------------------------- #
# A property-only key and a member the vocabulary joins.
# --------------------------------------------------------------------------- #


class TestAPropertyKeyAndAVocabularyJoinedMember:
    @staticmethod
    def _op(identity: list[object]) -> MergeManifestsOp:
        return MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence.model_validate(
                    {
                        "left": ["Press", "Lathe"],
                        "right": "Device",
                        "properties": _SERIALS,
                        "identity": identity,
                    }
                )
            ],
            canonical_maps={"left": _VOCABULARY},
        )

    def test_a_member_that_cannot_fill_the_key_is_refused_with_the_fallback(
        self,
    ) -> None:
        result = build_naming(
            self._op(["serial"]), left=_register_manifest(), right=_devices_manifest()
        )

        (finding,) = result.blocking
        assert finding.kind == "identity-coverage"
        assert "left:Bench" in finding.subjects
        (repair,) = finding.repairs
        assert repair.kind == "set_fallback"
        assert repair.replaces == 0
        assert repair.vertex_equivalences == (
            {
                "left": ["Press", "Lathe"],
                "right": "Device",
                "properties": [
                    {
                        "left": {"Press": "press_serial", "Lathe": "lathe_serial"},
                        "right": "serial",
                        "into": "serial",
                    }
                ],
                "identity": ["serial"],
                "fallback": "own_key",
            },
        )

    def test_applying_the_repair_makes_the_key_a_funnel_that_keeps_it(
        self,
    ) -> None:
        (finding,) = build_naming(
            self._op(["serial"]), left=_register_manifest(), right=_devices_manifest()
        ).blocking
        repaired = apply_repair(self._op(["serial"]), finding.repairs[0])
        assert repaired is not None
        # Press and Lathe keep `asset_id` too: one register, so one key space.
        (equivalence,) = repaired.vertex_equivalences
        repaired = repaired.model_copy(
            update={
                "vertex_equivalences": [
                    equivalence.model_copy(
                        update={
                            "key_spaces": {"left": {"Press": "press", "Lathe": "lathe"}}
                        }
                    )
                ]
            }
        )

        union = merge_manifests(_register_manifest(), _devices_manifest(), repaired)

        benches = _cast(union, "register", _REGISTER_ROWS[2:], "Machine")
        assert [b["maintenance__asset_id"] for b in benches] == ["B1"]
        machine = union.require_schema().core_schema.vertex_config["Machine"]
        assert machine.identity == ["id"]
        funnel = machine.identity_funnel
        assert funnel is not None
        assert [b.id for b in funnel.branches] == [
            "serial",
            "press__asset_id",
            "lathe__asset_id",
            "maintenance__asset_id",
            "sensors__device_id",
        ]


# --------------------------------------------------------------------------- #
# The group's `into`, wherever it is written.
# --------------------------------------------------------------------------- #


def test_into_on_a_later_equivalence_of_the_group_is_the_declared_into() -> None:
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(left="Press", right="Device"),
            VertexEquivalence(left="Lathe", right="Gauge", into="Equipment"),
        ],
        canonical_maps={"left": _VOCABULARY},
    )

    result = build_naming(
        op, left=_register_manifest(), right=_devices_manifest(gauges=True)
    )

    (cluster,) = result.resolution.index.vertices
    assert cluster.into == "Equipment"
    assert cluster.declared_into == "Equipment"


# --------------------------------------------------------------------------- #
# Two classes of one side on one name.
# --------------------------------------------------------------------------- #


class TestTwoClassesOfOneSideOnOneName:
    @staticmethod
    def _op() -> MergeManifestsOp:
        return MergeManifestsOp(
            canonical_maps={"left": CanonicalMap(vertices={"Asset": "WorkOrder"})}
        )

    def test_the_class_the_vocabulary_moved_can_keep_its_own_name(self) -> None:
        result = build_naming(self._op(), left=_maintenance(), right=_sensors())

        (finding,) = result.blocking
        assert finding.kind == "occupied-into"
        keep, away = finding.repairs
        assert keep.renames == {"left": {"vertices": {"Asset": "Asset"}}}
        assert away.renames == {"left": {"vertices": {"WorkOrder": "WorkOrder_left"}}}

    def test_the_suggestion_keeps_it(self) -> None:
        suggested = suggest_merge_op(_maintenance(), _sensors(), self._op())

        assert suggested.renames.left.vertices == {"Asset": "Asset"}
        union = merge_manifests(_maintenance(), _sensors(), suggested)
        assert _vertex_set(union) == {"Asset", "WorkOrder", "Device"}


def test_merged_types_come_in_the_order_their_equivalences_are_declared() -> None:
    """Not alphabetically: Valve and Pipe are declared first, so Fitting leads."""
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left=["Valve", "Pipe"],
                right="Fitting",
                into="Fitting",
                accept=accept_of("self-relation"),
            ),
            VertexEquivalence(
                left=["Engine", "Pump"],
                right="Motor",
                into="Motor",
                accept=accept_of("self-relation"),
            ),
        ]
    )

    union = merge_manifests(_two_pairs(), _customers("Motor", "Fitting"), op)

    schema = union.graph_schema
    assert schema is not None
    assert [v.name for v in schema.core_schema.vertex_config.vertices] == [
        "Fitting",
        "Motor",
    ]


def test_a_suggested_declaration_is_drawn_with_a_short_caption() -> None:
    preview = preview_merge(
        _maintenance(), _customers("WorkOrder"), MergeManifestsOp(), attempt=False
    )

    labels = {e.label for e in preview.edges if e.kind == "suggested"}
    assert labels == {"declare"}
