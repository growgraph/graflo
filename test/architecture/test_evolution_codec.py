"""(De)serialization of contract operations.

No test previously loaded a *heterogeneous* op list from YAML, because there was
no way to: the discriminated union existed only as a type annotation. These
tests are the contract for the revision layer built on top of it.
"""

from __future__ import annotations

import typing
from typing import Any

import pytest
from pydantic import ValidationError

from graflo.architecture.base import LIFT_RENAMED
from graflo.architecture.evolution import ops as ops_module
from graflo.architecture.evolution.codec import (
    RevisionOp,
    is_revision_op,
    op_from_dict,
    op_to_dict,
    ops_from_dicts,
    ops_from_yaml,
    ops_to_dicts,
    ops_to_yaml_str,
)
from graflo.architecture.evolution.commit import Commit
from graflo.architecture.evolution.history import FileCommitStore
from graflo.architecture.evolution.merge3 import MergeRecipe
from graflo.architecture.evolution.ops import (
    CanonicalizeOp,
    ManifestOp,
    MergeManifestsOp,
    MergeVerticesOp,
)
from graflo.architecture.evolution.recorded import lift_recorded_commit
from graflo.architecture.graph_types import EdgeDirection

#: One canonical payload per op, keyed by discriminator.
OP_PAYLOADS: dict[str, dict] = {
    "remove_vertices": {"names": ["ghost"]},
    "set_maintained": {
        "maintained": True,
        "aggregates": {
            "crm": {"defines": [{"type": "order", "properties": ["total"]}]},
        },
        "member_of": {
            "line": {
                "type": "order",
                "via": {"source": "order", "target": "line", "relation": "has"},
            }
        },
    },
    "set_vertex_member_of": {
        "member_of": {
            "line": {
                "type": "order",
                "via": {"source": "order", "target": "line", "relation": "has"},
            },
            "note": None,
        }
    },
    "set_resource_aggregates": {
        "aggregates": {
            "crm": {
                "defines": [{"type": "party", "properties": ["email"]}],
                "edges": [{"source": "party", "target": "order"}],
                "deleted": "gone",
            },
            "links": {"defines": [{"edge": {"source": "party", "target": "order"}}]},
        }
    },
    "add_vertices": {
        "vertices": [{"name": "party", "properties": ["id"], "identity": ["id"]}]
    },
    "add_edges": {"edges": [{"source": "party", "target": "order"}]},
    "retarget_edges": {
        "edges": [{"source": "party", "target": "order", "new_target": "invoice"}]
    },
    "add_secondary_identities": {
        "additions": {"party": [{"name": "by_email", "properties": ["email"]}]}
    },
    "remove_secondary_identities": {"removals": {"party": ["by_email"]}},
    "replace_edge_identities": {
        "edges": [{"source": "party", "target": "order", "identities": [["ref"]]}]
    },
    "change_property_types": {"vertices": {"party": {"amount": {"type": "FLOAT"}}}},
    "add_vertex_indexes": {"indexes": {"party": [{"properties": ["email"]}]}},
    "remove_vertex_indexes": {"indexes": {"party": [["email"]]}},
    "add_edge_indexes": {
        "edges": [
            {
                "source": "party",
                "target": "order",
                "indexes": [{"properties": ["ref"]}],
            }
        ]
    },
    "remove_edge_indexes": {
        "edges": [{"source": "party", "target": "order", "properties": [["ref"]]}]
    },
    "set_edge_directed": {
        "edges": [{"source": "party", "target": "order"}],
        "directed": False,
    },
    "set_bindings": {"bindings": None},
    "set_db_profile": {"profile": {"db_flavor": "neo4j"}},
    "set_vertex_semantics": {
        "semantics": {"party": {"iri": "https://schema.org/Organization"}},
    },
    "set_vertex_descriptions": {"descriptions": {"party": "A trading party."}},
    "set_vertex_subclass_of": {
        "subclass_of": {"party": [{"iri": "https://schema.org/Organization"}]}
    },
    "set_edge_descriptions": {
        "edges": [
            {"source": "party", "target": "order", "description": "A party orders."}
        ]
    },
    "set_edge_subproperty_of": {
        "edges": [
            {
                "source": "party",
                "target": "order",
                "relation": "purchases",
                "subproperty_of": [
                    {"edge": {"source": "party", "target": "order"}},
                    {"iri": "https://schema.org/agent"},
                ],
            }
        ]
    },
    "set_edge_semantics": {
        "edges": [{"source": "party", "target": "order"}],
        "semantics": {"iri": "https://schema.org/seller"},
    },
    "set_property_semantics": {
        "targets": [
            {
                "vertex": "party",
                "property": "mail",
                "semantics": {"iri": "https://schema.org/email"},
            }
        ],
    },
    "set_property_descriptions": {
        "targets": [
            {"vertex": "party", "property": "mail", "description": "Where to write."},
            {
                "source": "party",
                "target": "order",
                "property": "since",
                "description": None,
            },
        ],
    },
    "merge_vertices": {"sources": ["person"], "into": "party"},
    "canonicalize": {"vertices": {"person": "party"}},
    "rename_vertex_properties": {"renames": {"party": {"mail": "email"}}},
    "remove_vertex_properties": {"removals": {"party": ["scratch"]}},
    "add_vertex_properties": {"additions": {"party": ["nickname"]}},
    "rename_vertices": {"renames": {"person": "party"}},
    "rename_relations": {"renames": {"buys": "purchases"}},
    "rename_resources": {"renames": {"src": "crm"}},
    "remove_edges": {"relations": ["obsolete"]},
    "merge_edges": {"sources": ["old"], "into": "new"},
    "rename_edge_properties": {"renames": {"purchases": {"amt": "amount"}}},
    "remove_edge_properties": {"removals": {"purchases": ["scratch"]}},
    "add_edge_properties": {"additions": {"purchases": ["note"]}},
    "add_inverse_edges": {"relations": ["purchases"]},
    "declare_edge_inverses": {"inverses": {"purchases": "purchased_by"}},
    "retract_edge_inverses": {"relations": ["purchases"]},
    "set_native_inverses": {"relations": ["purchases"]},
    "set_inverse_emission": {"steps": {"crm": [{"at": [0], "step": 2, "link": 1}]}},
    "add_resource_transforms": {
        "additions": {
            "crm": [
                {
                    "transform": {
                        "call": {
                            "function": "tagged_key",
                            "params": {"tag": "a"},
                            "input": ["party_id"],
                            "output": ["own_ref"],
                        }
                    }
                }
            ]
        },
        "at": {"crm": [1]},
    },
    "ensure_extracted_properties": {
        "additions": {
            "crm": [{"vertex": "party", "properties": ["own_ref"], "at": [1]}]
        }
    },
    "add_resources": {
        "resources": [{"name": "crm", "pipeline": [{"vertex": "party"}]}]
    },
    "remove_resources": {"names": ["crm"]},
    "reorder_resources": {"order": ["crm", "erp"]},
    "replace_resources": {
        "resources": [{"name": "crm", "pipeline": [{"vertex": "party"}]}]
    },
    "project_manifest": {"keep_vertices": ["party"]},
    "replace_identity": {
        "replacements": {"party": {"to": {"mode": "natural", "identity": ["email"]}}}
    },
    "sanitize": {"db_flavor": "neo4j"},
}


#: A manifest carrying an ingestion block, against which every schema-only op
#: in ``SCHEMA_ONLY_PAYLOADS`` applies cleanly.
_PURCHASES = {"source": "party", "target": "order", "relation": "purchases"}
SCHEMA_ONLY_FIXTURE: dict = {
    "schema": {
        "metadata": {"name": "codec-demo", "version": "1.0.0"},
        "graph": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "party",
                        "properties": ["id", "email", "amount"],
                        "identity": ["id"],
                        "secondary_identities": [
                            {"name": "by_email", "properties": ["email"]}
                        ],
                    },
                    {"name": "order", "properties": ["oid"], "identity": ["oid"]},
                    {"name": "invoice", "properties": ["inv"], "identity": ["inv"]},
                ]
            },
            "edge_config": {
                "edges": [
                    {**_PURCHASES, "properties": ["ref", "note"]},
                    {"source": "order", "target": "invoice", "relation": "billed"},
                ],
                "inverses": [{"relation": "billed", "inverse": "bills"}],
            },
        },
        "db_profile": {
            "vertex_indexes": {"party": [{"properties": ["amount"]}]},
            "edge_specs": [{**_PURCHASES, "indexes": [{"properties": ["ref"]}]}],
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "crm",
                "pipeline": [
                    {"vertex": "party"},
                    {"vertex": "order"},
                    {"source": "party", "target": "order", "relation": "purchases"},
                ],
            }
        ]
    },
}

#: The fixture made maintained, for the ops that edit a maintained manifest.
SCHEMA_ONLY_MAINTAINED: dict = {
    **SCHEMA_ONLY_FIXTURE,
    "maintained": True,
    "ingestion_model": {
        "resources": [
            {
                **SCHEMA_ONLY_FIXTURE["ingestion_model"]["resources"][0],
                "aggregate": {
                    "defines": [{"type": "party", "properties": ["amount", "email"]}],
                    "edges": [_PURCHASES],
                },
            }
        ]
    },
}
MAINTAINED_ONLY = {"set_vertex_member_of"}

#: One applicable payload per op that ``INGESTION_REWRITING_OPS`` leaves out.
SCHEMA_ONLY_PAYLOADS: dict[str, dict] = {
    "set_vertex_member_of": {"member_of": {"invoice": None}},
    "add_edge_indexes": {
        "edges": [{**_PURCHASES, "indexes": [{"properties": ["note"]}]}]
    },
    "add_edge_properties": {"additions": {"purchases": ["memo"]}},
    "add_edges": {
        "edges": [{"source": "party", "target": "invoice", "relation": "pays"}]
    },
    "add_secondary_identities": {
        "additions": {"party": [{"name": "by_amount", "properties": ["amount"]}]}
    },
    "add_vertex_indexes": {"indexes": {"party": [{"properties": ["email", "amount"]}]}},
    "add_vertex_properties": {"additions": {"party": ["nickname"]}},
    "add_vertices": {
        "vertices": [{"name": "audit", "properties": ["aid"], "identity": ["aid"]}]
    },
    "change_property_types": {"vertices": {"party": {"amount": {"type": "FLOAT"}}}},
    "declare_edge_inverses": {"inverses": {"purchases": "purchased_by"}},
    "remove_edge_indexes": {"edges": [{**_PURCHASES, "properties": [["ref"]]}]},
    "remove_secondary_identities": {"removals": {"party": ["by_email"]}},
    "remove_vertex_indexes": {"indexes": {"party": [["amount"]]}},
    "retract_edge_inverses": {"relations": ["billed"]},
    "replace_edge_identities": {"edges": [{**_PURCHASES, "identities": [["ref"]]}]},
    "set_edge_directed": {"edges": [_PURCHASES], "directed": False},
    # The fixture targets Arango, where only withdrawing is accepted.
    "set_native_inverses": {"relations": ["purchases"], "enabled": False},
    "set_bindings": {"bindings": None},
    "set_db_profile": {"profile": {"db_flavor": "neo4j"}},
    "set_edge_semantics": {
        "edges": [_PURCHASES],
        "semantics": {"iri": "https://schema.org/seller"},
    },
    "set_property_semantics": {
        "targets": [
            {
                "vertex": "party",
                "property": "email",
                "semantics": {"iri": "https://schema.org/email"},
            }
        ]
    },
    "set_property_descriptions": {
        "targets": [
            {"vertex": "party", "property": "email", "description": "Where to write."}
        ]
    },
    "set_vertex_semantics": {
        "semantics": {"party": {"iri": "https://schema.org/Organization"}}
    },
    "set_vertex_descriptions": {"descriptions": {"party": "A trading party."}},
    "set_vertex_subclass_of": {
        "subclass_of": {"party": [{"iri": "https://schema.org/Organization"}]}
    },
    "set_edge_descriptions": {
        "edges": [{**_PURCHASES, "description": "A party purchases an order."}]
    },
    "set_edge_subproperty_of": {
        "edges": [
            {**_PURCHASES, "subproperty_of": [{"iri": "https://schema.org/agent"}]}
        ]
    },
}


def _union_members() -> list[Any]:
    return list(typing.get_args(typing.get_args(RevisionOp)[0]))


def _all_ops() -> list:
    return [
        op_from_dict({"op": name, **payload}) for name, payload in OP_PAYLOADS.items()
    ]


#: Field names that changed to say what they hold; the old spelling still parses.
LEGACY_PROPERTY_NAMES: list[tuple[str, str, str, Any]] = [
    ("rename_vertices", "vertices", "renames", {"a": "b"}),
    ("rename_relations", "relations", "renames", {"a": "b"}),
]

RETIRED_PROPERTY_NAMES: list[tuple[str, str, str, Any]] = [
    ("rename_resources", "resources", "renames", {"a": "b"}),
    (
        "replace_identity",
        "vertices",
        "replacements",
        {"party": {"to": {"mode": "natural", "identity": ["email"]}}},
    ),
]


class TestLegacyFieldNames:
    @pytest.mark.parametrize(("op", "old", "new", "value"), LEGACY_PROPERTY_NAMES)
    def test_the_old_key_parses_and_the_new_key_serializes(
        self, op: str, old: str, new: str, value: Any
    ) -> None:
        legacy = op_from_dict({"op": op, old: value})
        current = op_from_dict({"op": op, new: value})
        assert legacy == current
        assert new in ops_to_dicts([legacy])[0]
        assert old not in ops_to_dicts([legacy])[0]

    @pytest.mark.parametrize(("op", "old", "new", "value"), RETIRED_PROPERTY_NAMES)
    def test_a_retired_key_is_refused_with_its_current_name(
        self, op: str, old: str, new: str, value: Any
    ) -> None:
        with pytest.raises(ValueError, match=f"`{old}` is written `{new}`"):
            op_from_dict({"op": op, old: value})

    def test_compose_equivalence_lists_name_their_new_names(self) -> None:
        with pytest.raises(ValueError, match="spell it `vertex_equivalences`"):
            MergeManifestsOp.model_validate(
                {"vertices": [{"left": "A", "right": "B", "into": "A"}]}
            )


#: Members that held a vertex or edge property under a ``field`` name: the
#: recorded op, the current one, and the refusal a strict read gives.
RENAMED_TO_PROPERTY: list[tuple[dict[str, Any], dict[str, Any], str]] = [
    (
        {"op": "add_vertex_indexes", "indexes": {"party": [{"fields": ["email"]}]}},
        {"op": "add_vertex_indexes", "indexes": {"party": [{"properties": ["email"]}]}},
        "`fields` is written `properties`",
    ),
    (
        {
            "op": "remove_edge_indexes",
            "edges": [{"source": "party", "target": "order", "fields": [["ref"]]}],
        },
        {
            "op": "remove_edge_indexes",
            "edges": [{"source": "party", "target": "order", "properties": [["ref"]]}],
        },
        "`fields` is written `properties`",
    ),
    (
        {
            "op": "remove_edge_properties",
            "per_edge": [{"source": "party", "target": "order", "fields": ["since"]}],
        },
        {
            "op": "remove_edge_properties",
            "per_edge": [
                {"source": "party", "target": "order", "properties": ["since"]}
            ],
        },
        "`fields` is written `properties`",
    ),
    (
        {
            "op": "set_property_descriptions",
            "targets": [{"vertex": "party", "field": "mail", "description": "d"}],
        },
        {
            "op": "set_property_descriptions",
            "targets": [{"vertex": "party", "property": "mail", "description": "d"}],
        },
        "`field` is written `property`",
    ),
    (
        {
            "op": "ensure_extracted_fields",
            "additions": {"crm": [{"vertex": "party", "fields": ["ref"], "at": [1]}]},
        },
        {
            "op": "ensure_extracted_properties",
            "additions": {
                "crm": [{"vertex": "party", "properties": ["ref"], "at": [1]}]
            },
        },
        "op `ensure_extracted_fields` is written `ensure_extracted_properties`",
    ),
]


class TestPropertyRename:
    """A name that held a property is refused under its old spelling, and a
    rehash reads it as the new one."""

    @pytest.mark.parametrize(("recorded", "current", "refusal"), RENAMED_TO_PROPERTY)
    def test_a_retired_name_is_refused_with_its_current_one(
        self, recorded: dict[str, Any], current: dict[str, Any], refusal: str
    ) -> None:
        with pytest.raises(ValueError, match=refusal):
            ops_from_dicts([recorded])

    @pytest.mark.parametrize(("recorded", "current", "refusal"), RENAMED_TO_PROPERTY)
    def test_a_rehash_reads_a_retired_name_as_its_current_one(
        self, recorded: dict[str, Any], current: dict[str, Any], refusal: str
    ) -> None:
        lifted = ops_from_dicts([recorded], {LIFT_RENAMED: True})
        assert lifted == ops_from_dicts([current])
        assert ops_to_dicts(lifted) == ops_to_dicts(ops_from_dicts([current]))

    def test_both_spellings_at_once_are_refused_even_by_a_rehash(self) -> None:
        both = {
            "op": "add_vertex_indexes",
            "indexes": {"party": [{"fields": ["a"], "properties": ["a"]}]},
        }
        with pytest.raises(ValueError, match="both written"):
            ops_from_dicts([both], {LIFT_RENAMED: True})

    def test_a_merge_recipe_is_lifted_and_rehashed(self) -> None:
        recorded_recipe = {
            "left": "l" * 12,
            "right": "r" * 12,
            "base": "b" * 12,
            "resolutions": [
                {
                    "slot": ["vertex", "party", "field", "mail"],
                    "ops": [RENAMED_TO_PROPERTY[3][0]],
                },
                {"slot": ["vertex", "party", "field-names"], "ops": []},
                {"slot": ["edge", "party", "order", "field"], "ops": []},
            ],
        }
        commit = {
            "ops": [],
            "recipe": {"kind": "merge3", "hash": "h" * 12, "payload": recorded_recipe},
        }
        lifted = lift_recorded_commit(commit)["recipe"]
        recipe = MergeRecipe.model_validate(lifted["payload"])
        assert [r.slot for r in recipe.resolutions] == [
            ["vertex", "party", "property", "mail"],
            ["vertex", "party", "property-names"],
            ["edge", "party", "order", "property"],
        ]
        assert ops_to_dicts(recipe.resolutions[0].ops) == [RENAMED_TO_PROPERTY[3][1]]
        assert lifted["hash"] == recipe.content_hash()

    def test_a_current_payload_is_left_as_it_is(self) -> None:
        recipe = MergeRecipe(left="l" * 12, right="r" * 12)
        commit = {
            "ops": [],
            "recipe": {
                "kind": "merge3",
                "hash": recipe.content_hash(),
                "payload": recipe.to_dict(),
            },
        }
        assert lift_recorded_commit(commit) == commit

    def test_a_store_written_with_retired_names_loads_only_through_a_rehash(
        self, tmp_path: Any
    ) -> None:
        import yaml

        recorded = {
            "id": "c" * 12,
            "parents": [],
            "tree": "t" * 12,
            "ops": [RENAMED_TO_PROPERTY[0][0], RENAMED_TO_PROPERTY[4][0]],
        }
        (tmp_path / f"0000_{'c' * 12}_x.yaml").write_text(yaml.safe_dump(recorded))
        store = FileCommitStore(tmp_path)
        with pytest.raises(ValueError, match="graflo rehash"):
            store.load()
        history, translated = store.load_recorded()
        assert translated == 1
        (commit,) = history.commits
        assert ops_to_dicts(list(commit.ops)) == ops_to_dicts(
            ops_from_dicts([RENAMED_TO_PROPERTY[0][1], RENAMED_TO_PROPERTY[4][1]])
        )


class TestParseTimeValidation:
    """What a serialized change set is refused on read, not on replay."""

    @pytest.mark.parametrize(
        ("name", "field"),
        [
            ("rename_vertex_properties", "renames"),
            ("remove_vertex_properties", "removals"),
            ("add_vertex_properties", "additions"),
            ("rename_edge_properties", "renames"),
            ("remove_edge_properties", "removals"),
            ("add_edge_properties", "additions"),
            ("rename_vertices", "vertices"),
            ("rename_relations", "relations"),
            ("rename_resources", "renames"),
        ],
    )
    def test_an_empty_map_is_rejected(self, name: str, field: str) -> None:
        """An empty op used to reach merge3's catch-all and conflict with everything."""
        with pytest.raises(ValidationError):
            op_from_dict({"op": name, field: {}})

    @pytest.mark.parametrize("name", ["merge_vertices", "merge_edges"])
    def test_a_merge_rejects_into_among_its_sources(self, name: str) -> None:
        with pytest.raises(ValidationError, match="must not appear in `sources`"):
            op_from_dict({"op": name, "sources": ["a", "b"], "into": "a"})
        with pytest.raises(ValidationError, match="more than once"):
            op_from_dict({"op": name, "sources": ["a", "a"], "into": "b"})

    def test_add_inverse_edges_takes_a_non_empty_unique_relation_list(self) -> None:
        with pytest.raises(ValidationError):
            op_from_dict({"op": "add_inverse_edges", "relations": []})
        with pytest.raises(ValidationError, match="unique"):
            op_from_dict({"op": "add_inverse_edges", "relations": ["a", "a"]})

    def test_declare_edge_inverses_rejects_a_collapsing_or_self_map(self) -> None:
        with pytest.raises(ValidationError, match="at most one inverse"):
            op_from_dict(
                {"op": "declare_edge_inverses", "inverses": {"a": "x", "b": "x"}}
            )
        with pytest.raises(ValidationError, match="declare them as symmetric"):
            op_from_dict({"op": "declare_edge_inverses", "inverses": {"a": "a"}})
        with pytest.raises(ValidationError, match="at most one inverse"):
            op_from_dict(
                {
                    "op": "declare_edge_inverses",
                    "inverses": {"a": "b"},
                    "symmetric": ["a"],
                }
            )

    def test_set_native_inverses_takes_unique_relations(self) -> None:
        with pytest.raises(ValidationError, match="unique"):
            op_from_dict({"op": "set_native_inverses", "relations": ["a", "a"]})

    def test_index_lists_must_be_non_empty(self) -> None:
        with pytest.raises(ValidationError):
            op_from_dict({"op": "add_vertex_indexes", "indexes": {"party": []}})
        with pytest.raises(ValidationError):
            op_from_dict({"op": "remove_vertex_indexes", "indexes": {"party": [[]]}})

    def test_edge_index_entries_are_unique_and_carry_their_field(self) -> None:
        spec = {"source": "party", "target": "order"}
        with pytest.raises(ValidationError, match="unique"):
            op_from_dict(
                {
                    "op": "add_edge_indexes",
                    "edges": [
                        {**spec, "indexes": [{"properties": ["a"]}]},
                        {**spec, "indexes": [{"properties": ["b"]}]},
                    ],
                }
            )
        with pytest.raises(ValidationError, match="list no `indexes`"):
            op_from_dict(
                {"op": "add_edge_indexes", "edges": [{**spec, "properties": [["a"]]}]}
            )
        with pytest.raises(ValidationError, match="list no `properties`"):
            op_from_dict(
                {
                    "op": "remove_edge_indexes",
                    "edges": [{**spec, "indexes": [{"properties": ["a"]}]}],
                }
            )

    def test_edge_selections_are_unique(self) -> None:
        spec = {"source": "party", "target": "order"}
        with pytest.raises(ValidationError, match="unique"):
            op_from_dict(
                {"op": "set_edge_directed", "edges": [spec, spec], "directed": True}
            )
        with pytest.raises(ValidationError, match="unique"):
            op_from_dict({"op": "set_edge_semantics", "edges": [spec, spec]})


class TestUnionCoverage:
    def test_every_manifest_op_except_compose_is_a_revision_op(self) -> None:
        manifest_members = set(typing.get_args(typing.get_args(ManifestOp)[0]))
        revision_members = set(_union_members())

        assert manifest_members - revision_members == {MergeManifestsOp}, (
            "merge_manifests is binary and must stay out of the revision union; "
            "every other op must be in it"
        )

    def test_the_payload_table_covers_the_whole_union(self) -> None:
        """A new op must arrive with a round-trip payload, not silently uncovered."""
        declared = {cls.model_fields["op"].default for cls in _union_members()}

        assert declared == set(OP_PAYLOADS), (
            f"missing payloads: {sorted(declared - set(OP_PAYLOADS))}; "
            f"stale payloads: {sorted(set(OP_PAYLOADS) - declared)}"
        )

    def test_every_op_is_classified_for_ingestion_reach(self) -> None:
        """A new op must be classified, so schema-only callers cannot silently no-op.

        ``INGESTION_REWRITING_OPS`` lets a caller that holds only a schema refuse such ops.
        An op left out of it applies to a schema-only manifest with its ingestion half
        silently dropped, which is how a rename reaches the schema but not the
        resources that reference it.
        """
        declared = {cls.model_fields["op"].default for cls in _union_members()}
        declared.add("merge_manifests")

        stale = sorted(ops_module.INGESTION_REWRITING_OPS - declared)
        assert not stale, f"unknown ops classified as ingestion-rewriting: {stale}"

        # Ops that only ever touch schema/db_profile. Listed explicitly so adding an
        # op forces a decision rather than defaulting to "schema-only".
        # ``test_schema_only_ops_leave_the_ingestion_block_untouched`` checks the
        # claim behaviourally for every entry that unary apply accepts.
        # ``merge_manifests`` unions resources and bindings, but it is binary
        # and rejected by ``apply_evolution``, so it can never reach a
        # schema-only artifact through the guard this set feeds.
        schema_only = {
            "add_edge_indexes",
            "add_edge_properties",
            "add_edges",
            "add_secondary_identities",
            "add_vertex_indexes",
            "add_vertex_properties",
            "add_vertices",
            "change_property_types",
            "declare_edge_inverses",
            "merge_manifests",
            "remove_edge_indexes",
            "remove_secondary_identities",
            "remove_vertex_indexes",
            "replace_edge_identities",
            "retract_edge_inverses",
            "set_edge_directed",
            "set_edge_semantics",
            "set_native_inverses",
            "set_property_semantics",
            "set_property_descriptions",
            "set_vertex_semantics",
            "set_vertex_descriptions",
            "set_vertex_subclass_of",
            "set_edge_descriptions",
            "set_edge_subproperty_of",
            "set_bindings",
            "set_db_profile",
            "set_vertex_member_of",
        }
        unclassified = sorted(
            declared - ops_module.INGESTION_REWRITING_OPS - schema_only
        )
        assert not unclassified, (
            f"ops not classified for ingestion reach: {unclassified}; add each to "
            "INGESTION_REWRITING_OPS or to schema_only here"
        )

    def test_schema_only_ops_leave_the_ingestion_block_untouched(self) -> None:
        """The schema-only claim, checked by behaviour rather than by list."""
        from graflo.architecture.contract import GraphManifest
        from graflo.architecture.evolution import apply_evolution
        from graflo.architecture.evolution.hashing import ingestion_hash

        plain = GraphManifest.model_validate(SCHEMA_ONLY_FIXTURE)
        maintained = GraphManifest.model_validate(SCHEMA_ONLY_MAINTAINED)
        for name, payload in SCHEMA_ONLY_PAYLOADS.items():
            assert name not in ops_module.INGESTION_REWRITING_OPS
            manifest = maintained if name in MAINTAINED_ONLY else plain
            before = ingestion_hash(manifest.ingestion_model)
            out = apply_evolution(
                manifest,
                [op_from_dict({"op": name, **payload})],
                bump_version=False,
                finish_init=False,
            )
            assert ingestion_hash(out.ingestion_model) == before, (
                f"{name} rewrote the ingestion block but is classified schema-only"
            )

    def test_every_schema_only_op_has_a_behavioural_check(self) -> None:
        declared = {cls.model_fields["op"].default for cls in _union_members()}
        schema_only = declared - ops_module.INGESTION_REWRITING_OPS
        assert schema_only == set(SCHEMA_ONLY_PAYLOADS), (
            "SCHEMA_ONLY_PAYLOADS must cover exactly the ops outside "
            "INGESTION_REWRITING_OPS"
        )

    def test_the_vocabulary_size_is_pinned(self) -> None:
        """Adding an op means updating this on purpose, with the docs table."""
        exported = {
            name
            for name in dir(ops_module)
            if name.endswith("Op")
            and hasattr(getattr(ops_module, name), "model_fields")
        }
        assert len(exported) == 54
        assert len(_union_members()) == 53  # 54 minus the binary merge op

    def test_every_op_is_reversible_or_says_why_not(self) -> None:
        """The split quoted wherever the vocabulary is described; update both."""
        from graflo.architecture.evolution.inverse import INVERTERS, IRREVERSIBLE

        names = {
            model.model_fields["op"].default
            for model in typing.get_args(typing.get_args(ManifestOp)[0])
        }
        assert set(INVERTERS) | set(IRREVERSIBLE) == names
        assert not set(INVERTERS) & set(IRREVERSIBLE)
        assert (len(INVERTERS), len(IRREVERSIBLE)) == (46, 8)


class TestRoundTrip:
    @pytest.mark.parametrize("op_name", sorted(OP_PAYLOADS))
    def test_each_op_round_trips_through_yaml(self, op_name: str) -> None:
        original = op_from_dict({"op": op_name, **OP_PAYLOADS[op_name]})

        restored = ops_from_yaml(ops_to_yaml_str([original]))

        assert len(restored) == 1
        assert type(restored[0]) is type(original)
        assert restored[0] == original

    def test_a_heterogeneous_list_round_trips(self) -> None:
        ops = _all_ops()

        restored = ops_from_yaml(ops_to_yaml_str(ops))

        assert [type(o) for o in restored] == [type(o) for o in ops]
        assert ops_to_dicts(restored) == ops_to_dicts(ops)

    def test_serialized_payload_always_carries_its_discriminator(self) -> None:
        """Without `op` the payload cannot be loaded back at all."""
        for payload in ops_to_dicts(_all_ops()):
            assert "op" in payload

    def test_a_nested_discriminator_with_a_default_survives(self) -> None:
        """`IdentityTarget.mode` defaults, so dropping defaults loses the tag.

        Serialization verifies its own output and falls back to the full form
        rather than emitting a payload that cannot be read back.
        """
        original = op_from_dict(
            {
                "op": "replace_identity",
                "replacements": {
                    "party": {"to": {"mode": "natural", "identity": ["email"]}}
                },
            }
        )

        payload = ops_to_dicts([original])[0]

        assert payload["replacements"]["party"]["to"]["mode"] == "natural"
        assert ops_from_dicts([payload])[0] == original

    def test_a_funnel_identity_target_round_trips(self) -> None:
        original = op_from_dict(
            {
                "op": "replace_identity",
                "replacements": {
                    "party": {
                        "to": {
                            "mode": "funnel",
                            "funnel": {
                                "branches": [
                                    {"id": "email", "properties": ["email"]},
                                    {
                                        "id": "phone",
                                        "when_all_present": ["phone", "country"],
                                        "properties": ["phone", "country"],
                                    },
                                ]
                            },
                        }
                    }
                },
            }
        )

        restored = ops_from_yaml(ops_to_yaml_str([original]))[0]

        assert op_to_dict(restored) == op_to_dict(original)
        assert restored.replacements["party"].to.funnel.branch_ids == ["email", "phone"]

    def test_a_cleared_field_type_round_trips(self) -> None:
        """``type: null`` clears a declared type; the payload must keep it."""
        original = op_from_dict(
            {
                "op": "change_property_types",
                "vertices": {"city": {"name": {"type": None}}},
            }
        )

        restored = ops_from_yaml(ops_to_yaml_str([original]))[0]

        assert restored == original
        assert restored.vertices["city"]["name"].type is None

    def test_ops_from_yaml_accepts_a_mapping_with_an_ops_key(self) -> None:
        body = "ops:\n" + "".join(
            f"  {line}\n" for line in ops_to_yaml_str(_all_ops()[:2]).splitlines()
        )

        assert len(ops_from_yaml(body)) == 2


class TestValidation:
    def test_an_unknown_op_is_rejected(self) -> None:
        with pytest.raises(ValueError):
            ops_from_dicts([{"op": "teleport_vertices", "names": ["a"]}])

    def test_a_payload_without_a_discriminator_is_rejected(self) -> None:
        with pytest.raises(ValueError):
            ops_from_dicts([{"names": ["a"]}])

    def test_extra_keys_are_rejected(self) -> None:
        """`extra="forbid"` is what makes a stored change set trustworthy."""
        with pytest.raises(ValueError):
            ops_from_dicts([{"op": "remove_vertices", "names": ["a"], "oops": 1}])

    def test_op_preconditions_still_run_on_load(self) -> None:
        with pytest.raises(ValueError):
            ops_from_dicts([{"op": "change_property_types"}])  # requires a target

    def test_a_non_list_document_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="expected a list of operations"):
            ops_from_yaml("just a string\n")


class TestMergeExclusion:
    def test_merge_manifests_is_not_loadable_as_a_revision_op(self) -> None:
        with pytest.raises(ValueError):
            ops_from_dicts([{"op": "merge_manifests", "onto": "other"}])

    def test_is_revision_op_screens_the_binary_op(self) -> None:
        assert is_revision_op(_all_ops()[0]) is True
        assert is_revision_op(MergeManifestsOp()) is False


class TestRemovedAcknowledgementFlags:
    """``allow_*`` flags became ``accept`` entries.

    An op with a removed flag is refused, naming the entry to write, on a commit
    too; a rehash translates a recorded one (:func:`lift_recorded_commit`).
    """

    @pytest.mark.parametrize(
        ("payload", "replacement"),
        [
            (
                {"op": "merge_vertices", "allow_row_fusion": True},
                r"accept: \[observation-fusion\]",
            ),
            (
                {"op": "merge_vertices", "allow_self_relations": True},
                r"accept: \[self-relation\]",
            ),
            ({"op": "canonicalize", "allow_merges": True}, r"accept: \[map-merge\]"),
        ],
    )
    def test_an_authored_op_is_refused_naming_the_entry(
        self, payload: dict, replacement: str
    ) -> None:
        base = {"sources": ["shop"], "into": "company"}
        with pytest.raises(ValueError, match=replacement):
            ops_from_dicts(
                [{**(base if payload["op"] == "merge_vertices" else {}), **payload}]
            )

    def test_a_recorded_op_is_lifted_for_a_rehash(self) -> None:
        recorded = {
            "id": "c" * 12,
            "parents": ["p" * 12],
            "tree": "t" * 12,
            "tree_before": "b" * 12,
            "ops": [
                {
                    "op": "merge_vertices",
                    "sources": ["shop"],
                    "into": "company",
                    "allow_row_fusion": True,
                    "allow_self_relations": False,
                },
                {
                    "op": "canonicalize",
                    "vertices": {"shop": "company", "company": "company"},
                    "allow_merges": True,
                },
            ],
        }
        with pytest.raises(ValueError, match=r"accept: \[observation-fusion\]"):
            Commit.model_validate(recorded)
        commit = Commit.model_validate(lift_recorded_commit(recorded))
        merge, relabel = commit.ops
        assert isinstance(merge, MergeVerticesOp)
        assert isinstance(relabel, CanonicalizeOp)
        assert [entry.kind for entry in merge.accept] == ["observation-fusion"]
        assert [entry.kind for entry in relabel.accept] == ["map-merge"]
        payload = ops_to_dicts([merge])[0]
        assert payload["accept"] == [{"kind": "observation-fusion"}]

    @pytest.mark.parametrize("key", ["allow_row_fusion", "allow_observation_fusion"])
    def test_merge_manifests_points_a_removed_flag_at_the_equivalence(
        self, key: str
    ) -> None:
        with pytest.raises(ValueError, match=r"accept: \[observation-fusion\]"):
            MergeManifestsOp.model_validate({"op": "merge_manifests", key: True})


class TestProjectionDepth:
    """`depth`/`direction` on `project_manifest`."""

    def test_depth_and_direction_round_trip(self) -> None:
        """`direction` is an enum carrying a default, the shape most at risk from
        the compact (defaults-dropped) serialization."""
        original = op_from_dict(
            {
                "op": "project_manifest",
                "keep_vertices": ["party"],
                "depth": 2,
                "direction": "out",
            }
        )

        restored = ops_from_yaml(ops_to_yaml_str([original]))

        assert restored == [original]
        assert restored[0].depth == 2
        # `ConfigBaseModel` sets `use_enum_values`, so the field holds the *value*.
        # `EdgeDirection` is a `StrEnum`, so it still compares and tests membership
        # against the enum — which is what `SchemaGraph._traversable` relies on.
        assert restored[0].direction == EdgeDirection.OUT

    def test_defaults_stay_out_of_the_payload(self) -> None:
        """An op that does not use depth serializes exactly as it did before."""
        payload = ops_to_dicts(
            [
                op_from_dict(
                    {"op": "project_manifest", **OP_PAYLOADS["project_manifest"]}
                )
            ]
        )[0]

        assert payload == {"op": "project_manifest", "keep_vertices": ["party"]}
