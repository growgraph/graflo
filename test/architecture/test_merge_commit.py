"""Recording a merge as a two-parent commit.

A merged manifest used to be a lineage dead-end: it dropped the left's
provenance (correctly -- it is a new artifact with a new content address) and
nothing downstream picked it up, so nothing recorded which two manifests
produced it or under which equivalences.

The commit is materialized exactly as a merge commit is -- the verified diff
from its **first** parent -- so replay and hash verification need no special
case. What makes it a merge is the recipe riding alongside it.
"""

from __future__ import annotations

import re

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.contract.provenance import stamp_provenance
from graflo.architecture.evolution import MergeManifestsOp, merge_manifests
from graflo.architecture.evolution.commit import CommitError, build_root_commit
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.architecture.evolution.history import History, checkout
from graflo.architecture.evolution.merge3 import build_merge_recipe
from graflo.architecture.evolution.merge_commit import (
    build_merge_commit,
    find_commit_by_tree,
    left_relabel_ops,
    lift_recorded_merge_op,
)


def _manifest(vertex: str, *, bindings: bool = False) -> GraphManifest:
    payload: dict = {
        "schema": {
            "metadata": {"name": vertex.lower(), "version": "1.0.0"},
            "graph": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": vertex,
                            "properties": [{"name": "id"}],
                            "identity": ["id"],
                        }
                    ]
                },
                "edge_config": {"edges": []},
            },
        }
    }
    if bindings:
        payload["ingestion_model"] = {
            "resources": [{"name": "src", "pipeline": [{"vertex": vertex}]}]
        }
        payload["bindings"] = {
            "connectors": [{"regex": r"^src\.csv$", "resource_name": "src"}]
        }
    manifest = GraphManifest.from_config(payload)
    manifest.finish_init()
    return manifest


def _compose(left: GraphManifest, right: GraphManifest) -> GraphManifest:
    return merge_manifests(
        left, right, MergeManifestsOp(), bump_version=False, finish_init=False
    )


class TestTheCommit:
    def test_a_compose_commit_names_both_parents(self) -> None:
        left, right = _manifest("Machine"), _manifest("Reading")
        merged = _compose(left, right)
        recipe = build_merge_recipe(left, right, MergeManifestsOp())

        entry = build_merge_commit(
            left, merged, parents=["a" * 12, "b" * 12], recipe=recipe, label="join"
        )

        assert entry.kind == "merge"
        assert entry.parents == ["a" * 12, "b" * 12]
        assert entry.is_multi_parent
        assert entry.tree == manifest_hash(merged)

    def test_the_recipe_rides_along_flavoured_as_a_compose(self) -> None:
        """A re-merge reads this; merge3's own recipe would not describe it."""
        left, right = _manifest("Machine"), _manifest("Reading")
        op = MergeManifestsOp(name_conflict="prefix_right")
        recipe = build_merge_recipe(left, right, op)

        entry = build_merge_commit(
            left, _compose(left, right), parents=["a" * 12, "b" * 12], recipe=recipe
        )

        assert entry.recipe is not None
        assert entry.recipe.kind == "merge"
        assert entry.recipe.payload["name_conflict"] == "prefix_right"
        # No merge base -- the absence is the signal, and it is what
        # distinguishes merge from a three-way merge. A recorded base would
        # send a re-merge looking for a common ancestor there is none of.
        assert "base" not in entry.recipe.payload

    def test_a_compose_carrying_bindings_is_recordable(self) -> None:
        """The case that could not be recorded before ``set_bindings`` existed.

        Merge unions the bindings registries, so the diff from the left side
        has to be able to say the block changed -- otherwise the flagship
        overlay merge is exactly the one with no lineage.
        """
        left, right = _manifest("Machine"), _manifest("Reading", bindings=True)
        merged = _compose(left, right)

        entry = build_merge_commit(
            left,
            merged,
            parents=["a" * 12, "b" * 12],
            recipe=build_merge_recipe(left, right, MergeManifestsOp()),
        )

        assert "set_bindings" in {op.op for op in entry.ops}

    def test_recomposing_the_same_inputs_yields_the_same_commit(self) -> None:
        """Content-derived, so a re-run is the same commit and not a duplicate."""
        left, right = _manifest("Machine"), _manifest("Reading")
        recipe = build_merge_recipe(left, right, MergeManifestsOp())
        parents = ["a" * 12, "b" * 12]

        first = build_merge_commit(
            left, _compose(left, right), parents=parents, recipe=recipe
        )
        second = build_merge_commit(
            left, _compose(left, right), parents=parents, recipe=recipe
        )

        assert first.id == second.id

    def test_one_parent_is_refused(self) -> None:
        left, right = _manifest("Machine"), _manifest("Reading")
        with pytest.raises(CommitError, match="at least two parents"):
            build_merge_commit(
                left,
                _compose(left, right),
                parents=["a" * 12],
                recipe=build_merge_recipe(left, right, MergeManifestsOp()),
            )

    def test_a_recipe_in_a_retired_vocabulary_is_a_commit_error(self) -> None:
        """A recorded declaration the op model no longer loads names the cause."""
        left, right = _manifest("Machine"), _manifest("Reading")
        recipe = build_merge_recipe(left, right, MergeManifestsOp())
        stale = recipe.model_copy(
            update={
                "equivalences": {
                    **recipe.equivalences,
                    "identity_alignments": [{"vertex": "Machine"}],
                }
            }
        )

        with pytest.raises(CommitError, match="no longer loads"):
            build_merge_commit(
                left,
                _compose(left, right),
                parents=["a" * 12, "b" * 12],
                recipe=stale,
                right=right,
            )


class TestReplay:
    def test_the_compose_commit_replays_from_its_first_parent(self) -> None:
        """First-parent replay, with no special case for the second lineage."""
        left, right = _manifest("Machine"), _manifest("Reading", bindings=True)
        merged = _compose(left, right)

        left_root = build_root_commit(left, scope="left")
        right_root = build_root_commit(right, scope="right")
        entry = build_merge_commit(
            left,
            merged,
            parents=[left_root.id, right_root.id],
            recipe=build_merge_recipe(left, right, MergeManifestsOp()),
        )
        history = History(commits=[left_root, right_root, entry])

        assert manifest_hash(checkout(left, history, entry.id)) == manifest_hash(merged)

    def test_a_rekeying_merge_replays_from_its_first_parent(self) -> None:
        """The origin-named keys are part of the left relabel the commit records."""
        left, right = _keyed("Machine", "plant"), _keyed("Device", "sensors")
        op = MergeManifestsOp.model_validate(
            {
                "vertex_equivalences": [
                    {
                        "left": "Machine",
                        "right": "Device",
                        "into": "Machine",
                        "identity": ["serial"],
                    }
                ]
            }
        )
        merged = merge_manifests(left, right, op, bump_version=False)
        assert "plant__machine_id" in (
            merged.graph_schema.core_schema.vertex_config["Machine"].property_names
            if merged.graph_schema is not None
            else []
        )

        left_root = build_root_commit(left, scope="left")
        right_root = build_root_commit(right, scope="right")
        entry = build_merge_commit(
            left,
            merged,
            parents=[left_root.id, right_root.id],
            recipe=build_merge_recipe(left, right, op),
            right=right,
        )
        history = History(commits=[left_root, right_root, entry])

        assert manifest_hash(checkout(left, history, entry.id)) == manifest_hash(merged)


def _keyed(vertex: str, schema_name: str) -> GraphManifest:
    """*vertex* keyed on its own ``<vertex>_id``, carrying a shared ``serial``."""
    key = f"{vertex.lower()}_id"
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": schema_name, "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": vertex,
                                "properties": [key, "serial"],
                                "identity": [key],
                            }
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": f"r_{vertex.lower()}", "pipeline": [{"vertex": vertex}]}
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _rekey_op() -> MergeManifestsOp:
    """``Machine ~ Device`` re-keyed on ``serial``: both own keys are demoted."""
    return MergeManifestsOp.model_validate(
        {
            "vertex_equivalences": [
                {
                    "left": "Machine",
                    "right": "Device",
                    "into": "Machine",
                    "identity": ["serial"],
                }
            ]
        }
    )


def _renamed(manifest: GraphManifest, schema_name: str) -> GraphManifest:
    payload = manifest.to_dict(skip_defaults=True)
    payload["schema"]["metadata"]["name"] = schema_name
    out = GraphManifest.from_config(payload)
    out.finish_init()
    return out


def _replay(
    recipe_op: dict, left: GraphManifest, right: GraphManifest
) -> GraphManifest:
    op = MergeManifestsOp.model_validate(lift_recorded_merge_op(recipe_op))
    return merge_manifests(left, right, op, bump_version=False)


class TestRecordedOrigins:
    def test_a_union_naming_keys_by_origin_records_the_resolved_origins(
        self,
    ) -> None:
        left, right = _keyed("Machine", "plant"), _keyed("Device", "sensors")

        recipe = build_merge_recipe(left, right, _rekey_op())

        assert recipe.equivalences["origins"] == {"left": "plant", "right": "sensors"}

    def test_the_recorded_union_replays_alike_after_a_parent_is_renamed(
        self,
    ) -> None:
        """The schema name no longer decides what the recorded union names keys by."""
        left, right = _keyed("Machine", "plant"), _keyed("Device", "sensors")
        merged = merge_manifests(left, right, _rekey_op(), bump_version=False)
        recipe = build_merge_recipe(left, right, _rekey_op())

        replayed = _replay(recipe.equivalences, _renamed(left, "factory"), right)

        assert merged.graph_schema is not None and replayed.graph_schema is not None
        assert (
            replayed.graph_schema.core_schema.to_dict()
            == merged.graph_schema.core_schema.to_dict()
        )
        assert replayed.require_ingestion_model().to_dict() == (
            merged.require_ingestion_model().to_dict()
        )
        assert left_relabel_ops(
            _renamed(left, "factory"), right, recipe
        ) == left_relabel_ops(left, right, recipe)

    def test_a_union_naming_nothing_by_origin_records_its_op_unchanged(
        self,
    ) -> None:
        left, right = _manifest("Machine"), _manifest("Reading")
        op = MergeManifestsOp(name_conflict="prefix_right")

        recipe = build_merge_recipe(left, right, op)

        assert "origins" not in recipe.equivalences
        assert recipe.equivalences == op.to_dict()


class TestFindingAParentByContent:
    def test_a_manifest_resolves_to_the_commit_that_produced_it(self) -> None:
        left = _manifest("Machine")
        root = build_root_commit(left, scope="left")
        history = History(commits=[root])

        assert find_commit_by_tree(history, left) is root

    def test_a_manifest_no_commit_reached_resolves_to_nothing(self) -> None:
        history = History(commits=[build_root_commit(_manifest("Machine"), scope="l")])

        assert find_commit_by_tree(history, _manifest("Other")) is None


class TestStampingDoesNotMoveTheContentAddress:
    def test_recording_lineage_leaves_the_tree_where_it_was(self) -> None:
        """The invariant the whole design rests on.

        If writing provenance moved the hash, the commit would record a tree the
        artifact no longer has, and two routes to one world model could never be
        recognised as the same.
        """
        left, right = _manifest("Machine"), _manifest("Reading")
        merged = _compose(left, right)
        before = manifest_hash(merged)

        stamp_provenance(
            merged,
            content_hash=before,
            canon="graflo/canon@2",
            commit="c" * 12,
            parents=["a" * 12, "b" * 12],
            recipe="d" * 64,
        )

        assert manifest_hash(merged) == before
        assert merged.metadata is not None
        assert merged.metadata.provenance is not None
        assert merged.metadata.provenance.parents == ["a" * 12, "b" * 12]
        assert merged.metadata.provenance.is_multi_parent


class TestARecordedDeclarationStillLoads:
    """History cannot be edited, so a recorded op in removed keys is translated."""

    def test_removed_keys_are_lifted(self) -> None:
        from graflo.architecture.evolution import MergeManifestsOp
        from graflo.architecture.evolution.merge_commit import lift_recorded_merge_op

        recorded = {
            "op": "merge_manifests",
            "vertices": [{"left": "A", "right": "B", "into": "C"}],
            "allow_merges": True,
            "allow_self_relations": True,
            "resource_renames": {"r": "r_right"},
            "name_conflict": "fuse_right",
        }

        op = MergeManifestsOp.model_validate(lift_recorded_merge_op(recorded))

        (equivalence,) = op.vertex_equivalences
        assert [entry.kind for entry in equivalence.accept] == ["self-relation"]
        assert op.renames.right.resources == {"r": "r_right"}
        assert op.name_conflict == "union_right"

    def test_an_inline_derivation_moves_to_derive_in_its_place(self) -> None:
        from graflo.architecture.evolution import MergeManifestsOp
        from graflo.architecture.evolution.merge_commit import lift_recorded_merge_op

        parts = {"r_a": {"input": ["serial"]}}
        recorded = {
            "op": "merge_manifests",
            "vertex_equivalences": [
                {
                    "left": "A",
                    "right": "B",
                    "into": "C",
                    "identity": [["k1", "k2"], {"name": "match_key", "sources": parts}],
                    "derive": {"k1": parts, "k2": parts},
                }
            ],
        }

        op = MergeManifestsOp.model_validate(lift_recorded_merge_op(recorded))

        (equivalence,) = op.vertex_equivalences
        assert equivalence.identity == [["k1", "k2"], "match_key"]
        assert [d.name for d in equivalence.derivations()] == ["k1", "k2", "match_key"]

    def test_every_acknowledgement_becomes_an_accept_entry(self) -> None:
        from graflo.architecture.evolution import MergeManifestsOp
        from graflo.architecture.evolution.merge_commit import lift_recorded_merge_op

        recorded = {
            "op": "merge_manifests",
            "vertex_equivalences": [
                {
                    "left": ["A", "A2"],
                    "right": "B",
                    "into": "C",
                    "allow": ["observation_fusion"],
                }
            ],
            "allow_observation_fusion": True,
            "allow_dangling_entries": True,
            "override_relation_semantics": ["owns"],
            "canonical_maps": {
                "left": {
                    "vertices": {"A": "C", "A2": "C"},
                    "allow_merges": True,
                    "allow_dangling_entries": True,
                    "allow_self_relations": True,
                }
            },
        }

        op = MergeManifestsOp.model_validate(lift_recorded_merge_op(recorded))

        (equivalence,) = op.vertex_equivalences
        assert [entry.kind for entry in equivalence.accept] == ["observation-fusion"]
        assert [(e.kind, e.subjects) for e in op.accept] == [
            ("dangling-entry", []),
            ("semantics-conflict", ["owns"]),
        ]
        assert [e.kind for e in op.canonical_maps["left"].accept] == [
            "map-merge",
            "dangling-entry",
            "self-relation",
        ]

    def test_an_authored_declaration_with_a_removed_key_is_refused(self) -> None:
        from graflo.architecture.evolution import MergeManifestsOp

        for key, value, replacement in (
            ("allow_dangling_entries", True, "accept: [dangling-entry]"),
            ("override_relation_semantics", ["owns"], "semantics-conflict"),
        ):
            with pytest.raises(ValueError, match=re.escape(replacement)):
                MergeManifestsOp.model_validate({key: value})

    def test_a_declaration_recorded_before_origins_loads_without_them(self) -> None:
        from graflo.architecture.evolution.merge_commit import lift_recorded_merge_op

        recorded = {
            "op": "merge_manifests",
            "vertex_equivalences": [
                {"left": "A", "right": "B", "into": "C", "identity": ["k"]}
            ],
        }

        op = MergeManifestsOp.model_validate(lift_recorded_merge_op(recorded))

        assert op.origins is None
        assert "origins" not in op.to_dict(skip_defaults=True)


class TestMapsBesideTheOp:
    def test_maps_given_beside_the_op_are_recorded_with_it(self) -> None:
        from graflo.architecture.evolution.equivalence import Side
        from graflo.architecture.evolution.ops import CanonicalMap

        left, right = _manifest("Machine"), _manifest("Reading")
        maps: list[tuple[Side, CanonicalMap]] = [
            ("left", CanonicalMap(vertices={"Machine": "Asset"}))
        ]
        merged = merge_manifests(
            left, right, MergeManifestsOp(), bump_version=False, canonical_maps=maps
        )

        recipe = build_merge_recipe(
            left, right, MergeManifestsOp(), canonical_maps=maps
        )

        replayed = _replay(recipe.equivalences, left, right)
        assert replayed.graph_schema is not None and merged.graph_schema is not None
        assert (
            replayed.graph_schema.core_schema.to_dict()
            == merged.graph_schema.core_schema.to_dict()
        )
        assert left_relabel_ops(left, right, recipe) != []
