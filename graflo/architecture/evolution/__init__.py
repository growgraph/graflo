"""Manifest evolution: typed operations on a :class:`~graflo.architecture.contract.manifest.GraphManifest`.

Apply ops with :func:`apply_evolution`; compare a manifest's contract identity
before and after with :func:`manifest_hash`. The op models are imported eagerly;
every other name is loaded on first use from the module that defines it.
"""

from __future__ import annotations

import importlib
from typing import Any

# The op vocabulary: exactly ``ops.__all__``.
from .ops import *
from .ops import __all__ as _OPS_EXPORTS

#: Each submodule, and the public names it defines. A name is written here once.
_LAZY_MODULES: dict[str, tuple[str, ...]] = {
    "apply": (
        "apply_evolution",
        "inverse_advisory_delta",
    ),
    "merge": (
        "AttachedProducer",
        "DemotedKey",
        "KeyOwner",
        "MergeIdentityError",
        "MergeNameConflictError",
        "MergeReport",
        "OrderCycle",
        "PinnedReference",
        "SharedKeySpace",
        "merge_manifests",
        "merge_manifests_with_report",
    ),
    "merge_commit": (
        "build_merge_commit",
        "find_commit_by_tree",
    ),
    "lift_commit": (
        "build_lift_commit",
        "lift_recipe_of",
    ),
    "naming_graph": (
        "MergeNamingError",
        "MergeNamingIncompleteError",
        "NamingFinding",
        "NamingGraph",
        "NamingResult",
        "build_naming",
        "naming_table",
        "suggest_merge_op",
    ),
    "alignment": (
        "AlignmentConflictError",
        "IdentityPlan",
        "identity_to_ops",
        "validate_identity",
    ),
    "canonical": (
        "ClusterResolution",
        "Completion",
        "DanglingEntry",
        "DeclaredMaps",
        "MergeCanonicalConflictError",
        "MergeIncompleteError",
        "SideMaps",
        "canonical_map_to_ops",
        "canonical_near_collisions",
        "canonicalize_ops",
        "compose_canonical_maps",
        "dangling_entries",
        "fold_declared_maps",
        "resolve_clusters",
        "trim_canonical_map",
        "validate_and_complete_canonical_map",
    ),
    "equivalence": (
        "Cluster",
        "ClusterIndex",
        "RelationCluster",
        "subject",
    ),
    "codec": (
        "RevisionOp",
        "op_from_dict",
        "op_to_dict",
        "ops_from_dicts",
        "ops_from_yaml",
        "ops_to_dicts",
        "ops_to_yaml_str",
    ),
    "hashing": (
        "full_hash",
        "graph_hash",
        "ingestion_hash",
        "manifest_hash",
        "schema_hash",
        "stable_hash",
    ),
    "canonicalize": (
        "CANON_VERSION",
        "LIST_ORDER",
        "ListOrder",
        "UnclassifiedListField",
        "canonical_payload",
    ),
    "autogenerate": (
        "RenameHints",
        "diff_manifests",
        "diff_manifests_verified",
    ),
    "inverse": (
        "IRREVERSIBLE",
        "inverse_per_op",
        "invert_op",
        "invert_ops",
        "irreversible_reason",
        "is_reversible",
    ),
    "inverse_plan": (
        "InversePlan",
        "plan_declare_symmetric",
        "plan_realize_inverses",
        "plan_repair_inverses",
        "plan_switch_realization",
        "plan_withdraw_realization",
    ),
    "vocabulary": (
        "VocabularyPlan",
        "plan_relation_vocabulary",
    ),
    "commit": (
        "COMMIT_KINDS",
        "Commit",
        "CommitError",
        "RECIPE_KINDS",
        "RecipeRef",
        "build_commit",
        "build_multi_parent_commit",
        "build_revert_commit",
        "build_root_commit",
        "compute_commit_id",
    ),
    "recorded": ("lift_recorded_commit",),
    "history": (
        "FileCommitStore",
        "History",
        "checkout",
        "checkout_parent",
        "rehash_ids",
        "rehash_trees",
        "verify_history",
    ),
    "merge3": (
        "CommitMerge",
        "ConflictResolution",
        "MergeConflict",
        "MergeError",
        "MergeRecipe",
        "MergeResult",
        "build_merge_recipe",
        "build_recipe",
        "find_merge_base",
        "first_parent_hints",
        "keep_both",
        "merge_commits",
        "merge_three_way",
        "re_merge",
        "take_left",
        "take_right",
    ),
    "footprint": (
        "Slot",
        "describe_slot",
        "op_reads",
        "op_slots",
        "ops_independent",
    ),
    "compare": (
        "CompareFocus",
        "PropertyRow",
        "PropertySide",
        "RelationRow",
        "RelationSide",
        "SchemaComparison",
        "VertexRow",
        "VertexSide",
        "compare_schemas",
    ),
    "laws": ("FootprintError",),
    "preview": ("preview_merge",),
    "aspects": ("plan_lift",),
    # Derived from the op laws, so resolved on first use, not with the models.
    "ops": ("INGESTION_REWRITING_OPS",),
}

_LAZY: dict[str, str] = {}
for _module, _names in _LAZY_MODULES.items():
    for _name in _names:
        if _name in _LAZY:
            raise ImportError(
                f"{_name!r} is exported from both .{_LAZY[_name]} and .{_module}"
            )
        _LAZY[_name] = _module

# Built from the two tables above, so ruff cannot read it; every name is a string.
__all__ = [*_OPS_EXPORTS, *_LAZY]  # noqa: PLE0604


def __getattr__(name: str) -> Any:
    module = _LAZY.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(importlib.import_module(f".{module}", __name__), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(__all__)
