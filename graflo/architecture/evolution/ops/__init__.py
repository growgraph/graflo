"""Typed manifest evolution operations.

Two field names recur across the models and mean two different things:
``into`` is *where existing names collapse* — the target of a merge, a
rename, or an equivalence (``MergeVerticesOp``, ``MergeEdgesOp``,
``VertexEquivalence``, ``RelationEquivalence``, ``PropertyEquivalence``);
``name`` is *what a new thing is called* — an attribute an identity branch
derives (``DerivedKey``). A model never uses one for
the other.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Annotated, Any

from pydantic import Field as PydanticField

from .branches import (
    DerivationSpec,
    DerivedKey,
    IdentityBranchDecl,
    RawBranch,
    branch_fields,
    branch_id,
    check_identity_branches,
    identity_branches_funnel,
)
from .canonical import CanonicalizeOp, CanonicalMap
from .edges import (
    AddEdgePropertiesOp,
    AddEdgesOp,
    EdgePropertyAdditions,
    EdgePropertyRemovals,
    EdgePropertyRenames,
    EdgeRetargetEntry,
    EdgeSelector,
    MergeEdgesOp,
    RemoveEdgePropertiesOp,
    RemoveEdgesOp,
    RenameEdgePropertiesOp,
    RenameRelationsOp,
    RetargetEdgesOp,
    SetEdgeDirectedOp,
)
from .equivalence import PropertyEquivalence, RelationEquivalence, VertexEquivalence
from .identities import (
    AddSecondaryIdentitiesOp,
    AssignedIdentityTarget,
    BlankIdentityTarget,
    EdgeIdentitiesEntry,
    FunnelIdentityTarget,
    HashIdentityTarget,
    IdentityReplacement,
    IdentityTarget,
    NaturalIdentityTarget,
    RemoveSecondaryIdentitiesOp,
    ReplaceEdgeIdentitiesOp,
    ReplaceIdentityOp,
)
from .indexes import (
    AddEdgeIndexesOp,
    AddVertexIndexesOp,
    EdgeIndexEntry,
    RemoveEdgeIndexesOp,
    RemoveVertexIndexesOp,
)
from .inverses import (
    AddInverseEdgesOp,
    DeclareEdgeInversesOp,
    RetractEdgeInversesOp,
    SetInverseEmissionOp,
    SetNativeInversesOp,
)
from .manifest import ProjectManifestOp, SanitizeOp, SetBindingsOp, SetDbProfileOp
from .merge import MergeManifestsOp, MergeRenames, SideRenames
from .property_types import (
    ChangePropertyTypesOp,
    EdgePropertyTypes,
    MergePropertyTypes,
    PropertyTypeSpec,
)
from .resources import (
    AddResourcesOp,
    AddResourceTransformsOp,
    EnsureExtractedFields,
    EnsureExtractedFieldsOp,
    RemoveResourcesOp,
    RenameResourcesOp,
    ReorderResourcesOp,
    ReplaceResourcesOp,
)
from .semantics import (
    EdgeDescriptionTarget,
    EdgePropertyDescriptionTarget,
    EdgePropertySemanticsTarget,
    EdgeSubpropertyTarget,
    PropertyDescriptionTarget,
    PropertySemanticsTarget,
    SetEdgeDescriptionsOp,
    SetEdgeSemanticsOp,
    SetEdgeSubpropertyOfOp,
    SetPropertyDescriptionsOp,
    SetPropertySemanticsOp,
    SetVertexDescriptionsOp,
    SetVertexSemanticsOp,
    SetVertexSubclassOfOp,
)
from .validation import (
    validate_merge_sources,
    validate_rename_map_is_injective,
    validate_rename_map_moves,
    validate_vocabulary_is_idempotent,
    validate_vocabulary_map,
    vocabulary_groups,
)
from .vertices import (
    AddVertexPropertiesOp,
    AddVerticesOp,
    MergeVerticesOp,
    RemoveVertexPropertiesOp,
    RemoveVerticesOp,
    RenameVertexPropertiesOp,
    RenameVerticesOp,
)

__all__ = [
    "AddEdgeIndexesOp",
    "AddEdgePropertiesOp",
    "AddEdgesOp",
    "AddInverseEdgesOp",
    "AddResourceTransformsOp",
    "AddResourcesOp",
    "AddSecondaryIdentitiesOp",
    "AddVertexIndexesOp",
    "AddVertexPropertiesOp",
    "AddVerticesOp",
    "AssignedIdentityTarget",
    "BlankIdentityTarget",
    "CanonicalMap",
    "CanonicalizeOp",
    "ChangePropertyTypesOp",
    "DeclareEdgeInversesOp",
    "DerivationSpec",
    "DerivedKey",
    "EdgeDescriptionTarget",
    "EdgeIdentitiesEntry",
    "EdgeIndexEntry",
    "EdgePropertyAdditions",
    "EdgePropertyDescriptionTarget",
    "EdgePropertyRemovals",
    "EdgePropertyRenames",
    "EdgePropertySemanticsTarget",
    "EdgePropertyTypes",
    "EdgeRetargetEntry",
    "EdgeSelector",
    "EdgeSubpropertyTarget",
    "EnsureExtractedFields",
    "EnsureExtractedFieldsOp",
    "FunnelIdentityTarget",
    "HashIdentityTarget",
    "IdentityBranchDecl",
    "IdentityReplacement",
    "IdentityTarget",
    "ManifestOp",
    "MergeEdgesOp",
    "MergeManifestsOp",
    "MergePropertyTypes",
    "MergeRenames",
    "MergeVerticesOp",
    "NaturalIdentityTarget",
    "ProjectManifestOp",
    "PropertyDescriptionTarget",
    "PropertyEquivalence",
    "PropertySemanticsTarget",
    "PropertyTypeSpec",
    "RawBranch",
    "RelationEquivalence",
    "RemoveEdgeIndexesOp",
    "RemoveEdgePropertiesOp",
    "RemoveEdgesOp",
    "RemoveResourcesOp",
    "RemoveSecondaryIdentitiesOp",
    "RemoveVertexIndexesOp",
    "RemoveVertexPropertiesOp",
    "RemoveVerticesOp",
    "RenameEdgePropertiesOp",
    "RenameRelationsOp",
    "RenameResourcesOp",
    "RenameVertexPropertiesOp",
    "RenameVerticesOp",
    "ReorderResourcesOp",
    "ReplaceEdgeIdentitiesOp",
    "ReplaceIdentityOp",
    "ReplaceResourcesOp",
    "RetargetEdgesOp",
    "RetractEdgeInversesOp",
    "SanitizeOp",
    "SetBindingsOp",
    "SetDbProfileOp",
    "SetEdgeDescriptionsOp",
    "SetEdgeDirectedOp",
    "SetEdgeSemanticsOp",
    "SetEdgeSubpropertyOfOp",
    "SetInverseEmissionOp",
    "SetNativeInversesOp",
    "SetPropertyDescriptionsOp",
    "SetPropertySemanticsOp",
    "SetVertexDescriptionsOp",
    "SetVertexSemanticsOp",
    "SetVertexSubclassOfOp",
    "SideRenames",
    "VertexEquivalence",
    "branch_fields",
    "branch_id",
    "check_identity_branches",
    "identity_branches_funnel",
    "ops_reaching_ingestion",
    "validate_merge_sources",
    "validate_rename_map_is_injective",
    "validate_rename_map_moves",
    "validate_vocabulary_is_idempotent",
    "validate_vocabulary_map",
    "vocabulary_groups",
]


ManifestOp = Annotated[
    RemoveVerticesOp
    | AddResourceTransformsOp
    | EnsureExtractedFieldsOp
    | AddResourcesOp
    | RemoveResourcesOp
    | ReorderResourcesOp
    | ReplaceResourcesOp
    | AddVerticesOp
    | AddEdgesOp
    | RetargetEdgesOp
    | AddSecondaryIdentitiesOp
    | RemoveSecondaryIdentitiesOp
    | ReplaceEdgeIdentitiesOp
    | ChangePropertyTypesOp
    | AddVertexIndexesOp
    | RemoveVertexIndexesOp
    | AddEdgeIndexesOp
    | RemoveEdgeIndexesOp
    | SetEdgeDirectedOp
    | SetBindingsOp
    | SetDbProfileOp
    | SetVertexSemanticsOp
    | SetVertexSubclassOfOp
    | SetVertexDescriptionsOp
    | SetEdgeDescriptionsOp
    | SetEdgeSubpropertyOfOp
    | SetEdgeSemanticsOp
    | SetPropertySemanticsOp
    | SetPropertyDescriptionsOp
    | MergeVerticesOp
    | CanonicalizeOp
    | RenameVertexPropertiesOp
    | RemoveVertexPropertiesOp
    | AddVertexPropertiesOp
    | RenameVerticesOp
    | RenameRelationsOp
    | RenameResourcesOp
    | RemoveEdgesOp
    | MergeEdgesOp
    | RenameEdgePropertiesOp
    | RemoveEdgePropertiesOp
    | AddEdgePropertiesOp
    | DeclareEdgeInversesOp
    | RetractEdgeInversesOp
    | AddInverseEdgesOp
    | SetNativeInversesOp
    | SetInverseEmissionOp
    | ProjectManifestOp
    | ReplaceIdentityOp
    | SanitizeOp
    | MergeManifestsOp,
    PydanticField(discriminator="op"),
]


def __getattr__(name: str) -> Any:
    """``INGESTION_REWRITING_OPS``: the op kinds whose effect extends past
    ``schema`` into ``ingestion_model``, from their laws.

    Applying one to a manifest that carries no ingestion block silently drops
    that half of the work, which matters when schema and resources are stored
    as separate registry artifacts: the schema gains renamed vertices while the
    resources keep pointing at the old names. Each op's laws classify it.
    Resolved on first use, so importing an op loads none of the laws.
    """
    if name == "INGESTION_REWRITING_OPS":
        from ..laws import op_laws

        return frozenset(
            laws.kind for laws in op_laws().values() if laws.rewrites_ingestion
        )
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def ops_reaching_ingestion(ops: Sequence[Any]) -> list[str]:
    """Names of *ops* whose effect extends into ``ingestion_model``, in order."""
    rewriting = __getattr__("INGESTION_REWRITING_OPS")
    return [
        name
        for name in (getattr(op, "op", None) for op in ops)
        if isinstance(name, str) and name in rewriting
    ]
