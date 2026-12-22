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

from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Annotated, Any

from pydantic import AfterValidator, BeforeValidator, ValidationInfo
from pydantic import Field as PydanticField

from graflo.architecture.base import lifts_renamed
from graflo.architecture.i_json import require_i_json

from .aggregates import (
    EdgeMarks,
    SetContainerWritersOp,
    SetMaintainedOp,
    SetResourceAggregatesOp,
    SetTypeMarksOp,
    TypeMarks,
    VertexMarks,
)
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
    EdgeRef,
    EdgeRetargetEntry,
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
    EnsureExtractedPropertiesOp,
    ExtractedProperties,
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
    "RENAMED_OP_KINDS",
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
    "EdgeMarks",
    "EdgePropertyAdditions",
    "EdgePropertyDescriptionTarget",
    "EdgePropertyRemovals",
    "EdgePropertyRenames",
    "EdgePropertySemanticsTarget",
    "EdgePropertyTypes",
    "EdgeRef",
    "EdgeRetargetEntry",
    "EdgeSubpropertyTarget",
    "EnsureExtractedPropertiesOp",
    "ExtractedProperties",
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
    "SetContainerWritersOp",
    "SetDbProfileOp",
    "SetEdgeDescriptionsOp",
    "SetEdgeDirectedOp",
    "SetEdgeSemanticsOp",
    "SetEdgeSubpropertyOfOp",
    "SetInverseEmissionOp",
    "SetMaintainedOp",
    "SetNativeInversesOp",
    "SetPropertyDescriptionsOp",
    "SetPropertySemanticsOp",
    "SetResourceAggregatesOp",
    "SetTypeMarksOp",
    "SetVertexDescriptionsOp",
    "SetVertexSemanticsOp",
    "SetVertexSubclassOfOp",
    "SideRenames",
    "TypeMarks",
    "VertexEquivalence",
    "VertexMarks",
    "branch_fields",
    "branch_id",
    "check_identity_branches",
    "identity_branches_funnel",
    "ops_reaching_ingestion",
    "read_op_kind",
    "validate_merge_sources",
    "validate_rename_map_is_injective",
    "validate_rename_map_moves",
    "validate_vocabulary_is_idempotent",
    "validate_vocabulary_map",
    "vocabulary_groups",
]


#: Op kinds a document no longer uses, ``old -> current``.
RENAMED_OP_KINDS: Mapping[str, str] = MappingProxyType(
    {"ensure_extracted_fields": "ensure_extracted_properties"}
)


def read_op_kind(data: Any, info: ValidationInfo) -> Any:
    """Refuse a retired op kind with its current name; a rehash reads it as that."""
    if isinstance(data, Mapping):
        kind = data.get("op")
        current = RENAMED_OP_KINDS.get(kind) if isinstance(kind, str) else None
        if current is not None:
            if not lifts_renamed(info):
                raise ValueError(f"op `{kind}` is written `{current}`")
            return {**data, "op": current}
    return data


def refuse_beyond_i_json(op: Any) -> Any:
    """*op*, refused when it holds a value outside I-JSON (spec §3.1)."""
    require_i_json(op)
    return op


ManifestOp = Annotated[
    RemoveVerticesOp
    | AddResourceTransformsOp
    | EnsureExtractedPropertiesOp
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
    | MergeManifestsOp
    | SetMaintainedOp
    | SetTypeMarksOp
    | SetResourceAggregatesOp
    | SetContainerWritersOp,
    PydanticField(discriminator="op"),
    BeforeValidator(read_op_kind),
    AfterValidator(refuse_beyond_i_json),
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
