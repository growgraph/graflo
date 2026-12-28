"""What reading a document does to it, by rule of the GSTL specification's Appendix F.

Reading a manifest or an operation brings it to normal form (spec §5.4). Every
validator, ``normalize()`` and init hook of a contract model, and every input
name a field reads besides its written one, either refuses bad input, builds
state that is never serialized, or rewrites the document. A rewrite changes the
canonical form and so every content hash, so each is registered here under the
Appendix F rule it implements. A rewrite the specification does not state yet
carries a ``U`` rule, described in :data:`UNDESCRIBED`. Tests enumerate the
sites and aliases and refuse one these tables do not register.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import AliasChoices

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.evolution.canonicalize import dump_key

#: The site only checks its input: it raises or returns it unchanged.
REFUSES = "refuses"
#: The site builds state that is never serialized.
INTERNAL = "internal"
#: The site only runs other registered sites.
DELEGATES = "delegates"

Site = tuple[str, str]
"""``(owner class qualname, member name)``."""

Alias = tuple[str, str, str]
"""``(model qualname, written member name, the other name it reads)``."""

#: The members of a model that can rewrite a document on load, besides validators.
HOOKS: tuple[str, ...] = ("normalize", "model_post_init", "finish_init", "__init__")

#: Appendix F's rules (``S``: sugar, ``D``: derivation).
RULES: frozenset[str] = frozenset(
    {*(f"S{n}" for n in range(1, 15)), *(f"D{n}" for n in range(1, 18))}
)

Kind = Literal["sugar", "derivation"]

#: Rewrites the specification does not state yet: ``rule -> (kind, rewrite)``.
UNDESCRIBED: dict[str, tuple[Kind, str]] = {}

#: Every other name a field reads: the rule that rewrites it to the written one,
#: or REFUSES when reading it is refused with the written name.
ALIASES: dict[Alias, str] = {
    ("DescendActorConfig", "pipeline", "apply"): "S5",
    ("EdgeActorConfig", "source", "from"): "S5",
    ("EdgeActorConfig", "target", "to"): "S5",
    ("EdgeLinkConfig", "source", "from"): "S5",
    ("EdgeLinkConfig", "target", "to"): "S5",
    ("GraphManifest", "schema", "graph_schema"): "S1",
    ("TransformGuardConfig", "in", "values"): REFUSES,
    ("VertexActorConfig", "from", "from_doc"): REFUSES,
    ("VertexRouterActorConfig", "from", "from_doc"): REFUSES,
    ("RenameRelationsOp", "renames", "relations"): "S9",
    ("RenameVerticesOp", "renames", "vertices"): "S8",
    ("Schema", "core_schema", "graph"): "S2",
}

#: Every site, by what it does to the document: rule ids, or one of
#: REFUSES / INTERNAL / DELEGATES.
SITES: dict[Site, tuple[str, ...] | str] = {
    ("APIConnector", "_check_body"): REFUSES,
    ("AcceptEntry", "_acceptable_remedy"): REFUSES,
    ("AcceptEntry", "_forced_kinds_name_their_subjects"): REFUSES,
    ("AcceptEntry", "_short_form"): ("S10",),
    ("AddEdgeIndexesOp", "_validate_entries"): REFUSES,
    ("AddEdgePropertiesOp", "_names_as_properties"): ("S3",),
    ("AddEdgePropertiesOp", "_validate_targets"): REFUSES,
    ("AddEdgesOp", "_validate_unique_ids"): REFUSES,
    ("AddInverseEdgesOp", "_validate_unique"): REFUSES,
    ("AddResourceTransformsOp", "_steps_as_transforms"): ("S4",),
    ("AddResourceTransformsOp", "_validate_steps"): REFUSES,
    ("AddResourcesOp", "_validate_unique_names"): REFUSES,
    ("AddVertexPropertiesOp", "_names_as_properties"): ("S3",),
    ("AddVerticesOp", "_validate_unique_names"): REFUSES,
    ("BindingsConfig", "_coerce_connector_connection_entries"): REFUSES,
    ("BindingsConfig", "_coerce_connector_templates"): REFUSES,
    ("BindingsConfig", "_coerce_resource_connector_entries"): REFUSES,
    ("BindingsConfig", "_expand_connector_templates"): ("S12",),
    ("BindingsConfig", "_populate_resource_connector"): INTERNAL,
    ("BindingsRegistry", "model_post_init"): INTERNAL,
    ("CanonicalMap", "_refuse_removed_flags"): REFUSES,
    ("CanonicalMap", "_validate_maps"): ("D2",),
    ("CanonicalizeOp", "_refuse_removed_flags"): REFUSES,
    ("CanonicalizeOp", "_validate_map"): REFUSES,
    ("ChangePropertyTypesOp", "_require_a_target"): REFUSES,
    ("ColumnTimeFilter", "_check_shape"): REFUSES,
    ("ContainerWriter", "_no_record_fields"): REFUSES,
    ("CoreSchema", "_init_graph"): DELEGATES,
    ("CoreSchema", "finish_init"): DELEGATES,
    ("CoreSchema", "normalize"): DELEGATES,
    ("DatabaseProfile", "_normalize_edge_specs"): ("D7",),
    ("DatabaseProfile", "_normalize_native_inverses"): ("D6",),
    ("DatabaseProfile", "normalize"): ("D8",),
    ("DeclareEdgeInversesOp", "_validate_table"): ("D2",),
    ("DerivationSpec", "_read_function"): REFUSES,
    ("DerivationSpec", "_resolves"): REFUSES,
    ("DescendActorConfig", "set_type_and_normalize"): (
        "S4",
        "S5",
        "S6",
    ),
    ("DescendActorConfig", "validate_explicit_vertex_requirements"): REFUSES,
    ("Edge", "check_single_valued"): REFUSES,
    ("Edge", "finish_init"): DELEGATES,
    ("Edge", "fold_duplicate_properties"): ("D9",),
    ("Edge", "normalize"): ("D10",),
    ("Edge", "normalize_identities"): REFUSES,
    ("Edge", "normalize_identity_keys"): ("D3",),
    ("Edge", "normalize_properties"): ("S3",),
    ("EdgeActorConfig", "_properties_as_fields"): ("S3",),
    ("EdgeActorConfig", "set_type_and_flatten"): ("S4",),
    ("EdgeActorConfig", "validate_type_sources"): REFUSES,
    ("EdgeConfig", "_build_edges_map"): INTERNAL,
    ("EdgeConfig", "_normalize_inverse_table"): ("D2",),
    ("EdgeConfig", "finish_init"): DELEGATES,
    ("EdgeConfig", "model_post_init"): INTERNAL,
    ("EdgeConfig", "normalize"): ("D10",),
    ("EdgeEndpointMatchOptionsConfig", "_per_class_selectors_name_a_class"): REFUSES,
    ("EdgeInverse", "_reject_self_inverse"): REFUSES,
    ("EdgeLinkConfig", "resolve_and_validate"): REFUSES,
    ("EdgePropertyAdditions", "_names_as_properties"): ("S3",),
    ("EdgeRetargetEntry", "_require_a_change"): REFUSES,
    ("EnsureExtractedPropertiesOp", "_validate_entries"): REFUSES,
    ("FileConnector", "_validate_file_connector"): REFUSES,
    ("FilterExpression", "check_discriminated_shape"): ("D5",),
    ("FilterExpression", "infer_kind"): ("S13",),
    ("FilterExpression", "parse_deps"): ("S13",),
    ("FilterExpression", "value_to_list"): ("S11",),
    ("FunnelIdentityTarget", "_digest_property_is_no_branch_field"): REFUSES,
    ("GraphManifest", "_drop_empty_ingestion"): ("S14",),
    ("GraphManifest", "_validate_manifest"): DELEGATES,
    ("GraphManifest", "finish_init"): DELEGATES,
    ("GraphManifest", "normalize"): ("S14",),
    ("GraphMetadata", "_validate_base_iri"): REFUSES,
    ("GraphMetadata", "_validate_namespaces"): REFUSES,
    ("GraphMetadata", "_validate_semver"): REFUSES,
    ("IdentityBranch", "_validate_branch"): REFUSES,
    ("IdentityFunnel", "_validate_funnel"): REFUSES,
    ("IdentityReplacement", "_validate_endpoint_policy"): REFUSES,
    ("IngestionModel", "_init_model"): INTERNAL,
    ("IngestionModel", "finish_init"): DELEGATES,
    ("IngestionModel", "model_post_init"): INTERNAL,
    ("IngestionModel", "normalize"): ("D11",),
    ("KafkaConnector", "_non_empty_topic_names"): REFUSES,
    ("KeySelectionConfig", "_normalize_names"): ("S7",),
    ("KeySelectionConfig", "_validate_mode_names"): REFUSES,
    ("ManifestMetadata", "_supported_major"): REFUSES,
    ("MergeEdgesOp", "_validate_sources"): REFUSES,
    ("MergeManifestsOp", "_accepts_what_a_merge_refuses"): REFUSES,
    ("MergeManifestsOp", "_refuse_removed_keys"): REFUSES,
    ("MergePropertyTypes", "_require_a_target"): REFUSES,
    ("MergeVerticesOp", "_refuse_removed_flags"): REFUSES,
    ("MergeVerticesOp", "_validate_sources"): REFUSES,
    ("ProjectManifestOp", "_validate_projection_selectors"): REFUSES,
    ("Property", "normalize_item_type"): REFUSES,
    ("Property", "normalize_type"): REFUSES,
    ("Property", "validate_list_item_type"): REFUSES,
    ("PropertyEquivalence", "_require_side"): REFUSES,
    ("PropertyMatch", "_registered"): REFUSES,
    ("PropertyParts", "_elide_needs_an_order"): REFUSES,
    ("PropertyParts", "_separators"): ("D12",),
    ("PropertyTypeSpec", "_validate_item_type"): REFUSES,
    ("ProtoTransform", "_init_function_and_output"): ("D13",),
    ("ProtoTransform", "_normalize_input_output"): ("S11",),
    ("ProtoTransform", "model_post_init"): INTERNAL,
    ("RelationEquivalence", "_validate_members"): REFUSES,
    ("RemoveEdgeIndexesOp", "_validate_entries"): REFUSES,
    ("RemoveEdgePropertiesOp", "_validate_targets"): REFUSES,
    ("RemoveEdgesOp", "_validate_targets"): REFUSES,
    ("RenameEdgePropertiesOp", "_validate_targets"): REFUSES,
    ("RenameRelationsOp", "_reject_collapsing_map"): REFUSES,
    ("RenameResourcesOp", "_reject_collapsing_map"): REFUSES,
    ("RenameVertexPropertiesOp", "_reject_identity_entries"): REFUSES,
    ("RenameVerticesOp", "_reject_collapsing_map"): REFUSES,
    ("ReorderResourcesOp", "_validate_unique_names"): REFUSES,
    ("ReplaceEdgeIdentitiesOp", "_validate_unique_selectors"): REFUSES,
    ("ReplaceResourcesOp", "_validate_unique_names"): REFUSES,
    ("ResourceConfig", "_steps_as_models"): (
        "S4",
        "S5",
        "S6",
    ),
    ("ResourceConfig", "_validate_policy"): REFUSES,
    ("ResourceConnector", "_compute_hash"): INTERNAL,
    ("ResourceExtraWeightEntry", "_from_yaml"): REFUSES,
    ("ResourceExtraWeightEntry", "_normalize_edge"): ("D10",),
    ("RetargetEdgesOp", "_validate_unique_selectors"): REFUSES,
    ("Schema", "_init_schema"): DELEGATES,
    ("Schema", "finish_init"): DELEGATES,
    ("Schema", "normalize"): DELEGATES,
    ("SecondaryIdentity", "dedupe_properties"): ("D14",),
    ("SecondaryIdentity", "normalize_authored_shape"): REFUSES,
    ("Semantics", "_check_iri"): REFUSES,
    ("Semantics", "_check_iris"): REFUSES,
    ("SetEdgeDescriptionsOp", "_validate_unique_selectors"): REFUSES,
    ("SetEdgeDirectedOp", "_validate_unique_selectors"): REFUSES,
    ("SetEdgeSemanticsOp", "_validate_unique_selectors"): REFUSES,
    ("SetEdgeSubpropertyOfOp", "_validate_unique_selectors"): REFUSES,
    ("SetInverseEmissionOp", "_validate_steps"): REFUSES,
    ("SetMaintainedOp", "_declarations_only_when_maintained"): REFUSES,
    ("SetNativeInversesOp", "_validate_unique"): REFUSES,
    ("SetPropertyDescriptionsOp", "_validate_unique_targets"): REFUSES,
    ("SetPropertySemanticsOp", "_validate_unique_targets"): REFUSES,
    ("SetTypeMarksOp", "_names_a_type"): REFUSES,
    ("SideRenames", "_validate_renames"): REFUSES,
    ("SparqlConnector", "_reject_row_annotations"): REFUSES,
    ("SuperClass", "_one_parent"): REFUSES,
    ("SuperProperty", "_one_parent"): REFUSES,
    ("TableConnector", "_coerce_filters"): ("S13",),
    ("TableConnector", "_coerce_view"): REFUSES,
    ("TableConnector", "_validate_table_connector"): REFUSES,
    ("TemplatedConnector", "_check_values"): REFUSES,
    ("TemplatedConnector", "_check_variables"): REFUSES,
    ("TransformActorConfig", "set_type_and_flatten"): (
        "S4",
        "S11",
    ),
    ("TransformActorConfig", "validate_mode"): REFUSES,
    ("TransformCallConfig", "normalize_io"): ("S11",),
    ("TransformCallConfig", "validate_target"): REFUSES,
    ("TypeMarks", "_unique"): REFUSES,
    ("Vertex", "_one_aggregate_role"): REFUSES,
    ("Vertex", "_reject_relocated_keys"): REFUSES,
    ("Vertex", "convert_hash_identity_properties"): REFUSES,
    ("Vertex", "convert_identity"): REFUSES,
    ("Vertex", "convert_to_expressions"): ("S13",),
    ("Vertex", "convert_to_properties"): ("S3",),
    ("Vertex", "finish_init"): REFUSES,
    ("Vertex", "set_identity"): (
        "D9",
        "D15",
    ),
    ("VertexActorConfig", "set_type"): ("S4",),
    ("VertexConfig", "build_vertices_map"): (
        "D1",
        "D16",
    ),
    ("VertexConfig", "finish_init"): DELEGATES,
    ("VertexConfig", "model_post_init"): INTERNAL,
    ("VertexConfig", "normalize"): (
        "D1",
        "D16",
    ),
    ("VertexEquivalence", "_branch_shapes"): REFUSES,
    ("VertexEquivalence", "_refuse_allow"): REFUSES,
    ("VertexEquivalence", "_validate_identity"): REFUSES,
    ("VertexEquivalence", "_validate_members"): REFUSES,
    ("VertexRouterActorConfig", "_settings_within_vertex_types"): REFUSES,
    ("VertexRouterActorConfig", "_vertex_types_as_set"): ("D17",),
    ("VertexRouterActorConfig", "normalize_role"): ("D4",),
    ("VertexRouterActorConfig", "set_type"): ("S4",),
    ("WatermarkConfig", "_check_format"): REFUSES,
}


def _owner(model: type[ConfigBaseModel], name: str) -> type | None:
    for cls in model.__mro__:
        if name in cls.__dict__:
            if cls in (ConfigBaseModel, object) or cls.__module__.startswith(
                "pydantic"
            ):
                return None
            return cls
    return None


def contract_sites(models: list[type[ConfigBaseModel]]) -> dict[Site, Any]:
    """Every validator and hook the *models* run on load: ``site -> owner class``."""
    sites: dict[Site, Any] = {}
    for model in models:
        decorators = model.__pydantic_decorators__
        names = [*decorators.field_validators, *decorators.model_validators, *HOOKS]
        for name in names:
            owner = _owner(model, name)
            if owner is not None:
                sites.setdefault((owner.__qualname__, name), owner)
    return sites


def contract_aliases(models: list[type[ConfigBaseModel]]) -> set[Alias]:
    """Every name a field of the *models* reads besides the one it is written as."""
    aliases: set[Alias] = set()
    for model in models:
        for name, info in model.model_fields.items():
            written = dump_key(name, info)
            alias = info.validation_alias
            choices: list[Any] = (
                []
                if alias is None
                else list(alias.choices)
                if isinstance(alias, AliasChoices)
                else [alias]
            )
            if model.model_config.get("populate_by_name") or model.model_config.get(
                "validate_by_name"
            ):
                choices.append(name)
            for choice in choices:
                if not isinstance(choice, str):
                    raise TypeError(
                        f"{model.__qualname__}.{name}: alias path {choice!r}"
                    )
                if choice != written:
                    aliases.add((model.__qualname__, written, choice))
    return aliases


def rules_of(site: Site) -> tuple[str, ...]:
    """The rule ids *site* applies; empty when it does not rewrite by itself."""
    entry = SITES[site]
    return () if isinstance(entry, str) else entry
