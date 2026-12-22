"""Binary merge of two :class:`~graflo.architecture.contract.manifest.GraphManifest`s."""

from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal

from graflo.architecture.contract.bindings import Bindings
from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.ingestion.resource import (
    pipeline_has_pass_through_router,
    step_finds,
    step_looks_up,
    steps_producing,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.contract.provenance import ManifestMetadata
from graflo.architecture.graph_types import EdgeId
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.database_features import (
    DatabaseProfile,
    append_index,
)
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge, EdgeConfig, union_inverses
from graflo.architecture.schema.hierarchy import localize_refs
from graflo.architecture.schema.identity_funnel import IdentityFunnel
from graflo.architecture.schema.metadata import GraphMetadata
from graflo.architecture.schema.namespace import validate_namespace
from graflo.architecture.schema.naming import NamingConvention, canonical_slug
from graflo.architecture.schema.semantics import fold_descriptions, merge_semantics
from graflo.architecture.schema.vertex import Vertex, VertexConfig

from .apply import (
    _bump_schema_version,
    _revalidate_db_profile,
    apply_manifest_ops_inplace,
    name_referenced_positional_secondaries,
)
from .canonical import (
    CanonicalMap,
    SideMaps,
    canonical_near_collisions,
    canonicalize_ops,
    resolve_clusters,
)
from .canonicalize import canonical_payload
from .db_profile import _merge_declared_scalar, union_default_property_values
from .equivalence import Cluster, ClusterIndex, Side, subject
from .merge_core import (
    merge_edge_pair,
    merge_vertex_models,
    synthetic_key_fields,
)
from .merge_errors import (
    MergeAggregateError,
    MergeIdentityError,
    MergeNameConflictError,
)
from .merge_refusals import (
    DemotedKeyPlan,
    _capture_all_member_state,
    ambiguous_reference_refusals,
    demoted_key_refusals,
    identifier_refusals,
    key_space_refusals,
    origin_refusals,
    plan_demoted_key_names,
)
from .merge_report import (
    AttachedProducer,
    DemotedKey,
    KeyOwner,
    MergeReport,
    OrderCycle,
    PinnedReference,
    SharedKeySpace,
    _order_after_merge,
)
from .merge_semantics import RelationSemantics, resolve_relation_semantics
from .merge_types import (
    MERGE_RETYPE_REMEDY,
    UnionNames,
    property_type_clashes,
    property_type_ops,
)
from .ops import (
    AddSecondaryIdentitiesOp,
    CanonicalizeOp,
    DerivedKey,
    ManifestOp,
    MergeManifestsOp,
    MergeRenames,
    RenameRelationsOp,
    RenameResourcesOp,
    RenameVerticesOp,
    VertexEquivalence,
    identity_branches_funnel,
)
from .pipeline_fold import revised
from .version import semver_core

if TYPE_CHECKING:
    from graflo.architecture.contract.ingestion.steps import ActorConfig

    from .alignment import IdentityPlan

#: A rewrite of one resource's pipeline.
PipelineRewrite = Callable[[Sequence["ActorConfig"]], list["ActorConfig"]]

__all__ = [
    "AttachedProducer",
    "DemotedKey",
    "DemotedKeyPlan",
    "KeyOwner",
    "MergeIdentityError",
    "MergeNameConflictError",
    "MergeReport",
    "OrderCycle",
    "PinnedReference",
    "SharedKeySpace",
    "ambiguous_reference_refusals",
    "demoted_key_refusals",
    "identifier_refusals",
    "key_space_refusals",
    "merge_manifests",
    "merge_manifests_with_report",
    "origin_refusals",
    "plan_demoted_key_names",
]

logger = logging.getLogger(__name__)


def _apply_op(manifest: GraphManifest, op: Any) -> None:
    """Apply *op* to *manifest* in place, by its laws, with no refusal wrapping."""
    from .laws import apply_op

    apply_op(manifest, op)


_RIGHT_PREFIX = "r_"


def _prefixed(name: str) -> str:
    if name.startswith(_RIGHT_PREFIX):
        return name
    return f"{_RIGHT_PREFIX}{name}"


def _free_prefixed_name(name: str, taken: set[str]) -> str:
    """``r_<name>``, disambiguated by an ordinal until it is free.

    The ordinal is not decoration. ``_prefixed`` is idempotent -- it refuses to
    build ``r_r_x`` -- so re-prefixing a taken name returns the same string,
    and a loop that re-prefixed until free would never terminate on a right
    side whose own names already start with ``r_``. Merging a manifest with
    itself is exactly that case.
    """
    candidate = _prefixed(name)
    if candidate not in taken:
        return candidate
    ordinal = 2
    while f"{candidate}_{ordinal}" in taken:
        ordinal += 1
    return f"{candidate}_{ordinal}"


def _resolve_name_collisions(
    occupied: set[str],
    candidates: list[str],
    *,
    name_conflict: Literal["error", "prefix_right", "union_right"],
    kind: str,
    hint: str = "rename one with `renames.<side>.resources`",
    alike: Callable[[str], bool] = lambda _name: False,
) -> dict[str, str]:
    """Return rename map for *candidates* that collide with *occupied*.

    Exact matching only, and deliberately so: resources and connectors are
    *addresses*, not concepts. Two whose names key alike cause no split -- each
    keeps its own name, each is looked up by that name, each targets its own
    vertex -- so canonical matching here would be pure false positive. Under
    ``union_right`` a name both sides carry is one name only when *alike* says
    the two are the same; otherwise it behaves as ``error``.
    """
    renames: dict[str, str] = {}
    taken = set(occupied)
    for name in candidates:
        if name not in taken:
            taken.add(name)
            continue
        if name_conflict == "union_right" and alike(name):
            continue
        if name_conflict in ("error", "union_right"):
            raise ValueError(
                f"merge_manifests: {kind} name collision on {name!r}; "
                f"{hint}, or set name_conflict='prefix_right'"
            )
        new_name = _free_prefixed_name(name, taken)
        renames[name] = new_name
        taken.add(new_name)
    return renames


def _require_schema(manifest: GraphManifest, side: str) -> Schema:
    if manifest.graph_schema is None:
        raise ValueError(
            f"merge_manifests requires graph_schema on the {side} manifest"
        )
    return manifest.graph_schema


def _schema_of(manifest: GraphManifest) -> Schema | None:
    """The manifest's schema, or ``None`` when it carries no schema block.

    The counterpart to :func:`_require_schema`, which stays for the paths that
    genuinely cannot proceed without one. A manifest with only an
    ``ingestion_model`` and/or ``bindings`` -- a new source wired onto an
    existing type vocabulary -- is a legitimate merge input, so the union
    treats a missing side as contributing nothing rather than as an error.
    """
    return manifest.graph_schema


def _relation_names(schema: Schema | None) -> set[str]:
    if schema is None:
        return set()
    return {
        edge.relation
        for edge in schema.core_schema.edge_config.edges
        if edge.relation is not None
    }


def _vertex_names(schema: Schema | None) -> set[str]:
    if schema is None:
        return set()
    return set(schema.core_schema.vertex_config.vertex_set)


def _apply_resource_renames(
    manifest: GraphManifest, renames: Mapping[str, str]
) -> None:
    """Apply one side's ``renames.resources``."""
    effective = {old: new for old, new in renames.items() if old != new}
    if effective and manifest.ingestion_model is not None:
        _apply_op(manifest, RenameResourcesOp(renames=effective))


def _apply_right_resource_policy(
    right: GraphManifest,
    op: MergeManifestsOp,
    left_resource_names: set[str],
) -> None:
    _apply_resource_renames(right, op.renames.right.resources)

    if right.ingestion_model is None:
        return

    right_names = [r.name for r in right.ingestion_model.resources]
    collisions = _resolve_name_collisions(
        left_resource_names,
        right_names,
        name_conflict=op.name_conflict,
        kind="resource",
        # Kept once or refused when each side's routers are known, in
        # `_concat_ingestion`.
        alike=lambda _name: True,
    )
    if collisions:
        _apply_op(right, RenameResourcesOp(renames=collisions))


def _resolve_schema_collisions(
    *,
    left_names: set[str],
    right_names: list[str],
    exempt: frozenset[str],
    name_conflict: str,
    kind: str,
    equivalence_hint: str,
) -> dict[str, str]:
    """The rename map to apply to the right side, or raise under ``error``.

    The residue after cluster resolution. An **exact** collision (``Customer``
    on both sides) is a name no cluster merges: under ``error`` it has
    already been refused as incomplete by
    :func:`~graflo.architecture.evolution.canonical.resolve_clusters`, and
    under ``union_right`` it has already become a synthesized cluster -- so
    reaching one here is an invariant breach, not an authoring error. A
    **canonical** collision (``Customer`` / ``customer``, ``OrderLine`` /
    ``order_line``) is the same question with less confidence: ``error``
    refuses it naming both spellings, ``union_right`` has synthesized it under
    the left spelling upstream, and ``prefix_right`` keeps both apart here.

    Left alone the right names merge into two unrelated types with the
    source data split between them and nothing raising.
    """
    exact = [name for name in right_names if name in left_names and name not in exempt]
    near = canonical_near_collisions(left_names, right_names, exempt=exempt)

    if name_conflict == "error":
        if exact:
            raise MergeNameConflictError(
                f"merge_manifests: {kind} name collision on "
                f"{sorted(exact)!r}; provide a {equivalence_hint} or set "
                "name_conflict='prefix_right'",
                check="exact-collision",
                subjects=tuple(sorted(exact)),
            )
        if near:
            pairs = ", ".join(f"{left!r} / {right!r}" for left, right in near)
            raise MergeNameConflictError(
                f"merge_manifests: {pairs} denote the same concept under "
                f"different naming conventions, so they would merge into two "
                f"unrelated {kind} types with the source data split between "
                f"them. Declare a {equivalence_hint} (or a CanonicalMap) "
                "to combine them, set name_conflict='union_right' to adopt the "
                "left spelling, or name_conflict='prefix_right' to keep them "
                "apart.",
                check="near-collision",
                subjects=tuple(
                    name
                    for left, right in near
                    for name in (subject("left", left), subject("right", right))
                ),
            )
        return {}

    if name_conflict == "union_right":
        if exact or near:
            raise ValueError(
                f"merge_manifests: unreachable -- {kind} names "
                f"{sorted(exact) + [right for _left, right in near]!r} survived "
                "cluster resolution under union_right; every same-name pair "
                "should have been synthesized into a cluster"
            )
        return {}

    # prefix_right: keep both, explicitly, under distinguishable names.
    renames: dict[str, str] = {}
    taken = set(left_names) | set(right_names)
    for name in [*exact, *(right for _left, right in near)]:
        if name in renames:
            continue
        new_name = _free_prefixed_name(name, taken)
        renames[name] = new_name
        taken.add(new_name)
    return renames


def _assert_no_canonical_split(schema: Schema) -> None:
    """No two merged vertex types or relations may denote one concept.

    The invariant canonical name matching exists for, asserted on the result
    rather than only at the sites that could violate it -- so a future path
    into the union is covered without anyone remembering to add a check.
    """
    for kind, names in (
        ("vertex", [v.name for v in schema.core_schema.vertex_config.vertices]),
        (
            "relation",
            [
                e.relation
                for e in schema.core_schema.edge_config.edges
                if e.relation is not None
            ],
        ),
    ):
        by_key: dict[str, set[str]] = {}
        for name in names:
            by_key.setdefault(canonical_slug(name), set()).add(name)
        split = {key: sorted(group) for key, group in by_key.items() if len(group) > 1}
        if split:
            raise MergeNameConflictError(
                f"merge_manifests produced {kind} types that denote the same "
                f"concept under different spellings: {split}. This is an "
                "unhandled merge path, not an authoring error -- the result "
                "would split data between them silently.",
                check="canonical-split",
                subjects=tuple(
                    subject("merged", name)
                    for group in split.values()
                    for name in group
                ),
            )


def _apply_right_schema_collision_policy(
    left: GraphManifest,
    right: GraphManifest,
    op: MergeManifestsOp,
    index: ClusterIndex,
) -> None:
    """Prefix, union or error on non-equivalent right vertex/relation names.

    Names are compared both exactly and by :func:`canonical_slug`, so two
    spellings of one concept are a collision rather than two types.

    Deliberately **not** applied to properties, resources, connectors or
    transforms. A property name binds to a key in the source document, so
    fusing ``customer_email`` with ``customerEmail`` would fuse two columns fed
    by different keys; the rest are addresses looked up by exact name, where a
    near-collision splits nothing and the check would be pure false positive.

    A side with no schema block declares no types, so nothing can collide:
    return without renaming anything.
    """
    left_schema = _schema_of(left)
    right_schema = _schema_of(right)
    if left_schema is None or right_schema is None:
        return

    v_renames = _resolve_schema_collisions(
        left_names=set(left_schema.core_schema.vertex_config.vertex_set),
        right_names=sorted(right_schema.core_schema.vertex_config.vertex_set),
        exempt=index.labels,
        name_conflict=op.name_conflict,
        kind="vertex",
        equivalence_hint="VertexEquivalence",
    )
    if v_renames:
        _apply_op(right, RenameVerticesOp(renames=v_renames))

    r_renames = _resolve_schema_collisions(
        left_names={
            e.relation
            for e in left_schema.core_schema.edge_config.edges
            if e.relation is not None
        },
        right_names=sorted(
            {
                e.relation
                for e in right_schema.core_schema.edge_config.edges
                if e.relation is not None
            }
        ),
        exempt=index.relation_labels,
        name_conflict=op.name_conflict,
        kind="relation",
        equivalence_hint="RelationEquivalence",
    )
    if r_renames:
        _apply_op(right, RenameRelationsOp(renames=r_renames))


def _member_identity_properties(
    index: ClusterIndex,
    left_schema: Schema | None,
    right_schema: Schema | None,
    side_maps: SideMaps,
    demoted_keys: Mapping[tuple[Side, str], tuple[str, ...]],
) -> dict[str, set[str]]:
    """Per merged name, the identity properties its members' records carry.

    Canonical names, captured before the sides are rewritten. A member's
    synthetic key field (a digest or a generated id) is carried by no record
    and is left out. A derived identity checks its attribute names against these rather than
    the merged class's intermediate identity, which it replaces. A demoted
    key counts under both names: the origin-prefixed property still reads
    the raw field a derivation named like it would overwrite.
    """
    fields: dict[str, set[str]] = {}
    for cluster in index.vertices:
        carried = fields.setdefault(cluster.into, set())
        for side, schema in (("left", left_schema), ("right", right_schema)):
            if schema is None:
                continue
            vertex_config = schema.core_schema.vertex_config
            for member in cluster.members(side):
                rename = side_maps[side].properties.get(member, {})
                vertex = vertex_config[member]
                synthetic = synthetic_key_fields(vertex)
                carried.update(
                    rename.get(f, f) for f in vertex.identity if f not in synthetic
                )
                carried.update(demoted_keys.get((side, member), ()))
    return fields


def _composed_identity(
    cluster: Cluster,
    merged: Vertex,
    member_keys: dict[tuple[Side, str], tuple[str, ...] | None],
) -> tuple[list[str] | IdentityFunnel, bool]:
    """The merged vertex's identity, and whether the cluster is re-keyed.

    *Re-keyed* means the merged class no longer upserts on its members' own
    keys: the equivalence declares ``identity``. Branches over properties the
    members carry are decided here -- one as a natural key, several as a
    funnel -- and must be ones every member can complete
    (:func:`_check_identity_coverage`). A declaration with a derived
    branch keeps the members' merged key for now: its steps
    need the assembled manifest, and :func:`_apply_derived_identities`
    replaces it. Either way the members' pre-merge keys are demoted afterwards.

    Undeclared, the merged key is carried through when every plain-natural-key
    member agrees (or fewer than two are plain), as in an ordinary
    :func:`~graflo.architecture.evolution.merge_core.merge_vertex_models`
    merge. Disagreement raises :class:`MergeIdentityError`: the union of the
    disagreeing keys would be one no record carries.
    """
    declaration = cluster.declaration
    assert isinstance(declaration, VertexEquivalence)
    if declaration.identity is not None:
        if declaration.has_derivation:
            return list(merged.identity), True
        raw = declaration.raw_branches()
        if len(raw) == 1:
            return list(raw[0]), True
        return identity_branches_funnel(declaration.identity), True

    plain_members: list[tuple[Side, str, tuple[str, ...]]] = [
        (side, member, fields)
        for side in ("left", "right")
        for member in cluster.members(side)
        if (fields := member_keys.get((side, member))) is not None
    ]
    plain_keys = {frozenset(fields) for _side, _member, fields in plain_members}
    # A digest-keyed merge over a member with a natural key: that member's
    # records cannot compute the digest.
    digest_keyed = bool(merged.hash_identity_properties) or (
        merged.identity_funnel is not None
    )
    if len(plain_keys) <= 1 and not (plain_members and digest_keyed):
        return list(merged.identity), False
    detail = "; ".join(
        f"{side}:{member}={list(fields)}" for side, member, fields in plain_members
    )
    if digest_keyed:
        detail += "; the others key on a digest"
    raise MergeIdentityError(
        f"merge_manifests: merged vertex {cluster.into!r} has members "
        f"that disagree on identity ({detail}) and nothing resolves it. "
        "Declare `identity` on the VertexEquivalence: a property every member "
        "carries, one branch per member's own key, or a derived branch every "
        "source computes.",
        subjects=(
            subject("merged", cluster.into),
            *(subject(side, member) for side, member, _f in plain_members),
        ),
    )


def _check_digest_property_free(
    cluster: Cluster,
    digest_property: str,
    member_property_names: dict[tuple[Side, str], set[str]],
) -> None:
    """Refuse a funnel over a merged class whose members declare *digest_property*.

    A funnel keys a record on a synthetic digest stored in *digest_property*, and
    the cast discards a record's own value there for it. A member that
    carries the field as a real property would lose its values silently; a
    member's own synthetic key field is no such property.
    """
    for side in ("left", "right"):
        for member in cluster.members(side):
            if digest_property in member_property_names.get((side, member), set()):
                raise MergeIdentityError(
                    f"merge_manifests: merged vertex {cluster.into!r} is keyed "
                    f"on a funnel whose digest is stored in `{digest_property}`, "
                    f"but {side}:{member} declares a property `{digest_property}`, "
                    "whose values the digest would replace. Rename the property "
                    "with a PropertyEquivalence, or store the digest in another "
                    "field with `digest_property` on the VertexEquivalence.",
                    check="identity-collision",
                    subjects=(subject("merged", cluster.into), subject(side, member)),
                )


def _check_identity_coverage(
    cluster: Cluster,
    identity: list[str] | IdentityFunnel,
    member_property_names: dict[tuple[Side, str], set[str]],
) -> None:
    """Refuse a re-keyed identity some member cannot complete.

    A record keys on the merged identity only if it carries every field of it
    (a natural key) or of one branch (a funnel). A member that declares none
    of them contributes records that complete no key and are dropped at
    ingestion -- the whole member, silently. Checked in canonical names, after
    the cluster's and the canonical maps' property renames.
    """
    branches = (
        [set(branch.required_fields) for branch in identity.branches]
        if isinstance(identity, IdentityFunnel)
        else [set(identity)]
    )
    if isinstance(identity, IdentityFunnel):
        declared_anywhere: set[str] = set()
        for side in ("left", "right"):
            for member in cluster.members(side):
                declared_anywhere |= member_property_names.get((side, member), set())
        for branch in branches:
            if not branch <= declared_anywhere:
                raise MergeIdentityError(
                    f"merge_manifests: merged vertex {cluster.into!r} is keyed on "
                    f"{_describe_identity(identity)}, but no member declares "
                    f"{sorted(branch - declared_anywhere)}, so no record can "
                    "complete that branch. Name a property the members carry, "
                    "under its canonical name.",
                    check="identity-coverage",
                    subjects=(subject("merged", cluster.into),),
                )
    for side in ("left", "right"):
        for member in cluster.members(side):
            declared = member_property_names.get((side, member))
            if declared is None or any(branch <= declared for branch in branches):
                continue
            if isinstance(identity, IdentityFunnel):
                detail = (
                    "completes none of the funnel branches "
                    f"{[sorted(branch) for branch in branches]}"
                )
            else:
                detail = f"does not carry {sorted(branches[0] - declared)}"
            raise MergeIdentityError(
                f"merge_manifests: merged vertex {cluster.into!r} is keyed on "
                f"{_describe_identity(identity)}, but {side}:{member} {detail}, "
                "so every one of its records would complete no key and be "
                "dropped. Map the field onto the member with a "
                "PropertyEquivalence, or key each member on what it carries "
                "(one identity branch per member's own key).",
                check="identity-coverage",
                subjects=(subject("merged", cluster.into), subject(side, member)),
            )


def _describe_identity(identity: list[str] | IdentityFunnel) -> str:
    if isinstance(identity, IdentityFunnel):
        return f"a funnel over {[b.required_fields for b in identity.branches]}"
    return repr(list(identity))


def _apply_composed_identity(
    merged: Vertex,
    identity: list[str] | IdentityFunnel,
    *,
    declared: bool,
    digest_property: str,
) -> Vertex:
    if not declared:
        return merged.model_copy(update={"identity": identity})
    if isinstance(identity, IdentityFunnel):
        # A funnel-mode vertex carries its digest under *digest_property* -- as
        # `apply_replace_identity` does for a FunnelIdentityTarget.
        return merged.model_copy(
            update={
                "identity": [digest_property],
                "identity_funnel": identity,
                "hash_identity_properties": [],
                "blank": False,
                "assigned": False,
            }
        )
    return merged.model_copy(
        update={
            "identity": identity,
            "identity_funnel": None,
            "hash_identity_properties": [],
            "blank": False,
            "assigned": False,
        }
    )


def _retire_member_keys(
    manifest: GraphManifest,
    index: ClusterIndex,
    member_keys: dict[tuple[Side, str], tuple[str, ...] | None],
    rekeyed: Collection[str],
    demoted_keys: Mapping[tuple[Side, str], tuple[str, ...]],
    origins: Mapping[Side, str],
    key_spaces: Mapping[tuple[Side, str], str] | None = None,
) -> dict[tuple[Side, str], str]:
    """Demote each re-keyed member's pre-merge key to a lookup-only secondary.

    Runs once the merged class has its **final** identity -- after any
    derived identity is lowered -- because that is the primary a demoted key
    must not restate.

    Only for the members the naming pass demoted (*demoted_keys*), in
    clusters in *rekeyed* whose ``retire`` is ``demote`` (the default), named
    by :func:`plan_demoted_key_names` against the merged class's secondaries.
    Its refusals were reported by :func:`demoted_key_refusals` already; one
    reaching here is raised.

    Returns the secondary name each demoted member's key now answers to, keyed
    by ``(side, member)``.
    """
    schema = manifest.graph_schema
    if schema is None:
        return {}
    vertex_config = schema.core_schema.vertex_config
    ops: list[ManifestOp] = []
    demoted: dict[tuple[Side, str], str] = {}
    for cluster in index.vertices:
        if cluster.into not in rekeyed or cluster.declaration.retire != "demote":
            continue
        vertex = vertex_config[cluster.into]
        primary = frozenset(
            vertex.identity_funnel.field_names
            if vertex.identity_funnel is not None
            else vertex.identity
        )
        # A funnel keys on its digest property; a member key spelled like it
        # cannot be demoted beside it without restating the primary.
        restated = {primary, frozenset(vertex.identity)}
        names = set(vertex.property_names)
        members: list[tuple[Side, str, tuple[str, ...], tuple[str, ...]]] = []
        for side in ("left", "right"):
            for member in cluster.members(side):
                key = demoted_keys.get((side, member))
                if key is None:
                    continue
                fields = member_keys.get((side, member))
                if fields is None:
                    # A digest-keyed member: its key fields carry the key-space
                    # name the naming pass gave them, unless they kept their own.
                    space = (key_spaces or {}).get((side, member), origins[side])
                    fields = tuple(
                        f"{space}__{f}" if f"{space}__{f}" in names else f for f in key
                    )
                if not fields or frozenset(fields) in restated:
                    continue
                members.append((side, member, fields, key))
        plan = plan_demoted_key_names(
            cluster.into,
            members,
            key_spaces or {},
            origins,
            {
                entry.name: entry.properties
                for entry in vertex.secondary_identities
                if entry.name is not None
            },
        )
        if plan.refusals:
            raise plan.refusals[0]
        if plan.additions:
            ops.append(
                AddSecondaryIdentitiesOp(additions={cluster.into: plan.additions})
            )
        demoted.update(plan.names)
    if ops:
        apply_manifest_ops_inplace(manifest, ops)
    return demoted


def _members_produced(
    resource: str, cluster: Cluster, sides: Mapping[str, GraphManifest]
) -> tuple[Side, list[str]] | None:
    """The side *resource* comes from, and the members of *cluster* it produced there.

    Judged on the side manifest, before the relabel: an unbounded router
    produces every class of its side by pass-through, so it produces every
    member there; a closed or bounded one, the members in its reach.
    """
    for side in ("left", "right"):
        side_manifest = sides[side]
        side_ingestion = side_manifest.ingestion_model
        side_schema = side_manifest.graph_schema
        if side_ingestion is None or side_schema is None:
            continue
        pipeline = next(
            (r.pipeline for r in side_ingestion.resources if r.name == resource), None
        )
        if pipeline is None:
            continue
        side_vertices = side_schema.core_schema.vertex_config.vertex_set
        return side, sorted(
            member
            for member in cluster.members(side)
            if steps_producing(pipeline, member, known_vertices=side_vertices)
        )
    return None


def _rebuild_pipelines(
    manifest: GraphManifest,
    rewrites: Mapping[str, PipelineRewrite],
) -> None:
    """Apply each resource's pipeline rewrite in *rewrites*, as new validated models."""
    ingestion = manifest.ingestion_model
    if ingestion is None or not rewrites:
        return
    resources = [
        revised(resource, pipeline=rewrite(resource.pipeline))
        if (rewrite := rewrites.get(resource.name)) is not None
        else resource
        for resource in ingestion.resources
    ]
    manifest.ingestion_model = revised(ingestion, resources=resources)


def _completes_property_branch(
    plan: IdentityPlan,
    cluster: Cluster,
    sides: Mapping[str, GraphManifest],
    member_property_names: Mapping[tuple[Side, str], set[str]],
) -> Callable[[str], bool]:
    """Whether a resource's records can complete one of *plan*'s property branches.

    They can when every member of *cluster* the resource produces on its side
    declares every field of some property branch, in canonical names.
    """

    def completes(resource: str) -> bool:
        origin = _members_produced(resource, cluster, sides)
        if origin is None:
            return False
        side, members = origin
        return bool(members) and all(
            any(
                set(fields) <= member_property_names.get((side, member), set())
                for fields in plan.raw
            )
            for member in members
        )

    return completes


def _attach_uncovered_producers(
    manifest: GraphManifest,
    plans: Sequence[tuple[Cluster, IdentityPlan]],
    sides: Mapping[str, GraphManifest],
    demoted: Mapping[tuple[Side, str], str],
    member_property_names: Mapping[tuple[Side, str], set[str]],
) -> list[AttachedProducer]:
    """Attach each resource a derived identity leaves unable to key its class.

    A resource that creates the class, derives none of its branches and
    completes none of its property branches
    (:func:`~graflo.architecture.evolution.alignment.uncovered_producers`)
    carries the member's own key and nothing of the new one: every record it
    created would complete no funnel branch and be dropped, with its edges.
    It still carries the key :func:`_retire_member_keys` has just demoted to
    a secondary identity, so its steps producing the class ``find`` the node
    by that key -- ``find: <key>`` on a vertex step, ``{class: key}`` in the
    ``find`` map of every router that can reach it, in any role -- write
    their properties onto it and create none. Edges built from those records
    follow the selector without one of their own.

    Refused, with
    :class:`~graflo.architecture.evolution.alignment.AlignmentConflictError`,
    when no member key was demoted for the resource to find the class by
    (``retire: keep``), and with :class:`MergeIdentityError` (``ambiguous
    reference``) when the members it produces were demoted to different
    secondaries, since a resource finds a class by one.
    """
    from .alignment import AlignmentConflictError, uncovered_producers
    from .rewrite import mark_find_in_pipeline

    marks: dict[str, list[tuple[str, str]]] = {}
    attached: list[AttachedProducer] = []
    for cluster, plan in plans:
        completes = _completes_property_branch(
            plan, cluster, sides, member_property_names
        )
        for resource in uncovered_producers(
            plan, manifest, completes_property_branch=completes
        ):
            origin = _members_produced(resource, cluster, sides)
            side, members = origin if origin is not None else (None, [])
            keys = sorted(
                {demoted.get((side, member)) or "" for member in members}
                if side is not None
                else set()
            )
            if not members or "" in keys:
                if cluster.declaration.retire == "keep":
                    why = (
                        "the cluster sets `retire: keep`, so no member key became "
                        "a secondary identity to find it by"
                    )
                    remedy = "Drop `retire: keep`, or add"
                else:
                    why = (
                        "no member key it carries became a secondary identity to "
                        "find it by"
                    )
                    remedy = "Add"
                raise AlignmentConflictError(
                    "derived identity conflict (uncovered producer): resource "
                    f"{resource!r} upserts {plan.vertex!r} but derives none of "
                    f"its key, and {why}. {remedy} the resource to a derived "
                    "branch's sources if its rows carry the inputs."
                )
            assert side is not None
            if len(keys) > 1:
                raise MergeIdentityError(
                    f"merge_manifests: resource {resource!r} upserts {side} "
                    f"members {members} of {plan.vertex!r}, whose keys were "
                    f"demoted to different secondary identities {keys}; it "
                    "cannot find the class by one of them. Put the members in one "
                    "key space (`key_spaces`), produce each member from "
                    "its own resource, or add the resource to a derived "
                    "branch's sources.",
                    check="ambiguous-reference",
                    subjects=(
                        subject("merged", plan.vertex),
                        *(subject(side, member) for member in members),
                    ),
                )
            marks.setdefault(resource, []).append((plan.vertex, keys[0]))
            attached.append(
                AttachedProducer(
                    resource=resource,
                    vertex=plan.vertex,
                    side=side,
                    members=tuple(members),
                    key=keys[0],
                )
            )
            logger.info(
                "merge_manifests: resource %r upserts %r but no derived identity "
                "branch names it; it now finds %r by %r, writes its properties "
                "onto the node found, and creates none",
                resource,
                plan.vertex,
                plan.vertex,
                keys[0],
            )

    def _marking(found: list[tuple[str, str]]) -> PipelineRewrite:
        def rewrite(pipeline: Sequence[ActorConfig]) -> list[ActorConfig]:
            out = list(pipeline)
            for vertex, key in found:
                out = mark_find_in_pipeline(out, vertex, key)
            return out

        return rewrite

    _rebuild_pipelines(
        manifest,
        {resource: _marking(found) for resource, found in marks.items()},
    )
    return attached


def _key_owners(
    manifest: GraphManifest,
    plans: Sequence[tuple[Cluster, IdentityPlan]],
    sides: Mapping[str, GraphManifest],
) -> list[KeyOwner]:
    """The resources each derived identity names that produce its class."""
    from .alignment import _referenced_resources

    ingestion = manifest.ingestion_model
    schema = manifest.graph_schema
    if ingestion is None or schema is None:
        return []
    known = schema.core_schema.vertex_config.vertex_set
    pipelines = {resource.name: resource.pipeline for resource in ingestion.resources}
    owners: list[KeyOwner] = []
    for cluster, plan in plans:
        for resource in sorted(_referenced_resources(plan)):
            pipeline = pipelines.get(resource)
            if pipeline is None or not steps_producing(
                pipeline, plan.vertex, known_vertices=known
            ):
                continue
            origin = _members_produced(resource, cluster, sides)
            if origin is None:
                continue
            side, members = origin
            owners.append(
                KeyOwner(
                    resource=resource,
                    vertex=plan.vertex,
                    side=side,
                    members=tuple(members),
                )
            )
    return owners


def _shared_key_spaces(
    index: ClusterIndex, demoted: Mapping[tuple[Side, str], str]
) -> list[SharedKeySpace]:
    """Each group of same-side members of a cluster demoted to one key."""
    out: list[SharedKeySpace] = []
    for cluster in index.vertices:
        for side in ("left", "right"):
            by_key: dict[str, list[str]] = {}
            for member in cluster.members(side):
                key = demoted.get((side, member))
                if key is not None:
                    by_key.setdefault(key, []).append(member)
            out.extend(
                SharedKeySpace(
                    vertex=cluster.into,
                    side=side,
                    members=tuple(sorted(members)),
                    key=key,
                )
                for key, members in sorted(by_key.items())
                if len(members) > 1
            )
    return out


def _close_side_routers(
    manifest: GraphManifest, sides: Mapping[str, GraphManifest]
) -> None:
    """Close each resource's routers over the classes of the side it came from.

    An open router passes a value its ``type_map`` does not name through as
    the class name -- after the union, any class of the merged schema, the
    other side's included, where the value used to be skipped. Each class the
    side's relabel renamed already has its ``{old: new}`` entry: the cluster
    and the canonical map, written into the table. Listing the side's other
    classes as themselves and setting ``type_map_only`` completes it, so the
    router routes exactly what it did before the merge. The self-entries are
    load-bearing: a closed router skips any value its table does not name,
    and the static analyses read the table as the classes the router
    produces. A router with ``vertex_types`` is closed too -- a listed class
    renamed onto the other side's name would otherwise pass that name through
    -- with self-entries for its listed classes only. This runs last, so the
    derived-identity lowering and the attaching of producers see routers as
    they always have. ``router_scope: union`` skips it; a relabel that merges
    a listed class with an unlisted one closes the router regardless (see
    ``evolve_router``). A router the merge leaves routing as it did -- no class
    added to its side's, the resource unchanged -- stays open.
    """
    ingestion = manifest.ingestion_model
    if ingestion is None:
        return
    closing = _side_router_closing(manifest.graph_schema, sides)
    manifest.ingestion_model = revised(
        ingestion,
        resources=[
            closing(resource, _side_of(resource.name, sides))
            for resource in ingestion.resources
        ],
    )


def _side_of(name: str, sides: Mapping[str, GraphManifest]) -> Side:
    """The side a union resource came from: the left when both carry it."""
    right = sides["right"].ingestion_model
    left = sides["left"].ingestion_model
    if left is not None and any(r.name == name for r in left.resources):
        return "left"
    if right is not None and any(r.name == name for r in right.resources):
        return "right"
    return "left"


def _side_router_closing(
    union_schema: Schema | None, sides: Mapping[str, GraphManifest]
) -> Callable[[Any, Side], Any]:
    """A union resource as :func:`_close_side_routers` leaves it, given its side.

    A resource whose routers are all closed is returned as is; so is one the
    merge leaves routing as it did -- its side's classes are the union's, and
    its pipeline is the side's own, so no relabel wrote into its routers.
    """
    from .rewrite import close_routers_in_pipeline, pass_through_classes

    union_classes: frozenset[str] = frozenset()
    # A class the router reached by pass-through keeps the part of the
    # router-level `from` it declares in the union, as it did when open --
    # under whatever name the relabel gave it.
    declared: dict[str, list[str]] | None = None
    if union_schema is not None:
        union_vertices = union_schema.core_schema.vertex_config
        union_classes = frozenset(union_vertices.vertex_set)
        declared = {
            name: list(union_vertices.property_names(name))
            for name in union_vertices.vertex_set
        }

    def closing(resource: Any, side: Side) -> Any:
        if not pipeline_has_pass_through_router(resource.pipeline):
            return resource
        side_ingestion = sides[side].ingestion_model
        side_schema = sides[side].graph_schema
        own = (
            next((r for r in side_ingestion.resources if r.name == resource.name), None)
            if side_ingestion is not None
            else None
        )
        if own is None or side_schema is None:
            return resource
        vocabulary = frozenset(side_schema.core_schema.vertex_config.vertex_set)
        if vocabulary == union_classes and _alike(own, resource):
            return resource
        return revised(
            resource,
            pipeline=close_routers_in_pipeline(
                resource.pipeline,
                vocabulary,
                declared_properties=declared,
                pass_through=pass_through_classes(list(own.pipeline), vocabulary),
            ),
        )

    return closing


def _pin_member_references(
    manifest: GraphManifest,
    index: ClusterIndex,
    sides: Mapping[str, GraphManifest],
    demoted: Mapping[tuple[Side, str], str],
    rekeyed: Collection[str],
) -> list[PinnedReference]:
    """Point each reference to a re-keyed member at that member's demoted key.

    A resource that only *references* a member -- every step producing the
    merged class only looks it up (``lookup_only`` on a vertex step or a
    router), the edge-only source shape -- carries the member's own key and
    nothing of the merged identity. Left on the primary, its edges would look
    the endpoint up by a key its rows cannot compute and resolve nothing. Its
    edge steps are rewritten to select the secondary the member's key was
    demoted to, which is what the key it carries still finds; an endpoint a
    router role fills is pinned for the merged class only.

    A router produces every member of its side, so a resource may reference
    several; that is one reference when their keys were demoted to the same
    secondary, and refused when they were not. A resource that upserts the
    class is not touched here, nor one that finds it by a secondary identity
    (``find``): its edges follow that selector. Nor is a reference to a member that kept its
    key as the primary, or whose key was not demoted (``retire: keep``) -- the
    latter is logged, since its edges will not resolve.
    """
    ingestion = manifest.ingestion_model
    schema = manifest.graph_schema
    if ingestion is None or schema is None or not rekeyed:
        return []
    union_vertices = schema.core_schema.vertex_config.vertex_set

    pinned: list[PinnedReference] = []
    selectors_by_resource: dict[str, dict[str, str]] = {}
    for resource in ingestion.resources:
        for cluster in index.vertices:
            if cluster.into not in rekeyed:
                continue
            steps = steps_producing(
                resource.pipeline, cluster.into, known_vertices=union_vertices
            )
            if (
                not steps
                or not all(step_looks_up(step, cluster.into) for step in steps)
                or any(
                    step_finds(step, cluster.into, known_vertices=union_vertices)
                    is not None
                    for step in steps
                )
            ):
                continue
            origin = _members_produced(resource.name, cluster, sides)
            if origin is None or not origin[1]:
                continue
            side, members = origin
            keys = {demoted.get((side, member)) for member in members}
            named = sorted(key for key in keys if key is not None)
            if len(named) > 1:
                raise MergeIdentityError(
                    f"merge_manifests: resource {resource.name!r} references "
                    f"{side} members {members} of {cluster.into!r}, whose keys were "
                    f"demoted to different secondary identities {named}; its edges "
                    "cannot be pointed at one of them. Put the members in one "
                    "key space (`key_spaces`), or reference each member "
                    "from its own resource.",
                    check="ambiguous-reference",
                    subjects=(
                        subject("merged", cluster.into),
                        *(subject(side, member) for member in members),
                    ),
                )
            if None in keys:
                if cluster.declaration.retire == "keep":
                    logger.warning(
                        "merge_manifests: resource %r references %s:%s by its "
                        "pre-merge key, which `retire: keep` did not demote; its "
                        "edges to %r will not resolve",
                        resource.name,
                        side,
                        ", ".join(members),
                        cluster.into,
                    )
                continue
            selectors_by_resource.setdefault(resource.name, {})[cluster.into] = named[0]
            pinned.append(
                PinnedReference(
                    resource=resource.name,
                    vertex=cluster.into,
                    side=side,
                    members=tuple(members),
                    key=named[0],
                )
            )

    from .rewrite import rewrite_endpoint_selectors_in_pipeline

    def _pinning(selectors: dict[str, str]) -> PipelineRewrite:
        return lambda pipeline: rewrite_endpoint_selectors_in_pipeline(
            pipeline, selectors
        )

    _rebuild_pipelines(
        manifest,
        {
            resource: _pinning(selectors)
            for resource, selectors in selectors_by_resource.items()
        },
    )
    return pinned


#: Separator :func:`_fold_name` joins two differing labels with.
_NAME_FOLD_SEP = "+"


def _fold_name(left: str | None, right: str | None) -> str | None:
    """The shared name when the two sides agree, ``left+right`` when they differ.

    The fold is flat: a side that is itself a fold contributes its parts, and
    a part already present is not repeated, so re-merging a source into a
    union keeps the union's name (``a+b`` with ``a`` stays ``a+b``) instead of
    growing on every round. The result is a label, not an identifier -- the
    namespace it deploys into is derived by
    :meth:`~graflo.architecture.schema.document.Schema.effective_namespace`.
    """
    if not (left and right) or left == right:
        return left or right
    parts: list[str] = []
    for part in (*left.split(_NAME_FOLD_SEP), *right.split(_NAME_FOLD_SEP)):
        if part not in parts:
            parts.append(part)
    return _NAME_FOLD_SEP.join(parts)


def _fold_version(left: str | None, right: str | None) -> str | None:
    """The higher of the two sides' versions, by ``MAJOR.MINOR.PATCH``.

    The merged schema supersedes both inputs, so the base a bump starts from
    is whichever side is further along; taking the left's alone would version
    a merge with a ``3.0.0`` right side below that side. Ties and unparsable
    versions keep the left's.
    """
    if left is None or right is None:
        return left if right is None else right
    left_key, right_key = semver_core(left), semver_core(right)
    if left_key is not None and right_key is not None and right_key > left_key:
        return right
    return left


def _merge_naming(
    left: NamingConvention | None, right: NamingConvention | None
) -> NamingConvention | None:
    """Keep a declared convention only while both sides declare the same one.

    Unlike the other descriptive blocks this one has consequences —
    :meth:`NamingConvention.rename_map` is computed from it — so asserting the
    left side's style over a union that also contains the right side's names
    would be a false claim about identifiers that are demonstrably not in it.
    Two conventions merge to no declared convention.
    """
    if left is None or right is None:
        source = left if right is None else right
        return source.model_copy(deep=True) if source is not None else None
    return left.model_copy(deep=True) if left == right else None


def _merge_graph_metadata(left: GraphMetadata, right: GraphMetadata) -> GraphMetadata:
    """Fold both sides' schema metadata into the merged schema's.

    Every descriptive field is folded rather than inherited from the left: the
    merged schema contains both sides' types, so describing it with only one
    side's prose, anchors and convention is wrong in the same way carrying only
    one side's vertices would be.

    ``version`` is the higher of the two (:func:`_fold_version`) because it is
    the base :func:`_bump_schema_version` bumps from. ``provenance`` is dropped because the merged schema is a new artifact
    with a new content address — stamping it is a commit point's job, not
    merge's.
    """
    return GraphMetadata(
        name=_fold_name(left.name, right.name) or left.name,
        version=_fold_version(left.version, right.version),
        description=fold_descriptions((left.description, right.description), "\n\n"),
        semantics=merge_semantics(left.semantics, right.semantics),
        naming=_merge_naming(left.naming, right.naming),
        base_iri=_merge_base_iri(left.base_iri, right.base_iri),
        namespaces=_merge_namespaces(left.namespaces, right.namespaces),
        provenance=None,
    )


def _merge_base_iri(left: str | None, right: str | None) -> str | None:
    """One side's minting namespace, or none when the two disagree.

    Like a disputed ``iri``: the merged schema mints in neither namespace alone,
    so electing the left one would be a false claim about the right side's
    types.
    """
    if left is None or right is None:
        return left if right is None else right
    return left if left == right else None


def _merge_namespaces(left: dict[str, str], right: dict[str, str]) -> dict[str, str]:
    """Both sides' prefixes; a prefix bound to two namespaces is refused.

    A prefix is how every CURIE in the schema is read, so silently keeping one
    binding would change the meaning of the other side's terms.
    """
    clashes = sorted(p for p in left.keys() & right.keys() if left[p] != right[p])
    if clashes:
        raise ValueError(
            "Conflicting namespace prefixes: "
            + ", ".join(f"{p!r} is {left[p]!r} vs {right[p]!r}" for p in clashes)
            + ". Rename the prefix on one side before merging."
        )
    return {**left, **right}


def _merge_manifest_metadata(
    left: ManifestMetadata | None, right: ManifestMetadata | None
) -> ManifestMetadata | None:
    """Fold both manifests' own name and description into the merged one.

    Manifest-level identity is separate from the schema's: a manifest carrying
    only bindings has no schema to borrow a name from. Provenance is dropped
    for the reason given in :func:`_merge_graph_metadata`, so a fold that would
    carry nothing but provenance yields no metadata block at all.
    """
    name = _fold_name(
        left.name if left else None,
        right.name if right else None,
    )
    description = fold_descriptions(
        (left.description if left else None, right.description if right else None),
        "\n\n",
    )
    if name is None and description is None:
        return None
    return ManifestMetadata(name=name, description=description)


def _merge_db_profiles(
    left: DatabaseProfile, right: DatabaseProfile
) -> DatabaseProfile:
    """Fold both sides' physical profile, electing neither.

    Every key is folded on its own terms. The single-valued ones
    (``db_flavor``, ``target_namespace``) refuse a declared disagreement rather
    than inheriting the left's, because both decide what DDL is emitted against
    which backend -- the merged manifest cannot target two.
    """
    data = left.to_dict(skip_defaults=False)
    right_data = right.to_dict(skip_defaults=False)

    data["db_flavor"] = _merge_declared_scalar(left, right, "db_flavor")
    data["target_namespace"] = _merge_declared_scalar(left, right, "target_namespace")

    vs = dict(data.get("vertex_storage_names") or {})
    for k, v in (right_data.get("vertex_storage_names") or {}).items():
        if k in vs and vs[k] != v:
            raise ValueError(
                f"merge_manifests: conflicting vertex_storage_names for {k!r}: "
                f"{vs[k]!r} vs {v!r}"
            )
        vs[k] = v
    data["vertex_storage_names"] = vs

    vpn = {k: dict(v) for k, v in left.vertex_property_names.items()}
    for vertex, names in right.vertex_property_names.items():
        folded = vpn.setdefault(vertex, {})
        for logical, physical in names.items():
            if folded.get(logical, physical) != physical:
                raise ValueError(
                    "merge_manifests: conflicting vertex_property_names for "
                    f"{vertex!r}.{logical!r}: {folded[logical]!r} vs {physical!r}"
                )
            folded[logical] = physical
    data["vertex_property_names"] = vpn

    vi = {k: list(v) for k, v in (left.vertex_indexes or {}).items()}
    for k, indexes in (right.vertex_indexes or {}).items():
        merged_indexes = vi.setdefault(k, [])
        for index in indexes:
            append_index(merged_indexes, index, owner=f"vertex {k!r}")
    data["vertex_indexes"] = {
        k: [ix.to_dict(skip_defaults=False) for ix in v] for k, v in vi.items()
    }

    edge_specs = list(data.get("edge_specs") or [])
    edge_specs.extend(list(right_data.get("edge_specs") or []))
    data["edge_specs"] = edge_specs
    data["native_inverses"] = sorted(
        set(left.native_inverses) | set(right.native_inverses)
    )

    defaults = union_default_property_values(
        left.default_property_values, right.default_property_values
    )
    data["default_property_values"] = (
        None if defaults is None else defaults.to_dict(skip_defaults=False)
    )

    return _revalidate_db_profile(DatabaseProfile.model_validate(data))


def _union_schema(
    left: Schema,
    right: Schema,
    index: ClusterIndex,
    member_keys: dict[tuple[Side, str], tuple[str, ...] | None],
    member_property_names: dict[tuple[Side, str], set[str]],
    semantics: RelationSemantics | None = None,
) -> tuple[Schema, set[str], set[str], dict[str, set[str]]]:
    """Assemble both schemas by name, merging at every name they share.

    *semantics*, when the canonical maps declare any, is the union's inverse
    table (:func:`resolve_relation_semantics`), replacing the union of the
    sides' tables.

    Both levels of the operation in one pass: the walk over names is the
    *union*, and ``merge_vertex_models`` / ``merge_edge_pair`` at a shared name
    is the *merge*. Cluster members have already arrived at their merged name
    by the time this runs, so a cluster reads here as an ordinary shared name.

    Returns the merged schema, the merged names whose ``identity`` is
    declared -- whose members' pre-merge keys :func:`_retire_member_keys`
    demotes once the manifest is complete -- and, among them, the ones with a
    derived branch, which :func:`_apply_derived_identities`
    lowers onto the assembled manifest. Last, per re-keyed name, the
    members' synthetic key fields the merged class no longer declares, whose
    references
    :func:`~graflo.architecture.evolution.laws.vertices.cascade_property_removal`
    drops from the assembled
    manifest.
    """
    left_vc = left.core_schema.vertex_config
    right_vc = right.core_schema.vertex_config
    left_by_name = {v.name: v for v in left_vc.vertices}
    right_by_name = {v.name: v for v in right_vc.vertices}

    out_vertices: list[Vertex] = []
    seen: set[str] = set()
    rekeyed: set[str] = set()
    derived: set[str] = set()
    stripped: dict[str, set[str]] = {}

    for cluster in index.vertices:
        name = cluster.into
        if name not in left_by_name or name not in right_by_name:
            missing_side = "left" if name not in left_by_name else "right"
            raise ValueError(
                f"merge_manifests: merged vertex {name!r} missing on "
                f"{missing_side} after alignment (left={list(cluster.left)!r}, "
                f"right={list(cluster.right)!r})"
            )
        declaration = cluster.declaration
        assert isinstance(declaration, VertexEquivalence)
        merged = merge_vertex_models(
            [left_by_name[name], right_by_name[name]],
            name,
            retype_remedy=MERGE_RETYPE_REMEDY,
            rekeyed=declaration.identity is not None,
        )
        identity, declared = _composed_identity(cluster, merged, member_keys)
        if declared:
            rekeyed.add(name)
            if declaration.has_derivation or isinstance(identity, IdentityFunnel):
                _check_digest_property_free(
                    cluster,
                    declaration.digest_property,
                    member_property_names,
                )
            if declaration.has_derivation:
                derived.add(name)
            else:
                _check_identity_coverage(cluster, identity, member_property_names)
        merged = _apply_composed_identity(
            merged,
            identity,
            declared=declared and not declaration.has_derivation,
            digest_property=declaration.digest_property,
        )
        if gone := (
            {*left_by_name[name].property_names, *right_by_name[name].property_names}
            - set(merged.property_names)
        ):
            stripped[name] = gone
        out_vertices.append(merged)
        seen.add(name)

    for v in left_vc.vertices:
        if v.name in seen:
            continue
        out_vertices.append(v)
        seen.add(v.name)

    for v in right_vc.vertices:
        if v.name in seen:
            if v.name in index.labels:
                continue  # a cluster member, merged above under its merged name
            # Anything else sharing a name with the union is a collision the
            # policy should have refused or prefixed. Skipping it would drop
            # its model silently.
            raise ValueError(
                f"merge_manifests: unreachable -- right vertex {v.name!r} "
                "shares a name with the union but no cluster merges it"
            )
        out_vertices.append(v)
        seen.add(v.name)

    force_types: dict[str, list] = dict(left_vc.force_types or {})
    for k, v in (right_vc.force_types or {}).items():
        if k in force_types and force_types[k] != v:
            raise ValueError(
                f"merge_manifests: conflicting force_types for vertex {k!r}"
            )
        force_types[k] = v

    by_id: dict[EdgeId, Edge] = {}
    for edge in list(left.core_schema.edge_config.edges) + list(
        right.core_schema.edge_config.edges
    ):
        eid = edge.edge_id
        if eid in by_id:
            by_id[eid] = merge_edge_pair(
                by_id[eid], edge, retype_remedy=MERGE_RETYPE_REMEDY
            )
        else:
            by_id[eid] = edge

    meta = _merge_graph_metadata(left.metadata, right.metadata)
    # A parent one side named by IRI may now be a vertex or edge of the union.
    out_vertices, merged_edges = localize_refs(
        meta, list(out_vertices), list(by_id.values())
    )

    db_profile = _merge_db_profiles(left.db_profile, right.db_profile)
    if semantics is None:
        inverses, symmetric = union_inverses(
            left.core_schema.edge_config, right.core_schema.edge_config
        )
    else:
        inverses, symmetric = list(semantics.inverses), list(semantics.symmetric)
        merged_edges = _undirect(merged_edges, semantics.undirected)

    schema = Schema(
        metadata=meta,
        core_schema=CoreSchema(
            vertex_config=VertexConfig(vertices=out_vertices, force_types=force_types),
            edge_config=EdgeConfig(
                edges=merged_edges,
                inverses=inverses,
                symmetric=symmetric,
            ),
        ),
        db_profile=db_profile,
    )
    return schema, rekeyed, derived, stripped


def _undirect(edges: list[Edge], relations: Collection[str]) -> list[Edge]:
    """*edges* with those of *relations* made undirected (a forced symmetric)."""
    return [
        edge.model_copy(update={"directed": False})
        if edge.relation in relations and edge.directed
        else edge
        for edge in edges
    ]


def _with_semantics(schema: Schema, semantics: RelationSemantics) -> Schema:
    """A one-sided union carrying the vocabulary's relation semantics."""
    config = schema.core_schema.edge_config
    schema.core_schema.edge_config = EdgeConfig(
        edges=_undirect(list(config.edges), semantics.undirected),
        inverses=list(semantics.inverses),
        symmetric=list(semantics.symmetric),
    )
    return schema


def _union_transforms(
    left: IngestionModel | None, right: IngestionModel | None
) -> list:
    left_t = list(left.transforms) if left is not None else []
    right_t = list(right.transforms) if right is not None else []
    by_name: dict[str, Any] = {}
    out: list = []
    for t in left_t + right_t:
        name = t.name
        if name is None:
            out.append(t)
            continue
        if name in by_name:
            existing = by_name[name]
            if existing.to_dict(skip_defaults=False) != t.to_dict(skip_defaults=False):
                raise ValueError(
                    f"merge_manifests: incompatible transform definitions for {name!r}"
                )
            continue
        by_name[name] = t
        out.append(t)
    return out


def _writes(manifest: GraphManifest) -> dict[tuple[str, str | None], str]:
    """What each writer of a maintained *manifest* writes: (class, property) -> writer.

    A root's group property is keyed by its type and the property; a member
    edge or an edge root by ``source-relation-target`` and ``None``.
    """
    if manifest.ingestion_model is None:
        return {}
    out: dict[tuple[str, str | None], str] = {}
    model = manifest.ingestion_model
    writers = [(r.name, r.aggregate) for r in model.resources] + [
        (w.name, w.aggregate) for w in model.container_writers
    ]
    for name, block in writers:
        if block is None:
            continue
        for root in block.vertex_roots:
            for prop in root.properties:
                out[root.type, prop] = name
        edge_ids = [e.edge_id for e in block.edges] + [
            r.edge_id for r in block.edge_roots
        ]
        for source, target, relation in edge_ids:
            out[f"{source}-{relation or ''}-{target}", None] = name
    return out


def _refuse_two_writers(left: GraphManifest, right: GraphManifest) -> None:
    """Refuse an element a resource on each side writes, unless it is one resource kept once.

    Raises:
        MergeAggregateError: Naming the first such element and both resources.
    """
    left_writes = _writes(left)
    for (name, attr), writer in sorted(
        _writes(right).items(), key=lambda item: (item[0][0], item[0][1] or "")
    ):
        held = left_writes.get((name, attr))
        if held is None or held == writer:
            continue
        element = name if attr is None else f"{name}.{attr}"
        raise MergeAggregateError(
            f"merge_manifests: {element} is written by {held!r} on the left and "
            f"by {writer!r} on the right; one element has one writer, so drop it "
            "from one side's resource before merging",
            check="two-writers",
            subjects=(subject("left", name, attr), subject("right", name, attr)),
        )


def _concat_ingestion(
    left: IngestionModel | None,
    right: IngestionModel | None,
    routed: Callable[[Any, Side], Any] = lambda resource, _side: resource,
) -> IngestionModel | None:
    """Concatenate both resource lists; union the transform registries by name.

    Colliding resource names were already resolved by
    ``_apply_right_resource_policy`` before the relabel; a name still on both
    sides is one ``union_right`` left for here. It is kept once when the two
    resources are alike as *routed* leaves each (its side's routers closed),
    and refused when not. ``transforms`` is a real by-name union -- see
    ``_union_transforms``.
    """
    if left is None and right is None:
        return None
    if left is None:
        return right.model_copy(deep=True) if right is not None else None
    if right is None:
        return left.model_copy(deep=True)

    left_by_name = {r.name: r for r in left.resources}
    differing = sorted(
        r.name
        for r in right.resources
        if r.name in left_by_name
        and not _alike(routed(left_by_name[r.name], "left"), routed(r, "right"))
    )
    if differing:
        raise ValueError(
            f"merge_manifests: resource name collision on {differing!r}: the two "
            "sides' resources differ once their types are merged; rename one with "
            "`renames.<side>.resources`, or set name_conflict='prefix_right'"
        )
    resources = list(left.resources) + [
        r for r in right.resources if r.name not in left_by_name
    ]
    transforms = _union_transforms(left, right)
    writers = _union_container_writers(left, right)
    # The model-level write policy follows the left manifest, as merge treats
    # it as the base being extended.
    endpoints_on_ambiguous = left.endpoints_on_ambiguous
    return IngestionModel.model_validate(
        {
            "endpoints_on_ambiguous": endpoints_on_ambiguous,
            "resources": [r.to_dict(skip_defaults=False) for r in resources],
            "transforms": [t.to_dict(skip_defaults=False) for t in transforms],
            "container_writers": [w.to_dict(skip_defaults=False) for w in writers],
        }
    )


def _union_container_writers(left: IngestionModel, right: IngestionModel) -> list[Any]:
    """Both sides' container writers by name; one name on both sides must be alike."""
    held = {w.name: w for w in left.container_writers}
    out = list(left.container_writers)
    for writer in right.container_writers:
        same = held.get(writer.name)
        if same is None:
            out.append(writer)
        elif canonical_payload(same) != canonical_payload(writer):
            raise ValueError(
                f"merge_manifests: container writer {writer.name!r} differs between "
                "the two sides; rename one or align their blocks"
            )
    return out


def _connector_name(connector: Any) -> str | None:
    if isinstance(connector, dict):
        name = connector.get("name")
        return name if isinstance(name, str) else None
    name = getattr(connector, "name", None)
    return name if isinstance(name, str) else None


def _rename_connectors(
    data: dict[str, Any], renames: Mapping[str, str], *, side: str
) -> dict[str, Any]:
    """Bindings *data* with connectors renamed and every reference following.

    A reference is a ``resource_connector`` or ``connector_connection`` entry,
    or an API connector's ``parent``. Every source must name a connector of
    the side.
    """
    effective = {old: new for old, new in renames.items() if old != new}
    if not effective:
        return data
    connectors = [dict(c) for c in data.get("connectors") or []]
    missing = sorted(set(effective) - {_connector_name(c) for c in connectors})
    if missing:
        raise ValueError(
            f"merge_manifests: renames.{side}.connectors names no {side} "
            f"connector: {missing}"
        )
    for connector in connectors:
        name = connector.get("name")
        if name in effective:
            connector["name"] = effective[name]
        parent = connector.get("parent")
        if isinstance(parent, dict) and parent.get("connector") in effective:
            connector["parent"] = {
                **parent,
                "connector": effective[parent["connector"]],
            }
    out = {**data, "connectors": connectors}
    for key in ("resource_connector", "connector_connection"):
        out[key] = [
            {**entry, "connector": effective[entry["connector"]]}
            if entry.get("connector") in effective
            else dict(entry)
            for entry in data.get(key) or []
        ]
    return out


def _union_bindings(
    left: Bindings | None,
    right: Bindings | None,
    *,
    name_conflict: Literal["error", "prefix_right", "union_right"],
    renames: MergeRenames,
) -> Bindings | None:
    """Assemble both bindings registries by name, renaming right-side collisions.

    Each side's ``renames.<side>.connectors`` are applied first. Connectors are
    *addresses*, not concepts, so they collide only on an exact name; under
    ``union_right`` a connector both sides carry alike is kept once, and one
    that differs is refused. A renamed connector, declared or by collision, is
    propagated into the references that name it. An entry both sides carry
    alike (a template, a wiring row) is kept once.
    """
    if left is None and right is None:
        return None
    left_data = _rename_connectors(
        left.to_dict(skip_defaults=False) if left is not None else {},
        renames.left.connectors,
        side="left",
    )
    right_data = _rename_connectors(
        right.to_dict(skip_defaults=False) if right is not None else {},
        renames.right.connectors,
        side="right",
    )
    if left is None:
        return Bindings.model_validate(right_data)
    if right is None:
        return Bindings.model_validate(left_data)

    left_names = {
        n for c in left_data.get("connectors") or [] if (n := _connector_name(c))
    }
    right_names = [
        n for c in right_data.get("connectors") or [] if (n := _connector_name(c))
    ]
    # Connectors are addresses, like resources: the same exact-match policy,
    # the same ordinal disambiguation, and ``union_right`` keeps only alike ones.
    left_by_name = {
        n: c
        for c in Bindings.model_validate(left_data).connectors
        if (n := _connector_name(c)) is not None
    }
    right_by_name = {
        n: c
        for c in Bindings.model_validate(right_data).connectors
        if (n := _connector_name(c)) is not None
    }
    collisions = _resolve_name_collisions(
        left_names,
        right_names,
        name_conflict=name_conflict,
        kind="connector",
        hint="rename one with `renames.<side>.connectors`",
        alike=lambda name: (
            name in left_by_name
            and name in right_by_name
            and _alike(left_by_name[name], right_by_name[name])
        ),
    )
    right_data = _rename_connectors(right_data, collisions, side="right")

    def joined(key: str) -> list[Any]:
        out = list(left_data.get(key) or [])
        return out + [entry for entry in right_data.get(key) or [] if entry not in out]

    kept = {_connector_name(c) for c in left_data.get("connectors") or []}
    merged = {
        "connector_templates": joined("connector_templates"),
        "conn_proxy": left_data.get("conn_proxy") or right_data.get("conn_proxy"),
        "connectors": list(left_data.get("connectors") or [])
        + [
            c
            for c in right_data.get("connectors") or []
            if _connector_name(c) not in kept
        ],
        "resource_connector": joined("resource_connector"),
        "connector_connection": joined("connector_connection"),
    }
    return Bindings.model_validate(merged)


def _alike(left: Any, right: Any) -> bool:
    """Whether two models of one name are the same in canonical form."""
    return canonical_payload(left) == canonical_payload(right)


def _coerce_side_maps(
    canonical_maps: Sequence[tuple[Side, CanonicalMap]],
) -> list[tuple[Side, CanonicalMap]]:
    coerced: list[tuple[Side, CanonicalMap]] = []
    for entry in canonical_maps:
        if (
            isinstance(entry, tuple)
            and len(entry) == 2
            and entry[0] in ("left", "right")
            and isinstance(entry[1], CanonicalMap)
        ):
            coerced.append(entry)
            continue
        raise TypeError(
            "merge_manifests: canonical_maps entries must be (side, "
            f"CanonicalMap) pairs with side in ('left', 'right'); got {entry!r}"
        )
    return coerced


def merge_manifests(
    left: GraphManifest,
    right: GraphManifest,
    op: MergeManifestsOp,
    *,
    bump_version: bool | Literal["minor"] = "minor",
    finish_init: bool = True,
    strict_references: bool = True,
    canonical_maps: Sequence[tuple[Side, CanonicalMap]] = (),
) -> GraphManifest:
    """Return a new manifest that is the deterministic merge of *left* and *right*.

    The declared clusters (each a :class:`~graflo.architecture.evolution.ops.VertexEquivalence`
    or :class:`~graflo.architecture.evolution.ops.RelationEquivalence`, possibly
    n-ary) and ``op.canonical_maps`` are resolved together into one composite
    :class:`~graflo.architecture.evolution.ops.CanonicalizeOp` per side
    (see :func:`~graflo.architecture.evolution.canonical.resolve_clusters`),
    applied to that side in one step, before the two sides are unioned by
    name. Does not invent semantic matches: a name both sides carry and no
    cluster merges is refused under ``name_conflict="error"`` (naming the
    equivalences to declare), synthesized into a 1-1 cluster under
    ``union_right`` so it reconciles exactly as a declared one, and kept apart
    under ``prefix_right``.

    A vertex equivalence whose ``identity`` has a derived branch further
    rewrites the merged union with the fundamental ops that
    identity lowers to (see
    :func:`~graflo.architecture.evolution.alignment.identity_to_ops`);
    member-keyed sources are resolved against the sides as handed in.
    *canonical_maps* — ``(side, CanonicalMap)`` pairs — are folded into
    ``op.canonical_maps``; putting the maps on the op itself keeps the whole
    recipe in one document.
    """
    manifest, _report = _merge_manifests(
        left,
        right,
        op,
        bump_version=bump_version,
        finish_init=finish_init,
        strict_references=strict_references,
        canonical_maps=canonical_maps,
    )
    return manifest


def merge_manifests_with_report(
    left: GraphManifest,
    right: GraphManifest,
    op: MergeManifestsOp,
    *,
    bump_version: bool | Literal["minor"] = "minor",
    finish_init: bool = True,
    strict_references: bool = True,
    canonical_maps: Sequence[tuple[Side, CanonicalMap]] = (),
) -> tuple[GraphManifest, MergeReport]:
    """:func:`merge_manifests`, and the :class:`MergeReport` of what it did.

    The report lists the key owners, the resources attached by their own key,
    the references pinned to a demoted key, the shared key spaces, the
    demoted keys and any resource order constraint a cycle left unmet.
    """
    return _merge_manifests(
        left,
        right,
        op,
        bump_version=bump_version,
        finish_init=finish_init,
        strict_references=strict_references,
        canonical_maps=canonical_maps,
    )


def _merge_manifests(
    left: GraphManifest,
    right: GraphManifest,
    op: MergeManifestsOp,
    *,
    bump_version: bool | Literal["minor"] = "minor",
    finish_init: bool = True,
    strict_references: bool = True,
    canonical_maps: Sequence[tuple[Side, CanonicalMap]] = (),
) -> tuple[GraphManifest, MergeReport]:
    """:func:`merge_manifests`, and what it did to the sources on the way."""
    if not isinstance(op, MergeManifestsOp):
        raise TypeError(f"merge_manifests expects MergeManifestsOp, got {type(op)!r}")
    if left.maintained != right.maintained:
        plain = "right" if left.maintained else "left"
        raise MergeAggregateError(
            f"merge_manifests: the {plain} manifest is plain and the other is "
            "maintained; lift the aggregate aspect on it before merging",
            check="maintained-disagreement",
            subjects=(plain,),
        )
    maps = _coerce_side_maps(canonical_maps)

    out_left = left.model_copy(deep=True)
    out_right = right.model_copy(deep=True)

    left_schema = _schema_of(out_left)
    right_schema = _schema_of(out_right)
    if op.target_namespace is not None:
        # The op's choice supersedes both sides' declarations, so a
        # disagreement between them is resolved rather than refused.
        for schema in (left_schema, right_schema):
            if schema is not None:
                schema.db_profile.target_namespace = None
    for side, schema in (("left", left_schema), ("right", right_schema)):
        if schema is None:
            logger.info(
                "merge_manifests: %s manifest carries no schema block; "
                "the merged schema comes from the other side alone",
                side,
            )

    # Every naming problem at once, as one MergeNamingError.
    resolution = resolve_clusters(
        op, left=out_left, right=out_right, canonical_maps=maps
    )
    index = resolution.index
    side_maps = resolution.side_maps
    # An origin names demoted keys: refuse one
    # that cannot before anything is renamed by it.
    refusals = [
        *origin_refusals(op, {"left": out_left, "right": out_right}, resolution),
        *key_space_refusals(resolution, {"left": out_left, "right": out_right}),
        *demoted_key_refusals(resolution, {"left": out_left, "right": out_right}),
        *identifier_refusals(resolution, {"left": out_left, "right": out_right}),
    ]
    if refusals:
        raise refusals[0]

    # Declared merged types, lowered onto each side's own names, and every
    # clash no declaration settles -- both conflict points (one side's fold,
    # the union) at once, before either runs.
    union_names = UnionNames.of(
        {"left": out_left, "right": out_right},
        side_maps,
        index=index,
        name_conflict=op.name_conflict,
    )
    retypes = property_type_ops(
        op.property_types, {"left": out_left, "right": out_right}, union_names
    )
    clash = property_type_clashes(
        op.property_types, {"left": out_left, "right": out_right}, union_names
    )
    if clash is not None:
        raise clash

    # A merged type re-numbers unnamed secondaries; name each one a step
    # refers to by its member first, so the step keeps its field set.
    for side, side_manifest in (("left", out_left), ("right", out_right)):
        name_referenced_positional_secondaries(
            side_manifest,
            {member for cluster in index.vertices for member in cluster.members(side)},
        )

    member_keys, member_property_names = _capture_all_member_state(
        index, left_schema, right_schema, side_maps
    )
    member_identity = _member_identity_properties(
        index, left_schema, right_schema, side_maps, resolution.demoted_keys
    )

    _apply_resource_renames(out_left, op.renames.left.resources)
    left_resource_names: set[str] = set()
    if out_left.ingestion_model is not None:
        left_resource_names = {r.name for r in out_left.ingestion_model.resources}
    _apply_right_resource_policy(out_right, op, left_resource_names)

    # The sides as the derived identities see them: resources carry the names
    # the union will use, and every cluster member still exists as its own
    # class. The per-side lowering below merges the members in place, after
    # which no manifest can say which router key produced which member.
    sides = {
        "left": out_left.model_copy(deep=True),
        "right": out_right.model_copy(deep=True),
    }

    for manifest, side in ((out_left, "left"), (out_right, "right")):
        apply_manifest_ops_inplace(
            manifest, [*retypes[side], *canonicalize_ops(side_maps[side])]
        )

    _apply_right_schema_collision_policy(out_left, out_right, op, index)

    # Three-way, deliberately: a fabricated empty Schema would not be neutral.
    # Its `DatabaseProfile` declares nothing, but it would still fold a
    # fabricated label into the merged name, and a side that declared the
    # default flavor could not be told from one that never spoke.
    post_left = _schema_of(out_left)
    post_right = _schema_of(out_right)
    semantics = resolve_relation_semantics(
        resolution.declared,
        {"left": post_left, "right": post_right},
        accept=op.accept,
    )
    rekeyed: set[str] = set()
    derived: set[str] = set()
    stripped: dict[str, set[str]] = {}
    composed_schema: Schema | None
    if post_left is not None and post_right is not None:
        composed_schema, rekeyed, derived, stripped = _union_schema(
            post_left,
            post_right,
            index,
            member_keys,
            member_property_names,
            semantics,
        )
    elif post_left is not None:
        composed_schema = post_left.model_copy(deep=True)
    elif post_right is not None:
        composed_schema = post_right.model_copy(deep=True)
    else:
        composed_schema = None
    if (
        semantics is not None
        and composed_schema is not None
        and (post_left is None or post_right is None)
    ):
        composed_schema = _with_semantics(composed_schema, semantics)
    if composed_schema is not None:
        _assert_no_canonical_split(composed_schema)
    if left.maintained:
        _refuse_two_writers(out_left, out_right)
    composed_ingestion = _concat_ingestion(
        out_left.ingestion_model,
        out_right.ingestion_model,
        _side_router_closing(composed_schema, sides)
        if op.router_scope == "side"
        else lambda resource, _side: resource,
    )
    composed_bindings = _union_bindings(
        out_left.bindings,
        out_right.bindings,
        name_conflict=op.name_conflict,
        renames=op.renames,
    )

    result = GraphManifest(
        graph_schema=composed_schema,
        ingestion_model=composed_ingestion,
        bindings=composed_bindings,
        metadata=_merge_manifest_metadata(left.metadata, right.metadata),
        maintained=left.maintained,
    )
    _bump_schema_version(result, bump_version)
    if stripped:
        from .laws.vertices import cascade_property_removal

        cascade_property_removal(result, stripped)

    plans: list[tuple[Cluster, IdentityPlan]] = []
    if derived:
        result, plans = _apply_derived_identities(
            result,
            index=index,
            derived=derived,
            sides=sides,
            side_maps=side_maps,
            member_identity=member_identity,
            canonical_maps=[
                ("left", resolution.declared.left),
                ("right", resolution.declared.right),
            ],
            finish_init=False,
            strict_references=strict_references,
        )

    # Every re-keyed class now has its final identity: demote the members'
    # pre-merge keys against it, then point the resources that only reference
    # a member at the key they still carry.
    demoted = _retire_member_keys(
        result,
        index,
        member_keys,
        rekeyed,
        resolution.demoted_keys,
        resolution.origins,
        resolution.key_spaces,
    )
    shared_key_spaces = _shared_key_spaces(index, demoted)
    # Owners are read before any resource is attached: attaching marks only
    # resources no derived branch names, so the two never overlap.
    owners = _key_owners(result, plans, sides)
    attached = _attach_uncovered_producers(
        result, plans, sides, demoted, member_property_names
    )
    references = _pin_member_references(result, index, sides, demoted, rekeyed)
    if op.router_scope == "side":
        _close_side_routers(result, sides)
    # Last among the pipeline rewrites: the order is read from the steps as
    # attached, pinned and closed.
    order_cycles = _order_after_merge(
        result,
        owners,
        attached,
        [
            [r.name for r in side.ingestion_model.resources]
            for side in sides.values()
            if side.ingestion_model is not None
        ],
    )

    _apply_merge_naming(result, op)

    if finish_init:
        result.finish_init(
            strict_references=strict_references,
        )
    demotions = [
        DemotedKey(
            vertex=cluster.into,
            side=side,
            member=member,
            fields=tuple(member_keys.get((side, member)) or ()),
            secondary=demoted[(side, member)],
            branches=_completable_branches(
                result,
                cluster,
                side,
                member,
                member_keys.get((side, member)) or (),
                member_property_names.get((side, member), set()),
                sides,
            ),
        )
        for cluster in index.vertices
        for side in ("left", "right")
        for member in cluster.members(side)
        if (side, member) in demoted
    ]
    return result, MergeReport(
        demoted=demotions,
        owners=owners,
        attached=attached,
        references=references,
        shared_key_spaces=shared_key_spaces,
        order_cycles=order_cycles,
    )


def _completable_branches(
    manifest: GraphManifest,
    cluster: Cluster,
    side: Side,
    member: str,
    key: Sequence[str],
    carried: Collection[str],
    sides: Mapping[str, GraphManifest],
) -> tuple[str, ...]:
    """Funnel branches a member's records can complete, up to its own key's.

    A branch is completable when each field it requires is one the member
    carries, one of its own fallback branches, or one a derived branch adds
    *for this member*:
    some resource producing it has an entry for the branch that applies to it.
    The walk stops at the branch over the member's own key: a record carrying
    the key always completes it, so nothing after it is reachable.
    """
    schema = manifest.graph_schema
    if (
        schema is None
        or cluster.into not in schema.core_schema.vertex_config.vertex_set
    ):
        return ()
    funnel = schema.core_schema.vertex_config[cluster.into].identity_funnel
    if funnel is None:
        return ()
    declaration = cluster.declaration
    derived: set[str] = set()
    if isinstance(declaration, VertexEquivalence):
        stepped: list[DerivedKey] = [*declaration.derivations()]
        derived = {
            branch.name
            for branch in stepped
            if _branch_reaches(branch, cluster, side, member, sides)
        }
    reachable = set(carried) | derived
    out: list[str] = []
    for branch in funnel.branches:
        required = set(branch.required_fields)
        if required <= reachable:
            out.append(branch.id)
        if required == set(key):
            break
    return tuple(out)


def _branch_reaches(
    branch: DerivedKey,
    cluster: Cluster,
    side: Side,
    member: str,
    sides: Mapping[str, GraphManifest],
) -> bool:
    """Whether a resource producing *member* on *side* derives *branch* for it.

    An unkeyed entry applies to every member the resource produces; a
    member-keyed one only to the members it names, by own or canonical name.
    """
    for resource in branch.sources:
        produced = _members_produced(resource, cluster, sides)
        if produced is None or produced[0] != side or member not in produced[1]:
            continue
        keyed = branch.members_for(resource)
        if keyed is None or member in {cluster.resolved(side, k) for k in keyed}:
            return True
    return False


def _apply_merge_naming(manifest: GraphManifest, op: MergeManifestsOp) -> None:
    """Apply the op's explicit ``name`` / ``target_namespace`` to the merged manifest.

    ``name`` replaces the folded label on both the manifest and its schema.
    ``target_namespace`` is validated against the merged flavor here, at the
    merge, rather than at the first deploy that would reject it.
    """
    schema = manifest.graph_schema
    if op.name is not None:
        if manifest.metadata is None:
            manifest.metadata = ManifestMetadata(name=op.name)
        else:
            manifest.metadata.name = op.name
        if schema is not None:
            schema.metadata.name = op.name
    if op.target_namespace is not None:
        if schema is None:
            raise ValueError(
                "merge_manifests: target_namespace was given but neither side "
                "carries a schema to deploy"
            )
        validate_namespace(op.target_namespace, schema.db_profile.db_flavor)
        schema.db_profile.target_namespace = op.target_namespace


def _apply_derived_identities(
    manifest: GraphManifest,
    *,
    index: ClusterIndex,
    derived: Collection[str],
    sides: Mapping[str, GraphManifest],
    side_maps: SideMaps,
    member_identity: Mapping[str, set[str]],
    canonical_maps: Sequence[tuple[Side, CanonicalMap]],
    finish_init: bool,
    strict_references: bool,
) -> tuple[GraphManifest, list[tuple[Cluster, IdentityPlan]]]:
    """Lower each derived identity onto the union, and return the plans lowered.

    *sides* are the manifests as handed in, after the resource rename policy
    and before the per-side relabel: member-keyed sources resolve against
    them, since the relabel rewrites router ``type_map`` values to the
    merged name. Member keys are first re-keyed through the cluster, so a
    member may be keyed by its own name or its canonical one.
    """
    from .alignment import IdentityPlan, identity_to_ops, rekey_members
    from .apply import apply_evolution

    all_maps: list[CanonicalMap | CanonicalizeOp] = [cm for _side, cm in canonical_maps]
    all_maps.extend((side_maps.left, side_maps.right))
    out = manifest
    plans: list[tuple[Cluster, IdentityPlan]] = []
    for cluster in index.vertices:
        if cluster.into not in derived:
            continue
        declaration = cluster.declaration
        assert isinstance(declaration, VertexEquivalence)
        assert declaration.identity is not None
        plan = rekey_members(
            IdentityPlan(
                vertex=cluster.into,
                branches=tuple(declaration.identity),
                at=dict(declaration.derive_at),
                digest_property=declaration.digest_property,
                derive=tuple(declaration.derived_keys()),
            ),
            sides=sides,
            resolve=cluster.resolved,
        )
        ops = identity_to_ops(
            plan,
            manifest=out,
            canonical_maps=all_maps,
            sides=sides,
            cluster_members={"left": set(cluster.left), "right": set(cluster.right)},
            member_identity=member_identity.get(cluster.into),
            # Attached by their own key once the member keys are demoted:
            # see _attach_uncovered_producers.
            uncovered_producers="allow",
        )
        out = apply_evolution(
            out,
            ops,
            bump_version=False,
            finish_init=finish_init,
            strict_references=strict_references,
        )
        plans.append((cluster, plan))
    return out, plans
