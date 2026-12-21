"""The base class every refusal shares, and the registry of refusal kinds.

A refusal carries two structured fields beside its prose. ``check`` names the
rule that refused, as a stable id from :data:`REFUSAL_KINDS`, and ``subjects``
the names it is about, such as
:func:`~graflo.architecture.evolution.equivalence.subject` ids (``left:Firm``,
``left:Firm.firm_id``) or the vertex, relation and resource names an op
precondition names. Neither appears in the message, so a caller that only
reads ``str(exc)`` sees the same prose whatever the kind.

The two fields are what lets a caller classify a refusal without parsing its
prose: :mod:`graflo.architecture.evolution.preview` keys its finding kinds on
``check``, and a conformance run compares refusals by it.

Each kind has a :class:`RefusalRule`: the layer that raises it and its
remedies, that is whether the refusal can be lifted and how (:data:`Remedy`).
The kinds of finding the inverse-relation analysis reports have rules too
(:data:`INVERSE_FINDING_KINDS`), so ``review`` is answered by the same table.

This module sits at the bottom of the import order deliberately. The schema
layer raises refusals of its own, so the base cannot live beside the merge
machinery that consumes them.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, TypeGuard

#: Every refusal kind, by stable id. Ids are never reused or renamed; a
#: vertex/relation scope is carried by ``subjects``, not by the id.
RefusalKind = Literal[
    # ── op preconditions ─────────────────────────────────────────────────────
    "missing-block",
    "unknown-vertex",
    "unknown-edge",
    "unknown-relation",
    "unknown-property",
    "unknown-resource",
    "unknown-transform",
    "unknown-index",
    "unknown-secondary-identity",
    "unknown-inverse",
    "unknown-step",
    "already-exists",
    "name-collision",
    "identity-property",
    "still-referenced",
    "definition-conflict",
    "pipeline-conflict",
    "self-relation",
    "invalid-result",
    "not-applicable",
    "invalid-op",
    "unsuppressible-finding",
    # ── merge: declared names and maps ───────────────────────────────────────
    "cluster-overlap",
    "unknown-member",
    "unknown-key-member",
    "into-disagreement",
    "unnamed-cluster",
    "near-collision",
    "exact-collision",
    "canonical-split",
    "canonical-clash",
    "canonical-retarget",
    "joins-merged-class",
    "shared-into",
    "occupied-into",
    "double-home",
    "dangling-entry",
    "derive-at-disagreement",
    "ambiguous-reference",
    "property-disagreement",
    "property-rename-collision",
    "property-retarget",
    "observation-fusion",
    "semantics-conflict",
    "map-merge",
    "key-union",
    # ── merge: identity ─────────────────────────────────────────────────────
    "identity-disagreement",
    "identity-coverage",
    "identity-collision",
    "key-space",
    "identifier",
    "origin",
    "identity-mode-conflict",
    "identity-funnel-conflict",
    "secondary-identity-conflict",
    # ── merge: schema union ─────────────────────────────────────────────────
    "edge-type-disagreement",
    "property-type-conflict",
    "property-units-conflict",
    "property-type-declaration",
    "maintained-disagreement",
    "mark-disagreement",
    "two-writers",
    # ── query ────────────────────────────────────────────────────────────────
    "reserved-property",
    # ── write ────────────────────────────────────────────────────────────────
    "exclusive-conflict",
    "zone-relabel",
]

#: How a refusal of a kind is lifted, besides by giving up the operation:
#:
#: * ``fix``: only a change to the input lifts it;
#: * ``declare``: a settling declaration lifts it, such as an equivalence, its
#:   ``into`` or ``identity``, a rename, ``key_spaces`` or ``origins``;
#: * ``acknowledge``: an entry accepting a consequence of the operation lifts it;
#: * ``force``: an entry overriding a disagreement lifts it, where the instance
#:   permits it;
#: * ``review``: a finding a reviewer may silence by its id;
#: * ``policy``: a run policy, such as ``name_conflict``, chooses the result.
Remedy = Literal["fix", "declare", "acknowledge", "force", "review", "policy"]

#: The layer that raises a kind.
Layer = Literal[
    "op", "merge-names", "merge-identity", "schema-union", "query", "write", "inverse"
]


@dataclass(frozen=True)
class RefusalRule:
    """What a refusal or finding kind means and how it is lifted.

    ``remedies`` lists every way a refusal of the kind can be lifted, the usual
    one first; a site that raises it may offer fewer. ``("fix",)`` stands alone:
    a kind lifted any other way never lists it.
    """

    layer: Layer
    remedies: tuple[Remedy, ...]
    description: str


#: Every refusal kind: its layer, its remedies and one line on its meaning.
REFUSAL_KINDS: dict[RefusalKind, RefusalRule] = {
    "missing-block": RefusalRule(
        "op",
        ("fix",),
        "the op needs a manifest block (schema, ingestion model) that is absent",
    ),
    "unknown-vertex": RefusalRule(
        "op",
        ("fix",),
        "a vertex type the op names is not declared",
    ),
    "unknown-edge": RefusalRule(
        "op",
        ("fix",),
        "an edge (source, target, relation) the op names is not declared",
    ),
    "unknown-relation": RefusalRule(
        "op",
        ("fix",),
        "a relation the op names is not declared",
    ),
    "unknown-property": RefusalRule(
        "op",
        ("fix",),
        "a property the op names is not declared on its owner",
    ),
    "unknown-resource": RefusalRule(
        "op",
        ("fix",),
        "a resource the op names is not declared",
    ),
    "unknown-transform": RefusalRule(
        "op",
        ("fix",),
        "a transform a step uses is not registered",
    ),
    "unknown-index": RefusalRule(
        "op",
        ("fix",),
        "an index the op names is not declared",
    ),
    "unknown-secondary-identity": RefusalRule(
        "op",
        ("fix",),
        "a secondary identity the op names is not declared",
    ),
    "unknown-inverse": RefusalRule(
        "op",
        ("fix",),
        "a relation the op needs an inverse for has none declared",
    ),
    "unknown-step": RefusalRule(
        "op",
        ("fix",),
        "a pipeline path or step ref the op names does not resolve",
    ),
    "already-exists": RefusalRule(
        "op",
        ("fix",),
        "the op adds something the target already declares",
    ),
    "name-collision": RefusalRule(
        "op",
        ("fix",),
        "a rename or merge lands on a name that is already taken",
    ),
    "identity-property": RefusalRule(
        "op",
        ("fix",),
        "the op removes or retypes a property an identity uses",
    ),
    "still-referenced": RefusalRule(
        "op",
        ("fix",),
        "the op removes something the manifest still uses",
    ),
    "definition-conflict": RefusalRule(
        "op",
        ("fix",),
        "two definitions of one name disagree",
    ),
    "pipeline-conflict": RefusalRule(
        "op",
        ("fix",),
        "the rewrite leaves an ingestion pipeline ambiguous",
    ),
    "self-relation": RefusalRule(
        "op",
        ("acknowledge",),
        "the op turns an edge into a self-relation",
    ),
    "invalid-result": RefusalRule(
        "op",
        ("fix",),
        "the manifest the op produces fails validation",
    ),
    "not-applicable": RefusalRule(
        "op",
        ("fix",),
        "the op is well formed but the manifest's state forbids it",
    ),
    "invalid-op": RefusalRule("op", ("fix",), "the op is ill formed"),
    "unsuppressible-finding": RefusalRule(
        "op",
        ("fix",),
        "a reviewed list names a finding kind that cannot be silenced",
    ),
    "cluster-overlap": RefusalRule(
        "merge-names",
        ("fix",),
        "one name is a member of two declared clusters",
    ),
    "unknown-member": RefusalRule(
        "merge-names",
        ("fix",),
        "a declared cluster names a member its side does not declare",
    ),
    "unknown-key-member": RefusalRule(
        "merge-names",
        ("fix",),
        "a declared key names a property its member does not declare",
    ),
    "into-disagreement": RefusalRule(
        "merge-names",
        ("fix",),
        "declarations disagree on the name a cluster merges into",
    ),
    "unnamed-cluster": RefusalRule(
        "merge-names",
        ("declare",),
        "a cluster has no name to merge into",
    ),
    "near-collision": RefusalRule(
        "merge-names",
        ("declare", "policy"),
        "two names differ only in spelling and no declaration settles them",
    ),
    "exact-collision": RefusalRule(
        "merge-names",
        ("declare", "policy"),
        "a name both sides declare is merged by no equivalence",
    ),
    "canonical-split": RefusalRule(
        "merge-names",
        ("fix",),
        "one canonical name is reached by two unrelated names",
    ),
    "canonical-clash": RefusalRule(
        "merge-names",
        ("fix",),
        "a canonical map sends one name to two targets",
    ),
    "canonical-retarget": RefusalRule(
        "merge-names",
        ("fix",),
        "a canonical map moves a name that is also its target",
    ),
    "joins-merged-class": RefusalRule(
        "merge-names",
        ("declare",),
        "a name would join a class that is already merged",
    ),
    "shared-into": RefusalRule(
        "merge-names",
        ("declare",),
        "two clusters merge into the same name",
    ),
    "occupied-into": RefusalRule(
        "merge-names",
        ("declare",),
        "a cluster merges into a name the other side already uses",
    ),
    "double-home": RefusalRule(
        "merge-names",
        ("fix",),
        "one name is sent to two homes",
    ),
    "dangling-entry": RefusalRule(
        "merge-names",
        ("acknowledge",),
        "a declared map entry matches nothing",
    ),
    "derive-at-disagreement": RefusalRule(
        "merge-names",
        ("fix",),
        "declarations disagree on where a key is derived",
    ),
    "ambiguous-reference": RefusalRule(
        "merge-names",
        ("declare",),
        "a reference resolves to more than one name",
    ),
    "property-disagreement": RefusalRule(
        "merge-names",
        ("fix",),
        "merged properties disagree on their definition",
    ),
    "property-rename-collision": RefusalRule(
        "merge-names",
        ("fix",),
        "a property rename lands on an existing property",
    ),
    "property-retarget": RefusalRule(
        "merge-names",
        ("fix",),
        "a property map moves a property the canonical map placed",
    ),
    "observation-fusion": RefusalRule(
        "merge-names",
        ("acknowledge",),
        "the merge fuses observations of distinct entities",
    ),
    "semantics-conflict": RefusalRule(
        "merge-names",
        ("force",),
        "the canonical maps' relation semantics disagree with a side",
    ),
    "map-merge": RefusalRule(
        "merge-names",
        ("acknowledge",),
        "a canonical map sends several names to one, merging their types",
    ),
    "key-union": RefusalRule(
        "op",
        ("acknowledge",),
        "merged members key their records differently, so the merged type keys "
        "on the union of their keys",
    ),
    "identity-disagreement": RefusalRule(
        "merge-identity",
        ("declare",),
        "merged vertices disagree on their identity",
    ),
    "identity-coverage": RefusalRule(
        "merge-identity",
        ("declare",),
        "a merged identity does not cover every member's key",
    ),
    "identity-collision": RefusalRule(
        "merge-identity",
        ("declare",),
        "two distinct entities would get the same identity",
    ),
    "key-space": RefusalRule(
        "merge-identity",
        ("declare",),
        "merged keys come from different key spaces",
    ),
    "identifier": RefusalRule(
        "merge-identity",
        ("declare",),
        "a generated name is too long for the target",
    ),
    "origin": RefusalRule(
        "merge-identity",
        ("declare",),
        "merged entities come from origins that cannot be reconciled",
    ),
    "identity-mode-conflict": RefusalRule(
        "merge-identity",
        ("fix",),
        "merged vertices declare different identity modes",
    ),
    "identity-funnel-conflict": RefusalRule(
        "merge-identity",
        ("fix",),
        "merged vertices declare conflicting identity funnels",
    ),
    "secondary-identity-conflict": RefusalRule(
        "merge-identity",
        ("fix",),
        "merged vertices declare conflicting secondary identities",
    ),
    "edge-type-disagreement": RefusalRule(
        "schema-union",
        ("fix",),
        "merged edges disagree on what the edge is: its type, merge mode or parallel-edge keys",
    ),
    "property-type-conflict": RefusalRule(
        "schema-union",
        ("fix",),
        "merged properties declare different types",
    ),
    "property-units-conflict": RefusalRule(
        "schema-union",
        ("fix",),
        "merged properties declare different units",
    ),
    "property-type-declaration": RefusalRule(
        "schema-union",
        ("fix",),
        "a property type declaration names a property that does not exist",
    ),
    "maintained-disagreement": RefusalRule(
        "schema-union",
        ("fix",),
        "one merged manifest is maintained and the other is plain",
    ),
    "mark-disagreement": RefusalRule(
        "schema-union",
        ("fix",),
        "merged types disagree on member_of, derived or writer",
    ),
    "two-writers": RefusalRule(
        "schema-union",
        ("fix",),
        "a resource on each side writes one property group entry, member edge or edge root",
    ),
    "reserved-property": RefusalRule(
        "query", ("fix",), "a reserved property name is used"
    ),
    "exclusive-conflict": RefusalRule(
        "write",
        ("fix",),
        "an exclusive edge's source already holds another target",
    ),
    "zone-relabel": RefusalRule(
        "write",
        ("fix",),
        "an attached record would relabel a vertex another stamp labelled",
    ),
}

#: Every kind of finding the inverse-relation analysis reports. Not refusals:
#: a finding is reported, and only one whose rule says ``review`` may be
#: silenced by its id.
InverseFindingKind = Literal[
    "same-side-pair",
    "property-drift",
    "property-type-drift",
    "identity-drift",
    "partial-endpoint-pairs",
    "mixed-directed",
    "paired-on-undirected",
    "symmetric-on-directed",
    "undirected-not-symmetric",
    "reverse-unreadable",
    "unfed-inverse",
    "idle-emit-inverse",
    "double-fed",
    "orphan-inverse-step",
    "native-not-tigergraph",
    "native-no-edge",
    "native-symmetric",
    "native-undeclared",
    "native-both-sides",
    "native-collides-with-edges",
    "native-collides-with-vertex",
    "native-split-physical-names",
]


def _finding(remedy: Remedy, description: str) -> RefusalRule:
    return RefusalRule("inverse", (remedy,), description)


#: Every inverse-finding kind: whether a reviewer may silence it, and its meaning.
INVERSE_FINDING_KINDS: dict[InverseFindingKind, RefusalRule] = {
    "same-side-pair": _finding(
        "review", "two edges read a declared pair from the same side"
    ),
    "property-drift": _finding("review", "inverse edges declare different properties"),
    "property-type-drift": _finding(
        "fix", "inverse edges type the same property differently"
    ),
    "identity-drift": _finding("fix", "inverse edges declare different identity keys"),
    "partial-endpoint-pairs": _finding(
        "review", "a relation has inverse edges for some endpoint pairs, not all"
    ),
    "mixed-directed": _finding(
        "fix", "the edges of one relation disagree on `directed`"
    ),
    "paired-on-undirected": _finding(
        "fix", "a relation stored undirected has a declared inverse"
    ),
    "symmetric-on-directed": _finding(
        "review", "a relation declared symmetric is stored directed"
    ),
    "undirected-not-symmetric": _finding(
        "review", "a relation stored undirected is not declared symmetric"
    ),
    "reverse-unreadable": _finding(
        "review", "the backend cannot read a pair stored on one side in reverse"
    ),
    "unfed-inverse": _finding(
        "fix", "a resource writes a relation but not its materialized inverse"
    ),
    "idle-emit-inverse": _finding(
        "review", "a step sets emit_inverse but mirrors nothing"
    ),
    "double-fed": _finding(
        "review", "a resource writes an inverse edge both by mirroring and directly"
    ),
    "orphan-inverse-step": _finding(
        "fix", "a step writes only inverses that label no declared edge"
    ),
    "native-not-tigergraph": _finding(
        "fix", "a native inverse is declared for a backend other than TigerGraph"
    ),
    "native-no-edge": _finding(
        "fix", "a native inverse names a relation with no declared edge"
    ),
    "native-symmetric": _finding("fix", "a native inverse names a symmetric relation"),
    "native-undeclared": _finding(
        "fix", "a native inverse names a relation with no declared pair"
    ),
    "native-both-sides": _finding(
        "fix", "both relations of a pair are declared native"
    ),
    "native-collides-with-edges": _finding(
        "fix", "a native inverse's name is already a stored relation"
    ),
    "native-collides-with-vertex": _finding(
        "fix", "a native inverse's name is already a vertex type"
    ),
    "native-split-physical-names": _finding(
        "fix", "a native inverse's relation is stored under several names"
    ),
}


#: Both registries in one, for the lookups below.
_RULES: dict[RefusalKind | InverseFindingKind, RefusalRule] = {
    **REFUSAL_KINDS,
    **INVERSE_FINDING_KINDS,
}


def rule_of(kind: RefusalKind | InverseFindingKind) -> RefusalRule:
    """The rule of a refusal or inverse-finding *kind*."""
    return _RULES[kind]


def remedies_of(kind: RefusalKind | InverseFindingKind) -> tuple[Remedy, ...]:
    """How a refusal or finding of *kind* is lifted, the usual way first."""
    return _RULES[kind].remedies


def kinds_with(remedy: Remedy) -> frozenset[RefusalKind | InverseFindingKind]:
    """Every refusal and inverse-finding kind that *remedy* can lift."""
    return frozenset(kind for kind, rule in _RULES.items() if remedy in rule.remedies)


def is_refusal_kind(value: str) -> TypeGuard[RefusalKind]:
    """Whether *value* is a registered refusal kind."""
    return value in REFUSAL_KINDS


class Refusal(ValueError):
    """A declaration that an operation will not carry out.

    Subclasses name the layer that refused -- an op precondition, the cluster
    resolver, the canonical map, the schema union, the field fold. Deriving
    from :class:`ValueError` rather than replacing it keeps every existing
    ``except ValueError`` and ``pytest.raises(ValueError)`` working.
    """

    def __init__(
        self,
        message: str,
        *,
        check: RefusalKind | Literal[""] = "",
        subjects: tuple[str, ...] = (),
    ) -> None:
        super().__init__(message)
        self.check: RefusalKind | Literal[""] = check
        self.subjects = subjects


class OpRefusal(Refusal):
    """An evolution op whose precondition does not hold on the manifest."""

    def __init__(
        self, message: str, *, check: RefusalKind, subjects: tuple[str, ...] = ()
    ) -> None:
        super().__init__(message, check=check, subjects=subjects)


class WriteRefusal(Refusal):
    """Elements a write did not store because the stored graph forbids them."""

    def __init__(
        self, message: str, *, check: RefusalKind, subjects: tuple[str, ...] = ()
    ) -> None:
        super().__init__(message, check=check, subjects=subjects)
