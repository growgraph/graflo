"""Applying a relation vocabulary to one manifest, as one plan of primitive ops.

A :class:`~graflo.architecture.evolution.ops.CanonicalMap` is a vocabulary:
canonical names for classes, attributes and relations, and -- in those
canonical names -- which relations read one fact from its two ends
(``inverses``) and which are their own inverse (``symmetric``).
:func:`plan_relation_vocabulary` turns it into the ops that bring a manifest
into it, in the order graflo's rules require:

1. entries that match nothing are refused, or dropped with ``trim``;
2. names are relabeled (one ``canonicalize``);
3. pairs and symmetric relations are declared in the new names;
4. optionally, pairs are realized (stored) or withdrawn to declared only.

Like the inverse planners it applies nothing: the ops are the reviewable
artifact, a stored revision replays them without this module, and the plan is
checked against a copy of the manifest before it is returned.

Relation semantics never overwrite what a manifest already declares. A
disagreement is refused; naming the relation in a ``semantics-conflict``
entry of ``accept`` forces it where
forcing has one meaning (a manifest's other inverse declaration is retracted;
a relation the vocabulary calls symmetric gets undirected edges). A pair on a
relation stored undirected cannot be forced.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from typing import Literal

from pydantic import Field as PydanticField

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.profile.inverses import InverseReport, audit_inverses
from graflo.architecture.refusal import OpRefusal, Refusal, RefusalKind
from graflo.architecture.schema.edge import inverse_map
from graflo.architecture.schema.inverse_realization import (
    FindingsDelta,
    InverseFinding,
    check_reviewed,
    inverse_findings_delta,
)

from .apply import apply_manifest_ops_inplace
from .canonical import (
    DanglingEntry,
    SideNames,
    canonical_map_to_ops,
    dangling_entries,
    dangling_refusal,
    trim_canonical_map,
)
from .equivalence import Side
from .inverse_plan import (
    RealizeStrategy,
    Skipped,
    _summary,
    plan_realize_inverses,
    plan_withdraw_realization,
)
from .merge_semantics import SemanticsConflict, unsettled
from .ops import (
    CanonicalMap,
    DeclareEdgeInversesOp,
    EdgeSelector,
    ManifestOp,
    RetractEdgeInversesOp,
    SetEdgeDirectedOp,
)
from .ops.accept import (
    AcceptEntry,
    accepts,
    check_acceptable,
    forced,
    union_accepts,
)

__all__ = ["VocabularyPlan", "VocabularyRealize", "plan_relation_vocabulary"]

#: The refusal kinds ``plan_relation_vocabulary``'s ``accept`` may name.
_ACCEPTABLE: frozenset[RefusalKind] = frozenset(
    {"semantics-conflict", "dangling-entry"}
)

#: How declared pairs end up stored: a realization strategy, or ``declared`` to
#: withdraw any stored realization and keep the declaration only.
VocabularyRealize = RealizeStrategy | Literal["declared"]


class VocabularyPlan(ConfigBaseModel):
    """The ops that bring a manifest into a vocabulary, and what was left out."""

    ops: list[ManifestOp] = PydanticField(default_factory=list)
    trimmed: list[DanglingEntry] = PydanticField(
        default_factory=list,
        description="Vocabulary entries dropped because they match nothing.",
    )
    skipped: list[Skipped] = PydanticField(
        default_factory=list,
        description="Pairs the realization step left alone, with the reason.",
    )
    before: InverseReport = PydanticField(default_factory=InverseReport)
    after: InverseReport = PydanticField(
        default_factory=InverseReport,
        description="The audit of the manifest with the ops applied.",
    )
    findings: FindingsDelta = PydanticField(
        default_factory=FindingsDelta,
        description="Inverse findings the plan raises, silences by review, settles.",
    )

    @property
    def remaining(self) -> list[InverseFinding]:
        """Findings still present once the ops are applied, notes aside."""
        return [f for f in self.after.findings if f.severity != "note"]

    def to_lines(self) -> list[str]:
        """The plan as text: what it does, what it dropped or skipped, what it raises."""
        lines = [f"{len(self.ops)} op(s)"]
        lines += [f"  {op.op}: {_summary(op)}" for op in self.ops]
        if self.trimmed:
            lines += ["", f"trimmed ({len(self.trimmed)}):"]
            lines += [f"  - {entry.describe()}" for entry in self.trimmed]
        if self.skipped:
            lines += ["", f"skipped ({len(self.skipped)}):"]
            lines += [f"  - {s.relation}: [{s.code}] {s.reason}" for s in self.skipped]
        if self.findings.new:
            lines += ["", f"raises ({len(self.findings.new)}):"]
            for finding in self.findings.new:
                lines += [
                    f"  - [{finding.severity}/{finding.kind}] {finding.message}",
                    f"      id {finding.id}",
                ]
        if self.findings.reviewed:
            lines += ["", f"reviewed ({len(self.findings.reviewed)}): not shown"]
        return lines


def plan_relation_vocabulary(
    manifest: GraphManifest,
    vocabulary: CanonicalMap,
    *,
    side: Side = "left",
    trim: bool = False,
    realize: VocabularyRealize | None = None,
    accept: Sequence[AcceptEntry] = (),
    reviewed: Collection[str] = (),
) -> VocabularyPlan:
    """The primitive ops that bring *manifest* into *vocabulary*; *manifest* is not changed.

    Args:
        manifest: The manifest to plan against.
        vocabulary: Names and relation semantics; semantics in canonical names.
        side: The side the vocabulary is scoped to, naming entries in reports.
        trim: Drop entries that match nothing instead of refusing them. An
            entry the map or *accept* accepts as ``dangling-entry`` is dropped
            either way.
        realize: After declaring, realize each declared pair of the vocabulary
            (``auto`` / ``native`` / ``materialized``, as
            :func:`~graflo.architecture.evolution.inverse_plan.plan_realize_inverses`),
            or ``declared`` to withdraw a stored realization and keep the
            declaration. A pair's stored side is its key in ``inverses``.
            ``None`` leaves realizations as they are.
        accept: ``semantics-conflict`` entries, whose relations' conflict
            with the manifest's declarations is forced in the vocabulary's
            favour, and ``dangling-entry`` entries.
        reviewed: Ids of inverse findings already reviewed; those are reported
            under ``findings.reviewed``, not ``findings.new``.

    Raises:
        MergeCanonicalConflictError: ``dangling-entry`` for entries that match
            nothing, unless trimmed.
        OpRefusal: ``semantics-conflict`` for every disagreement with the
            manifest that *accept* does not force, and every forced relation
            that settles none; ``unsuppressible-finding`` for a reviewed id of a
            kind that cannot be silenced; any refusal of the ops themselves.
    """
    check_acceptable(accept, _ACCEPTABLE, site="plan_relation_vocabulary")
    check_reviewed(reviewed)

    before = audit_inverses(manifest)
    trimmed: tuple[DanglingEntry, ...] = ()
    entries = dangling_entries(vocabulary, manifest, side=side)
    if entries:
        refused = [
            entry
            for entry in entries
            if not accepts(
                union_accepts(vocabulary.accept, accept),
                "dangling-entry",
                (entry.source,),
            )
        ]
        if refused and not trim:
            raise dangling_refusal(refused, names=SideNames.of(manifest))
        vocabulary, trimmed = trim_canonical_map(vocabulary, manifest, side=side)

    working = manifest.model_copy(deep=True)
    ops = canonical_map_to_ops(_pending_names(vocabulary, manifest))
    apply_manifest_ops_inplace(working, ops)

    declaring = _semantics_ops(
        working, vocabulary, forced(accept, "semantics-conflict")
    )
    apply_manifest_ops_inplace(working, declaring)
    ops += declaring

    skipped: list[Skipped] = []
    stored_sides = list(vocabulary.inverses)
    if realize is not None and stored_sides:
        plan = (
            plan_withdraw_realization(working, stored_sides)
            if realize == "declared"
            else plan_realize_inverses(
                working, strategy=realize, relations=stored_sides
            )
        )
        apply_manifest_ops_inplace(working, plan.ops)
        ops += plan.ops
        skipped += plan.skipped

    try:
        working.finish_init()
    except Refusal:
        raise
    except ValueError as exc:
        raise OpRefusal(str(exc), check="invalid-result") from exc

    after = audit_inverses(working)
    return VocabularyPlan(
        ops=ops,
        trimmed=list(trimmed),
        skipped=skipped,
        before=before,
        after=after,
        findings=inverse_findings_delta(
            before.findings, after.findings, reviewed=reviewed
        ),
    )


def _pending_names(vocabulary: CanonicalMap, manifest: GraphManifest) -> CanonicalMap:
    """The vocabulary's renames *manifest* still needs, without its semantics.

    An entry whose source the manifest no longer has is already applied (the
    dangling check has established its target is there), so planning against
    a manifest already in the vocabulary plans no rename.
    """
    names = SideNames.of(manifest)
    schema = manifest.graph_schema
    attributes = (
        {
            v.name: set(v.property_names)
            for v in schema.core_schema.vertex_config.vertices
        }
        if schema is not None
        else {}
    )
    return vocabulary.model_copy(
        update={
            "vertices": {
                s: t for s, t in vocabulary.vertices.items() if s in names.vertices
            },
            "relations": {
                s: t for s, t in vocabulary.relations.items() if s in names.relations
            },
            "properties": {
                cls: {a: b for a, b in attrs.items() if a in attributes[cls]}
                for cls, attrs in vocabulary.properties.items()
                if cls in attributes
            },
            "inverses": {},
            "symmetric": [],
        }
    )


def _semantics_ops(
    manifest: GraphManifest, vocabulary: CanonicalMap, override: Sequence[str]
) -> list[ManifestOp]:
    """Ops that declare the vocabulary's semantics on *manifest*, already renamed."""
    if not vocabulary.has_semantics:
        if override:
            _raise(unsettled([], override, subject="the manifest"))
        return []
    schema = manifest.graph_schema
    assert schema is not None  # a dangling check passed, so the schema has relations
    config = schema.core_schema.edge_config
    declared = inverse_map(config.inverses)
    declared.update({name: name for name in config.symmetric})
    directed = {e.relation for e in config.edges if e.directed and e.relation}
    undirected = {e.relation for e in config.edges if not e.directed and e.relation}

    conflicts: list[SemanticsConflict] = []
    retract: set[str] = set()
    undirect: set[str] = set()
    pairs: dict[str, str] = {}
    symmetric: list[str] = []

    def clash(name: str, wanted: str, said: str) -> None:
        has = declared.get(name)
        if has is None or has == wanted:
            return
        conflict = SemanticsConflict(
            relations=tuple(sorted({name, has})),
            reason=(
                f"the manifest reads the inverse of {name!r} as {has!r}; the "
                f"vocabulary {said}"
            ),
            forceable=True,
            force_by=name,
        )
        conflicts.append(conflict)
        if conflict.overridden_by(override):
            retract.add(name)

    for relation, inverse in vocabulary.inverses.items():
        said = f"pairs {relation!r} with {inverse!r}"
        clash(relation, inverse, said)
        clash(inverse, relation, said)
        stored = sorted({relation, inverse} & undirected)
        if stored:
            conflicts.append(
                SemanticsConflict(
                    relations=tuple(stored),
                    reason=(
                        f"the vocabulary {said}, but the manifest stores {stored} "
                        "undirected; an undirected edge already reads both ways "
                        "(declare it symmetric instead)"
                    ),
                    forceable=False,
                )
            )
        if declared.get(relation) != inverse:
            pairs[relation] = inverse
    for name in vocabulary.symmetric:
        clash(name, name, f"declares {name!r} symmetric")
        if name in directed:
            conflict = SemanticsConflict(
                relations=(name,),
                reason=(
                    f"the vocabulary declares {name!r} symmetric, but the manifest "
                    "stores it directed; forcing makes its edges undirected"
                ),
                forceable=True,
                force_by=name,
            )
            conflicts.append(conflict)
            if conflict.overridden_by(override):
                undirect.add(name)
        if declared.get(name) != name:
            symmetric.append(name)

    _raise(unsettled(conflicts, override, subject="the manifest"))
    ops: list[ManifestOp] = []
    if retract:
        ops.append(RetractEdgeInversesOp(relations=sorted(retract)))
    if undirect:
        ops.append(
            SetEdgeDirectedOp(
                edges=[
                    EdgeSelector(source=e.source, target=e.target, relation=e.relation)
                    for e in config.edges
                    if e.relation in undirect and e.directed
                ],
                directed=False,
            )
        )
    if pairs or symmetric:
        ops.append(DeclareEdgeInversesOp(inverses=pairs, symmetric=symmetric))
    return ops


def _raise(refusal: tuple[str, tuple[str, ...]] | None) -> None:
    if refusal is not None:
        message, subjects = refusal
        raise OpRefusal(message, check="semantics-conflict", subjects=subjects)
