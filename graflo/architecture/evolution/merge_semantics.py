"""Relation semantics at merge: the vocabulary's pairs and symmetric relations on the union.

A merge's canonical maps may declare, in canonical names, which relations
read one fact from its two ends (``inverses``) and which are their own
inverse (``symmetric``). :func:`resolve_relation_semantics` reads those
declarations and the two sides *after* they are renamed, and returns the
union's inverse table and the relations whose edges must become undirected.

Every disagreement is reported at once, in one refusal. Some can be forced
by naming the relation in a ``semantics-conflict`` entry of
``MergeManifestsOp.accept``, where forcing has one meaning:

- a side declares another inverse for a vocabulary relation: the side's
  declaration is dropped;
- the vocabulary says symmetric and a side stores the relation directed: the
  union's edges of that relation become undirected.

The others cannot be forced: two sides that declare different inverses when
the vocabulary says nothing (the vocabulary has to name the pair), and a
vocabulary pair on a relation a side stores undirected (making it directed
would assert more than either source did).

Pure: it reads and returns, and changes nothing.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from dataclasses import dataclass

from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import (
    EdgeInverse,
    inverse_map,
    normalize_inverse_table,
)

from .canonical import DeclaredMaps, MergeCanonicalConflictError
from .equivalence import Side
from .ops.accept import AcceptEntry, accepts, forced, union_accepts

__all__ = [
    "RelationSemantics",
    "SemanticsConflict",
    "resolve_relation_semantics",
    "unsettled",
]


@dataclass(frozen=True)
class SemanticsConflict:
    """One disagreement between the vocabulary's relation semantics and a side."""

    relations: tuple[str, ...]
    reason: str
    forceable: bool
    #: The relation an override names to force it: the vocabulary's.
    force_by: str = ""

    def overridden_by(self, override: Collection[str]) -> bool:
        return self.forceable and any(name in override for name in self.relations)


@dataclass(frozen=True)
class RelationSemantics:
    """What the union declares, and what forcing changes on the way."""

    inverses: tuple[EdgeInverse, ...]
    symmetric: tuple[str, ...]
    #: Relations whose union edges become undirected (forced symmetric).
    undirected: frozenset[str] = frozenset()
    #: Side declarations dropped by an override, as ``(side, relation, inverse)``.
    dropped: tuple[tuple[Side, str, str], ...] = ()


def _table(schema: Schema | None) -> tuple[list[EdgeInverse], list[str]]:
    if schema is None:
        return [], []
    config = schema.core_schema.edge_config
    return list(config.inverses), list(config.symmetric)


def _inv(pairs: Sequence[EdgeInverse], symmetric: Sequence[str]) -> dict[str, str]:
    out = inverse_map(pairs)
    out.update({name: name for name in symmetric})
    return out


def _vocabulary(declared: DeclaredMaps) -> tuple[list[EdgeInverse], list[str]]:
    """The union of every scope's semantics; two scopes disagreeing is a conflict."""
    maps = (declared.left, declared.right)
    try:
        return normalize_inverse_table(
            [pair for cm in maps for pair in cm.inverses.items()],
            [name for cm in maps for name in cm.symmetric],
            kind="canonical maps",
        )
    except ValueError as exc:
        raise MergeCanonicalConflictError(
            f"semantics conflict: the canonical maps' scopes disagree: {exc}",
            check="semantics-conflict",
        ) from exc


def _relations(schema: Schema | None) -> set[str]:
    if schema is None:
        return set()
    return {
        edge.relation
        for edge in schema.core_schema.edge_config.edges
        if edge.relation is not None
    }


def _has_template(schema: Schema | None) -> bool:
    return schema is not None and any(
        edge.relation is None for edge in schema.core_schema.edge_config.edges
    )


def _directedness(schema: Schema | None, directed: bool) -> set[str]:
    if schema is None:
        return set()
    return {
        edge.relation
        for edge in schema.core_schema.edge_config.edges
        if edge.relation is not None and edge.directed is directed
    }


def resolve_relation_semantics(
    declared: DeclaredMaps,
    sides: dict[Side, Schema | None],
    *,
    accept: Sequence[AcceptEntry] = (),
) -> RelationSemantics | None:
    """The union's relation semantics, or ``None`` when no map declares any.

    *sides* are the two schemas in canonical names (after the per-side relabel).
    The sides' own tables are checked against each other either way, so two
    sides that read one relation's inverse differently are refused here, typed,
    whether or not a vocabulary is declared. *accept* holds the merge's own
    entries: the relations a ``semantics-conflict`` entry forces, and the
    vocabulary entries ``dangling-entry`` drops (a map's own ``accept`` drops
    its entries too).

    Raises:
        MergeCanonicalConflictError: ``semantics-conflict`` listing every
            conflict that is not forced, and every forced relation that settles
            none; ``dangling-entry`` for a vocabulary entry that names no
            relation of the union, unless accepted, which drops it.
    """
    pairs, symmetric = _vocabulary(declared)
    override = forced(accept, "semantics-conflict")
    pairs, symmetric = _without_dangling(declared, sides, pairs, symmetric, accept)
    vocabulary = _inv(pairs, symmetric)

    conflicts: list[SemanticsConflict] = []
    kept: list[EdgeInverse] = []
    kept_symmetric: list[str] = []
    dropped: list[tuple[Side, str, str]] = []
    side_maps: dict[Side, dict[str, str]] = {}

    for side, schema in sides.items():
        side_pairs, side_symmetric = _table(schema)
        side_maps[side] = _inv(side_pairs, side_symmetric)
        for pair in side_pairs:
            a, b = pair.relation, pair.inverse
            clash = sorted(
                name
                for name, other in ((a, b), (b, a))
                if name in vocabulary and vocabulary[name] != other
            )
            if not clash:
                kept.append(pair)
                continue
            conflict = SemanticsConflict(
                relations=tuple(sorted({*clash, a, b})),
                force_by=clash[0],
                reason=(
                    f"the {side} side pairs {a!r} with {b!r}; the vocabulary "
                    + "; ".join(_says(name, vocabulary) for name in clash)
                ),
                forceable=True,
            )
            conflicts.append(conflict)
            if conflict.overridden_by(override):
                dropped.append((side, a, b))
        for name in side_symmetric:
            if name in vocabulary and vocabulary[name] != name:
                conflict = SemanticsConflict(
                    relations=(name,),
                    reason=(
                        f"the {side} side declares {name!r} symmetric; the "
                        f"vocabulary {_says(name, vocabulary)}"
                    ),
                    forceable=True,
                )
                conflicts.append(conflict)
                if conflict.overridden_by(override):
                    dropped.append((side, name, name))
                continue
            kept_symmetric.append(name)

    left_map, right_map = side_maps.get("left", {}), side_maps.get("right", {})
    reported: set[tuple[str, ...]] = set()
    for name in sorted((left_map.keys() & right_map.keys()) - vocabulary.keys()):
        if left_map[name] == right_map[name]:
            continue
        relations = tuple(sorted({name, left_map[name], right_map[name]}))
        if relations in reported:
            continue
        reported.add(relations)
        conflicts.append(
            SemanticsConflict(
                relations=relations,
                reason=(
                    f"left reads the inverse of {name!r} as {left_map[name]!r}, "
                    f"right as {right_map[name]!r}, and the vocabulary is "
                    "silent; declare the pair in a canonical map"
                ),
                forceable=False,
            )
        )

    undirected: set[str] = set()
    directed_anywhere = set().union(*(_directedness(s, True) for s in sides.values()))
    undirected_anywhere = set().union(
        *(_directedness(s, False) for s in sides.values())
    )
    for name in sorted(symmetric):
        if name in directed_anywhere:
            conflict = SemanticsConflict(
                relations=(name,),
                reason=(
                    f"the vocabulary declares {name!r} symmetric, but a side "
                    "stores it directed; forcing makes its edges undirected"
                ),
                forceable=True,
            )
            conflicts.append(conflict)
            if conflict.overridden_by(override):
                undirected.add(name)
    for pair in pairs:
        stored = sorted({pair.relation, pair.inverse} & undirected_anywhere)
        if stored:
            conflicts.append(
                SemanticsConflict(
                    relations=tuple(stored),
                    reason=(
                        f"the vocabulary pairs {pair.relation!r} with "
                        f"{pair.inverse!r}, but a side stores {stored} undirected; "
                        "an undirected edge already reads both ways (declare it "
                        "symmetric instead)"
                    ),
                    forceable=False,
                )
            )

    # A side declaration that clashes is never kept: it is refused below, or
    # dropped by its override.
    _refuse(conflicts, override)
    if not (declared.left.has_semantics or declared.right.has_semantics):
        return None
    out_pairs, out_symmetric = normalize_inverse_table(
        [(p.relation, p.inverse) for p in (*pairs, *kept)],
        [*symmetric, *kept_symmetric],
        kind="merged relation semantics",
    )
    return RelationSemantics(
        inverses=tuple(out_pairs),
        symmetric=tuple(out_symmetric),
        undirected=frozenset(undirected),
        dropped=tuple(dropped),
    )


def _says(name: str, vocabulary: dict[str, str]) -> str:
    other = vocabulary[name]
    if other == name:
        return f"declares {name!r} symmetric"
    return f"pairs {name!r} with {other!r}"


def _without_dangling(
    declared: DeclaredMaps,
    sides: dict[Side, Schema | None],
    pairs: list[EdgeInverse],
    symmetric: list[str],
    accept: Sequence[AcceptEntry],
) -> tuple[list[EdgeInverse], list[str]]:
    """The vocabulary's entries that name a relation of the union.

    An entry naming none is dropped when the merge or a side's map accepts
    ``dangling-entry`` for it (its relation, or every entry); otherwise refused.
    """
    if any(_has_template(schema) for schema in sides.values()):
        return pairs, symmetric
    present = set().union(*(_relations(schema) for schema in sides.values()))
    entries = union_accepts(accept, declared.left.accept, declared.right.accept)

    def accepted(*names: str) -> bool:
        return accepts(entries, "dangling-entry", names)

    dangling = [
        f"inverse pair {p.relation!r} <-> {p.inverse!r}"
        for p in pairs
        if p.relation not in present
        and p.inverse not in present
        and not accepted(p.relation, p.inverse)
    ] + [
        f"symmetric relation {n!r}"
        for n in symmetric
        if n not in present and not accepted(n)
    ]
    if dangling:
        raise MergeCanonicalConflictError(
            f"dangling entry: canonical map relation semantics name no relation "
            f"of either side: {dangling}. Check the spelling, drop the entries, "
            "or add `accept: [dangling-entry]` if the map is deliberately broader.",
            check="dangling-entry",
        )
    return (
        [p for p in pairs if p.relation in present or p.inverse in present],
        [n for n in symmetric if n in present],
    )


def unsettled(
    conflicts: Sequence[SemanticsConflict],
    override: Sequence[str],
    *,
    subject: str,
) -> tuple[str, tuple[str, ...]] | None:
    """The refusal text for every unforced conflict and every forced relation that settles none.

    *override* lists the relations an ``accept`` entry of kind
    ``semantics-conflict`` forces.

    *subject* names what the vocabulary is checked against ("the sides", "the
    manifest"). ``None`` when there is nothing to refuse; otherwise the message
    and the relations it is about, for the caller to raise as its own kind.
    """
    open_ = [c for c in conflicts if not c.overridden_by(override)]
    settles = {name for c in conflicts if c.forceable for name in c.relations}
    stale = sorted(set(override) - settles)
    if not open_ and not stale:
        return None
    lines = []
    for conflict in open_:
        remedy = (
            " (force: accept {kind: semantics-conflict, subjects: "
            f"[{conflict.force_by or conflict.relations[0]}]}})"
            if conflict.forceable
            else " (cannot be forced)"
        )
        lines.append(f"  {conflict.reason}{remedy}")
    lines += [
        f"  accept forces {name!r}, which settles no forceable conflict"
        for name in stale
    ]
    subjects = sorted({name for c in open_ for name in c.relations} | set(stale))
    message = (
        f"semantics conflict: {len(lines)} disagreement(s) between the "
        f"vocabulary's relation semantics and {subject}:\n" + "\n".join(lines)
    )
    return message, tuple(subjects)


def _refuse(conflicts: Sequence[SemanticsConflict], override: Sequence[str]) -> None:
    """Raise every unforced conflict, and every override that settles none."""
    refusal = unsettled(conflicts, override, subject="the sides")
    if refusal is not None:
        message, subjects = refusal
        raise MergeCanonicalConflictError(
            message, check="semantics-conflict", subjects=subjects
        )
