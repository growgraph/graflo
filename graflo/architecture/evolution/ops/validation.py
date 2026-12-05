"""Checks shared by rename, merge, and vocabulary maps."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from graflo.architecture.refusal import Refusal

from .accept import AcceptEntry, accepts


def validate_rename_map_is_injective(
    renames: dict[str, str], *, kind: str, merge_hint: str
) -> None:
    """Reject a rename map that would collapse two names onto one.

    A rename is a relabelling: it must not change how many types exist. Two sources
    sharing a target is a *merge*, and the merge ops exist precisely because merging
    needs decisions a rename cannot express — which properties survive, how identity
    combines, what happens to edges that become self-loops. Left unchecked the
    collapse is silent: the name-keyed lookup maps in ``VertexConfig`` / ``EdgeConfig``
    keep the last definition and the earlier one is shadowed but still serialized.
    """
    collisions: dict[str, list[str]] = {}
    for source, target in renames.items():
        collisions.setdefault(target, []).append(source)
    collapsed = {
        target: sorted(sources)
        for target, sources in collisions.items()
        if len(sources) > 1
    }
    if collapsed:
        detail = "; ".join(
            f"{target!r} is the target of {sources}"
            for target, sources in sorted(collapsed.items())
        )
        raise ValueError(
            f"{kind} rename map is not injective: {detail}. "
            f"Renaming cannot merge types — use {merge_hint}."
        )


def validate_rename_map_moves(renames: Mapping[str, str], *, kind: str) -> None:
    """Reject an entry that renames a name onto itself and nothing onto it.

    Such an entry changes nothing, yet an op carrying it still claims the name
    and may rewrite what refers to it, so it must not reach a history. A self
    entry another entry folds into (``{a: b, b: b}``) is kept: it says the fold
    onto an existing name is intended.
    """
    folded = {new for old, new in renames.items() if old != new}
    unmoved = sorted(
        old for old, new in renames.items() if old == new and old not in folded
    )
    if unmoved:
        raise ValueError(f"{kind}: {unmoved} rename onto itself")


def validate_merge_sources(sources: Sequence[str], into: str, *, kind: str) -> None:
    """Reject a merge whose sources repeat or include the target.

    The docstrings promise both; enforcing them at parse time means a
    serialized change set fails where it is read rather than where it is
    replayed, after the ops before it have already been applied.
    """
    if len(set(sources)) != len(sources):
        raise ValueError(f"{kind}: sources list a name more than once: {list(sources)}")
    if into in sources:
        raise ValueError(f"{kind}: `into` {into!r} must not appear in `sources`")


def vocabulary_groups(mapping: Mapping[str, str]) -> dict[str, list[str]]:
    """``{target: [sources]}`` — the fibers of a vocabulary map, self entries included."""
    groups: dict[str, list[str]] = {}
    for source, target in mapping.items():
        groups.setdefault(target, []).append(source)
    return groups


def refuse_unaccepted_merges(
    vertices: Mapping[str, str],
    relations: Mapping[str, str],
    *,
    accept: Sequence[AcceptEntry],
    kind: str,
) -> None:
    """Refuse a group of more than one name the map collapses, unless accepted.

    A vocabulary map is a function on names, so its groups are its fibers. A
    group of more than one name is a merge -- it fuses entities and can create
    self-relations -- so it must be accepted (``map-merge``, for its target or
    for every target) rather than inferred from the map.
    """
    for noun, mapping in (("class", vertices), ("relation", relations)):
        collapsed = {
            target: sorted(sources)
            for target, sources in vocabulary_groups(mapping).items()
            if len(sources) > 1 and not accepts(accept, "map-merge", (target,))
        }
        if collapsed:
            detail = "; ".join(
                f"{target!r} is the target of {sources}"
                for target, sources in sorted(collapsed.items())
            )
            raise Refusal(
                f"{kind}: {noun} map collapses names: {detail}. A merge is a "
                "stated intent — add `accept: [map-merge]` to accept it.",
                check="map-merge",
                subjects=tuple(sorted(collapsed)),
            )


def validate_vocabulary_map(
    vertices: Mapping[str, str],
    relations: Mapping[str, str],
    properties: Mapping[str, Mapping[str, str]],
    *,
    accept: Sequence[AcceptEntry],
    kind: str,
) -> None:
    """Reject an unaccepted collapse in a vocabulary map.

    The groups counted include a self entry ``t: t``, which declares an
    existing ``t`` a member of its own group (:func:`refuse_unaccepted_merges`).
    Per-class attribute maps are plain renames and must be injective outright.
    """
    refuse_unaccepted_merges(vertices, relations, accept=accept, kind=kind)
    for source_class, attr_map in properties.items():
        validate_rename_map_is_injective(
            dict(attr_map),
            kind=f"{kind} property (class {source_class!r})",
            merge_hint="a transform that combines the fields upstream",
        )


def validate_vocabulary_is_idempotent(mapping: Mapping[str, str], *, kind: str) -> None:
    """Reject a chain or a swap: a canonical vocabulary has fixed points.

    A name that is both a source that moves and a target of another entry
    (``{X: Z, Z: Q}``, ``{A: B, B: A}``) makes the map non-idempotent — applying
    it twice is not applying it once — so it cannot be read as a vocabulary,
    where a canonical name is by definition one nothing maps away from. Such a
    map is a *relabel*, which :class:`CanonicalizeOp` expresses (simultaneous
    application over the original schema).
    """
    moving = {source for source, target in mapping.items() if source != target}
    targets = {target for source, target in mapping.items() if source != target}
    chained = sorted(moving & targets)
    if chained:
        raise ValueError(
            f"{kind}: {chained} are both a source that moves and a canonical "
            "target. A canonical vocabulary has fixed points — a chain or a "
            "swap is a relabel, which CanonicalizeOp expresses."
        )
