"""The ``accept`` entry: lifting a refusal by accepting its consequence or forcing it.

One shape at every site that can lift a refusal this way: an equivalence, a
canonical map, ``canonicalize``, ``merge_vertices`` and ``merge_manifests``.
An entry names a refusal kind whose rule lists ``acknowledge`` or ``force``
(:data:`~graflo.architecture.refusal.REFUSAL_KINDS`), optionally the subjects
it is limited to, and why. A bare kind is the short form of an entry with no
subjects::

    accept:
    -   map-merge
    -   {kind: semantics-conflict, subjects: [owned_by], reason: "the vocabulary wins"}

Each site declares the kinds it can raise and refuses an entry naming another,
so an entry never sits where it has no effect.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from pydantic import Field as PydanticField
from pydantic import (
    SerializerFunctionWrapHandler,
    field_validator,
    model_serializer,
    model_validator,
)

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.refusal import RefusalKind, remedies_of


class AcceptEntry(ConfigBaseModel):
    """One refusal kind a site accepts, for all its subjects or the ones listed."""

    kind: RefusalKind = PydanticField(
        ...,
        description="The refusal kind accepted; its remedy is acknowledge or force.",
    )
    subjects: list[str] = PydanticField(
        default_factory=list,
        description=(
            "The names the entry is limited to, as the site names them: merged "
            "class names for a merge's consequences, a map's source names for a "
            "dangling entry, merged relation names for a semantics conflict. "
            "Empty accepts every subject at the site; a forced kind must list them."
        ),
    )
    reason: str | None = PydanticField(
        default=None, description="Why the consequence is accepted, for a reviewer."
    )

    @model_validator(mode="before")
    @classmethod
    def _short_form(cls, data: Any) -> Any:
        return {"kind": data} if isinstance(data, str) else data

    @field_validator("kind")
    @classmethod
    def _acceptable_remedy(cls, kind: RefusalKind) -> RefusalKind:
        if not {"acknowledge", "force"} & set(remedies_of(kind)):
            raise ValueError(
                f"accept: {kind!r} cannot be accepted; its remedies are "
                f"{list(remedies_of(kind))}"
            )
        return kind

    @model_validator(mode="after")
    def _forced_kinds_name_their_subjects(self) -> AcceptEntry:
        if "force" in remedies_of(self.kind) and not self.subjects:
            raise ValueError(
                f"accept: {self.kind!r} overrides a disagreement, so the entry "
                "must list the subjects it forces"
            )
        if len(self.subjects) != len(set(self.subjects)):
            raise ValueError(f"accept: {self.kind!r} lists a subject twice")
        return self

    @model_serializer(mode="wrap")
    def _short_form_out(self, handler: SerializerFunctionWrapHandler) -> Any:
        """An entry with no subjects and no reason is written as its bare kind."""
        if not self.subjects and self.reason is None:
            return self.kind
        return handler(self)

    def covers(self, subjects: Iterable[str]) -> bool:
        """Whether the entry accepts a refusal about *subjects*."""
        return not self.subjects or bool(set(self.subjects) & set(subjects))


def check_acceptable(
    entries: Sequence[AcceptEntry], acceptable: frozenset[RefusalKind], *, site: str
) -> None:
    """Refuse an entry naming a kind *site* cannot raise."""
    stray = sorted({entry.kind for entry in entries} - acceptable)
    if stray:
        raise ValueError(
            f"{site}: accept names {stray}, which it never refuses; it accepts "
            f"{sorted(acceptable)}"
        )


def accepts(
    entries: Sequence[AcceptEntry], kind: RefusalKind, subjects: Iterable[str]
) -> bool:
    """Whether an entry of *kind* in *entries* covers a refusal about *subjects*."""
    named = list(subjects)
    return any(entry.kind == kind and entry.covers(named) for entry in entries)


def forced(entries: Sequence[AcceptEntry], kind: RefusalKind) -> list[str]:
    """Every subject the entries of *kind* list, in order, without repeats."""
    return list(
        dict.fromkeys(
            subject
            for entry in entries
            if entry.kind == kind
            for subject in entry.subjects
        )
    )


def union_accepts(*groups: Sequence[AcceptEntry]) -> list[AcceptEntry]:
    """The entries of every group, each once, first occurrence first."""
    out: list[AcceptEntry] = []
    for group in groups:
        for entry in group:
            if entry not in out:
                out.append(entry)
    return out


def accept_of(*kinds: RefusalKind) -> list[AcceptEntry]:
    """One subject-free entry per kind."""
    return [AcceptEntry(kind=kind) for kind in kinds]


# ── removed keys ────────────────────────────────────────────────────────────

#: Each removed acknowledgement flag and the kind its ``accept`` entry names.
REMOVED_FLAG_KINDS: dict[str, RefusalKind] = {
    "allow_merges": "map-merge",
    "allow_dangling_entries": "dangling-entry",
    "allow_self_relations": "self-relation",
    "allow_observation_fusion": "observation-fusion",
    "allow_row_fusion": "observation-fusion",
}

#: Each value of the removed equivalence ``allow`` and the kind it became.
REMOVED_ALLOW_KINDS: dict[str, RefusalKind] = {
    "self_relations": "self-relation",
    "observation_fusion": "observation-fusion",
}


def removed_key_hint(key: str) -> str:
    """What replaces the removed key *key*."""
    if key in REMOVED_FLAG_KINDS:
        return f"write `accept: [{REMOVED_FLAG_KINDS[key]}]`"
    if key == "allow":
        return (
            "write `accept: [self-relation]` or `accept: [observation-fusion]` "
            "for `allow: [self_relations]` or `allow: [observation_fusion]`"
        )
    if key == "override_relation_semantics":
        return "write `accept: [{kind: semantics-conflict, subjects: [<relation>, …]}]`"
    raise KeyError(key)


def refuse_removed_keys(data: Any, keys: Iterable[str], *, site: str) -> None:
    """Refuse *data* when it carries one of *keys*, naming what replaces each."""
    if not isinstance(data, Mapping):
        return
    present = sorted(key for key in keys if key in data)
    if present:
        raise ValueError(
            f"{site}: "
            + "; ".join(
                f"`{key}` was removed: {removed_key_hint(key)}" for key in present
            )
        )


def lift_removed_keys(payload: Mapping[str, Any]) -> dict[str, Any]:
    """A recorded payload with its removed flags, ``allow`` and overrides as ``accept``.

    Recorded documents are history and cannot be edited, so they are translated
    rather than refused. A false flag is dropped; a true one becomes an entry.
    """
    out = dict(payload)
    entries: list[Any] = list(out.pop("accept", None) or [])

    def add(entry: Any) -> None:
        if entry not in entries:
            entries.append(entry)

    for key, kind in REMOVED_FLAG_KINDS.items():
        if out.pop(key, False):
            add(kind)
    for value in out.pop("allow", None) or []:
        add(REMOVED_ALLOW_KINDS[value])
    relations = list(out.pop("override_relation_semantics", None) or [])
    if relations:
        add({"kind": "semantics-conflict", "subjects": relations})
    if entries:
        out["accept"] = entries
    return out


__all__ = [
    "REMOVED_ALLOW_KINDS",
    "REMOVED_FLAG_KINDS",
    "AcceptEntry",
    "accept_of",
    "accepts",
    "check_acceptable",
    "forced",
    "lift_removed_keys",
    "refuse_removed_keys",
    "removed_key_hint",
    "union_accepts",
]
