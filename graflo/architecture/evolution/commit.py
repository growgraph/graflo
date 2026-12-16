"""Commits: content-addressed change sets with ordered parents.

This replaces the linear ``Revision`` chain. The old model was already "a git
log, not an Alembic script" -- but it still spoke Alembic (``down_revision``,
``upgrade``/``downgrade``) and it could only be a *line*. A world model that can
be merged needs a **DAG**: a commit has a list of parents, empty for a root, one
for an ordinary edit, two or more for a three-way merge or a merge.

What carries over unchanged is the property that made the chain worth having:
each commit records the content hash before and after it, so replay is
*verified* rather than assumed. A history that no longer describes the manifest
it was generated from fails loudly instead of producing a plausible wrong
answer.

Merge commits are **materialized**, git-style
-----------------------------------------------

A merge commit's ``ops`` are the diff from its **first parent's** state to the
merged result -- not some interleaving of both sides. That single decision is
what keeps everything else simple: first-parent replay and hash verification
work identically for edit and merge commits, so ``History`` needs no special
case and neither does the store. The declarative record of *how* the merge was
resolved rides alongside as a :class:`MergeRecipe`, which is what a re-merge
reads. Interleaving two sides' ops within one commit is deliberately not
expressible, and is not needed.

A lift commit records the aspects a manifest was lifted with the same way: its
ops are the planned lift, and a ``LiftRecipe`` -- the aspects, their versions
and the spec -- rides alongside for a re-lift to read.
"""

from __future__ import annotations

import logging
import re
from typing import TYPE_CHECKING, Any

from pydantic import Field as PydanticField
from pydantic import model_validator

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.refusal import Refusal

from .codec import RevisionOp, ops_from_dicts, ops_to_dicts
from .hashing import manifest_hash, stable_hash
from .ops import ManifestOp

if TYPE_CHECKING:
    from .autogenerate import RenameHints

logger = logging.getLogger(__name__)

#: Length of the content-derived commit id, in hex characters.
COMMIT_ID_LENGTH = 12

#: What produced a commit. ``root`` names a tree that nothing derived it from;
#: ``edit`` is an ordinary change set; ``merge3`` reconciles two descendants of
#: a common ancestor; ``merge`` joins unrelated lineages by declared
#: equivalence; ``revert`` undoes an earlier commit; ``lift`` adds the
#: vocabulary of one or more aspects.
CommitKind = str

COMMIT_KINDS: frozenset[str] = frozenset(
    {"root", "edit", "merge", "merge3", "revert", "lift"}
)

#: The commit kinds that carry a recipe, each with the recipe kind it carries.
RECIPE_KINDS: dict[str, frozenset[str]] = {
    "merge": frozenset({"merge"}),
    "merge3": frozenset({"merge3"}),
    "lift": frozenset({"lift"}),
}

_SLUG_STRIP = re.compile(r"[^a-z0-9]+")


class CommitError(RuntimeError):
    """A commit is malformed, or a replay did not reproduce a recorded hash."""


def compute_commit_id(
    *,
    tree: str,
    ops: list[ManifestOp] | None = None,
    parents: list[str] | None = None,
    base: str | None = None,
    scope: str | None = None,
) -> str:
    """The commit id (spec §7.2): one formula for every kind of commit.

    The first :data:`COMMIT_ID_LENGTH` hex digits of the content hash of
    ``{"base", "ops", "parents", "scope", "tree"}``, leaving out ``base`` and
    ``scope`` when absent and ``ops`` and ``parents`` when empty. A naming root
    is identified by its tree and scope, a derived root also by the base its
    ops start from, and every other commit by its whole transition.

    Parent order is part of the id, because it is part of the meaning: a merge
    materialized against A-then-B is not the commit materialized against
    B-then-A.
    """
    payload: dict[str, Any] = {"tree": tree}
    if base is not None:
        payload["base"] = base
    if ops:
        payload["ops"] = ops_to_dicts(list(ops))
    if parents:
        payload["parents"] = list(parents)
    if scope is not None:
        payload["scope"] = scope
    return stable_hash(payload)[:COMMIT_ID_LENGTH]


class Commit(ConfigBaseModel):
    """One change set, its ordered parents, and the trees it moves between."""

    id: str = PydanticField(..., description="Content-derived id of this commit.")
    parents: list[str] = PydanticField(
        default_factory=list,
        description=(
            "Parent commit ids in position order: empty for a root, one for an "
            "edit, two or more for a merge or merge3. The first parent is the "
            "one this commit's ops are materialized against."
        ),
    )
    ops: list[RevisionOp] = PydanticField(
        default_factory=list,
        description=(
            "Ordered operations, as a diff from the first parent's tree. Empty "
            "only on a root, which names a tree rather than deriving one."
        ),
    )
    tree_before: str | None = PydanticField(
        default=None,
        description=(
            "Content hash of the first parent's manifest, or ``None`` on a root. "
            "Redundant against the parent's own `tree` on purpose: replay drift "
            "fails here, loudly, rather than producing a plausible wrong manifest."
        ),
    )
    tree: str = PydanticField(
        ..., description="Content hash of the manifest this commit produces."
    )
    scope: str | None = PydanticField(
        default=None,
        description=(
            "On a root only: the lineage it starts, which separates two lineages "
            "whose first commits are otherwise identical."
        ),
    )
    kind: str = PydanticField(
        default="edit",
        description="One of root / edit / merge / merge3 / revert / lift.",
    )
    label: str | None = PydanticField(
        default=None, description="Short human-readable name."
    )
    created_at: str | None = PydanticField(
        default=None, description="ISO-8601 timestamp, supplied by the caller."
    )
    reversible: bool = PydanticField(
        default=True, description="Whether every op in this commit has a total inverse."
    )
    recipe: RecipeRef | None = PydanticField(
        default=None,
        description=(
            "The declaration that produced this commit, for a replay to read: "
            "how a merge or merge3 was resolved, or what a lift added."
        ),
    )
    notes: str | None = None

    @model_validator(mode="after")
    def _a_recipe_matches_its_commit(self) -> Commit:
        """A recipe is read by its commit's kind, so the two must agree.

        A re-merge parses a merge recipe and a re-lift a lift recipe; a recipe
        of the other flavour on the commit would fail there instead of here.
        A lift adds to one manifest, so it has exactly one parent.
        """
        if self.recipe is not None:
            allowed = RECIPE_KINDS.get(self.kind)
            if allowed is None:
                raise ValueError(
                    f"commit '{self.id}' is a {self.kind} commit, which carries "
                    "no recipe"
                )
            if self.recipe.kind not in allowed:
                raise ValueError(
                    f"commit '{self.id}' is a {self.kind} commit but carries a "
                    f"{self.recipe.kind} recipe"
                )
        if self.kind == "lift" and len(self.parents) != 1:
            raise ValueError(
                f"lift commit '{self.id}' has {len(self.parents)} parents; a lift "
                "adds to one manifest, so it has exactly one"
            )
        return self

    @model_validator(mode="after")
    def _only_a_root_may_derive_nothing(self) -> Commit:
        """A commit with a parent must say how it got there.

        Relaxing ``ops`` to allow a root is not a licence for an empty edit: an
        edit whose ops are empty claims a transition it cannot replay, which is
        the one failure the verified-replay design exists to prevent.

        Two parentless shapes are both legal and must not be confused. A
        *derived* root has ops and a ``tree_before`` -- the base a change set was
        authored against. A *naming* root has neither: it asserts that a tree
        exists, which is the only thing that can be said about an artifact that
        simply arrived.
        """
        if self.parents and self.scope is not None:
            raise ValueError(
                f"commit '{self.id}' has parents and a scope; only a root starts a "
                "lineage"
            )
        if self.parents and not self.ops:
            raise ValueError(
                f"commit '{self.id}' has parents but no operations; only a root "
                "commit may name a tree without deriving it"
            )
        if not self.ops and self.tree_before is not None:
            raise ValueError(
                f"commit '{self.id}' derives nothing, so it has no tree to start "
                "from; a naming root carries a tree and no tree_before"
            )
        return self

    @property
    def is_root(self) -> bool:
        """Whether this commit has no parent."""
        return not self.parents

    @property
    def is_multi_parent(self) -> bool:
        """Whether this commit joins two or more lineages.

        True for both `merge` and `merge3` kinds: joining unrelated lineages
        is as multi-parent as reconciling related ones. Not a test for
        `kind == "merge"` -- read `kind` for that.
        """
        return len(self.parents) > 1

    @property
    def first_parent(self) -> str | None:
        """The parent this commit's ops are materialized against."""
        return self.parents[0] if self.parents else None

    @property
    def slug(self) -> str:
        """Filesystem-safe label fragment used in the stored filename."""
        base = _SLUG_STRIP.sub("_", (self.label or "commit").lower()).strip("_")
        return base or "commit"

    def short(self) -> str:
        """The id, abbreviated the way a log line shows it."""
        return self.id[:8]


class RecipeRef(ConfigBaseModel):
    """A recorded recipe, stored inline on its commit, plus its content hash.

    The recipe models live beside the machinery that replays them --
    ``MergeRecipe`` in ``merge3``, ``LiftRecipe`` in ``aspects.recipe`` -- and
    are kept here as a serialized payload. That keeps ``commit.py`` importable
    without either, which matters because the store and the history DAG only
    ever need the *hash*.
    """

    hash: str = PydanticField(..., description="Content hash of the recipe.")
    kind: str = PydanticField(..., description="Recipe flavour: merge3, merge or lift.")
    payload: dict[str, Any] = PydanticField(
        default_factory=dict,
        description="The serialized recipe, as produced by its ``to_dict()``.",
    )


Commit.model_rebuild()


def build_root_commit(
    manifest: GraphManifest,
    *,
    scope: str | None = None,
    label: str | None = None,
    created_at: str | None = None,
    notes: str | None = None,
) -> Commit:
    """Record *manifest* as a root that names its tree.

    The counterpart to :func:`build_commit` for an artifact that was not derived
    from anything this history holds -- pushed to a registry, seeded from a
    pack, or otherwise simply present. There is no base to diff against, so
    there are no ops: the commit asserts the tree and stops.

    That is deliberately not "a diff from an empty manifest". An empty
    ``GraphManifest`` is not constructible (it must carry at least one block),
    and the op vocabulary cannot build every block from nothing -- so a
    synthesized construction diff would fail for exactly the manifests a
    registry most often holds.

    Args:
        manifest: The artifact this root names.
        scope: Lineage name folded into the id. It separates two roots that
            name the same tree but belong to different lineages: a registry
            keyed by artifact passes the artifact id, so two artifacts whose
            first version has identical content keep one root each.
        label: Short human-readable name.
        created_at: ISO-8601 timestamp.
        notes: Free-form annotation.
    """
    tree = manifest_hash(manifest)
    return Commit(
        id=compute_commit_id(tree=tree, scope=scope),
        parents=[],
        ops=[],
        tree_before=None,
        tree=tree,
        scope=scope,
        kind="root",
        label=label,
        created_at=created_at,
        reversible=True,
        notes=notes,
    )


def build_commit(
    base: GraphManifest,
    ops: list[ManifestOp],
    *,
    parents: list[str] | None = None,
    kind: str = "edit",
    label: str | None = None,
    created_at: str | None = None,
    notes: str | None = None,
    recipe: RecipeRef | None = None,
    scope: str | None = None,
) -> Commit:
    """Apply *ops* to *base* and record the result as a :class:`Commit`.

    The ops are applied here rather than trusted, so both trees describe a
    transition that actually happened. Refuses an empty change set and one that
    leaves the manifest unchanged: a commit records a transition, and one that
    changes nothing would claim a change that did not happen.

    Args:
        base: The first parent's manifest state.
        ops: The change set to apply.
        parents: Parent commit ids, first parent first.
        kind: One of ``edit``, ``merge``, ``merge3``, ``revert``, ``lift``.
        label: Short human-readable name.
        created_at: ISO-8601 timestamp.
        notes: Free-form annotation.
        recipe: The recorded declaration, on merge, merge3 and lift commits.

    Raises:
        CommitError: The change set is empty, is a no-op, or *kind* is unknown.
    """
    from .apply import apply_evolution
    from .inverse import irreversible_reason

    if not ops:
        raise CommitError("a commit needs at least one operation")
    if kind not in COMMIT_KINDS:
        raise CommitError(
            f"unknown commit kind '{kind}'; expected one of {sorted(COMMIT_KINDS)}"
        )

    parent_ids = list(parents or [])
    before = manifest_hash(base)
    applied = apply_evolution(base, ops, bump_version=False, finish_init=False)
    after = manifest_hash(applied)
    if after == before:
        raise CommitError(
            "the operations leave the manifest unchanged; there is nothing to record"
        )

    return Commit(
        id=compute_commit_id(
            tree=after, ops=ops, parents=parent_ids, base=before, scope=scope
        ),
        parents=parent_ids,
        # Round-tripped through the codec on the way in, so a commit can only
        # ever hold ops that survive serialization -- the property replay
        # depends on. Also rejects the binary merge op, which no single
        # manifest transition can express.
        ops=ops_from_dicts(ops_to_dicts(list(ops))),
        tree_before=before,
        tree=after,
        scope=scope,
        kind=kind,
        label=label,
        created_at=created_at,
        reversible=all(irreversible_reason(op) is None for op in ops),
        recipe=recipe,
        notes=notes,
    )


def build_multi_parent_commit(
    first_parent: GraphManifest,
    merged: GraphManifest,
    *,
    parents: list[str],
    kind: str = "merge3",
    label: str | None = None,
    created_at: str | None = None,
    notes: str | None = None,
    recipe: RecipeRef | None = None,
    lead_ops: list[Any] | None = None,
    hints: RenameHints | None = None,
) -> Commit:
    """Record a merge as the diff from its **first parent** to *merged*.

    This is what makes a merge commit replayable by exactly the same machinery
    as an edit: the stored ops move first-parent → result, so first-parent
    replay and hash verification need no special case anywhere downstream.

    The diff is verified before it is stored -- if replaying the derived ops
    does not reproduce *merged*, that is raised here rather than written into
    history.

    Args:
        first_parent: Manifest state of the parent the ops are diffed from.
        merged: The merge result.
        parents: All parent commit ids, first parent first (at least two).
        kind: ``merge`` or ``merge3``.
        label: Short human-readable name.
        created_at: ISO-8601 timestamp.
        notes: Free-form annotation.
        recipe: The recorded resolution, so a re-merge can replay it.
        lead_ops: Ops the merge itself applied to the first parent, recorded
            ahead of the derived diff. A merge relabels each side before the
            union -- renames, and folds of several classes into one -- and a
            plain diff can see a fold only as an unrelated add and remove. The
            diff is then taken from the relabelled first parent.
        hints: Renames from the first parent (after *lead_ops*) to *merged*.
            The diff cannot tell a rename from a removal plus an addition, so a
            rename the merge brought in from another parent is recorded as one
            only with a hint (``CommitMerge.first_parent_hints``).

    Raises:
        CommitError: Fewer than two parents, lead ops that do not apply, or
            the derived diff does not reproduce *merged*.
    """
    from .apply import apply_evolution
    from .autogenerate import diff_manifests_verified
    from .hashing import manifest_hash

    if len(parents) < 2:
        raise CommitError(
            f"a {kind} commit needs at least two parents, got {len(parents)}"
        )

    lead = list(lead_ops or [])
    diff_base = first_parent
    if lead:
        try:
            diff_base = apply_evolution(
                first_parent, lead, bump_version=False, finish_init=False
            )
        except Exception as exc:
            raise CommitError(
                f"the merge's relabel of its first parent does not apply: {exc}"
            ) from exc

    derived, warnings = diff_manifests_verified(diff_base, merged, hints=hints)
    ops = [*lead, *derived]
    if not ops:
        raise CommitError(
            "the merge result is identical to its first parent; there is "
            "nothing to record"
        )
    if warnings:
        raise CommitError(
            "the derived merge diff does not fully reproduce the merged "
            "manifest, so it would not replay: " + "; ".join(warnings)
        )
    if lead and manifest_hash(
        apply_evolution(first_parent, ops, bump_version=False, finish_init=False)
    ) != manifest_hash(merged):
        raise CommitError(
            "the merge's relabel followed by the derived diff does not reproduce "
            "the merged manifest, so it would not replay"
        )

    return build_commit(
        first_parent,
        ops,
        parents=list(parents),
        kind=kind,
        label=label,
        created_at=created_at,
        notes=notes,
        recipe=recipe,
    )


def build_revert_commit(
    current: GraphManifest,
    commit: Commit,
    *,
    before: GraphManifest,
    parents: list[str],
    label: str | None = None,
    created_at: str | None = None,
) -> Commit:
    """A new commit that undoes *commit*, applied on top of *current*.

    Git-shaped, and deliberately not a "downgrade": history is append-only, so
    undoing a change is a new commit that moves forward, never an edit to what
    was recorded. Everything downstream -- replay, verification, the DAG -- then
    needs no notion of rewinding at all.

    Each inverse is derived against the state its op was applied to, rebuilt
    from *before*, and is exact or absent: an op with no inverse refuses the
    revert rather than produce a manifest that merely resembles the earlier
    state. The inverses are then applied to *current*; a later commit that
    changed what they touch makes that fail, and the revert is refused.

    Args:
        current: The manifest to apply the reverting ops to, normally the head.
        commit: The commit being undone.
        before: The manifest *commit* was applied to (see
            :func:`~graflo.architecture.evolution.history.checkout_parent`).
        parents: Parent commit ids for the new commit -- normally the head.
        label: Short human-readable name.
        created_at: ISO-8601 timestamp.

    Raises:
        CommitError: *before* is not *commit*'s starting tree, an operation has
            no inverse, or the inverses do not apply to *current*.
    """
    from .hashing import manifest_hash
    from .inverse import invert_ops

    if commit.tree_before is not None and manifest_hash(before) != commit.tree_before:
        raise CommitError(
            f"commit '{commit.short()}' starts from tree {commit.tree_before[:12]}, "
            f"not from the manifest given as its pre-state "
            f"({manifest_hash(before)[:12]})"
        )
    inverses, blockers = invert_ops(list(commit.ops), manifest=before)
    if blockers:
        raise CommitError(
            f"commit '{commit.short()}' cannot be reverted -- "
            + "; ".join(blockers)
            + ". Check out its parent instead."
        )

    try:
        return build_commit(
            current,
            inverses,
            parents=list(parents),
            kind="revert",
            label=label or f"revert {commit.short()}",
            created_at=created_at,
        )
    except Refusal as refused:
        raise CommitError(
            f"commit '{commit.short()}' cannot be reverted onto this head -- "
            f"{refused}. Check out its parent instead."
        ) from refused


__all__ = [
    "COMMIT_ID_LENGTH",
    "COMMIT_KINDS",
    "RECIPE_KINDS",
    "Commit",
    "CommitError",
    "CommitKind",
    "RecipeRef",
    "build_commit",
    "build_multi_parent_commit",
    "build_revert_commit",
    "compute_commit_id",
]
