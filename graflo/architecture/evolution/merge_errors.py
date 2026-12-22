"""The refusals :func:`~graflo.architecture.evolution.merge.merge_manifests` raises on names and identity."""

from __future__ import annotations

from typing import Literal

from graflo.architecture.refusal import Refusal, RefusalKind


class MergeNameConflictError(Refusal):
    """Two sides name one concept, alike or under different naming conventions.

    Distinct from ``MergeCanonicalConflictError`` in ``canonical.py``, which
    reports a *declared* CanonicalMap contradicting the op. This one fires on
    the residue neither side declared -- the undeclared path, where merge
    would otherwise produce two unrelated types with the data split between
    them and nothing raising.

    ``check`` names the rule that refused and ``subjects`` the names it is
    about, as :func:`~graflo.architecture.evolution.equivalence.subject` ids;
    see :class:`.Refusal`.
    """


class MergeIdentityError(Refusal):
    """A merged vertex's identity is ambiguous and nothing resolves it.

    Two or more cluster members disagree on their (canonical-name) identity
    field-set and the ``VertexEquivalence`` declares no ``identity``. The
    alternative -- silently taking the union of both field-sets as the new
    identity -- produces a natural key no record fully carries. Also raised
    for a declared ``identity`` some member cannot complete, or one whose
    funnel's synthetic ``id`` a member already declares as a property.

    ``subjects`` names the merged class and its disagreeing members, as
    :func:`~graflo.architecture.evolution.equivalence.subject` ids; it does not
    appear in the message.
    """

    def __init__(
        self,
        message: str,
        *,
        check: RefusalKind | Literal[""] = "",
        subjects: tuple[str, ...] = (),
    ) -> None:
        # The only refusal carrying a default check: every raise site is the
        # same rule, and three of them pass no subjects either.
        super().__init__(
            message, check=check or "identity-disagreement", subjects=subjects
        )


class MergeAggregateError(Refusal):
    """Two maintained manifests whose merge would break the aggregate contract.

    One side maintained and the other plain (``maintained-disagreement``), or
    one element written by a resource on each side (``two-writers``): a
    property of a root's group, a member edge or an edge root. ``subjects``
    names the element and both resources.
    """
