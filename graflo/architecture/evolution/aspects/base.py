"""What every aspect shares: the refusal, and the entry that names it."""

from __future__ import annotations

from pydantic import Field as PydanticField

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.graph_types.identifiers import EdgeId

#: The aspects' names, as a caller addresses them (``--aspect NAME``).
PROVENANCE = "provenance"
STATE = "state"
ACCESS = "access"
AGGREGATE = "aggregate"


class LiftError(ValueError):
    """The lift cannot be planned, and the message says which declaration is missing.

    Raised rather than guessed. Every case here is one where the planner can see
    that something is wrong but not what the right answer is -- an ungrounded
    type, a name it would have to overwrite, a property it was told to move that
    is part of the key.
    """


class Aspect(ConfigBaseModel):
    """One cross-cutting vocabulary a manifest can be lifted with.

    An aspect is domain-free: it adds the types and relations that let a
    schema say something every domain needs to say -- where a fact came from,
    how a fact changes over time -- grounded in a standard vocabulary.

    Attributes:
        name: How the CLI and a caller address it (``--aspect NAME``).
        description: One line, for listings.
        needs_spec: Whether planning it needs declarations only a
            :class:`~graflo.architecture.evolution.aspects.spec.LiftSpec` carries.
        version: Bumped when the vocabulary, or what the planner emits for a
            given spec, changes. A recorded lift names it, so a re-lift can
            tell which aspects moved since.
        member_via: For each type of the vocabulary whose key depends on its
            root, the one edge that reaches it; the ``aggregate`` aspect makes
            the type a member through it.
    """

    name: str = PydanticField(..., min_length=1)
    description: str
    needs_spec: bool
    version: int = PydanticField(..., ge=1)
    member_via: dict[str, EdgeId] = PydanticField(default_factory=dict)


__all__ = ["Aspect", "LiftError"]
