"""The laws of every evolution op, and the registry the runtime dispatches on.

Each op family has a module here, mirroring :mod:`..ops`: it holds how its ops
apply, what they write and read, how they are undone, and how a merge splits
them, and registers one :class:`OpLaws` per op with :func:`register`. Applying,
footprints, inversion and the three-way merge read the record through
:func:`laws_for`; the tables other modules export (``WRITES``, ``READS``,
``INVERTERS``, ``IRREVERSIBLE``, ``INGESTION_REWRITING_OPS``) are derived from
it. The registry is checked against the op vocabulary when this package is
imported: an op with no record, or a record for no op, fails the import.

Adding an op: its model in ``ops/<family>.py``, its laws and one
:func:`register` call in ``laws/<family>.py``.
"""

from __future__ import annotations

import typing
from collections.abc import Callable, Generator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel

from .. import ops

if TYPE_CHECKING:
    from graflo.architecture.contract.manifest import GraphManifest

    from ..footprint import RelationAliases, Slot

#: How an op divides into one op per slot: each payload field to split, and how.
#: ``items`` splits a list per element, ``keys`` a mapping per key, ``entries`` a
#: mapping per key *and* per element (or inner key) under it, ``relation`` a
#: list of edges per relation.
SplitShape = tuple[tuple[str, str], ...]

#: Groups the pieces of a split op (one op each, in order) that must apply
#: together, given the base: a partition of their indices.
Joined = Callable[[list[Any], "GraphManifest | None"], list[list[int]]]


@dataclass(frozen=True)
class OpLaws:
    """What one op type does, as the runtime and the laws see it.

    Attributes:
        kind: The op's ``op`` literal.
        apply: Applies the op to a manifest in place; refuses with
            :class:`~graflo.architecture.refusal.OpRefusal`.
        writes: The slots the op changes, given the base it applies to, or
            ``None`` for what the op names alone (:func:`..footprint.op_slots`).
        reads: The slots the op needs and does not change, given the base it
            applies to (:func:`..footprint.op_reads`).
        invert: Builds the op undoing it from the pre-state, or ``None`` when
            this pre-state admits none; ``None`` for an irreversible op.
        irreversible: Why the op cannot be undone; ``None`` for a reversible op.
            Exactly one of *invert* and *irreversible* is set.
        irreversible_when: For a reversible op, why this instance cannot be
            undone, or ``None`` when it can.
        split: How a merge divides the op into one op per slot; ``None`` for
            an op that is never split.
        joined: Which pieces of a split stay one op, given the base: groups
            of piece indices, each applied whole. ``None`` when every piece
            stands alone. A piece is valid only beside the others when the
            op's validity is a property of several slots together.
        rewrites_ingestion: Whether the op's effect extends past ``schema``
            into ``ingestion_model``.
        states_declarations: Whether the op states aggregate declarations
            whole, so a maintained manifest's declarations are not re-read
            from its ingestion model after it.
        renames: Whether the op moves a thing to a new name, so what was
            applied to the old name travels with it.
        summary: One line naming what the op acts on, for a plan's text;
            ``None`` to describe it by its payload.
    """

    kind: str
    apply: Callable[[GraphManifest, Any], None]
    writes: Callable[[Any, GraphManifest | None], set[Slot]]
    reads: Callable[[Any, GraphManifest | None, RelationAliases | None], set[Slot]]
    invert: Callable[[Any, GraphManifest], Any] | None
    irreversible: str | None
    irreversible_when: Callable[[Any], str | None] | None = None
    split: SplitShape | None = None
    joined: Joined | None = None
    rewrites_ingestion: bool = False
    states_declarations: bool = False
    renames: bool = False
    summary: Callable[[Any], str] | None = None

    def __post_init__(self) -> None:
        if (self.invert is None) == (self.irreversible is None):
            raise ValueError(
                f"{self.kind}: an op is either invertible or irreversible, not "
                "both or neither"
            )
        if self.irreversible_when is not None and self.invert is None:
            raise ValueError(
                f"{self.kind}: only an invertible op can be irreversible per instance"
            )


def op_models() -> tuple[type[BaseModel], ...]:
    """Every op model in the vocabulary (the members of ``ManifestOp``)."""
    return typing.get_args(typing.get_args(ops.ManifestOp)[0])


def op_kind(model: type[BaseModel]) -> str:
    """The ``op`` literal of an op model."""
    return model.model_fields["op"].default


_REGISTRY: dict[type, OpLaws] = {}


def register(
    model: type[BaseModel],
    *,
    apply: Callable[[GraphManifest, Any], None],
    writes: Callable[[Any, GraphManifest | None], set[Slot]],
    reads: Callable[[Any, GraphManifest | None, RelationAliases | None], set[Slot]],
    invert: Callable[[Any, GraphManifest], Any] | None = None,
    irreversible: str | None = None,
    irreversible_when: Callable[[Any], str | None] | None = None,
    split: SplitShape | None = None,
    joined: Joined | None = None,
    rewrites_ingestion: bool = False,
    states_declarations: bool = False,
    renames: bool = False,
    summary: Callable[[Any], str] | None = None,
) -> None:
    """Record the laws of *model*; each op model is registered exactly once.

    Raises:
        TypeError: *model* is already registered.
    """
    if model in _REGISTRY:
        raise TypeError(f"laws for {model.__name__} registered twice")
    _REGISTRY[model] = OpLaws(
        kind=op_kind(model),
        apply=apply,
        writes=writes,
        reads=reads,
        invert=invert,
        irreversible=irreversible,
        irreversible_when=irreversible_when,
        split=split,
        joined=joined,
        rewrites_ingestion=rewrites_ingestion,
        states_declarations=states_declarations,
        renames=renames,
        summary=summary,
    )


def op_laws() -> dict[type, OpLaws]:
    """One :class:`OpLaws` per op model, keyed on the model."""
    return dict(_REGISTRY)


def laws_for(op: Any) -> OpLaws:
    """The :class:`OpLaws` of *op*'s type.

    Raises:
        TypeError: for an object that is not an op of the vocabulary.
    """
    laws = _REGISTRY.get(type(op))
    if laws is None:
        raise TypeError(f"not an evolution op: {type(op)!r}")
    return laws


def find_laws(op: Any) -> OpLaws | None:
    """The :class:`OpLaws` of *op*'s type, or ``None`` for a non-op."""
    return _REGISTRY.get(type(op))


#: Whether :func:`apply_op` checks each op against its footprint.
_CHECKING: ContextVar[bool] = ContextVar("graflo_footprint_checking", default=False)


class FootprintError(RuntimeError):
    """An op changed a resource or the bindings outside its declared footprint.

    A defect in the op's laws, not in the op: a merge takes the op as
    independent of an edit there, so the merged result would depend on order.
    """


@contextmanager
def checking_footprints() -> Generator[None]:
    """Within the block, :func:`apply_op` checks every op against its footprint."""
    token = _CHECKING.set(True)
    try:
        yield
    finally:
        _CHECKING.reset(token)


def apply_op(target: GraphManifest, op: Any) -> None:
    """Apply *op* to *target* in place, by its laws.

    On a maintained manifest the aggregate declarations then follow what the
    resources write (:func:`.aggregates.reinfer_declarations`), unless the op
    states them whole. They are a function of the rest of the manifest and the
    author's choices, so that step lies outside every footprint.

    Under :func:`checking_footprints`, the op's cascade must keep to its
    footprint (:func:`..footprint.op_slots`, taken on *target* before the
    op): every resource, resource name and the bindings it does not cover come
    through unchanged, and each pipeline step the cascade rewrites reads
    something the op writes (:func:`..pipeline_fold.checking_steps`).

    Raises:
        TypeError: for an object that is not an op of the vocabulary.
        FootprintError: under checking, for a change the footprint misses.
        OpRefusal: ``invalid-result`` when a maintained manifest's ingestion
            model no longer places its declarations, or the result does not load.
    """
    apply_alone(target, op)
    follow_declarations(target, op)


def apply_alone(target: GraphManifest, op: Any) -> None:
    """:func:`apply_op` without the step that makes the declarations follow."""
    _apply_checked(target, op, laws_for(op))


def follow_declarations(target: GraphManifest, op: Any) -> None:
    """Make a maintained *target*'s declarations follow what *op* left.

    Raises:
        OpRefusal: ``invalid-result`` when they cannot; a later op may still
            make them.
    """
    laws = laws_for(op)
    if not laws.states_declarations:
        from .aggregates import reinfer_declarations

        reinfer_declarations(target, laws.kind)


def _apply_checked(target: GraphManifest, op: Any, laws: OpLaws) -> None:
    """Apply *op* by *laws*; under checking, against its footprint."""
    from ..footprint import covers, describe_slot, op_slots
    from ..pipeline_fold import checking_steps

    if not _CHECKING.get():
        laws.apply(target, op)
        return
    writes = op_slots(op, target)
    before = _cascade_parts(target)
    with checking_steps(writes, target):
        laws.apply(target, op)
    after = _cascade_parts(target)
    leaked = sorted(
        slot
        for slot in before.keys() | after.keys()
        if before.get(slot) != after.get(slot)
        and not any(covers(write, slot) for write in writes)
    )
    if leaked:
        raise FootprintError(
            f"{laws.kind} changed what its footprint does not declare: "
            + ", ".join(describe_slot(slot) for slot in leaked)
        )


def _cascade_parts(target: GraphManifest) -> dict[Slot, Any]:
    """What a cascade may rewrite in *target*, by slot: resources, their names, bindings."""
    from ..footprint import resource_name_slot, resource_slot

    parts: dict[Slot, Any] = {}
    if target.ingestion_model is not None:
        for resource in target.ingestion_model.resources:
            parts[resource_slot(resource.name)] = resource.to_minimal_canonical_dict()
            parts[resource_name_slot(resource.name)] = True
    if target.bindings is not None:
        parts[("bindings",)] = target.bindings.to_minimal_canonical_dict()
    return parts


def _check_total() -> None:
    """Refuse a registry that misses an op of the vocabulary or names another."""
    models = set(op_models())
    missing = sorted(m.__name__ for m in models - set(_REGISTRY))
    extra = sorted(m.__name__ for m in set(_REGISTRY) - models)
    if missing or extra:
        raise LookupError(
            f"op laws do not match the vocabulary: no laws for {missing}, "
            f"laws for no op {extra}"
        )


# The families register on import; the order is irrelevant.
from . import (  # noqa: F401 - imported for their registrations
    aggregates,
    canonical,
    edges,
    identities,
    indexes,
    inverses,
    manifest,
    merge,
    property_types,
    resources,
    semantics,
    vertices,
)

_check_total()

__all__ = [
    "FootprintError",
    "Joined",
    "OpLaws",
    "SplitShape",
    "apply_op",
    "checking_footprints",
    "find_laws",
    "laws_for",
    "op_kind",
    "op_laws",
    "op_models",
    "register",
]
