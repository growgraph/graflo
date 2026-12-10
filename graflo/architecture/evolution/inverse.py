"""Inverses for the subset of contract operations that have one.

Several ops are lossy — ``merge_vertices`` discards which source each property
came from, ``change_property_types`` discards the previous type when narrowing,
``sanitize`` and ``project_manifest`` drop material outright. There is no
information anywhere from which to reconstruct the prior state, so a generic
``downgrade()`` is not achievable and pretending otherwise would produce a
manifest that merely *looks* restored.

What is achievable is an inverse for the reversible subset, computed against the
**pre-state** manifest: inverting ``remove_vertices`` requires the removed
:class:`Vertex` models, and they exist only before the op runs.

:func:`invert_op` returns ``None`` for an irreversible op. Callers decide what
that means; :mod:`~graflo.architecture.evolution.revision` prefers replaying
from a base, which is always correct, and only falls back to inverses when no
base is available.
"""

from __future__ import annotations

import logging
from typing import Any

from graflo.architecture.contract.manifest import GraphManifest

from .ops import (
    ManifestOp,
)

logger = logging.getLogger(__name__)


def __getattr__(name: str) -> Any:
    """``IRREVERSIBLE`` and ``INVERTERS``, derived from the op laws.

    ``IRREVERSIBLE`` maps each irreversible op kind to why; ``INVERTERS`` maps
    each reversible kind to its inverse builder, ``(op, pre-state) -> inverse |
    None``. Together they partition the op vocabulary.
    """
    if name in ("IRREVERSIBLE", "INVERTERS"):
        from .laws import op_laws

        laws = op_laws().values()
        if name == "IRREVERSIBLE":
            return {r.kind: r.irreversible for r in laws if r.irreversible is not None}
        return {r.kind: r.invert for r in laws if r.invert is not None}
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def is_reversible(op: ManifestOp) -> bool:
    """Whether *op* has a total inverse."""
    return irreversible_reason(op) is None


def irreversible_reason(op: ManifestOp) -> str | None:
    """Why *op* cannot be inverted, or ``None`` when it can.

    The reason its laws give: the op kind's, or for a reversible kind, this
    instance's (``irreversible_when``). An object that is no op has none.
    """
    from .laws import find_laws

    laws = find_laws(op)
    if laws is None:
        return None
    if laws.irreversible is not None:
        return laws.irreversible
    return None if laws.irreversible_when is None else laws.irreversible_when(op)


def invert_op(op: ManifestOp, *, manifest: GraphManifest) -> ManifestOp | None:
    """The op undoing *op*, computed against the **pre-state** *manifest*.

    Returns ``None`` when *op* is irreversible, and when it is reversible in
    general but not from this *manifest*. *manifest* must be the manifest as it
    was *before* *op* was applied — that is where the information an inverse
    needs still exists.

    An inverse is exact or absent. The handlers derive a candidate from the op's
    payload, and the payload says what the op *named*, not what it *did*: a
    removal names a property the type never had and is skipped forward, a
    relation-addressed op meets edges that disagree, a removal cascades over
    elements no single op restores. So the candidate is replayed, and one that
    does not land back on *manifest* is not offered.
    """
    if not is_reversible(op):
        return None

    from .laws import laws_for

    handler = laws_for(op).invert
    if handler is None:
        logger.debug("no inverse handler for op %r", op.op)
        return None
    inverse = handler(op, manifest)
    if inverse is None or not _restores(manifest, op, inverse):
        return None
    return inverse


def _restores(manifest: GraphManifest, op: ManifestOp, inverse: ManifestOp) -> bool:
    """Whether *inverse* after *op* lands back on *manifest*, by content hash."""
    from .apply import apply_evolution
    from .hashing import manifest_hash

    try:
        round_trip = apply_evolution(
            manifest, [op, inverse], bump_version=False, finish_init=False
        )
    except ValueError:
        return False
    return manifest_hash(round_trip) == manifest_hash(manifest)


def invert_ops(
    ops: list[ManifestOp], *, manifest: GraphManifest
) -> tuple[list[ManifestOp], list[str]]:
    """Inverses for *ops* in reverse order, plus reasons for any that lack one.

    Each inverse is computed against the state *before* its own op, so the ops
    are replayed forward to reconstruct those intermediate states.
    """
    from .apply import apply_evolution
    from .hashing import manifest_hash

    states: list[GraphManifest] = [manifest]
    current = manifest
    for op in ops:
        current = apply_evolution(current, [op], bump_version=False, finish_init=False)
        states.append(current)

    inverses: list[ManifestOp] = []
    blockers: list[str] = []
    for index in range(len(ops) - 1, -1, -1):
        op = ops[index]
        reason = irreversible_reason(op)
        if reason is not None:
            blockers.append(f"{op.op}: {reason}")
            continue
        inverse = invert_op(op, manifest=states[index])
        if inverse is None:
            if manifest_hash(states[index]) == manifest_hash(states[index + 1]):
                # The forward op changed nothing (every entry it named was
                # already there), so the identity is its inverse.
                continue
            blockers.append(f"{op.op}: no inverse could be derived")
            continue
        inverses.append(inverse)
    return inverses, blockers


def inverse_per_op(
    ops: list[ManifestOp], *, manifest: GraphManifest
) -> list[ManifestOp | None]:
    """Each op's inverse, aligned with *ops*; ``None`` where there is none.

    Each inverse is computed against the state before its own op, as in
    :func:`invert_ops`. An op that changed nothing also gets ``None``.
    """
    from .apply import apply_evolution

    out: list[ManifestOp | None] = []
    current = manifest
    for op in ops:
        out.append(invert_op(op, manifest=current))
        current = apply_evolution(current, [op], bump_version=False, finish_init=False)
    return out


__all__ = [
    "INVERTERS",  # noqa: F822 - derived in __getattr__
    "IRREVERSIBLE",  # noqa: F822 - derived in __getattr__
    "invert_op",
    "invert_ops",
    "irreversible_reason",
    "is_reversible",
]
