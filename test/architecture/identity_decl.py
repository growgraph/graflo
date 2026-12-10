"""Identity declarations written with their derivations beside the branches."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from graflo.architecture.evolution.alignment import IdentityPlan
from graflo.architecture.evolution.ops import DerivedKey


def split_identity(
    branches: Sequence[Any] | None, derive: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """``identity`` and ``derive`` for *branches*, a derivation standing for its name.

    A :class:`DerivedKey` among *branches* becomes the branch of its name
    and a ``derive`` entry after those of *derive*.
    """
    if branches is None:
        return {"identity": None, **({"derive": derive} if derive is not None else {})}
    names: list[Any] = []
    out = dict(derive or {})
    for branch in branches:
        if isinstance(branch, DerivedKey):
            out[branch.name] = branch.sources
            names.append(branch.name)
        else:
            names.append(branch)
    return {"identity": names, **({"derive": out} if out or derive is not None else {})}


def identity_plan(
    vertex: str,
    *branches: Any,
    at: Mapping[str, list[int]] | None = None,
    derive: Sequence[DerivedKey] = (),
    **kwargs: Any,
) -> IdentityPlan:
    """An :class:`IdentityPlan` for *branches*, a derivation standing for its name."""
    names = [b.name if isinstance(b, DerivedKey) else b for b in branches]
    derived = [*derive, *(b for b in branches if isinstance(b, DerivedKey))]
    return IdentityPlan(
        vertex=vertex,
        branches=tuple(names),
        at=dict(at or {}),
        derive=tuple(derived),
        **kwargs,
    )
