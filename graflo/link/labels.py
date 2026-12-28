"""Who may see a fact, given who may see what it rests on.

Reserved properties, such as access zones, say who sees an element. A derived
fact takes them from its inputs: the statements and rows that give it. A
:class:`Labels` decides how; the caller of
:func:`~graflo.link.reconcile.reconcile_derived` supplies one that knows how its zones
nest, and :class:`UnionLabels` compares the values alone.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Protocol

Stamp = Mapping[str, Any]
"""Reserved properties and their values: ``{"access_zones": [1, 2]}``."""


class Labels(Protocol):
    """Computes the reserved properties of a fact from those of its inputs.

    Every stamp it is given sets each reserved property of the fact's type.
    """

    def label(self, derivations: Sequence[Sequence[Stamp]]) -> Stamp | None:
        """The reserved properties of a fact that any of *derivations* gives.

        One derivation is the inputs it needs together: whoever sees all of
        them may see the fact. ``None`` when no one may.
        """
        ...

    def admits(self, label: Stamp, support: Stamp) -> bool:
        """Whether everyone who sees an element with *label* may see *support*."""
        ...


class UnionLabels:
    """Labels by the values alone: a reader sees what carries one of its values.

    A list property takes the union over the derivations, and within one the
    values its inputs share; any other property must agree.
    """

    def label(self, derivations: Sequence[Sequence[Stamp]]) -> Stamp | None:
        found = [s for inputs in derivations if (s := self._joint(inputs)) is not None]
        if not found:
            return None
        out: dict[str, Any] = {}
        for name, first in found[0].items():
            values = [stamp[name] for stamp in found]
            if isinstance(first, list | tuple):
                out[name] = sorted({member for value in values for member in value})
            elif all(value == first for value in values):
                out[name] = first
            else:
                return None
        return out

    def _joint(self, inputs: Sequence[Stamp]) -> Stamp | None:
        out: dict[str, Any] = {}
        for name, first in inputs[0].items():
            values = [stamp[name] for stamp in inputs]
            if isinstance(first, list | tuple):
                shared = set(first).intersection(*values)
                if not shared:
                    return None
                out[name] = sorted(shared)
            elif all(value == first for value in values):
                out[name] = first
            else:
                return None
        return out

    def admits(self, label: Stamp, support: Stamp) -> bool:
        return all(
            set(value) <= set(support[name])
            if isinstance(value, list | tuple)
            else value == support[name]
            for name, value in label.items()
        )


__all__ = ["Labels", "Stamp", "UnionLabels"]
