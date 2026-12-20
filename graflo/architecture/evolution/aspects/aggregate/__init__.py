"""The aggregate aspect: a manifest made maintained, its declarations read from its pipelines.

The lift writes every resource's ``aggregate`` block and the ``member_of`` mark
of each minted type a resource writes, then sets ``maintained: true``. It adds
no field to any type: the graph-tables store keeps each part's bookkeeping.
"""

from __future__ import annotations

from .plan import plan_aggregate

__all__ = ["plan_aggregate"]
