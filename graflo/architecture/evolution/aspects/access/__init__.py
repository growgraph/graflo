"""The access aspect: integer zone labels on declared types.

The lift adds one reserved property, ``access_zones: list[int]``, to every vertex
type and edge of the manifest. What a zone is and who opens it is not
part of the graph: a caller stamps writes with zone ids and reads with a guard
built from ``ANY_IN`` over the zones a reader opens.
"""

from __future__ import annotations

from .plan import ACCESS_ZONES, access_property, plan_access

__all__ = ["ACCESS_ZONES", "access_property", "plan_access"]
