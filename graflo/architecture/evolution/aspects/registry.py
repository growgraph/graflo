"""The aspects a manifest can be lifted with, by name.

Apart from the package's planners, so that a planner can ask what every aspect
declares without importing another aspect.
"""

from __future__ import annotations

from graflo.architecture.graph_types.identifiers import EdgeId

from .base import ACCESS, AGGREGATE, PROVENANCE, STATE, Aspect
from .provenance.vocabulary import MEMBER_VIA

ASPECTS: dict[str, Aspect] = {
    PROVENANCE: Aspect(
        name=PROVENANCE,
        description=(
            "SourceRecord and Agent with wasDerivedFrom and wasAttributedTo: "
            "where a fact came from and who produced it (PROV-O)."
        ),
        needs_spec=False,
        version=2,
        member_via=MEMBER_VIA,
    ),
    STATE: Aspect(
        name=STATE,
        description=(
            "<Type>State with a validity interval and <Type>Observation with a "
            "unit per row: how facts change and what was measured "
            "(PROV-O, SOSA, QUDT)."
        ),
        needs_spec=True,
        version=1,
    ),
    ACCESS: Aspect(
        name=ACCESS,
        description=(
            "A reserved access_zones label on declared types: the zone ids a "
            "writer stamps and a read guard checks."
        ),
        needs_spec=True,
        version=1,
    ),
    AGGREGATE: Aspect(
        name=AGGREGATE,
        description=(
            "maintained: true, with each resource's aggregate block and the "
            "member marks read from its pipeline: each record replaces what "
            "it wrote."
        ),
        needs_spec=False,
        version=1,
    ),
}

#: What ``graflo lift`` lifts when no aspect is named.
DEFAULT_ASPECTS: tuple[str, ...] = (PROVENANCE, STATE)


def member_via(vertex: str) -> EdgeId | None:
    """The edge an aspect fixes for the member type *vertex*, or ``None`` when none does."""
    return next(
        (a.member_via[vertex] for a in ASPECTS.values() if vertex in a.member_via),
        None,
    )


__all__ = ["ASPECTS", "DEFAULT_ASPECTS", "member_via"]
