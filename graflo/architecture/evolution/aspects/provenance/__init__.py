"""The ``provenance`` aspect: where a fact came from, who produced it, in which run (PROV-O)."""

from graflo.architecture.evolution.aspects.provenance.plan import plan_provenance
from graflo.architecture.evolution.aspects.provenance.vocabulary import (
    ACTIVITY,
    AGENT,
    SOURCE_RECORD,
    activity_vertex,
    agent_vertex,
    attributed_to_edge,
    derived_from_edge,
    generated_by_edge,
    source_record_vertex,
)

__all__ = [
    "ACTIVITY",
    "AGENT",
    "SOURCE_RECORD",
    "activity_vertex",
    "agent_vertex",
    "attributed_to_edge",
    "derived_from_edge",
    "generated_by_edge",
    "plan_provenance",
    "source_record_vertex",
]
