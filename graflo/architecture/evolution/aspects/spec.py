"""What a caller must declare for a lift, and what the lift works out itself.

The split is not arbitrary. A lift can see *structure* -- which edges leave
``directed`` unstated, which types have no grounding, where a property is a
float with no unit -- but it cannot see *meaning*. Nothing in a schema says that
``Machine`` denotes a ``sosa:FeatureOfInterest``, or that ``temp_c``
is degrees Celsius rather than a count, or that ``status`` is a fact that
changes over time while ``serial_number`` is not. Those are the things this
spec carries, and the reason the ``state`` aspect requires it.

Everything else is mechanical and never appears here: undeclared directionality,
the scaffolding types and their groundings, the provenance edges. The
``provenance`` aspect needs no spec at all.
"""

from __future__ import annotations

from typing import Literal

from pydantic import Field as PydanticField
from pydantic import model_validator

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.ingestion.aggregate import (
    AggregateChoices,
    ContainerWriterChoices,
)
from graflo.architecture.schema.edge_ref import EdgeRef
from graflo.architecture.schema.vertex import PropertyMerge


class Grounding(ConfigBaseModel):
    """An external-vocabulary anchor a caller asserts for one element."""

    iri: str | None = PydanticField(
        default=None, description="IRI of the concept this element denotes."
    )
    exact_match: list[str] = PydanticField(
        default_factory=list, description="IRIs asserted equivalent to it."
    )
    synonyms: list[str] = PydanticField(
        default_factory=list, description="Alternative labels an agent may meet."
    )

    @model_validator(mode="after")
    def _validate_says_something(self) -> Grounding:
        if not self.iri and not self.exact_match and not self.synonyms:
            raise ValueError(
                "a grounding must carry at least one of iri, exact_match, synonyms"
            )
        return self


class EdgeGrounding(Grounding):
    """A grounding addressed at one edge triple."""

    source: str = PydanticField(..., description="Source vertex type name.")
    target: str = PydanticField(..., description="Target vertex type name.")
    relation: str | None = PydanticField(default=None, description="Relation name.")


class DerivedTypes(ConfigBaseModel):
    """The types reconcile alone writes; no resource states them as facts."""

    vertices: list[str] = PydanticField(
        default_factory=list, description="Vertex type names."
    )
    edges: list[EdgeRef] = PydanticField(
        default_factory=list, description="Edge types, addressed by triple."
    )

    @model_validator(mode="after")
    def _each_once(self) -> DerivedTypes:
        named = [*self.vertices, *(edge.edge_id for edge in self.edges)]
        if twice := sorted({str(n) for n in named if named.count(n) > 1}):
            raise ValueError(f"derived names {twice} more than once")
        return self


class LiftSpec(ConfigBaseModel):
    """The semantic input to :func:`~graflo.architecture.evolution.aspects.plan_lift`."""

    grounding: dict[str, Grounding] = PydanticField(
        default_factory=dict,
        description="Per-vertex grounding: ``{type_name: Grounding}``.",
    )
    edge_grounding: list[EdgeGrounding] = PydanticField(
        default_factory=list,
        description="Per-edge grounding, addressed by triple.",
    )
    identity: dict[str, list[str]] = PydanticField(
        default_factory=dict,
        description=(
            "Explicit identity for types that would otherwise fall back to "
            "``identity_from_all_properties``. Required only for those."
        ),
    )
    stateful: dict[str, list[str]] = PydanticField(
        default_factory=dict,
        description=(
            "Per-type facts that change: ``{type_name: [name, ...]}``, each a "
            "property or a single-valued relation (``merge: replace``) from that "
            "type. Each named type gains a ``<Type>State`` carrying them over a "
            "validity interval; a relation's column holds its target's key."
        ),
    )
    observed: list[str] = PydanticField(
        default_factory=list,
        description=(
            "Types that gain a ``<Type>Observation`` scaffold for measurements "
            "taken of them at a time."
        ),
    )
    measured: dict[str, str] = PydanticField(
        default_factory=dict,
        description=(
            "Units for existing properties, as ``{'Type.property': ucum_token}``. "
            "UCUM has no currency, so currency uses ISO-4217 (``USD``)."
        ),
    )
    provenance: bool = PydanticField(
        default=True,
        description=(
            "Lift the ``provenance`` aspect as well: ``SourceRecord`` and ``Agent`` "
            "with the edges that make 'where did this fact come from' answerable. "
            "``false`` leaves it out, as does not naming the aspect."
        ),
    )
    provenance_for: list[str] = PydanticField(
        default_factory=list,
        description=(
            "Existing types whose facts are read from a source record: each gains "
            "a ``wasDerivedFrom`` edge to ``SourceRecord``. The state and "
            "observation scaffolds get one regardless."
        ),
    )
    mentions_for: list[str] = PydanticField(
        default_factory=list,
        description=(
            "Existing types a source record can name: ``SourceRecord`` gains a "
            "``mentions`` edge to each."
        ),
    )
    access_for: dict[str, PropertyMerge] = PydanticField(
        default_factory=dict,
        description=(
            "The access aspect labels every vertex type with ``access_zones``; "
            "this names the merge mode of a type's zones on upsert where it is "
            "not ``replace``: ``union``. Plain manifests only."
        ),
    )
    access_edges: dict[str, PropertyMerge] = PydanticField(
        default_factory=dict,
        description=(
            "The access aspect labels every edge with ``access_zones``; this "
            "names the merge mode of a relation's zones on upsert where it is "
            "not ``replace``: ``union``. An edge with no relation takes "
            "``replace``. Plain manifests only."
        ),
    )
    aggregate: dict[str, AggregateChoices] = PydanticField(
        default_factory=dict,
        description=(
            "Per resource, what the ``aggregate`` aspect cannot read from its "
            "pipeline: the tombstone field, the version field, the "
            "``owner_property`` of each edge touching none of its roots, its edge "
            "roots and the root types it is an alternative writer of. A "
            "re-lift of a maintained manifest keeps what its blocks hold."
        ),
    )
    container_writers: dict[str, ContainerWriterChoices] = PydanticField(
        default_factory=dict,
        description=(
            "Per container writer, the root types it defines; the ``aggregate`` "
            "aspect writes its block: each root's properties no resource sets, "
            "the edges at the roots or their members no resource states, and "
            "the member marks of those members."
        ),
    )
    derived: DerivedTypes = PydanticField(
        default_factory=DerivedTypes,
        description=(
            "The vertex and edge types the ``aggregate`` aspect marks ``derived``: "
            "a record's output of them is kept as supports, and reconcile writes "
            "them. A re-lift keeps the marks the manifest holds."
        ),
    )
    retire: Literal["move", "keep"] = PydanticField(
        default="move",
        description=(
            "What happens to a property named in ``stateful``. ``move`` removes it "
            "from the entity, since a fact that changes over "
            "time does not belong on the thing it is about. ``keep`` leaves it as "
            "a denormalized current value beside the history."
        ),
    )

    @model_validator(mode="after")
    def _validate_measured_addresses(self) -> LiftSpec:
        bad = sorted(key for key in self.measured if key.count(".") != 1)
        if bad:
            raise ValueError(f"measured keys must read 'Type.property', got {bad}")
        return self

    def measured_for(self, vertex: str) -> dict[str, str]:
        """``{property: unit}`` for one type."""
        return {
            key.split(".", 1)[1]: unit
            for key, unit in self.measured.items()
            if key.split(".", 1)[0] == vertex
        }


__all__ = ["DerivedTypes", "EdgeGrounding", "Grounding", "LiftSpec"]
