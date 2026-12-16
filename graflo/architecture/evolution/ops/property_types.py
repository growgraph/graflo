"""Ops that change the declared type of vertex and edge properties."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import ClassVar, Literal

from pydantic import Field as PydanticField
from pydantic import model_validator

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.schema.vertex import (
    PropertyType,
)

from .edges import EdgeSelector, validate_per_edge


class PropertyTypeSpec(ConfigBaseModel):
    """Target logical type for one property."""

    type: PropertyType | None = PydanticField(
        ...,
        description="New logical property type; ``None`` clears the declared type.",
    )
    item_type: PropertyType | None = PydanticField(
        default=None,
        description="Element type, required when ``type`` is ``LIST``.",
    )

    @model_validator(mode="after")
    def _validate_item_type(self) -> PropertyTypeSpec:
        if self.type == PropertyType.LIST and self.item_type is None:
            raise ValueError("a LIST property type requires item_type")
        if self.type != PropertyType.LIST and self.item_type is not None:
            raise ValueError("item_type is only meaningful for a LIST property type")
        return self


class EdgePropertyTypes(EdgeSelector):
    """Retypes on one edge triple."""

    RENAMED: ClassVar[Mapping[str, str]] = MappingProxyType({"fields": "properties"})

    properties: dict[str, PropertyTypeSpec] = PydanticField(
        ..., description="``{property: {type, item_type}}``.", min_length=1
    )


class ChangePropertyTypesOp(ConfigBaseModel):
    """Set the logical type of existing vertex or edge properties.

    Makes the differ's ``CHANGE_VERTEX_FIELD_TYPE`` / ``CHANGE_EDGE_FIELD_TYPE``
    authorable. Targets are validated against the profile's ``db_flavor`` so an
    unsupported type fails here rather than at define time.
    """

    op: Literal["change_property_types"] = "change_property_types"
    vertices: dict[str, dict[str, PropertyTypeSpec]] = PydanticField(
        default_factory=dict,
        description="``{vertex_name: {property_name: {type, item_type}}}``.",
    )
    edges: dict[str, dict[str, PropertyTypeSpec]] = PydanticField(
        default_factory=dict,
        description="``{relation_name: {property_name: {type, item_type}}}``.",
    )
    per_edge: list[EdgePropertyTypes] = PydanticField(
        default_factory=list,
        description="Retypes on single edge triples, including an edge with no relation.",
    )

    @model_validator(mode="after")
    def _require_a_target(self) -> ChangePropertyTypesOp:
        if not self.vertices and not self.edges and not self.per_edge:
            raise ValueError(
                "change_property_types requires at least one of vertices, edges or per_edge"
            )
        if self.per_edge:
            validate_per_edge(
                self.edges,
                self.per_edge,
                lambda entry: entry.properties,
                kind="change_property_types",
            )
        return self

    def edge_changes_for(
        self, edge_id: tuple[str, str, str | None]
    ) -> dict[str, PropertyTypeSpec]:
        """The retypes that reach the edge *edge_id*, from either form."""
        out = dict(self.edges.get(edge_id[2], {})) if edge_id[2] is not None else {}
        for entry in self.per_edge:
            if entry.edge_id() == edge_id:
                out |= entry.properties
        return out


class MergePropertyTypes(ConfigBaseModel):
    """The type of a merged property, declared on the merge by its merged names.

    Keyed by the class or relation name and the property name the **merged**
    manifest carries. The merge retypes every member, on either side, that
    carries the property (under whatever spelling it is renamed from) before
    folding it, so members that disagree on a type merge into the declared one.
    Members that do not carry the property are left alone.
    """

    vertices: dict[str, dict[str, PropertyTypeSpec]] = PydanticField(
        default_factory=dict,
        description="``{merged_vertex: {merged_property: {type, item_type}}}``.",
    )
    edges: dict[str, dict[str, PropertyTypeSpec]] = PydanticField(
        default_factory=dict,
        description="``{merged_relation: {property: {type, item_type}}}``.",
    )

    @model_validator(mode="after")
    def _require_a_target(self) -> MergePropertyTypes:
        if not self.vertices and not self.edges:
            raise ValueError(
                "property_types requires at least one of vertices or edges"
            )
        return self
