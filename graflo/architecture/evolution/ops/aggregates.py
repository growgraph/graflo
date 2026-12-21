"""Ops over the aggregate declarations: the manifest's flag, marks, members, resource blocks.

A plain manifest refuses the declarations and a maintained one needs them, so
the switch between the two is one op that carries them. The others edit the
declarations of a maintained manifest.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Literal

from pydantic import Field as PydanticField
from pydantic import model_validator

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.ingestion.aggregate import ResourceAggregate
from graflo.architecture.schema.edge_ref import EdgeRef
from graflo.architecture.schema.vertex import MemberOf


class VertexMarks(ConfigBaseModel):
    """The ``derived`` and ``writer`` marks of one vertex type, stated whole."""

    derived: bool = PydanticField(
        default=False, description="The type's ``derived`` mark."
    )
    writer: Literal["container"] | None = PydanticField(
        default=None, description="The type's ``writer`` mark."
    )


class EdgeMarks(EdgeRef):
    """The ``derived`` mark of one edge type, stated whole."""

    derived: bool = PydanticField(
        default=False, description="The edge type's ``derived`` mark."
    )


def _unique_edges(entries: Sequence[EdgeRef], kind: str) -> None:
    edge_ids = [entry.edge_id for entry in entries]
    if len(edge_ids) != len(set(edge_ids)):
        raise ValueError(f"{kind}: edges entries must be unique by edge")


class TypeMarks(ConfigBaseModel):
    """The ``derived`` and ``writer`` marks of vertex and edge types."""

    vertices: dict[str, VertexMarks] = PydanticField(
        default_factory=dict, description="``{vertex_name: VertexMarks}``."
    )
    edges: list[EdgeMarks] = PydanticField(
        default_factory=list, description="One entry per edge type."
    )

    @model_validator(mode="after")
    def _unique(self) -> TypeMarks:
        _unique_edges(self.edges, "marks")
        return self


class SetMaintainedOp(ConfigBaseModel):
    """Make the manifest maintained, with its declarations, or plain again, without them."""

    op: Literal["set_maintained"] = "set_maintained"
    maintained: bool = PydanticField(
        ..., description="The manifest's ``maintained`` field after the op."
    )
    aggregates: dict[str, ResourceAggregate] = PydanticField(
        default_factory=dict,
        description=(
            "With ``maintained: true``, the aggregate block of every resource: "
            "``{resource_name: ResourceAggregate}``."
        ),
    )
    member_of: dict[str, MemberOf] = PydanticField(
        default_factory=dict,
        description=(
            "With ``maintained: true``, the member mark of each member type: "
            "``{vertex_name: MemberOf}``."
        ),
    )
    marks: TypeMarks = PydanticField(
        default_factory=TypeMarks,
        description=(
            "With ``maintained: true``, the ``derived`` and ``writer`` marks of "
            "each marked type; a type it leaves out is unmarked."
        ),
    )

    @model_validator(mode="after")
    def _declarations_only_when_maintained(self) -> SetMaintainedOp:
        if not self.maintained and (
            self.aggregates or self.member_of or self.marks.vertices or self.marks.edges
        ):
            raise ValueError(
                "set_maintained: making a manifest plain removes its declarations; "
                "it carries none"
            )
        return self


class SetTypeMarksOp(ConfigBaseModel):
    """Set the ``derived`` and ``writer`` marks of types of a maintained manifest, whole."""

    op: Literal["set_type_marks"] = "set_type_marks"
    vertices: dict[str, VertexMarks] = PydanticField(
        default_factory=dict,
        description="Per-vertex marks: ``{vertex_name: VertexMarks}``.",
    )
    edges: list[EdgeMarks] = PydanticField(
        default_factory=list, description="Per-edge marks, one entry per edge type."
    )

    @model_validator(mode="after")
    def _names_a_type(self) -> SetTypeMarksOp:
        if not self.vertices and not self.edges:
            raise ValueError("set_type_marks: name at least one vertex or edge type")
        _unique_edges(self.edges, "set_type_marks")
        return self


class SetVertexMemberOfOp(ConfigBaseModel):
    """Declare, replace or clear the root that natural vertex types of a maintained manifest are members of.

    A ``hash`` or ``blank`` type's mark is read from the ingestion model.
    """

    op: Literal["set_vertex_member_of"] = "set_vertex_member_of"
    member_of: dict[str, MemberOf | None] = PydanticField(
        ...,
        description=(
            "Per-vertex member mark: ``{vertex_name: MemberOf}``. ``None`` "
            "clears it, which is what makes the op invertible."
        ),
        min_length=1,
    )


class SetResourceAggregatesOp(ConfigBaseModel):
    """Replace the aggregate block of resources of a maintained manifest."""

    op: Literal["set_resource_aggregates"] = "set_resource_aggregates"
    aggregates: dict[str, ResourceAggregate] = PydanticField(
        ...,
        description="Per-resource block: ``{resource_name: ResourceAggregate}``.",
        min_length=1,
    )


__all__ = [
    "EdgeMarks",
    "SetMaintainedOp",
    "SetResourceAggregatesOp",
    "SetTypeMarksOp",
    "SetVertexMemberOfOp",
    "TypeMarks",
    "VertexMarks",
]
