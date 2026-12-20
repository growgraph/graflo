"""Ops over the aggregate declarations: the manifest's flag, members, resource blocks.

A plain manifest refuses the declarations and a maintained one needs them, so
the switch between the two is one op that carries them. The other two edit the
declarations of a maintained manifest.
"""

from __future__ import annotations

from typing import Literal

from pydantic import Field as PydanticField
from pydantic import model_validator

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.ingestion.aggregate import ResourceAggregate
from graflo.architecture.schema.vertex import MemberOf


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

    @model_validator(mode="after")
    def _declarations_only_when_maintained(self) -> SetMaintainedOp:
        if not self.maintained and (self.aggregates or self.member_of):
            raise ValueError(
                "set_maintained: making a manifest plain removes its declarations; "
                "it carries none"
            )
        return self


class SetVertexMemberOfOp(ConfigBaseModel):
    """Declare, replace or clear the root that vertex types of a maintained manifest are members of."""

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


__all__ = ["SetMaintainedOp", "SetResourceAggregatesOp", "SetVertexMemberOfOp"]
