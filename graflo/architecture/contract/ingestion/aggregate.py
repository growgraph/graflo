"""A resource's aggregate block: what one record of the resource defines.

On a maintained manifest every resource carries one. A record defines its part
of each root it yields: the root's properties in the resource's property group,
the members reached through its via edges, and its member edges. A new version
of the record replaces that part; a tombstone removes it.
"""

from __future__ import annotations

from pydantic import Field as PydanticField

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.graph_types import EdgeId


class AggregateEdge(ConfigBaseModel):
    """An edge type the resource's records state, inside the aggregate of one root."""

    source: str = PydanticField(..., description="Edge source vertex type.")
    target: str = PydanticField(..., description="Edge target vertex type.")
    relation: str | None = PydanticField(default=None, description="Edge relation.")
    owner_property: str | None = PydanticField(
        default=None,
        description=(
            "Edge identity property holding the key of the root the edge belongs "
            "to, for an edge neither of whose endpoints is a root or member of "
            "the resource."
        ),
    )

    @property
    def edge_id(self) -> EdgeId:
        return self.source, self.target, self.relation


class AggregateRoot(ConfigBaseModel):
    """A root type a resource's records define, with the resource's property group of it."""

    type: str = PydanticField(..., description="The root vertex type.")
    properties: list[str] = PydanticField(
        default_factory=list,
        description=(
            "The resource's property group: the properties its records set, "
            "identity excluded. The groups of one root type are disjoint across "
            "writers."
        ),
    )


class ResourceAggregate(ConfigBaseModel):
    """What a resource's records define on a maintained manifest."""

    defines: list[AggregateRoot] = PydanticField(
        default_factory=list,
        description=(
            "The root types whose part the resource's records define, each with "
            "its property group; a record is about one vertex of each."
        ),
    )
    edges: list[AggregateEdge] = PydanticField(
        default_factory=list,
        description=(
            "The member edges the resource's records state, via edges included."
        ),
    )
    deleted: str | None = PydanticField(
        default=None,
        description=(
            "Boolean field of the record after the resource's transforms; a "
            "record where it is true is a tombstone, which removes the "
            "resource's part of every root it yields."
        ),
    )
    version: str | None = PydanticField(
        default=None,
        description=(
            "Field of the record after the resource's transforms that orders the "
            "versions of one record; an older version is skipped."
        ),
    )

    @property
    def root_types(self) -> list[str]:
        """The root types :attr:`defines` names, in order."""
        return [root.type for root in self.defines]

    def owner_side(
        self, edge: AggregateEdge, members: dict[str, str]
    ) -> tuple[str, str] | None:
        """The root *edge* belongs to and the end it is read from, or None for ``owner_property``.

        The source end wins when both qualify. An end that is a member of a root
        the resource defines makes the edge that root's.

        Args:
            edge: One of :attr:`edges`.
            members: Each member type of the schema, mapped to its root type.
        """
        defined = set(self.root_types)
        for end, side in ((edge.source, "source"), (edge.target, "target")):
            if end in defined:
                return end, side
        for end, side in ((edge.source, "source"), (edge.target, "target")):
            if members.get(end) in defined:
                return members[end], side
        return None


__all__ = ["AggregateEdge", "AggregateRoot", "ResourceAggregate"]
