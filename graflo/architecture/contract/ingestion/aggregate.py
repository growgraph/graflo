"""A resource's aggregate block: what one record of the resource defines.

On a maintained manifest every resource carries one. A record defines its part
of each root it yields: the root's properties in the resource's property group,
the members reached through its via edges, and its member edges. A new version
of the record replaces that part; a tombstone removes it. A record that is one
edge defines that edge as its root: on a resource that defines no vertex, each
edge it writes; beside a vertex root, the edges its author names (a link table,
one row per edge).
"""

from __future__ import annotations

from collections.abc import Mapping

from pydantic import Field as PydanticField
from pydantic import model_validator

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.graph_types import EdgeId
from graflo.architecture.schema.edge_ref import EdgeRef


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
            "writers, alternative ones excepted."
        ),
    )
    alternative: bool = PydanticField(
        default=False,
        description=(
            "Whether the writer is one of the type's alternative writers, which "
            "may name the same properties of it and the same edges at it. A root "
            "holds the part of one of them only: a write of a root another holds "
            "is refused."
        ),
    )


class AggregateEdgeRoot(ConfigBaseModel):
    """An edge type whose every record is one edge: the part is keyed by the edge's key.

    A record replaces the edge's properties, all of which are its writer's; a
    tombstone deletes the edge. Its endpoints are references, or roots the same
    resource defines: such a root's part goes when no edge of the resource's
    edge roots touches it.
    """

    edge: EdgeRef = PydanticField(..., description="The edge type.")

    @property
    def edge_id(self) -> EdgeId:
        return self.edge.edge_id


class ResourceAggregate(ConfigBaseModel):
    """What a resource's records define on a maintained manifest."""

    defines: list[AggregateRoot | AggregateEdgeRoot] = PydanticField(
        default_factory=list,
        description=(
            "The root types whose part the resource's records define, each with "
            "its property group; a record is about one vertex of each. The edge "
            "types a record is one edge of are listed as edge roots: every edge "
            "of a resource that defines no vertex type, or the edges its author "
            "names beside a vertex root."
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
            "records of one root; a record older than the stored one is skipped."
        ),
    )

    @property
    def vertex_roots(self) -> list[AggregateRoot]:
        """The vertex roots :attr:`defines` lists, in order."""
        return [root for root in self.defines if isinstance(root, AggregateRoot)]

    @property
    def edge_roots(self) -> list[AggregateEdgeRoot]:
        """The edge roots :attr:`defines` lists, in order."""
        return [root for root in self.defines if isinstance(root, AggregateEdgeRoot)]

    @property
    def root_types(self) -> list[str]:
        """The vertex root types :attr:`defines` names, in order."""
        return [root.type for root in self.vertex_roots]

    def owner_side(
        self, edge: AggregateEdge, members: dict[str, str]
    ) -> tuple[str, str] | None:
        """The root *edge* belongs to and the end it is read from, or None for ``owner_property``.

        A member end comes first: the edge goes with the member, whose root may be
        replaced without the other end's. Then an end that is a root. The source
        end wins when both qualify.

        Args:
            edge: One of :attr:`edges`.
            members: Each member type of the schema, mapped to its root type.
        """
        defined = set(self.root_types)
        ends = ((edge.source, "source"), (edge.target, "target"))
        for end, side in ends:
            if members.get(end) in defined:
                return members[end], side
        for end, side in ends:
            if end in defined:
                return end, side
        return None

    def owner_root(
        self, edge: AggregateEdge, members: dict[str, str]
    ) -> AggregateRoot | None:
        """The root *edge* belongs to, or None when the block does not tell.

        The one :meth:`owner_side` finds, else, for an edge that touches none, the
        only vertex root of the block: its ``owner_property`` holds that root's key.
        """
        side = self.owner_side(edge, members)
        if side is not None:
            return next(root for root in self.vertex_roots if root.type == side[0])
        return self.vertex_roots[0] if len(self.vertex_roots) == 1 else None


class ContainerWriter(ConfigBaseModel):
    """A writer without a pipeline: a caller hands it graphs to write.

    Its ``aggregate`` block declares what it owns, as a resource's does. It has
    no records to read a tombstone or a version from, so ``deleted``,
    ``version`` and ``owner_property`` are refused; it removes roots by key
    (``write_container_parts``), so it defines vertex roots only.
    """

    name: str = PydanticField(
        ..., description="The writer's name, unique among writers."
    )
    aggregate: ResourceAggregate = PydanticField(
        ..., description="The roots it defines and the member edges it states."
    )

    @model_validator(mode="after")
    def _no_record_fields(self) -> ContainerWriter:
        block = self.aggregate
        found = [
            *(["deleted"] if block.deleted is not None else []),
            *(["version"] if block.version is not None else []),
            *(
                f"owner_property of {e.edge_id}"
                for e in block.edges
                if e.owner_property is not None
            ),
            *(f"edge root {r.edge_id}" for r in block.edge_roots),
        ]
        if found:
            raise ValueError(
                f"container writer {self.name!r} reads no records, so its block "
                f"takes no {', '.join(found)}"
            )
        if not block.vertex_roots:
            raise ValueError(f"container writer {self.name!r} defines no root type")
        return self


def alternative_writers(
    blocks: Mapping[str, ResourceAggregate],
) -> dict[str, frozenset[str]]:
    """The alternative writers of each root type that has any, by type.

    Args:
        blocks: Every writer's block, by name.
    """
    found: dict[str, set[str]] = {}
    for writer, block in blocks.items():
        for root in block.vertex_roots:
            if root.alternative:
                found.setdefault(root.type, set()).add(writer)
    return {root: frozenset(writers) for root, writers in found.items()}


class AggregateChoices(ConfigBaseModel):
    """The part of a resource's aggregate block its ingestion model cannot show.

    The lift reads it from its spec, or from a block already written.
    """

    deleted: str | None = PydanticField(
        default=None, description="The block's ``deleted`` field."
    )
    version: str | None = PydanticField(
        default=None, description="The block's ``version`` field."
    )
    owner_properties: list[AggregateEdge] = PydanticField(
        default_factory=list,
        description=(
            "Edges touching none of the resource's roots, each with the "
            "``owner_property`` that names its root."
        ),
    )
    edge_roots: list[EdgeRef] = PydanticField(
        default_factory=list,
        description=(
            "Edges of a resource that defines a vertex root whose records are one "
            "edge each (a link table): each is an edge root, not a member edge."
        ),
    )
    alternative: list[str] = PydanticField(
        default_factory=list,
        description=(
            "The root types the resource is an alternative writer of: other "
            "writers so marked may write the same properties and edges of them."
        ),
    )

    @model_validator(mode="after")
    def _each_names_its_owner(self) -> AggregateChoices:
        unnamed = [e.edge_id for e in self.owner_properties if e.owner_property is None]
        if unnamed:
            raise ValueError(
                f"owner_properties entries without owner_property: {unnamed}"
            )
        return self


class ContainerWriterChoices(ConfigBaseModel):
    """The roots a container writer defines, as the lift's spec names them.

    The lift completes the block: each root's property group, its edges and
    the member marks of its members.
    """

    defines: list[str] = PydanticField(
        ..., min_length=1, description="The root vertex types it defines."
    )


__all__ = [
    "AggregateChoices",
    "AggregateEdge",
    "AggregateEdgeRoot",
    "AggregateRoot",
    "ContainerWriter",
    "ContainerWriterChoices",
    "ResourceAggregate",
    "alternative_writers",
]
