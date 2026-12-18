"""A reference to an edge type of the same schema, by its id."""

from __future__ import annotations

from pydantic import Field as PydanticField

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.graph_types import EdgeId


class EdgeRef(ConfigBaseModel):
    """An edge of the same schema, by its ``(source, target, relation)`` id."""

    source: str = PydanticField(..., description="Source vertex type name.")
    target: str = PydanticField(..., description="Target vertex type name.")
    relation: str | None = PydanticField(
        default=None, description="Relation name; None for a relation-less edge."
    )

    @property
    def edge_id(self) -> EdgeId:
        return self.source, self.target, self.relation

    @classmethod
    def of(cls, edge_id: EdgeId) -> EdgeRef:
        source, target, relation = edge_id
        return cls(source=source, target=target, relation=relation)
