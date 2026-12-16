"""Index and weight configuration models."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import ClassVar

from pydantic import Field

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.graph_types.enums import IndexType
from graflo.onto import DBType


class Weight(ConfigBaseModel):
    """Vertex properties an edge copies from one of its endpoints.

    Attributes:
        name: The vertex type the properties are copied from
        properties: Vertex properties copied, each under :meth:`edge_property`
        keep_vertex_name: Whether the copied name is prefixed with the vertex's
        map: Vertex property to the edge property it is copied to
        filter: Conditions a vertex document must meet to be copied from
    """

    RENAMED: ClassVar[Mapping[str, str]] = MappingProxyType({"fields": "properties"})

    name: str | None = Field(
        default=None,
        description="The vertex type the properties are copied from.",
    )
    properties: list[str] = Field(
        default_factory=list,
        description="Vertex properties copied onto the edge.",
    )
    keep_vertex_name: bool = Field(
        default=True,
        description=(
            "If True, a copied property is named vertex@property on the edge; "
            "otherwise it keeps its name."
        ),
    )
    map: dict = Field(
        default_factory=dict,
        description="Vertex property to the edge property it is copied to.",
    )
    filter: dict = Field(
        default_factory=dict,
        description="Filter conditions applied when resolving vertex-based weights.",
    )

    def edge_property(self, name: str) -> str:
        """The edge property vertex property *name* is copied to.

        ``<vertex>@<name>`` when :attr:`keep_vertex_name` is set, else *name*.
        """
        return f"{self.name}@{name}" if self.keep_vertex_name else name

    def edge_properties(self, identity: Sequence[str]) -> dict[str, str]:
        """Each edge property this weight writes, to the vertex property it copies.

        ``properties`` write under :meth:`edge_property`, then ``map`` under its
        values; with neither, the vertex's *identity* properties write as
        ``<vertex>.<property>``.
        """
        if not self.properties and not self.map:
            return {f"{self.name}.{name}": name for name in identity}
        written = {self.edge_property(name): name for name in self.properties}
        written.update({edge_name: name for name, edge_name in self.map.items()})
        return written


class Index(ConfigBaseModel):
    """Configuration for database indexes.

    Attributes:
        name: Optional name of the index
        properties: The properties indexed, in order
        unique: Whether the index enforces uniqueness; off unless declared
        type: Type of index to create
        deduplicate: ArangoDB only: whether to deduplicate array index entries
        sparse: ArangoDB only: whether to leave out documents missing a field
        exclude_edge_endpoints: Has no effect
    """

    RENAMED: ClassVar[Mapping[str, str]] = MappingProxyType({"fields": "properties"})

    name: str | None = Field(
        default=None,
        description="Optional index name. For edges, can reference a vertex name for composite properties.",
    )
    properties: list[str] = Field(
        default_factory=list,
        description="The properties included in this index, in order.",
    )
    unique: bool = Field(
        default=False,
        description=(
            "If True, the index is a uniqueness constraint on the property "
            "combination, and a write repeating a value is rejected."
        ),
    )
    type: IndexType = Field(
        default=IndexType.PERSISTENT,
        description="Index type (PERSISTENT, HASH, SKIPLIST, FULLTEXT).",
    )
    deduplicate: bool = Field(
        default=True,
        description="ArangoDB only: whether to deduplicate array index entries.",
    )
    sparse: bool = Field(
        default=False,
        description="ArangoDB only: if True, leave out documents missing an indexed property.",
    )
    exclude_edge_endpoints: bool = Field(
        default=False,
        description="Has no effect: no backend adds endpoint properties to a declared index.",
    )

    def __iter__(self):
        """Iterate over the indexed properties."""
        return iter(self.properties)

    def db_form(self, db_type: DBType) -> dict:
        """Convert index configuration to database-specific format.

        Args:
            db_type: Type of database (ARANGO or NEO4J)

        Returns:
            Dictionary of index configuration in database-specific format

        Raises:
            ValueError: If db_type is not supported
        """
        # `fields` is the driver's word for the indexed properties.
        r = {
            ("fields" if key == "properties" else key): value
            for key, value in self.to_dict().items()
        }
        r.setdefault("fields", [])
        if db_type == DBType.ARANGO:
            r.pop("name", None)
            r.pop("exclude_edge_endpoints", None)
        return r
