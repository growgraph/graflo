"""Declared property types, enforced: every typed value in the form it is stored in.

A field with a declared type holds the value :func:`~graflo.architecture.tables.types.stored_value`
gives: numbers parsed from text, strings stripped, a blank value null, a UUID
as lower-case text, a datetime as an aware UTC ``datetime``. Every write path
stores that form, so a graph written directly and one written through a
graph-tables version are the same graph. Untyped fields are left as they are.

The cast applies it to each record, before identities are keyed, so a value
that does not fit fails its record; a container written without a cast
(:func:`~graflo.hq.container_write.write_container`) is checked as a whole.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.schema.edge import EdgeConfig
from graflo.architecture.schema.vertex import Property, VertexConfig
from graflo.architecture.tables.types import column_type, stored_value


class PropertyValueError(ValueError):
    """A value does not fit its field's declared type."""


def typed_properties(fields: Iterable[Property]) -> dict[str, Property]:
    """The fields of *fields* with a declared type, by name."""
    return {f.name: f for f in fields if column_type(f) is not None}


def store_doc(doc: dict[str, Any], typed: Mapping[str, Property], owner: str) -> None:
    """Put each typed property of *doc* in its stored form, in place; a blank becomes null.

    Raises:
        PropertyValueError: A value does not fit, naming *owner* and the field.
    """
    for name, field in typed.items():
        value = doc.get(name)
        if value is None:
            continue
        try:
            doc[name] = stored_value(value, field)
        except ValueError as exc:
            # Coercion messages open with the field name, given here already.
            reason = str(exc).removeprefix(f"{name}: ")
            raise PropertyValueError(f"{owner}, property {name!r}: {reason}") from None


class StoredForms:
    """The typed properties of a schema's vertices and edges, looked up once each."""

    def __init__(self, vertex_config: VertexConfig, edge_config: EdgeConfig) -> None:
        self.vertex_config = vertex_config
        self.edge_config = edge_config
        self._vertices: dict[str, dict[str, Property]] = {}
        self._edges: dict[EdgeId, dict[str, Property]] = {}

    def vertex_properties(self, vertex: str) -> dict[str, Property]:
        """The typed properties of *vertex*; none for a type the schema lacks."""
        found = self._vertices.get(vertex)
        if found is None:
            names = set(self.vertex_config.vertex_set)
            found = (
                typed_properties(self.vertex_config.properties(vertex))
                if vertex in names
                else {}
            )
            self._vertices[vertex] = found
        return found

    def edge_properties(self, edge_id: EdgeId) -> dict[str, Property]:
        """The typed properties of the edge declaring *edge_id*; none if undeclared."""
        found = self._edges.get(edge_id)
        if found is None:
            edge = self.edge_config.declared(edge_id)
            found = typed_properties(edge.properties) if edge is not None else {}
            self._edges[edge_id] = found
        return found

    def store_vertex(self, vertex: str, doc: dict[str, Any]) -> None:
        """Store-form *doc*, a document of *vertex*, in place."""
        store_doc(doc, self.vertex_properties(vertex), f"vertex {vertex!r}")

    def store_edge(self, edge_id: EdgeId, row: Any) -> None:
        """Store-form an edge row ``(source, target[, properties])`` of *edge_id*, in place."""
        source, target, relation = edge_id
        owner = f"edge {source} -> {target} ({relation})"
        if isinstance(row[0], dict):
            store_doc(row[0], self.vertex_properties(source), f"{owner} source")
        if isinstance(row[1], dict):
            store_doc(row[1], self.vertex_properties(target), f"{owner} target")
        if len(row) > 2 and isinstance(row[2], dict):
            store_doc(row[2], self.edge_properties(edge_id), owner)

    def store_entities(self, entities: Mapping[Any, list[Any]]) -> None:
        """Store-form a container's vertices (by type name) and edges (by edge id)."""
        for key, items in entities.items():
            if isinstance(key, str):
                for doc in items:
                    if isinstance(doc, dict):
                        self.store_vertex(key, doc)
            elif isinstance(key, tuple):
                for row in items:
                    if isinstance(row, list | tuple) and len(row) >= 2:
                        self.store_edge(key, row)


__all__ = ["PropertyValueError", "StoredForms", "store_doc", "typed_properties"]
