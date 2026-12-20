"""Split one record's cast into its parts, on a maintained manifest.

The record's root of each type its resource defines is the vertex carrying the
resource's property group of the type (:mod:`~graflo.architecture.schema.record_root`).
Its part takes the root's identity and group (a group property the record
leaves out is null), the members of the type and the member edges that touch
the root or one of those members. Every other vertex the record casts is a
reference and carries its key only. A resource that defines edge roots makes
each edge it casts a part of its own.

Anything no part can hold is refused, naming it: properties of a vertex the
record does not define, an edge that is not a member edge, a member edge that
touches no root of the record, a member without its root.
"""

from __future__ import annotations

from collections.abc import Hashable, Mapping
from typing import Any

from graflo.architecture.contract.ingestion.aggregate import ResourceAggregate
from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.graph_types.part import EdgeRow, PartWrite
from graflo.architecture.schema.edge import EdgeConfig
from graflo.architecture.schema.record_root import RecordRootError, record_root
from graflo.architecture.schema.vertex import VertexConfig
from graflo.util.typed_values import IdentityKeyError, typed_key


class PartError(ValueError):
    """A record's cast holds what no part of its resource can hold."""


class PartSplit:
    """The parts one resource's records write: built once per resource."""

    __slots__ = (
        "derived_edges",
        "derived_vertices",
        "edge_roots",
        "groups",
        "identity",
        "member_edges",
        "member_root",
        "owned_by_property",
    )

    def __init__(
        self,
        aggregate: ResourceAggregate,
        vertex_config: VertexConfig,
        edge_config: EdgeConfig,
    ) -> None:
        self.groups: dict[str, tuple[str, ...]] = {
            root.type: tuple(root.properties) for root in aggregate.vertex_roots
        }
        self.edge_roots: set[EdgeId] = {root.edge_id for root in aggregate.edge_roots}
        self.member_edges: set[EdgeId] = {edge.edge_id for edge in aggregate.edges}
        self.owned_by_property: set[EdgeId] = {
            edge.edge_id for edge in aggregate.edges if edge.owner_property is not None
        }
        self.member_root: dict[str, str] = {}
        for vertex in vertex_config.vertices:
            mark = vertex.member_of
            if mark is not None and mark.via.edge_id in self.member_edges:
                self.member_root[vertex.name] = mark.type
        self.identity: dict[str, tuple[str, ...]] = {
            vertex.name: tuple(vertex_config.identity_properties(vertex.name))
            for vertex in vertex_config.vertices
        }
        self.derived_vertices = {v.name for v in vertex_config.vertices if v.derived}
        self.derived_edges = {
            edge_id for edge_id, edge in edge_config.items() if edge.derived
        }

    def key(self, vertex: str, doc: Mapping[str, Any]) -> str | None:
        """The typed key of *doc*, a *vertex* document; ``None`` without one."""
        try:
            return typed_key(doc.get(f) for f in self.identity.get(vertex, ()))
        except IdentityKeyError:
            return None

    def split(
        self, entities: Mapping[Any, list[Any]], version: str | None
    ) -> list[PartWrite]:
        """The parts of one record's cast *entities*, each with *version*.

        Raises:
            PartError: The cast holds what no part can hold.
            RecordRootError: The record defines two vertices of one root type.
            NotImplementedError: The record casts a derived type.
        """
        vertices = {k: v for k, v in entities.items() if isinstance(k, str) and v}
        edge_rows = {k: v for k, v in entities.items() if isinstance(k, tuple) and v}
        derived = sorted(set(vertices) & self.derived_vertices) + sorted(
            str(e) for e in set(edge_rows) & self.derived_edges
        )
        if derived:
            raise NotImplementedError(
                f"the record casts derived types {derived}; staging them as "
                "supports is not implemented yet"
            )

        parts: dict[str, PartWrite] = {}
        root_keys: dict[str, str] = {}
        for root, group in self.groups.items():
            found = record_root(
                vertices.get(root, []),
                group,
                lambda doc, root=root: self.key(root, doc),
                root_type=root,
            )
            if not found:
                continue
            merged: dict[str, Any] = {}
            for doc in found:
                merged.update(doc)
            parts[root] = PartWrite(
                root, self._root_doc(root, merged, group), version=version
            )
            key = self.key(root, merged)
            assert key is not None
            root_keys[root] = key

        for name, docs in vertices.items():
            if name in self.member_root:
                owner = self.member_root[name]
                if owner not in parts:
                    raise RecordRootError(
                        f"the record casts {name!r}, a member of {owner!r}, and "
                        f"defines no {owner!r}"
                    )
                parts[owner].members.setdefault(name, []).extend(docs)
                continue
            for doc in docs:
                key = self.key(name, doc)
                if key is not None and key != root_keys.get(name):
                    self._check_reference(name, key, doc)

        out = list(parts.values())
        held: dict[int, dict[str, dict[str, dict[str, Any]]]] = {}
        for edge_id, rows in edge_rows.items():
            if edge_id not in self.edge_roots and edge_id not in self.member_edges:
                raise PartError(
                    f"the record casts edge {edge_id}, which is not among its "
                    "resource's member edges"
                )
            for row in rows:
                if edge_id in self.edge_roots:
                    part = PartWrite(edge_id, row, version=version)
                    out.append(part)
                else:
                    owner = self._owner(edge_id, row, root_keys)
                    if owner not in parts:
                        raise PartError(
                            f"the record casts edge {edge_id} of {owner!r}, and "
                            f"defines no {owner!r}"
                        )
                    part = parts[owner]
                    part.edges.setdefault(edge_id, []).append(row)
                refs = held.setdefault(id(part), {})
                for end, vertex in ((row[0], edge_id[0]), (row[1], edge_id[1])):
                    key = self.key(vertex, end)
                    if (
                        key is None
                        or vertex in self.member_root
                        or (not part.is_edge and key == root_keys.get(vertex))
                    ):
                        continue
                    refs.setdefault(vertex, {}).setdefault(
                        key, self._key_doc(vertex, end)
                    )
        for part in out:
            for vertex, by_key in held.get(id(part), {}).items():
                part.references[vertex] = list(by_key.values())
        return out

    def _root_doc(
        self, root: str, doc: Mapping[str, Any], group: tuple[str, ...]
    ) -> dict[str, Any]:
        """The root's identity and *group*, absent ones null.

        Raises:
            PartError: *doc* sets a field outside them.
        """
        identity = self.identity[root]
        kept = set(identity) | set(group)
        outside = sorted(k for k, v in doc.items() if k not in kept and v is not None)
        if outside:
            raise PartError(
                f"the record sets {outside} of its {root!r} root, outside its "
                f"property group {list(group)}"
            )
        return {f: doc.get(f) for f in (*identity, *group)}

    def _check_reference(self, vertex: str, key: str, doc: Mapping[str, Any]) -> None:
        """Refuse a vertex the record names but does not define when it carries properties."""
        identity = set(self.identity.get(vertex, ()))
        extra = sorted(k for k, v in doc.items() if k not in identity and v is not None)
        if extra:
            what = (
                f"one of its {vertex!r} vertices that is not its root"
                if vertex in self.groups
                else f"{vertex!r}, which its resource does not define"
            )
            raise PartError(
                f"the record sets {extra} of {what} (key {key}); a record names "
                "such a vertex by its key only"
            )

    def _key_doc(self, vertex: str, doc: Mapping[str, Any]) -> dict[str, Any]:
        return {f: doc.get(f) for f in self.identity.get(vertex, ())}

    def _owner(
        self, edge_id: EdgeId, row: EdgeRow, root_keys: Mapping[str, str]
    ) -> str:
        """The root type whose part holds member edge *row*.

        Raises:
            PartError: The edge touches no root of the record.
        """
        source, target, _ = edge_id
        ends = ((row[0], source), (row[1], target))
        for end, vertex in ends:
            if vertex in root_keys and self.key(vertex, end) == root_keys[vertex]:
                return vertex
        for i, (_, vertex) in enumerate(ends):
            owner = self.member_root.get(vertex)
            if owner is None:
                continue
            # The other end, when of the member's root type, is the record's root.
            other, other_type = ends[1 - i]
            if other_type != owner or self.key(other_type, other) == root_keys.get(
                owner
            ):
                return owner
        if edge_id in self.owned_by_property and len(self.groups) == 1:
            return next(iter(self.groups))
        raise PartError(
            f"the record casts edge {edge_id} between "
            f"{self._shown(source, row[0])} and {self._shown(target, row[1])}, "
            "and neither end is its root"
        )

    def _shown(self, vertex: str, doc: Mapping[str, Any]) -> Hashable:
        return f"{vertex} {self.key(vertex, doc)}"


__all__ = ["PartError", "PartSplit"]
