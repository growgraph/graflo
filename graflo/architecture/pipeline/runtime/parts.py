"""Split one record's cast into its parts, on a maintained manifest.

The record's root of each type its resource defines is the vertex carrying the
resource's property group of the type (:mod:`~graflo.architecture.schema.record_root`).
Its part takes the root's identity and group (a group property the record
leaves out is null), the members of the type and the member edges that touch
the root or one of those members. Every other vertex the record casts is a
reference and carries its key only. A resource that defines edge roots makes
each edge it casts a part of its own. The record's vertices and edges of
derived types join, as supports, the part of the vertex root whose type name
sorts first, or else of the edge root that sorts first; they never name an
endpoint.

Anything no part can hold is refused, naming it: properties of a vertex the
record does not define, an edge that is not a member edge, a member edge that
touches no root of the record, a member without its root, derived output with
no part to hold it.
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
from graflo.util.typed_values import IdentityKeyError, key_text, typed_key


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
        "member_of",
        "member_root",
        "owned_by_property",
        "vias",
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
        self.member_of: dict[str, str] = {}
        self.vias: dict[str, tuple[EdgeId, int]] = {}
        for vertex in vertex_config.vertices:
            mark = vertex.member_of
            if mark is None:
                continue
            self.member_of[vertex.name] = mark.type
            if mark.via.edge_id in self.member_edges:
                self.member_root[vertex.name] = mark.type
                # Which end of the via edge is the root.
                self.vias[vertex.name] = (
                    mark.via.edge_id,
                    0 if mark.via.source == mark.type else 1,
                )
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
        """
        supports: dict[str | EdgeId, list[Any]] = {}
        vertices: dict[str, list[Any]] = {}
        edge_rows: dict[EdgeId, list[Any]] = {}
        for k, v in entities.items():
            if not v:
                continue
            if k in self.derived_vertices or k in self.derived_edges:
                supports[k] = list(v)
            elif isinstance(k, str):
                vertices[k] = v
            elif isinstance(k, tuple):
                edge_rows[k] = v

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
        if supports:
            if not out:
                raise PartError(
                    f"the record casts derived types {_names(supports)} and "
                    "defines no root to hold them as supports"
                )
            self._holder(out).supports = supports
        return out

    def _holder(self, parts: list[PartWrite]) -> PartWrite:
        """The part that holds a record's supports, whatever the order of ``defines``.

        The vertex root whose type name sorts first, else the edge root that
        sorts first by edge id and endpoint keys.
        """
        vertex_parts = [p for p in parts if not p.is_edge]
        if vertex_parts:
            return min(vertex_parts, key=lambda p: str(p.root))

        def order(part: PartWrite) -> tuple[str, str, str]:
            edge_id, row = part.root, part.doc
            assert isinstance(edge_id, tuple) and isinstance(row, tuple)
            ends = [self.key(edge_id[i], row[i]) or "" for i in (0, 1)]
            return (str(edge_id), ends[0], ends[1])

        return min(parts, key=order)

    def split_container(
        self,
        vertices: Mapping[str, list[dict[str, Any]]],
        edges: Mapping[EdgeId, list[EdgeRow]],
    ) -> list[PartWrite]:
        """The parts of a container that defines every root it holds, one per root.

        Each vertex of a root type is a root. A member belongs to the root its
        via edge comes from, and an edge joins the part of the root (or the
        member's root) at one of its ends. A vertex of any other type is a
        reference: an edge of a part names it, by its key only.

        Raises:
            PartError: A root or member without its key, a root twice, a member
                reached from no root or from two, an edge touching no root, a
                reference with properties or reached by no edge, a member of a
                root type the container does not define.
                Or a derived type: reconcile writes it.
        """
        vertices = {k: v for k, v in vertices.items() if v}
        edges = {k: v for k, v in edges.items() if v}
        derived = sorted(set(vertices) & self.derived_vertices) + sorted(
            str(e) for e in set(edges) & self.derived_edges
        )
        if derived:
            raise PartError(
                f"the container holds derived types {derived}; reconcile writes "
                "them (write_derived)"
            )
        parts: dict[tuple[str, str], PartWrite] = {}
        for root, group in self.groups.items():
            for doc in vertices.get(root, []):
                key = self._required_key(root, doc)
                if (root, key) in parts:
                    raise PartError(f"the container holds {root} {key_text(key)} twice")
                parts[root, key] = PartWrite(
                    root, self._root_doc(root, doc, group), record=len(parts)
                )

        members: dict[tuple[str, str], dict[str, Any]] = {}
        for name, docs in vertices.items():
            if name in self.groups:
                continue
            if name in self.member_root:
                for doc in docs:
                    members[name, self._required_key(name, doc)] = doc
            elif name in self.member_of:
                raise PartError(
                    f"the container holds {name!r}, a member of "
                    f"{self.member_of[name]!r}, which it does not define"
                )
        owner_of: dict[tuple[str, str], tuple[str, str]] = {}
        for name, (via, root_end) in self.vias.items():
            for row in edges.get(via, []):
                root, member = self._via_ends(name, row, root_end)
                if root not in parts:
                    raise PartError(
                        f"the container holds edge {via} from {root[0]} {key_text(root[1])}, "
                        "which it does not define"
                    )
                if member not in members:
                    raise PartError(
                        f"the container holds edge {via} to {name} {key_text(member[1])}, "
                        "which it does not carry"
                    )
                held = owner_of.setdefault(member, root)
                if held != root:
                    raise PartError(
                        f"{name} {key_text(member[1])} is reached from {held[0]} {key_text(held[1])} "
                        f"and from {root[0]} {key_text(root[1])}; a member has one root"
                    )
        for member, doc in members.items():
            if member not in owner_of:
                raise PartError(
                    f"{member[0]} {key_text(member[1])} is reached from no "
                    f"{self.member_root[member[0]]!r} by its via edge"
                )
            parts[owner_of[member]].members.setdefault(member[0], []).append(doc)

        named: set[tuple[str, str]] = set()
        refs: dict[int, dict[str, dict[str, dict[str, Any]]]] = {}
        for edge_id, rows in edges.items():
            for row in rows:
                ends = ((row[0], edge_id[0]), (row[1], edge_id[1]))
                keys = [self._required_key(vertex, end) for end, vertex in ends]
                owner = next(
                    (
                        address
                        for (_, vertex), key in zip(ends, keys, strict=True)
                        if (address := owner_of.get((vertex, key), (vertex, key)))
                        in parts
                    ),
                    None,
                )
                if owner is None:
                    raise PartError(
                        f"the container holds edge {edge_id} between "
                        f"{edge_id[0]} {key_text(keys[0])} and {edge_id[1]} {key_text(keys[1])}, and "
                        "neither end is a root it defines or one of their members"
                    )
                part = parts[owner]
                part.edges.setdefault(edge_id, []).append(row)
                for (end, vertex), key in zip(ends, keys, strict=True):
                    if (vertex, key) in parts or (vertex, key) in members:
                        continue
                    if vertex in self.member_of:
                        raise PartError(
                            f"the container holds edge {edge_id} to {vertex} "
                            f"{key_text(key)}, a member it does not carry"
                        )
                    named.add((vertex, key))
                    refs.setdefault(id(part), {}).setdefault(vertex, {}).setdefault(
                        key, self._key_doc(vertex, end)
                    )
        for name, docs in vertices.items():
            if name in self.groups or name in self.member_root:
                continue
            for doc in docs:
                key = self._required_key(name, doc)
                self._check_reference(name, key, doc)
                if (name, key) not in named:
                    raise PartError(
                        f"the container holds {name} {key_text(key)}, which no edge of a "
                        "root it defines reaches"
                    )
        out = list(parts.values())
        for part in out:
            for vertex, by_key in refs.get(id(part), {}).items():
                part.references[vertex] = list(by_key.values())
        return out

    def _via_ends(
        self, member: str, row: EdgeRow, root_end: int
    ) -> tuple[tuple[str, str], tuple[str, str]]:
        """The root and member addresses (type, key) of *member*'s via edge *row*."""
        root = self.member_root[member]
        return (
            (root, self._required_key(root, row[root_end])),
            (member, self._required_key(member, row[1 - root_end])),
        )

    def _required_key(self, vertex: str, doc: Mapping[str, Any]) -> str:
        """The key of *doc*, a *vertex* document.

        Raises:
            PartError: *doc* carries no key; a member's is a digest of its
                root's key, which only a cast forms.
        """
        key = self.key(vertex, doc)
        if key is None:
            raise PartError(
                f"a {vertex!r} document carries no key "
                f"{list(self.identity.get(vertex, ()))}: {dict(doc)}"
            )
        return key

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


def _names(by_type: Mapping[Any, Any]) -> list[str]:
    return sorted(str(name) for name in by_type)


__all__ = ["PartError", "PartSplit"]
