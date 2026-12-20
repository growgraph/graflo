"""Reading and casting the tombstones of a maintained resource.

A record is a tombstone when its resource's ``aggregate.deleted`` field is
``true`` in the record after the resource's top-level transforms. It is cast
through the steps :func:`~graflo.architecture.contract.ingestion.tombstone.tombstone_resource`
keeps, and names the key of each root it yields: at least one, and at most
one of each root type, as a record is about one vertex of each.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from graflo.architecture.graph_types import EdgeId

if TYPE_CHECKING:
    from graflo.architecture.pipeline.runtime.resource import ResourceRuntime

EdgeKey = tuple[dict[str, Any], dict[str, Any], dict[str, Any]]
"""An edge root's key: its source key, its target key and its identity properties."""


class TombstoneError(ValueError):
    """A tombstone yields no root it removes, or two vertices or edges of one root type."""


class Tombstone:
    """The roots one tombstone removes the resource's part of."""

    __slots__ = ("edges", "vertices")

    def __init__(
        self, vertices: dict[str, dict[str, Any]], edges: dict[EdgeId, EdgeKey]
    ) -> None:
        self.vertices = vertices
        """The key of each vertex root, by root type."""
        self.edges = edges
        """The key of each edge root, by edge type."""


class TombstoneCast:
    """How one maintained resource tells its tombstones apart and casts them."""

    __slots__ = ("_cast", "_edge_roots", "_probe", "_roots", "field")

    def __init__(
        self,
        field: str,
        *,
        probe: ResourceRuntime | None,
        cast: ResourceRuntime,
        roots: list[str],
        edge_roots: list[EdgeId],
    ) -> None:
        self.field = field
        self._probe = probe
        self._cast = cast
        self._roots = roots
        self._edge_roots = edge_roots

    def is_tombstone(self, doc: dict[str, Any]) -> bool:
        """Whether *doc*'s ``deleted`` field is ``true`` after the top-level transforms."""
        if self._probe is None:
            record = self._cast.prepared_document(doc)
        else:
            record = self._probe.record_after_transforms(doc)
        return record.get(self.field) is True

    def cast(self, doc: dict[str, Any]) -> Tombstone:
        """The roots tombstone *doc* removes.

        Raises:
            TombstoneError: It yields none, or two of one root type.
        """
        entities = self._cast.cast_document(doc).entities
        vertex_config = self._cast.vertex_config
        vertices: dict[str, dict[str, Any]] = {}
        for root in self._roots:
            identity = vertex_config.identity_properties(root)
            keys = {
                tuple(d.get(f) for f in identity): {f: d.get(f) for f in identity}
                for d in entities.get(root, [])
            }
            if len(keys) > 1:
                raise TombstoneError(
                    f"a tombstone yields {len(keys)} {root!r} vertices; a record "
                    "is about one vertex of each root type"
                )
            if keys:
                vertices[root] = next(iter(keys.values()))
        edges: dict[EdgeId, EdgeKey] = {}
        edge_config = self._cast.edge_config
        for edge_id in self._edge_roots:
            identity = sorted(
                {f for key in edge_config.edge_for(edge_id).identities for f in key}
            )
            found: dict[tuple, EdgeKey] = {}
            for s, t, w in entities.get(edge_id, []):
                key = (s, t, {f: w.get(f) for f in identity})
                found.setdefault(tuple(tuple(part.items()) for part in key), key)
            if len(found) > 1:
                raise TombstoneError(
                    f"a tombstone yields {len(found)} {edge_id} edges; a record "
                    "is one edge of each edge root type"
                )
            if found:
                edges[edge_id] = next(iter(found.values()))
        if not vertices and not edges:
            roots = self._roots or [str(e) for e in self._edge_roots]
            raise TombstoneError(
                f"a tombstone ({self.field!r} true) yields none of the roots it "
                f"removes ({roots})"
            )
        return Tombstone(vertices, edges)


__all__ = ["EdgeKey", "Tombstone", "TombstoneCast", "TombstoneError"]
