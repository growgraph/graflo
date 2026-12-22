"""Reading and casting the tombstones of a maintained resource.

A record is a tombstone when its resource's ``aggregate.deleted`` field is
``true`` in the record after the resource's top-level transforms. It is cast
through the steps :func:`~graflo.architecture.contract.ingestion.tombstone.tombstone_resource`
keeps, and names the key of each root it yields: at least one, and at most
one of each root type, as a record is about one vertex of each. A tombstone
that carries its record whole tells its root from references by the record
root rule (:mod:`~graflo.architecture.schema.record_root`); one that carries
keys only names its root as its one keyed vertex of the type. Where the
resource names a version, a tombstone carries the one its record holds after
the top-level transforms; a tombstone without one removes whatever is stored.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from graflo.architecture.graph_types import EdgeId
from graflo.architecture.schema.record_root import RecordRootError, record_root
from graflo.architecture.tables.aggregates import version_text

if TYPE_CHECKING:
    from graflo.architecture.pipeline.runtime.resource import ResourceRuntime

EdgeKey = tuple[dict[str, Any], dict[str, Any], dict[str, Any]]
"""An edge root's key: its source key, its target key and its identity properties."""


class TombstoneError(ValueError):
    """A tombstone yields no root it removes, or two vertices or edges of one root type."""


class Tombstone:
    """The roots one tombstone removes the resource's part of."""

    __slots__ = ("edges", "record", "version", "vertices")

    def __init__(
        self,
        vertices: dict[str, dict[str, Any]],
        edges: dict[EdgeId, EdgeKey],
        *,
        version: str | None = None,
        record: int = 0,
    ) -> None:
        self.vertices = vertices
        """The key of each vertex root, by root type."""
        self.edges = edges
        """The key of each edge root, by edge type."""
        self.version = version
        """The record's version (:func:`~graflo.architecture.tables.aggregates.version_text`), if it carries one."""
        self.record = record
        """The record's position in its batch."""


class TombstoneCast:
    """How one maintained resource tells its tombstones apart and casts them."""

    __slots__ = ("_cast", "_edge_roots", "_groups", "_probe", "field", "version")

    def __init__(
        self,
        field: str,
        *,
        version: str | None = None,
        probe: ResourceRuntime | None,
        cast: ResourceRuntime,
        groups: dict[str, tuple[str, ...]],
        edge_roots: list[EdgeId],
    ) -> None:
        self.field = field
        self.version = version
        self._probe = probe
        self._cast = cast
        self._groups = groups
        self._edge_roots = edge_roots

    def _record(self, doc: dict[str, Any]) -> dict[str, Any]:
        """*doc* after the top-level transforms that write ``deleted`` or ``version``."""
        if self._probe is None:
            return self._cast.prepared_document(doc)
        return self._probe.record_after_transforms(doc)

    def is_tombstone(self, doc: dict[str, Any]) -> bool:
        """Whether *doc*'s ``deleted`` field is ``true`` after the top-level transforms."""
        return self._record(doc).get(self.field) is True

    def cast(self, doc: dict[str, Any]) -> Tombstone:
        """The roots tombstone *doc* removes.

        Raises:
            TombstoneError: It yields none, or two of one root type.
        """
        entities = self._cast.cast_document(doc).entities
        vertex_config = self._cast.vertex_config
        vertices: dict[str, dict[str, Any]] = {}
        for root, group in self._groups.items():
            identity = vertex_config.identity_properties(root)
            docs = entities.get(root, [])

            def identity_key(
                doc: dict[str, Any], identity: list[str] = identity
            ) -> tuple | None:
                values = tuple(doc.get(f) for f in identity)
                return None if all(v is None for v in values) else values

            try:
                roots = record_root(docs, group, identity_key, root_type=root)
                if not roots:
                    # A payload of keys only: its one keyed vertex is the root.
                    roots = record_root(docs, (), identity_key, root_type=root)
            except RecordRootError as exc:
                raise TombstoneError(f"a tombstone: {exc}") from None
            if roots:
                vertices[root] = {f: roots[0].get(f) for f in identity}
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
            roots = list(self._groups) or [str(e) for e in self._edge_roots]
            raise TombstoneError(
                f"a tombstone ({self.field!r} true) yields none of the roots it "
                f"removes ({roots})"
            )
        version = None
        if self.version is not None:
            value = self._record(doc).get(self.version)
            version = None if value is None else version_text(value)
        return Tombstone(vertices, edges, version=version)


__all__ = ["EdgeKey", "Tombstone", "TombstoneCast", "TombstoneError"]
