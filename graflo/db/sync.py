"""The protocol a backend implements to sync owner records into a loaded target.

The caller folds the whole sync input first and groups it by owner. The order
of calls is: ``sync_begin``, every vertex chunk (``sync_ensure_vertices``),
every owner chunk (``sync_write_owners``), then every chunk of deleted owners
(``sync_delete_owners``). Rows are in the names the target stores. Every call
is safe to repeat: a chunk whose commit was not recorded is simply written
again.

An owner chunk is written as one unit: for each owner whose stored sync hash
differs from the one it carries, its properties are replaced, its child
vertices are deleted with all their edges, the edges it owns are deleted, its
children and edges are created, and its hash is stored last.

A chunk of deleted owners is written as one unit too: each owner's children
and owned edges are deleted, its properties are replaced by its key and the
hash of a key-only owner, and the vertex itself is deleted unless an edge
another owner wrote still touches it; then it stays as a rebuild leaves a
vertex no owner record writes.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel


class SyncEdgeType(BaseModel):
    """One edge type an owner type owns, as stored, and where its owner is read."""

    source_class: str
    target_class: str
    relation_name: str
    match_keys_source: list[str]
    match_keys_target: list[str]
    side: Literal["source", "target", "property"]
    """The endpoint that is the owner, or ``property``: the owner is ``owner_property``."""
    owner_property: str | None = None
    """For ``side == "property"``: the edge property holding the owner's identity value."""
    with_children: bool = False
    """Every such edge touches a child of its owner, so deleting the children deletes it."""


class SyncChildType(BaseModel):
    """One child vertex type an owner type owns, as stored."""

    class_name: str
    match_keys: list[str]
    via: int
    """The index, in the chunk's ``edge_types``, of the edge linking a child to its owner."""


class SyncOwner(BaseModel):
    """One owner record: its vertex, its children and, per edge type, its edges."""

    doc: dict[str, Any]
    """The vertex as stored, its sync hash included."""
    edges: list[list[tuple[dict[str, Any], dict[str, Any], dict[str, Any]]]]
    """``edges[i]``: ``(source keys, target keys, properties)`` of edge type ``i``."""
    children: list[list[dict[str, Any]]] = []
    """``children[i]``: the documents, as stored, of child type ``i``."""


class SyncOwnerType(BaseModel):
    """One owner vertex type, as stored, with every edge and child type it owns."""

    chunk_id: str
    class_name: str
    match_keys: list[str]
    edge_types: list[SyncEdgeType]
    child_types: list[SyncChildType] = []


class SyncOwnerChunk(SyncOwnerType):
    """Owners of one vertex type to rewrite where their hash changed."""

    hash_field: str
    owners: list[SyncOwner]


class SyncDeleteChunk(SyncOwnerType):
    """Owners of one vertex type a tombstone deleted."""

    owners: list[dict[str, Any]]
    """Each owner as it stays while an edge touches it: its identity and the
    hash of a key-only owner, as stored."""


class SyncWritten(BaseModel):
    """What an owner chunk did: owners rewritten, and owners left as they were."""

    written: int = 0
    skipped: int = 0
