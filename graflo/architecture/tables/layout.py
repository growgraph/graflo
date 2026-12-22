"""Paths in a graph-tables store, local or in object storage.

A store root is a local directory or an ``s3://bucket/prefix`` URL, so paths
are built as text with ``/``. Paths recorded in ``snapshot.yaml`` are relative
to the root: a version may reference its parent's files.

::

    <root>/store.yaml
    <root>/catalog/<seq>.yaml                the live versions; an entry per change
    <root>/runs/lock.yaml                    the writer's lease
    <root>/snapshots/<id>/snapshot.yaml      live once a catalog entry names it
    <root>/snapshots/<id>/schema.yaml
    <root>/snapshots/<id>/vertices/<Vertex>/part-00000.parquet
    <root>/snapshots/<id>/edges/<source>__<relation>__<target>/part-00000.parquet
    <root>/snapshots/<id>/aggregates/<Root>/part-00000.parquet   a maintained manifest's parts
    <root>/snapshots/<id>/supports/<Type>/part-00000.parquet     and its supports, per derived type
    <root>/targets/<target-id>.yaml
"""

from __future__ import annotations

import base64
import re
import secrets
from datetime import UTC, datetime
from pathlib import Path

from graflo.architecture.graph_types.identifiers import EdgeId, serialize_edge_key

STORE_FILE = "store.yaml"
CATALOG_DIR = "catalog"
SNAPSHOT_FILE = "snapshot.yaml"
SCHEMA_FILE = "schema.yaml"
SNAPSHOTS_DIR = "snapshots"
TARGETS_DIR = "targets"
VERTICES_DIR = "vertices"
EDGES_DIR = "edges"
#: Under an edge table's directory, its index by target.
BY_TARGET_DIR = "by_target"
AGGREGATES_DIR = "aggregates"
SUPPORTS_DIR = "supports"
PART_SUFFIX = ".parquet"

_EDGE_DELIM = "__"
_SAFE_NAME_RE = re.compile(r"^[A-Za-z0-9_]+$")
#: A name that may stand between edge delimiters: words joined by single
#: underscores, so ``source__relation__target`` reads back one way only.
_DELIMITABLE_RE = re.compile(r"^[A-Za-z0-9]+(?:_[A-Za-z0-9]+)*$")

#: A snapshot id: UTC time to the second, then a random suffix. Ids sort by time.
SNAPSHOT_ID_RE = re.compile(r"^\d{8}T\d{6}Z-[0-9a-f]{4}$")
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_.-]+$")


def new_snapshot_id(now: datetime | None = None) -> str:
    """A fresh snapshot id for *now* (UTC; the current time when omitted)."""
    moment = (now or datetime.now(UTC)).astimezone(UTC)
    return f"{moment:%Y%m%dT%H%M%SZ}-{secrets.token_hex(2)}"


def check_snapshot_id(snapshot_id: str) -> str:
    """*snapshot_id*, if well formed.

    Raises:
        ValueError: Not a snapshot id.
    """
    if not SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise ValueError(f"{snapshot_id!r} is not a snapshot id")
    return snapshot_id


def vertex_table_name(vertex: str) -> str:
    """The key of a vertex table in ``snapshot.yaml``: the vertex type's name."""
    return vertex


def edge_table_name(edge_id: EdgeId) -> str:
    """The key of an edge table in ``snapshot.yaml``: ``source__relation__target``.

    A name with a double underscore, or one starting or ending with an
    underscore, would make two edges one key; such edges, and names that are
    not identifiers, take the JSON form of the edge id.
    """
    source, target, relation = edge_id
    if (
        _DELIMITABLE_RE.fullmatch(source)
        and _DELIMITABLE_RE.fullmatch(target)
        and (relation is None or _DELIMITABLE_RE.fullmatch(relation))
    ):
        return f"{source}{_EDGE_DELIM}{relation or ''}{_EDGE_DELIM}{target}"
    return serialize_edge_key(edge_id)


def vertex_stem(vertex_type: str) -> str:
    """A file-system-safe name for *vertex_type*: itself when safe, else encoded."""
    if _SAFE_NAME_RE.fullmatch(vertex_type):
        return vertex_type
    return _encode_stem(vertex_type)


def edge_stem(edge_id: EdgeId) -> str:
    """A file-system-safe name for an edge: ``source__relation__target`` when safe."""
    name = edge_table_name(edge_id)
    if _SAFE_NAME_RE.fullmatch(name.replace(_EDGE_DELIM, "_")):
        return name
    return _encode_stem(serialize_edge_key(edge_id))


def _encode_stem(value: str) -> str:
    encoded = base64.urlsafe_b64encode(value.encode("utf-8")).decode("ascii")
    return encoded.rstrip("=")


def is_remote(root: str | Path) -> bool:
    """Whether *root* is an object-storage URL rather than a local directory."""
    return "://" in str(root)


class TablesLayout:
    """Paths of one graph-tables store: relative ones for the manifest, full ones to open."""

    def __init__(self, root: str | Path) -> None:
        text = str(root)
        self.root = text.rstrip("/") if is_remote(text) else str(Path(text).resolve())

    def path(self, relative: str) -> str:
        """The full path of *relative*, a path under the root."""
        return f"{self.root}/{relative}"

    # -- relative paths -------------------------------------------------------

    @staticmethod
    def snapshot_dir(snapshot_id: str) -> str:
        return f"{SNAPSHOTS_DIR}/{check_snapshot_id(snapshot_id)}"

    @classmethod
    def snapshot_file(cls, snapshot_id: str) -> str:
        return f"{cls.snapshot_dir(snapshot_id)}/{SNAPSHOT_FILE}"

    @classmethod
    def schema_file(cls, snapshot_id: str) -> str:
        return f"{cls.snapshot_dir(snapshot_id)}/{SCHEMA_FILE}"

    @classmethod
    def vertex_dir(cls, snapshot_id: str, vertex: str) -> str:
        return f"{cls.snapshot_dir(snapshot_id)}/{VERTICES_DIR}/{vertex_stem(vertex)}"

    @classmethod
    def edge_dir(cls, snapshot_id: str, edge_id: EdgeId) -> str:
        return f"{cls.snapshot_dir(snapshot_id)}/{EDGES_DIR}/{edge_stem(edge_id)}"

    @classmethod
    def vertex_part(cls, snapshot_id: str, vertex: str, part: int) -> str:
        return f"{cls.vertex_dir(snapshot_id, vertex)}/{part_name(part)}"

    @classmethod
    def edge_part(cls, snapshot_id: str, edge_id: EdgeId, part: int) -> str:
        return f"{cls.edge_dir(snapshot_id, edge_id)}/{part_name(part)}"

    @classmethod
    def edge_index_part(cls, snapshot_id: str, edge_id: EdgeId, part: int) -> str:
        """A file of the index by target of the edge table of *edge_id*."""
        return f"{cls.edge_dir(snapshot_id, edge_id)}/{BY_TARGET_DIR}/{part_name(part)}"

    @classmethod
    def aggregate_part(cls, snapshot_id: str, root: str, part: int) -> str:
        return cls.book_part(snapshot_id, AGGREGATES_DIR, root, part)

    @classmethod
    def book_part(cls, snapshot_id: str, directory: str, name: str, part: int) -> str:
        """A file of the store's own table *name* (a part or a support table)."""
        return (
            f"{cls.snapshot_dir(snapshot_id)}/{directory}/"
            f"{vertex_stem(name)}/{part_name(part)}"
        )

    @staticmethod
    def catalog_file(seq: int) -> str:
        if seq < 0:
            raise ValueError(f"catalog entry {seq} is negative")
        return f"{CATALOG_DIR}/{seq:020d}.yaml"

    @staticmethod
    def target_file(target_id: str) -> str:
        return f"{TARGETS_DIR}/{_safe(target_id, 'target id')}.yaml"

    @staticmethod
    def snapshot_of(relative: str) -> str | None:
        """The id of the version whose directory holds *relative*, if any."""
        parts = relative.split("/")
        if len(parts) > 1 and parts[0] == SNAPSHOTS_DIR:
            return parts[1] if SNAPSHOT_ID_RE.fullmatch(parts[1]) else None
        return None


def part_name(part: int) -> str:
    if part < 0:
        raise ValueError(f"part number {part} is negative")
    return f"part-{part:05d}{PART_SUFFIX}"


def _safe(name: str, what: str) -> str:
    if not _SAFE_ID_RE.fullmatch(name) or name in (".", ".."):
        raise ValueError(f"{what} {name!r} must match [A-Za-z0-9_.-]+")
    return name
