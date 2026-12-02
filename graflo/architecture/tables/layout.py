"""Paths in a graph-tables store, local or in object storage.

A store root is a local directory or an ``s3://bucket/prefix`` URL, so paths
are built as text with ``/``. Paths recorded in ``snapshot.yaml`` are relative
to the root: a version may reference its parent's files.

::

    <root>/store.yaml
    <root>/snapshots/<id>/snapshot.yaml      written last; commits the version
    <root>/snapshots/<id>/schema.yaml
    <root>/snapshots/<id>/vertices/<Vertex>/part-00000.parquet
    <root>/snapshots/<id>/edges/<source>__<relation>__<target>/part-00000.parquet
    <root>/targets/<target-id>.yaml
    <root>/bundles/<id>/<target>/
    <root>/diffs/<a>..<b>/
"""

from __future__ import annotations

import re
import secrets
from datetime import UTC, datetime
from pathlib import Path

from graflo.architecture.backend.layout import GraFloLayout, edge_stem, vertex_stem
from graflo.architecture.graph_types.identifiers import EdgeId

STORE_FILE = "store.yaml"
SNAPSHOT_FILE = "snapshot.yaml"
SCHEMA_FILE = "schema.yaml"
SNAPSHOTS_DIR = "snapshots"
TARGETS_DIR = "targets"
BUNDLES_DIR = "bundles"
DIFFS_DIR = "diffs"
VERTICES_DIR = "vertices"
EDGES_DIR = "edges"
PART_SUFFIX = ".parquet"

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

    Names that are not plain identifiers fall back to the JSON form of the
    edge id, as the file backend names them.
    """
    return GraFloLayout.edge_key_to_index_name(edge_id)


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

    @staticmethod
    def target_file(target_id: str) -> str:
        return f"{TARGETS_DIR}/{_safe(target_id, 'target id')}.yaml"

    @classmethod
    def bundle_dir(cls, snapshot_id: str, target: str) -> str:
        return (
            f"{BUNDLES_DIR}/{check_snapshot_id(snapshot_id)}/{_safe(target, 'target')}"
        )

    @staticmethod
    def diff_dir(a: str, b: str) -> str:
        return f"{DIFFS_DIR}/{check_snapshot_id(a)}..{check_snapshot_id(b)}"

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
