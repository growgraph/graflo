"""The bulk protocol written to files: what every bundle writer shares.

A bundle writer stands where a database connection stands in
:func:`~graflo.hq.bulk.run.write_folded_to`. It receives the chunks the
target's online bulk writer would receive (stored names, derived keys and
values) and writes them as the target's importer reads them. It counts what it
wrote, so the load's count check holds for a bundle too.
"""

from __future__ import annotations

import abc
import re
from pathlib import Path
from typing import ClassVar, Self

import yaml
from pydantic import BaseModel
from suthing import yaml_dumper

from graflo.architecture.schema import Schema
from graflo.connections.bulk import BulkConfig
from graflo.db.bulk import (
    BulkCounts,
    BulkEdgeChunk,
    BulkPlan,
    BulkVertexChunk,
    StoredEdgeId,
)
from graflo.onto import DBType

BUNDLE_FORMAT = "graflo-bundle/1"
#: The bundle's description, written last: a bundle without it is incomplete.
BUNDLE_FILE = "bundle.yaml"

_UNSAFE = re.compile(r"[^A-Za-z0-9_.-]")


class BundleManifest(BaseModel):
    """``bundle.yaml``: what a bundle holds and the commands that import it."""

    format: str = BUNDLE_FORMAT
    target: str
    snapshot_id: str
    database: str
    graflo: str
    vertices: dict[str, int]
    """Rows per stored vertex type."""
    edges: dict[str, int]
    """Rows per stored edge, as ``source relation target``."""
    files: list[str]
    """Every file of the bundle but this one, relative to it."""
    steps: list[str]
    """What the operator runs, in order."""

    def dumps(self) -> str:
        return yaml.dump(
            self.model_dump(), Dumper=yaml_dumper, sort_keys=False, allow_unicode=True
        )


def edge_label(stored_id: StoredEdgeId) -> str:
    source, relation, target = stored_id
    return f"{source} {relation or ''} {target}".replace("  ", " ")


class BundleWriter(abc.ABC):
    """Writes one target's import files from the chunks of a bulk load."""

    target: ClassVar[str]
    flavor: ClassVar[DBType]

    def __init__(self, out: Path, database: str) -> None:
        self.out = out
        self.database = database
        self.vertex_rows: dict[str, int] = {}
        self.edge_rows: dict[StoredEdgeId, int] = {}
        self.files: list[str] = []
        self._stems: dict[str, set[str]] = {}

    # -- the bulk protocol ----------------------------------------------------

    def bulk_begin(
        self,
        schema: Schema,
        cfg: BulkConfig,
        *,
        recreate: bool = False,
        resume: bool = False,
    ) -> BulkPlan:
        """One chunk at a time, so files are written in the load's order.

        A resumed bundle writes every chunk again: the files of the stopped
        run were removed before it began.
        """
        self.begin(schema)
        return BulkPlan(max_parallel=1, restart=resume)

    def bulk_write_vertices(self, schema: Schema, chunk: BulkVertexChunk) -> None:
        name = chunk.class_name
        self.vertex_rows[name] = self.vertex_rows.get(name, 0) + len(chunk.rows)
        self.write_vertices(chunk)

    def bulk_prepare_edges(self, schema: Schema) -> None:
        """Nothing: the importer matches endpoints itself."""

    def bulk_write_edges(self, schema: Schema, chunk: BulkEdgeChunk) -> None:
        stored = chunk.stored_id
        self.edge_rows[stored] = self.edge_rows.get(stored, 0) + len(chunk.rows)
        self.write_edges(chunk)

    def bulk_finish(self, schema: Schema) -> BulkCounts:
        """Close the data files and write the scripts; count what was written."""
        self.finish(schema)
        return BulkCounts(vertices=dict(self.vertex_rows), edges=dict(self.edge_rows))

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    # -- what a target writes ---------------------------------------------------

    def begin(self, schema: Schema) -> None:
        """Called once, with the physical schema, before any chunk."""

    @abc.abstractmethod
    def write_vertices(self, chunk: BulkVertexChunk) -> None: ...

    @abc.abstractmethod
    def write_edges(self, chunk: BulkEdgeChunk) -> None: ...

    @abc.abstractmethod
    def finish(self, schema: Schema) -> None: ...

    @abc.abstractmethod
    def steps(self) -> list[str]:
        """The commands the operator runs, in order, for ``bundle.yaml``."""

    # -- helpers ----------------------------------------------------------------

    def file_stem(self, kind: str, name: str) -> str:
        """A file name for *name* under *kind*, unique within it, safe on any filesystem."""
        taken = self._stems.setdefault(kind, set())
        base = _UNSAFE.sub("_", name) or "_"
        stem, n = base, 1
        while stem.lower() in taken:
            n += 1
            stem = f"{base}-{n}"
        taken.add(stem.lower())
        return stem

    def path(self, relative: str) -> Path:
        """*relative* under the bundle, recorded as one of its files."""
        if relative not in self.files:
            self.files.append(relative)
        path = self.out / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def write_text(self, relative: str, text: str, *, executable: bool = False) -> None:
        path = self.path(relative)
        path.write_text(text)
        if executable:
            path.chmod(0o755)


def sh_quote(text: str) -> str:
    """*text* as one POSIX shell word."""
    return "'" + text.replace("'", "'\"'\"'") + "'"


__all__ = [
    "BUNDLE_FILE",
    "BUNDLE_FORMAT",
    "BundleManifest",
    "BundleWriter",
    "edge_label",
    "sh_quote",
]
