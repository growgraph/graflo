"""The ``store.yaml``, ``snapshot.yaml`` and watermark models of a graph-tables store.

A version (snapshot) holds the whole graph: one table per vertex type and one
per edge. Its ``snapshot.yaml`` names every table's files, row counts and
column types; a table the run did not touch keeps its parent's file entries,
so the paths are relative to the store root, not to the version. A watermark
(``targets/<target-id>.yaml``) records which version a database holds. A
diff (``diff.yaml``) counts what changed between two versions, table by table.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Literal, Self

import yaml
from pydantic import Field as PydanticField
from pydantic import field_validator, model_validator

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.schema.vertex import IdentityMode
from graflo.architecture.tables.layout import (
    check_snapshot_id,
    edge_table_name,
)
from graflo.architecture.tables.types import ColumnType

FORMAT = "graflo-tables/1"
FormatId = Literal["graflo-tables/1"]


class StoreManifest(ConfigBaseModel):
    """``store.yaml``: the store's format, nothing that must be kept in step."""

    format: FormatId = FORMAT


class TableFile(ConfigBaseModel):
    """One Parquet part of a table."""

    path: str = PydanticField(..., description="Path relative to the store root.")
    rows: int = PydanticField(..., ge=0)
    sha256: str = PydanticField(..., pattern=r"^[0-9a-f]{64}$")

    @field_validator("path")
    @classmethod
    def _relative(cls, path: str) -> str:
        if path.startswith("/") or "://" in path or ".." in path.split("/"):
            raise ValueError(f"table file path {path!r} must be relative to the root")
        return path


class TableEntry(ConfigBaseModel):
    """A table's files, rows and column types."""

    files: list[TableFile] = PydanticField(default_factory=list)
    rows: int = PydanticField(..., ge=0)
    columns: dict[str, ColumnType] = PydanticField(
        ...,
        description="Column name to type, in table order: the only record of the "
        "version's types. A column whose field ``schema.yaml`` leaves untyped "
        "was inferred.",
    )

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if self.rows != sum(f.rows for f in self.files):
            raise ValueError(
                f"table rows {self.rows} differ from its files' rows "
                f"{sum(f.rows for f in self.files)}"
            )
        return self


class VertexTable(TableEntry):
    """A vertex type's table."""

    identity: IdentityMode = PydanticField(
        ..., description="The vertex type's identity mode."
    )


class EdgeTable(TableEntry):
    """One concrete edge's table."""

    source: str
    target: str
    relation: str | None = None


class RunScope(ConfigBaseModel):
    """What a run covered."""

    resources: list[str] = PydanticField(default_factory=list)
    sources: dict[str, list[str]] = PydanticField(
        default_factory=dict,
        description="Per resource, its sources; for an export, the source database.",
    )


class RunInfo(ConfigBaseModel):
    """The run that produced a version."""

    kind: Literal["bulk", "export", "upsert"]
    scope: RunScope = PydanticField(default_factory=RunScope)


class RunCounts(ConfigBaseModel):
    """The fold's rows for the run: staged, after the fold, rejected."""

    staged: int = PydanticField(..., ge=0)
    folded: int = PydanticField(..., ge=0)
    rejected: int = PydanticField(..., ge=0)


class SnapshotManifest(ConfigBaseModel):
    """``snapshot.yaml``: one version of the graph, written last to commit it."""

    format: FormatId = FORMAT
    id: str
    parent: str | None = PydanticField(
        default=None,
        description="The version this one was built on; none for a rebuild.",
    )
    created_at: datetime
    graflo_version: str
    schema_hash: str
    run: RunInfo
    vertices: dict[str, VertexTable] = PydanticField(default_factory=dict)
    edges: dict[str, EdgeTable] = PydanticField(default_factory=dict)
    counts: RunCounts | None = None

    @field_validator("id")
    @classmethod
    def _id(cls, value: str) -> str:
        return check_snapshot_id(value)

    @field_validator("parent")
    @classmethod
    def _parent(cls, value: str | None) -> str | None:
        return None if value is None else check_snapshot_id(value)

    @field_validator("created_at")
    @classmethod
    def _utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("created_at must carry a time zone")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if self.parent is not None and self.parent >= self.id:
            raise ValueError(
                f"parent {self.parent!r} must be older than the version {self.id!r}"
            )
        for name, table in self.edges.items():
            expected = edge_table_name((table.source, table.target, table.relation))
            if name != expected:
                raise ValueError(
                    f"edge table {name!r} must be named {expected!r} after its edge"
                )
        return self

    def dumps(self) -> str:
        """The YAML text of ``snapshot.yaml``."""
        return self.to_yaml_str()

    @classmethod
    def loads(cls, text: str) -> SnapshotManifest:
        return cls.model_validate(yaml.safe_load(text))

    def files(self) -> list[TableFile]:
        """Every file the version references, its parent's included."""
        tables: list[TableEntry] = [*self.vertices.values(), *self.edges.values()]
        return [file for table in tables for file in table.files]


class TargetIdentity(ConfigBaseModel):
    """A database a version is loaded into, named without credentials."""

    db_type: str
    uri: str | None = PydanticField(
        default=None, description="The connection URI, without user or password."
    )
    database: str | None = None
    schema_name: str | None = None
    path: str | None = PydanticField(
        default=None, description="A file-backed target's directory."
    )

    @field_validator("uri")
    @classmethod
    def _no_credentials(cls, value: str | None) -> str | None:
        if value is not None and "@" in value.split("://", 1)[-1].split("/", 1)[0]:
            raise ValueError("a target identity's uri must not carry user or password")
        return value

    def target_id(self) -> str:
        """The name of this target's watermark file: a digest of its identity."""
        payload = json.dumps(
            self.model_dump(exclude_none=True), sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(payload.encode()).hexdigest()[:16]


class TargetWatermark(ConfigBaseModel):
    """``targets/<target-id>.yaml``: the version a database holds after a load or an export."""

    format: FormatId = FORMAT
    target: TargetIdentity
    snapshot: str
    mode: Literal["bulk", "upsert", "apply", "export"] = PydanticField(
        ...,
        description=(
            "How the target came to hold the version: loaded, applied as a "
            "diff, or exported from it."
        ),
    )
    loaded_at: datetime
    profile: str = PydanticField(
        ...,
        description=(
            "Digest of the database profile the target was written under: the "
            "names it stores elements by. An apply under another profile is refused."
        ),
    )

    @field_validator("snapshot")
    @classmethod
    def _snapshot(cls, value: str) -> str:
        return check_snapshot_id(value)

    @field_validator("loaded_at")
    @classmethod
    def _utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("loaded_at must carry a time zone")
        return value.astimezone(UTC)

    def dumps(self) -> str:
        return self.to_yaml_str()

    @classmethod
    def loads(cls, text: str) -> TargetWatermark:
        return cls.model_validate(yaml.safe_load(text))


class TableChanges(ConfigBaseModel):
    """What changed in one table between two versions, by ``_key`` and ``_hash``."""

    inserted: int = PydanticField(default=0, ge=0)
    updated: int = PydanticField(default=0, ge=0)
    deleted: int = PydanticField(default=0, ge=0)
    shared: bool = PydanticField(
        default=False,
        description="Both versions hold the same files, so the table was not read.",
    )

    @property
    def changed(self) -> int:
        return self.inserted + self.updated + self.deleted


class VersionDiff(ConfigBaseModel):
    """``diff.yaml``: what changed from version *a* to version *b*, per table."""

    format: FormatId = FORMAT
    a: str
    b: str
    vertices: dict[str, TableChanges] = PydanticField(default_factory=dict)
    edges: dict[str, TableChanges] = PydanticField(default_factory=dict)

    @field_validator("a", "b")
    @classmethod
    def _snapshot(cls, value: str) -> str:
        return check_snapshot_id(value)

    @property
    def changed(self) -> int:
        """Rows inserted, updated or deleted, over every table."""
        tables = [*self.vertices.values(), *self.edges.values()]
        return sum(t.changed for t in tables)

    def dumps(self) -> str:
        return self.to_yaml_str()

    @classmethod
    def loads(cls, text: str) -> VersionDiff:
        return cls.model_validate(yaml.safe_load(text))


def load_store_manifest(text: str) -> StoreManifest:
    return StoreManifest.model_validate(yaml.safe_load(text))
