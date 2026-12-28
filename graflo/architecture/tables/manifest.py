"""The ``store.yaml``, catalog, ``snapshot.yaml`` and watermark models of a graph-tables store.

The catalog (``catalog/<seq>.yaml``) says which versions exist: each change
to the store's versions (a commit, a drop, a garbage collection) creates the
next entry, which lists every live version and the head. A version (snapshot)
holds the whole graph: one table per vertex type and one per edge, and, for a
maintained manifest, one aggregate table per root type (the store's own
bookkeeping, which no database receives). Its ``snapshot.yaml`` names every
table's files, row counts and column types; a table the run did not touch
keeps its parent's file entries, so the paths are relative to the store root,
not to the version. A watermark
(``targets/<target-id>.yaml``) records which version a database holds. A
diff (``diff.yaml``) counts what changed between two versions, table by table.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Annotated, Literal, Self

import yaml
from pydantic import AfterValidator, ConfigDict, field_validator, model_validator
from pydantic import Field as PydanticField
from suthing import stable_hash, yaml_loader

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.schema.vertex import IdentityMode
from graflo.architecture.tables.layout import (
    check_snapshot_id,
    edge_table_name,
)
from graflo.architecture.tables.types import ColumnType

#: The format this GraFlo writes. Format 2 adds aggregate tables, which a
#: GraFlo reading format 1 would drop from the versions it commits.
FORMAT = "graflo-tables/2"
#: The formats this GraFlo reads.
READ_FORMATS = ("graflo-tables/1", FORMAT)
_FORMAT_RE = re.compile(r"^graflo-tables/(\d+)$")


def _check_format(value: str) -> str:
    """*value*, a format this GraFlo reads: one of :data:`READ_FORMATS`.

    Raises:
        ValueError: A newer major version, named, or not a graph-tables format.
    """
    match = _FORMAT_RE.fullmatch(value)
    if match is None:
        raise ValueError(f"{value!r} is not a graph-tables format")
    if value not in READ_FORMATS:
        raise ValueError(
            f"written in format {value}, which this GraFlo does not read (it "
            f"reads {', '.join(READ_FORMATS)}); use a GraFlo that reads {value}"
        )
    return value


FormatId = Annotated[str, AfterValidator(_check_format)]


class StoredModel(ConfigBaseModel):
    """A model of a file in the store.

    Fields a later GraFlo adds within a format version are ignored on reading,
    so an older GraFlo reads the store; a new major version is refused.
    """

    model_config = ConfigDict(extra="ignore")


class StoreManifest(StoredModel):
    """``store.yaml``: the store's format, nothing that must be kept in step."""

    format: FormatId = FORMAT


CatalogChange = Literal["create", "commit", "drop", "gc"]


class CatalogEntry(StoredModel):
    """``catalog/<seq>.yaml``: the store's live versions after one change.

    Entries are created exclusively, in sequence, so of two changes made on
    the same entry exactly one lands; the other re-reads and decides again.
    """

    format: FormatId = FORMAT
    seq: int = PydanticField(..., ge=0, description="The entry's place in sequence.")
    change: CatalogChange
    subject: list[str] = PydanticField(
        default_factory=list,
        description="The versions the change committed or dropped.",
    )
    versions: list[str] = PydanticField(
        default_factory=list,
        description="Every live version, in the order they were committed.",
    )
    head: str | None = PydanticField(
        default=None,
        description="The latest version: the last of ``versions``, none when empty.",
    )
    last_gc: int | None = PydanticField(
        default=None,
        description="The ``seq`` of the latest garbage collection, if any.",
    )
    at: datetime

    @field_validator("versions", "subject")
    @classmethod
    def _ids(cls, value: list[str]) -> list[str]:
        for snapshot_id in value:
            check_snapshot_id(snapshot_id)
        if len(set(value)) != len(value):
            raise ValueError("a version is listed twice")
        return value

    @field_validator("at")
    @classmethod
    def _utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("at must carry a time zone")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def _head(self) -> Self:
        expected = self.versions[-1] if self.versions else None
        if self.head != expected:
            raise ValueError(
                f"head {self.head!r} must be the last live version {expected!r}"
            )
        if self.last_gc is not None and self.last_gc > self.seq:
            raise ValueError(f"last_gc {self.last_gc} is after the entry {self.seq}")
        return self

    def dumps(self) -> str:
        return self.to_yaml_str()

    @classmethod
    def loads(cls, text: str) -> CatalogEntry:
        return cls.model_validate(yaml.load(text, Loader=yaml_loader))


class TableFile(StoredModel):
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


class TableEntry(StoredModel):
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
    key: list[str] = PydanticField(
        ...,
        description="The columns that identify a vertex, in identity order; "
        "``_key`` is their typed key.",
    )


class EdgeTable(TableEntry):
    """One concrete edge's table.

    ``source_key`` references the source vertex table's ``key`` column for
    column, ``target_key`` the target's, as SQL/PGQ's ``SOURCE KEY …
    REFERENCES`` reads them.
    """

    source: str
    target: str
    relation: str | None = None
    source_key: list[str] = PydanticField(
        ..., description="The columns holding the source vertex's key."
    )
    target_key: list[str] = PydanticField(
        ..., description="The columns holding the target vertex's key."
    )
    key: list[str] = PydanticField(
        ...,
        description="The columns that identify an edge: both endpoints' keys, "
        "then the edge's own identity properties, which key parallel edges.",
    )
    by_target: list[TableFile] = PydanticField(
        default_factory=list,
        description="The table's rows by target: ``_key``, ``target_key`` and the "
        "edge's ``access_zones``, if it declares them, sorted by ``target_key``. "
        "Read only to find edges by their target; empty for a table written "
        "before the index.",
    )

    @model_validator(mode="after")
    def _index_rows(self) -> Self:
        if self.by_target and sum(f.rows for f in self.by_target) != self.rows:
            raise ValueError(
                f"edge table rows {self.rows} differ from its index's rows "
                f"{sum(f.rows for f in self.by_target)}"
            )
        return self

    @model_validator(mode="after")
    def _endpoints_in_key(self) -> Self:
        if self.key[: len(self.source_key) + len(self.target_key)] != [
            *self.source_key,
            *self.target_key,
        ]:
            raise ValueError("an edge table's key must start with its endpoints' keys")
        return self


class AggregateTable(StoredModel):
    """One of the store's own tables: a root type's parts, or a derived type's supports.

    Its columns are fixed (:data:`~graflo.architecture.tables.aggregates.AGGREGATE_COLUMNS`,
    :data:`~graflo.architecture.tables.aggregates.SUPPORT_COLUMNS`); it sits
    outside the tables contract, so diff, apply, load and export never read it.
    """

    files: list[TableFile] = PydanticField(default_factory=list)
    rows: int = PydanticField(..., ge=0)

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if self.rows != sum(f.rows for f in self.files):
            raise ValueError(
                f"table rows {self.rows} differ from its files' rows "
                f"{sum(f.rows for f in self.files)}"
            )
        return self


class RunScope(StoredModel):
    """What a run covered."""

    resources: list[str] = PydanticField(default_factory=list)
    sources: dict[str, list[str]] = PydanticField(
        default_factory=dict,
        description="Per resource, its sources; for an export, the source database.",
    )


class RunInfo(StoredModel):
    """The run that produced a version."""

    kind: Literal["bulk", "export", "upsert"]
    scope: RunScope = PydanticField(default_factory=RunScope)


class RunCounts(StoredModel):
    """The fold's rows for the run: staged, after the fold, rejected."""

    staged: int = PydanticField(..., ge=0)
    folded: int = PydanticField(..., ge=0)
    rejected: int = PydanticField(..., ge=0)


class SnapshotManifest(StoredModel):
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
    aggregates: dict[str, AggregateTable] = PydanticField(
        default_factory=dict,
        description="Per root type, its aggregate table.",
    )
    supports: dict[str, AggregateTable] = PydanticField(
        default_factory=dict,
        description="Per derived type (vertex type or edge table), its support table.",
    )
    maintained: bool | None = PydanticField(
        default=None,
        description="Whether a maintained manifest, or a plain one, claimed the run "
        "or the version it was built on; none when neither did.",
    )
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

    @property
    def holds_rows(self) -> bool:
        """Whether the version holds a row, a part or a support."""
        tables: list[TableEntry | AggregateTable] = [
            *self.vertices.values(),
            *self.edges.values(),
        ]
        return self.holds_parts or any(table.rows for table in tables)

    @property
    def holds_parts(self) -> bool:
        """Whether the version holds a part or a support, which only a maintained manifest writes."""
        books = (*self.aggregates.values(), *self.supports.values())
        return any(book.rows for book in books)

    def dumps(self) -> str:
        """The YAML text of ``snapshot.yaml``."""
        return self.to_yaml_str()

    @classmethod
    def loads(cls, text: str) -> SnapshotManifest:
        return cls.model_validate(yaml.load(text, Loader=yaml_loader))

    def files(self) -> list[TableFile]:
        """Every file the version references, its parent's included."""
        tables: list[TableEntry | AggregateTable] = [
            *self.vertices.values(),
            *self.edges.values(),
            *self.aggregates.values(),
            *self.supports.values(),
        ]
        indexes = [file for table in self.edges.values() for file in table.by_target]
        return [file for table in tables for file in table.files] + indexes


class TargetIdentity(StoredModel):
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
        return stable_hash(self.model_dump(exclude_none=True), length=16)


class TargetWatermark(StoredModel):
    """``targets/<target-id>.yaml``: the version a database holds, and the one being written to it."""

    format: FormatId = FORMAT
    target: TargetIdentity
    snapshot: str | None = PydanticField(
        default=None,
        description="The version held whole; None while an empty target is filled.",
    )
    applying: str | None = PydanticField(
        default=None,
        description=(
            "The version being written over ``snapshot``, recorded before the "
            "first write. Still set after a stop: the target then holds part of "
            "both, and the next apply finishes this version first."
        ),
    )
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

    @field_validator("snapshot", "applying")
    @classmethod
    def _snapshot(cls, value: str | None) -> str | None:
        return None if value is None else check_snapshot_id(value)

    @model_validator(mode="after")
    def _names_a_version(self) -> TargetWatermark:
        if self.snapshot is None and self.applying is None:
            raise ValueError("a watermark names the version held or being applied")
        return self

    @property
    def versions(self) -> list[str]:
        """The versions an apply to the target reads: the one held, then the one being applied."""
        return [v for v in (self.snapshot, self.applying) if v is not None]

    @property
    def written_under(self) -> str:
        """The version whose schema the target was last written under."""
        return self.versions[-1]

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
        return cls.model_validate(yaml.load(text, Loader=yaml_loader))


class TableChanges(StoredModel):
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


class VersionDiff(StoredModel):
    """``diff.yaml``: what changed from version *a* to version *b*, per table."""

    format: FormatId = FORMAT
    a: str | None = PydanticField(
        default=None, description="None when *b* was written to an empty database."
    )
    b: str
    vertices: dict[str, TableChanges] = PydanticField(default_factory=dict)
    edges: dict[str, TableChanges] = PydanticField(default_factory=dict)

    @field_validator("a", "b")
    @classmethod
    def _snapshot(cls, value: str | None) -> str | None:
        return None if value is None else check_snapshot_id(value)

    @property
    def changed(self) -> int:
        """Rows inserted, updated or deleted, over every table."""
        tables = [*self.vertices.values(), *self.edges.values()]
        return sum(t.changed for t in tables)

    def dumps(self) -> str:
        return self.to_yaml_str()

    @classmethod
    def loads(cls, text: str) -> VersionDiff:
        return cls.model_validate(yaml.load(text, Loader=yaml_loader))


def load_store_manifest(text: str) -> StoreManifest:
    return StoreManifest.model_validate(yaml.load(text, Loader=yaml_loader))
