"""A graph-tables store: its versions, read and committed, and its watermarks.

The root is a local directory or an ``s3://bucket/prefix``
(:mod:`graflo.hq.tables.files`). A version exists once its ``snapshot.yaml``
does; that file is written last, whole (renamed into place on disk, one
upload on object storage). The latest version is the greatest id. A
watermark records which version a database holds after a completed load,
apply or export, named by a digest of the database's identity.
"""

from __future__ import annotations

from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urlsplit, urlunsplit

import yaml

from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.layout import (
    SNAPSHOT_FILE,
    SNAPSHOT_ID_RE,
    SNAPSHOTS_DIR,
    STORE_FILE,
    TARGETS_DIR,
    TablesLayout,
)
from graflo.architecture.tables.manifest import (
    SnapshotManifest,
    StoreManifest,
    TargetIdentity,
    TargetWatermark,
    load_store_manifest,
)
from graflo.architecture.tables.version import VersionSchema
from graflo.onto import DBType

if TYPE_CHECKING:
    from graflo.connections.onto import DBConfig
    from graflo.connections.sources import FilesConnConfig


#: The index of the removed JSON Lines file form, refused by name.
_OLD_FORM_INDEX = "INDEX.json"


class TablesStore:
    """The graph-tables store at *root*: a local directory, an ``s3://`` URL or a files connection.

    An ``s3://`` URL takes its endpoint and credentials from boto3's standard
    chain; a :class:`~graflo.connections.sources.FilesConnConfig` names them.
    """

    def __init__(self, root: str | Path | FilesConnConfig) -> None:
        from graflo.hq.tables.files import store_files

        self.files = store_files(root)
        self.layout = TablesLayout(self.files.root)
        self.root: str = self.files.root

    @property
    def remote(self) -> bool:
        """Whether the store is on object storage."""
        return "://" in self.root

    def url(self, relative: str) -> str:
        """What DuckDB reads *relative*, a path under the root, by."""
        return self.files.url(relative)

    def connect(self) -> Any:
        """A DuckDB connection that reads the store's files."""
        from graflo.hq.bulk import _deps

        con = _deps.duckdb().connect()
        try:
            self.files.configure(con)
        except BaseException:
            con.close()
            raise
        return con

    def staged_path(self, relative: str, staging_dir: Path) -> Path:
        """Where a run writes the store's *relative* before :meth:`publish`.

        In the store itself on disk; in *staging_dir* for object storage,
        where the file is kept once published.
        """
        return self.files.staged_path(relative, staging_dir)

    def publish(self, local: Path, relative: str) -> None:
        """Make the finished file *local* the store's *relative*."""
        self.files.publish(local, relative)

    def open(self, *, create: bool = False) -> TablesStore:
        """Check the store's format; with *create*, make the store if the root holds none.

        Only a path that writes a version creates a store; a read of a root
        that holds none is refused, so a mistyped root is never made a store.

        Raises:
            FileNotFoundError: Without *create*, the root holds no store.
            ValueError: The root holds files but no store, or another format.
        """
        text = self.files.read_text(STORE_FILE)
        if text is not None:
            load_store_manifest(text)
            return self
        if self.files.read_text(_OLD_FORM_INDEX) is not None:
            raise ValueError(
                f"{self.root} holds a graph in the JSON Lines file form "
                f"({_OLD_FORM_INDEX}), which GraFlo no longer reads; ingest the "
                "graph again into a new graph-tables store"
            )
        if not self.files.is_empty():
            raise ValueError(
                f"{self.root} holds files but no {STORE_FILE}; give an empty or "
                "new location for a graph-tables store"
            )
        if not create:
            raise FileNotFoundError(f"{self.root} holds no graph-tables store")
        self.write_text(STORE_FILE, StoreManifest().to_yaml_str())
        return self

    def versions(self) -> list[str]:
        """Ids of every committed version, oldest first."""
        found = []
        for path in self.files.list_files(SNAPSHOTS_DIR):
            parts = path.split("/")
            if (
                len(parts) == 3
                and parts[2] == SNAPSHOT_FILE
                and SNAPSHOT_ID_RE.fullmatch(parts[1])
            ):
                found.append(parts[1])
        return sorted(found)

    def latest(self) -> str | None:
        """The id of the latest committed version, if any."""
        found = self.versions()
        return found[-1] if found else None

    def snapshot(self, snapshot_id: str) -> SnapshotManifest:
        """The ``snapshot.yaml`` of a committed version.

        Raises:
            FileNotFoundError: No such version is committed.
        """
        text = self.files.read_text(self.layout.snapshot_file(snapshot_id))
        if text is None:
            raise FileNotFoundError(f"no version {snapshot_id!r} in {self.root}")
        return SnapshotManifest.loads(text)

    def version_schema(self, snapshot_id: str) -> VersionSchema:
        """The schema of a committed version: its ``schema.yaml`` and its column types.

        Raises:
            FileNotFoundError: No such version is committed, or it has no schema.
        """
        snapshot = self.snapshot(snapshot_id)
        text = self.files.read_text(self.layout.schema_file(snapshot_id))
        if text is None:
            raise FileNotFoundError(
                f"no schema of version {snapshot_id!r} in {self.root}"
            )
        return VersionSchema(Schema.from_dict(yaml.safe_load(text)), snapshot)

    def watermarks(self) -> list[TargetWatermark]:
        """Every target the store records a version for."""
        marks = []
        for path in self.files.list_files(TARGETS_DIR):
            if path.count("/") == 1 and path.endswith(".yaml"):
                text = self.files.read_text(path)
                if text is not None:
                    marks.append(TargetWatermark.loads(text))
        return marks

    def watermark(self, target: TargetIdentity) -> TargetWatermark | None:
        """Which version *target* holds, as its last completed load or apply recorded."""
        text = self.files.read_text(self.layout.target_file(target.target_id()))
        return None if text is None else TargetWatermark.loads(text)

    def record_holds(
        self,
        target: TargetIdentity,
        snapshot_id: str,
        mode: Literal["bulk", "upsert", "apply", "export"],
        schema: Schema,
    ) -> TargetWatermark:
        """Record that *target* holds version *snapshot_id*, written in *mode* or exported from it.

        *schema* is the schema the target was written or read under; the
        digest of its profile (:func:`profile_digest`) is recorded too.
        """
        mark = TargetWatermark(
            target=target,
            snapshot=snapshot_id,
            mode=mode,
            loaded_at=datetime.now(UTC).replace(microsecond=0),
            profile=profile_digest(schema, DBType(target.db_type)),
        )
        self.write_text(self.layout.target_file(target.target_id()), mark.dumps())
        return mark

    def forget_holds(self, target: TargetIdentity) -> None:
        """Record nothing for *target*: what it holds is no version of the store."""
        self.files.delete(self.layout.target_file(target.target_id()))

    def write_text(self, relative: str, text: str) -> None:
        """Write *text* to *relative* atomically: whole or not at all."""
        self.files.write_text(relative, text)


def target_identity(conn_conf: DBConfig) -> TargetIdentity:
    """The identity of the database *conn_conf* connects to, without credentials.

    The URI keeps its scheme, host, port and path; user, password, query and
    fragment are dropped. A file-backed target is named by its directory. Take
    it once the target's namespace is resolved, as a load does, so it names
    the database the rows went to.
    """
    from graflo.connections.grafeo import GrafeoConfig
    from graflo.connections.graph_tables import GraphTablesConfig
    from graflo.connections.sources import FilesConnConfig

    path: Path | str | None = None
    uri = conn_conf.uri
    if isinstance(conn_conf, GraphTablesConfig):
        root = conn_conf.root
        text = str(root.root if isinstance(root, FilesConnConfig) else root)
        if "://" in text:
            uri = text
        else:
            path = text
    elif isinstance(conn_conf, GrafeoConfig):
        path = conn_conf.path
    return TargetIdentity(
        db_type=conn_conf.connection_type.value,
        uri=_without_credentials(uri),
        database=conn_conf.database,
        schema_name=conn_conf.schema_name,
        path=None if path is None else str(Path(path).resolve()),
    )


def _without_credentials(uri: str | None) -> str | None:
    if not uri:
        return None
    parts = urlsplit(uri)
    netloc = parts.hostname or ""
    if parts.port is not None:
        netloc = f"{netloc}:{parts.port}"
    return urlunsplit((parts.scheme, netloc, parts.path, "", ""))


def profile_digest(schema: Schema, flavor: DBType) -> str:
    """Digest of *schema*'s database profile for *flavor*: how a target stores its elements.

    Two schemas with one digest write a target under the same names, whatever
    types their versions pinned.
    """
    from graflo.architecture.evolution.canonicalize import canonical_payload
    from graflo.architecture.evolution.hashing import stable_hash

    profile = schema.db_profile.model_copy(deep=True)
    profile.db_flavor = flavor
    return stable_hash(canonical_payload(profile))


def graflo_version() -> str:
    """The installed graflo version, ``0.0.0`` when it is not installed."""
    try:
        return version("graflo")
    except PackageNotFoundError:
        return "0.0.0"
