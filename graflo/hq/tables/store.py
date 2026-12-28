"""A graph-tables store: its versions, read and committed, and its watermarks.

The root is a local directory or an ``s3://bucket/prefix``
(:mod:`graflo.hq.tables.files`). Which versions exist, and which is the
head, the latest entry of the catalog says (:mod:`graflo.hq.tables.catalog`);
a version's ``snapshot.yaml`` is read only once an entry lists it. A
watermark records which version a database holds after a completed load,
apply or export, named by a digest of the database's identity.
"""

from __future__ import annotations

import os
import threading
from datetime import UTC, datetime
from functools import lru_cache
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urlsplit, urlunsplit

import yaml
from suthing import yaml_loader

from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.layout import (
    CATALOG_DIR,
    STORE_FILE,
    TARGETS_DIR,
    TablesLayout,
)
from graflo.architecture.tables.manifest import (
    FORMAT,
    CatalogEntry,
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


# Keyed by the file's text, so what they return is always what the file says.
# A caller takes a copy: the parsed value is shared.
@lru_cache(maxsize=64)
def _parse_snapshot(text: str) -> SnapshotManifest:
    return SnapshotManifest.loads(text)


@lru_cache(maxsize=64)
def _parse_schema(text: str) -> Schema:
    return Schema.from_dict(yaml.load(text, Loader=yaml_loader))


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
        self._catalog: CatalogEntry | None = None
        self._db: Any = None
        self._db_pid: int | None = None
        self._db_lock = threading.Lock()

    @property
    def remote(self) -> bool:
        """Whether the store is on object storage."""
        return "://" in self.root

    def url(self, relative: str) -> str:
        """What DuckDB reads *relative*, a path under the root, by."""
        return self.files.url(relative)

    def connect(self) -> Any:
        """A DuckDB connection that reads the store's files; the caller closes it.

        Every connection is a cursor on one in-memory database the store keeps
        (one per process), since opening a database costs far more than a
        cursor. A caller must not create objects on it or change its settings:
        the store's other connections share them.
        """
        with self._db_lock:
            if self._db is None or self._db_pid != os.getpid():
                from graflo.hq.bulk import _deps

                self._db = _deps.duckdb().connect()
                self._db_pid = os.getpid()
            con = self._db.cursor()
        return self._reading(con)

    def database(self) -> Any:
        """A DuckDB database of the caller's own that reads the store's files; the caller closes it."""
        from graflo.hq.bulk import _deps

        return self._reading(_deps.duckdb().connect())

    def _reading(self, con: Any) -> Any:
        """*con*, set to read the store's files; closed if it cannot be."""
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
            self.catalog()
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
        from graflo.hq.tables.catalog import entry

        self.files.create_text(
            self.layout.catalog_file(0), entry(None, "create", [], []).dumps()
        )
        self.write_text(STORE_FILE, StoreManifest().to_yaml_str())
        return self

    def upgrade_format(self) -> None:
        """Mark the store as written in this GraFlo's format, before a change to it.

        A store an older GraFlo wrote is read as it is; once this GraFlo
        changes it, a GraFlo that reads only the older format refuses it rather
        than dropping what it does not know.
        """
        text = self.files.read_text(STORE_FILE)
        if text is not None and load_store_manifest(text).format != FORMAT:
            self.write_text(STORE_FILE, StoreManifest().to_yaml_str())

    def catalog(self) -> CatalogEntry:
        """The latest entry of the store's catalog.

        Entries are created in sequence and never deleted, so entry *n*
        existing means every entry below it does. The latest is found by
        probing: steps that double from the last entry this store read, then
        a bisection, never a listing. Once read, a store probes only for the
        entry after the one it holds, so reading an unchanged head costs one
        existence check.

        Raises:
            ValueError: The store has no catalog.
        """
        known = self._catalog
        low = known.seq if known is not None else 0
        if known is None and not self._has_entry(0):
            raise ValueError(
                f"graph-tables store {self.root} has no catalog ({CATALOG_DIR}/), "
                "which this GraFlo needs to know its versions; write the graph "
                "into a new store"
            )
        step = 1
        while self._has_entry(low + step):
            low += step
            step *= 2
        high = low + step  # absent
        while high - low > 1:
            middle = (low + high) // 2
            if self._has_entry(middle):
                low = middle
            else:
                high = middle
        if known is not None and known.seq == low:
            return known
        path = self.layout.catalog_file(low)
        text = self.files.read_text(path)
        if text is None:
            raise ValueError(f"catalog entry {path} of {self.root} vanished")
        found = CatalogEntry.loads(text)
        if found.seq != low:
            raise ValueError(f"catalog entry {path} says it is entry {found.seq}")
        self._catalog = found
        return found

    def _has_entry(self, seq: int) -> bool:
        return self.files.exists(self.layout.catalog_file(seq))

    def versions(self) -> list[str]:
        """Ids of every live version, in the order they were committed."""
        return list(self.catalog().versions)

    def latest(self) -> str | None:
        """The id of the head, the latest committed version, if any."""
        return self.catalog().head

    def snapshot(self, snapshot_id: str) -> SnapshotManifest:
        """The ``snapshot.yaml`` of a live version.

        Raises:
            FileNotFoundError: No such version is live.
        """
        if snapshot_id not in self.catalog().versions:
            raise FileNotFoundError(f"no version {snapshot_id!r} in {self.root}")
        return self.read_snapshot(snapshot_id)

    def read_snapshot(self, snapshot_id: str) -> SnapshotManifest:
        """The ``snapshot.yaml`` under *snapshot_id*, live or not.

        Raises:
            FileNotFoundError: There is no such file.
        """
        text = self.files.read_text(self.layout.snapshot_file(snapshot_id))
        if text is None:
            raise FileNotFoundError(f"no version {snapshot_id!r} in {self.root}")
        return _parse_snapshot(text).model_copy(deep=True)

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
        return VersionSchema(_parse_schema(text).model_copy(deep=True), snapshot)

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
        snapshot_id: str | None,
        mode: Literal["bulk", "upsert", "apply", "export"],
        schema: Schema,
        *,
        applying: str | None = None,
        written: Schema | None = None,
    ) -> TargetWatermark:
        """Record that *target* holds version *snapshot_id*, written in *mode* or exported from it.

        With *applying*, recorded before the first write of that version:
        *target* holds *snapshot_id* (None: nothing) until it is written whole.
        *written* is the schema of the version written, where *schema* adds to it.

        *schema* is the schema the target was written or read under; the
        digest of its profile (:func:`profile_digest`) is recorded too.
        """
        mark = TargetWatermark(
            target=target,
            snapshot=snapshot_id,
            applying=applying,
            mode=mode,
            loaded_at=datetime.now(UTC).replace(microsecond=0),
            profile=profile_digest(schema, DBType(target.db_type), held=written),
        )
        self.upgrade_format()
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


def profile_digest(schema: Schema, flavor: DBType, held: Schema | None = None) -> str:
    """Digest of *schema*'s database profile for *flavor*: how a target stores its elements.

    Two schemas with one digest write a target under the same names, whatever
    types their versions pinned. With *held*, a schema *schema* adds to, the
    digest covers *held*'s elements only: a target written under *held* stores
    nothing yet of the added ones.
    """
    from graflo.architecture.evolution.canonicalize import canonical_payload
    from graflo.architecture.evolution.db_profile import db_profile_of
    from graflo.architecture.evolution.hashing import stable_hash

    core = schema.core_schema
    profile = db_profile_of(
        schema.db_profile, core, core if held is None else held.core_schema
    )
    profile.db_flavor = flavor
    return stable_hash(canonical_payload(profile))


def graflo_version() -> str:
    """The installed graflo version, ``0.0.0`` when it is not installed."""
    try:
        return version("graflo")
    except PackageNotFoundError:
        return "0.0.0"
