"""A graph-tables store on disk: its versions, read and committed, and its watermarks.

A version exists once its ``snapshot.yaml`` does; that file is written last,
under a temporary name and then renamed. The latest version is the greatest
id. A watermark records which version a database holds after a completed
load or apply, named by a digest of the database's identity. Object-storage roots are
not opened here yet.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import TYPE_CHECKING, Literal
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

import yaml

from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.layout import (
    SNAPSHOT_FILE,
    SNAPSHOT_ID_RE,
    SNAPSHOTS_DIR,
    STORE_FILE,
    TablesLayout,
    is_remote,
)
from graflo.architecture.tables.manifest import (
    SnapshotManifest,
    StoreManifest,
    TargetIdentity,
    TargetWatermark,
    load_store_manifest,
)

if TYPE_CHECKING:
    from graflo.connections.onto import DBConfig


class TablesStore:
    """A local graph-tables store rooted at *root*."""

    def __init__(self, root: str | Path) -> None:
        if is_remote(root):
            raise ValueError(
                f"graph-tables root {root!r}: object-storage roots are not "
                "supported yet; give a local directory"
            )
        self.layout = TablesLayout(root)
        self.root = Path(self.layout.root)

    def path(self, relative: str) -> Path:
        """The local path of *relative*, a path under the root."""
        return self.root / relative

    def open(self) -> TablesStore:
        """Create the store if the root holds none; check its format otherwise.

        Raises:
            ValueError: The root holds files but no store, or another format.
        """
        store_file = self.path(STORE_FILE)
        if store_file.exists():
            load_store_manifest(store_file.read_text())
            return self
        if self.root.exists() and any(self.root.iterdir()):
            raise ValueError(
                f"{self.root} holds files but no {STORE_FILE}; give an empty or "
                "new directory for a graph-tables store"
            )
        self.write_text(STORE_FILE, StoreManifest().to_yaml_str())
        return self

    def versions(self) -> list[str]:
        """Ids of every committed version, oldest first."""
        directory = self.path(SNAPSHOTS_DIR)
        if not directory.is_dir():
            return []
        return sorted(
            p.name
            for p in directory.iterdir()
            if SNAPSHOT_ID_RE.fullmatch(p.name) and (p / SNAPSHOT_FILE).is_file()
        )

    def latest(self) -> str | None:
        """The id of the latest committed version, if any."""
        found = self.versions()
        return found[-1] if found else None

    def snapshot(self, snapshot_id: str) -> SnapshotManifest:
        """The ``snapshot.yaml`` of a committed version.

        Raises:
            FileNotFoundError: No such version is committed.
        """
        path = self.path(self.layout.snapshot_file(snapshot_id))
        if not path.is_file():
            raise FileNotFoundError(f"no version {snapshot_id!r} in {self.root}")
        return SnapshotManifest.loads(path.read_text())

    def schema(self, snapshot_id: str) -> Schema:
        """The schema a version's tables were written under, inferred types pinned."""
        text = self.path(self.layout.schema_file(snapshot_id)).read_text()
        return Schema.from_dict(yaml.safe_load(text))

    def watermark(self, target: TargetIdentity) -> TargetWatermark | None:
        """Which version *target* holds, as its last completed load or apply recorded."""
        path = self.path(self.layout.target_file(target.target_id()))
        if not path.is_file():
            return None
        return TargetWatermark.loads(path.read_text())

    def record_holds(
        self,
        target: TargetIdentity,
        snapshot_id: str,
        mode: Literal["bulk", "upsert", "apply"],
    ) -> TargetWatermark:
        """Record that *target* holds version *snapshot_id*, written in *mode*."""
        mark = TargetWatermark(
            target=target,
            snapshot=snapshot_id,
            mode=mode,
            loaded_at=datetime.now(UTC).replace(microsecond=0),
        )
        self.write_text(self.layout.target_file(target.target_id()), mark.dumps())
        return mark

    def write_text(self, relative: str, text: str) -> None:
        """Write *text* to *relative* atomically: whole or not at all."""
        path = self.path(relative)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.{uuid4().hex}.tmp")
        with open(tmp, "w") as out:
            out.write(text)
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, path)


def target_identity(conn_conf: DBConfig) -> TargetIdentity:
    """The identity of the database *conn_conf* connects to, without credentials.

    The URI keeps its scheme, host, port and path; user, password, query and
    fragment are dropped. A file-backed target is named by its directory. Take
    it once the target's namespace is resolved, as a load does, so it names
    the database the rows went to.
    """
    from graflo.connections.grafeo import GrafeoConfig
    from graflo.connections.graflo_backend import GraFloBackendConfig

    path: Path | None = None
    if isinstance(conn_conf, GraFloBackendConfig):
        path = conn_conf.output_dir
    elif isinstance(conn_conf, GrafeoConfig):
        path = conn_conf.path
    return TargetIdentity(
        db_type=conn_conf.connection_type.value,
        uri=_without_credentials(conn_conf.uri),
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


def graflo_version() -> str:
    """The installed graflo version, ``0.0.0`` when it is not installed."""
    try:
        return version("graflo")
    except PackageNotFoundError:
        return "0.0.0"
