"""The files of a graph-tables store, in a local directory or under an ``s3://`` prefix.

:class:`StoreFiles` is what a store needs of where it lives: read, write and
list small files by their path under the root, publish a finished file, and
let DuckDB read Parquet in place. :class:`LocalFiles` keeps them in a
directory; :class:`S3Files` in a bucket, through boto3 (the ``s3`` extra),
with DuckDB reading through its ``httpfs`` extension.

The endpoint and credentials of an ``s3://`` root come from a
:class:`~graflo.connections.sources.FilesConnConfig` or, where it names
none, from boto3's standard chain (``AWS_*`` variables, profiles, instance
roles, ``AWS_ENDPOINT_URL``). DuckDB gets them as a temporary secret of its
connection; they are never written to the store.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlsplit
from uuid import uuid4

from graflo.connections.sources import FilesConnConfig

S3_SCHEME = "s3://"


class StoreFiles(Protocol):
    """Where a store's files live; paths are relative to the root, with ``/``."""

    root: str

    def url(self, relative: str) -> str:
        """What DuckDB reads *relative* by."""
        ...

    def read_text(self, relative: str) -> str | None:
        """The text of *relative*, ``None`` when there is no such file."""
        ...

    def write_text(self, relative: str, text: str) -> None:
        """Write *relative* whole: a reader sees the old file or the new one."""
        ...

    def create_text(self, relative: str, text: str) -> bool:
        """Create *relative* with *text* unless it exists; whether it was created.

        Exclusive: of two writers creating one file, exactly one succeeds.
        """
        ...

    def delete(self, relative: str) -> None:
        """Remove *relative*; nothing when there is no such file."""
        ...

    def exists(self, relative: str) -> bool:
        """Whether the file *relative* exists."""
        ...

    def digest(self, relative: str) -> str:
        """The SHA-256 of *relative*'s bytes, hex.

        Raises:
            FileNotFoundError: There is no such file.
        """
        ...

    def list_files(self, relative_dir: str) -> list[str]:
        """Every file under *relative_dir*, at any depth, as paths under the root."""
        ...

    def is_empty(self) -> bool:
        """Whether the root holds no file."""
        ...

    def staged_path(self, relative: str, staging_dir: Path) -> Path:
        """Where to write *relative* locally before :meth:`publish`."""
        ...

    def publish(self, local: Path, relative: str) -> None:
        """Make the finished file *local* the store's *relative*, whole."""
        ...

    def configure(self, con: Any) -> None:
        """Let DuckDB connection *con* read the store's files."""
        ...


class LocalFiles:
    """A store in a local directory. Files are written in place."""

    def __init__(self, root: Path) -> None:
        self.directory = root
        self.root = str(root)

    def _path(self, relative: str) -> Path:
        return self.directory / relative

    def url(self, relative: str) -> str:
        return str(self._path(relative))

    def read_text(self, relative: str) -> str | None:
        path = self._path(relative)
        return path.read_text() if path.is_file() else None

    def write_text(self, relative: str, text: str) -> None:
        path = self._path(relative)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.{uuid4().hex}.tmp")
        with open(tmp, "w") as out:
            out.write(text)
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, path)

    def create_text(self, relative: str, text: str) -> bool:
        # Written aside, then linked into place: the link is exclusive and
        # atomic, so no reader sees a partly written file.
        path = self._path(relative)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.{uuid4().hex}.tmp")
        with open(tmp, "w") as out:
            out.write(text)
            out.flush()
            os.fsync(out.fileno())
        try:
            os.link(tmp, path)
        except FileExistsError:
            return False
        finally:
            tmp.unlink()
        return True

    def delete(self, relative: str) -> None:
        path = self._path(relative)
        path.unlink(missing_ok=True)
        # Directories left empty go too, up to the root.
        parent = path.parent
        while parent != self.directory and self.directory in parent.parents:
            try:
                parent.rmdir()
            except OSError:
                break
            parent = parent.parent

    def exists(self, relative: str) -> bool:
        return self._path(relative).is_file()

    def digest(self, relative: str) -> str:
        return file_digest(self._path(relative))

    def list_files(self, relative_dir: str) -> list[str]:
        base = self._path(relative_dir)
        if not base.is_dir():
            return []
        return sorted(
            p.relative_to(self.directory).as_posix()
            for p in base.rglob("*")
            if p.is_file()
        )

    def is_empty(self) -> bool:
        return not self.directory.exists() or not any(self.directory.iterdir())

    def staged_path(self, relative: str, staging_dir: Path) -> Path:
        return self._path(relative)

    def publish(self, local: Path, relative: str) -> None:
        target = self._path(relative)
        if local != target:
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(local, target)

    def configure(self, con: Any) -> None:
        return None


class S3Files:
    """A store under an ``s3://bucket/prefix`` root.

    A file is published by one upload, which S3 shows whole or not at all;
    Parquet parts are written in the staging directory first and kept there.
    """

    def __init__(self, conf: FilesConnConfig) -> None:
        from graflo.util.extras import require

        boto3 = require("boto3", "s3", feature="graph tables on object storage")
        assert conf.bucket is not None
        self.bucket = conf.bucket
        self.prefix = conf.prefix
        self.root = f"{S3_SCHEME}{self.bucket}" + (
            f"/{self.prefix}" if self.prefix else ""
        )
        self._session = boto3.session.Session(
            aws_access_key_id=conf.access_key_id,
            aws_secret_access_key=conf.secret_access_key,
            region_name=conf.region,
        )
        self._client = self._session.client("s3", endpoint_url=conf.endpoint_url)

    def _key(self, relative: str) -> str:
        return f"{self.prefix}/{relative}" if self.prefix else relative

    def _relative(self, key: str) -> str:
        return key[len(self.prefix) + 1 :] if self.prefix else key

    def url(self, relative: str) -> str:
        return f"{self.root}/{relative}"

    def read_text(self, relative: str) -> str | None:
        try:
            response = self._client.get_object(
                Bucket=self.bucket, Key=self._key(relative)
            )
        except self._client.exceptions.NoSuchKey:
            return None
        return response["Body"].read().decode()

    def write_text(self, relative: str, text: str) -> None:
        self._client.put_object(
            Bucket=self.bucket, Key=self._key(relative), Body=text.encode()
        )

    def create_text(self, relative: str, text: str) -> bool:
        # A conditional create: S3 refuses it when the key exists.
        try:
            self._client.put_object(
                Bucket=self.bucket,
                Key=self._key(relative),
                Body=text.encode(),
                IfNoneMatch="*",
            )
        except self._client.exceptions.ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code in ("PreconditionFailed", "ConditionalRequestConflict"):
                return False
            raise
        return True

    def delete(self, relative: str) -> None:
        self._client.delete_object(Bucket=self.bucket, Key=self._key(relative))

    def exists(self, relative: str) -> bool:
        try:
            self._client.head_object(Bucket=self.bucket, Key=self._key(relative))
        except self._client.exceptions.ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey"):
                return False
            raise
        return True

    def digest(self, relative: str) -> str:
        try:
            response = self._client.get_object(
                Bucket=self.bucket, Key=self._key(relative)
            )
        except self._client.exceptions.NoSuchKey:
            raise FileNotFoundError(f"{self.url(relative)} does not exist") from None
        digest = hashlib.sha256()
        for block in response["Body"].iter_chunks(1 << 20):
            digest.update(block)
        return digest.hexdigest()

    def _keys(self, prefix: str, *, limit: int | None = None) -> list[str]:
        paginator = self._client.get_paginator("list_objects_v2")
        options: dict[str, Any] = {"Bucket": self.bucket, "Prefix": prefix}
        if limit is not None:
            options["PaginationConfig"] = {"MaxItems": limit}
        return [
            item["Key"]
            for page in paginator.paginate(**options)
            for item in page.get("Contents", [])
        ]

    def list_files(self, relative_dir: str) -> list[str]:
        prefix = self._key(relative_dir.rstrip("/") + "/")
        return sorted(self._relative(k) for k in self._keys(prefix))

    def is_empty(self) -> bool:
        prefix = f"{self.prefix}/" if self.prefix else ""
        return not self._keys(prefix, limit=1)

    def staged_path(self, relative: str, staging_dir: Path) -> Path:
        return Path(staging_dir) / "store" / relative

    def publish(self, local: Path, relative: str) -> None:
        self._client.upload_file(str(local), self.bucket, self._key(relative))

    def configure(self, con: Any) -> None:
        try:
            con.execute("LOAD httpfs")
        except Exception:
            try:
                con.execute("INSTALL httpfs")
                con.execute("LOAD httpfs")
            except Exception as exc:
                raise RuntimeError(
                    "an s3:// graph-tables root needs DuckDB's httpfs extension; "
                    "install it where the network is reachable (INSTALL httpfs)"
                ) from exc
        try:
            con.execute(self._secret())
        except Exception:
            # The statement holds the credentials: keep it out of the traceback.
            raise RuntimeError(
                f"DuckDB refused the credentials of {self.root}"
            ) from None

    def _secret(self) -> str:
        """The ``CREATE SECRET`` statement for the root: endpoint, region, keys."""
        options = {
            "TYPE": "s3",
            "SCOPE": _literal(self.root),
            "REGION": _literal(self._client.meta.region_name or "us-east-1"),
        }
        endpoint = urlsplit(self._client.meta.endpoint_url)
        if not (endpoint.hostname or "").endswith("amazonaws.com"):
            options["ENDPOINT"] = _literal(endpoint.netloc)
            options["URL_STYLE"] = _literal("path")
            options["USE_SSL"] = "true" if endpoint.scheme == "https" else "false"
        credentials = self._session.get_credentials()
        if credentials is not None:
            frozen = credentials.get_frozen_credentials()
            options["KEY_ID"] = _literal(frozen.access_key)
            options["SECRET"] = _literal(frozen.secret_key)
            if frozen.token:
                options["SESSION_TOKEN"] = _literal(frozen.token)
        body = ", ".join(f"{k} {v}" for k, v in options.items())
        return f"CREATE OR REPLACE TEMPORARY SECRET graflo_tables ({body})"


def file_digest(path: Path) -> str:
    """The SHA-256 of the local file *path*'s bytes, hex."""
    digest = hashlib.sha256()
    with open(path, "rb") as source:
        while block := source.read(1 << 20):
            digest.update(block)
    return digest.hexdigest()


def store_files(root: str | Path | FilesConnConfig) -> StoreFiles:
    """The files of the store at *root*: a local directory, an ``s3://`` URL or a files connection.

    Raises:
        ValueError: *root* is a URL of another scheme.
    """
    if isinstance(root, FilesConnConfig):
        if root.is_s3:
            return S3Files(root)
        return LocalFiles(root.local_root.resolve())
    text = str(root)
    if text.startswith(S3_SCHEME):
        return S3Files(FilesConnConfig(root=text))
    if "://" in text:
        raise ValueError(
            f"graph-tables root {text!r}: give a local directory or an s3:// URL"
        )
    return LocalFiles(Path(text).expanduser().resolve())


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


__all__ = ["LocalFiles", "S3Files", "StoreFiles", "file_digest", "store_files"]
