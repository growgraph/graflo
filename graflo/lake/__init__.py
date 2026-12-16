"""The lake: write-once storage of payloads in segments, read by opaque address.

A writer hands the lake a batch of payloads under a key prefix
(:meth:`Lake.put_batch`); the lake stores them in segments, one object per
segment, and returns one address per payload. A consumer keeps the address
and reads the payload back with :meth:`Lake.get` or :meth:`Lake.get_many`; it
never builds or parses one. The prefix is the writer's layout; the lake gives
it no meaning.

A segment is the payloads compressed one zstd frame each, concatenated, at
``<prefix>/<sha256 of the segment>.zst``. Its key names its bytes, so a
segment is written once: writing it again is a no-op, and a key holding other
bytes is refused. An address names the segment and the frame's byte range, so
one payload is read with one ranged read and a whole segment as one stream.

Payloads are removed only by :meth:`Lake.rewrite`, which writes each affected
segment again without them and returns the new address of every payload that
moved; whoever holds addresses remaps them. Beside the segments, a lake hosts
graph-tables stores (:meth:`Lake.tables_root`), such as an index of what it
holds (:mod:`graflo.lake.index`).

Needs the ``bulk`` extra (zstandard); :class:`S3Lake` also the ``s3`` extra.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
import weakref
from collections.abc import Iterable, Sequence
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from graflo.util.extras import lazy_module

if TYPE_CHECKING:
    import zstandard

    from graflo.connections.sources import FilesConnConfig, S3ConnConfig
else:
    zstandard = lazy_module("zstandard", "bulk")

#: The most payloads, and raw bytes, one segment holds.
SEGMENT_RECORDS = 1000
SEGMENT_BYTES = 8 * 1024 * 1024
SEGMENT_SUFFIX = ".zst"
#: Hex digits of the segment hash in its key.
SEGMENT_HASH_CHARS = 32
ZSTD_LEVEL = 3


class LakeConflictError(RuntimeError):
    """A key already holds a different payload."""


class LakeAccessError(RuntimeError):
    """The lake refused a read or write, so write-once cannot be decided."""


class LakeCorruptionError(RuntimeError):
    """The bytes at an address are not the payload written there."""


@runtime_checkable
class Lake(Protocol):
    """Write-once storage of payloads in segments, read by opaque address."""

    def put_batch(self, prefix: str, payloads: Sequence[bytes]) -> list[str]:
        """Store *payloads* in segments under *prefix*; one address per payload.

        Raises:
            ValueError: *prefix* is not a relative key of plain segments.
            LakeConflictError: A segment's key holds other bytes.
        """
        ...

    def get(self, address: str) -> bytes:
        """The payload at *address*.

        Raises:
            KeyError: Nothing is stored there.
            LakeCorruptionError: The stored bytes do not decode.
        """
        ...

    def get_many(self, addresses: Iterable[str]) -> list[bytes]:
        """The payloads at *addresses*, in order; each segment is read once.

        Raises:
            KeyError: Nothing is stored at one of them.
            LakeCorruptionError: The stored bytes do not decode.
        """
        ...

    def rewrite(self, drop: Iterable[str]) -> dict[str, str]:
        """Remove the payloads at *drop*; ``{old address: new address}`` of those moved.

        Each segment holding one of them is written again without it, and the
        old segment is deleted; a segment left empty is only deleted. Every
        other payload of those segments moves, and only those appear in the
        result. Run it with no other writer on the same prefixes.

        Raises:
            KeyError: Nothing is stored at one of *drop*.
            LakeCorruptionError: A segment does not decode.
        """
        ...

    def tables_root(self, path: str) -> str | Path | FilesConnConfig:
        """Where the graph-tables store at *path* in this lake lives.

        *path* is a key prefix the lake's segments do not use.
        """
        ...


def _check_key(key: str) -> PurePosixPath:
    """A relative key of non-empty segments, none ``.`` or ``..``, without ``#``."""
    if not key or "#" in key or any(s in {"", ".", ".."} for s in key.split("/")):
        raise ValueError(f"invalid lake key: {key!r}")
    return PurePosixPath(key)


def _segments(payloads: Sequence[bytes]) -> list[list[bytes]]:
    """*payloads* cut into runs within the segment limits, in order."""
    found: list[list[bytes]] = []
    size = 0
    for payload in payloads:
        if (
            not found
            or len(found[-1]) >= SEGMENT_RECORDS
            or (found[-1] and size + len(payload) > SEGMENT_BYTES)
        ):
            found.append([])
            size = 0
        found[-1].append(payload)
        size += len(payload)
    return found


def _encode(prefix: str, payloads: list[bytes]) -> tuple[str, bytes, list[str]]:
    """``(key, bytes, addresses)`` of one segment of *payloads* under *prefix*."""
    compressor = zstandard.ZstdCompressor(level=ZSTD_LEVEL, write_checksum=True)
    return _assemble(prefix, [compressor.compress(payload) for payload in payloads])


def _assemble(prefix: str, frames: list[bytes]) -> tuple[str, bytes, list[str]]:
    """``(key, bytes, addresses)`` of one segment of compressed *frames*."""
    data = b"".join(frames)
    digest = hashlib.sha256(data).hexdigest()[:SEGMENT_HASH_CHARS]
    key = f"{prefix}/{digest}{SEGMENT_SUFFIX}"
    _check_key(key)
    addresses: list[str] = []
    offset = 0
    for frame in frames:
        addresses.append(f"{key}#{offset}+{len(frame)}")
        offset += len(frame)
    return key, data, addresses


def _parse(address: str) -> tuple[str, int, int]:
    """``(segment key, offset, length)`` of *address*.

    Raises:
        KeyError: *address* names no payload.
    """
    key, _, span = address.rpartition("#")
    start, _, size = span.partition("+")
    if not key or not start.isdigit() or not size.isdigit() or int(size) == 0:
        raise KeyError(address)
    try:
        _check_key(key)
    except ValueError:
        raise KeyError(address) from None
    return key, int(start), int(size)


def _decode(address: str, frame: bytes) -> bytes:
    try:
        return zstandard.ZstdDecompressor().decompress(frame)
    except zstandard.ZstdError as exc:
        raise LakeCorruptionError(f"lake address {address!r}: {exc}") from None


def _frames(key: str, data: bytes) -> list[tuple[int, int]]:
    """``(offset, length)`` of each frame of segment *key*, checked as it is read."""
    found: list[tuple[int, int]] = []
    offset = 0
    while offset < len(data):
        reader = zstandard.ZstdDecompressor().decompressobj()
        try:
            reader.decompress(data[offset:])
        except zstandard.ZstdError as exc:
            raise LakeCorruptionError(f"lake segment {key!r}: {exc}") from None
        length = len(data) - offset - len(reader.unused_data)
        if length <= 0:
            raise LakeCorruptionError(f"lake segment {key!r}: truncated frame")
        found.append((offset, length))
        offset += length
    return found


class _SegmentLake:
    """Segments over write-once objects; a subclass stores and reads objects."""

    def _write(self, key: str, data: bytes) -> None:
        """Store *data* at *key* once; the same bytes again are a no-op.

        Raises:
            LakeConflictError: *key* holds other bytes.
        """
        raise NotImplementedError

    def _read(self, key: str) -> bytes:
        """The object at *key*.

        Raises:
            KeyError: No object is there.
        """
        raise NotImplementedError

    def _read_range(self, key: str, offset: int, length: int) -> bytes:
        """*length* bytes of the object at *key* from *offset*."""
        return self._read(key)[offset : offset + length]

    def _delete(self, key: str) -> None:
        """Remove the object at *key*; nothing there is a no-op."""
        raise NotImplementedError

    def put_batch(self, prefix: str, payloads: Sequence[bytes]) -> list[str]:
        """Store *payloads* in segments under *prefix*; see :class:`Lake`."""
        _check_key(prefix)
        addresses: list[str] = []
        for run in _segments(payloads):
            key, data, found = _encode(prefix, run)
            self._write(key, data)
            addresses.extend(found)
        return addresses

    def get(self, address: str) -> bytes:
        """The payload at *address*; see :class:`Lake`."""
        key, offset, length = _parse(address)
        frame = self._read_range(key, offset, length)
        if len(frame) != length:
            raise LakeCorruptionError(f"lake address {address!r}: short segment")
        return _decode(address, frame)

    def get_many(self, addresses: Iterable[str]) -> list[bytes]:
        """The payloads at *addresses*, in order; see :class:`Lake`.

        A segment more than one of them falls in is read whole, once.
        """
        wanted = list(addresses)
        parsed = [_parse(address) for address in wanted]
        counts: dict[str, int] = {}
        for key, _, _ in parsed:
            counts[key] = counts.get(key, 0) + 1
        whole: dict[str, bytes] = {}
        found: list[bytes] = []
        for address, (key, offset, length) in zip(wanted, parsed, strict=True):
            if counts[key] == 1:
                found.append(self.get(address))
                continue
            if key not in whole:
                whole[key] = self._read(key)
            frame = whole[key][offset : offset + length]
            if len(frame) != length:
                raise LakeCorruptionError(f"lake address {address!r}: short segment")
            found.append(_decode(address, frame))
        return found

    def rewrite(self, drop: Iterable[str]) -> dict[str, str]:
        """Remove the payloads at *drop*; see :class:`Lake`.

        The kept frames are copied as they are, never compressed again.
        """
        dropped: dict[str, set[tuple[int, int]]] = {}
        for address in drop:
            key, offset, length = _parse(address)
            dropped.setdefault(key, set()).add((offset, length))
        moved: dict[str, str] = {}
        for key, spans in dropped.items():
            data = self._read(key)
            frames = _frames(key, data)
            missing = spans - set(frames)
            if missing:
                offset, length = min(missing)
                raise KeyError(f"{key}#{offset}+{length}")
            kept = [span for span in frames if span not in spans]
            if kept:
                prefix = key.rpartition("/")[0]
                new_key, new_data, addresses = _assemble(
                    prefix, [data[o : o + n] for o, n in kept]
                )
                self._write(new_key, new_data)
                for (offset, length), address in zip(kept, addresses, strict=True):
                    moved[f"{key}#{offset}+{length}"] = address
            self._delete(key)
        return moved


class FileLake(_SegmentLake):
    """A lake in a local directory."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def _path(self, key: str) -> Path:
        return self.root.joinpath(*_check_key(key).parts)

    def _write(self, key: str, data: bytes) -> None:
        target = self._path(key)
        if target.exists():
            if target.read_bytes() != data:
                raise LakeConflictError(f"lake key {key!r} holds a different payload")
            return
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=".put-")
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
            try:
                # A hard link fails if the key appeared meanwhile: never overwrite.
                os.link(tmp, target)
            except FileExistsError:
                if target.read_bytes() != data:
                    raise LakeConflictError(
                        f"lake key {key!r} holds a different payload"
                    ) from None
        finally:
            os.unlink(tmp)

    def _read(self, key: str) -> bytes:
        target = self._path(key)
        if not target.is_file():
            raise KeyError(key)
        return target.read_bytes()

    def _read_range(self, key: str, offset: int, length: int) -> bytes:
        target = self._path(key)
        if not target.is_file():
            raise KeyError(key)
        with target.open("rb") as handle:
            handle.seek(offset)
            return handle.read(length)

    def _delete(self, key: str) -> None:
        self._path(key).unlink(missing_ok=True)

    def tables_root(self, path: str) -> Path:
        """The directory under the lake's root; see :class:`Lake`."""
        return self._path(path).absolute()


class MemoryLake(_SegmentLake):
    """A lake in a dict of segments, for tests and dry runs.

    Its graph-tables stores live in a temporary directory of its own, removed
    with the lake.
    """

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self._tables: Path | None = None

    def _write(self, key: str, data: bytes) -> None:
        held = self.objects.get(key)
        if held is not None and held != data:
            raise LakeConflictError(f"lake key {key!r} holds a different payload")
        self.objects[key] = data

    def _read(self, key: str) -> bytes:
        return self.objects[key]

    def _delete(self, key: str) -> None:
        self.objects.pop(key, None)

    def tables_root(self, path: str) -> Path:
        """A directory of the lake's own; see :class:`Lake`."""
        if self._tables is None:
            self._tables = Path(tempfile.mkdtemp(prefix="memory-lake-"))
            weakref.finalize(self, shutil.rmtree, self._tables, True)
        return self._tables.joinpath(*_check_key(path).parts)


class S3Lake(_SegmentLake):
    """A lake in an S3 bucket, under an optional key prefix.

    A segment is written with ``If-None-Match: *``: a ``412`` means the key is
    there, and its bytes are compared; a ``409 ConditionalRequestConflict`` (a
    concurrent conditional write) is tried once more. A server that answers
    the condition with ``501 Not Implemented`` is written to without it: a
    segment's key names its bytes, so writing it again stores the same bytes.
    A refused read or write raises :class:`LakeAccessError`. One payload is
    read with a ranged ``GET``.

    :meth:`from_config` needs boto3: install ``graflo[s3]``.

    Args:
        client: A boto3 S3 client (or one with its ``put_object``,
            ``get_object`` and ``delete_object``).
        bucket: The bucket.
        prefix: Prepended to every key, as a folder: ``lakes/acme`` holds key
            ``lake/x`` at ``lakes/acme/lake/x``.
    """

    def __init__(
        self,
        client: Any,
        bucket: str,
        prefix: str = "",
        *,
        config: S3ConnConfig | None = None,
    ) -> None:
        if not bucket:
            raise ValueError("an S3 lake needs a bucket")
        self.client = client
        self.bucket = bucket
        self.prefix = prefix.strip("/") + "/" if prefix.strip("/") else ""
        self.conditional = True
        self.config = config

    @classmethod
    def from_config(
        cls,
        config: S3ConnConfig,
        *,
        bucket: str | None = None,
        prefix: str = "",
    ) -> S3Lake:
        """An S3 lake over GraFlo's S3 connection config; *bucket* overrides its default.

        Raises:
            ValueError: No bucket is given or configured.
        """
        from graflo.object_storage.s3_client import boto3_s3_client

        return cls(
            boto3_s3_client(config),
            bucket or config.bucket or "",
            prefix,
            config=config,
        )

    def tables_root(self, path: str) -> FilesConnConfig:
        """The ``s3://`` root under the lake's prefix, with its endpoint and keys.

        A lake built on a bare client gives no endpoint or keys: the store
        then reads boto3's own.
        """
        from graflo.connections.sources import FilesConnConfig

        root = f"s3://{self.bucket}/{self._object(path)}"
        config = self.config
        if config is None:
            return FilesConnConfig(root=root)
        return FilesConnConfig(
            root=root,
            endpoint_url=config.endpoint_url,
            region=config.region,
            access_key_id=config.aws_access_key_id,
            secret_access_key=config.aws_secret_access_key,
        )

    def _object(self, key: str) -> str:
        return self.prefix + str(_check_key(key))

    def _get(self, key: str, **extra: str) -> bytes:
        try:
            response = self.client.get_object(
                Bucket=self.bucket, Key=self._object(key), **extra
            )
        except Exception as exc:
            if _missing(exc):
                raise KeyError(key) from None
            if _s3_status(exc) == 403:
                raise LakeAccessError(
                    f"lake key {key!r}: the read was refused"
                ) from None
            raise
        return response["Body"].read()

    def _read(self, key: str) -> bytes:
        return self._get(key)

    def _read_range(self, key: str, offset: int, length: int) -> bytes:
        return self._get(key, Range=f"bytes={offset}-{offset + length - 1}")

    def _delete(self, key: str) -> None:
        try:
            self.client.delete_object(Bucket=self.bucket, Key=self._object(key))
        except Exception as exc:
            if _missing(exc):
                return
            if _s3_status(exc) == 403:
                raise LakeAccessError(
                    f"lake key {key!r}: the delete was refused (access denied)"
                ) from None
            raise

    def _compare(self, key: str, data: bytes) -> None:
        try:
            held = self._get(key)
        except KeyError:
            raise LakeAccessError(
                f"lake key {key!r}: the server refused the write but holds nothing"
            ) from None
        except LakeAccessError:
            raise LakeAccessError(
                f"lake key {key!r} exists and cannot be read to compare (access denied)"
            ) from None
        if held != data:
            raise LakeConflictError(f"lake key {key!r} holds a different payload")

    def _write(self, key: str, data: bytes, *, retried: bool = False) -> None:
        extra: dict[str, str] = {"IfNoneMatch": "*"} if self.conditional else {}
        try:
            self.client.put_object(
                Bucket=self.bucket, Key=self._object(key), Body=data, **extra
            )
        except Exception as exc:
            status, code = _s3_status(exc), _s3_code(exc)
            if status == 412 or code == "PreconditionFailed":
                self._compare(key, data)
                return
            if status == 409 or code == "ConditionalRequestConflict":
                if not retried:
                    self._write(key, data, retried=True)
                    return
                try:
                    held = self._get(key)
                except KeyError:
                    raise LakeAccessError(
                        f"lake key {key!r}: concurrent writes kept conflicting"
                    ) from None
                if held != data:
                    raise LakeConflictError(
                        f"lake key {key!r} holds a different payload"
                    ) from None
                return
            if self.conditional and (status == 501 or code == "NotImplemented"):
                self.conditional = False
                self._write(key, data, retried=retried)
                return
            if status == 403:
                raise LakeAccessError(
                    f"lake key {key!r}: the write was refused (access denied)"
                ) from None
            raise


def _missing(exc: BaseException) -> bool:
    return _s3_status(exc) == 404 or _s3_code(exc) in ("NoSuchKey", "NotFound", "404")


def _s3_error(exc: BaseException) -> dict[str, Any]:
    response = getattr(exc, "response", None)
    return response if isinstance(response, dict) else {}


def _s3_status(exc: BaseException) -> int | None:
    status = _s3_error(exc).get("ResponseMetadata", {}).get("HTTPStatusCode")
    return status if isinstance(status, int) else None


def _s3_code(exc: BaseException) -> str | None:
    code = _s3_error(exc).get("Error", {}).get("Code")
    return str(code) if code is not None else None


class SegmentWriter:
    """Payloads buffered and written to the lake in segments under one prefix.

    :meth:`add` returns a slot; once :meth:`flush` has run, :meth:`address`
    gives the slot's address.
    """

    def __init__(self, lake: Lake, prefix: str) -> None:
        self.lake = lake
        self.prefix = prefix
        self._pending: list[bytes] = []
        self._size = 0
        self._addresses: list[str] = []

    def add(self, data: bytes) -> int:
        """Buffer *data*; a full buffer is written as a segment."""
        slot = len(self._addresses) + len(self._pending)
        self._pending.append(data)
        self._size += len(data)
        if len(self._pending) >= SEGMENT_RECORDS or self._size >= SEGMENT_BYTES:
            self.flush()
        return slot

    def flush(self) -> None:
        """Write what is buffered."""
        if self._pending:
            self._addresses.extend(self.lake.put_batch(self.prefix, self._pending))
            self._pending, self._size = [], 0

    def address(self, slot: int) -> str:
        """The address of a written slot.

        Raises:
            IndexError: The slot is not written yet.
        """
        return self._addresses[slot]
