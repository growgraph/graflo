"""The lake: segments, opaque addresses, write-once objects and rewrite."""

from __future__ import annotations

import io
import re
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("zstandard")
botocore = pytest.importorskip("botocore.exceptions")
ClientError = botocore.ClientError

from graflo import lake as lake_module
from graflo.connections.sources import S3ConnConfig
from graflo.lake import (
    FileLake,
    Lake,
    LakeAccessError,
    LakeConflictError,
    LakeCorruptionError,
    MemoryLake,
    S3Lake,
)


def _error(status: int, code: str) -> ClientError:
    return ClientError(
        {
            "Error": {"Code": code, "Message": code},
            "ResponseMetadata": {"HTTPStatusCode": status},
        },
        "S3",
    )


class FakeS3:
    """The S3 calls a lake makes, over a dict; ``conditional`` mimics a server
    that honours ``If-None-Match``."""

    def __init__(self, *, conditional: bool = True) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.conditional = conditional
        self.puts: list[dict[str, Any]] = []
        self.gets: list[dict[str, Any]] = []
        self.race: bytes | None = None
        self.deny_read = False
        self.deny_write = False
        self.conflicts = 0  # 409s to answer before writing

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, **extra: Any) -> dict:
        self.puts.append({"Key": Key, **extra})
        if self.deny_write:
            raise _error(403, "AccessDenied")
        if "IfNoneMatch" in extra and not self.conditional:
            raise _error(501, "NotImplemented")
        if self.conflicts:
            self.conflicts -= 1
            raise _error(409, "ConditionalRequestConflict")
        if self.race is not None:  # another writer got there first
            self.objects[(Bucket, Key)], self.race = self.race, None
        if extra.get("IfNoneMatch") == "*" and (Bucket, Key) in self.objects:
            raise _error(412, "PreconditionFailed")
        self.objects[(Bucket, Key)] = Body
        return {}

    def get_object(self, *, Bucket: str, Key: str, **extra: Any) -> dict:
        self.gets.append({"Key": Key, **extra})
        if self.deny_read:
            raise _error(403, "AccessDenied")
        if (Bucket, Key) not in self.objects:
            raise _error(404, "NoSuchKey")
        data = self.objects[(Bucket, Key)]
        if "Range" in extra:
            first, _, last = extra["Range"].removeprefix("bytes=").partition("-")
            data = data[int(first) : int(last) + 1]
        return {"Body": io.BytesIO(data)}

    def delete_object(self, *, Bucket: str, Key: str) -> dict:
        if self.deny_write:
            raise _error(403, "AccessDenied")
        self.objects.pop((Bucket, Key), None)
        return {}


@pytest.fixture(params=["file", "memory", "s3"])
def lake(request: pytest.FixtureRequest, tmp_path: Path) -> Lake:
    if request.param == "s3":
        return S3Lake(FakeS3(), "lakes", prefix="acme")
    return FileLake(tmp_path) if request.param == "file" else MemoryLake()


PAYLOADS = [b'{"id":1}', b'{"id":2,"text":"two"}', b"three"]


def test_a_batch_reads_back_from_its_addresses(lake: Lake) -> None:
    addresses = lake.put_batch("lake/a/run-1", PAYLOADS)
    assert len(addresses) == len(set(addresses)) == 3
    assert [lake.get(address) for address in addresses] == PAYLOADS
    assert lake.get_many(reversed(addresses)) == PAYLOADS[::-1]
    assert lake.put_batch("lake/a/run-1", []) == []


def test_the_same_batch_twice_lands_on_the_same_addresses(lake: Lake) -> None:
    first = lake.put_batch("lake/a/run-1", PAYLOADS)
    assert lake.put_batch("lake/a/run-1", PAYLOADS) == first


def test_a_batch_past_the_limits_is_cut_into_segments(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lake_module, "SEGMENT_RECORDS", 2)
    lake = MemoryLake()
    addresses = lake.put_batch("lake/a/run-1", PAYLOADS)
    assert len(lake.objects) == 2
    assert lake.get_many(addresses) == PAYLOADS
    monkeypatch.setattr(lake_module, "SEGMENT_BYTES", 1)
    lake = MemoryLake()
    lake.put_batch("lake/a/run-1", PAYLOADS)
    assert len(lake.objects) == 3


@pytest.mark.parametrize(
    "prefix", ["", "/abs", "lake/../x", "lake//x", "lake/x/", "a#b"]
)
def test_prefixes_that_escape_or_are_empty_are_refused(lake: Lake, prefix: str) -> None:
    with pytest.raises(ValueError):
        lake.put_batch(prefix, [b"x"])


@pytest.mark.parametrize(
    "address", ["lake/none.zst#0+4", "lake/none.zst", "lake/none.zst#x+1", "#0+1"]
)
def test_an_absent_or_malformed_address_raises_key_error(
    lake: Lake, address: str
) -> None:
    with pytest.raises(KeyError):
        lake.get(address)


def test_a_segment_whose_bytes_changed_is_reported_corrupt() -> None:
    lake = MemoryLake()
    (address,) = lake.put_batch("lake/a", [b"payload"])
    (key,) = lake.objects
    lake.objects[key] = b"\x00" * len(lake.objects[key])
    with pytest.raises(LakeCorruptionError):
        lake.get(address)


def test_a_segment_key_holding_other_bytes_is_refused(tmp_path: Path) -> None:
    lake = FileLake(tmp_path)
    (address,) = lake.put_batch("lake/a", [b"payload"])
    (segment,) = (tmp_path / "lake" / "a").iterdir()
    segment.write_bytes(b"other")
    with pytest.raises(LakeConflictError):
        lake.put_batch("lake/a", [b"payload"])
    assert address.startswith("lake/a/")


def test_a_file_lake_leaves_no_temporary_files(tmp_path: Path) -> None:
    lake = FileLake(tmp_path)
    lake.put_batch("lake/a", [b"x"])
    lake.put_batch("lake/a", [b"x"])
    assert [p.suffix for p in (tmp_path / "lake" / "a").iterdir()] == [".zst"]


def test_an_s3_lake_keeps_keys_under_its_prefix_and_writes_conditionally() -> None:
    client = FakeS3()
    lake = S3Lake(client, "lakes", prefix="/acme/raw/")
    lake.put_batch("lake/a", PAYLOADS)
    ((bucket, key),) = client.objects
    assert bucket == "lakes" and key.startswith("acme/raw/lake/a/")
    assert client.puts == [{"Key": key, "IfNoneMatch": "*"}]
    lake.put_batch("lake/a", PAYLOADS)  # there already: 412, compared, kept
    assert len(client.objects) == 1


def test_an_s3_lake_reads_one_payload_by_range_and_a_segment_once() -> None:
    client = FakeS3()
    lake = S3Lake(client, "lakes")
    addresses = lake.put_batch("lake/a", PAYLOADS)
    assert lake.get(addresses[1]) == PAYLOADS[1]
    assert "Range" in client.gets[-1]
    client.gets.clear()
    assert lake.get_many(addresses) == PAYLOADS
    assert client.gets == [{"Key": client.gets[0]["Key"]}]


def test_an_s3_writer_that_loses_a_race_is_told_apart_by_its_bytes() -> None:
    client = FakeS3()
    lake = S3Lake(client, "lakes")
    client.race = b"theirs"
    with pytest.raises(LakeConflictError):
        lake.put_batch("lake/a", [b"mine"])


def test_a_server_without_conditional_writes_is_written_plainly() -> None:
    client = FakeS3(conditional=False)
    lake = S3Lake(client, "lakes")
    lake.put_batch("lake/a", [b"x"])
    (address,) = lake.put_batch("lake/b", [b"y"])
    assert lake.get(address) == b"y"
    assert [p.get("IfNoneMatch") for p in client.puts] == ["*", None, None]


def test_other_s3_errors_are_raised() -> None:
    class Broken(FakeS3):
        def put_object(self, **_: Any) -> dict:
            raise _error(400, "InvalidRequest")

    with pytest.raises(ClientError):
        S3Lake(Broken(), "lakes").put_batch("lake/a", [b"x"])
    with pytest.raises(ValueError):
        S3Lake(FakeS3(), "")


def test_a_refused_read_or_write_is_an_access_error() -> None:
    client = FakeS3()
    lake = S3Lake(client, "lakes")
    (address,) = lake.put_batch("lake/a", [b"x"])
    client.deny_read = True
    with pytest.raises(LakeAccessError, match="cannot be read to compare"):
        lake.put_batch("lake/a", [b"x"])  # present, but unreadable
    with pytest.raises(LakeAccessError, match="read was refused"):
        lake.get(address)
    client.deny_write = True
    with pytest.raises(LakeAccessError, match="write was refused"):
        lake.put_batch("lake/b", [b"y"])


def test_a_conditional_write_conflict_is_tried_once_more() -> None:
    client = FakeS3()
    lake = S3Lake(client, "lakes")
    client.conflicts = 1
    (address,) = lake.put_batch("lake/a", [b"x"])  # written on retry
    assert lake.get(address) == b"x"
    client.conflicts = 2
    with pytest.raises(LakeAccessError, match="kept conflicting"):
        lake.put_batch("lake/b", [b"y"])

    class Raced(FakeS3):
        def put_object(
            self, *, Bucket: str, Key: str, Body: bytes, **extra: Any
        ) -> dict:
            self.objects[(Bucket, Key)] = b"theirs"
            raise _error(409, "ConditionalRequestConflict")

    with pytest.raises(LakeConflictError):
        S3Lake(Raced(), "lakes").put_batch("lake/c", [b"mine"])


def test_tables_roots_live_beside_the_segments(tmp_path: Path) -> None:
    assert FileLake(tmp_path).tables_root("runs/x") == (tmp_path / "runs/x").absolute()
    assert MemoryLake().tables_root("runs/x").parts[-2:] == ("runs", "x")
    root = S3Lake(FakeS3(), "lakes", prefix="acme").tables_root("runs/x")
    assert root.root == "s3://lakes/acme/runs/x"
    with pytest.raises(ValueError):
        MemoryLake().tables_root("../escape")
    configured = S3Lake(
        FakeS3(),
        "lakes",
        config=S3ConnConfig(
            bucket="lakes",
            endpoint_url="http://127.0.0.1:8333",
            region="us-east-1",
            aws_access_key_id="fixture",
            aws_secret_access_key="fixture",
        ),
    )
    store = configured.tables_root("runs/x")
    assert (store.root, store.endpoint_url, store.access_key_id) == (
        "s3://lakes/runs/x",
        "http://127.0.0.1:8333",
        "fixture",
    )


def test_an_s3_lake_on_a_real_api_is_write_once_and_rewrites() -> None:
    """Against moto's in-process S3, which honours ``If-None-Match``."""
    moto = pytest.importorskip("moto")
    boto3 = pytest.importorskip("boto3")
    with moto.mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="lakes")
        lake = S3Lake(client, "lakes", prefix="acme")
        addresses = lake.put_batch("lake/a", PAYLOADS)
        assert lake.put_batch("lake/a", PAYLOADS) == addresses
        assert lake.get(addresses[1]) == PAYLOADS[1]
        assert lake.get_many(addresses) == PAYLOADS
        moved = lake.rewrite([addresses[0]])
        assert lake.get_many([moved[a] for a in addresses[1:]]) == PAYLOADS[1:]
        with pytest.raises(KeyError):
            lake.get(addresses[1])


# ── Rewrite ─────────────────────────────────────────────────────────────────


def test_a_rewrite_drops_payloads_and_moves_the_rest(lake: Lake) -> None:
    addresses = lake.put_batch("lake/a", PAYLOADS)
    other = lake.put_batch("lake/b", [b"untouched"])

    moved = lake.rewrite([addresses[1]])

    assert set(moved) == {addresses[0], addresses[2]}
    assert lake.get_many([moved[addresses[0]], moved[addresses[2]]]) == [
        PAYLOADS[0],
        PAYLOADS[2],
    ]
    for gone in addresses:
        with pytest.raises(KeyError):
            lake.get(gone)
    assert lake.get_many(other) == [b"untouched"]


def test_a_rewrite_of_every_payload_deletes_the_segment() -> None:
    lake = MemoryLake()
    addresses = lake.put_batch("lake/a", PAYLOADS)
    assert lake.rewrite(addresses) == {}
    assert lake.objects == {}
    assert lake.rewrite([]) == {}


def test_a_rewrite_spans_segments_and_keeps_frames_as_they_were(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lake_module, "SEGMENT_RECORDS", 2)
    lake = MemoryLake()
    addresses = lake.put_batch("lake/a", PAYLOADS)
    frames = {a: lake.objects[a.rpartition("#")[0]] for a in addresses}

    moved = lake.rewrite([addresses[0], addresses[2]])

    (kept,) = moved.values()
    assert lake.get(kept) == PAYLOADS[1]
    _, _, span = addresses[1].rpartition("#")
    start, _, size = span.partition("+")
    (segment,) = lake.objects.values()
    assert segment == frames[addresses[1]][int(start) : int(start) + int(size)]


def test_a_rewrite_of_an_unknown_payload_raises_and_changes_nothing() -> None:
    lake = MemoryLake()
    (address,) = lake.put_batch("lake/a", [b"one"])
    held = dict(lake.objects)
    key = address.rpartition("#")[0]
    with pytest.raises(KeyError):
        lake.rewrite([f"{key}#1+2"])
    with pytest.raises(KeyError):
        lake.rewrite(["lake/none.zst#0+4"])
    assert lake.objects == held


def test_a_refused_s3_delete_is_an_access_error() -> None:
    client = FakeS3()
    lake = S3Lake(client, "lakes")
    addresses = lake.put_batch("lake/a", PAYLOADS)
    client.deny_write = True
    with pytest.raises(LakeAccessError):
        lake.rewrite([addresses[0]])


#: String handling of a lake address: splitting, slicing or prefix tests.
_PARSED = re.compile(
    r"lake_key\)?\s*\.\s*(r?split|r?partition|startswith|endswith|removeprefix|removesuffix)"
    r"|lake_key\s*\["
)


def test_no_module_but_the_lake_parses_an_address() -> None:
    package = Path(lake_module.__file__).parents[1]
    parsing = [
        f"{path.relative_to(package)}:{number}"
        for path in sorted(package.rglob("*.py"))
        if "lake" not in path.relative_to(package).parts
        for number, line in enumerate(path.read_text().splitlines(), 1)
        if _PARSED.search(line)
    ]
    assert parsing == []
