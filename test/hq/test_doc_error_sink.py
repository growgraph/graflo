"""The dead-letter sink appends whole gzip members and leaves a failed batch out."""

from __future__ import annotations

import asyncio
import gzip
import json
import os

import pytest

from graflo.hq.doc_error_sink import JsonlGzDocErrorSink
from graflo.hq.ingestion_parameters import DocCastFailure


def _failure(index: int) -> DocCastFailure:
    return DocCastFailure(
        resource_name="people",
        doc_index=index,
        exception_type="ValueError",
        message="bad é",
        doc_preview={"score": float("nan")},
    )


def _records(path) -> list[dict]:
    return [
        json.loads(line) for line in gzip.decompress(path.read_bytes()).splitlines()
    ]


def test_batches_append_as_gzip_whatever_the_suffix(tmp_path) -> None:
    path = tmp_path / "sub" / "errors.log"
    sink = JsonlGzDocErrorSink(path)
    asyncio.run(sink.write_failures([_failure(0), _failure(1)]))
    asyncio.run(sink.write_failures([_failure(2)]))
    assert [r["doc_index"] for r in _records(path)] == [0, 1, 2]
    assert _records(path)[0]["message"] == "bad é"


def test_a_failed_write_leaves_the_file_as_it_was(tmp_path, monkeypatch) -> None:
    path = tmp_path / "errors.jsonl.gz"
    sink = JsonlGzDocErrorSink(path)
    asyncio.run(sink.write_failures([_failure(0)]))
    before = path.read_bytes()

    real_write = os.write

    def short_then_fail(fd: int, data: bytes) -> int:
        monkeypatch.setattr(os, "write", _fail)
        return real_write(fd, bytes(data)[:7])

    def _fail(fd: int, data: bytes) -> int:
        raise OSError("disk full")

    monkeypatch.setattr(os, "write", short_then_fail)
    with pytest.raises(OSError, match="disk full"):
        asyncio.run(sink.write_failures([_failure(1), _failure(2)]))
    monkeypatch.undo()

    assert path.read_bytes() == before
    assert [r["doc_index"] for r in _records(path)] == [0]
