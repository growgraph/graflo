"""Reading back the text a source record names in a lake."""

from __future__ import annotations

import json

import pytest

pytest.importorskip("zstandard")

from graflo.lake import MemoryLake
from graflo.lake.text import (
    TextIntegrityError,
    TextRef,
    read_text,
    read_texts,
    text_hash,
)

DOCUMENT = {"fields": {"a/b~c": "slash"}, "comments": [{"body": "Grüße"}, {"n": 1}]}


def _lake() -> tuple[MemoryLake, str, str]:
    """A lake holding one JSON record and one plain text; their addresses."""
    lake = MemoryLake()
    record, plain = lake.put_batch(
        "data/x", [json.dumps(DOCUMENT).encode(), "plain ü".encode()]
    )
    return lake, record, plain


def test_an_empty_pointer_names_the_payload_and_another_a_value_in_it() -> None:
    lake, record, plain = _lake()
    refs = [
        TextRef(record, "/comments/0/body", text_hash("Grüße")),
        TextRef(plain, "", text_hash("plain ü")),
        TextRef(record, "/fields/a~1b~0c", text_hash("slash")),
    ]
    assert read_texts(lake, refs) == ["Grüße", "plain ü", "slash"]
    assert [read_text(lake, ref) for ref in refs] == ["Grüße", "plain ü", "slash"]


def test_a_stored_record_gives_its_reference() -> None:
    _, _, plain = _lake()
    row = {"source_record_id": "r", "lake_key": plain, "content_hash": "sha256:0"}
    assert TextRef.of(row) == (plain, "", "sha256:0")
    assert TextRef.of({**row, "lake_pointer": None}).lake_pointer == ""
    with pytest.raises(ValueError, match="content_hash"):
        TextRef.of({"lake_key": plain})


@pytest.mark.parametrize(
    ("pointer", "message"),
    [
        ("/comments/0/body", "does not match"),
        ("/comments/1/n", "holds a int"),
        ("/comments/2/body", "nothing at '2'"),
        ("/comments/00/body", "nothing at '00'"),
        ("/comments/²/body", "nothing at"),
        ("comments", "not a JSON pointer"),
    ],
)
def test_a_payload_without_the_text_is_refused(pointer: str, message: str) -> None:
    lake, record, _ = _lake()
    with pytest.raises(TextIntegrityError, match=message):
        read_text(lake, TextRef(record, pointer, text_hash("other")))


def test_bytes_that_are_no_text_are_refused() -> None:
    lake = MemoryLake()
    (address,) = lake.put_batch("data/x", [b"\xff\xfe"])
    for pointer in ("", "/a"):
        with pytest.raises(TextIntegrityError, match="no text"):
            read_text(lake, TextRef(address, pointer, "sha256:0"))
