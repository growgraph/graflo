"""The text a ``SourceRecord`` names in a lake, read back and checked.

A record holds where its text is and what it was: ``lake_key``, an address the
lake returned; ``lake_pointer``, an RFC 6901 pointer into the payload there; and
``content_hash``, :func:`text_hash` of the text. An empty pointer names the whole
payload, which is then the text itself as UTF-8; any other points into a payload
that is a JSON document.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from typing import Any, NamedTuple

from graflo.architecture.evolution.aspects.provenance.vocabulary import (
    CONTENT_HASH,
    LAKE_KEY,
    LAKE_POINTER,
)
from graflo.lake import Lake


class TextIntegrityError(RuntimeError):
    """The payload a reference names does not hold the text it was made for."""


class TextRef(NamedTuple):
    """Where a text is in a lake, and the hash it must have."""

    lake_key: str
    lake_pointer: str
    content_hash: str

    @classmethod
    def of(cls, record: Mapping[str, Any]) -> TextRef:
        """The reference a stored ``SourceRecord`` row holds; no pointer is an empty one.

        Raises:
            ValueError: The row has no ``lake_key`` or no ``content_hash``.
        """
        missing = [f for f in (LAKE_KEY, CONTENT_HASH) if not record.get(f)]
        if missing:
            raise ValueError(f"the record names no text in a lake: it has no {missing}")
        return cls(
            record[LAKE_KEY], record.get(LAKE_POINTER) or "", record[CONTENT_HASH]
        )


def text_hash(text: str) -> str:
    """``sha256:<hex>`` of *text* as UTF-8: a text's ``content_hash``."""
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


def read_text(lake: Lake, ref: TextRef) -> str:
    """The text *ref* names.

    Raises:
        KeyError: Nothing is stored at its address.
        TextIntegrityError: The payload holds no text there, or another one.
    """
    return _text(ref, lake.get(ref.lake_key))


def read_texts(lake: Lake, refs: Iterable[TextRef]) -> list[str]:
    """The text each of *refs* names, in order; each segment is read once.

    Raises:
        KeyError: Nothing is stored at one of the addresses.
        TextIntegrityError: As for :func:`read_text`, for any of them.
    """
    refs = list(refs)
    payloads = lake.get_many(ref.lake_key for ref in refs)
    return [_text(ref, data) for ref, data in zip(refs, payloads, strict=True)]


def _text(ref: TextRef, data: bytes) -> str:
    where = f"{ref.lake_key!r} at {ref.lake_pointer!r}"
    try:
        text = data.decode("utf-8")
        found = (
            _resolve(json.loads(text), ref.lake_pointer) if ref.lake_pointer else text
        )
    except (ValueError, LookupError) as exc:
        raise TextIntegrityError(f"no text in {where}: {exc}") from None
    if not isinstance(found, str):
        raise TextIntegrityError(
            f"no text in {where}: it holds a {type(found).__name__}"
        )
    if text_hash(found) != ref.content_hash:
        raise TextIntegrityError(
            f"the text in {where} does not match its content_hash {ref.content_hash}"
        )
    return found


def _resolve(document: Any, pointer: str) -> Any:
    """The value RFC 6901 *pointer* names in *document*.

    Raises:
        LookupError: It names none.
    """
    if not pointer.startswith("/"):
        raise LookupError("not a JSON pointer")
    for raw in pointer[1:].split("/"):
        token = raw.replace("~1", "/").replace("~0", "~")
        if isinstance(document, dict) and token in document:
            document = document[token]
        elif isinstance(document, list) and _is_index(token, len(document)):
            document = document[int(token)]
        else:
            raise LookupError(f"nothing at {token!r}")
    return document


def _is_index(token: str, length: int) -> bool:
    """Whether *token* is an RFC 6901 array index below *length*: digits, no leading zero."""
    return (
        token.isascii()
        and token.isdigit()
        and (token == "0" or token[0] != "0")
        and int(token) < length
    )


__all__ = ["TextIntegrityError", "TextRef", "read_text", "read_texts", "text_hash"]
