"""Pluggable sinks for persisting per-document cast failures."""

from __future__ import annotations

import asyncio
import gzip
from pathlib import Path
from typing import Protocol, runtime_checkable

from suthing import append_open

from graflo.hq.ingestion_parameters import DocCastFailure, IngestionParams


@runtime_checkable
class DocErrorSink(Protocol):
    """Append structured cast failures (e.g. JSONL or compressed JSONL)."""

    async def write_failures(self, failures: list[DocCastFailure]) -> None:
        """Persist *failures*; must be safe to call under a single async lock."""


class JsonlGzDocErrorSink:
    """Append gzip-compressed JSON lines, one complete member per write batch.

    The file is gzip whatever its suffix. A batch is compressed whole and
    appended in one write that is undone if it raises, so a failed batch leaves
    no torn member behind it.
    """

    def __init__(self, path: Path) -> None:
        self._path = path

    async def write_failures(self, failures: list[DocCastFailure]) -> None:
        if not failures:
            return

        lines = "".join(fail.model_dump_json() + "\n" for fail in failures)
        member = gzip.compress(lines.encode("utf-8"))

        def _write_sync() -> None:
            with append_open(self._path, mkdir=True) as out:
                out.write(member)

        await asyncio.to_thread(_write_sync)


def failure_sinks_from_ingestion_params(params: IngestionParams) -> list[DocErrorSink]:
    """Build file sinks from :class:`~graflo.hq.ingestion_parameters.IngestionParams`."""

    sinks: list[DocErrorSink] = []
    if params.doc_error_sink_path is not None:
        sinks.append(JsonlGzDocErrorSink(params.doc_error_sink_path))
    return sinks
