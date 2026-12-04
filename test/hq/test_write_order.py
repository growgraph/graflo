"""Batches cast concurrently still write in batch order, so a later row wins.

The contract input repeats ``p1`` across batches, and its later rows replace
fields; an upsert ingestion must leave what a serial one leaves, however the
casts and writes of overlapping batches finish.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any
from uuid import uuid4

import pytest

from graflo.connections.grafeo import GrafeoConfig
from graflo.db.grafeo.conn import GrafeoConnection
from graflo.hq import db_writer
from graflo.hq.caster import Caster
from graflo.hq.concurrency_gate import WriteTurns
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.onto import DBType
from test.bulk.contract import MANIFEST, export, ingest, without_union

CONFIG = without_union(MANIFEST)


def _upserted(params: IngestionParams) -> dict[str, list[str]]:
    conf = GrafeoConfig(database=f"gf_order_{uuid4().hex[:8]}")
    ingest(conf, params, config=CONFIG)
    return export(conf, CONFIG)


def _first_batch(docs: Any) -> bool:
    """Whether *docs* hold the first batch's ``p1`` row."""
    return any(isinstance(d, dict) and d.get("name") == "Ann" for d in docs)


@pytest.fixture(scope="module")
def serial() -> dict[str, list[str]]:
    return _upserted(IngestionParams(batch_size=2, max_in_flight_batches=1))


def test_turns_admit_batches_in_index_order_whatever_order_they_arrive() -> None:
    async def run() -> list[int]:
        turns, written = WriteTurns(), []

        async def write(index: int, delay: float) -> None:
            await asyncio.sleep(delay)
            async with turns.turn(index):
                written.append(index)

        await asyncio.gather(write(0, 0.05), write(1, 0.0), write(2, 0.02))
        return written

    assert asyncio.run(run()) == [0, 1, 2]


def test_a_slow_write_of_an_earlier_batch_is_not_overtaken_on_a_lock_free_backend(
    monkeypatch: pytest.MonkeyPatch, serial: dict[str, list[str]]
) -> None:
    monkeypatch.setattr(
        db_writer,
        "_CONCURRENT_UPSERT_SAFE_FLAVORS",
        db_writer._CONCURRENT_UPSERT_SAFE_FLAVORS | {DBType.GRAFEO},
    )
    upsert = GrafeoConnection.upsert_docs_batch

    def slow_first(self, docs, *args: Any, **kwargs: Any) -> Any:
        if _first_batch(docs):
            time.sleep(0.3)
        return upsert(self, docs, *args, **kwargs)

    monkeypatch.setattr(GrafeoConnection, "upsert_docs_batch", slow_first)

    assert _upserted(IngestionParams(batch_size=2)) == serial


def test_a_slow_cast_of_an_earlier_batch_does_not_let_a_later_one_write_first(
    monkeypatch: pytest.MonkeyPatch, serial: dict[str, list[str]]
) -> None:
    cast = Caster.cast_normal_resource

    async def slow_first(self, data, *args: Any, **kwargs: Any) -> Any:
        if _first_batch(data):
            await asyncio.sleep(0.3)
        return await cast(self, data, *args, **kwargs)

    monkeypatch.setattr(Caster, "cast_normal_resource", slow_first)

    assert _upserted(IngestionParams(batch_size=2)) == serial
