"""The run ledger survives a line torn by a crash."""

from __future__ import annotations

import logging

from graflo.hq.bulk.ledger import LEDGER, ChunkState, Phase, RunLedger


def _ledger_with_events(root):
    ledger = RunLedger(root)
    ledger.set_mode("bulk")
    ledger.mark(Phase.STAGED)
    ledger.started("c1")
    ledger.committed("c1")
    return ledger


def test_events_read_back_on_open(tmp_path) -> None:
    _ledger_with_events(tmp_path)
    reopened = RunLedger(tmp_path)
    assert reopened.mode == "bulk"
    assert reopened.has(Phase.STAGED)
    assert reopened.chunk("c1") is ChunkState.COMMITTED


def test_a_torn_last_line_is_an_event_that_never_happened(tmp_path, caplog) -> None:
    _ledger_with_events(tmp_path)
    with (tmp_path / LEDGER).open("a") as out:
        out.write('{"chunk":"c2","sta')  # a crash during the write of `started`
    with caplog.at_level(logging.WARNING):
        reopened = RunLedger(tmp_path)
    assert reopened.chunk("c1") is ChunkState.COMMITTED
    assert reopened.chunk("c2") is ChunkState.NEW
    assert caplog.records


def test_events_appended_after_a_torn_line_are_read(tmp_path) -> None:
    _ledger_with_events(tmp_path)
    with (tmp_path / LEDGER).open("a") as out:
        out.write('{"chunk":"c2","sta')
    resumed = RunLedger(tmp_path)
    resumed.started("c2")
    resumed.committed("c2")
    reopened = RunLedger(tmp_path)
    assert reopened.chunk("c1") is ChunkState.COMMITTED
    assert reopened.chunk("c2") is ChunkState.COMMITTED
