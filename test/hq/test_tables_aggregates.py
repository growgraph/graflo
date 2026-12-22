"""The aggregate tables of a graph-tables store, the store's format, and runs that stop.

A version keeps, per root type of a maintained manifest, one row per part
beside the graph; a run that stages by call keeps each call, or group of
calls, whole across a stop.
"""

from __future__ import annotations

import os
import socket
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml

from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.tables.aggregates import Part
from graflo.architecture.tables.layout import STORE_FILE
from graflo.hq.tables.diff import diff_versions
from graflo.hq.tables.lock import LOCK_FILE, StoreLock, StoreLockedError, acquire
from graflo.hq.tables.ops import collect_garbage, drop_versions, verify_store
from graflo.hq.tables.read import iter_version
from graflo.hq.tables.store import TablesStore
from graflo.hq.tables.writer import VersionWriter
from test.bulk.contract import manifest


def _store(tmp_path: Path) -> TablesStore:
    return TablesStore(tmp_path / "store").open(create=True)


def _writer(store: TablesStore, **kwargs) -> VersionWriter:
    kwargs.setdefault("rebuild", store.latest() is None)
    return VersionWriter(store, manifest().require_schema(), **kwargs)


def _part(key: str, writer: str = "works", digest: str = "h1", **kwargs) -> Part:
    return Part(key, writer, digest, **kwargs)


def _people(store: TablesStore, version: str) -> list[str]:
    return sorted(
        doc["name"]
        for gc in iter_version(store, version, 100)
        for doc in gc.vertices.get("Person", [])
    )


def _ann(writer: VersionWriter, name: str = "Ann") -> None:
    writer.stage(GraphContainer(vertices={"Person": [{"pid": 1, "name": name}]}))


# -- aggregate tables -----------------------------------------------------------


def test_parts_staged_in_a_run_are_read_back_by_the_next(tmp_path: Path) -> None:
    store = _store(tmp_path)
    with _writer(store) as first:
        _ann(first)
        first.stage_parts(
            "Person",
            [
                _part('[["n",1]]', members=[("City", "c1")], zones=["eu"]),
                _part('[["n",1]]', "metrics", "h2"),
                _part('[["n",2]]'),
            ],
        )
        v1 = first.commit()
    assert v1.aggregates["Person"].rows == 3
    assert v1.vertices.keys() == {"Person"}

    with _writer(store) as second:
        held = second.parts("Person", ['[["n",1]]'])
        assert held == {
            ('[["n",1]]', "works"): _part(
                '[["n",1]]', members=[("City", "c1")], zones=["eu"]
            ),
            ('[["n",1]]', "metrics"): _part('[["n",1]]', "metrics", "h2"),
        }
        second.stage_parts("Person", [_part('[["n",1]]', digest="h3")])
        second.delete_parts("Person", [('[["n",2]]', "works")])
        assert (
            second.parts("Person", ['[["n",1]]', '[["n",2]]'])[
                ('[["n",1]]', "works")
            ].hash
            == "h3"
        )
        assert ('[["n",2]]', "works") not in second.parts("Person", ['[["n",2]]'])
        v2 = second.commit()

    with _writer(store) as third:
        assert {
            a: p.hash
            for a, p in third.parts("Person", ['[["n",1]]', '[["n",2]]']).items()
        } == {
            ('[["n",1]]', "works"): "h3",
            ('[["n",1]]', "metrics"): "h2",
        }
        _ann(third, "Anne")
        v3 = third.commit()
    # A run that stages no part keeps its parent's table.
    assert v3.aggregates == v2.aggregates
    assert _people(store, v3.id) == ["Anne"]


def test_an_aggregate_table_is_outside_diff_and_kept_by_garbage_collection(
    tmp_path: Path,
) -> None:
    store = _store(tmp_path)
    with _writer(store) as first:
        _ann(first)
        first.stage_parts("Person", [_part('[["n",1]]')])
        v1 = first.commit()
    with _writer(store) as second:
        second.stage_parts("Person", [_part('[["n",1]]', digest="h2")])
        v2 = second.commit()

    assert diff_versions(store, v1.id, v2.id).changed == 0
    drop_versions(store, [v1.id])
    collect_garbage(store)
    assert verify_store(store, digests=True) == []
    with _writer(store) as reader:
        assert (
            reader.parts("Person", ['[["n",1]]'])[('[["n",1]]', "works")].hash == "h2"
        )


def test_verify_finds_an_aggregate_table_the_store_lost(tmp_path: Path) -> None:
    store = _store(tmp_path)
    with _writer(store) as writer:
        writer.stage_parts("Person", [_part('[["n",1]]')])
        version = writer.commit()
    (Path(store.root) / version.aggregates["Person"].files[0].path).unlink()

    findings = verify_store(store)
    assert [f.problem for f in findings] == ["missing"]


# -- format ----------------------------------------------------------------------


def test_a_format_1_store_is_read_and_marked_format_2_once_changed(
    tmp_path: Path,
) -> None:
    store = _store(tmp_path)
    with _writer(store) as writer:
        _ann(writer)
        writer.commit()
    path = Path(store.root) / STORE_FILE
    path.write_text("format: graflo-tables/1\n")

    reopened = TablesStore(store.root).open()
    assert yaml.safe_load(path.read_text())["format"] == "graflo-tables/1"
    with _writer(reopened) as writer:
        _ann(writer, "Anne")
        writer.commit()
    assert yaml.safe_load(path.read_text())["format"] == "graflo-tables/2"


# -- runs that stop ----------------------------------------------------------------


def test_a_group_that_raises_drops_what_it_staged(tmp_path: Path) -> None:
    store = _store(tmp_path)
    with _writer(store) as writer:
        _ann(writer)
        with pytest.raises(RuntimeError, match="midway"), writer.group():
            _ann(writer, "Bob")
            writer.stage_parts("Person", [_part('[["n",1]]')])
            raise RuntimeError("midway")
        assert writer.parts("Person", ['[["n",1]]']) == {}
        version = writer.commit()
    assert _people(store, version.id) == ["Ann"]
    assert version.aggregates == {}


def test_a_stop_inside_a_group_drops_the_group_when_the_run_resumes(
    tmp_path: Path,
) -> None:
    store = _store(tmp_path)
    staging = tmp_path / "staging"
    first = _writer(store, staging_dir=staging, resumable=True)
    with first.group():
        _ann(first)
        first.stage_parts("Person", [_part('[["n",1]]')])
    group = first.group()
    group.__enter__()
    _ann(first, "Bob")
    first.stage_parts("Person", [_part('[["n",1]]', digest="cut")])
    # The process stops here: no exit, no rollback; its lease is cleared by hand.
    first.lease.release()
    first.database.close()

    again = _writer(store, staging_dir=staging, resumable=True)
    assert again.resumed
    assert again.parts("Person", ['[["n",1]]'])[('[["n",1]]', "works")].hash == "h1"
    _ann(again, "Cy")
    version = again.commit()
    assert version.id == first.id
    assert _people(store, version.id) == ["Cy"]
    assert version.aggregates["Person"].rows == 1


def test_a_resumed_run_waits_for_its_own_lease_held_by_another_process(
    tmp_path: Path,
) -> None:
    store = _store(tmp_path)
    now = datetime.now(UTC)
    held = StoreLock(
        run="20261217T000000Z-0000",
        host=socket.gethostname(),
        pid=os.getppid(),  # a live process on this host
        started_at=now,
        expires_at=now + timedelta(minutes=5),
    )
    store.files.write_text(LOCK_FILE, held.dumps())

    with pytest.raises(StoreLockedError, match="graflo tables unlock"):
        acquire(store, held.run)

    expired = held.model_copy(update={"expires_at": now - timedelta(seconds=1)})
    store.files.write_text(LOCK_FILE, expired.dumps())
    assert acquire(store, held.run).pid == os.getpid()
