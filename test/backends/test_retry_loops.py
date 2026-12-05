"""Database retry loops: attempts, what is retried, and what happens after the last."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from typing import Any

import pytest

import graflo.db.nebula.conn as nebula_conn
from graflo.db.memgraph.conn import MemgraphConnection, _database_error
from graflo.db.nebula.conn import NebulaConnection
from graflo.db.nebula.util import wait_for_schema_propagation


def _fake(**attributes: object) -> Any:
    """A stand-in object with just the attributes a method reads."""
    return SimpleNamespace(**attributes)


class _Flaky:
    """Raises the queued errors in turn, then returns *result*."""

    def __init__(self, *errors: BaseException, result: object = None) -> None:
        self.errors = list(errors)
        self.result = result
        self.calls = 0

    def __call__(self, *args: object, **kwargs: object) -> object:
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return self.result


# -- memgraph: a write aborted by a conflict --------------------------------------


def _memgraph(execute: _Flaky, attempts: int = 8) -> Any:
    return _fake(execute=execute, BULK_ATTEMPTS=attempts)


def test_memgraph_retries_a_conflict_then_succeeds() -> None:
    conflict = _database_error()("Cannot resolve conflicting transactions")
    execute = _Flaky(conflict, conflict)
    MemgraphConnection._write_retrying(_memgraph(execute), "Q", [])
    assert execute.calls == 3


def test_memgraph_raises_another_database_error_at_once() -> None:
    execute = _Flaky(_database_error()("syntax error"))
    with pytest.raises(_database_error(), match="syntax"):
        MemgraphConnection._write_retrying(_memgraph(execute), "Q", [])
    assert execute.calls == 1


def test_memgraph_raises_a_non_database_error_at_once() -> None:
    execute = _Flaky(ValueError("conflict"))
    with pytest.raises(ValueError):
        MemgraphConnection._write_retrying(_memgraph(execute), "Q", [])
    assert execute.calls == 1


def test_memgraph_raises_the_last_conflict() -> None:
    conflict = _database_error()("conflict")
    execute = _Flaky(conflict, conflict, conflict)
    with pytest.raises(_database_error()):
        MemgraphConnection._write_retrying(_memgraph(execute, attempts=2), "Q", [])
    assert execute.calls == 2


# -- nebula: waiting for schema changes to propagate -------------------------------


def test_schema_propagation_raises_after_the_last_attempt() -> None:
    execute = _Flaky(*[RuntimeError("not yet")] * 3)
    adapter = _fake(execute=execute)
    with pytest.raises(RuntimeError):
        wait_for_schema_propagation(adapter, "SHOW TAGS", max_retries=3, interval=0)
    assert execute.calls == 3


def test_schema_propagation_returns_once_the_check_runs() -> None:
    execute = _Flaky(RuntimeError("not yet"))
    wait_for_schema_propagation(
        _fake(execute=execute),
        "SHOW TAGS",
        max_retries=3,
        interval=0,
    )
    assert execute.calls == 2


@pytest.fixture
def no_wait(monkeypatch):
    monkeypatch.setattr(nebula_conn, "_SCHEMA_WAIT_INTERVAL", 0.0)
    monkeypatch.setattr(nebula_conn, "_SCHEMA_WAIT_RETRIES", 3)


def test_dml_readiness_warns_and_returns_after_the_last_attempt(
    no_wait, caplog
) -> None:
    execute = _Flaky(*[RuntimeError("cold")] * 5)
    conn = _fake(_adapter=_fake(execute=execute))
    conn._wait_until_dml = lambda check, what: NebulaConnection._wait_until_dml(
        conn, check, what
    )
    with caplog.at_level(logging.WARNING):
        NebulaConnection._wait_for_dml_ready(conn, "person")
    assert execute.calls == 3
    assert "tag 'person' did not succeed after 3 attempts" in caplog.text


def test_edge_dml_readiness_returns_once_the_check_runs(no_wait, caplog) -> None:
    execute = _Flaky(RuntimeError("cold"))
    conn = _fake(_adapter=_fake(execute=execute))
    conn._wait_until_dml = lambda check, what: NebulaConnection._wait_until_dml(
        conn, check, what
    )
    with caplog.at_level(logging.DEBUG, logger=nebula_conn.__name__):
        NebulaConnection._wait_for_edge_dml_ready(conn, "knows")
    assert execute.calls == 2
    assert "DML ready for edge 'knows' after 2 attempt(s)" in caplog.text


def test_job_submission_is_retried_until_it_returns_an_id(no_wait) -> None:
    rows = _fake(rows_as_dicts=lambda: [{"New Job Id": "17"}])
    execute = _Flaky(RuntimeError("index not on graphd"), result=rows)
    conn = _fake(_execute=execute)
    assert NebulaConnection._submit_job(conn, "SUBMIT JOB COMPACT") == 17
    assert execute.calls == 2


def test_job_submission_raises_the_last_failure(no_wait) -> None:
    execute = _Flaky(*[RuntimeError("no")] * 3)
    with pytest.raises(RuntimeError):
        NebulaConnection._submit_job(_fake(_execute=execute), "SUBMIT JOB")
    assert execute.calls == 3
