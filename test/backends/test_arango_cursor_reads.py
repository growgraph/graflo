"""A streamed ArangoDB read that fails partway raises; it never returns a partial result."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest
from arango.exceptions import CursorNextError

from graflo.architecture.query.timeout import QueryTimeoutError
from graflo.db.arango.conn import _timed_aql_rows
from graflo.db.util import get_data_from_cursor


def _cursor_error(code: int) -> CursorNextError:
    error = CursorNextError.__new__(CursorNextError)
    error.error_code = code
    return error


def _failing_after(rows: list[Any], code: int = 1500) -> Iterator[Any]:
    yield from rows
    raise _cursor_error(code)


def test_a_cursor_failing_after_its_first_batch_raises() -> None:
    with pytest.raises(CursorNextError):
        get_data_from_cursor(_failing_after([1, 2]))


def test_a_limit_reads_no_further_than_it_needs() -> None:
    assert get_data_from_cursor(_failing_after([1, 2]), limit=2) == [1, 2]
    assert get_data_from_cursor(iter([1, 2, 3])) == [1, 2, 3]


class _Aql:
    def __init__(self, code: int) -> None:
        self.code = code

    def execute(self, query: str, **_: Any) -> Iterator[Any]:
        return _failing_after([{"k": 1}], self.code)


class _Db:
    def __init__(self, code: int) -> None:
        self.aql = _Aql(code)


def test_a_query_killed_partway_is_a_timeout() -> None:
    with pytest.raises(QueryTimeoutError):
        _timed_aql_rows(_Db(1500), "FOR d IN c RETURN d", None, 1.0)


def test_any_other_failure_partway_raises_as_it_is() -> None:
    with pytest.raises(CursorNextError):
        _timed_aql_rows(_Db(1600), "FOR d IN c RETURN d", None, 1.0)
