"""One DuckDB database for a run's folds and table writes.

Opening a DuckDB database costs far more than the work of a small fold, so a
run opens one and works in it a session at a time. A session is a connection
in a schema of its own, dropped with every table in it when the session ends:
sessions never see each other's tables, and a finished one holds no memory.

The database's settings are the run's and are set once, when it opens: where
it spills, its memory limit and threads. Insertion order is not preserved, so
a query whose row order matters orders its rows.
"""

from __future__ import annotations

import itertools
import threading
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Self

from graflo.connections.bulk import BulkConfig
from graflo.hq.bulk import _deps

#: The spill directory of a run's database, under its staging directory.
TEMP_DIR = "duckdb.tmp"


class RunDatabase:
    """An in-memory DuckDB database for one run; close it when the run ends.

    Args:
        temp_directory: Where DuckDB spills beyond *memory_limit*; it creates
            the directory only when it spills, and removes it on close.
        memory_limit: DuckDB's memory limit (``"4GB"``); its default when omitted.
        threads: DuckDB worker threads; its default when omitted.

    Raises:
        RuntimeError: The ``bulk`` extra is not installed.
    """

    def __init__(
        self,
        temp_directory: Path,
        *,
        memory_limit: str | None = None,
        threads: int | None = None,
    ) -> None:
        config: dict[str, Any] = {
            "temp_directory": str(temp_directory),
            "preserve_insertion_order": False,
        }
        if memory_limit:
            config["memory_limit"] = memory_limit
        if threads:
            config["threads"] = int(threads)
        self._db = _deps.duckdb().connect(config=config)
        self._lock = threading.Lock()
        self._sessions = itertools.count()

    @classmethod
    def for_staging(cls, staging_dir: Path, bulk: BulkConfig) -> RunDatabase:
        """The database of a run staged in *staging_dir*, spilling there."""
        return cls(
            Path(staging_dir) / TEMP_DIR,
            memory_limit=bulk.memory_limit,
            threads=bulk.fold_threads,
        )

    @contextmanager
    def session(self) -> Generator[Any]:
        """A connection in a schema of its own, dropped with its tables at the end."""
        with self._lock:
            con = self._db.cursor()
            schema = f"session_{next(self._sessions)}"
        try:
            con.execute(f"CREATE SCHEMA {schema}")
            con.execute(f"SET schema = '{schema}'")
            yield con
        finally:
            try:
                con.execute("SET schema = 'main'")
                con.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            finally:
                con.close()

    def close(self) -> None:
        """Close the database; its sessions must have ended."""
        with self._lock:
            self._db.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


__all__ = ["TEMP_DIR", "RunDatabase"]
