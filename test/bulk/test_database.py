"""A run's DuckDB database: sessions that never see each other's tables."""

from __future__ import annotations

from pathlib import Path

import pytest

from graflo.hq.bulk.database import TEMP_DIR, RunDatabase

SCHEMAS = "SELECT schema_name FROM information_schema.schemata"


def test_sessions_keep_their_tables_apart(tmp_path: Path) -> None:
    with (
        RunDatabase(tmp_path / TEMP_DIR) as database,
        database.session() as a,
        database.session() as b,
    ):
        a.execute("CREATE TABLE vk0 AS SELECT 1 AS x")
        b.execute("CREATE TABLE vk0 AS SELECT 2 AS x")
        assert a.execute("SELECT x FROM vk0").fetchall() == [(1,)]
        assert b.execute("SELECT x FROM vk0").fetchall() == [(2,)]


def test_a_session_drops_its_tables_however_it_ends(tmp_path: Path) -> None:
    with RunDatabase(tmp_path / TEMP_DIR) as database:
        with database.session() as con:
            before = {row[0] for row in con.execute(SCHEMAS).fetchall()}
        with pytest.raises(RuntimeError), database.session() as con:
            con.execute("CREATE TABLE vk0 AS SELECT 1 AS x")
            raise RuntimeError("the fold stopped")
        with database.session() as con:
            after = {row[0] for row in con.execute(SCHEMAS).fetchall()}
            assert con.execute(
                "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'vk0'"
            ).fetchone() == (0,)
        assert len(after - before) == 1  # the session asking, nothing left behind


def test_the_database_has_the_runs_settings(tmp_path: Path) -> None:
    with (
        RunDatabase(tmp_path / TEMP_DIR, threads=1) as database,
        database.session() as con,
    ):
        assert con.execute(
            "SELECT current_setting('threads'), "
            "current_setting('preserve_insertion_order'), "
            "current_setting('temp_directory')"
        ).fetchone() == (1, False, str(tmp_path / TEMP_DIR))
