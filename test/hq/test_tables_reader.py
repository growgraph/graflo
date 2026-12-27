"""Reading a version's tables as columns."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from graflo.architecture.tables.manifest import TableFile
from graflo.hq.tables.api import GraphTables
from graflo.hq.tables.store import TablesStore
from test.bulk.contract import (
    DATA_RELATION_MANIFEST,
    GROWN_MANIFEST,
    ROWS_KIND,
    emit_version,
    manifest,
)

LIVES_IN = ("Person", "City", "lives_in")
PLAYS_FOR = ("Person", "Team", "plays_for")


@pytest.fixture
def tables(tmp_path: Path) -> GraphTables:
    emit_version(tmp_path / "store", tmp_path / "emit")
    return GraphTables(tmp_path / "store")


def _in_two_parts(store: TablesStore, version: str) -> None:
    """Write the ``Person`` table of *version* again as two parts."""
    snapshot = store.snapshot(version)
    table = snapshot.vertices["Person"]
    (whole,) = table.files
    parts = []
    for i, rows in enumerate((1, whole.rows - 1)):
        path = whole.path.replace("part-00000", f"part-0001{i}")
        with duckdb.connect() as con:
            con.execute(
                f"COPY (SELECT * FROM read_parquet('{store.url(whole.path)}') "
                f"ORDER BY pid LIMIT {rows} OFFSET {i}) TO '{store.url(path)}'"
            )
        parts.append(TableFile(path=path, rows=rows, sha256=store.files.digest(path)))
    table.files = parts
    store.write_text(store.layout.snapshot_file(version), snapshot.dumps())


def test_a_table_of_several_parts_is_read_whole_in_the_order_asked(
    tables: GraphTables,
) -> None:
    head = tables.head()
    assert head is not None
    _in_two_parts(tables.store, head)

    with GraphTables(tables.root).read() as version:
        assert [f.rows for f in version.files("Person")] == [1, 2]
        people = version.table("Person", ["name", "pid"])
        assert people.columns == ["name", "pid"]
        assert people.order("pid").fetchall() == [
            (None, "p1"),
            ("Bob", "p2"),
            ("Cy", "p3"),
        ]


def test_tables_of_one_reader_join(tables: GraphTables) -> None:
    with tables.read() as version:
        people = version.table("Person", ["pid", "name"])
        lives = version.table(LIVES_IN, ["_src_pid", "_dst_cid", "role"])
        homes = version.connection.sql(
            "SELECT name, _dst_cid FROM people JOIN lives ON pid = _src_pid "
            "WHERE role = 'home' ORDER BY pid"
        )
        assert people.columns and lives.columns
        assert homes.fetchall() == [(None, "c1"), ("Bob", "c1"), ("Cy", "c2")]


def test_every_column_comes_back_by_default(tables: GraphTables) -> None:
    with tables.read() as version:
        assert version.table("City").columns == ["cid", "label", "_key", "_hash"]


def test_an_unchanged_table_has_the_same_files_in_two_versions(
    tables: GraphTables, tmp_path: Path
) -> None:
    first = tables.head()
    rows = [{"cid": "c9", "label": "Lille"}]
    emit_version(tmp_path / "store", tmp_path / "next", rows=rows)

    with tables.read(first) as old, tables.read() as new:
        assert old.snapshot.id != new.snapshot.id
        assert old.files("Person") == new.files("Person")
        assert old.files(LIVES_IN) == new.files(LIVES_IN)
        assert old.files("City") != new.files("City")


def test_the_same_rows_written_again_keep_their_digest(
    tables: GraphTables, tmp_path: Path
) -> None:
    rows = [{"cid": "c9", "label": "Lille"}]
    first = emit_version(tmp_path / "store", tmp_path / "one", rows=rows)
    emit_version(tmp_path / "store", tmp_path / "two", rows=rows)

    with tables.read(first) as old, tables.read() as new:
        (before,), (after,) = old.files("City"), new.files("City")
        assert before.path != after.path
        assert before.sha256 == after.sha256


def test_what_the_schema_declares_and_no_run_wrote_is_empty_or_null(
    tables: GraphTables,
) -> None:
    tables.extend(manifest(GROWN_MANIFEST).require_schema())
    with tables.read() as version:
        assert version.files("Team") == [] == version.files(PLAYS_FOR)
        teams = version.table("Team", ["tid", "motto"])
        assert (teams.columns, teams.fetchall()) == (["tid", "motto"], [])
        assert version.table(PLAYS_FOR, ["_src_pid"]).fetchall() == []
        seen = version.table("Person", ["seen"])
        assert [str(t) for t in seen.types] == ["BIGINT"]
        assert seen.fetchall() == [(None,)] * 3


def test_a_relation_read_from_the_data_is_a_table_of_its_own(tmp_path: Path) -> None:
    emit_version(
        tmp_path / "store",
        tmp_path / "emit",
        rows=ROWS_KIND,
        config=DATA_RELATION_MANIFEST,
    )
    with GraphTables(tmp_path / "store").read() as version:
        works = version.table(("Person", "City", "works_in"), ["_src_pid", "_dst_cid"])
        assert sorted(works.fetchall()) == [("p1", "c2"), ("p2", "c3")]


def test_a_type_or_column_the_version_lacks_is_refused(tables: GraphTables) -> None:
    with tables.read() as version:
        with pytest.raises(ValueError, match="declares no 'Team'"):
            version.files("Team")
        with pytest.raises(ValueError, match="declares no .*'plays_for'"):
            version.table(PLAYS_FOR)
        with pytest.raises(ValueError, match="no column 'age'; it has pid, name"):
            version.table("Person", ["pid", "age"])


def test_a_relation_ends_with_its_reader(tables: GraphTables) -> None:
    with tables.read() as version:
        people = version.table("Person")
    with pytest.raises(duckdb.Error):
        people.fetchall()


def test_a_reader_shares_no_database_with_the_store(tables: GraphTables) -> None:
    with tables.read() as version:
        version.connection.execute("CREATE TABLE mine AS SELECT 1 AS x").fetchall()
        other = tables.store.connect()
        try:
            with pytest.raises(duckdb.CatalogException):
                other.execute("SELECT * FROM mine")
        finally:
            other.close()


def test_a_store_without_a_version_is_refused(tmp_path: Path) -> None:
    TablesStore(tmp_path / "empty").open(create=True)
    with pytest.raises(ValueError, match="holds no version"):
        GraphTables(tmp_path / "empty").read()
