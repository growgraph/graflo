"""Parquet sources: streamed in batches, every row once, in order, as plain Python."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest

from graflo.data_source.chunker import ChunkerFactory, ParquetChunker
from graflo.data_source.file import ParquetFileDataSource


def _write(path: Path, rows: int, row_group: int = 3) -> Path:
    con = duckdb.connect()
    con.execute(
        f"""
        COPY (
            SELECT
                i AS id,
                'n' || i::VARCHAR AS name,
                CASE WHEN i % 3 = 0 THEN NULL ELSE i * 0.5 END AS score,
                [i, i + 1] AS pair,
                {{'x': i, 'y': 'v' || i::VARCHAR}} AS point,
                TIMESTAMP '2026-01-01 00:00:00' + to_seconds(i) AS seen
            FROM range({rows}) t(i)
        ) TO '{path}' (FORMAT PARQUET, ROW_GROUP_SIZE {row_group})
        """
    )
    con.close()
    return path


def test_every_row_arrives_once_in_order_and_iteration_ends(tmp_path) -> None:
    path = _write(tmp_path / "rows.parquet", rows=10)
    batches = list(ParquetFileDataSource(path=path).iter_batches(batch_size=4))
    assert [len(b) for b in batches] == [4, 4, 2]
    assert [row["id"] for batch in batches for row in batch] == list(range(10))


def test_values_are_plain_python(tmp_path) -> None:
    path = _write(tmp_path / "rows.parquet", rows=4)
    rows = [
        row for batch in ParquetChunker(filename=path, batch_size=10) for row in batch
    ]
    assert rows[0]["score"] is None
    assert rows[1] == {
        "id": 1,
        "name": "n1",
        "score": 0.5,
        "pair": [1, 2],
        "point": {"x": 1, "y": "v1"},
        "seen": dt.datetime(2026, 1, 1, 0, 0, 1),
    }
    assert type(rows[1]["id"]) is int
    assert type(rows[1]["point"]["x"]) is int


@pytest.mark.parametrize(
    ("limit", "sizes"), [(5, [4, 1]), (8, [4, 4]), (0, []), (100, [4, 4, 2])]
)
def test_a_limit_returns_exactly_that_many_rows(tmp_path, limit, sizes) -> None:
    path = _write(tmp_path / "rows.parquet", rows=10)
    chunker = ParquetChunker(filename=path, batch_size=4, limit=limit)
    assert [len(batch) for batch in chunker] == sizes
    assert chunker.cnt == sum(sizes)


def test_an_empty_file_yields_nothing(tmp_path) -> None:
    path = _write(tmp_path / "empty.parquet", rows=0)
    assert list(ParquetChunker(filename=path, batch_size=4)) == []


def test_the_factory_picks_the_reader_by_suffix(tmp_path) -> None:
    path = _write(tmp_path / "rows.parquet", rows=2)
    chunker = ChunkerFactory.create_chunker(resource=path, batch_size=5)
    assert isinstance(chunker, ParquetChunker)
    assert [row["id"] for batch in chunker for row in batch] == [0, 1]


def test_without_duckdb_the_error_names_the_parquet_extra(
    tmp_path, monkeypatch
) -> None:
    from graflo.util.extras import MissingExtraError

    path = _write(tmp_path / "rows.parquet", rows=1)
    monkeypatch.setitem(__import__("sys").modules, "duckdb", None)
    with pytest.raises(MissingExtraError, match=r"graflo\[parquet\]"):
        list(ParquetChunker(filename=path))
