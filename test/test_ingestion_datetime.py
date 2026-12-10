"""Tests for ingestion datetime range params and the range filter they build."""

from graflo.filter.sql import datetime_range_filter
from graflo.hq.caster import IngestionParams
from graflo.onto import ExpressionFlavor


def _range_sql(after: str | None, before: str | None, column: str) -> str:
    expr = datetime_range_filter(after, before, column)
    return "" if expr is None else str(expr(kind=ExpressionFlavor.SQL))


def test_ingestion_params_datetime_defaults():
    """IngestionParams has None for datetime fields by default."""
    params = IngestionParams()
    assert params.datetime_after is None
    assert params.datetime_before is None
    assert params.datetime_column is None


def test_ingestion_params_datetime_set():
    """IngestionParams accepts datetime_after, datetime_before, datetime_column."""
    params = IngestionParams(
        datetime_after="2020-01-01T00:00:00",
        datetime_before="2020-12-31T23:59:59",
        datetime_column="created_at",
    )
    assert params.datetime_after == "2020-01-01T00:00:00"
    assert params.datetime_before == "2020-12-31T23:59:59"
    assert params.datetime_column == "created_at"


def test_datetime_range_filter_empty():
    """the range filter is empty when both bounds None."""
    out = _range_sql(None, None, "dt")
    assert out == ""


def test_datetime_range_filter_both_bounds():
    """The range filter is [after, before) with AND."""
    out = _range_sql(
        "2020-01-01",
        "2020-12-31",
        "created_at",
    )
    assert "\"created_at\" >= '2020-01-01'" in out
    assert "\"created_at\" < '2020-12-31'" in out
    assert " AND " in out


def test_datetime_range_filter_only_after():
    """The range filter with only datetime_after."""
    out = _range_sql("2020-06-01", None, "dt")
    assert out == "\"dt\" >= '2020-06-01'"


def test_datetime_range_filter_only_before():
    """The range filter with only datetime_before."""
    out = _range_sql(None, "2021-01-01", "ts")
    assert out == "\"ts\" < '2021-01-01'"
