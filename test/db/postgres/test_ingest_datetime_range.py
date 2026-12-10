"""Real tests for ingesting in a date range from PostgreSQL.

Requires PostgreSQL running (e.g. docker/postgres). Uses mock_schema tables
and asserts that datetime_after/datetime_before and per-resource date_field
filter rows correctly.
"""

from graflo.architecture.contract.bindings import ColumnTimeFilter, TableConnector
from graflo.filter.sql import datetime_range_filter
from graflo.hq.graph_engine import GraphEngine
from graflo.onto import DBType, ExpressionFlavor


def _set_purchase_dates(postgres_conn):
    """Set purchases to known dates so we can test range [2020-02-01, 2020-06-01)."""
    updates = [
        (1, "2020-01-10"),
        (2, "2020-03-15"),
        (3, "2020-05-20"),
        (4, "2020-07-01"),
        (5, "2020-09-01"),
        (6, "2020-12-01"),
    ]
    with postgres_conn.conn.cursor() as cursor:
        for pid, dt in updates:
            cursor.execute(
                "UPDATE purchases SET purchase_date = %s::timestamp WHERE id = %s",
                (dt, pid),
            )
        postgres_conn.conn.commit()


def test_datetime_columns_sets_date_field_on_connectors(conn_conf, load_mock_schema):
    """create_bindings(..., datetime_columns=...) sets date_field on TableConnectors."""
    _ = load_mock_schema  # ensure tables exist
    engine = GraphEngine(target_db_flavor=DBType.ARANGO)
    connectors = engine.create_bindings(
        conn_conf,
        schema_name="public",
        datetime_columns={
            "purchases": "purchase_date",
            "users": "created_at",
        },
    )
    purchases = connectors.get_connectors_for_resource("purchases")[0]
    users = connectors.get_connectors_for_resource("users")[0]
    assert isinstance(purchases, TableConnector)
    assert isinstance(users, TableConnector)
    assert purchases.date_field == "purchase_date"
    assert users.date_field == "created_at"
    # Tables not in the map have no date_field
    follows_list = connectors.get_connectors_for_resource("follows")
    if follows_list and isinstance(follows_list[0], TableConnector):
        assert follows_list[0].date_field is None


def test_ingest_datetime_range_postgres(postgres_conn, load_mock_schema):
    """Real Postgres: query with datetime_after/datetime_before returns only rows in range."""
    _ = load_mock_schema
    _set_purchase_dates(postgres_conn)

    pattern = TableConnector(
        table_name="purchases",
        schema_name="public",
        time_filter=ColumnTimeFilter(column="purchase_date"),
    )
    date_range = datetime_range_filter(
        "2020-02-01",
        "2020-06-01",
        pattern.date_field or "purchase_date",
    )
    assert date_range is not None
    query = (
        'SELECT * FROM "public"."purchases" WHERE '
        f"{date_range(kind=ExpressionFlavor.SQL)}"
    )

    rows = postgres_conn.read(query)
    # Range [2020-02-01, 2020-06-01): only id 2 (2020-03-15) and id 3 (2020-05-20)
    assert len(rows) == 2
    ids = {r["id"] for r in rows}
    assert ids == {2, 3}
