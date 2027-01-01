"""HydraDB schema definition, ingest, read, traversal, aggregation and cleanup."""

from graflo.architecture.graph_types import EdgeDirection
from graflo.db.conn import SchemaExistsError
from graflo.db.manager import ConnectionManager
from graflo.onto import AggregationType
from test.conftest import fetch_schema_obj, ingest_atomic


def test_define_schema_and_ingest(
    clean_db, conn_conf, current_path, test_db_name, reset
):
    schema_o = fetch_schema_obj("review")
    ingest_atomic(
        conn_conf, current_path, test_db_name, schema_o=schema_o, mode="review"
    )

    with ConnectionManager(connection_config=conn_conf) as db_client:
        authors = db_client.fetch_docs("Author")
        assert len(authors) == 374
        assert len(db_client.fetch_docs("Author", filters=["==", "10", "hindex"])) == 8
        assert len(db_client.fetch_docs("Author", limit=1)) == 1
        projected = db_client.fetch_docs(
            "Author", filters=["==", "10", "hindex"], return_keys=["full_name"]
        )
        assert len(projected[0]) == 1
        author = db_client.fetch_docs(
            "Author", filters=["==", authors[0]["id"], "id"]
        )
        assert author
        edges = db_client.fetch_edges(
            from_type="Author",
            from_id=str(author[0]["id"]),
            edge_type="belongsTo",
        )
        assert len(edges) >= 1
        counted = db_client.aggregate("Author", AggregationType.COUNT)
        assert counted == 374
        neighbours = db_client.graph_neighbors(
            "author",
            {"id": author[0]["id"], "full_name": author[0]["full_name"]},
            hops=1,
            direction=EdgeDirection.OUT,
            schema=schema_o,
        )
        assert neighbours.vertices or neighbours.edges
        db_client.clear_data(schema_o)
        assert db_client.fetch_docs("Author") == []


def test_first_write_guard(clean_db, conn_conf):
    schema_o = fetch_schema_obj("review")
    with ConnectionManager(connection_config=conn_conf) as db_client:
        db_client.init_db(schema_o, recreate_schema=True)
        db_client.upsert_docs_batch(
            [{"id": "a", "full_name": "A", "hindex": 1}],
            "Author",
            ["id", "full_name"],
        )
        try:
            db_client.apply_target_schema(schema_o, recreate=False)
        except SchemaExistsError:
            return
        raise AssertionError("apply_target_schema must refuse a populated graph")
