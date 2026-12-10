import pytest

from graflo.db.manager import ConnectionManager
from test.conftest import verify


@pytest.fixture(scope="function")
def modes():
    return [
        "kg",
        "ibes",
    ]


def init_db(m, conn_conf, schema, current_path, reset):
    with ConnectionManager(connection_config=conn_conf) as db_client:
        db_client.init_db(schema, recreate_schema=True)
        ixs = db_client.fetch_indexes()

    ixs = {k: v for k, v in ixs.items() if not k.startswith("_")}
    for batch in ixs.values():
        for ix in batch:
            del ix["id"]
            del ix["name"]
            _ = ix.pop("selectivity", None)

    verify(ixs, current_path, m, test_type="db", kind="indexes", reset=reset)


def test_index(
    create_db, modes, conn_conf, schema_obj, current_path, test_db_name, reset
):
    _ = create_db
    conn_conf.database = test_db_name
    for m in modes:
        init_db(
            m,
            conn_conf,
            schema_obj(m, declare_pipeline_edges=True),
            current_path,
            reset,
        )
