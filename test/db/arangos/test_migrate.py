"""A migration on a database that holds data."""

from __future__ import annotations

from pathlib import Path

from graflo.architecture.schema import Schema
from graflo.db.manager import ConnectionManager
from graflo.migrate.executor import MigrationExecutor
from graflo.migrate.io import schema_hash
from graflo.migrate.models import (
    MigrationOperation,
    MigrationPlan,
    OperationType,
    RiskLevel,
)
from graflo.migrate.store import FileMigrationStore


def _schema(*vertices: str) -> Schema:
    return Schema.from_dict(
        {
            "metadata": {"name": "kg", "version": "1.0.0"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {"name": name, "properties": ["id"], "identity": ["id"]}
                        for name in vertices
                    ]
                },
                "edge_config": {"edges": []},
            },
            "db_profile": {},
        }
    )


def test_a_type_is_added_to_a_populated_database(
    create_db, conn_conf, test_db_name, tmp_path: Path
) -> None:
    _ = create_db
    conn_conf.database = test_db_name
    with ConnectionManager(connection_config=conn_conf) as db:
        db.init_db(_schema("person"), recreate_schema=True)
        db.upsert_docs_batch([{"id": "p1"}], "person", ["id"])

    target = _schema("person", "company")
    report = MigrationExecutor(
        store=FileMigrationStore(tmp_path / "migrations.json")
    ).execute_plan(
        revision="0001",
        schema_hash=schema_hash(target),
        target_schema=target,
        plan=MigrationPlan(
            operations=[
                MigrationOperation(
                    op_type=OperationType.ADD_VERTEX,
                    target="vertex:company",
                    risk=RiskLevel.LOW,
                )
            ]
        ),
        conn_conf=conn_conf,
        dry_run=False,
    )
    assert len(report.applied) == 1

    with ConnectionManager(connection_config=conn_conf) as db:
        db.upsert_docs_batch([{"id": "c1"}], "company", ["id"])
        assert [doc["id"] for doc in db.fetch_docs("person")] == ["p1"]
        assert [doc["id"] for doc in db.fetch_docs("company")] == ["c1"]
