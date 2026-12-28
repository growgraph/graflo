from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

from graflo.db.tigergraph.conn import TigerGraphConnection
from graflo.db.tigergraph.schema_ddl import SchemaDdlBuilder


def _ddl_builder() -> SchemaDdlBuilder:
    conn = TigerGraphConnection.__new__(TigerGraphConnection)
    cast(Any, conn).config = SimpleNamespace(max_job_size=15000)
    return SchemaDdlBuilder(conn)


def test_batch_schema_statements_preserves_statement_order() -> None:
    builder = _ddl_builder()
    stmts = ["stmt_a" + "x" * 100, "stmt_b", "stmt_c" + "y" * 200]

    batches = builder._batch_schema_statements(stmts, "g", max_job_size=250)
    flattened = [stmt for batch in batches for stmt in batch]

    assert flattened == stmts
