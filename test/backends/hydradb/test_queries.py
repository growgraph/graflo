"""Offline checks that HydraDB writes stay inside the documented subset."""

from __future__ import annotations

from graflo.db.hydradb.conn import HydraDBConnection
from graflo.onto import DBType


def test_index_methods_emit_no_ddl() -> None:
    source = HydraDBConnection.define_vertex_indexes.__code__.co_consts
    text = " ".join(str(item) for item in source)
    assert "CREATE INDEX" not in text
    assert "CREATE CONSTRAINT" not in text
    assert HydraDBConnection.flavor is DBType.HYDRADB
    assert HydraDBConnection.elements_per_statement == 1024
