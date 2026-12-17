"""Record sync on FalkorDB: a sync of B onto A equals a bulk load of B."""

from __future__ import annotations

from graflo.connections.onto import FalkordbConfig
from graflo.db.falkordb.conn import FalkordbConnection
from test.sync.children import assert_children_are_replaced
from test.sync.live import (
    assert_sync_after_upsert_rewrites_every_owner,
    assert_update_equals_rebuild,
)
from test.sync.tombstones import (
    assert_a_tombstone_deletes_the_children,
    assert_the_later_of_a_record_and_its_tombstone_wins,
    assert_tombstones_delete_what_their_records_wrote,
)


def _fresh(label: str) -> FalkordbConfig:
    conf = FalkordbConfig.from_docker_env()
    conf.database = f"gf_sync_{label}"
    conn = FalkordbConnection(conf)
    try:
        if conn._graph_exists(conf.database):
            conn.delete_database(conf.database)
    finally:
        conn.close()
    return conf


def test_update_equals_rebuild_and_a_second_sync_writes_nothing(
    tmp_path, monkeypatch
) -> None:
    assert_update_equals_rebuild(_fresh, tmp_path, FalkordbConnection, monkeypatch)


def test_a_sync_onto_an_upserted_graph_rewrites_it_to_b(tmp_path) -> None:
    assert_sync_after_upsert_rewrites_every_owner(_fresh, tmp_path)


def test_a_sync_replaces_a_changed_records_children(tmp_path, monkeypatch) -> None:
    assert_children_are_replaced(_fresh, tmp_path, FalkordbConnection, monkeypatch)


def test_tombstones_delete_what_their_records_wrote(tmp_path) -> None:
    assert_tombstones_delete_what_their_records_wrote(_fresh, tmp_path)


def test_a_tombstone_deletes_the_children(tmp_path) -> None:
    assert_a_tombstone_deletes_the_children(_fresh, tmp_path)


def test_the_later_of_a_record_and_its_tombstone_wins(tmp_path) -> None:
    assert_the_later_of_a_record_and_its_tombstone_wins(_fresh, tmp_path)
