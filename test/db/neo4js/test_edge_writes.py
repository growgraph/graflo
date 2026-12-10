"""Edge rows whose endpoints are not stored."""

from __future__ import annotations

from graflo.db.manager import ConnectionManager


def test_edges_whose_endpoint_is_missing_are_counted(conn_conf, clean_db) -> None:
    _ = clean_db
    with ConnectionManager(connection_config=conn_conf) as db:
        db.upsert_docs_batch([{"id": "a"}, {"id": "b"}], "Node", match_keys=["id"])
        rows = [
            [{"id": "a"}, {"id": "b"}, {"w": 1, "tags": ["x"]}],
            [{"id": "a"}, {"id": "ghost"}, {"w": 2, "tags": ["y"]}],
            [{"id": "ghost"}, {"id": "b"}, {"w": 3, "tags": ["z"]}],
        ]
        kinds = {
            "plain": {},
            "merged on a property": {"relationship_merge_properties": ["w"]},
            "unioned": {"union_properties": ["tags"]},
        }
        for kind, options in kinds.items():
            unmatched = db.insert_edges_batch(
                rows,
                source_class="Node",
                target_class="Node",
                relation_name="LINKS",
                match_keys_source=["id"],
                match_keys_target=["id"],
                **options,
            )
            assert unmatched == 2, kind
