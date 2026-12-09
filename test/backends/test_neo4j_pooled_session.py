"""A Neo4j write finishes before its connection is reused.

``run`` returns before the server commits; the commit (and any error) is read only
when the result is consumed.
"""

from __future__ import annotations

from unittest.mock import Mock

from graflo.db.neo4j.conn import Neo4jConnection


def test_a_reused_connection_starts_a_fresh_session() -> None:
    old, new = Mock(), Mock()
    driver = Mock()
    driver.session.return_value = new
    fake = Mock(conn=old, _driver=driver)

    Neo4jConnection.reset_after_use(fake)

    old.close.assert_called_once_with()
    assert fake.conn is new


def test_an_edge_insert_runs_in_a_retried_write_transaction() -> None:
    """Edge types sharing endpoint nodes write concurrently; a deadlock between
    them is transient, and a managed write transaction retries it."""
    tx = Mock()
    tx.run.return_value.single.return_value = {"matched": 1}
    session = Mock()
    session.execute_write.side_effect = lambda work: work(tx)
    fake = Mock(conn=session)

    unmatched = Neo4jConnection.insert_edges_batch(
        fake,
        docs_edges=[[{"id": "1"}, {"id": "2"}, {}]],
        source_class="person",
        target_class="org",
        relation_name="works_at",
        match_keys_source=("id",),
        match_keys_target=("id",),
    )

    session.execute_write.assert_called()
    tx.run.return_value.single.assert_called_once_with(strict=True)
    fake.execute.assert_not_called()
    assert unmatched == 0
