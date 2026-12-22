"""A ``merge: replace`` edge in the fold: each source keeps its latest target.

A row of such an edge drops the earlier rows of its source that point at
another target, before staged deletes apply, as an upsert that reads the
stored targets and deletes the others does.
"""

from __future__ import annotations

from pathlib import Path

from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.schema.document import Schema
from graflo.hq.bulk.database import TEMP_DIR, RunDatabase
from graflo.hq.bulk.encode import read_rows
from graflo.hq.bulk.fold import fold, folded_path
from graflo.hq.bulk.stage import Stager
from graflo.hq.tables.emit import PARENT_SEQ
from graflo.hq.write_prepare import WriteContext
from graflo.onto import DBType

AT = ("V", "W", "at")
OWNS = ("V", "W", "owns")
SCHEMA = Schema.model_validate(
    {
        "metadata": {"name": "replace"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {"name": "V", "properties": ["id"], "identity": ["id"]},
                    {"name": "W", "properties": ["id"], "identity": ["id"]},
                ]
            },
            "edge_config": {
                "edges": [
                    {
                        "source": "V",
                        "target": "W",
                        "relation": "at",
                        "properties": ["w"],
                        "merge": "replace",
                    },
                    {"source": "V", "target": "W", "relation": "owns"},
                ]
            },
        },
    }
)


def _stager(root: Path) -> Stager:
    schema = SCHEMA.model_copy(deep=True)
    schema.finish_init()
    stager = Stager(schema, WriteContext.for_flavor(schema, DBType.GRAPH_TABLES), root)
    ids = [{"id": i} for i in ("s1", "s2")]
    targets = [{"id": i} for i in ("a", "b", "c")]
    stager.stage(GraphContainer(vertices={"V": ids, "W": targets}), (0, 0, 0, 0))
    return stager


def _edges(
    stager: Stager,
    rows: list[tuple[str, str, str]],
    seq: int | tuple[int, ...],
    edge_id: tuple[str, str, str] = AT,
) -> None:
    triples = [({"id": s}, {"id": t}, {"w": w}) for s, t, w in rows]
    at = (0, 0, seq, 0) if isinstance(seq, int) else seq
    stager.stage(GraphContainer(edges={edge_id: triples}), at)


def _delete(stager: Stager, rows: list[tuple[str, str, str]], seq: int) -> None:
    edge = stager.schema.core_schema.edge_config.declared(AT)
    assert edge is not None
    triples = [({"id": s}, {"id": t}, {"w": w}) for s, t, w in rows]
    stager.stage_edge_key_deletes(edge, AT, triples, (0, 0, seq, 0))


def _folded(
    root: Path, edge_id: tuple[str, str, str] = AT
) -> set[tuple[str, str, str]]:
    with RunDatabase(root / TEMP_DIR) as database:
        counts = fold(root, database)
    run = next(r for r in counts.runs if r.type.edge_id == edge_id)
    return {
        (r["source"]["id"], r["target"]["id"], r["doc"]["w"])
        for r in read_rows(folded_path(root, run.slot))
    }


def test_each_source_keeps_its_latest_target(tmp_path: Path) -> None:
    stager = _stager(tmp_path)
    _edges(stager, [("s1", "a", "x"), ("s2", "a", "x")], 1)
    _edges(stager, [("s1", "b", "x")], 2)

    assert _folded(tmp_path) == {("s1", "b", "x"), ("s2", "a", "x")}


def test_the_later_row_of_a_batch_wins(tmp_path: Path) -> None:
    stager = _stager(tmp_path)
    _edges(stager, [("s1", "a", "x"), ("s1", "b", "x"), ("s1", "c", "x")], 1)

    assert _folded(tmp_path) == {("s1", "c", "x")}


def test_the_same_target_written_again_is_an_update(tmp_path: Path) -> None:
    stager = _stager(tmp_path)
    _edges(stager, [("s1", "a", "x")], 1)
    _edges(stager, [("s1", "b", "x")], 2)
    _edges(stager, [("s1", "a", "y")], 3)

    assert _folded(tmp_path) == {("s1", "a", "y")}


def test_a_deleted_later_target_still_removed_the_earlier_one(tmp_path: Path) -> None:
    stager = _stager(tmp_path)
    _edges(stager, [("s1", "a", "x")], 1)
    _edges(stager, [("s1", "b", "x")], 2)
    _delete(stager, [("s1", "b", "x")], 3)

    assert _folded(tmp_path) == set()


def test_a_target_written_after_a_delete_stands(tmp_path: Path) -> None:
    stager = _stager(tmp_path)
    _edges(stager, [("s1", "a", "x")], 1)
    _edges(stager, [("s1", "b", "x")], 2)
    _delete(stager, [("s1", "b", "x")], 3)
    _edges(stager, [("s1", "a", "x")], 4)

    assert _folded(tmp_path) == {("s1", "a", "x")}


def test_a_parent_row_gives_way_to_the_run_s_other_target(tmp_path: Path) -> None:
    stager = _stager(tmp_path)
    _edges(stager, [("s1", "a", "x"), ("s2", "a", "x")], PARENT_SEQ)
    _edges(stager, [("s1", "b", "x")], 1)

    assert _folded(tmp_path) == {("s1", "b", "x"), ("s2", "a", "x")}


def test_an_edge_without_replace_accumulates(tmp_path: Path) -> None:
    stager = _stager(tmp_path)
    _edges(stager, [("s1", "a", "x")], 1, OWNS)
    _edges(stager, [("s1", "b", "x")], 2, OWNS)

    assert {(s, t) for s, t, _ in _folded(tmp_path, OWNS)} == {
        ("s1", "a"),
        ("s1", "b"),
    }
