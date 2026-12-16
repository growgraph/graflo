"""Staged deletes in the fold: a delete drops what was staged before it.

A vertex delete drops the vertex and its edges staged before it; an edge
delete drops the edges of its key, or every edge between its endpoints; rows
staged after a delete stand.
"""

from __future__ import annotations

from pathlib import Path

from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.schema.document import Schema
from graflo.hq.bulk.database import TEMP_DIR, RunDatabase
from graflo.hq.bulk.encode import read_rows
from graflo.hq.bulk.fold import FoldCounts, fold, folded_path
from graflo.hq.bulk.stage import Stager
from graflo.hq.write_prepare import WriteContext
from graflo.onto import DBType


def _fold(root: Path, *, dense_ids: bool = False) -> FoldCounts:
    """Fold *root* in a database of its own, as a bulk run does."""
    with RunDatabase(root / TEMP_DIR) as database:
        return fold(root, database, dense_ids=dense_ids)


EDGE = ("V", "V", "r")
SCHEMA = Schema.model_validate(
    {
        "metadata": {"name": "deletes"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {"name": "V", "properties": ["id", "a"], "identity": ["id"]}
                ]
            },
            "edge_config": {
                "edges": [
                    {
                        "source": "V",
                        "target": "V",
                        "relation": "r",
                        "properties": ["w"],
                        "identities": [["source", "target", "w"]],
                    }
                ]
            },
        },
    }
)


def _stager(root: Path) -> Stager:
    schema = SCHEMA.model_copy(deep=True)
    schema.finish_init()
    return Stager(schema, WriteContext.for_flavor(schema, DBType.GRAPH_TABLES), root)


def _vertices(stager: Stager, ids: list[str], seq: int, **fields) -> None:
    docs = [{"id": i, **fields} for i in ids]
    stager.stage(GraphContainer(vertices={"V": docs}), (0, 0, seq, 0))


def _edges(stager: Stager, pairs: list[tuple[str, str, str]], seq: int) -> None:
    triples = [({"id": s}, {"id": t}, {"w": w}) for s, t, w in pairs]
    stager.stage(GraphContainer(edges={EDGE: triples}), (0, 0, seq, 0))


def _folded(root: Path) -> tuple[FoldCounts, dict, set]:
    counts = _fold(root)
    vertex = counts.vertex("V")
    assert vertex is not None
    docs = {r["doc"]["id"]: r["doc"] for r in read_rows(folded_path(root, vertex.slot))}
    edge = next(r for r in counts.runs if r.type.kind == "edge")
    edges = {
        (r["source"]["id"], r["target"]["id"], r["doc"]["w"])
        for r in read_rows(folded_path(root, edge.slot))
    }
    return counts, docs, edges


def test_a_vertex_delete_drops_the_vertex_and_its_earlier_edges(tmp_path) -> None:
    stager = _stager(tmp_path)
    _vertices(stager, ["p1", "p2", "p3"], 0, a=1)
    _edges(stager, [("p1", "p2", "x"), ("p2", "p3", "x"), ("p1", "p3", "x")], 1)
    stager.stage_vertex_deletes("V", [{"id": "p2"}, {"nothing": 1}], (0, 0, 2, 0))

    counts, docs, edges = _folded(tmp_path)

    assert sorted(docs) == ["p1", "p3"]
    assert edges == {("p1", "p3", "x")}
    vertex = counts.vertex("V")
    assert vertex is not None and vertex.deleted == 2  # p2's row and its delete
    assert all(run.rejected == 0 for run in counts.runs)


def test_rows_staged_after_a_delete_stand(tmp_path) -> None:
    stager = _stager(tmp_path)
    _vertices(stager, ["p1", "p2"], 0, a=1)
    _edges(stager, [("p1", "p2", "old")], 1)
    stager.stage_vertex_deletes("V", [{"id": "p2"}], (0, 0, 2, 0))
    _vertices(stager, ["p2"], 3)
    _edges(stager, [("p1", "p2", "new")], 4)

    _, docs, edges = _folded(tmp_path)

    assert docs["p2"] == {"id": "p2"}  # the field written before the delete is gone
    assert edges == {("p1", "p2", "new")}


def test_an_edge_delete_drops_one_key_or_every_edge_of_a_pair(tmp_path) -> None:
    stager = _stager(tmp_path)
    _vertices(stager, ["p1", "p2", "p3"], 0)
    _edges(
        stager,
        [("p1", "p2", "x"), ("p1", "p2", "y"), ("p2", "p3", "x"), ("p2", "p3", "y")],
        1,
    )
    edge = stager.schema.core_schema.edge_config.declared(EDGE)
    assert edge is not None
    stager.stage_edge_deletes(edge, EDGE, [({"id": "p1"}, {"id": "p2"})], (0, 0, 2, 0))
    stager.stage_edge_key_deletes(
        edge, EDGE, [({"id": "p2"}, {"id": "p3"}, {"w": "x"})], (0, 0, 3, 0)
    )

    _, docs, edges = _folded(tmp_path)

    assert sorted(docs) == ["p1", "p2", "p3"]
    assert edges == {("p2", "p3", "y")}
