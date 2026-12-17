"""Record sync of child vertices: the contract, the statements, the hash, end to end."""

from __future__ import annotations

import copy

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.connections.onto import Neo4jConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.db.cypher.sync import (
    delete_children_query,
    delete_owned_query,
    delete_statements,
    delete_untouched_query,
    owner_statements,
    replace_nodes_query,
    strip_nodes_query,
)
from graflo.db.manager import ConnectionManager
from graflo.db.sync import (
    SyncChildType,
    SyncDeleteChunk,
    SyncEdgeType,
    SyncOwner,
    SyncOwnerChunk,
)
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.sync.group import SyncChildError
from graflo.hq.sync.hash import sync_hash
from graflo.onto import DBType
from test.sync.children import (
    ABOUT,
    CHILD_MANIFEST,
    DERIVED,
    assert_children_are_replaced,
    child_manifest,
)
from test.sync.memory_graph import MemoryGraph

# -- the contract ---------------------------------------------------------------


def _sync_block(config: dict) -> dict:
    return config["ingestion_model"]["resources"][0]["sync"]


def _refused(config: dict, match: str) -> None:
    manifest = GraphManifest.from_config(config)
    with pytest.raises(ValueError, match=match):
        manifest.finish_init()


def test_a_block_owning_children_is_accepted() -> None:
    child_manifest()


def test_a_via_edge_the_block_does_not_own_is_refused() -> None:
    config = copy.deepcopy(CHILD_MANIFEST)
    _sync_block(config)["edges"] = [dict(ABOUT)]
    _refused(config, r"owned via edge .*derivedFrom.*, which the block does not own")


def test_a_via_edge_that_does_not_join_child_and_owner_is_refused() -> None:
    config = copy.deepcopy(CHILD_MANIFEST)
    _sync_block(config)["vertices"][0]["via"] = dict(ABOUT)
    _refused(config, r"which does not join 'Assertion' to 'Record'")


def test_an_edge_touching_a_child_that_its_block_does_not_own_is_refused() -> None:
    config = copy.deepcopy(CHILD_MANIFEST)
    _sync_block(config)["edges"] = [dict(DERIVED)]
    _refused(
        config,
        r"edge \('Assertion', 'Entity', 'about'\) touches 'Assertion', owned by "
        r"'records', whose sync block does not own the edge",
    )


def test_a_child_written_by_another_resource_is_refused() -> None:
    config = copy.deepcopy(CHILD_MANIFEST)
    config["ingestion_model"]["resources"].append(
        {
            "name": "notes",
            "infer_edges": False,
            "pipeline": [{"vertex": "Assertion", "from": {"aid": "aid"}}],
        }
    )
    _refused(
        config, r"'Assertion' are owned by 'records' but also written by \['notes'\]"
    )


def test_a_child_type_that_is_another_blocks_record_type_is_refused() -> None:
    config = copy.deepcopy(CHILD_MANIFEST)
    config["ingestion_model"]["resources"].append(
        {
            "name": "assertions",
            "infer_edges": False,
            "pipeline": [{"vertex": "Assertion", "from": {"aid": "aid"}}],
            "sync": {"owns": "Assertion"},
        }
    )
    _refused(config, r"which 'assertions' owns as its record type")


# -- the statements -------------------------------------------------------------


def _chunk() -> SyncOwnerChunk:
    derived = SyncEdgeType(
        source_class="Assertion",
        target_class="Record",
        relation_name="derivedFrom",
        match_keys_source=["aid"],
        match_keys_target=["rid"],
        side="target",
        with_children=True,
    )
    about = SyncEdgeType(
        source_class="Assertion",
        target_class="Entity",
        relation_name="about",
        match_keys_source=["aid"],
        match_keys_target=["eid"],
        side="source",
        with_children=True,
    )
    return SyncOwnerChunk(
        chunk_id="owners:Record:v:0",
        class_name="Record",
        match_keys=["rid"],
        hash_field="h",
        edge_types=[derived, about],
        child_types=[SyncChildType(class_name="Assertion", match_keys=["aid"], via=0)],
        owners=[
            SyncOwner(
                doc={"rid": "r1", "h": "new"},
                edges=[
                    [({"aid": "a4"}, {"rid": "r1"}, {})],
                    [({"aid": "a4"}, {"eid": "e3"}, {})],
                ],
                children=[[{"aid": "a4", "quote": "q4"}]],
            )
        ],
    )


def test_a_rewrite_deletes_the_children_then_creates_them_and_their_edges() -> None:
    chunk = _chunk()
    statements = owner_statements(chunk, [0])
    queries = [q for q, _ in statements]

    delete = delete_children_query(chunk.child_types[0], chunk.edge_types[0], ["rid"])
    assert delete == (
        "UNWIND $rows AS row MATCH (c:Assertion)-[:derivedFrom]->"
        "(n:Record {`rid`: row.rid}) DETACH DELETE c"
    )
    assert queries[1] == delete
    assert statements[1][1] == {"rows": [{"rid": "r1"}]}
    assert queries[2] == replace_nodes_query("Assertion", ["aid"])
    assert statements[2][1] == {"rows": [{"aid": "a4", "quote": "q4"}]}
    # The children's edges went with them: none is deleted by its owner.
    for edge in chunk.edge_types:
        assert delete_owned_query(edge, ["rid"]) not in queries
    assert sum("CREATE (source)-[r:" in q for q in queries) == 2


def test_a_delete_drops_the_children_then_keeps_or_deletes_the_owner() -> None:
    chunk = _chunk()
    owned = SyncEdgeType(
        source_class="Record",
        target_class="Entity",
        relation_name="mentions",
        match_keys_source=["rid"],
        match_keys_target=["eid"],
        side="source",
    )
    gone = SyncDeleteChunk(
        chunk_id="deletes:Record:v:0",
        class_name="Record",
        match_keys=["rid"],
        edge_types=[*chunk.edge_types, owned],
        child_types=chunk.child_types,
        owners=[{"rid": "r1", "h": "key-only"}],
    )
    statements = delete_statements(gone)

    keys = {"rows": [{"rid": "r1"}]}
    assert statements == [
        (
            delete_children_query(chunk.child_types[0], chunk.edge_types[0], ["rid"]),
            keys,
        ),
        (delete_owned_query(owned, ["rid"]), keys),
        (strip_nodes_query("Record", ["rid"]), {"rows": gone.owners}),
        (delete_untouched_query("Record", ["rid"]), keys),
    ]
    assert delete_statements(gone.model_copy(update={"owners": []})) == []


# -- the hash -------------------------------------------------------------------


def test_children_move_the_hash_and_their_order_does_not() -> None:
    doc = {"rid": "r1", "text": "one"}
    kids = [{"type": "Assertion", "doc": {"aid": "a1"}}]
    two = [*kids, {"type": "Assertion", "doc": {"aid": "a2"}}]
    assert sync_hash(doc, [], children=[]) == sync_hash(doc, [])
    assert sync_hash(doc, [], children=kids) != sync_hash(doc, [])
    assert sync_hash(doc, [], children=two) == sync_hash(doc, [], children=two[::-1])


# -- end to end -----------------------------------------------------------------


@pytest.fixture
def memory(monkeypatch) -> None:
    MemoryGraph.graphs.clear()
    MemoryGraph.writes.clear()
    monkeypatch.setitem(
        ConnectionManager.target_conn_mapping, DBType.NEO4J, MemoryGraph
    )


def test_a_sync_replaces_a_changed_records_children(
    memory, monkeypatch, tmp_path
) -> None:
    def fresh(label: str) -> Neo4jConfig:
        MemoryGraph.graphs.pop(f"bolt://{label}:7687", None)
        return Neo4jConfig(uri=f"bolt://{label}:7687")

    assert_children_are_replaced(fresh, tmp_path, MemoryGraph, monkeypatch)


def _sync(records: list[dict], tmp_path) -> None:
    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source(data=records),
        resource_name="records",
    )
    GraphEngine(target_db_flavor=DBType.NEO4J).ingest(
        child_manifest(),
        Neo4jConfig(uri="bolt://g:7687"),
        IngestionParams(mode="sync", staging_dir=tmp_path / "s"),
        data_source_registry=registry,
    )


def test_a_child_linked_to_two_owners_is_refused(memory, tmp_path) -> None:
    shared = {"aid": "a1", "quote": "q", "eid": "e1"}
    records = [
        {"rid": "r1", "text": "one", "assertions": [shared]},
        {"rid": "r2", "text": "two", "assertions": [shared]},
    ]
    with pytest.raises(SyncChildError, match="belongs to one owner"):
        _sync(records, tmp_path)


def test_a_child_linked_to_no_owner_is_refused(memory, tmp_path) -> None:
    orphan = {"rid": None, "text": "?", "assertions": [{"aid": "a1", "eid": "e1"}]}
    with pytest.raises(SyncChildError, match=r"but these are not: \['a1'\]"):
        _sync([orphan, {"rid": "r2", "text": "two", "assertions": []}], tmp_path)
    with pytest.raises(SyncChildError, match="but no 'Record' was ingested"):
        _sync([orphan], tmp_path / "alone")
