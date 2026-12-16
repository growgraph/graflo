"""Blank vertices are keyed by the record they are cast from (a Skolem key).

The key digests the vertex's type, its own fields, its location in the record
and the keys of the record's keyed vertices, so casting the same input again
gives the same keys, and edges to blank vertices are built by the cast.
"""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema.identity_blank import blank_key
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.db.manager import ConnectionManager
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.write_prepare import WriteContext, mint_identities
from graflo.onto import DBType

WROTE = ("Person", "Note", "wrote")


def _manifest(
    *, assigned_device: bool = False, note_from: dict[str, str] | None = None
) -> GraphManifest:
    vertices: list[dict[str, Any]] = [
        {"name": "Person", "properties": ["pid"], "identity": ["pid"]},
        {
            "name": "Note",
            "properties": [{"name": "text", "type": "STRING"}],
            "blank": True,
        },
    ]
    apply: list[dict[str, Any]] = [
        {"vertex": "Person", "from": {"pid": "pid"}},
        {
            "descend": {
                "key": "notes",
                "pipeline": [{"vertex": "Note", "from": note_from or {"text": "text"}}],
            }
        },
    ]
    edges: list[dict[str, Any]] = [
        {"source": "Person", "target": "Note", "relation": "wrote"}
    ]
    if assigned_device:
        vertices.append(
            {
                "name": "Device",
                "properties": ["id", {"name": "label", "type": "STRING"}],
                "assigned": True,
            }
        )
        apply.insert(1, {"vertex": "Device", "from": {"label": "device"}})
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "notes", "version": "1.0.0"},
                "core_schema": {
                    "vertex_config": {"vertices": vertices},
                    "edge_config": {"edges": edges},
                },
            },
            "ingestion_model": {"resources": [{"name": "people", "pipeline": apply}]},
        }
    )  # fmt: skip
    manifest.finish_init()
    return manifest


RECORDS = [
    {"pid": "p1", "notes": [{"text": "a"}, {"text": "a"}]},
    {"pid": "p2", "notes": [{"text": "a"}]},
]


def _cast(manifest: GraphManifest, records: list[dict[str, Any]]):
    model = manifest.require_ingestion_model()
    model.finish_init(manifest.require_schema().core_schema)
    runtime = model.fetch_resource("people")
    return [runtime.cast_document(dict(r)).entities for r in records]


def _note_keys(casts) -> list[str]:
    return [doc["id"] for entities in casts for doc in entities.get("Note", [])]


def test_casting_the_same_record_again_gives_the_same_keys() -> None:
    first = _note_keys(_cast(_manifest(), RECORDS))
    second = _note_keys(_cast(_manifest(), RECORDS))
    assert first == second and all(first)


def test_location_and_neighbours_tell_blank_vertices_apart() -> None:
    """Same text: two places in one record, and another person's record."""
    keys = _note_keys(_cast(_manifest(), RECORDS))
    assert len(keys) == len(set(keys)) == 3


def test_the_cast_builds_the_edges_to_blank_vertices() -> None:
    casts = _cast(_manifest(), RECORDS)
    edges = [e for entities in casts for e in entities.get(WROTE, [])]
    assert sorted((s["pid"], t["id"]) for s, t, *_ in edges) == sorted(
        (r["pid"], key)
        for r, entities in zip(RECORDS, casts, strict=True)
        for key in (d["id"] for d in entities["Note"])
    )


def test_a_minted_uuid_does_not_enter_a_blank_key() -> None:
    """An assigned vertex the source gives no UUID is minted at random; ignored."""
    records = [{"pid": "p1", "device": "phone", "notes": [{"text": "a"}]}]
    first = _note_keys(_cast(_manifest(assigned_device=True), records))
    second = _note_keys(_cast(_manifest(assigned_device=True), records))
    assert first == second


def test_a_blank_document_keeps_a_key_it_carries() -> None:
    records = [{"pid": "p1", "notes": [{"text": "a", "nid": "n-1"}]}]
    manifest = _manifest(note_from={"text": "text", "id": "nid"})
    assert _note_keys(_cast(manifest, records)) == ["n-1"]


def test_the_writer_keys_a_blank_document_by_its_own_fields() -> None:
    """A container no cast built: the key of its fields, the same each time."""
    schema = _manifest().require_schema()
    ctx = WriteContext.for_flavor(schema, DBType.GRAPH_TABLES)
    docs = [{"text": "a"}, {"text": "a"}, {"text": "b"}]
    mint_identities(ctx, "Note", docs)
    assert (
        docs[0]["id"]
        == docs[1]["id"]
        == blank_key(
            schema.core_schema.vertex_config._get_vertex_by_name("Note"), {"text": "a"}
        )
    )
    assert docs[2]["id"] != docs[0]["id"]


def _registry() -> DataSourceRegistry:
    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source(
            data=json.loads(json.dumps(RECORDS))
        ),
        resource_name="people",
    )
    return registry


def _stored(conf: GraphTablesConfig) -> tuple[int, int]:
    with ConnectionManager(connection_config=conf) as db:
        notes = db.fetch_all_docs("Note")
        edges = db.fetch_all_edges(
            "Person",
            "Note",
            "wrote",
            match_keys_source=["pid"],
            match_keys_target=["id"],
        )
    assert not [k for k, n in Counter(d["id"] for d in notes).items() if n > 1]
    return len(notes), len(edges)


def test_reingesting_adds_no_blank_vertex(tmp_path: Path) -> None:
    conf = GraphTablesConfig(root=tmp_path / "db")
    engine = GraphEngine(target_db_flavor=DBType.GRAPH_TABLES)
    engine.define_schema(_manifest(), conf)
    for _ in range(2):
        engine.ingest(
            _manifest(), conf, IngestionParams(), data_source_registry=_registry()
        )
    assert _stored(conf) == (3, 3)


def test_a_bulk_load_holds_blank_vertices_as_an_upsert_does(tmp_path: Path) -> None:
    upsert = GraphTablesConfig(root=tmp_path / "upsert")
    engine = GraphEngine(target_db_flavor=DBType.GRAPH_TABLES)
    engine.define_schema(_manifest(), upsert)
    engine.ingest(
        _manifest(), upsert, IngestionParams(), data_source_registry=_registry()
    )
    bulk = GraphTablesConfig(root=tmp_path / "bulk")
    engine.ingest(
        _manifest(),
        bulk,
        IngestionParams(mode="bulk", staging_dir=tmp_path / "staging"),
        data_source_registry=_registry(),
    )
    assert _stored(bulk) == _stored(upsert) == (3, 3)
