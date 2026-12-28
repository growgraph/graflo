"""The lake index: held versions, the activity that wrote each, remap after a rewrite."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("zstandard")
pytest.importorskip("duckdb")

from graflo.architecture.evolution.aspects.provenance import plan_provenance
from graflo.architecture.schema.vertex import Property, PropertyType
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.lake import MemoryLake
from graflo.lake.index import (
    activities,
    entries,
    generated,
    index_manifest,
    open_index,
    parts,
)

AT = "2026-12-16T09:00:00+00:00"


def _entry(key: str, digest: str, address: str, **extra: object) -> dict:
    return {
        "source_record_id": key,
        "content_hash": digest,
        "lake_key": address,
        "retrieved_at": AT,
        **extra,
    }


def test_an_entry_is_held_and_generated_only_by_the_activity_that_wrote_it(
    tmp_path: Path,
) -> None:
    config = GraphTablesConfig(root=tmp_path / "index")
    with open_index(config) as index:
        index.activity(
            {"activity_id": "run-1", "activity_kind": "run", "started_at": AT}
        )
        new = index.record(
            {
                "activity_id": "run-1/a",
                "activity_kind": "step",
                "started_at": AT,
                "part_of": "run-1",
            },
            [_entry("a", "h1", "seg#0+1"), _entry("b", "h2", "seg#1+1")],
        )
        assert new == {"a", "b"}
        assert index.held("a") == ("h1", "seg#0+1")
        assert index.held("nope") is None
        again = index.record(
            {
                "activity_id": "run-1/b",
                "activity_kind": "step",
                "started_at": AT,
                "part_of": "run-1",
            },
            [_entry("a", "h1", "seg#0+1"), _entry("b", "h3", "seg2#0+1")],
        )
        assert again == {"b"}

    assert generated(config) == {"a": "run-1/a", "b": "run-1/b"}
    assert parts(config) == {"run-1/a": "run-1", "run-1/b": "run-1"}
    assert {a["activity_id"] for a in activities(config)} == {
        "run-1",
        "run-1/a",
        "run-1/b",
    }
    with open_index(config) as index:
        assert index.held("b") == ("h3", "seg2#0+1")


def test_a_writer_adds_its_own_columns(tmp_path: Path) -> None:
    manifest = index_manifest(
        activity=[Property(name="connector", type=PropertyType.STRING)],
        entry=[Property(name="resource", type=PropertyType.STRING)],
    )
    config = GraphTablesConfig(root=tmp_path / "index")
    with open_index(config, manifest) as index:
        index.record(
            {
                "activity_id": "r",
                "activity_kind": "read",
                "started_at": AT,
                "connector": "issues",
            },
            [_entry("a", "h1", "seg#0+1", resource="issues")],
        )

    ((entry),) = entries(config)
    assert entry["resource"] == "issues"
    (activity,) = activities(config)
    assert activity["connector"] == "issues"
    with pytest.raises(ValueError, match="lake_key"):
        index_manifest(entry=[Property(name="lake_key", type=PropertyType.STRING)])


def test_the_base_columns_are_the_stores_format() -> None:
    """Stores on disk hold these columns: another list refuses to open them."""
    vertices = index_manifest().require_schema().core_schema.vertex_config

    assert {
        v.name: {p.name: str(p.type) for p in v.properties} for v in vertices.vertices
    } == {
        "SourceRecord": {
            "source_record_id": "STRING",
            "source_uri": "STRING",
            "media_type": "STRING",
            "content_hash": "STRING",
            "written_at": "DATETIME",
            "retrieved_at": "DATETIME",
            "lake_key": "STRING",
            "lake_pointer": "STRING",
        },
        "Activity": {
            "activity_id": "STRING",
            "activity_kind": "STRING",
            "started_at": "DATETIME",
            "ended_at": "DATETIME",
        },
    }


def test_a_rewrite_is_remapped_without_moving_provenance(tmp_path: Path) -> None:
    lake = MemoryLake()
    addresses = lake.put_batch("data/x", [b"one", b"two", b"three"])
    config = GraphTablesConfig(root=tmp_path / "index")
    with open_index(config) as index:
        index.record(
            {"activity_id": "land", "activity_kind": "run", "started_at": AT},
            [_entry(k, f"h-{k}", a) for k, a in zip("abc", addresses, strict=True)],
        )

    moved = lake.rewrite([addresses[1]])
    with open_index(config) as index:
        assert index.remap(moved) == {"a", "c"}
        held = {key: index.held(key) for key in "ac"}
    assert {key: lake.get(h[1]) for key, h in held.items() if h} == {
        "a": b"one",
        "c": b"three",
    }

    assert generated(config) == {"a": "land", "b": "land", "c": "land"}
    by_key = {e["source_record_id"]: e for e in entries(config)}
    assert by_key["a"]["content_hash"] == "h-a"
    assert by_key["a"]["retrieved_at"] is not None


def test_the_index_uses_the_provenance_types_and_needs_no_agent() -> None:
    added = [
        getattr(item, "name", None) or getattr(item, "relation", None)
        for op in plan_provenance(index_manifest())
        for item in getattr(op, "vertices", None) or getattr(op, "edges", None) or []
    ]
    assert added == ["Agent", "wasAttributedTo"]
