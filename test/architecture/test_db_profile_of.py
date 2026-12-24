"""What a database profile says of the elements a smaller schema declares."""

from __future__ import annotations

from typing import Any

from graflo.architecture.evolution.db_profile import db_profile_of
from graflo.architecture.schema.document import Schema
from graflo.hq.tables.store import profile_digest
from graflo.onto import DBType


def _schema(*, grown: bool, **profile: Any) -> Schema:
    vertices: list[dict[str, Any]] = [
        {
            "name": "Person",
            "properties": ["pid", "name", *(["seen"] if grown else [])],
            "identity": ["pid"],
        }
    ]
    edges: list[dict[str, Any]] = [
        {
            "source": "Person",
            "target": "Person",
            "relation": "knows",
            "properties": ["since", *(["until"] if grown else [])],
        }
    ]
    if grown:
        vertices.append({"name": "Team", "properties": ["tid"], "identity": ["tid"]})
        edges.append({"source": "Person", "target": "Team", "relation": "plays_for"})
    schema = Schema.model_validate(
        {
            "metadata": {"name": "profiles", "version": "1.0.0"},
            "core_schema": {
                "vertex_config": {"vertices": vertices},
                "edge_config": {"edges": edges},
            },
            "db_profile": {"db_flavor": "neo4j", **profile},
        }
    )
    schema.finish_init()
    return schema


KNOWS = {"source": "Person", "target": "Person", "relation": "knows"}
PLAYS = {"source": "Person", "target": "Team", "relation": "plays_for"}


def test_what_only_names_added_elements_goes() -> None:
    held = _schema(
        grown=False,
        vertex_storage_names={"Person": "people"},
        vertex_indexes={"Person": [{"properties": ["name"]}]},
    )
    grown = _schema(
        grown=True,
        vertex_storage_names={"Person": "people", "Team": "teams"},
        vertex_property_names={"Person": {"seen": "seen_"}},
        vertex_indexes={
            "Person": [{"properties": ["name"]}, {"properties": ["name", "seen"]}],
            "Team": [{"properties": ["tid"]}],
        },
        edge_specs=[
            {**KNOWS, "indexes": [{"properties": ["until"]}]},
            {**PLAYS, "relation_name": "PLAYS"},
        ],
        default_property_values={"vertices": {"Person": {"seen": 0}}},
    )
    before = grown.db_profile.model_copy(deep=True)

    kept = db_profile_of(grown.db_profile, grown.core_schema, held.core_schema)

    assert kept == db_profile_of(held.db_profile, held.core_schema, held.core_schema)
    assert kept.vertex_storage_names == {"Person": "people"}
    assert grown.db_profile == before
    neo4j = DBType.NEO4J
    assert profile_digest(grown, neo4j, held=held) == profile_digest(held, neo4j)
    assert profile_digest(grown, neo4j) != profile_digest(held, neo4j)


def test_what_changes_a_held_element_stays() -> None:
    held = _schema(grown=False)
    neo4j = DBType.NEO4J
    for profile in (
        {"vertex_storage_names": {"Person": "people"}},
        {"vertex_indexes": {"Person": [{"properties": ["name"]}]}},
        {"edge_specs": [{**KNOWS, "relation_name": "KNOWS"}]},
        {"edge_specs": [{**KNOWS, "indexes": [{"properties": ["since"]}]}]},
    ):
        grown = _schema(grown=True, **profile)
        assert profile_digest(grown, neo4j, held=held) != profile_digest(held, neo4j)
