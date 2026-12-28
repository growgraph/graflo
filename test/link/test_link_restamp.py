"""Reserved values follow lineage when a record is written under another stamp."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.aspects import LiftSpec, plan_lift
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.schema.document import Schema
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.db.graph_tables.connection import GraphTablesConnection
from graflo.db.manager import ConnectionManager
from graflo.hq.container_write import write_container
from graflo.hq.db_writer import DBWriter
from graflo.link.assertions import statement_container
from graflo.link.reconcile import reconcile
from graflo.link.restamp import restamp_derived
from graflo.link.statements import Statement, entity_key

pytestmark = pytest.mark.heavy

ZONE = "access_zones"


def _manifest() -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "fleet", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Unit",
                                "properties": [
                                    {"name": "serial", "type": "STRING"},
                                    {"name": "site", "type": "STRING"},
                                ],
                                "identity": ["serial"],
                            },
                            {
                                "name": "Release",
                                "properties": [{"name": "rid", "type": "STRING"}],
                                "identity": ["rid"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {"source": "Unit", "target": "Release", "relation": "runs"}
                        ]
                    },
                },
            }
        }
    )
    manifest.finish_init()
    return manifest


def _schema() -> Schema:
    manifest = _manifest()
    lifted = apply_evolution(
        manifest,
        plan_lift(
            manifest,
            LiftSpec(
                provenance_for=["Unit", "Release"], mentions_for=["Unit", "Release"]
            ),
            aspects=["provenance", "access"],
        ),
    )
    return lifted.require_schema()


def _write(conf: GraphTablesConfig, schema: Schema, gc: GraphContainer, zone: int):
    asyncio.run(
        write_container(
            GraphManifest(graph_schema=schema), gc, conf, stamp={ZONE: [zone]}
        )
    )


def _derived(vertex: str, key: dict[str, Any], record: str) -> GraphContainer:
    return GraphContainer(
        edges={
            (vertex, "SourceRecord", "wasDerivedFrom"): [
                (key, {"source_record_id": record}, {})
            ]
        }
    )


def _zones(conf: GraphTablesConfig, storage: str) -> dict[str, list[int]]:
    with ConnectionManager(connection_config=conf) as conn:
        docs = conn.fetch_all_docs(storage)
    return {
        str(d.get("serial") or d.get("rid") or d.get("source_record_id")): d.get(ZONE)
        for d in docs
    }


def _world(tmp_path) -> tuple[GraphTablesConfig, Schema]:
    """m1, m2 in zone 1, m3 in zone 3; a catalog release in zone 9; U-1 minted from m1.

    m1 states U-1 runs R-1 (written by reconcile, in zone 1) and mentions R-1,
    which the catalog owns: a mention, not a derivation.
    """
    conf = GraphTablesConfig(root=tmp_path)
    schema = _schema()
    records = [{"source_record_id": "m1"}, {"source_record_id": "m2"}]
    _write(conf, schema, GraphContainer(vertices={"SourceRecord": records}), 1)
    m3 = GraphContainer(vertices={"SourceRecord": [{"source_record_id": "m3"}]})
    _write(conf, schema, m3, 3)
    _write(conf, schema, GraphContainer(vertices={"Release": [{"rid": "R-1"}]}), 9)
    _write(
        conf,
        schema,
        GraphContainer(vertices={"Unit": [{"serial": "U-1", "site": "north"}]}),
        1,
    )
    _write(conf, schema, _derived("Unit", {"serial": "U-1"}, "m1"), 1)
    mention = GraphContainer(
        edges={
            ("SourceRecord", "Release", "mentions"): [
                ({"source_record_id": "m1"}, {"rid": "R-1"}, {})
            ]
        }
    )
    _write(conf, schema, mention, 1)
    runs = Statement(
        vertex_type="Unit",
        key=entity_key({"serial": "U-1"}, ["serial"]),
        slot="runs",
        kind="relation",
        value=entity_key({"rid": "R-1"}, ["rid"]),
        target_type="Release",
        record="m1",
        activity="cast-1",
        agent=entity_key({"agent_id": "ann"}, ["agent_id"]),
    )
    cast = GraphContainer(
        vertices={
            "Activity": [{"activity_id": "cast-1"}],
            "Agent": [{"agent_id": "ann"}],
        }
    )
    _write(conf, schema, cast, 1)
    _write(conf, schema, statement_container(schema, [runs]), 1)
    assert asyncio.run(reconcile(GraphManifest(graph_schema=schema), conf)).written == {
        "runs": 1
    }
    return conf, schema


def _runs_zones(conf: GraphTablesConfig) -> list[Any]:
    with ConnectionManager(connection_config=conf) as conn:
        rows = conn.fetch_all_edges("Unit", "Release", "runs")
    return [row[2].get(ZONE) for row in rows]


def test_a_moved_record_takes_what_it_carried_to_its_new_zone(tmp_path) -> None:
    conf, schema = _world(tmp_path)

    report = asyncio.run(restamp_derived(schema, conf, {"m1": {ZONE: [2]}}))

    assert report.moved == ["m1"]
    assert report.vertices == {"Assertion": 1, "Unit": 1}
    assert report.edges == {
        "Unit-Release-runs": 1,
        # The record's provenance moves with it.
        "Unit-SourceRecord-wasDerivedFrom": 1,
        "SourceRecord-Release-mentions": 1,
        "Assertion-SourceRecord-wasDerivedFrom": 1,
        "Assertion-Unit-subject": 1,
        "Assertion-Release-object": 1,
        "Assertion-Activity-wasGeneratedBy": 1,
        "Assertion-Agent-wasAttributedTo": 1,
    }
    assert _zones(conf, "Unit") == {"U-1": [2]}
    assert _zones(conf, "Release") == {"R-1": [9]}, "the catalog's release stays"
    assert [d.get(ZONE) for d in _assertions(conf)] == [[2]]
    assert _runs_zones(conf) == [[2]]
    with ConnectionManager(connection_config=conf) as conn:
        mentions = conn.fetch_all_edges("SourceRecord", "Release", "mentions")
    assert [row[2].get(ZONE) for row in mentions] == [[2]]
    # Only the label moved.
    with ConnectionManager(connection_config=conf) as conn:
        (unit,) = conn.fetch_all_docs("Unit")
    assert unit["site"] == "north"


def _assertions(conf: GraphTablesConfig) -> list[dict[str, Any]]:
    with ConnectionManager(connection_config=conf) as conn:
        return conn.fetch_all_docs("Assertion")


def test_a_zone_another_source_still_holds_stays(tmp_path) -> None:
    conf, schema = _world(tmp_path)
    _write(conf, schema, _derived("Unit", {"serial": "U-1"}, "m2"), 1)

    asyncio.run(restamp_derived(schema, conf, {"m1": {ZONE: [2]}}))

    assert _zones(conf, "Unit") == {"U-1": [1, 2]}


def test_a_derived_element_holds_the_union_of_its_sources(tmp_path) -> None:
    conf, schema = _world(tmp_path)
    _write(conf, schema, _derived("Unit", {"serial": "U-1"}, "m3"), 3)

    asyncio.run(restamp_derived(schema, conf, {"m1": {ZONE: [2]}}))

    assert _zones(conf, "Unit") == {"U-1": [2, 3]}


def test_a_record_written_with_its_stored_stamp_moves_nothing(tmp_path) -> None:
    conf, schema = _world(tmp_path)

    report = asyncio.run(
        restamp_derived(schema, conf, {"m1": {ZONE: [1]}, "new": {ZONE: [5]}})
    )

    assert (report.moved, report.vertices, report.edges) == ([], {}, {})
    assert _zones(conf, "Unit") == {"U-1": [1]}


def test_a_stamp_that_does_not_set_the_records_field_is_refused(tmp_path) -> None:
    conf, schema = _world(tmp_path)
    with pytest.raises(ValueError, match="does not set"):
        asyncio.run(restamp_derived(schema, conf, {"m1": {}}))


def _writer(schema: Schema, conf: GraphTablesConfig) -> DBWriter:
    flavored = schema.model_copy(deep=True)
    flavored.db_profile.db_flavor = conf.connection_type
    flavored.finish_init()
    ingestion = IngestionModel(resources=[])
    ingestion.finish_init(flavored.core_schema)
    return DBWriter(schema=flavored, ingestion_model=ingestion)


def test_relabel_sets_the_label_of_stored_elements_only(tmp_path) -> None:
    conf, schema = _world(tmp_path)
    writer = _writer(schema, conf)

    stats = writer.relabel(
        conf,
        GraphContainer(
            vertices={"Unit": [{"serial": "U-1", "site": "ignored"}, {"serial": "X"}]}
        ),
        {ZONE: [7]},
    )

    assert (stats.vertices, stats.skipped) == ({"Unit": 1}, {"Unit": 1})
    assert _zones(conf, "Unit") == {"U-1": [7]}, "X is not created"
    with ConnectionManager(connection_config=conf) as conn:
        (unit,) = conn.fetch_all_docs("Unit")
    assert unit["site"] == "north", "only the label is written"


def test_relabel_refuses_what_it_cannot_set(tmp_path) -> None:
    conf, schema = _world(tmp_path)
    writer = _writer(schema, conf)
    unit = GraphContainer(vertices={"Unit": [{"serial": "U-1"}]})
    with pytest.raises(ValueError, match="write it with a stamp"):
        writer.relabel(conf, unit, {})
    plain = _manifest().require_schema()
    with pytest.raises(ValueError, match="no reserved property"):
        _writer(plain, conf).relabel(conf, unit, {ZONE: [1]})


def _union_schema() -> Schema:
    """``Release`` carries a ``merge: union`` access label."""
    manifest = _manifest()
    return apply_evolution(
        manifest,
        plan_lift(
            manifest, LiftSpec(access_for={"Release": "union"}), aspects=["access"]
        ),
    ).require_schema()


def test_relabel_shrinks_a_union_label_held_in_earlier_versions(tmp_path) -> None:
    schema = _union_schema()
    conf = GraphTablesConfig(root=tmp_path)
    release = GraphContainer(vertices={"Release": [{"rid": "R-1"}]})
    _write(conf, schema, release, 1)
    _write(conf, schema, GraphContainer(vertices={"Release": [{"rid": "R-1"}]}), 2)
    assert _zones(conf, "Release") == {"R-1": [1, 2]}

    _writer(schema, conf).relabel(
        conf, GraphContainer(vertices={"Release": [{"rid": "R-1"}]}), {ZONE: [3]}
    )

    assert _zones(conf, "Release") == {"R-1": [3]}
    _write(conf, schema, GraphContainer(vertices={"Release": [{"rid": "R-1"}]}), 4)
    assert _zones(conf, "Release") == {"R-1": [3, 4]}, "a later write unions again"


def test_relabel_refuses_a_union_label_where_the_target_cannot_replace_it(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setattr(GraphTablesConnection, "supports_union_replace", False)
    conf = GraphTablesConfig(root=tmp_path)
    with pytest.raises(ValueError, match="union label cannot be relabelled"):
        _writer(_union_schema(), conf).relabel(
            conf,
            GraphContainer(vertices={"Release": [{"rid": "R-1"}]}),
            {ZONE: [1]},
        )
