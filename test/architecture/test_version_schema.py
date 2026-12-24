"""A version's schema read from its two records: authored schema and column types."""

from __future__ import annotations

import datetime as dt
from typing import Any

import pytest

from graflo.architecture.schema.document import Schema
from graflo.architecture.tables import (
    OtherTablesError,
    SnapshotManifest,
    TablesContract,
    VersionSchema,
    contract_differences,
)
from graflo.architecture.tables.contract import NEUTRAL_FLAVOR, tables_contract
from graflo.onto import DBType

EDGE = "Person__works_at__Org"


def _schema(**profile: Any) -> Schema:
    schema = Schema.model_validate(
        {
            "metadata": {"name": "tables", "version": "1.0.0"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "Person",
                            "properties": [{"name": "pid", "type": "INT"}, "name"],
                            "identity": ["pid"],
                        },
                        {
                            "name": "Org",
                            "properties": [{"name": "code", "type": "STRING"}],
                            "identity": ["code"],
                        },
                    ]
                },
                "edge_config": {
                    "edges": [
                        {
                            "source": "Person",
                            "target": "Org",
                            "relation": "works_at",
                            "properties": ["since"],
                        }
                    ]
                },
            },
            "db_profile": {"db_flavor": NEUTRAL_FLAVOR.value, **profile},
        }
    )
    schema.finish_init()
    return schema


def _snapshot(schema: Schema, types: dict[str, dict[str, str]]) -> SnapshotManifest:
    """A version of *schema* whose untyped columns hold *types*; others as declared."""
    contract = tables_contract(schema.model_copy(deep=True))

    def columns(name: str, table: Any) -> dict[str, str]:
        given = types.get(name, {})
        return {
            c.name: c.type or given[c.name]
            for c in table.columns
            if c.type is not None or c.name in given
        }

    return SnapshotManifest.model_validate(
        {
            "id": "20261204T120000Z-0001",
            "created_at": dt.datetime(2026, 12, 4, 12, tzinfo=dt.UTC),
            "graflo_version": "test",
            "schema_hash": "0" * 64,
            "run": {"kind": "bulk"},
            "vertices": {
                n: {
                    "identity": t.identity_mode,
                    "key": t.identity,
                    "rows": 0,
                    "columns": columns(n, t),
                }
                for n, t in contract.vertices.items()
            },
            "edges": {
                n: {
                    "source": t.source,
                    "target": t.target,
                    "relation": t.relation,
                    "source_key": [f"_src_{f}" for f in t.source_identity],
                    "target_key": [f"_dst_{f}" for f in t.target_identity],
                    "key": [
                        *(f"_src_{f}" for f in t.source_identity),
                        *(f"_dst_{f}" for f in t.target_identity),
                        *t.identity,
                    ],
                    "rows": 0,
                    "columns": columns(n, t),
                }
                for n, t in contract.edges.items()
            },
            "counts": {"staged": 0, "folded": 0, "rejected": 0},
        }
    )


def _field_types(schema: Schema) -> dict[str, Any]:
    (person,) = [
        v for v in schema.core_schema.vertex_config.vertices if v.name == "Person"
    ]
    (edge,) = schema.core_schema.edge_config.edges
    return {
        "name": {f.name: f.type for f in person.properties}["name"],
        "since": {f.name: f.type for f in edge.properties}["since"],
    }


def test_the_pinned_schema_takes_the_column_types_and_the_authored_keeps_none() -> None:
    authored = _schema()
    held = VersionSchema(
        authored,
        _snapshot(authored, {"Person": {"name": "string"}, EDGE: {"since": "int64"}}),
    )

    assert _field_types(held.pinned()) == {"name": "STRING", "since": "INT"}
    assert _field_types(held.authored) == {"name": None, "since": None}
    assert held.inferred() == {"Person": ["name"], EDGE: ["since"]}


def test_a_column_with_no_value_yet_stays_untyped_and_is_not_inferred() -> None:
    authored = _schema()
    held = VersionSchema(authored, _snapshot(authored, {"Person": {"name": "string"}}))

    assert _field_types(held.pinned())["since"] is None
    assert held.inferred() == {"Person": ["name"]}


def test_a_version_with_no_snapshot_pins_nothing() -> None:
    held = VersionSchema(_schema())
    assert _field_types(held.pinned()) == {"name": None, "since": None}
    assert held.inferred() == {}


def test_pinned_for_a_flavor_is_set_to_it_and_leaves_the_authored_schema_alone() -> (
    None
):
    held = VersionSchema(_schema())
    assert held.pinned(DBType.NEO4J).db_profile.db_flavor == DBType.NEO4J
    assert held.authored.db_profile.db_flavor == NEUTRAL_FLAVOR


def test_a_schema_storing_the_same_tables_differently_reads_the_version() -> None:
    authored = _schema()
    held = VersionSchema(authored, _snapshot(authored, {EDGE: {"since": "int64"}}))

    renamed = _schema(vertex_storage_names={"Person": "people"})
    reading = held.read_with(renamed)

    assert reading.authored is renamed
    assert _field_types(reading.pinned())["since"] == "INT"


def test_a_schema_giving_other_tables_is_refused_naming_the_difference() -> None:
    authored = _schema()
    held = VersionSchema(authored, _snapshot(authored, {EDGE: {"since": "int64"}}))
    other = _schema()
    (edge,) = other.core_schema.edge_config.edges
    edge.properties[0] = edge.properties[0].model_copy(update={"type": "STRING"})

    with pytest.raises(ValueError, match="since"):
        held.read_with(other)


def test_a_column_one_version_never_typed_is_no_difference() -> None:
    authored = _schema()
    typed = VersionSchema(authored, _snapshot(authored, {EDGE: {"since": "int64"}}))
    untyped = VersionSchema(authored, _snapshot(authored, {}))

    assert typed.differences(untyped) == []
    assert untyped.differences(typed) == []


def test_added_tables_and_properties_extend_a_version() -> None:
    authored = _schema()
    held = VersionSchema(authored, _snapshot(authored, {EDGE: {"since": "int64"}}))
    grown = _schema().model_dump(mode="json", exclude_none=True)
    core = grown["core_schema"]
    core["vertex_config"]["vertices"][0]["properties"].append({"name": "nick"})
    core["vertex_config"]["vertices"].append(
        {"name": "Team", "properties": ["tid"], "identity": ["tid"]}
    )
    schema = Schema.model_validate(grown)
    schema.finish_init()

    with pytest.raises(OtherTablesError, match="nick") as refused:
        held.read_with(schema)
    assert refused.value.only_adds
    assert _field_types(held.read_with(schema, extend=True).pinned())["since"] == "INT"

    # The other way round, the version holds what the schema lacks.
    with pytest.raises(OtherTablesError, match="missing") as refused:
        VersionSchema(schema, held.snapshot).read_with(authored, extend=True)
    assert not refused.value.only_adds


def test_declaring_a_relation_read_from_the_data_adds_no_table() -> None:
    """The version may hold its rows already, keyed as the edge that read them says."""

    def contract(*relations: str | None) -> TablesContract:
        payload = _schema().model_dump(mode="json", exclude_none=True)
        payload["core_schema"]["edge_config"] = {
            "edges": [
                {"source": "Person", "target": "Org"} | ({"relation": r} if r else {})
                for r in relations
            ]
        }
        schema = Schema.model_validate(payload)
        schema.finish_init()
        return tables_contract(schema)

    (over_data,) = contract_differences(contract(None, "leads"), contract(None))
    (beside,) = contract_differences(contract("runs", "leads"), contract("runs"))
    assert (over_data.adds, beside.adds) == (False, True)
