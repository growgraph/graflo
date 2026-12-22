"""Graph tables, leg 0: column types, layout, manifest models, column contract, keys."""

from __future__ import annotations

import datetime as dt
import pathlib
import random
from typing import Any
from uuid import UUID

import pytest
import yaml
from hypothesis import given, settings
from hypothesis import strategies as st

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.vertex import Property, PropertyType
from graflo.architecture.tables import (
    ColumnTypeConflict,
    ReservedPropertyError,
    SnapshotManifest,
    StoreManifest,
    TablesLayout,
    column_type,
    infer_column_type,
    new_snapshot_id,
    pin_types,
    row_hash,
    tables_contract,
)
from graflo.architecture.tables.contract import NEUTRAL_FLAVOR
from graflo.architecture.tables.layout import check_snapshot_id, edge_table_name
from graflo.architecture.tables.manifest import load_store_manifest
from graflo.architecture.tables.types import (
    ColumnInference,
    duckdb_type,
    property_type,
    stored_value,
)
from graflo.hq.bulk.encode import read_rows
from graflo.hq.bulk.stage import STAGE, Stager
from graflo.hq.write_prepare import WriteContext
from test.hypothesis_budget import examples

EXAMPLES_DIR = pathlib.Path(__file__).resolve().parents[2] / "examples"

# -- column types --------------------------------------------------------------

_SCALAR_COLUMNS = {
    PropertyType.INT: "int64",
    PropertyType.UINT: "uint64",
    PropertyType.FLOAT: "double",
    PropertyType.DOUBLE: "double",
    PropertyType.BOOL: "bool",
    PropertyType.STRING: "string",
    PropertyType.DATETIME: "timestamp",
    PropertyType.UUID: "string",
}


@pytest.mark.parametrize("ftype", list(_SCALAR_COLUMNS))
def test_every_scalar_property_type_has_a_column_type(ftype: PropertyType) -> None:
    text = column_type(Property(name="f", type=ftype))
    assert text == _SCALAR_COLUMNS[ftype]
    assert duckdb_type(text)
    assert column_type(Property(name="f", type=PropertyType.LIST, item_type=ftype)) == (
        f"list<{text}>"
    )


#: Stored as another type's column: a UUID as string, FLOAT as double.
_SHARED_COLUMNS = (PropertyType.UUID, PropertyType.FLOAT)


@pytest.mark.parametrize(
    "ftype", [t for t in _SCALAR_COLUMNS if t not in _SHARED_COLUMNS]
)
def test_a_pinned_column_type_declares_the_field_it_came_from(
    ftype: PropertyType,
) -> None:
    assert property_type(_SCALAR_COLUMNS[ftype]) == (ftype, None)
    assert property_type(f"list<{_SCALAR_COLUMNS[ftype]}>") == (
        PropertyType.LIST,
        ftype,
    )


def test_an_untyped_field_has_no_column_type_yet() -> None:
    assert column_type(Property(name="f")) is None


def test_duckdb_types_are_the_parquet_writers() -> None:
    assert duckdb_type("timestamp") == "TIMESTAMPTZ"
    assert duckdb_type("list<uint64>") == "UBIGINT[]"
    with pytest.raises(ValueError):
        duckdb_type("json")


_HOMOGENEOUS = st.one_of(
    st.tuples(st.just("bool"), st.lists(st.booleans(), min_size=1)),
    st.tuples(
        st.just("int64"),
        st.lists(st.integers(min_value=-(2**63), max_value=2**63 - 1), min_size=1),
    ),
    st.tuples(
        st.just("double"),
        st.lists(st.floats(allow_nan=True, allow_infinity=True), min_size=1),
    ),
    st.tuples(st.just("string"), st.lists(st.text(), min_size=1)),
    st.tuples(st.just("string"), st.lists(st.uuids(), min_size=1)),
    st.tuples(
        st.just("timestamp"),
        st.lists(st.datetimes(timezones=st.just(dt.UTC)), min_size=1),
    ),
)


@settings(max_examples=examples(100))
@given(
    case=_HOMOGENEOUS, nulls=st.integers(min_value=0, max_value=3), seed=st.integers()
)
def test_inference_names_the_type_values_agree_on_whatever_their_order_and_nulls(
    case: tuple[str, list], nulls: int, seed: int
) -> None:
    expected, values = case
    column = [*values, *([None] * nulls)]
    random.Random(seed).shuffle(column)
    assert infer_column_type("f", column) == expected
    assert infer_column_type("f", [list(values), None, []]) == f"list<{expected}>"


def test_integers_and_floats_widen_to_double() -> None:
    assert infer_column_type("f", [1, 2.5, None]) == "double"


def test_integers_past_int64_are_uint64_when_none_is_negative() -> None:
    assert infer_column_type("f", [0, 2**63]) == "uint64"


def test_a_field_with_no_value_has_no_type_yet() -> None:
    assert infer_column_type("f", [None, None]) is None
    assert infer_column_type("f", [[], [None]]) is None


@pytest.mark.parametrize(
    "values",
    [
        [True, 1],
        [1, "1"],
        [1.5, "x"],
        [[1], 1],
        [[[1]]],
        [{"a": 1}],
        [dt.date(2026, 1, 1)],
        [-1, 2**63],
        [2**64],
        [2**60, 0.5],
    ],
    ids=repr,
)
def test_values_that_share_no_type_are_refused_naming_the_field(values: list) -> None:
    with pytest.raises(ColumnTypeConflict, match="'year'"):
        infer_column_type("year", values)


_MIXED_SCALAR = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-(2**64), max_value=2**65),
    st.sampled_from([-1, 0, 7, 2**53 + 1, 2**63, 2**64 + 1]),
    st.floats(allow_nan=False, allow_infinity=False),
    st.sampled_from(["a", "b"]),
)
_MIXED = st.one_of(_MIXED_SCALAR, st.lists(_MIXED_SCALAR, max_size=3))


def _outcome(inference: ColumnInference) -> str | None:
    try:
        return inference.result()
    except ColumnTypeConflict:
        return "conflict"


@settings(max_examples=examples(200))
@given(kept=st.lists(_MIXED, max_size=6), taken_back=st.lists(_MIXED, max_size=6))
def test_values_taken_back_leave_the_inference_of_the_values_kept(
    kept: list, taken_back: list
) -> None:
    def nested(value: Any) -> bool:
        return isinstance(value, list) and any(isinstance(m, list) for m in value)

    if any(nested(v) for v in kept + taken_back):
        return
    followed = ColumnInference("f")
    for value in taken_back + kept:
        followed.add(value)
    for value in taken_back:
        followed.remove(value)
    fresh = ColumnInference("f")
    for value in kept:
        fresh.add(value)
    assert _outcome(followed) == _outcome(fresh)


# -- layout --------------------------------------------------------------------


def test_snapshot_ids_sort_by_creation_time() -> None:
    early = new_snapshot_id(dt.datetime(2026, 12, 1, 9, tzinfo=dt.UTC))
    late = new_snapshot_id(dt.datetime(2026, 12, 2, 10, 15, tzinfo=dt.UTC))
    assert early.startswith("20261201T090000Z-")
    assert early < late
    assert check_snapshot_id(late) == late
    with pytest.raises(ValueError):
        check_snapshot_id("../etc")


def test_paths_are_relative_to_the_root_and_names_are_encoded() -> None:
    sid = "20261202T101500Z-3f9a"
    assert TablesLayout.vertex_part(sid, "Work", 3) == (
        f"snapshots/{sid}/vertices/Work/part-00003.parquet"
    )
    assert TablesLayout.edge_part(sid, ("Work", "Work", "cites"), 0) == (
        f"snapshots/{sid}/edges/Work__cites__Work/part-00000.parquet"
    )
    odd = TablesLayout.vertex_dir(sid, "a b/c").rsplit("/", 1)[1]
    assert "/" not in odd and " " not in odd
    assert TablesLayout.snapshot_of(f"snapshots/{sid}/schema.yaml") == sid
    with pytest.raises(ValueError):
        TablesLayout.target_file("../x")


_NAMES = st.text(alphabet="ab_", min_size=1, max_size=5)
_EDGE_IDS = st.tuples(_NAMES, _NAMES, st.none() | _NAMES)


@settings(max_examples=examples(300))
@given(st.lists(_EDGE_IDS, min_size=2, max_size=6, unique=True))
def test_distinct_edges_get_distinct_table_names_and_directories(
    edge_ids: list[tuple[str, str, str | None]],
) -> None:
    sid = "20261202T101500Z-3f9a"
    assert len({edge_table_name(e) for e in edge_ids}) == len(edge_ids)
    assert len({TablesLayout.edge_dir(sid, e) for e in edge_ids}) == len(edge_ids)


def test_an_edge_whose_names_hold_a_double_underscore_takes_the_json_form() -> None:
    assert edge_table_name(("Work", "Work", "cites")) == "Work__cites__Work"
    collided = edge_table_name(("A__b", "D", "c")), edge_table_name(("A", "D", "b__c"))
    assert collided[0] != collided[1]
    assert edge_table_name(("A", "D", "b__c")).startswith("[")


def test_an_object_storage_root_is_kept_as_a_url(tmp_path: pathlib.Path) -> None:
    assert TablesLayout("s3://bucket/graph/").path("store.yaml") == (
        "s3://bucket/graph/store.yaml"
    )
    assert (
        TablesLayout(tmp_path).path("store.yaml") == f"{tmp_path.resolve()}/store.yaml"
    )


# -- manifest ------------------------------------------------------------------

_SHA = "0" * 64


def _snapshot(**overrides) -> dict:
    sid = "20261202T101500Z-3f9a"
    data = {
        "id": sid,
        "parent": "20261201T090000Z-77c2",
        "created_at": "2026-12-02T10:15:00Z",
        "graflo_version": "1.0.0",
        "schema_hash": "abc",
        "run": {
            "kind": "bulk",
            "scope": {"resources": ["works"], "sources": {"works": ["a.jsonl"]}},
        },
        "vertices": {
            "Work": {
                "identity": "natural",
                "key": ["id"],
                "files": [
                    {
                        "path": f"snapshots/{sid}/vertices/Work/part-00000.parquet",
                        "rows": 2,
                        "sha256": _SHA,
                    },
                    {
                        "path": "snapshots/20261201T090000Z-77c2/vertices/Work/part-00000.parquet",
                        "rows": 1,
                        "sha256": _SHA,
                    },
                ],
                "rows": 3,
                "columns": {"id": "string", "year": "int64", "_key": "string"},
            }
        },
        "edges": {
            "Work__cites__Work": {
                "source": "Work",
                "target": "Work",
                "relation": "cites",
                "source_key": ["_src_id"],
                "target_key": ["_dst_id"],
                "key": ["_src_id", "_dst_id"],
                "rows": 0,
                "columns": {"_src_id": "string", "_dst_id": "string"},
            }
        },
        "counts": {"staged": 5, "folded": 3, "rejected": 0},
    }
    data.update(overrides)
    return data


def test_snapshot_manifest_round_trips_through_yaml() -> None:
    manifest = SnapshotManifest.model_validate(_snapshot())
    text = manifest.dumps()
    assert SnapshotManifest.loads(text) == manifest
    assert yaml.safe_load(text)["format"] == "graflo-tables/2"
    assert len(manifest.files()) == 2


def test_a_rebuild_has_no_parent() -> None:
    manifest = SnapshotManifest.model_validate(_snapshot(parent=None))
    assert "parent" not in yaml.safe_load(manifest.dumps())


def test_store_manifest_holds_the_format_only() -> None:
    assert load_store_manifest(StoreManifest().to_yaml_str()) == StoreManifest()
    with pytest.raises(ValueError):
        load_store_manifest("format: graflo-tables/3\n")


@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        ({"parent": "20261203T000000Z-0000"}, "older"),
        ({"created_at": "2026-12-02T10:15:00"}, "time zone"),
        (
            {
                "edges": {
                    "wrong": {
                        "source": "A",
                        "target": "B",
                        "source_key": ["_src_id"],
                        "target_key": ["_dst_id"],
                        "key": ["_src_id", "_dst_id"],
                        "rows": 0,
                        "columns": {},
                    }
                }
            },
            "named",
        ),
        (
            {"vertices": {"V": {"identity": "natural", "rows": 1, "columns": {}}}},
            "rows",
        ),
        (
            {
                "vertices": {
                    "V": {
                        "identity": "natural",
                        "rows": 1,
                        "columns": {},
                        "files": [
                            {"path": "/abs/p.parquet", "rows": 1, "sha256": _SHA}
                        ],
                    }
                }
            },
            "relative",
        ),
        (
            {
                "vertices": {
                    "V": {"identity": "natural", "rows": 0, "columns": {"a": "json"}}
                }
            },
            "column type",
        ),
    ],
)
def test_an_inconsistent_snapshot_manifest_is_refused(
    overrides: dict, match: str
) -> None:
    with pytest.raises(ValueError, match=match):
        SnapshotManifest.model_validate(_snapshot(**overrides))


# -- column contract -----------------------------------------------------------


def _example_schemas() -> list[pathlib.Path]:
    """The shipped manifests that hold a schema; a bindings-only one has no tables."""
    return sorted(
        p
        for p in EXAMPLES_DIR.rglob("manifest*.yaml")
        if not p.name.startswith("generated-")
        and GraphManifest.from_config(yaml.safe_load(p.read_text())).graph_schema
        is not None
    )


@pytest.mark.parametrize("path", _example_schemas(), ids=lambda p: p.parent.name)
def test_the_contract_derives_for_every_shipped_manifest(path: pathlib.Path) -> None:
    schema = GraphManifest.from_config(
        yaml.safe_load(path.read_text())
    ).require_schema()
    # Deriving the contract changes nothing in the schema (no generated index).
    schema.db_profile.db_flavor = NEUTRAL_FLAVOR
    before = schema.to_dict()
    try:
        contract = tables_contract(schema)
    except ReservedPropertyError:
        return
    assert schema.to_dict() == before
    for table in [*contract.vertices.values(), *contract.edges.values()]:
        names = [c.name for c in table.columns]
        assert len(names) == len(set(names))
        assert names[-2:] == ["_key", "_hash"]


SCHEMA = Schema.model_validate(
    {
        "metadata": {"name": "tables", "version": "1.0.0"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "Person",
                        "properties": [
                            {"name": "pid", "type": "INT"},
                            "name",
                            {"name": "born", "type": "DATETIME"},
                        ],
                        "identity": ["pid"],
                    },
                    {
                        "name": "Org",
                        "properties": [
                            {"name": "country", "type": "STRING"},
                            {"name": "code", "type": "STRING"},
                        ],
                        "identity": ["country", "code"],
                    },
                    {
                        "name": "Note",
                        "properties": [{"name": "text", "type": "STRING"}],
                        "blank": True,
                    },
                ]
            },
            "edge_config": {
                "edges": [
                    {
                        "source": "Person",
                        "target": "Org",
                        "relation": "works_at",
                        "properties": [{"name": "role", "type": "STRING"}, "since"],
                        "identities": [["source", "target", "role"]],
                    },
                    {"source": "Person", "target": "Note", "relation": "wrote"},
                ]
            },
        },
    }
)


def test_vertex_tables_hold_identity_then_properties_then_reserved_columns() -> None:
    contract = tables_contract(SCHEMA)
    person = contract.vertices["Person"]
    assert [(c.name, c.type, c.role) for c in person.columns] == [
        ("pid", "int64", "identity"),
        ("name", None, "property"),
        ("born", "timestamp", "property"),
        ("_key", "string", "key"),
        ("_hash", "string", "hash"),
    ]
    note = contract.vertices["Note"]
    assert note.identity_mode == "blank"
    assert (note.columns[0].name, note.columns[0].type) == ("id", "string")


def test_edge_endpoint_columns_are_typed_like_the_endpoints_identity() -> None:
    edge = tables_contract(SCHEMA).edge(("Person", "Org", "works_at"))
    assert edge.name == "Person__works_at__Org"
    assert edge.identity == ["role"]
    assert [(c.name, c.type, c.role) for c in edge.columns] == [
        ("_src_pid", "int64", "source"),
        ("_dst_country", "string", "target"),
        ("_dst_code", "string", "target"),
        ("role", "string", "identity"),
        ("since", None, "property"),
        ("_key", "string", "key"),
        ("_hash", "string", "hash"),
    ]


def test_a_relation_read_from_the_data_has_its_own_table_with_the_templates_columns() -> (
    None
):
    schema = Schema.model_validate(
        {
            "metadata": {"name": "rel", "version": "1.0.0"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {"name": "C", "properties": ["name"], "identity": ["name"]}
                    ]
                },
                "edge_config": {
                    "edges": [{"source": "C", "target": "C", "properties": ["date"]}]
                },
            },
        }
    )
    contract = tables_contract(schema)
    acquires = contract.edge(("C", "C", "acquires"))
    assert acquires.name == "C__acquires__C"
    assert [c.name for c in acquires.columns] == [
        c.name for c in contract.edge(("C", "C", None)).columns
    ]
    with pytest.raises(KeyError):
        contract.edge(("C", "D", "x"))


@pytest.mark.parametrize("name", ["_key", "_hash", "_src_x", "_dst_x"])
def test_a_reserved_field_name_is_refused(name: str) -> None:
    schema = Schema.model_validate(
        {
            "metadata": {"name": "r", "version": "1.0.0"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {"name": "V", "properties": ["id", name], "identity": ["id"]}
                    ]
                },
                "edge_config": {"edges": []},
            },
        }
    )
    with pytest.raises(ReservedPropertyError, match=name):
        tables_contract(schema)


def test_pinned_types_become_declared_and_bind_the_contract() -> None:
    pinned = pin_types(
        SCHEMA,
        vertices={"Person": {"name": "string"}},
        edges={("Person", "Org", "works_at"): {"since": "list<int64>"}},
    )
    contract = tables_contract(pinned)
    assert {c.name: c.type for c in contract.vertices["Person"].columns}[
        "name"
    ] == "string"
    since = {
        c.name: c.type for c in contract.edge(("Person", "Org", "works_at")).columns
    }
    assert since["since"] == "list<int64>"
    # The original is untouched.
    assert {c.name: c.type for c in tables_contract(SCHEMA).vertices["Person"].columns}[
        "name"
    ] is None
    with pytest.raises(ValueError, match="already typed"):
        pin_types(pinned, vertices={"Person": {"name": "string"}}, edges={})
    with pytest.raises(ValueError, match="no property"):
        pin_types(SCHEMA, vertices={"Person": {"nope": "string"}}, edges={})


# -- keys and digests ----------------------------------------------------------


def test_keys_equal_the_keys_the_stager_folds_by(tmp_path: pathlib.Path) -> None:
    ctx = WriteContext.for_flavor(SCHEMA, NEUTRAL_FLAVOR)
    people = [{"pid": 1, "name": "a"}, {"pid": 2.0, "name": "b"}]
    orgs = [{"country": "fr", "code": "x"}]
    triples = [
        ({"pid": 1}, {"country": "fr", "code": "x"}, {"role": "cto", "since": 2020}),
        ({"pid": 2}, {"country": "fr", "code": "x"}, {}),
    ]
    Stager(SCHEMA, ctx, tmp_path).stage(
        GraphContainer(
            vertices={"Person": people, "Org": orgs},
            edges={("Person", "Org", "works_at"): triples},
        ),
        (0, 0, 0, 0),
    )
    staged: dict[str, list[str]] = {}
    for path in sorted((tmp_path / STAGE).rglob("*.jsonl.zst")):
        staged.setdefault(path.parent.name, []).extend(
            r["key"] for r in read_rows(path)
        )

    contract = tables_contract(SCHEMA)
    vertex_keys = [contract.vertices["Person"].key(d) for d in people]
    vertex_keys += [contract.vertices["Org"].key(d) for d in orgs]
    edge = contract.edge(("Person", "Org", "works_at"))
    edge_keys = [
        edge.key(
            {
                **{f"_src_{k}": v for k, v in s.items()},
                **{f"_dst_{k}": v for k, v in t.items()},
                **p,
            }
        )
        for s, t, p in triples
    ]
    assert sorted(k for keys in staged.values() for k in keys) == sorted(
        vertex_keys + edge_keys
    )


_COLUMNS = {
    "pid": "int64",
    "name": "string",
    "nick": "string",
    "born": "timestamp",
    "score": "double",
    "ratio": "double",
    "tags": "list<int64>",
}


def test_the_row_digest_ignores_nulls_order_and_reserved_columns() -> None:
    row = {"pid": 1, "name": "a", "born": dt.datetime(2026, 1, 1, tzinfo=dt.UTC)}
    same = {"born": row["born"], "nick": None, "name": "a", "pid": 1, "_key": "k"}
    assert row_hash(row, _COLUMNS) == row_hash(same, _COLUMNS)
    assert row_hash({**row, "_src_pid": 9}, _COLUMNS) == row_hash(row, _COLUMNS)
    assert row_hash({"pid": 1}, _COLUMNS) != row_hash({"pid": 2}, _COLUMNS)
    assert len(row_hash(row, _COLUMNS)) == 64


def test_the_row_digest_is_taken_over_values_as_their_column_stores_them() -> None:
    """A row hashes alike before writing and as read back from Parquet."""
    paris = dt.timezone(dt.timedelta(hours=1))
    written = {
        "name": UUID(int=1),
        "born": dt.datetime(2026, 1, 1, 1, tzinfo=paris),
        "score": 2,
        "ratio": 0.1,
        "tags": (1, 2.0),
    }
    read_back = {
        "name": str(UUID(int=1)),
        "born": dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        "score": 2.0,
        "ratio": 0.1,
        "tags": [1, 2],
    }
    assert row_hash(written, _COLUMNS) == row_hash(read_back, _COLUMNS)


@pytest.mark.parametrize(
    "row", [{"other": 1}, {"pid": 1.5}, {"pid": True}, {"born": "2026"}, {"tags": 1}]
)
def test_a_row_that_does_not_fit_its_columns_has_no_digest(row: dict) -> None:
    with pytest.raises(ValueError):
        row_hash(row, _COLUMNS)


# -- stored values (staging for a version) -------------------------------------


@pytest.mark.parametrize(
    ("field", "value", "stored"),
    [
        (Property(name="n", type=PropertyType.INT), "12", 12),
        (Property(name="s", type=PropertyType.STRING), "  ada ", "ada"),
        (Property(name="s", type=PropertyType.STRING), "", None),
        (Property(name="u", type=PropertyType.UUID), UUID(int=1), str(UUID(int=1))),
        (
            Property(name="t", type=PropertyType.DATETIME),
            "2024-05-01T10:00:00+02:00",
            dt.datetime(2024, 5, 1, 8, tzinfo=dt.UTC),
        ),
        (
            Property(name="l", type=PropertyType.LIST, item_type=PropertyType.INT),
            [],
            [],
        ),
        (Property(name="x"), "anything", "anything"),
    ],
)
def test_a_value_is_stored_as_its_column_holds_it(
    field: Property, value: Any, stored: Any
) -> None:
    assert stored_value(value, field) == stored


@pytest.mark.parametrize(
    ("field", "value"),
    [
        (Property(name="n", type=PropertyType.INT), "twelve"),
        (Property(name="t", type=PropertyType.DATETIME), "2020"),
    ],
)
def test_a_value_that_does_not_fit_is_refused(field: Property, value: Any) -> None:
    with pytest.raises(ValueError):
        stored_value(value, field)


def test_a_field_a_later_graflo_adds_is_ignored_on_reading() -> None:
    data = _snapshot()
    data["added_later"] = {"anything": 1}
    data["vertices"]["Work"]["added_later"] = True

    assert SnapshotManifest.model_validate(data) == SnapshotManifest.model_validate(
        _snapshot()
    )


def test_a_newer_format_is_refused_naming_it() -> None:
    with pytest.raises(ValueError, match="graflo-tables/3, which this GraFlo does not"):
        SnapshotManifest.model_validate(_snapshot(format="graflo-tables/3"))


def test_a_format_1_snapshot_is_read() -> None:
    manifest = SnapshotManifest.model_validate(_snapshot(format="graflo-tables/1"))
    assert manifest.format == "graflo-tables/1"
    assert manifest.aggregates == {}
