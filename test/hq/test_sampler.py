"""Resource sampling and profiling.

Covers the substrate shared by algorithmic and agentic schema inference: samples
stay pure JSON, connector provenance survives, and nesting is described by path
rather than flattened away at the boundary.
"""

import gzip
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

from graflo.architecture.contract.bindings import Bindings
from graflo.architecture.onto_sample import (
    ForeignKeyHint,
    ResourceSample,
    SourceSample,
    infer_field_type,
    iter_paths,
    profile_sample,
    profile_source,
)
from graflo.architecture.schema.vertex import PropertyType
from graflo.connections.provider import (
    EmptyConnectionProvider,
    InMemoryConnectionProvider,
)
from graflo.connections.sources import FilesConnConfig
from graflo.hq.discovery import discover
from graflo.hq.sampler import ResourceSampler, _jsonable

SOURCE_DIR = Path(__file__).parent.parent / "data" / "sample-source"


def sample_directory(
    sampler: ResourceSampler, root: Path, names: list[str] | None = None
) -> SourceSample:
    """Every readable file under *root*, sampled through a files connection."""
    files = FilesConnConfig(root=str(root))
    return sampler.sample_bindings(
        discover(files).bindings("src", names),
        connection_provider=InMemoryConnectionProvider({"src": files}),
        source_name=root.name,
    )


def sample_one(sampler: ResourceSampler, path: Path) -> ResourceSample:
    return sample_directory(sampler, path.parent, [path.stem]).samples[0]


@pytest.fixture
def sampler() -> ResourceSampler:
    return ResourceSampler(max_docs=10)


@pytest.fixture
def file_sample(sampler: ResourceSampler) -> SourceSample:
    return sample_directory(sampler, SOURCE_DIR, ["customers", "orders", "api_orders"])


# ----------------------------------------------------------------------
# Sampling
# ----------------------------------------------------------------------


def test_sample_files_records_connector_provenance(file_sample):
    """Every sample must know which connector produced it -- that relation is
    what later becomes a resource_connector binding."""
    assert file_sample.source_name == "sample-source"
    for sample in file_sample.samples:
        assert sample.connector, f"{sample.resource_name} lost its connector"
        assert sample.connector == sample.resource_name


def test_a_text_file_is_not_taken_for_a_table():
    """Discovery goes by extension, and ``.txt`` does not say a file is a table."""
    names = {r.name for r in discover(FilesConnConfig(root=str(SOURCE_DIR))).resources}
    assert names == {"customers", "orders", "api_orders"}


def test_sample_files_keeps_documents_verbatim(file_sample):
    """Tabular rows arrive as flat dicts, nested documents keep their structure."""
    customers = file_sample.get("customers")
    assert customers is not None
    assert customers.docs[0]["email"] == "alice@example.com"

    api = file_sample.get("api_orders")
    assert api is not None
    assert api.docs[0]["customer"] == {"id": "c1", "city": "Berlin"}
    assert api.docs[0]["items"][0]["sku"] == "A-1"
    assert api.docs[0]["tags"] == ["priority", "gift"]


def test_samples_by_resource_matches_inferencer_input_shape(file_sample):
    """dict[str, list[dict]] is what cross-resource identity inference consumes."""
    by_resource = file_sample.samples_by_resource
    assert set(by_resource) == {"customers", "orders", "api_orders"}
    assert all(
        isinstance(docs, list) and all(isinstance(doc, dict) for doc in docs)
        for docs in by_resource.values()
    )


def test_max_docs_caps_and_marks_truncated():
    sampler = ResourceSampler(max_docs=2)
    sample = sample_one(sampler, SOURCE_DIR / "orders.csv")
    assert len(sample.docs) == 2
    assert sample.truncated is True


def test_max_docs_below_one_is_rejected():
    with pytest.raises(ValueError, match="at least 1"):
        ResourceSampler(max_docs=0)


def test_sample_single_file_directly(sampler):
    sample = sample_one(sampler, SOURCE_DIR / "customers.csv")
    assert sample.resource_name == "customers"
    assert len(sample.docs) == 3
    assert sample.truncated is False


def test_sample_files_rejects_directory_without_data(tmp_path, sampler):
    (tmp_path / "readme.md").write_text("nothing here")
    with pytest.raises(ValueError, match="the bindings map no resources"):
        sample_directory(sampler, tmp_path)


def test_source_sample_requires_at_least_one_resource():
    with pytest.raises(ValueError):
        SourceSample(source_name="empty", samples=[])


# ----------------------------------------------------------------------
# JSON coercion
# ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "value,expected",
    [
        (datetime(2026, 7, 30, 12, 0), "2026-07-30T12:00:00"),
        (Decimal("9.50"), 9.5),
        (None, None),
        (True, True),
        (7, 7),
        ("plain", "plain"),
    ],
)
def test_jsonable_coerces_database_types(value, expected):
    """DB and columnar readers hand back types json.dumps cannot serialise."""
    coerced, _ = _jsonable(value, max_cell_chars=64)
    assert coerced == expected


def test_jsonable_clips_long_values_and_reports_it():
    coerced, clipped = _jsonable("x" * 100, max_cell_chars=10)
    assert coerced == "x" * 10
    assert clipped is True


def test_jsonable_recurses_into_containers():
    coerced, _ = _jsonable(
        {"when": datetime(2026, 1, 1), "amounts": [Decimal("1.5")]}, max_cell_chars=64
    )
    assert coerced == {"when": "2026-01-01T00:00:00", "amounts": [1.5]}


def test_jsonable_summarises_binary():
    coerced, clipped = _jsonable(b"\x00\x01\x02", max_cell_chars=64)
    assert coerced == "<3 bytes>"
    assert clipped is True


# ----------------------------------------------------------------------
# Path walking and type inference
# ----------------------------------------------------------------------


def test_iter_paths_describes_nesting_by_path():
    doc = {
        "id": 1,
        "customer": {"id": "c1", "address": {"city": "Berlin"}},
        "items": [{"sku": "A"}, {"sku": "B"}],
        "tags": ["x"],
    }
    paths = {path for path, _depth, _value in iter_paths(doc)}
    assert paths == {
        "id",
        "customer.id",
        "customer.address.city",
        "items[].sku",
        "tags",
    }


def test_iter_paths_reports_depth():
    doc = {"a": 1, "b": {"c": {"d": 2}}}
    depths = {path: depth for path, depth, _value in iter_paths(doc)}
    assert depths == {"a": 0, "b.c.d": 2}


@pytest.mark.parametrize(
    "values,expected",
    [
        ([True, False], PropertyType.BOOL),
        ([1, 2, 3], PropertyType.INT),
        ([1.5, 2], PropertyType.FLOAT),
        (["a", "b"], PropertyType.STRING),
        ([datetime(2026, 1, 1)], PropertyType.DATETIME),
        (["2026-07-30", "2026-07-31"], PropertyType.DATETIME),
        (["4f8c1d2e-1111-4222-8333-abcdefabcdef"], PropertyType.UUID),
        ([None, None], PropertyType.STRING),
    ],
)
def test_infer_field_type(values, expected):
    field_type, _item_type = infer_field_type(values)
    assert field_type == expected


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        ([2**63 - 1, -(2**63)], PropertyType.INT),
        ([0, 2**63], PropertyType.UINT),
        ([-1, 2**63], PropertyType.STRING),
        ([2**64], PropertyType.STRING),
    ],
)
def test_an_integer_gets_a_type_that_holds_it(values, expected):
    assert infer_field_type(values) == (expected, None)


def test_infer_field_type_lists_carry_item_type():
    field_type, item_type = infer_field_type([["a", "b"], ["c"]])
    assert field_type == PropertyType.LIST
    assert item_type == PropertyType.STRING


# ----------------------------------------------------------------------
# Profiling
# ----------------------------------------------------------------------


def test_profile_sample_types_tabular_columns(sampler):
    profile = profile_sample(sample_one(sampler, SOURCE_DIR / "orders.csv"))
    assert profile.max_depth == 0
    assert profile.nested is False
    types = {field.path: field.type for field in profile.fields}
    assert types["id"] == PropertyType.STRING
    assert types["customer_id"] == PropertyType.STRING


def test_profile_sample_describes_nesting(sampler):
    """Nesting depth is the signal an ingestion model needs descend steps."""
    profile = profile_sample(sample_one(sampler, SOURCE_DIR / "api_orders.json"))
    assert profile.nested is True
    assert profile.max_depth == 1
    assert "items[].sku" in profile.field_paths
    assert "customer.city" in profile.field_paths


def test_profile_sample_tracks_nulls_and_cardinality(sampler):
    profile = profile_sample(sample_one(sampler, SOURCE_DIR / "api_orders.json"))
    fields = {field.path: field for field in profile.fields}
    assert fields["customer.city"].null_count == 1
    assert fields["order_id"].unique is True
    assert fields["items[].sku"].present == 3


def test_profile_sample_types_scalar_lists(sampler):
    profile = profile_sample(sample_one(sampler, SOURCE_DIR / "api_orders.json"))
    tags = next(field for field in profile.fields if field.path == "tags")
    assert tags.type == PropertyType.LIST
    assert tags.item_type == PropertyType.STRING


def test_profile_carries_declared_keys_not_guesses():
    """Declared PK/FK are ground truth for edge inference."""
    sample = ResourceSample(
        resource_name="orders",
        connector="orders",
        docs=[{"id": "o1", "customer_id": "c1"}],
        primary_key=["id"],
        foreign_keys=[
            ForeignKeyHint(
                field="customer_id",
                references_resource="customers",
                references_field="id",
            )
        ],
    )
    profile = profile_sample(sample)
    assert profile.primary_key == ["id"]
    assert profile.foreign_keys[0].references_resource == "customers"


def test_profile_max_paths_caps_and_marks_truncated():
    sample = ResourceSample(
        resource_name="wide",
        docs=[{f"col_{i}": i for i in range(50)}],
    )
    profile = profile_sample(sample, max_paths=10)
    assert len(profile.fields) == 10
    assert profile.truncated is True


def test_flat_docs_makes_nested_sources_eligible_for_identity_inference(sampler):
    """Identity inference operates on flat records; this is the bridge."""
    sample = sample_one(sampler, SOURCE_DIR / "api_orders.json")
    profile = profile_sample(sample)
    flat = profile.flat_docs(sample.docs)
    assert flat[0]["customer.id"] == "c1"
    assert flat[0]["items[].sku"] == "A-1"
    assert all(not isinstance(value, dict) for value in flat[0].values())


def test_profile_source_covers_every_resource(file_sample):
    profiles = profile_source(file_sample)
    assert {profile.resource_name for profile in profiles} == {
        "customers",
        "orders",
        "api_orders",
    }
    assert all(profile.connector for profile in profiles)


# ----------------------------------------------------------------------
# Serialization
# ----------------------------------------------------------------------


def test_source_sample_round_trips_through_json(file_sample):
    """The sample crosses an HTTP boundary, so it must survive model_dump/validate
    with nested documents intact."""
    payload = file_sample.model_dump(mode="json")
    restored = SourceSample.model_validate(payload)
    assert restored.samples_by_resource == file_sample.samples_by_resource
    api = restored.get("api_orders")
    assert api is not None
    assert api.docs[0]["items"][0]["sku"] == "A-1"


# ----------------------------------------------------------------------
# Bindings: each connector samples through its own connection
# ----------------------------------------------------------------------


def _table_bindings():
    from graflo.architecture.contract.bindings import Bindings, TableConnector

    users = TableConnector(table_name="users", schema_name="public", name="users_c")
    orders = TableConnector(table_name="orders", schema_name="public", name="orders_c")
    return Bindings(
        connectors=[users, orders],
        resource_connector=[
            {"resource": "users", "connector": "users_c"},
            {"resource": "orders", "connector": "orders_c"},
        ],
        connector_connection=[
            {"connector": "users_c", "conn_proxy": "crm"},
            {"connector": "orders_c", "conn_proxy": "shop"},
        ],
    )


def _pg(database: str):
    from graflo.connections.onto import PostgresConfig

    return PostgresConfig(
        uri="postgresql://localhost:5432/" + database,
        username="u",
        password="p",
        database=database,
        schema_name="public",
    )


def test_bindings_sample_each_table_through_its_own_connection(
    sampler: ResourceSampler, monkeypatch
) -> None:
    """Sampling a bindings source used to resolve no connection at all, so every
    table connector was skipped with a log line and only files survived."""
    from graflo.connections.provider import (
        InMemoryConnectionProvider,
    )

    bindings = _table_bindings()
    provider = InMemoryConnectionProvider()
    for proxy in ("crm", "shop"):
        provider.register(proxy, _pg(proxy))

    seen: dict[str, str | None] = {}

    def _fake(connector, *, resource_name, bindings, connection_provider, manifest):
        proxy = bindings.get_conn_proxy_for_connector(connector)
        seen[resource_name] = connection_provider.get_config(proxy).database
        return ResourceSample(
            resource_name=resource_name, connector=connector.name, docs=[{"id": 1}]
        )

    monkeypatch.setattr(sampler, "sample_connector", _fake)
    sample = sampler.sample_bindings(bindings, connection_provider=provider)
    assert seen == {"users": "crm", "orders": "shop"}
    assert {s.resource_name for s in sample.samples} == {"users", "orders"}


def test_bindings_with_no_connection_say_why_nothing_was_sampled(
    sampler: ResourceSampler,
) -> None:
    with pytest.raises(ValueError, match=r"users: no connection configuration"):
        sampler.sample_bindings(
            _table_bindings(), connection_provider=EmptyConnectionProvider()
        )


def test_a_file_sample_claims_no_description(sampler: ResourceSampler) -> None:
    """A description is what the source says; a file says nothing about itself."""
    assert sample_one(sampler, SOURCE_DIR / "customers.csv").description is None


class _DeclaringPostgres:
    """Answers a table connector's sampling as a commented, keyed table would."""

    def __init__(self, config) -> None:
        self.config = config

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> None:
        return None

    def get_tables(self, schema_name=None):
        return [
            {"table_name": "users", "description": ""},
            {"table_name": "orders", "description": "What customers bought"},
        ]

    def get_table_columns(self, table_name, schema_name=None):
        return [
            {"name": "id", "description": ""},
            {"name": "total", "description": "Gross, in cents"},
        ]

    def get_primary_keys(self, table_name, schema_name=None):
        return ["id"]

    def get_foreign_keys(self, table_name, schema_name=None):
        return [
            {
                "column": "user_id",
                "references_table": "users",
                "references_column": "id",
            }
        ]

    def get_table_row_count_estimate(self, table_name, schema_name=None):
        return 1200


def _sqlite_tables(monkeypatch, path: Path, **tables: list[dict]) -> None:
    """Serve *tables* from a sqlite file wherever a Postgres table is read."""
    import sqlite3

    from graflo.connections.onto import PostgresConfig
    from graflo.db.postgres import conn as pg_conn

    with sqlite3.connect(path) as db:
        for name, rows in tables.items():
            columns = list(rows[0])
            db.execute(f"CREATE TABLE {name} ({', '.join(columns)})")
            db.executemany(
                f"INSERT INTO {name} VALUES ({', '.join('?' for _ in columns)})",
                [tuple(row.values()) for row in rows],
            )
    monkeypatch.setattr(pg_conn, "PostgresConnection", _DeclaringPostgres)
    monkeypatch.setattr(
        PostgresConfig,
        "to_sqlalchemy_connection_string",
        lambda self: f"sqlite:///{path}",
    )


def _sample_table(connector, resource: str, **kw) -> ResourceSample:
    return ResourceSampler(max_docs=kw.pop("max_docs", 10)).sample_connector(
        connector,
        resource_name=resource,
        bindings=Bindings(
            connectors=[connector],
            resource_connector=[{"resource": resource, "connector": connector.name}],
            connector_connection=[{"connector": connector.name, "conn_proxy": "shop"}],
        ),
        connection_provider=InMemoryConnectionProvider({"shop": _pg("shop")}),
        **kw,
    )


def test_a_table_connector_carries_what_the_table_declares(
    monkeypatch, tmp_path: Path
) -> None:
    from graflo.architecture.contract.bindings import TableConnector

    _sqlite_tables(
        monkeypatch,
        tmp_path / "shop.db",
        orders=[{"id": 1, "user_id": 7, "total": 9.5}],
    )
    connector = TableConnector(table_name="orders", schema_name="main", name="orders_c")
    sample = _sample_table(connector, "orders")
    assert sample.docs == [{"id": 1, "user_id": 7, "total": 9.5}]
    assert sample.description == "What customers bought"
    assert sample.field_descriptions == {"total": "Gross, in cents"}
    assert sample.primary_key == ["id"]
    assert sample.foreign_keys == [
        ForeignKeyHint(
            field="user_id", references_resource="users", references_field="id"
        )
    ]
    assert sample.total_estimate == 1200


_ITEMS = [
    {"id": i, "kind": kind}
    for i, kind in [
        (6, "mch"),
        (1, "sen"),
        (4, "mch"),
        (2, "ln"),
        (5, "ln"),
        (3, "mch"),
    ]
]


def _items_manifest(*pipeline: dict, strict_references: bool = True):
    from graflo.architecture.contract.manifest import GraphManifest

    manifest = GraphManifest.model_validate(
        {
            "schema": {
                "metadata": {"name": "kg"},
                "core_schema": {
                    "vertex_config": {
                        "vertices": [
                            {"name": name, "properties": ["id"], "identity": ["id"]}
                            for name in ("machine", "sensor", "line")
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [{"name": "items", "pipeline": list(pipeline)}]
            },
        }
    )
    manifest.finish_init(strict_references=strict_references)
    return manifest


def test_a_table_sample_reads_the_connector_query(monkeypatch, tmp_path: Path) -> None:
    from graflo.architecture.contract.bindings import TableConnector
    from graflo.filter.onto import ComparisonOperator, FilterExpression

    _sqlite_tables(monkeypatch, tmp_path / "shop.db", items=_ITEMS)
    connector = TableConnector(
        name="items",
        table_name="items",
        schema_name="main",
        filters=[
            FilterExpression(
                kind="leaf",
                property="id",
                cmp_operator=ComparisonOperator.GT,
                value=[2],
            )
        ],
    )

    sample = _sample_table(connector, "items", max_docs=3)

    assert [doc["id"] for doc in sample.docs] == [3, 4, 5]
    assert sample.truncated is True


def test_a_table_sample_with_a_manifest_reads_only_routed_rows(
    monkeypatch, tmp_path: Path
) -> None:
    from graflo.architecture.contract.bindings import TableConnector

    _sqlite_tables(monkeypatch, tmp_path / "shop.db", items=_ITEMS)
    connector = TableConnector(name="items", table_name="items", schema_name="main")
    router = {
        "vertex_router": {
            "type_field": "kind",
            "type_map": {"mch": "machine"},
            "type_map_only": True,
        }
    }

    sample = _sample_table(connector, "items", manifest=_items_manifest(router))

    assert sample.docs == [
        {"id": 3, "kind": "mch"},
        {"id": 4, "kind": "mch"},
        {"id": 6, "kind": "mch"},
    ]
    assert sample.truncated is False
    assert connector.joins == []


def test_a_table_sample_of_a_resource_routing_nothing_is_empty(
    monkeypatch, tmp_path: Path
) -> None:
    from graflo.architecture.contract.bindings import TableConnector

    _sqlite_tables(monkeypatch, tmp_path / "shop.db", items=_ITEMS)
    connector = TableConnector(name="items", table_name="items", schema_name="main")
    router = {
        "vertex_router": {
            "type_field": "kind",
            "type_map": {"valve": "valve"},
            "type_map_only": True,
        }
    }

    # 'valve' is deliberately undeclared: the router then routes nothing.
    manifest = _items_manifest(router, strict_references=False)
    sample = _sample_table(connector, "items", manifest=manifest)

    assert sample.docs == []


def _api_provider(base_url: str):
    from graflo.connections.provider import InMemoryConnectionProvider
    from graflo.connections.sources import RestApiConnConfig

    return InMemoryConnectionProvider({"tracker": RestApiConnConfig(base_url=base_url)})


def test_an_api_connector_is_sampled_through_its_connection() -> None:
    from graflo.architecture.contract.bindings import APIConnector, Bindings
    from test.sources.test_api_source import _Server

    issues = [{"key": f"SUP-{i}", "fields": {"summary": f"s{i}"}} for i in range(5)]
    server = _Server(lambda query, call: (200, {}, {"issues": issues}))
    server.start()
    try:
        base = server.url.rsplit("/", 1)[0]
        connector = APIConnector(
            name="issues",
            path="/items",
            pagination={"response": {"records_path": "issues"}},
        )
        bindings = Bindings(
            connectors=[connector],
            connector_connection=[{"connector": "issues", "conn_proxy": "tracker"}],
        )
        sample = ResourceSampler(max_docs=3).sample_connector(
            connector,
            resource_name="issues",
            connection_provider=_api_provider(base),
            bindings=bindings,
        )
    finally:
        server.stop()
    assert [doc["key"] for doc in sample.docs] == ["SUP-0", "SUP-1", "SUP-2"]
    assert sample.truncated is True
    assert sample.connector == "issues"


def test_an_api_connector_without_a_connection_says_so() -> None:
    from graflo.architecture.contract.bindings import APIConnector

    connector = APIConnector(name="issues", path="/items")
    with pytest.raises(ValueError, match="REST API connection"):
        ResourceSampler().sample_connector(
            connector,
            resource_name="issues",
            bindings=Bindings(connectors=[connector]),
            connection_provider=EmptyConnectionProvider(),
        )


def test_a_push_connector_cannot_be_sampled() -> None:
    from graflo.architecture.contract.bindings import PushConnector

    connector = PushConnector(kind="push", name="groundings")
    with pytest.raises(ValueError, match="pushed, not fetched"):
        ResourceSampler().sample_connector(
            connector,
            resource_name="provenance",
            bindings=Bindings(connectors=[connector]),
            connection_provider=EmptyConnectionProvider(),
        )


def test_a_file_connector_declares_the_format_a_name_does_not_show(
    sampler: ResourceSampler, tmp_path: Path
) -> None:
    from graflo.architecture.contract.bindings import FileConnector

    chunk = tmp_path / "a" / "chunk_0.gz"
    chunk.parent.mkdir()
    chunk.write_bytes(gzip.compress(b'{"id": "e1"}\n'))

    connector = FileConnector(
        regex=r"^chunk_\d+\.gz$",
        sub_path=tmp_path,
        recursive=True,
        file_type="jsonl",
        name="events_c",
    )
    sample = sampler.sample_connector(
        connector,
        resource_name="events",
        bindings=Bindings(connectors=[connector]),
        connection_provider=EmptyConnectionProvider(),
    )

    assert sample.connector == "events_c"
    assert sample.docs == [{"id": "e1"}]
