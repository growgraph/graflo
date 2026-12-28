"""A graph-tables store as a database: runs, versions, reads and the store's namespace."""

from __future__ import annotations

from pathlib import Path

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.graph_types.enums import EdgeDirection
from graflo.architecture.schema import CoreSchema, GraphMetadata, Schema
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    Vertex,
    VertexConfig,
)
from graflo.architecture.tables.manifest import RunScope
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.connections.kinds import Role, roles
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.db.conn import NamespaceNotFoundError, SchemaExistsError
from graflo.db.graph_tables.connection import GraphTablesConnection
from graflo.db.manager import ConnectionManager, write_run
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.tables.runs import RunDroppedError
from graflo.hq.tables.store import TablesStore
from graflo.onto import AggregationType, DBType
from test.tables_seed import seed

KNOWS = ("person", "person", "knows")


def _schema() -> Schema:
    schema = Schema(
        metadata=GraphMetadata(name="demo"),
        core_schema=CoreSchema(
            vertex_config=VertexConfig(
                vertices=[
                    Vertex(
                        name="person",
                        properties=[Property(name="id"), Property(name="name")],
                        identity=["id"],
                    )
                ]
            ),
            edge_config=EdgeConfig(
                edges=[
                    Edge(
                        source="person",
                        target="person",
                        relation="knows",
                        properties=[Property(name="since")],
                    )
                ]
            ),
        ),
    )
    schema.finish_init()
    return schema


def _ids(conf: GraphTablesConfig) -> set[str]:
    with ConnectionManager(connection_config=conf) as conn:
        return {str(doc["id"]) for doc in conn.fetch_all_docs("person")}


@pytest.fixture
def conf(tmp_path: Path) -> GraphTablesConfig:
    """A store holding one empty version under :func:`_schema`."""
    conf = GraphTablesConfig(root=tmp_path / "store")
    with ConnectionManager(connection_config=conf) as conn:
        conn.init_db(_schema())
    return conf


def test_a_store_is_a_target_and_never_a_source() -> None:
    conf = GraphTablesConfig(root=Path("store"))

    assert conf.connection_type == DBType.GRAPH_TABLES
    assert roles(conf) == {Role.TARGET}
    assert DBType.GRAPH_TABLES in ConnectionManager.graph_export_flavors()


class TestRuns:
    def test_writes_outside_a_run_are_one_version_when_the_connection_closes(
        self, conf: GraphTablesConfig
    ) -> None:
        store = TablesStore(conf.root)
        (defined,) = store.versions()
        with ConnectionManager(connection_config=conf) as conn:
            conn.upsert_docs_batch([{"id": "1", "name": "Ann"}], "person", ["id"])
            conn.insert_edges_batch(
                [[{"id": "1"}, {"id": "2"}, {}]],
                *KNOWS,
                match_keys_source=("id",),
                match_keys_target=("id",),
            )
            conn.upsert_docs_batch([{"id": "2", "name": "Bob"}], "person", ["id"])
            assert store.versions() == [defined]

        *_, parent, written = store.versions()
        assert parent == defined
        assert store.snapshot(written).parent == defined
        with ConnectionManager(connection_config=conf) as conn:
            assert conn.fetch_all_edges(*KNOWS)[0][0]["id"] == "1"
        assert _ids(conf) == {"1", "2"}

    def test_a_run_reads_its_own_writes_before_they_are_a_version(
        self, conf: GraphTablesConfig
    ) -> None:
        with ConnectionManager(connection_config=conf) as conn:
            conn.upsert_docs_batch([{"id": "1", "name": "Ann"}], "person", ["id"])
            conn.upsert_docs_batch([{"id": "1", "name": "Anna"}], "person", ["id"])

            assert conn.fetch_all_docs("person") == [{"id": "1", "name": "Anna"}]

    def test_connections_in_one_run_write_one_version(
        self, conf: GraphTablesConfig
    ) -> None:
        store = TablesStore(conf.root)
        before = len(store.versions())
        with write_run(conf, _schema()):
            with ConnectionManager(connection_config=conf) as a:
                a.upsert_docs_batch([{"id": "1"}], "person", ["id"])
            with ConnectionManager(connection_config=conf) as b:
                b.upsert_docs_batch([{"id": "2"}], "person", ["id"])
                assert {d["id"] for d in b.fetch_all_docs("person")} == {"1", "2"}

        assert len(store.versions()) == before + 1
        assert _ids(conf) == {"1", "2"}

    def test_a_run_that_writes_nothing_leaves_the_version_it_started_from(
        self, conf: GraphTablesConfig
    ) -> None:
        store = TablesStore(conf.root)
        before = store.versions()
        with ConnectionManager(connection_config=conf) as conn:
            conn.begin_run(_schema())
            assert conn.fetch_all_docs("person") == []
            assert conn.checkpoint_run() == before[-1]
            assert conn.end_run(commit=True) == before[-1]
        assert store.versions() == before

    def test_a_checkpoint_after_nothing_new_writes_no_second_version(
        self, conf: GraphTablesConfig
    ) -> None:
        store = TablesStore(conf.root)
        before = len(store.versions())
        with write_run(conf, _schema()) as conn:
            conn.upsert_docs_batch([{"id": "1"}], "person", ["id"])
            first = conn.checkpoint_run()
            assert conn.checkpoint_run() == first
            conn.upsert_docs_batch([{"id": "2"}], "person", ["id"])
        assert len(store.versions()) == before + 2
        assert _ids(conf) == {"1", "2"}

    def test_a_run_that_only_deletes_writes_a_version(
        self, conf: GraphTablesConfig
    ) -> None:
        with write_run(conf, _schema()) as conn:
            conn.upsert_docs_batch([{"id": "1"}], "person", ["id"])
        store = TablesStore(conf.root)
        before = len(store.versions())
        with write_run(conf, _schema()) as conn:
            conn.delete_vertices("person", [{"id": "1"}], ["id"])
        assert len(store.versions()) == before + 1
        assert _ids(conf) == set()

    def test_a_rebuild_that_writes_nothing_is_an_empty_version(
        self, conf: GraphTablesConfig
    ) -> None:
        with write_run(conf, _schema()) as conn:
            conn.upsert_docs_batch([{"id": "1"}], "person", ["id"])
        with write_run(conf, _schema(), rebuild=True):
            pass
        assert _ids(conf) == set()

    def test_a_failed_run_writes_no_version(self, conf: GraphTablesConfig) -> None:
        store = TablesStore(conf.root)
        before = store.versions()
        with (
            pytest.raises(RuntimeError, match="boom"),
            write_run(conf, _schema()) as db,
        ):
            db.upsert_docs_batch([{"id": "1"}], "person", ["id"])
            raise RuntimeError("boom")

        assert store.versions() == before
        assert _ids(conf) == set()

    def test_a_run_dropped_for_a_nested_failure_says_so(
        self, conf: GraphTablesConfig
    ) -> None:
        """A caught nested failure still drops the run: its block must not end quietly."""
        store = TablesStore(conf.root)
        before = store.versions()
        with (
            pytest.raises(RunDroppedError, match="a nested run on it failed"),
            write_run(conf, _schema()) as db,
        ):
            db.upsert_docs_batch([{"id": "1"}], "person", ["id"])
            with (
                pytest.raises(RuntimeError, match="boom"),
                write_run(conf, _schema()),
            ):
                raise RuntimeError("boom")

        assert store.versions() == before
        with write_run(conf, _schema()) as db:
            db.upsert_docs_batch([{"id": "2"}], "person", ["id"])
        assert _ids(conf) == {"2"}

    def test_a_nested_failure_that_goes_on_is_raised_as_it_is(
        self, conf: GraphTablesConfig
    ) -> None:
        with (
            pytest.raises(RuntimeError, match="boom"),
            write_run(conf, _schema()),
            write_run(conf, _schema()),
        ):
            raise RuntimeError("boom")

    def test_a_checkpoint_commits_nothing_of_a_run_that_failed(
        self, conf: GraphTablesConfig
    ) -> None:
        store = TablesStore(conf.root)
        before = store.versions()
        with (
            pytest.raises(RunDroppedError, match="a nested run on it failed"),
            write_run(conf, _schema()) as db,
        ):
            with pytest.raises(RuntimeError, match="boom"), write_run(conf, _schema()):
                db.upsert_docs_batch([{"id": "1"}], "person", ["id"])
                raise RuntimeError("boom")
            db.checkpoint_run()

        assert store.versions() == before

    def test_writes_outside_a_run_are_dropped_when_their_block_raises(
        self, conf: GraphTablesConfig
    ) -> None:
        store = TablesStore(conf.root)
        before = store.versions()
        with (
            pytest.raises(RuntimeError, match="boom"),
            ConnectionManager(connection_config=conf) as db,
        ):
            db.upsert_docs_batch([{"id": "1"}], "person", ["id"])
            raise RuntimeError("boom")

        assert store.versions() == before
        with ConnectionManager(connection_config=conf) as db:
            db.upsert_docs_batch([{"id": "2"}], "person", ["id"])
        assert _ids(conf) == {"2"}

    def test_a_bulk_load_does_not_start_while_another_run_is_open(
        self, conf: GraphTablesConfig
    ) -> None:
        from graflo.connections.bulk import BulkConfig

        with write_run(conf, _schema()) as db:
            db.upsert_docs_batch([{"id": "1"}], "person", ["id"])
            with (
                ConnectionManager(connection_config=conf) as other,
                pytest.raises(ValueError, match="a run is open"),
            ):
                other.bulk_begin(_schema(), BulkConfig())
        assert _ids(conf) == {"1"}

    def test_a_run_joining_an_open_one_asks_for_nothing_it_does_not_give(
        self, conf: GraphTablesConfig
    ) -> None:
        other = _schema()
        other.core_schema.vertex_config.vertices[0].properties.append(
            Property(name="extra")
        )
        other.finish_init()
        with write_run(conf, _schema()) as db:
            db.upsert_docs_batch([{"id": "1"}], "person", ["id"])
            with (
                pytest.raises(ValueError, match="a rebuild cannot join"),
                write_run(conf, _schema(), rebuild=True),
            ):
                pass
            with (
                pytest.raises(ValueError, match="under another schema"),
                write_run(conf, other),
            ):
                pass
        assert _ids(conf) == {"1"}

    def test_runs_joining_one_widen_its_scope(self, conf: GraphTablesConfig) -> None:
        """A run that ingests one resource, then another, covers both."""
        store = TablesStore(conf.root)
        first = RunScope(resources=["people"], sources={"people": ["memory"]})
        second = RunScope(
            resources=["accounts", "people"],
            sources={"accounts": ["memory"], "people": ["api"]},
        )
        with write_run(conf, _schema()) as db:
            with write_run(conf, _schema(), scope=first):
                db.upsert_docs_batch([{"id": "1"}], "person", ["id"])
            with write_run(conf, _schema(), scope=second):
                db.upsert_docs_batch([{"id": "2"}], "person", ["id"])

        assert store.snapshot(store.versions()[-1]).run.scope == RunScope(
            resources=["accounts", "people"],
            sources={"people": ["memory", "api"], "accounts": ["memory"]},
        )
        assert _ids(conf) == {"1", "2"}

    @pytest.mark.parametrize("end", ["commit", "checkpoint"])
    def test_a_run_whose_version_cannot_be_written_frees_the_store(
        self, conf: GraphTablesConfig, end: str
    ) -> None:
        """An untyped field holding an int and a string has no column type."""
        store = TablesStore(conf.root)
        before = store.versions()
        with (
            pytest.raises(Exception, match="share no column type"),
            write_run(conf, _schema()) as db,
        ):
            db.upsert_docs_batch(
                [{"id": "1", "name": 1}, {"id": "2", "name": "x"}], "person", ["id"]
            )
            if end == "checkpoint":
                db.checkpoint_run()

        assert store.versions() == before
        assert not (Path(store.root) / "runs" / "lock.yaml").exists()
        assert list((Path(store.root) / "runs").iterdir()) == []
        with write_run(conf, _schema()) as db:
            db.upsert_docs_batch([{"id": "3", "name": "y"}], "person", ["id"])
        assert _ids(conf) == {"3"}

    def test_a_checkpoint_writes_a_version_and_the_run_goes_on(
        self, conf: GraphTablesConfig
    ) -> None:
        store = TablesStore(conf.root)
        before = len(store.versions())
        with write_run(conf, _schema()) as db:
            db.upsert_docs_batch([{"id": "1"}], "person", ["id"])
            db.checkpoint_run()
            assert _ids(conf) == {"1"}
            db.upsert_docs_batch([{"id": "2"}], "person", ["id"])

        *_, checkpoint, last = store.versions()
        assert len(store.versions()) == before + 2
        assert store.snapshot(last).parent == checkpoint
        assert _ids(conf) == {"1", "2"}

    def test_runs_one_after_another_build_on_each_other(
        self, conf: GraphTablesConfig
    ) -> None:
        for pid in ("1", "2"):
            with ConnectionManager(connection_config=conf) as conn:
                conn.upsert_docs_batch([{"id": pid}], "person", ["id"])

        assert _ids(conf) == {"1", "2"}

    def test_a_write_is_refused_before_a_schema_is_defined(
        self, tmp_path: Path
    ) -> None:
        conf = GraphTablesConfig(root=tmp_path / "empty")
        with (
            pytest.raises(ValueError, match="define the schema first"),
            ConnectionManager(connection_config=conf) as conn,
        ):
            conn.upsert_docs_batch([{"id": "1"}], "person", ["id"])

    def test_a_recreate_after_writes_on_one_connection_writes_them_first(
        self, conf: GraphTablesConfig
    ) -> None:
        store = TablesStore(conf.root)
        before = len(store.versions())
        with ConnectionManager(connection_config=conf) as conn:
            conn.upsert_docs_batch([{"id": "1"}], "person", ["id"])
            conn.apply_target_schema(_schema(), recreate=True)
            conn.upsert_docs_batch([{"id": "2"}], "person", ["id"])

        *_, written, recreated, last = store.versions()
        assert len(store.versions()) == before + 3
        assert store.snapshot(written).vertices["person"].rows == 1
        assert store.snapshot(recreated).parent is None
        assert store.snapshot(last).parent == recreated
        assert _ids(conf) == {"2"}

    def test_a_schema_change_inside_an_explicit_run_is_refused(
        self, conf: GraphTablesConfig
    ) -> None:
        with (
            pytest.raises(ValueError, match="a run is open"),
            write_run(conf, _schema()) as db,
        ):
            db.clear_data(_schema())

    def test_a_field_the_run_leaves_untyped_takes_the_type_the_store_declares(
        self, tmp_path: Path
    ) -> None:
        typed = _schema()
        typed.core_schema.vertex_config["person"].properties[
            1
        ].type = PropertyType.STRING
        typed.finish_init()
        conf = GraphTablesConfig(root=tmp_path / "typed")
        with ConnectionManager(connection_config=conf) as conn:
            conn.init_db(typed)
            conn.upsert_docs_batch([{"id": "1", "name": "Ann"}], "person", ["id"])

        with write_run(conf, _schema()) as db:
            db.upsert_docs_batch([{"id": "2", "name": 7}], "person", ["id"])

        store = TablesStore(conf.root)
        latest = store.latest()
        assert latest is not None
        assert store.snapshot(latest).vertices["person"].columns["name"] == "string"
        with ConnectionManager(connection_config=conf) as conn:
            names = {d["id"]: d["name"] for d in conn.fetch_all_docs("person")}
        assert names == {"1": "Ann", "2": "7"}

    def test_clearing_the_data_writes_an_empty_version(
        self, conf: GraphTablesConfig
    ) -> None:
        with ConnectionManager(connection_config=conf) as conn:
            conn.upsert_docs_batch([{"id": "1"}], "person", ["id"])
        with ConnectionManager(connection_config=conf) as conn:
            conn.clear_data(_schema())

        assert _ids(conf) == set()


class TestUnionFields:
    """A write unions the ``merge: union`` fields it names and replaces the rest."""

    @pytest.fixture
    def tagged(self, tmp_path: Path) -> GraphTablesConfig:
        tags = Property(name="tags", type="LIST", item_type="STRING", merge="union")
        schema = Schema(
            metadata=GraphMetadata(name="tagged"),
            core_schema=CoreSchema(
                vertex_config=VertexConfig(
                    vertices=[
                        Vertex(
                            name="person",
                            properties=[Property(name="id"), tags],
                            identity=["id"],
                        )
                    ]
                ),
                edge_config=EdgeConfig(
                    edges=[
                        Edge(
                            source="person",
                            target="person",
                            relation="knows",
                            properties=[tags.model_copy()],
                        )
                    ]
                ),
            ),
        )
        schema.finish_init()
        conf = GraphTablesConfig(root=tmp_path / "store")
        with ConnectionManager(connection_config=conf) as conn:
            conn.init_db(schema)
        self._write(conf, ["a"], union=True)
        self._write(conf, ["b"], union=True)
        return conf

    @staticmethod
    def _write(conf: GraphTablesConfig, tags: list[str], *, union: bool) -> None:
        unioned = {"union_properties": ("tags",)} if union else {}
        with ConnectionManager(connection_config=conf) as conn:
            conn.upsert_docs_batch(
                [{"id": "1", "tags": tags}, {"id": "2"}], "person", ["id"], **unioned
            )
            conn.insert_edges_batch(
                [[{"id": "1"}, {"id": "2"}, {"tags": tags}]],
                *KNOWS,
                match_keys_source=("id",),
                match_keys_target=("id",),
                **unioned,
            )

    @staticmethod
    def _tags(conf: GraphTablesConfig) -> tuple[list[str], list[str]]:
        with ConnectionManager(connection_config=conf) as conn:
            (person,) = [d for d in conn.fetch_all_docs("person") if d["id"] == "1"]
            ((_, _, edge),) = conn.fetch_all_edges(*KNOWS)
        return person["tags"], edge["tags"]

    def test_writes_that_name_the_field_union_across_versions(
        self, tagged: GraphTablesConfig
    ) -> None:
        assert self._tags(tagged) == (["a", "b"], ["a", "b"])

    def test_a_write_that_leaves_it_out_replaces_what_earlier_versions_held(
        self, tagged: GraphTablesConfig
    ) -> None:
        self._write(tagged, ["c"], union=False)
        assert self._tags(tagged) == (["c"], ["c"])
        self._write(tagged, ["d"], union=True)
        assert self._tags(tagged) == (["c", "d"], ["c", "d"])


def test_an_ingestion_writes_the_registry_it_is_given(tmp_path: Path) -> None:
    config = {
        "schema": {
            "metadata": {"name": "hr"},
            "graph": {
                "vertex_config": {
                    "vertices": [
                        {"name": "person", "properties": ["id"], "identity": ["id"]}
                    ]
                },
                "edge_config": {"edges": []},
            },
            "db_profile": {},
        },
        "ingestion_model": {
            "resources": [{"name": "people", "pipeline": [{"vertex": "person"}]}]
        },
    }
    conf = GraphTablesConfig(root=tmp_path / "graph")
    engine = GraphEngine(target_db_flavor=DBType.GRAPH_TABLES)
    declared = GraphManifest.from_config(config)
    declared.finish_init()
    engine.define_schema(manifest=declared, target_db_config=conf)

    manifest = GraphManifest.from_config(config)
    manifest.finish_init()
    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source([{"id": "a"}, {"id": "b"}]),
        resource_name="people",
    )
    engine.ingest(
        manifest=manifest, target_db_config=conf, data_source_registry=registry
    )

    # The run writes through its own copy; the manifest keeps its authored flavor.
    assert manifest.require_schema().db_profile.db_flavor == DBType.ARANGO
    assert _ids(conf) == {"a", "b"}
    store = TablesStore(conf.root)
    latest = store.latest()
    assert latest is not None
    assert store.snapshot(latest).run.scope.resources == ["people"]


class TestReads:
    @pytest.fixture
    def people(self, tmp_path: Path) -> GraphTablesConfig:
        seed(
            tmp_path,
            _schema(),
            GraphContainer(
                vertices={"person": [{"id": "1"}, {"id": "2"}, {"id": "3"}]},
                edges={
                    KNOWS: [
                        ({"id": "1"}, {"id": "2"}, {"since": 2020}),
                        ({"id": "1"}, {"id": "3"}, {"since": 2010}),
                    ]
                },
            ),
        )
        return GraphTablesConfig(root=tmp_path)

    def test_an_export_reads_the_latest_version(
        self, people: GraphTablesConfig
    ) -> None:
        exported = GraphEngine(target_db_flavor=DBType.GRAPH_TABLES).export_graph(
            people
        )

        assert [doc["id"] for doc in exported.data.vertices["person"]] == [
            "1",
            "2",
            "3",
        ]
        assert len(exported.data.edges[KNOWS]) == 2

    def test_the_export_limit_holds(self, people: GraphTablesConfig) -> None:
        exported = GraphEngine(target_db_flavor=DBType.GRAPH_TABLES).export_graph(
            people, data_limit=1
        )

        assert len(exported.data.vertices["person"]) == 1

    def test_a_walk_follows_the_edges(self, people: GraphTablesConfig) -> None:
        with ConnectionManager(connection_config=people) as conn:
            reached = conn.graph_neighbors("person", {"id": "1"}, schema=_schema())

        assert sorted(doc["id"] for doc in reached.vertices["person"]) == ["2", "3"]

    def test_an_edge_filter_keeps_the_matching_edges(
        self, people: GraphTablesConfig
    ) -> None:
        with ConnectionManager(connection_config=people) as conn:
            one = conn.vertex_address({"id": "1"}, ["id"])
            rows = conn.fetch_edges(
                "person",
                one,
                edge_type="knows",
                filters={"property": "since", "cmp_operator": ">", "value": 2015},
            )
            two = conn.vertex_address({"id": "2"}, ["id"])

        assert [row["_to_key"] for row in rows] == [two]

    def test_a_walk_from_a_bare_identity_value_follows_the_edges(
        self, people: GraphTablesConfig
    ) -> None:
        with ConnectionManager(connection_config=people) as conn:
            reached = conn.graph_neighbors("person", "1", schema=_schema())

        assert sorted(doc["id"] for doc in reached.vertices["person"]) == ["2", "3"]


def test_a_walk_addresses_a_vertex_by_its_whole_identity(tmp_path: Path) -> None:
    """``(1, 2)`` shares its first identity value with ``(1, 1)`` and no edge."""
    schema = Schema(
        metadata=GraphMetadata(name="grid"),
        core_schema=CoreSchema(
            vertex_config=VertexConfig(
                vertices=[
                    Vertex(
                        name="cell",
                        properties=[Property(name="a"), Property(name="b")],
                        identity=["a", "b"],
                    )
                ]
            ),
            edge_config=EdgeConfig(
                edges=[Edge(source="cell", target="cell", relation="next")]
            ),
        ),
    )
    schema.finish_init()
    seed(
        tmp_path,
        schema,
        GraphContainer(
            vertices={"cell": [{"a": 1, "b": 1}, {"a": 1, "b": 2}, {"a": 2, "b": 9}]},
            edges={
                ("cell", "cell", "next"): [({"a": 1, "b": 1}, {"a": 2, "b": 9}, {})]
            },
        ),
    )
    conf = GraphTablesConfig(root=tmp_path)
    with ConnectionManager(connection_config=conf) as conn:
        lone = conn.graph_neighbors("cell", {"a": 1, "b": 2}, schema=schema)
        linked = conn.graph_neighbors("cell", {"a": 1, "b": 1}, schema=schema)

    assert not lone.vertices.get("cell") and not lone.edges
    assert linked.vertices["cell"] == [{"a": 2, "b": 9}]

    def test_schema_drift_reads_the_version_schema_and_is_not_sampled(
        self, people: GraphTablesConfig
    ) -> None:
        declared = _schema()
        declared.core_schema.vertex_config["person"].properties.append(
            Property(name="email")
        )
        declared.finish_init()

        drift = GraphEngine().diff_live_schema(people, declared)

        assert drift.sampled is False
        assert drift.missing_properties == {"person": ["email"]}


def test_a_relation_shared_by_several_type_pairs_is_walked_per_pair(
    tmp_path: Path,
) -> None:
    """``note -about-> person`` and ``note -about-> team`` share a relation name;
    a walk from a person reaches its notes once, under the person's edge only."""
    schema = Schema(
        metadata=GraphMetadata(name="notes"),
        core_schema=CoreSchema(
            vertex_config=VertexConfig(
                vertices=[
                    Vertex(name=name, properties=[Property(name="id")], identity=["id"])
                    for name in ("note", "person", "team")
                ]
            ),
            edge_config=EdgeConfig(
                edges=[
                    Edge(source="note", target="person", relation="about"),
                    Edge(source="note", target="team", relation="about"),
                ]
            ),
        ),
    )
    schema.finish_init()
    seed(
        tmp_path,
        schema,
        GraphContainer(
            vertices={
                "note": [{"id": "n1"}, {"id": "n2"}],
                "person": [{"id": "x"}],
                "team": [{"id": "x"}],
            },
            edges={
                ("note", "person", "about"): [({"id": "n1"}, {"id": "x"}, {})],
                ("note", "team", "about"): [({"id": "n2"}, {"id": "x"}, {})],
            },
        ),
    )

    with ConnectionManager(connection_config=GraphTablesConfig(root=tmp_path)) as conn:
        reached = conn.graph_neighbors(
            "person", {"id": "x"}, direction=EdgeDirection.ANY, schema=schema
        )

    assert [doc["id"] for doc in reached.vertices["note"]] == ["n1"]
    assert list(reached.edges) == [("note", "person", "about")]


class TestAggregate:
    @pytest.fixture
    def conn(self, tmp_path: Path):
        schema = Schema(
            metadata=GraphMetadata(name="shop"),
            core_schema=CoreSchema(
                vertex_config=VertexConfig(
                    vertices=[
                        Vertex(
                            name="item",
                            properties=[
                                Property(name="id"),
                                Property(name="kind"),
                                Property(name="price"),
                            ],
                            identity=["id"],
                        )
                    ]
                ),
                edge_config=EdgeConfig(edges=[]),
            ),
        )
        schema.finish_init()
        seed(
            tmp_path,
            schema,
            GraphContainer(
                vertices={
                    "item": [
                        {"id": "1", "kind": "tool", "price": 4},
                        {"id": "2", "kind": "tool", "price": 2},
                        {"id": "3", "kind": "food", "price": 3},
                        {"id": "4", "kind": "food"},
                    ]
                }
            ),
        )
        with ConnectionManager(
            connection_config=GraphTablesConfig(root=tmp_path)
        ) as conn:
            yield conn

    def test_count(self, conn) -> None:
        assert conn.aggregate("item", AggregationType.COUNT) == 4

    def test_count_by_a_field(self, conn) -> None:
        assert conn.aggregate("item", AggregationType.COUNT, discriminant="kind") == {
            "tool": 2,
            "food": 2,
        }

    def test_count_with_a_filter(self, conn) -> None:
        count = conn.aggregate(
            "item",
            AggregationType.COUNT,
            filters={"property": "kind", "cmp_operator": "==", "value": "food"},
        )
        assert count == 2

    def test_max_min_and_average_skip_missing_values(self, conn) -> None:
        def price(function: AggregationType) -> object:
            return conn.aggregate("item", function, aggregated_field="price")

        assert price(AggregationType.MAX) == 4
        assert price(AggregationType.MIN) == 2
        assert price(AggregationType.AVERAGE) == 3

    def test_sorted_unique(self, conn) -> None:
        assert conn.aggregate(
            "item", AggregationType.SORTED_UNIQUE, aggregated_field="kind"
        ) == ["food", "tool"]

    def test_every_function_groups_by_a_field(self, conn) -> None:
        def grouped(function: AggregationType) -> dict:
            return conn.aggregate(
                "item", function, discriminant="kind", aggregated_field="price"
            )

        assert grouped(AggregationType.MAX) == {"tool": 4, "food": 3}
        assert grouped(AggregationType.AVERAGE) == {"tool": 3.0, "food": 3.0}
        assert grouped(AggregationType.SORTED_UNIQUE) == {
            "tool": [2, 4],
            "food": [3],
        }

    def test_nothing_to_aggregate_is_none(self, conn) -> None:
        assert (
            conn.aggregate("item", AggregationType.MAX, aggregated_field="size") is None
        )

    def test_a_field_is_required_beyond_a_count(self, conn) -> None:
        with pytest.raises(ValueError, match="aggregated_field"):
            conn.aggregate("item", AggregationType.MAX)


class TestNamespace:
    def test_init_makes_the_store_and_defines_the_schema(self, tmp_path: Path) -> None:
        conn = GraphTablesConnection(GraphTablesConfig(root=tmp_path / "store"))
        conn.init_db(_schema(), create_namespace=True)

        assert TablesStore(tmp_path / "store").latest() is not None

    def test_a_missing_store_is_not_made_unless_allowed(self, tmp_path: Path) -> None:
        conn = GraphTablesConnection(GraphTablesConfig(root=tmp_path / "missing"))
        with pytest.raises(NamespaceNotFoundError):
            conn.ensure_target_namespace(_schema(), create=False)
        with pytest.raises(NamespaceNotFoundError):
            conn.apply_target_schema(_schema(), recreate=False, create_namespace=False)

    def test_a_store_made_beforehand_takes_the_schema(self, tmp_path: Path) -> None:
        store = TablesStore(tmp_path / "made").open(create=True)
        conn = GraphTablesConnection(GraphTablesConfig(root=tmp_path / "made"))
        conn.ensure_target_namespace(_schema(), create=False)
        conn.apply_target_schema(_schema(), recreate=False, create_namespace=False)

        assert store.latest() is not None

    def test_a_schema_over_a_version_needs_recreate(self, tmp_path: Path) -> None:
        conn = GraphTablesConnection(GraphTablesConfig(root=tmp_path / "store"))
        conn.init_db(_schema(), create_namespace=True)
        with pytest.raises(SchemaExistsError):
            conn.apply_target_schema(_schema(), recreate=False)


def test_a_profile_that_renames_is_kept_but_the_store_holds_logical_names(
    tmp_path: Path,
) -> None:
    """The profile names what a database stores; a store keeps it for loads."""
    import asyncio

    from graflo.hq.container_write import write_container

    schema = _schema()
    schema.db_profile.vertex_storage_names = {"person": "people"}
    schema.db_profile.vertex_property_names = {"person": {"name": "full_name"}}
    schema.finish_init()
    conf = GraphTablesConfig(root=tmp_path / "store")

    asyncio.run(
        write_container(
            GraphManifest(graph_schema=schema),
            GraphContainer(vertices={"person": [{"id": "a", "name": "A"}]}),
            conf,
        )
    )

    store = TablesStore(conf.root)
    latest = store.latest()
    assert latest is not None
    assert list(store.snapshot(latest).vertices["person"].columns) == [
        "id",
        "name",
        "_key",
        "_hash",
    ]
    kept = store.version_schema(latest).authored.db_profile
    assert kept.vertex_property_names == {"person": {"name": "full_name"}}
    assert kept.vertex_storage_names == {"person": "people"}


def test_a_run_folds_with_the_store_s_bulk_settings(
    conf: GraphTablesConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    import duckdb

    from graflo.connections.bulk import BulkConfig
    from graflo.hq.tables import writer as tables_run

    settings = "SELECT current_setting('memory_limit'), current_setting('threads')"
    seen: list[tuple] = []
    fold = tables_run.fold

    def recording(staging_dir, database, **kwargs):
        with database.session() as con:
            seen.append(con.execute(settings).fetchone())
        return fold(staging_dir, database, **kwargs)

    monkeypatch.setattr(tables_run, "fold", recording)
    tuned = conf.model_copy(
        update={"bulk": BulkConfig(memory_limit="512MB", fold_threads=1)}
    )
    with write_run(tuned, _schema()) as db:
        db.upsert_docs_batch([{"id": "1"}], "person", ["id"])
        assert [d["id"] for d in db.fetch_docs("person")] == ["1"]

    expected = duckdb.connect(config={"memory_limit": "512MB", "threads": 1})
    assert seen and set(seen) == {expected.execute(settings).fetchone()}
