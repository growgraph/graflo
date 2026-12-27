"""A maintained manifest written in upsert mode: each record replaces its part.

A part is one writer's share of one root: its property group, its members and
its member edges. A new record of the root replaces the part, a tombstone
removes it, an older version is skipped, and two writers of one root keep
their groups and zones apart.
"""

from __future__ import annotations

import asyncio
import copy
import json
import threading
from pathlib import Path
from typing import Any, Literal

import pytest
from suthing import FileHandle

from graflo.architecture.contract.ingestion.aggregate import (
    AggregateChoices,
    ResourceAggregate,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.aspects import LiftSpec, plan_lift
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.pipeline.runtime.parts import PartError, PartSplit
from graflo.architecture.pipeline.runtime.tombstone import TombstoneCast
from graflo.architecture.schema.edge_ref import EdgeRef
from graflo.architecture.tables.aggregates import (
    AGGREGATE_COLUMNS,
    AlternativeWriterError,
    Part,
    Support,
    VersionError,
)
from graflo.architecture.tables.layout import edge_table_name
from graflo.connections.bulk import BulkConfig
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.hq.container_write import write_container_parts
from graflo.hq.derived_write import write_derived
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.aggregates import read_supports
from graflo.hq.tables.parts import DerivedWriteError
from graflo.hq.tables.read import iter_version, parquet_source, sql_ident
from graflo.hq.tables.store import TablesStore
from graflo.util.typed_values import typed_key
from test.architecture.test_aggregate_lift import _config as _library_config
from test.architecture.test_aggregate_lift import _linked, _lookup_config

LOCATED_AT = ("Work", "Location", "LOCATED_AT")

CONFIG: dict[str, Any] = {
    "maintained": True,
    "schema": {
        "metadata": {"name": "library", "version": "1.0.0"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "Work",
                        "properties": [
                            {"name": "id", "type": "STRING"},
                            {"name": "title", "type": "STRING"},
                            {"name": "year", "type": "INT"},
                            {"name": "cited_by", "type": "INT"},
                            {
                                "name": "access_zones",
                                "type": "LIST",
                                "item_type": "STRING",
                                "reserved": True,
                            },
                        ],
                        "identity": ["id"],
                    },
                    {
                        "name": "Location",
                        "properties": [{"name": "url", "type": "STRING"}],
                        "hash_identity_properties": ["url"],
                        "member_of": {
                            "type": "Work",
                            "via": {
                                "source": "Work",
                                "target": "Location",
                                "relation": "LOCATED_AT",
                            },
                        },
                    },
                ]
            },
            "edge_config": {
                "edges": [
                    {"source": "Work", "target": "Location", "relation": "LOCATED_AT"}
                ]
            },
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "works",
                "pipeline": [
                    {
                        "vertex": "Work",
                        "from": {"id": "id", "title": "title", "year": "year"},
                        "extraction_scope": "mapped_only",
                    },
                    {"descend": {"key": "files", "pipeline": [{"vertex": "Location"}]}},
                ],
                "aggregate": {
                    "defines": [{"type": "Work", "properties": ["title", "year"]}],
                    "edges": [
                        {
                            "source": "Work",
                            "target": "Location",
                            "relation": "LOCATED_AT",
                        }
                    ],
                    "deleted": "withdrawn",
                    "version": "updated",
                },
            },
            {
                "name": "metrics",
                "pipeline": [
                    {
                        "vertex": "Work",
                        "from": {"id": "id", "cited_by": "cited_by"},
                        "extraction_scope": "mapped_only",
                    }
                ],
                "aggregate": {
                    "defines": [{"type": "Work", "properties": ["cited_by"]}],
                    "deleted": "gone",
                },
            },
        ]
    },
}

ZONES = {
    "works": ["eu"],
    "metrics": ["us"],
    "authorship": ["ap"],
    "citations": ["us"],
    "imports": ["ap"],
}


def alternatives_config() -> dict[str, Any]:
    """The library where ``works`` and ``imports`` are alternative writers of Work."""
    config = copy.deepcopy(CONFIG)
    resources = config["ingestion_model"]["resources"]
    resources[0]["aggregate"]["defines"][0]["alternative"] = True
    resources.append({**copy.deepcopy(resources[0]), "name": "imports"})
    return config


def _manifest(config: dict[str, Any] | None = None) -> GraphManifest:
    manifest = GraphManifest.from_config(copy.deepcopy(config or CONFIG))
    manifest.finish_init()
    return manifest


def _stamp(resource: str, record: dict[str, Any]) -> dict[str, Any]:
    return {"access_zones": record.get("zones", ZONES.get(resource))}


class _Store:
    """A graph-tables store and the manifest written into it."""

    def __init__(
        self,
        tmp_path: Path,
        manifest: GraphManifest | None = None,
        *,
        name: str = "store",
        define: bool = True,
        chunk_size: int | None = None,
    ) -> None:
        self.manifest = manifest or _manifest()
        self.root = tmp_path / name
        self.conf = GraphTablesConfig(
            root=self.root,
            bulk=None if chunk_size is None else BulkConfig(chunk_size=chunk_size),
        )
        self.engine = GraphEngine()
        if define:
            self.engine.define_schema(self.manifest, self.conf)
        self.store = TablesStore(self.root)
        self._runs = 0

    def write(
        self,
        mode: Literal["upsert", "bulk", "sync"] = "upsert",
        *,
        rebuild: bool = False,
        staging: str | None = None,
        executor: Literal["auto", "inline", "thread", "process"] = "auto",
        in_flight: int = 2,
        **rows: list[dict[str, Any]],
    ) -> None:
        registry = DataSourceRegistry()
        for resource, records in rows.items():
            registry.register(
                DataSourceFactory.create_in_memory_data_source(
                    data=copy.deepcopy(records)
                ),
                resource_name=resource,
            )
        self._runs += 1
        staged = mode != "upsert"
        self.engine.ingest(
            self.manifest,
            self.conf,
            IngestionParams(
                stamp_for=_stamp if self._zoned else None,
                mode=mode,
                staging_dir=self.root.with_name(
                    staging or f"{self.root.name}-run{self._runs}"
                )
                if staged
                else None,
                rebuild=rebuild,
                batch_size=2,
                cast_executor=executor,
                n_cores=2 if executor == "process" else 1,
                max_in_flight_batches=in_flight,
            ),
            data_source_registry=registry,
        )

    def state(self) -> tuple[Any, ...]:
        """Every vertex, edge and part of the latest version, comparable across stores."""
        head = self.store.latest()
        assert head is not None
        vertices: dict[str, list[str]] = {}
        edges: dict[str, list[str]] = {}
        for gc in iter_version(self.store, head, 100):
            for name, docs in gc.vertices.items():
                vertices.setdefault(name, []).extend(
                    json.dumps(d, sort_keys=True, default=str) for d in docs
                )
            for edge_id, rows in gc.edges.items():
                edges.setdefault(str(edge_id), []).extend(
                    json.dumps(list(r), sort_keys=True, default=str) for r in rows
                )
        snapshot = self.store.snapshot(head)
        parts = {
            root: sorted(
                (
                    p.key,
                    p.writer,
                    p.hash,
                    p.version,
                    list(p.zones),
                    p.members,
                    p.member_edges,
                    p.supports,
                )
                for p in self.parts(root).values()
            )
            for root in snapshot.aggregates
        }
        supports = {
            table: sorted(
                json.dumps(s.row(), sort_keys=True) for s in self.supports(table)
            )
            for table in snapshot.supports
        }
        return (
            {k: sorted(v) for k, v in vertices.items() if v},
            {k: sorted(v) for k, v in edges.items() if v},
            {k: v for k, v in parts.items() if v},
            {k: v for k, v in supports.items() if v},
        )

    def supports(self, table: str) -> list[Support]:
        """The supports of *table* in the latest version."""
        head = self.store.latest()
        assert head is not None
        con = self.store.connect()
        try:
            held = self.store.snapshot(head).supports.get(table)
            return list(read_supports(con, self.store, held))
        finally:
            con.close()

    @property
    def _zoned(self) -> bool:
        vc = self.manifest.require_schema().core_schema.vertex_config
        return any(f.reserved for v in vc.vertex_set for f in vc.properties(v))

    def vertices(self, name: str) -> dict[Any, dict[str, Any]]:
        head = self.store.latest()
        assert head is not None
        vc = self.manifest.require_schema().core_schema.vertex_config
        identity = vc.identity_properties(name)
        out: dict[Any, dict[str, Any]] = {}
        for gc in iter_version(self.store, head, 100):
            for doc in gc.vertices.get(name, []):
                out[tuple(doc[f] for f in identity)] = doc
        return out

    def edges(self, edge_id: tuple[str, str, str | None]) -> list[tuple[Any, Any]]:
        head = self.store.latest()
        assert head is not None
        out = []
        for gc in iter_version(self.store, head, 100):
            for row in gc.edges.get(edge_id, []):
                out.append((row[0], row[1]))
        return out

    def parts(self, root: str) -> dict[tuple[str, str], Part]:
        head = self.store.latest()
        assert head is not None
        table = self.store.snapshot(head).aggregates.get(root)
        if table is None or not table.files:
            return {}
        con = self.store.connect()
        try:
            names = ", ".join(sql_ident(c) for c in AGGREGATE_COLUMNS)
            rows = con.execute(
                f"SELECT {names} FROM {parquet_source(self.store, table.files)}"
            ).fetchall()
        finally:
            con.close()
        parts = [
            Part.from_row(dict(zip(AGGREGATE_COLUMNS, r, strict=True))) for r in rows
        ]
        return {(p.key, p.writer): p for p in parts}

    def work(self, wid: str) -> dict[str, Any]:
        return self.vertices("Work")[(wid,)]


def _work(wid: str, version: int, *urls: str, **fields: Any) -> dict[str, Any]:
    return {
        "id": wid,
        "title": fields.pop("title", f"{wid} v{version}"),
        "year": 2020,
        "updated": version,
        "files": [{"url": u} for u in urls],
        **fields,
    }


def _urls(store: _Store) -> set[str]:
    return {doc["url"] for doc in store.vertices("Location").values()}


class TestReplacement:
    def test_a_new_record_replaces_its_members_and_member_edges(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 1, "a", "b")])
        assert _urls(store) == {"a", "b"}

        store.write(works=[_work("w1", 2, "b", "c")])

        assert _urls(store) == {"b", "c"}
        assert len(store.edges(LOCATED_AT)) == 2
        assert store.work("w1")["title"] == "w1 v2"
        [part] = store.parts("Work").values()
        assert part.version is not None and len(part.members) == 2

    def test_a_group_property_the_record_leaves_out_is_cleared(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 1, "a")])
        record = _work("w1", 2, "a")
        del record["title"]

        store.write(works=[record])

        assert store.work("w1").get("title") is None

    def test_an_unchanged_record_is_skipped_by_its_hash(self, tmp_path: Path) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 1, "a")])
        before = store.parts("Work")

        store.write(works=[_work("w1", 1, "a")])

        assert store.parts("Work") == before

    def test_a_newer_version_of_the_same_content_records_its_version(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 1, "a", title="T")])
        [before] = store.parts("Work").values()

        store.write(works=[_work("w1", 5, "a", title="T")])

        [after] = store.parts("Work").values()
        assert after.hash == before.hash
        assert after.version != before.version
        # Version 3 is older than the recorded 5, so it is skipped.
        store.write(works=[_work("w1", 3, "z", title="old")])
        assert store.work("w1")["title"] == "T"


class TestVersions:
    def test_an_older_version_is_skipped(self, tmp_path: Path) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 10, "a")])

        store.write(works=[_work("w1", 9, "b")])

        assert store.work("w1")["title"] == "w1 v10"
        assert _urls(store) == {"a"}

    def test_within_a_batch_the_highest_version_wins(self, tmp_path: Path) -> None:
        store = _Store(tmp_path)

        store.write(works=[_work("w1", 3, "c"), _work("w1", 2, "b")])

        assert store.work("w1")["title"] == "w1 v3"
        assert _urls(store) == {"c"}

    def test_numbers_order_by_value_not_by_text(self, tmp_path: Path) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 10, "a")])

        store.write(works=[_work("w1", 9, "b")])

        assert _urls(store) == {"a"}

    def test_versions_of_two_kinds_are_refused(self, tmp_path: Path) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 1, "a")])
        record = _work("w1", 2, "a")
        record["updated"] = "2"

        with pytest.raises(VersionError, match="different kinds"):
            store.write(works=[record])

    def test_a_record_without_its_version_is_a_document_failure(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path)
        record = _work("w1", 1, "a")
        del record["updated"]

        store.write(works=[record, _work("w2", 1, "b")])

        assert ("w1",) not in store.vertices("Work")
        assert store.work("w2") is not None


class TestTombstones:
    def test_a_tombstone_removes_the_part_and_a_root_no_edge_touches(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 1, "a"), _work("w2", 1, "b")])

        store.write(works=[{"id": "w1", "withdrawn": True, "updated": 2}])

        assert ("w1",) not in store.vertices("Work")
        assert _urls(store) == {"b"}
        assert [k for k, _ in store.parts("Work")] == ['[["s","w2"]]']

    def test_an_older_tombstone_is_skipped(self, tmp_path: Path) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 5, "a")])

        store.write(works=[{"id": "w1", "withdrawn": True, "updated": 4}])

        assert store.work("w1") is not None

    def test_a_tombstone_without_a_version_removes_the_part(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 5, "a")])

        store.write(works=[{"id": "w1", "withdrawn": True}])

        assert ("w1",) not in store.vertices("Work")

    def test_within_a_batch_the_later_of_a_record_and_its_tombstone_wins(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path)

        store.write(
            works=[
                _work("w1", 1, "a"),
                {"id": "w1", "withdrawn": True},
                _work("w2", 1, "b"),
            ]
        )

        assert ("w1",) not in store.vertices("Work")
        assert store.work("w2") is not None

    def test_an_older_record_after_a_tombstone_in_a_later_run_is_written_again(
        self, tmp_path: Path
    ) -> None:
        """A removed part keeps no version; a fold of one run still skips the record."""
        records = [_work("w1", 5, "a"), {"id": "w1", "withdrawn": True, "updated": 6}]
        upserted = _Store(tmp_path, name="upsert")
        upserted.write(works=records)

        upserted.write(works=[_work("w1", 3, "b")])

        assert upserted.work("w1")["title"] == "w1 v3"
        bulk = _Store(tmp_path, name="bulk", define=False)
        bulk.write("bulk", works=[*records, _work("w1", 3, "b")])
        assert ("w1",) not in bulk.vertices("Work")

    def test_each_record_is_probed_once_off_the_event_loop(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store = _Store(tmp_path)
        probe = TombstoneCast.is_tombstone
        threads: list[str] = []

        def counted(self: TombstoneCast, doc: dict[str, Any]) -> bool:
            threads.append(threading.current_thread().name)
            return probe(self, doc)

        monkeypatch.setattr(TombstoneCast, "is_tombstone", counted)

        store.write(
            works=[_work("w1", 1, "a"), {"id": "w1", "withdrawn": True}],
            executor="inline",
        )

        assert len(threads) == 2
        assert threading.main_thread().name not in threads


class TestTwoWriters:
    def test_each_writer_replaces_only_its_own_group(self, tmp_path: Path) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 1, "a")], metrics=[{"id": "w1", "cited_by": 7}])

        store.write(works=[_work("w1", 2, "b")])

        work = store.work("w1")
        assert work is not None
        assert (work["title"], work["cited_by"]) == ("w1 v2", 7)
        assert {w for _, w in store.parts("Work")} == {"works", "metrics"}

    def test_a_writer_s_tombstone_clears_its_group_and_keeps_the_root(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 1, "a")], metrics=[{"id": "w1", "cited_by": 7}])

        store.write(metrics=[{"id": "w1", "gone": True}])

        work = store.work("w1")
        assert work is not None
        assert (work["title"], work.get("cited_by")) == ("w1 v1", None)
        assert _urls(store) == {"a"}

    def test_the_root_s_zones_are_the_union_of_its_writers_zones(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 1, "a")], metrics=[{"id": "w1", "cited_by": 7}])
        assert sorted(store.work("w1")["access_zones"]) == ["eu", "us"]

        store.write(metrics=[{"id": "w1", "gone": True}])

        assert store.work("w1")["access_zones"] == ["eu"]
        parts = store.parts("Work")
        assert [p.zones for p in parts.values()] == [("eu",)]

    @pytest.mark.parametrize("mode", ["upsert", "bulk", "sync"])
    @pytest.mark.parametrize(
        ("records", "expected"),
        [
            (
                [
                    {"id": "w1", "cited_by": 1},
                    {"id": "w1", "cited_by": 2, "zones": ["x"]},
                ],
                (2, ["x"]),
            ),
            (
                [
                    {"id": "w1", "cited_by": 1, "zones": ["x"]},
                    {"id": "w1", "cited_by": 2},
                ],
                (2, ["us"]),
            ),
            (
                [
                    {"id": "w1", "cited_by": 1},
                    {"id": "w1", "cited_by": 2, "zones": ["x"]},
                    {"id": "w1", "cited_by": 3, "zones": ["y"]},
                ],
                (3, ["y"]),
            ),
        ],
        ids=["moved", "moved-back", "across-batches"],
    )
    def test_a_root_s_zones_follow_its_writer_s_latest_record(
        self,
        tmp_path: Path,
        mode: Literal["upsert", "bulk", "sync"],
        records: Any,
        expected: tuple[int, list[str]],
    ) -> None:
        store = _Store(tmp_path)

        store.write(mode, metrics=records)

        work = store.work("w1")
        assert (work["cited_by"], work["access_zones"]) == expected
        assert [p.zones for p in store.parts("Work").values()] == [tuple(expected[1])]

    @pytest.mark.parametrize("mode", ["upsert", "bulk", "sync"])
    def test_integer_zones_are_joined_as_integers(
        self, tmp_path: Path, mode: Literal["upsert", "bulk", "sync"]
    ) -> None:
        """As the access aspect declares them; their order as text differs."""
        config = copy.deepcopy(CONFIG)
        work = config["schema"]["core_schema"]["vertex_config"]["vertices"][0]
        work["properties"][-1]["item_type"] = "INT"
        store = _Store(tmp_path, _manifest(config))

        store.write(
            mode,
            works=[_work("w1", 1, "a") | {"zones": [10]}],
            metrics=[{"id": "w1", "cited_by": 7, "zones": [9]}],
        )
        assert store.work("w1")["access_zones"] == [9, 10]

        store.write(works=[_work("w1", 1, "a") | {"zones": [10]}])
        store.write(metrics=[{"id": "w1", "cited_by": 8, "zones": [11]}])
        assert store.work("w1")["access_zones"] == [10, 11]

        store.write(metrics=[{"id": "w1", "gone": True}])
        assert store.work("w1")["access_zones"] == [10]
        assert [p.zones for p in store.parts("Work").values()] == [("10",)]

    @pytest.mark.parametrize("mode", ["upsert", "bulk", "sync"])
    def test_a_root_written_again_after_its_tombstone_takes_the_new_zones(
        self, tmp_path: Path, mode: Literal["upsert", "bulk", "sync"]
    ) -> None:
        store = _Store(tmp_path)

        store.write(
            mode,
            metrics=[
                {"id": "w1", "cited_by": 1},
                {"id": "w1", "gone": True},
                {"id": "w1", "cited_by": 2, "zones": ["x"]},
            ],
        )

        work = store.work("w1")
        assert (work["cited_by"], work["access_zones"]) == (2, ["x"])


GONE = {"id": "w1", "withdrawn": True, "updated": 9}


class TestAlternativeWriters:
    """Two writers with one property group: a root holds the part of one of them."""

    def _store(self, tmp_path: Path, **kwargs: Any) -> _Store:
        return _Store(tmp_path, _manifest(alternatives_config()), **kwargs)

    def test_each_writes_its_own_roots_beside_another_writer_s_group(
        self, tmp_path: Path
    ) -> None:
        store = self._store(tmp_path)

        store.write(
            works=[_work("w1", 1, "a")],
            imports=[_work("w2", 1, "a", "b")],
            metrics=[{"id": "w2", "cited_by": 3}],
        )

        assert set(store.parts("Work")) == {
            (typed_key(["w1"]), "works"),
            (typed_key(["w2"]), "imports"),
            (typed_key(["w2"]), "metrics"),
        }
        assert store.work("w2") | {"access_zones": None} == {
            "id": "w2",
            "title": "w2 v1",
            "year": 2020,
            "cited_by": 3,
            "access_zones": None,
        }
        assert len(store.edges(LOCATED_AT)) == 3

    @pytest.mark.parametrize("first", ["works", "imports"])
    @pytest.mark.parametrize("mode", ["upsert", "sync"])
    def test_a_root_the_other_holds_is_refused_naming_both(
        self, tmp_path: Path, first: str, mode: Literal["upsert", "sync"]
    ) -> None:
        (second,) = {"works", "imports"} - {first}
        store = self._store(tmp_path)
        rows: dict[str, Any] = {first: [_work("w1", 1, "a")]}
        store.write(**rows)
        before = store.state()

        with pytest.raises(AlternativeWriterError) as raised:
            rows = {second: [_work("w1", 5, "b")]}
            store.write(mode, **rows)

        assert f"holds the part of {first!r}, and {second!r} writes it" in str(
            raised.value
        )
        assert store.state() == before

    @pytest.mark.parametrize("mode", ["upsert", "bulk", "sync"])
    def test_a_root_both_write_in_one_run_is_refused(
        self, tmp_path: Path, mode: Literal["upsert", "bulk", "sync"]
    ) -> None:
        store = self._store(tmp_path)

        with pytest.raises(
            AlternativeWriterError, match="'imports'.*'works'|'works'.*'imports'"
        ):
            store.write(mode, works=[_work("w1", 1)], imports=[_work("w1", 1)])

    @pytest.mark.parametrize("chunk_size", [None, 1], ids=["one-chunk", "per-root"])
    @pytest.mark.parametrize("first", ["works", "imports"])
    def test_a_root_one_let_go_is_the_other_s_to_write(
        self, tmp_path: Path, first: str, chunk_size: int | None
    ) -> None:
        (second,) = {"works", "imports"} - {first}
        held: dict[str, Any] = {first: [_work("w1", 1, "a")]}
        gone: dict[str, Any] = {first: [*held[first], GONE]}
        taken: dict[str, Any] = {second: [_work("w1", 2, "b")]}
        passed = {**gone, **taken}
        upserted = self._store(tmp_path, name="upsert")
        upserted.write(**gone)
        upserted.write(**taken)
        bulk = self._store(tmp_path, name="bulk", chunk_size=chunk_size)
        bulk.write("bulk", **passed)
        synced = self._store(tmp_path, name="sync", chunk_size=chunk_size)
        synced.write(**held)
        synced.write("sync", **passed)

        assert set(upserted.parts("Work")) == {(typed_key(["w1"]), second)}
        assert _urls(upserted) == {"b"}
        assert bulk.state() == upserted.state()
        assert synced.state() == upserted.state()

    def test_a_container_writer_can_be_an_alternative(self, tmp_path: Path) -> None:
        config = alternatives_config()
        model = config["ingestion_model"]
        block = model["resources"].pop()["aggregate"]
        del block["deleted"], block["version"]
        model["container_writers"] = [{"name": "imports", "aggregate": block}]
        store = _Store(tmp_path, _manifest(config))
        store.write(works=[_work("w1", 1, "a")])

        def land(wid: str) -> None:
            asyncio.run(
                write_container_parts(
                    store.manifest,
                    GraphContainer(vertices={"Work": [{"id": wid, "title": "T"}]}),
                    store.conf,
                    writer="imports",
                    stamp={"access_zones": ["ap"]},
                )
            )

        land("w2")
        assert store.work("w2")["title"] == "T"
        with pytest.raises(AlternativeWriterError, match="'works', and 'imports'"):
            land("w1")


class TestRefusals:
    def _ingest(self, manifest: GraphManifest, tmp_path: Path, **params: Any) -> None:
        store = _Store(tmp_path, manifest)
        store.engine.ingest(
            manifest,
            store.conf,
            IngestionParams(**params),
            data_source_registry=DataSourceRegistry(),
        )

    def test_dynamic_edges_are_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="dynamic_edges"):
            self._ingest(_manifest(), tmp_path, dynamic_edges=True)


def _cites() -> GraphManifest:
    """Example 02 (works citing works), made maintained by the lift."""
    raw = FileHandle.load(Path("examples/02-json-self-edges/manifest.yaml"))
    manifest = GraphManifest.from_config(raw)
    manifest.finish_init()
    spec = LiftSpec(aggregate={"works": AggregateChoices(deleted="withdrawn")})
    lifted = apply_evolution(manifest, plan_lift(manifest, spec, aspects=["aggregate"]))
    lifted.finish_init()
    return lifted


class TestReferences:
    def test_a_record_s_references_leave_the_cited_root_s_part_alone(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path, _cites())
        store.write(
            works=[{"id": "https://x/W2", "title": "Two", "referenced_works": []}]
        )

        store.write(
            works=[
                {
                    "id": "https://x/W1",
                    "title": "One",
                    "referenced_works": ["https://x/W2", "https://x/W3"],
                }
            ]
        )

        works = store.vertices("work")
        assert works[("W2",)]["title"] == "Two"
        assert works[("W3",)].get("title") is None
        assert len(store.edges(("work", "work", "cites"))) == 2
        assert {k for k, _ in store.parts("work")} == {'[["s","W1"]]', '[["s","W2"]]'}

    def test_a_cited_root_whose_part_is_removed_keeps_its_key(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path, _cites())
        store.write(
            works=[
                {"id": "https://x/W2", "title": "Two", "referenced_works": []},
                {
                    "id": "https://x/W1",
                    "title": "One",
                    "referenced_works": ["https://x/W2"],
                },
            ]
        )

        store.write(works=[{"id": "https://x/W2", "withdrawn": True}])

        works = store.vertices("work")
        assert works[("W2",)].get("title") is None
        assert len(store.edges(("work", "work", "cites"))) == 1

    def test_a_new_record_drops_the_citations_it_no_longer_makes(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path, _cites())
        store.write(
            works=[
                {
                    "id": "https://x/W1",
                    "title": "One",
                    "referenced_works": ["https://x/W2", "https://x/W3"],
                }
            ]
        )

        store.write(
            works=[
                {
                    "id": "https://x/W1",
                    "title": "One",
                    "referenced_works": ["https://x/W3"],
                }
            ]
        )

        [(source, target)] = store.edges(("work", "work", "cites"))
        assert (source["id"], target["id"]) == ("W1", "W3")
        # W2 holds no part and no edge touches it any more.
        assert set(store.vertices("work")) == {("W1",), ("W3",)}


def _reviews(**derived: Any) -> GraphManifest:
    """Reviews of works looked up by their primary key, made maintained by the lift."""
    lookup = {"vertex": "Work", "from": {"id": "work_id"}, "lookup_only": True}
    manifest = GraphManifest.from_config(_lookup_config({"vertex": "Review"}, lookup))
    manifest.finish_init()
    spec = LiftSpec.model_validate({"derived": derived})
    lifted = apply_evolution(manifest, plan_lift(manifest, spec, aspects=["aggregate"]))
    lifted.finish_init()
    return lifted


REVIEW_OF = ("Review", "Work", "OF")
REVIEWS: list[dict[str, Any]] = [
    {"rid": "r1", "text": "fine", "work_id": "w1"},
    {"rid": "r2", "text": "lost its work", "work_id": None},
]


class TestLookups:
    def test_a_lookup_the_lift_made_a_reference_names_its_vertex_by_key(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path, _reviews())
        store.write(reviews=REVIEWS)
        bulk = _Store(tmp_path, _reviews(), name="bulk")
        bulk.write("bulk", reviews=REVIEWS)

        [(source, target)] = store.edges(REVIEW_OF)
        assert (source["rid"], target["id"]) == ("r1", "w1")
        assert store.vertices("Review").keys() == {("r1",), ("r2",)}
        assert store.vertices("Work").keys() == {("w1",)}
        assert bulk.state() == store.state()

    def test_a_reference_of_a_derived_edge_is_held_by_its_support(
        self, tmp_path: Path
    ) -> None:
        of = {"source": "Review", "target": "Work", "relation": "OF"}
        store = _Store(tmp_path, _reviews(edges=[of]))
        store.write(reviews=REVIEWS)
        bulk = _Store(tmp_path, _reviews(edges=[of]), name="bulk")
        bulk.write("bulk", reviews=REVIEWS)

        assert store.edges(REVIEW_OF) == []
        # Reconcile writes the edge, and with it the end it names.
        assert store.vertices("Work") == {}
        [support] = store.supports(edge_table_name(REVIEW_OF))
        assert support.value() == [{"rid": "r1"}, {"id": "w1"}, {}]
        assert bulk.state() == store.state()


def _library() -> GraphManifest:
    """Works, authorship rows and citation rows, made maintained by the lift."""
    manifest = GraphManifest.from_config(_library_config())
    manifest.finish_init()
    spec = LiftSpec(
        aggregate={
            "works": AggregateChoices(deleted="withdrawn", version="updated_at"),
            "citations": AggregateChoices(deleted="retracted"),
        }
    )
    lifted = apply_evolution(manifest, plan_lift(manifest, spec, aspects=["aggregate"]))
    lifted.finish_init()
    return lifted


CITES = ("Work", "Work", "CITES")
AUTHORED = ("Author", "Work", "AUTHORED")


class TestEdgeRoots:
    def test_a_new_record_of_an_edge_replaces_its_properties(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path, _library())
        store.write(citations=[{"citing": "w1", "cited": "w2", "context": "intro"}])

        store.write(citations=[{"citing": "w1", "cited": "w2"}])

        [(source, target)] = store.edges(CITES)
        assert (source["id"], target["id"]) == ("w1", "w2")
        [part] = store.parts(edge_table_name(CITES)).values()
        assert part.writer == "citations"
        assert store.vertices("Work").keys() == {("w1",), ("w2",)}

    def test_a_tombstone_of_an_edge_removes_it_and_leaves_its_ends(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path, _library())
        store.write(
            works=[{"id": "w1", "title": "One", "updated_at": 1}],
            citations=[{"citing": "w1", "cited": "w2", "context": "intro"}],
        )

        store.write(citations=[{"citing": "w1", "cited": "w2", "retracted": True}])

        assert store.edges(CITES) == []
        assert store.parts(edge_table_name(CITES)) == {}
        assert store.work("w1")["title"] == "One"
        # w2 was named by the citation only.
        assert set(store.vertices("Work")) == {("w1",)}


class TestOwnedEdges:
    def test_a_record_of_a_root_replaces_its_member_edges(self, tmp_path: Path) -> None:
        store = _Store(tmp_path, _library())
        store.write(authorship=[{"aid": "a1", "name": "Ann", "work_id": "w1"}])

        store.write(authorship=[{"aid": "a1", "name": "Ann", "work_id": "w2"}])

        [(source, target)] = store.edges(AUTHORED)
        assert (source["aid"], target["id"]) == ("a1", "w2")
        [part] = store.parts("Author").values()
        assert len(part.member_edges) == 1


class TestLinkTables:
    """Authorship rows, one per author and work: AUTHORED is a root beside Author."""

    def test_each_row_keeps_its_own_edge(self, tmp_path: Path) -> None:
        store = _Store(tmp_path, _linked())
        store.write(authorship=[{"aid": "a1", "name": "Ann", "work_id": "w1"}])

        store.write(authorship=[{"aid": "a1", "name": "Ann", "work_id": "w2"}])

        works = sorted(target["id"] for _, target in store.edges(AUTHORED))
        assert works == ["w1", "w2"]
        assert [k for k, _ in store.parts("Author")] == ['[["s","a1"]]']
        assert len(store.parts(edge_table_name(AUTHORED))) == 2

    def test_a_row_s_tombstone_removes_its_edge_and_keeps_the_author(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path, _linked())
        store.write(
            authorship=[
                {"aid": "a1", "name": "Ann", "work_id": "w1"},
                {"aid": "a1", "name": "Ann", "work_id": "w2"},
            ]
        )

        store.write(authorship=[{"aid": "a1", "work_id": "w1", "unlinked": True}])

        [(_, target)] = store.edges(AUTHORED)
        assert target["id"] == "w2"
        assert store.vertices("Author")[("a1",)]["name"] == "Ann"

    def test_the_author_goes_with_the_last_of_its_rows(self, tmp_path: Path) -> None:
        store = _Store(tmp_path, _linked())
        store.write(authorship=[{"aid": "a1", "name": "Ann", "work_id": "w1"}])

        store.write(authorship=[{"aid": "a1", "work_id": "w1", "unlinked": True}])

        assert store.edges(AUTHORED) == []
        assert store.parts("Author") == {}
        assert ("a1",) not in store.vertices("Author")
        # w1 holds no part, and no edge touches it any more.
        assert store.vertices("Work") == {}

    def test_a_row_and_its_tombstone_in_one_batch_leave_no_author(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path, _linked())
        store.write(authorship=[{"aid": "a1", "name": "Ann", "work_id": "w1"}])

        store.write(
            authorship=[
                {"aid": "a2", "name": "Bob", "work_id": "w1"},
                {"aid": "a2", "work_id": "w1", "unlinked": True},
            ]
        )

        assert set(store.vertices("Author")) == {("a1",)}
        assert {k for k, _ in store.parts("Author")} == {'[["s","a1"]]'}


STREAM: dict[str, Any] = {
    "works": [
        _work("w1", 1, "a", "b"),
        _work("w2", 1, "x"),
        _work("w3", 2, "p"),
        _work("w1", 2, "b", "c"),
        {"id": "w2", "withdrawn": True, "updated": 3},
        _work("w3", 1, "q"),
    ],
    "metrics": [{"id": "w1", "cited_by": 3}, {"id": "w3", "cited_by": 1}],
}


class TestModes:
    """Bulk of the stream, and sync from an earlier state, reach upsert's version."""

    def _upserted(self, tmp_path: Path) -> _Store:
        store = _Store(tmp_path, name="upsert")
        store.write(**STREAM)
        return store

    @pytest.mark.parametrize("define", [False, True], ids=["new", "defined"])
    def test_bulk_of_the_stream_equals_its_upsert(
        self, tmp_path: Path, define: bool
    ) -> None:
        bulk = _Store(tmp_path, name="bulk", define=define)
        bulk.write("bulk", **STREAM)

        assert bulk.state() == self._upserted(tmp_path).state()

    def test_an_upsert_with_batches_in_flight_equals_a_serial_one(
        self, tmp_path: Path
    ) -> None:
        serial = _Store(tmp_path, name="serial")
        serial.write(in_flight=1, **STREAM)
        overlapped = _Store(tmp_path, name="overlapped")

        overlapped.write(in_flight=4, executor="thread", **STREAM)

        assert overlapped.state() == serial.state()

    def test_sync_from_an_earlier_state_equals_the_upsert(self, tmp_path: Path) -> None:
        synced = _Store(tmp_path, name="sync")
        synced.write(works=STREAM["works"][:3])

        synced.write("sync", **STREAM)

        assert synced.state() == self._upserted(tmp_path).state()

    @pytest.mark.parametrize("mode", ["upsert", "bulk"])
    def test_parts_cast_in_worker_processes_write_the_same_version(
        self,
        tmp_path: Path,
        mode: Literal["upsert", "bulk"],
        caplog: pytest.LogCaptureFixture,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from graflo.hq.document_caster import DocumentCaster

        pools: list[str] = []
        real = DocumentCaster._get_pool

        def spy(self: Any, spec: Any, n: int, *, resource_name: str) -> Any:
            pools.append(resource_name)
            return real(self, spec, n, resource_name=resource_name)

        monkeypatch.setattr(DocumentCaster, "_get_pool", spy)
        pooled = _Store(tmp_path, name="pooled", define=mode == "upsert")
        pooled.write(mode, executor="process", **STREAM)

        assert set(pools) == {"works", "metrics"}
        assert "Process-pool casting unavailable" not in caplog.text
        assert pooled.state() == self._upserted(tmp_path).state()

    def test_a_maintained_bulk_run_refuses_a_store_that_holds_a_version(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 1, "a")])

        with pytest.raises(ValueError, match="write it in sync mode, or give rebuild"):
            store.write("bulk", works=[_work("w2", 1, "b")])
        store.write("bulk", rebuild=True, works=[_work("w2", 1, "b")])

        assert set(store.vertices("Work")) == {("w2",)}

    def test_a_commit_after_the_bulk_check_is_refused_under_the_lease(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store = _Store(tmp_path)
        store.write(works=[_work("w1", 1, "a")])
        # The check before the lease saw an empty store; a run committed since.
        monkeypatch.setattr("graflo.hq.caster._head", lambda _store: None)

        with pytest.raises(ValueError, match="write it in sync mode, or give rebuild"):
            store.write("bulk", works=[_work("w2", 1, "b")])
        assert set(store.vertices("Work")) == {("w1",)}


LIBRARY_STREAM: dict[str, Any] = {
    "works": [{"id": "w1", "title": "One", "updated_at": 1, "files": [{"url": "a"}]}],
    "authorship": [
        {"aid": "a1", "name": "Ann", "work_id": "w1"},
        {"aid": "a1", "name": "Ann", "work_id": "w2"},
        {"aid": "a2", "name": "Bob", "work_id": "w1"},
        {"aid": "a1", "work_id": "w1", "unlinked": True},
        {"aid": "a2", "work_id": "w1", "unlinked": True},
    ],
    "citations": [
        {"citing": "w1", "cited": "w2", "context": "x"},
        {"citing": "w1", "cited": "w2", "context": "y"},
    ],
}


class TestModesOnEdgeRoots:
    def _upserted(self, tmp_path: Path) -> _Store:
        store = _Store(tmp_path, _linked(), name="upsert")
        store.write(**LIBRARY_STREAM)
        return store

    def test_bulk_of_link_rows_equals_their_upsert(self, tmp_path: Path) -> None:
        bulk = _Store(tmp_path, _linked(), name="bulk", define=False)
        bulk.write("bulk", **LIBRARY_STREAM)

        state = bulk.state()
        assert state == self._upserted(tmp_path).state()
        assert [json.loads(d)["aid"] for d in state[0]["Author"]] == ["a1"]

    @pytest.mark.parametrize("chunk_size", [None, 1], ids=["one-chunk", "per-root"])
    def test_sync_of_link_rows_equals_their_upsert(
        self, tmp_path: Path, chunk_size: int | None
    ) -> None:
        # Per root, a root's release comes in a chunk after its edges' writes.
        synced = _Store(tmp_path, _linked(), name="sync", chunk_size=chunk_size)
        synced.write(authorship=LIBRARY_STREAM["authorship"][:3])

        synced.write("sync", **LIBRARY_STREAM)

        assert synced.state() == self._upserted(tmp_path).state()


DERIVED_FROM = ("Assertion", "SourceRecord", "wasDerivedFrom")
ABOUT = ("SourceRecord", "Work", "about")
HAS_TOPIC = ("Work", "Topic", "HAS_TOPIC")
ZONED = {
    "name": "access_zones",
    "type": "LIST",
    "item_type": "STRING",
    "reserved": True,
}


def every_writer_config() -> dict[str, Any]:
    """The library lifted with four resources, a container writer added; every edge zoned.

    Works also cast a derived Topic and a derived Work-Topic edge, staged as
    supports.
    """
    config = _library_config()
    vertices = config["schema"]["graph"]["vertex_config"]["vertices"]
    vertices[0]["properties"] = ["id", "title", "year", "cited_by", ZONED]
    for edge in config["schema"]["graph"]["edge_config"]["edges"]:
        edge["properties"] = [*edge.get("properties", []), ZONED]
    resources = config["ingestion_model"]["resources"]
    resources[0]["pipeline"][0] = {
        "vertex": "Work",
        "from": {"id": "id", "title": "title", "year": "year"},
        "extraction_scope": "mapped_only",
    }
    resources.append(
        {
            "name": "metrics",
            "pipeline": [
                {
                    "vertex": "Work",
                    "from": {"id": "id", "cited_by": "cited_by"},
                    "extraction_scope": "mapped_only",
                }
            ],
        }
    )
    plain = GraphManifest.from_config(config)
    plain.finish_init()
    spec = LiftSpec(
        aggregate={
            "works": AggregateChoices(deleted="withdrawn", version="updated_at"),
            "authorship": AggregateChoices(
                deleted="unlinked",
                edge_roots=[EdgeRef.of(("Author", "Work", "AUTHORED"))],
            ),
            "citations": AggregateChoices(deleted="retracted"),
            "metrics": AggregateChoices(deleted="gone"),
        }
    )
    lifted = apply_evolution(plain, plan_lift(plain, spec, aspects=["aggregate"]))
    out = lifted.to_dict()
    core = out["schema"]["core_schema"]
    core["vertex_config"]["vertices"] += [
        {
            "name": "SourceRecord",
            "properties": [
                {"name": "uid", "type": "STRING"},
                {"name": "text", "type": "STRING"},
                ZONED,
            ],
            "identity": ["uid"],
        },
        {
            "name": "Assertion",
            "properties": [{"name": "claim", "type": "STRING"}],
            "hash_identity_properties": ["claim"],
            "member_of": {
                "type": "SourceRecord",
                "via": dict(zip(("source", "target", "relation"), DERIVED_FROM)),
            },
        },
    ]
    core["edge_config"]["edges"] += [
        {**dict(zip(("source", "target", "relation"), edge_id)), "properties": [ZONED]}
        for edge_id in (DERIVED_FROM, ABOUT)
    ]
    core["vertex_config"]["vertices"].append(
        {
            "name": "Topic",
            "properties": [{"name": "name", "type": "STRING"}, "label"],
            "identity": ["name"],
            "derived": True,
        }
    )
    core["edge_config"]["edges"].append(
        {**dict(zip(("source", "target", "relation"), HAS_TOPIC)), "derived": True}
    )
    works = next(r for r in out["ingestion_model"]["resources"] if r["name"] == "works")
    works["pipeline"].append(
        {"descend": {"key": "topics", "pipeline": [{"vertex": "Topic"}]}}
    )
    out["ingestion_model"]["container_writers"] = [
        {
            "name": "landing",
            "aggregate": {
                "defines": [{"type": "SourceRecord", "properties": ["text"]}],
                "edges": [
                    dict(zip(("source", "target", "relation"), edge_id))
                    for edge_id in (DERIVED_FROM, ABOUT)
                ],
            },
        }
    ]
    return out


def _every_writer(tmp_path: Path, **kwargs: Any) -> _Store:
    manifest = GraphManifest.from_config(every_writer_config())
    manifest.finish_init()
    return _Store(tmp_path, manifest, **kwargs)


class TestZones:
    """A vertex that holds no part takes the union of its edges' zones."""

    def _zones(self, store: _Store, wid: str) -> Any:
        return store.work(wid).get("access_zones")

    def test_a_reference_takes_the_union_of_its_edges_zones(
        self, tmp_path: Path
    ) -> None:
        store = _every_writer(tmp_path)
        store.write(
            citations=[{"citing": "w1", "cited": "w2", "context": "x"}],
            authorship=[{"aid": "a1", "name": "Ann", "work_id": "w2"}],
        )

        assert self._zones(store, "w2") == ["ap", "us"]
        assert self._zones(store, "w1") == ["us"]

    def test_a_reference_loses_the_zone_of_its_last_edge_of_that_zone(
        self, tmp_path: Path
    ) -> None:
        store = _every_writer(tmp_path)
        store.write(
            citations=[{"citing": "w1", "cited": "w2", "context": "x"}],
            authorship=[{"aid": "a1", "name": "Ann", "work_id": "w2"}],
        )

        store.write(citations=[{"citing": "w1", "cited": "w2", "retracted": True}])

        assert self._zones(store, "w2") == ["ap"]
        assert ("w1",) not in store.vertices("Work")

    def test_a_root_left_by_its_last_part_takes_its_edges_zones(
        self, tmp_path: Path
    ) -> None:
        store = _every_writer(tmp_path)
        store.write(
            works=[{"id": "w2", "title": "Two", "updated_at": 1}],
            citations=[{"citing": "w1", "cited": "w2", "context": "x"}],
        )
        assert self._zones(store, "w2") == ["eu"]

        store.write(works=[{"id": "w2", "withdrawn": True, "updated_at": 2}])

        assert self._zones(store, "w2") == ["us"]
        assert store.work("w2").get("title") is None

    def test_a_reference_is_not_stamped_by_the_record_naming_it(
        self, tmp_path: Path
    ) -> None:
        store = _every_writer(tmp_path)
        store.write(works=[{"id": "w1", "title": "One", "updated_at": 1}])

        store.write(authorship=[{"aid": "a1", "name": "Ann", "work_id": "w1"}])

        assert self._zones(store, "w1") == ["eu"]

    def test_a_write_of_parts_builds_at_most_one_view(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from graflo.db.graph_tables.connection import GraphTablesConnection
        from graflo.hq.tables.writer import VersionWriter

        store = _every_writer(tmp_path)
        store.write(
            authorship=[{"aid": "a1", "name": "Ann", "work_id": "w1"}],
            citations=[{"citing": "w1", "cited": "w2", "context": "x"}],
        )
        counts = {"views": 0, "writes": 0}
        view, write_parts = VersionWriter.view, GraphTablesConnection.write_parts

        def counted_view(self: Any) -> Any:
            counts["views"] += 1
            return view(self)

        def counted_write(self: Any, *args: Any, **kwargs: Any) -> Any:
            counts["writes"] += 1
            return write_parts(self, *args, **kwargs)

        monkeypatch.setattr(VersionWriter, "view", counted_view)
        monkeypatch.setattr(GraphTablesConnection, "write_parts", counted_write)

        # A release, its root's collection and a reference's zones, in one batch each.
        store.write(
            authorship=[{"aid": "a1", "work_id": "w1", "unlinked": True}],
            citations=[{"citing": "w1", "cited": "w2", "retracted": True}],
        )

        assert ("a1",) not in store.vertices("Author")
        assert 0 < counts["views"] <= counts["writes"]

    @pytest.mark.parametrize("chunk_size", [None, 1], ids=["one-chunk", "per-key"])
    def test_bulk_labels_references_as_upsert_does(
        self, tmp_path: Path, chunk_size: int | None
    ) -> None:
        rows: dict[str, Any] = {
            "works": [{"id": "w2", "title": "Two", "updated_at": 1}],
            "citations": [
                {"citing": "w1", "cited": "w2", "context": "x"},
                {"citing": "w3", "cited": "w1", "context": "y"},
            ],
            "authorship": [{"aid": "a1", "name": "Ann", "work_id": "w3"}],
        }
        upserted = _every_writer(tmp_path, name="upsert")
        upserted.write(**rows)
        bulk = _every_writer(tmp_path, name="bulk", chunk_size=chunk_size)
        bulk.write("bulk", **rows)

        assert bulk.state() == upserted.state()
        assert self._zones(bulk, "w3") == ["ap", "us"]


def _topics(wid: str, version: int, *names: str) -> dict[str, Any]:
    return {
        "id": wid,
        "title": "T",
        "updated_at": version,
        "topics": [{"name": n} for n in names],
    }


W1 = typed_key(["w1"])
W2 = typed_key(["w2"])


class TestSupports:
    """A record's derived output is staged as supports its part holds."""

    def test_derived_output_is_staged_as_supports_never_as_facts(
        self, tmp_path: Path
    ) -> None:
        store = _every_writer(tmp_path)
        store.write(works=[_topics("w1", 1, "t1")])

        assert "Topic" not in {n for n, _ in store.state()[0].items()}
        assert store.edges(HAS_TOPIC) == []
        [topic] = store.supports("Topic")
        assert (topic.writer, topic.root, topic.basis) == ("works", "Work", "recorded")
        assert topic.root_key == W1
        assert topic.zones == ("eu",)
        assert topic.value() == {"name": "t1"}
        [edge] = store.supports(edge_table_name(HAS_TOPIC))
        assert edge.value() == [{"id": "w1"}, {"name": "t1"}, {}]
        part = store.parts("Work")[W1, "works"]
        assert set(part.supports) == {
            (edge_table_name(HAS_TOPIC), edge.key),
            ("Topic", topic.key),
        }

    def test_a_new_record_replaces_its_supports(self, tmp_path: Path) -> None:
        store = _every_writer(tmp_path)
        store.write(works=[_topics("w1", 1, "t1"), _topics("w2", 1, "t1")])

        store.write(works=[_topics("w1", 2, "t2")])

        topics = sorted(
            (s.value()["name"], s.root_key) for s in store.supports("Topic")
        )
        assert topics == [("t1", W2), ("t2", W1)]

    def test_a_record_that_states_an_element_twice_joins_its_many_values(
        self, tmp_path: Path
    ) -> None:
        config = every_writer_config()
        vertices = config["schema"]["core_schema"]["vertex_config"]["vertices"]
        topic = next(v for v in vertices if v["name"] == "Topic")
        topic["properties"].append(
            {"name": "tags", "type": "LIST", "item_type": "STRING", "merge": "union"}
        )
        manifest = GraphManifest.from_config(config)
        manifest.finish_init()
        store = _Store(tmp_path, manifest)
        work = _topics("w1", 1)
        work["topics"] = [
            {"name": "t1", "tags": ["a", "b"]},
            {"name": "t1", "tags": ["b", "c"]},
        ]

        store.write(works=[work])

        [support] = store.supports("Topic")
        assert support.value()["tags"] == ["a", "b", "c"]

    def test_a_tombstone_removes_its_supports(self, tmp_path: Path) -> None:
        store = _every_writer(tmp_path)
        store.write(works=[_topics("w1", 1, "t1")])

        store.write(works=[{"id": "w1", "withdrawn": True, "updated_at": 2}])

        assert store.supports("Topic") == []
        assert store.supports(edge_table_name(HAS_TOPIC)) == []

    def test_a_change_of_supports_alone_is_written(self, tmp_path: Path) -> None:
        store = _every_writer(tmp_path)
        store.write(works=[_topics("w1", 1, "t1")])
        before = store.parts("Work")[W1, "works"].hash

        store.write(works=[_topics("w1", 2, "t2")])

        assert store.parts("Work")[W1, "works"].hash != before
        assert [s.value() for s in store.supports("Topic")] == [{"name": "t2"}]

    def test_bulk_and_sync_stage_the_supports_upsert_does(self, tmp_path: Path) -> None:
        rows: dict[str, Any] = {
            "works": [
                _topics("w1", 1, "t1"),
                _topics("w2", 1, "t1", "t2"),
                _topics("w1", 2, "t2"),
            ],
        }
        upserted = _every_writer(tmp_path, name="upsert")
        upserted.write(**rows)
        bulk = _every_writer(tmp_path, name="bulk")
        bulk.write("bulk", **rows)
        synced = _every_writer(tmp_path, name="sync")
        synced.write(works=[_topics("w2", 1, "t3")])
        synced.write("sync", **rows)

        assert bulk.state() == upserted.state()
        assert synced.state() == upserted.state()

    @pytest.mark.parametrize("reverse", [False, True])
    def test_the_part_holding_supports_does_not_depend_on_defines_order(
        self, reverse: bool
    ) -> None:
        manifest = GraphManifest.from_config(every_writer_config())
        manifest.finish_init()
        core = manifest.require_schema().core_schema
        defines = [
            {"type": "Work", "properties": ["title"]},
            {"type": "Author", "properties": ["name"]},
        ]
        block = ResourceAggregate.model_validate(
            {"defines": defines[::-1] if reverse else defines}
        )
        split = PartSplit(block, core.vertex_config, core.edge_config)

        parts = split.split(
            {
                "Work": [{"id": "w1", "title": "T"}],
                "Author": [{"aid": "a1", "name": "Ann"}],
                "Topic": [{"name": "t1"}],
            },
            None,
        )

        holders = [p.root for p in parts if p.supports]
        assert holders == ["Author"]

    def test_derived_output_with_no_root_to_hold_it_is_refused(self) -> None:
        manifest = GraphManifest.from_config(every_writer_config())
        manifest.finish_init()
        core = manifest.require_schema().core_schema
        works = next(
            r for r in manifest.require_ingestion_model().resources if r.name == "works"
        )
        assert works.aggregate is not None
        split = PartSplit(works.aggregate, core.vertex_config, core.edge_config)

        with pytest.raises(PartError, match="defines no root"):
            split.split({"Topic": [{"name": "t1"}]}, None)

    def test_a_container_writing_a_derived_vertex_is_refused(
        self, tmp_path: Path
    ) -> None:
        store = _every_writer(tmp_path)

        with pytest.raises(PartError, match="no edge of a root it defines reaches"):
            asyncio.run(
                write_container_parts(
                    store.manifest,
                    GraphContainer(
                        vertices={
                            "SourceRecord": [{"uid": "r1"}],
                            "Topic": [{"name": "t1"}],
                        }
                    ),
                    store.conf,
                    writer="landing",
                    stamp={"access_zones": ["eu"]},
                )
            )


def _derive(store: _Store, container: GraphContainer, **kwargs: Any) -> None:
    asyncio.run(
        write_derived(store.manifest.require_schema(), container, store.conf, **kwargs)
    )


class TestDerivedWrite:
    """Reconcile's entry point writes derived types only, each whole by key."""

    def test_it_writes_derived_vertices_and_edges(self, tmp_path: Path) -> None:
        store = _every_writer(tmp_path)
        store.write(works=[{"id": "w1", "title": "One", "updated_at": 1}])

        _derive(
            store,
            GraphContainer(
                vertices={"Topic": [{"name": "t1", "label": "L"}]},
                edges={HAS_TOPIC: [({"id": "w1"}, {"name": "t1"})]},
            ),
        )
        _derive(store, GraphContainer(vertices={"Topic": [{"name": "t1"}]}))

        assert store.vertices("Topic")[("t1",)].get("label") is None
        assert store.edges(HAS_TOPIC) == [({"id": "w1"}, {"name": "t1"})]
        assert store.work("w1")["title"] == "One"

    def test_a_type_not_marked_derived_is_refused_by_name(self, tmp_path: Path) -> None:
        store = _every_writer(tmp_path)

        with pytest.raises(DerivedWriteError, match="Work"):
            _derive(store, GraphContainer(vertices={"Work": [{"id": "w1"}]}))

    def test_an_end_it_names_goes_with_its_last_edge(self, tmp_path: Path) -> None:
        store = _every_writer(tmp_path)
        store.write(works=[{"id": "w1", "title": "One", "updated_at": 1}])
        edges = {
            HAS_TOPIC: [({"id": "w1"}, {"name": "t1"}), ({"id": "w9"}, {"name": "t1"})]
        }
        _derive(
            store, GraphContainer(vertices={"Topic": [{"name": "t1"}]}, edges=edges)
        )
        assert ("w9",) in store.vertices("Work")

        _derive(store, GraphContainer(), removed=GraphContainer(edges=edges))

        assert set(store.vertices("Work")) == {("w1",)}
        assert ("t1",) in store.vertices("Topic")

    def test_a_removed_vertex_keeps_its_key_while_an_edge_touches_it(
        self, tmp_path: Path
    ) -> None:
        store = _every_writer(tmp_path)
        store.write(works=[{"id": "w1", "title": "One", "updated_at": 1}])
        _derive(
            store,
            GraphContainer(
                vertices={"Topic": [{"name": "t1", "label": "L"}, {"name": "t2"}]},
                edges={HAS_TOPIC: [({"id": "w1"}, {"name": "t1"})]},
            ),
        )

        _derive(
            store,
            GraphContainer(),
            removed=GraphContainer(
                vertices={"Topic": [{"name": "t1"}, {"name": "t2"}]}
            ),
        )

        assert store.vertices("Topic") == {("t1",): {"name": "t1"}}
        assert len(store.edges(HAS_TOPIC)) == 1


TAGGED = ("Work", "Topic", "TAGGED")
MENTIONS = ("SourceRecord", "Topic", "mentions")
T1 = {"name": "t1"}


def tagging_config() -> dict[str, Any]:
    """The library where works tag, and the landing mentions, the derived Topic by key."""
    config = every_writer_config()
    core = config["schema"]["core_schema"]
    topic = next(v for v in core["vertex_config"]["vertices"] if v["name"] == "Topic")
    topic["properties"].append(ZONED)
    ref = ("source", "target", "relation")
    core["edge_config"]["edges"] += [
        {**dict(zip(ref, edge_id)), "properties": [ZONED]}
        for edge_id in (TAGGED, MENTIONS)
    ]
    model = config["ingestion_model"]
    works = next(r for r in model["resources"] if r["name"] == "works")
    works["pipeline"].append(
        {"edge": {"from": "Work", "to": "Topic", "relation": "TAGGED"}}
    )
    works["aggregate"]["edges"].append(dict(zip(ref, TAGGED)))
    model["container_writers"][0]["aggregate"]["edges"].append(dict(zip(ref, MENTIONS)))
    return config


def _tagging_store(tmp_path: Path, **kwargs: Any) -> _Store:
    return _Store(tmp_path, _manifest(tagging_config()), **kwargs)


def _land(
    store: _Store,
    uid: str,
    *topics: str,
    removed: bool = False,
    vertices: dict[str, Any] | None = None,
) -> None:
    """Land source record *uid* mentioning *topics*, or remove it."""
    record = {"uid": uid}
    container = GraphContainer(
        vertices={"SourceRecord": [record], **(vertices or {})},
        edges={MENTIONS: [(record, {"name": n}, {}) for n in topics]},
    )
    asyncio.run(
        write_container_parts(
            store.manifest,
            GraphContainer() if removed else container,
            store.conf,
            writer="landing",
            removed={"SourceRecord": [record]} if removed else None,
            stamp={"access_zones": ["eu"]},
        )
    )


class TestEdgesAtADerivedType:
    """A writer's edge names a derived vertex by key; reconcile still owns the vertex."""

    def test_an_edge_creates_the_vertex_by_key_with_its_edges_zones(
        self, tmp_path: Path
    ) -> None:
        store = _tagging_store(tmp_path)

        _land(store, "r1", "t1")

        assert store.edges(MENTIONS) == [({"uid": "r1"}, T1)]
        assert store.vertices("Topic") == {("t1",): {**T1, "access_zones": ["eu"]}}
        assert store.parts("Topic") == {}

    def test_a_vertex_only_edges_name_goes_with_the_last_of_them(
        self, tmp_path: Path
    ) -> None:
        store = _tagging_store(tmp_path)
        _land(store, "r1", "t1", "t2")
        _land(store, "r2", "t1")

        _land(store, "r1", "t3")
        assert set(store.vertices("Topic")) == {("t1",), ("t3",)}

        _land(store, "r2", removed=True)
        assert set(store.vertices("Topic")) == {("t3",)}

    def test_an_edge_leaves_what_reconcile_wrote_alone(self, tmp_path: Path) -> None:
        store = _tagging_store(tmp_path)
        written = {"name": "t1", "label": "L", "access_zones": ["us"]}
        _derive(
            store,
            GraphContainer(vertices={"Topic": [{"name": "t1", "label": "L"}]}),
            stamp={"access_zones": ["us"]},
        )

        _land(store, "r1", "t1")
        assert store.vertices("Topic") == {("t1",): written}

        _land(store, "r1", removed=True)
        assert store.vertices("Topic") == {("t1",): written}

    def test_a_vertex_reconcile_writes_after_the_edge_stays_without_it(
        self, tmp_path: Path
    ) -> None:
        store = _tagging_store(tmp_path)
        _land(store, "r1", "t1")

        # The key alone: nothing in the row tells it from the edge's reference.
        _derive(
            store,
            GraphContainer(vertices={"Topic": [T1]}),
            stamp={"access_zones": ["us"]},
        )
        _land(store, "r1", removed=True)

        assert store.vertices("Topic") == {("t1",): {**T1, "access_zones": ["us"]}}

    @pytest.mark.parametrize("edge_first", [True, False])
    def test_a_vertex_goes_once_reconcile_and_every_edge_let_go(
        self, tmp_path: Path, edge_first: bool
    ) -> None:
        store = _tagging_store(tmp_path)
        _land(store, "r1", "t1")
        _derive(
            store,
            GraphContainer(vertices={"Topic": [{"name": "t1", "label": "L"}]}),
            stamp={"access_zones": ["us"]},
        )

        def retire() -> None:
            _derive(
                store,
                GraphContainer(),
                removed=GraphContainer(vertices={"Topic": [T1]}),
            )

        if edge_first:
            _land(store, "r1", removed=True)
            assert ("t1",) in store.vertices("Topic")
            retire()
        else:
            retire()
            assert store.vertices("Topic") == {("t1",): {**T1, "access_zones": ["eu"]}}
            _land(store, "r1", removed=True)

        assert store.vertices("Topic") == {}
        assert store.parts("Topic") == {}

    def test_a_container_names_a_derived_vertex_by_its_key_only(
        self, tmp_path: Path
    ) -> None:
        store = _tagging_store(tmp_path)

        _land(store, "r1", "t1", vertices={"Topic": [T1]})
        assert ("t1",) in store.vertices("Topic")

        with pytest.raises(PartError, match=r"sets \['label'\] of 'Topic'"):
            _land(store, "r1", "t1", vertices={"Topic": [{**T1, "label": "L"}]})

    @pytest.mark.parametrize("chunk_size", [None, 1], ids=["one-chunk", "per-key"])
    def test_bulk_and_sync_write_the_edges_upsert_does(
        self, tmp_path: Path, chunk_size: int | None
    ) -> None:
        rows: dict[str, Any] = {
            "works": [
                _topics("w1", 1, "t1", "t2"),
                _topics("w2", 1, "t1"),
                _topics("w1", 2, "t3"),
            ],
        }
        upserted = _tagging_store(tmp_path, name="upsert")
        upserted.write(**rows)
        bulk = _tagging_store(tmp_path, name="bulk", chunk_size=chunk_size)
        bulk.write("bulk", **rows)
        synced = _tagging_store(tmp_path, name="sync", chunk_size=chunk_size)
        synced.write(works=[_topics("w2", 0, "t4")])
        synced.write("sync", **rows)

        assert set(upserted.vertices("Topic")) == {("t1",), ("t3",)}
        assert upserted.vertices("Topic")[("t1",)]["access_zones"] == ["eu"]
        assert bulk.state() == upserted.state()
        assert synced.state() == upserted.state()


class _Stop(RuntimeError):
    pass


def _stop_at(monkeypatch: pytest.MonkeyPatch, owner: Any, name: str, call: int) -> None:
    """Make *owner*.*name* raise on its *call*-th call, as a stopped run would."""
    real = getattr(owner, name)
    calls = {"n": 0}

    def stopping(*args: Any, **kwargs: Any) -> Any:
        calls["n"] += 1
        if calls["n"] == call:
            raise _Stop(name)
        return real(*args, **kwargs)

    monkeypatch.setattr(owner, name, stopping)


class TestResume:
    def test_a_stopped_sync_resumes_to_the_uninterrupted_version(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from graflo.db.graph_tables.connection import GraphTablesConnection

        store = _Store(tmp_path, name="sync", chunk_size=1)
        store.write(works=STREAM["works"][:3])
        with monkeypatch.context() as patch:
            _stop_at(patch, GraphTablesConnection, "write_parts", 3)
            with pytest.raises(_Stop):
                store.write("sync", staging="sync-stage", **STREAM)

        store.write("sync", staging="sync-stage", **STREAM)

        assert store.state() == TestModes()._upserted(tmp_path).state()

    def test_a_sync_stopped_after_a_chunk_but_before_its_ledger_entry_resumes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from graflo.hq.bulk.ledger import RunLedger

        store = _Store(tmp_path, name="sync", chunk_size=1)
        store.write(works=STREAM["works"][:3])
        with monkeypatch.context() as patch:
            _stop_at(patch, RunLedger, "committed", 2)
            with pytest.raises(_Stop):
                store.write("sync", staging="sync-stage", **STREAM)

        store.write("sync", staging="sync-stage", **STREAM)

        assert store.state() == TestModes()._upserted(tmp_path).state()

    def test_a_bulk_run_stopped_while_expanding_resumes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from graflo.hq.tables import part_stage

        store = _Store(tmp_path, name="bulk", define=False, chunk_size=1)
        with monkeypatch.context() as patch:
            _stop_at(patch, part_stage, "_stage_chunk", 2)
            with pytest.raises(_Stop):
                store.write("bulk", staging="bulk-stage", **STREAM)

        store.write("bulk", staging="bulk-stage", **STREAM)

        assert store.state() == TestModes()._upserted(tmp_path).state()
