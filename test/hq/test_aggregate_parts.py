"""A maintained manifest written in upsert mode: each record replaces its part.

A part is one writer's share of one root: its property group, its members and
its member edges. A new record of the root replaces the part, a tombstone
removes it, an older version is skipped, and two writers of one root keep
their groups and zones apart.
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import pytest
from suthing import FileHandle

from graflo.architecture.contract.ingestion.aggregate import AggregateChoices
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.aspects import LiftSpec, plan_lift
from graflo.architecture.tables.aggregates import AGGREGATE_COLUMNS, Part, VersionError
from graflo.architecture.tables.layout import edge_table_name
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.parts import MixedZonesError
from graflo.hq.tables.read import iter_version, parquet_source, sql_ident
from graflo.hq.tables.store import TablesStore
from test.architecture.test_aggregate_lift import _config as _library_config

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

ZONES = {"works": ["eu"], "metrics": ["us"]}


def _manifest(config: dict[str, Any] | None = None) -> GraphManifest:
    manifest = GraphManifest.from_config(copy.deepcopy(config or CONFIG))
    manifest.finish_init()
    return manifest


def _stamp(resource: str, record: dict[str, Any]) -> dict[str, Any]:
    return {"access_zones": record.get("zones", ZONES[resource])}


class _Store:
    """A graph-tables store and the manifest written into it."""

    def __init__(self, tmp_path: Path, manifest: GraphManifest | None = None) -> None:
        self.manifest = manifest or _manifest()
        self.conf = GraphTablesConfig(root=tmp_path / "store")
        self.engine = GraphEngine()
        self.engine.define_schema(self.manifest, self.conf)
        self.store = TablesStore(tmp_path / "store")

    def write(self, **rows: list[dict[str, Any]]) -> None:
        registry = DataSourceRegistry()
        for resource, records in rows.items():
            registry.register(
                DataSourceFactory.create_in_memory_data_source(
                    data=copy.deepcopy(records)
                ),
                resource_name=resource,
            )
        self.engine.ingest(
            self.manifest,
            self.conf,
            IngestionParams(stamp_for=_stamp if self._zoned else None),
            data_source_registry=registry,
        )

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

    def test_one_writer_s_records_of_a_root_under_two_zones_are_refused(
        self, tmp_path: Path
    ) -> None:
        store = _Store(tmp_path)

        with pytest.raises(MixedZonesError, match="different zones"):
            store.write(
                metrics=[
                    {"id": "w1", "cited_by": 1},
                    {"id": "w1", "cited_by": 2, "zones": ["other"]},
                ]
            )


class TestRefusals:
    def _ingest(self, manifest: GraphManifest, tmp_path: Path, **params: Any) -> None:
        store = _Store(tmp_path, manifest)
        store.engine.ingest(
            manifest,
            store.conf,
            IngestionParams(**params),
            data_source_registry=DataSourceRegistry(),
        )

    def test_a_merge_by_union_is_refused(self, tmp_path: Path) -> None:
        config = copy.deepcopy(CONFIG)
        work = config["schema"]["core_schema"]["vertex_config"]["vertices"][0]
        work["properties"].append(
            {"name": "tags", "type": "LIST", "item_type": "STRING", "merge": "union"}
        )

        with pytest.raises(ValueError, match=r"Work\.tags merges by union"):
            self._ingest(_manifest(config), tmp_path)

    def test_dynamic_edges_are_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="dynamic_edges"):
            self._ingest(_manifest(), tmp_path, dynamic_edges=True)

    def test_bulk_and_sync_are_not_implemented_yet(self, tmp_path: Path) -> None:
        for mode in ("bulk", "sync"):
            with pytest.raises(NotImplementedError, match=f"{mode} mode"):
                self._ingest(
                    _manifest(), tmp_path / mode, mode=mode, staging_dir=tmp_path / "s"
                )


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


class TestOwnedEdges:
    def test_a_record_of_a_root_replaces_its_member_edges(self, tmp_path: Path) -> None:
        store = _Store(tmp_path, _library())
        store.write(authorship=[{"aid": "a1", "name": "Ann", "work_id": "w1"}])

        store.write(authorship=[{"aid": "a1", "name": "Ann", "work_id": "w2"}])

        [(source, target)] = store.edges(AUTHORED)
        assert (source["aid"], target["id"]) == ("a1", "w2")
        [part] = store.parts("Author").values()
        assert len(part.member_edges) == 1
