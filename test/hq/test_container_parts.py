"""A container that defines a root type replaces the container writer's parts.

On a maintained manifest a root type marked ``writer: container`` is written
by ``write_container(defines=...)``: each root the container holds replaces
its part, the roots named as removed lose it, and what no part can hold is
refused before anything is written.
"""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.pipeline.runtime.parts import PartError
from graflo.connections.grafeo import GrafeoConfig
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.hq.container_write import ContainerWriteReport, write_container
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.tables.store import TablesStore
from test.hq.test_aggregate_parts import _Store

DERIVED_FROM = ("Assertion", "SourceRecord", "wasDerivedFrom")
MENTIONS = ("Assertion", "Concept", "mentions")
CITES = ("SourceRecord", "SourceRecord", "cites")
ZONES = {"access_zones": ["eu"]}

CONFIG: dict[str, Any] = {
    "maintained": True,
    "schema": {
        "metadata": {"name": "landing", "version": "1.0.0"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "SourceRecord",
                        "properties": [
                            {"name": "uid", "type": "STRING"},
                            {"name": "text", "type": "STRING"},
                            {
                                "name": "access_zones",
                                "type": "LIST",
                                "item_type": "STRING",
                                "reserved": True,
                            },
                        ],
                        "identity": ["uid"],
                        "writer": "container",
                    },
                    {
                        "name": "Assertion",
                        "properties": [{"name": "claim", "type": "STRING"}],
                        "hash_identity_properties": ["claim"],
                        "member_of": {
                            "type": "SourceRecord",
                            "via": {
                                "source": "Assertion",
                                "target": "SourceRecord",
                                "relation": "wasDerivedFrom",
                            },
                        },
                    },
                    {
                        "name": "Concept",
                        "properties": [
                            {"name": "name", "type": "STRING"},
                            {"name": "label", "type": "STRING"},
                        ],
                        "identity": ["name"],
                    },
                ]
            },
            "edge_config": {
                "edges": [
                    {"source": a, "target": b, "relation": r}
                    for a, b, r in (DERIVED_FROM, MENTIONS, CITES)
                ]
            },
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "concepts",
                "pipeline": [{"vertex": "Concept"}],
                "aggregate": {
                    "defines": [{"type": "Concept", "properties": ["label"]}]
                },
            }
        ]
    },
}


def _manifest() -> GraphManifest:
    manifest = GraphManifest.from_config(copy.deepcopy(CONFIG))
    manifest.finish_init()
    return manifest


def _assertion(claim: str, record: str) -> dict[str, Any]:
    # A writer that is not a cast forms a member's key itself.
    return {"id": f"{record}/{claim}", "claim": claim}


def _container(
    records: dict[str, list[str]],
    *,
    mentions: dict[str, str] | None = None,
    cites: Sequence[tuple[str, str]] = (),
) -> GraphContainer:
    assertions = [_assertion(c, r) for r, claims in records.items() for c in claims]
    concepts = sorted(set((mentions or {}).values()))
    return GraphContainer(
        vertices={
            "SourceRecord": [{"uid": r, "text": f"text of {r}"} for r in records],
            "Assertion": assertions,
            "Concept": [{"name": c} for c in concepts],
        },
        edges={
            DERIVED_FROM: [
                ({"id": a["id"]}, {"uid": a["id"].split("/")[0]}) for a in assertions
            ],
            MENTIONS: [
                ({"id": a["id"]}, {"name": mentions[a["claim"]]})
                for a in assertions
                if mentions and a["claim"] in mentions
            ],
            CITES: [({"uid": s}, {"uid": t}) for s, t in cites],
        },
    )


def _write(
    store: _Store, container: GraphContainer, **kwargs: Any
) -> ContainerWriteReport:
    schema = store.manifest.require_schema()
    return asyncio.run(
        write_container(
            schema,
            container,
            store.conf,
            defines=kwargs.pop("defines", "SourceRecord"),
            stamp=kwargs.pop("stamp", ZONES),
            **kwargs,
        )
    )


@pytest.fixture
def store(tmp_path: Path) -> _Store:
    return _Store(tmp_path, _manifest())


def _claims(store: _Store) -> set[str]:
    return {doc["claim"] for doc in store.vertices("Assertion").values()}


class TestReplace:
    def test_each_root_holds_its_members_and_edges(self, store: _Store) -> None:
        report = _write(
            store,
            _container(
                {"r1": ["a", "b"], "r2": ["c"]},
                mentions={"a": "x"},
                cites=[("r1", "r2")],
            ),
        )
        assert report.parts is not None
        assert report.parts.written == {"SourceRecord": 2}
        parts = store.parts("SourceRecord")
        assert {(k, w) for k, w in parts} == {(k, "container") for k, _ in parts}
        by_root = {p.key: p for p in parts.values()}
        assert sorted(len(p.members) for p in by_root.values()) == [1, 2]
        assert _claims(store) == {"a", "b", "c"}
        assert store.vertices("SourceRecord")[("r1",)]["access_zones"] == ["eu"]
        # The reference carries its key only, unstamped.
        assert store.vertices("Concept")[("x",)].get("label") is None
        assert len(store.edges(CITES)) == 1

    def test_a_second_write_replaces_a_root_and_leaves_the_others(
        self, store: _Store
    ) -> None:
        _write(store, _container({"r1": ["a", "b"], "r2": ["c"]}))
        report = _write(store, _container({"r1": ["d"]}))
        assert report.parts is not None
        assert report.parts.written == {"SourceRecord": 1}
        assert _claims(store) == {"c", "d"}
        assert len(store.edges(DERIVED_FROM)) == 2

    def test_writing_the_same_container_twice_changes_nothing(
        self, store: _Store
    ) -> None:
        container = _container({"r1": ["a"]}, mentions={"a": "x"})
        _write(store, container)
        before = store.state()
        report = _write(store, container)
        assert report.parts is not None
        assert report.parts.unchanged == {"SourceRecord": 1}
        assert store.state() == before

    def test_a_removed_root_loses_its_part_and_members(self, store: _Store) -> None:
        _write(store, _container({"r1": ["a"], "r2": ["b"]}))
        report = _write(store, _container({}), removed=[{"uid": "r1"}])
        assert report.parts is not None
        assert report.parts.removed == {"SourceRecord": 1}
        assert set(store.vertices("SourceRecord")) == {("r2",)}
        assert _claims(store) == {"b"}

    def test_a_root_another_root_cites_keeps_its_key_when_removed(
        self, store: _Store
    ) -> None:
        _write(store, _container({"r1": ["a"], "r2": ["b"]}, cites=[("r2", "r1")]))
        _write(store, _container({}), removed=[{"uid": "r1"}])
        assert store.vertices("SourceRecord")[("r1",)].get("text") is None
        assert _claims(store) == {"b"}

    def test_a_removed_root_takes_the_vertices_only_it_named(
        self, store: _Store
    ) -> None:
        _write(store, _container({"r1": ["a"]}, mentions={"a": "x"}))
        _write(store, _container({}), removed=[{"uid": "r1"}])
        assert store.vertices("Concept") == {}

    def test_a_resource_and_the_container_write_one_store(self, store: _Store) -> None:
        store.write(
            concepts=[
                {
                    "name": "x",
                    "label": "X",
                }
            ]
        )
        _write(store, _container({"r1": ["a"]}, mentions={"a": "x"}))
        assert store.vertices("Concept")[("x",)]["label"] == "X"
        assert set(store.parts("Concept")) == {
            (k, "concepts") for k, _ in store.parts("Concept")
        }


class TestRefusals:
    @pytest.mark.parametrize(
        ("container", "message"),
        [
            pytest.param(
                GraphContainer(
                    vertices={"SourceRecord": [{"uid": "r1"}, {"uid": "r1"}]}
                ),
                "holds SourceRecord r1 twice",
                id="root-twice",
            ),
            pytest.param(
                GraphContainer(
                    vertices={
                        "SourceRecord": [{"uid": "r1"}],
                        "Assertion": [{"claim": "a"}],
                    }
                ),
                "'Assertion' document carries no key",
                id="member-without-key",
            ),
            pytest.param(
                GraphContainer(
                    vertices={
                        "SourceRecord": [{"uid": "r1"}],
                        "Assertion": [_assertion("a", "r1")],
                    }
                ),
                "reached from no 'SourceRecord'",
                id="member-reached-from-no-root",
            ),
            pytest.param(
                GraphContainer(
                    vertices={
                        "SourceRecord": [{"uid": "r1"}, {"uid": "r2"}],
                        "Assertion": [_assertion("a", "r1")],
                    },
                    edges={
                        DERIVED_FROM: [
                            ({"id": "r1/a"}, {"uid": "r1"}),
                            ({"id": "r1/a"}, {"uid": "r2"}),
                        ]
                    },
                ),
                "a member has one root",
                id="member-reached-from-two",
            ),
            pytest.param(
                GraphContainer(
                    vertices={"SourceRecord": [{"uid": "r1"}]},
                    edges={DERIVED_FROM: [({"id": "r1/a"}, {"uid": "r1"})]},
                ),
                "which it does not carry",
                id="via-to-a-member-not-carried",
            ),
            pytest.param(
                GraphContainer(
                    vertices={"SourceRecord": [{"uid": "r1"}]},
                    edges={CITES: [({"uid": "r8"}, {"uid": "r9"})]},
                ),
                "neither end is a root it defines",
                id="edge-touching-no-root",
            ),
            pytest.param(
                GraphContainer(
                    vertices={
                        "SourceRecord": [{"uid": "r1"}],
                        "Assertion": [_assertion("a", "r1")],
                        "Concept": [{"name": "x", "label": "X"}],
                    },
                    edges={
                        DERIVED_FROM: [({"id": "r1/a"}, {"uid": "r1"})],
                        MENTIONS: [({"id": "r1/a"}, {"name": "x"})],
                    },
                ),
                "by its key only",
                id="reference-with-properties",
            ),
            pytest.param(
                GraphContainer(
                    vertices={
                        "SourceRecord": [{"uid": "r1"}],
                        "Concept": [{"name": "x"}],
                    },
                ),
                "which no edge of a root it defines reaches",
                id="reference-reached-by-no-edge",
            ),
        ],
    )
    def test_what_no_part_holds_is_refused_before_anything_is_written(
        self, store: _Store, container: GraphContainer, message: str
    ) -> None:
        with pytest.raises(PartError, match=message):
            _write(store, container)
        assert TablesStore(store.root).latest() is None or not store.parts(
            "SourceRecord"
        )

    def test_a_removed_root_the_container_writes_is_refused(
        self, store: _Store
    ) -> None:
        with pytest.raises(PartError, match="writes SourceRecord r1 and removes it"):
            _write(store, _container({"r1": ["a"]}), removed=[{"uid": "r1"}])

    def test_removed_names_roots_by_key_only(self, store: _Store) -> None:
        with pytest.raises(PartError, match="by key"):
            _write(store, _container({}), removed=[{"uid": "r1", "text": "t"}])

    def test_a_maintained_schema_needs_defines(self, store: _Store) -> None:
        with pytest.raises(ValueError, match="name the root type"):
            _write(store, _container({"r1": []}), defines=None)

    def test_removed_needs_defines(self, tmp_path: Path) -> None:
        schema = _manifest().require_schema()
        with pytest.raises(ValueError, match="give it"):
            asyncio.run(
                write_container(
                    schema,
                    GraphContainer(),
                    GraphTablesConfig(root=tmp_path / "s"),
                    removed=[{"uid": "r1"}],
                )
            )

    def test_defines_names_a_type_marked_writer_container(self, store: _Store) -> None:
        with pytest.raises(ValueError, match="does not mark writer: container"):
            _write(store, _container({}), defines="Concept")

    def test_defines_writes_into_graph_tables_only(self) -> None:
        schema = _manifest().require_schema()
        with pytest.raises(ValueError, match="kept by graph tables only"):
            asyncio.run(
                write_container(
                    schema,
                    GraphContainer(),
                    GrafeoConfig(database="gf_unused"),
                    defines="SourceRecord",
                )
            )

    def test_a_container_without_marks_is_a_plain_upsert(self, tmp_path: Path) -> None:
        config = copy.deepcopy(CONFIG)
        vertices = config["schema"]["core_schema"]["vertex_config"]["vertices"]
        del vertices[0]["writer"]
        del vertices[1]["member_of"]
        del config["maintained"]
        del config["ingestion_model"]
        manifest = GraphManifest.from_config(config)
        manifest.finish_init()
        conf = GraphTablesConfig(root=tmp_path / "plain")
        GraphEngine().define_schema(manifest, conf)
        report = asyncio.run(
            write_container(
                manifest.require_schema(),
                _container({"r1": ["a"]}),
                conf,
                stamp=ZONES,
            )
        )
        assert report.parts is None
        assert report.vertices["SourceRecord"] == 1
