"""A graph-tables store holds the graph of one kind of manifest.

What a maintained manifest wrote a plain one never removes, and the reverse, so
a run of the other kind is refused before it writes anything.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.tables.version import VersionSchema
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.data_source.memory import InMemoryDataSource
from graflo.data_source.registry import DataSourceRegistry
from graflo.db.manager import ConnectionManager, write_run
from graflo.hq.container_write import write_container, write_container_parts
from graflo.hq.derived_write import write_derived
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.api import GraphTables
from graflo.hq.tables.store import TablesStore

OTHER_KIND = "neither removes what the other wrote"
Write = Callable[[GraphTablesConfig, str], None]


def _manifest(maintained: bool, *, near: bool = False) -> GraphManifest:
    """Units, written by a resource and, on a maintained manifest, a container writer.

    With *near*, one unit may be near another, which on a maintained manifest is derived.
    """
    unit = {
        "name": "Unit",
        "properties": [
            {"name": "uid", "type": "STRING"},
            {"name": "label", "type": "STRING"},
            {"name": "note", "type": "STRING"},
        ],
        "identity": ["uid"],
    }
    edge: dict[str, Any] = {"source": "Unit", "target": "Unit", "relation": "near"}
    edges = [{**edge, "derived": maintained}] if near else []
    resource: dict[str, Any] = {
        "name": "units",
        "pipeline": [
            {
                "vertex": "Unit",
                "from": {"uid": "uid", "label": "label"},
                "extraction_scope": "mapped_only",
            }
        ],
    }
    model: dict[str, Any] = {"resources": [resource]}
    if maintained:
        resource["aggregate"] = {"defines": [{"type": "Unit", "properties": ["label"]}]}
        model["container_writers"] = [
            {
                "name": "landing",
                "aggregate": {"defines": [{"type": "Unit", "properties": ["note"]}]},
            }
        ]
    manifest = GraphManifest.from_config(
        {
            "maintained": maintained,
            "schema": {
                "metadata": {"name": "units", "version": "1.0.0"},
                "core_schema": {
                    "vertex_config": {"vertices": [unit]},
                    "edge_config": {"edges": edges},
                },
            },
            "ingestion_model": model,
        }
    )
    manifest.finish_init()
    return manifest


PLAIN, MAINTAINED = _manifest(False), _manifest(True)


def _ingest(manifest: GraphManifest, mode: Literal["upsert", "sync", "bulk"]) -> Write:
    def write(conf: GraphTablesConfig, uid: str) -> None:
        registry = DataSourceRegistry()
        registry.register(
            InMemoryDataSource(data=[{"uid": uid, "label": "x"}]), "units"
        )
        staging = Path(str(conf.root)).parent / f"staging-{uid}"
        GraphEngine().ingest(
            manifest=manifest,
            target_db_config=conf,
            ingestion_params=IngestionParams(
                mode=mode, staging_dir=None if mode == "upsert" else staging
            ),
            data_source_registry=registry,
        )

    return write


def _unit(uid: str) -> GraphContainer:
    return GraphContainer(vertices={"Unit": [{"uid": uid, "note": "n"}]})


def _plain_container(conf: GraphTablesConfig, uid: str) -> None:
    asyncio.run(write_container(PLAIN, _unit(uid), conf))


def _parts(conf: GraphTablesConfig, uid: str) -> None:
    asyncio.run(write_container_parts(MAINTAINED, _unit(uid), conf, writer="landing"))


PLAIN_WRITES = {
    "container": _plain_container,
    "upsert": _ingest(PLAIN, "upsert"),
    "bulk": _ingest(PLAIN, "bulk"),
}
MAINTAINED_WRITES = {
    "container": _parts,
    "upsert": _ingest(MAINTAINED, "upsert"),
    "sync": _ingest(MAINTAINED, "sync"),
}


@pytest.fixture
def conf(tmp_path: Path) -> GraphTablesConfig:
    return GraphTablesConfig(root=str(tmp_path / "store"))


def _units(conf: GraphTablesConfig) -> list[str]:
    with ConnectionManager(connection_config=conf) as db:
        return sorted(row["uid"] for row in db.fetch_docs("Unit"))


def _refused(conf: GraphTablesConfig, write: Write) -> None:
    store = TablesStore(conf.root)
    head = store.latest()
    with pytest.raises(ValueError, match=OTHER_KIND):
        write(conf, "other")
    assert (store.latest(), _units(conf)) == (head, ["first"])


@pytest.mark.parametrize("write", PLAIN_WRITES.values(), ids=PLAIN_WRITES)
def test_a_plain_write_of_a_maintained_graph_is_refused(
    conf: GraphTablesConfig, write: Write
) -> None:
    _parts(conf, "first")
    _refused(conf, write)


@pytest.mark.parametrize("write", MAINTAINED_WRITES.values(), ids=MAINTAINED_WRITES)
def test_a_maintained_write_of_a_plain_graph_is_refused(
    conf: GraphTablesConfig, write: Write
) -> None:
    _plain_container(conf, "first")
    _refused(conf, write)


def test_a_derived_write_of_a_plain_graph_is_refused(conf: GraphTablesConfig) -> None:
    _plain_container(conf, "first")

    def derive(target: GraphTablesConfig, _uid: str) -> None:
        schema = MAINTAINED.require_schema()
        asyncio.run(write_derived(schema, GraphContainer(), target))

    _refused(conf, derive)


@pytest.mark.parametrize(
    ("first", "then"),
    [(_plain_container, _plain_container), (_parts, MAINTAINED_WRITES["sync"])],
    ids=["plain", "maintained"],
)
def test_a_write_of_the_same_kind_goes_on(
    conf: GraphTablesConfig, first: Write, then: Write
) -> None:
    first(conf, "a")
    then(conf, "b")
    assert _units(conf) == ["a", "b"]


def test_a_run_that_writes_an_empty_store_has_one_kind(
    conf: GraphTablesConfig,
) -> None:
    with (
        pytest.raises(ValueError, match=OTHER_KIND),
        write_run(conf, PLAIN.require_schema()),
    ):
        _parts(conf, "a")
        _plain_container(conf, "b")
    assert TablesStore(conf.root).open().latest() is None


def test_a_store_emptied_of_its_graph_takes_the_other_kind(
    conf: GraphTablesConfig,
) -> None:
    _parts(conf, "a")
    asyncio.run(
        write_container_parts(
            MAINTAINED,
            GraphContainer(),
            conf,
            writer="landing",
            removed={"Unit": [{"uid": "a"}]},
        )
    )
    store = TablesStore(conf.root)
    head = store.latest()
    assert head is not None and store.version_schema(head).maintained is None

    _plain_container(conf, "b")
    assert _units(conf) == ["b"]


NEAR = GraphContainer(
    edges={("Unit", "Unit", "near"): [({"uid": "a"}, {"uid": "b"}, {})]}
)


def test_a_graph_of_derived_edges_alone_is_a_maintained_one(
    conf: GraphTablesConfig,
) -> None:
    maintained, plain = _manifest(True, near=True), _manifest(False, near=True)
    asyncio.run(write_derived(maintained.require_schema(), NEAR, conf))

    with pytest.raises(ValueError, match=OTHER_KIND):
        asyncio.run(write_container(plain, _unit("c"), conf))
    asyncio.run(write_container_parts(maintained, _unit("c"), conf, writer="landing"))
    assert _units(conf) == ["a", "b", "c"]


def test_a_plain_graph_of_edges_declared_derived_is_a_plain_one(
    conf: GraphTablesConfig,
) -> None:
    """The run's claim says the kind, not what the rows look like."""
    schema = _manifest(True, near=True).require_schema()
    core = schema.core_schema
    assert core.edge_config.edges[0].derived
    plain = _manifest(False, near=True)
    asyncio.run(write_container(plain, _unit("a"), conf))
    asyncio.run(write_container(plain, _unit("b"), conf))
    asyncio.run(write_container(plain, NEAR, conf))
    store = TablesStore(conf.root)
    head = store.latest()
    assert head is not None
    snapshot = store.snapshot(head)
    assert snapshot.maintained is False
    assert VersionSchema(schema, snapshot).maintained is False


@pytest.mark.parametrize(("write", "kind"), [(_parts, True), (_plain_container, False)])
def test_a_version_that_records_no_kind_is_told_by_its_parts(
    conf: GraphTablesConfig, write: Write, kind: bool
) -> None:
    write(conf, "a")
    store = TablesStore(conf.root)
    head = store.latest()
    assert head is not None and store.snapshot(head).maintained is kind
    unrecorded = store.snapshot(head).model_copy(update={"maintained": None})
    schema = store.version_schema(head).authored
    assert VersionSchema(schema, unrecorded).maintained is kind


def test_a_plain_graph_does_not_become_maintained_by_extending_it(
    conf: GraphTablesConfig,
) -> None:
    plain = _manifest(False, near=True)
    asyncio.run(write_container(plain, _unit("a"), conf))
    asyncio.run(write_container(plain, _unit("b"), conf))
    asyncio.run(write_container(plain, NEAR, conf))
    with pytest.raises(ValueError, match=OTHER_KIND):
        GraphTables(conf.root).extend(_manifest(True, near=True).require_schema())
