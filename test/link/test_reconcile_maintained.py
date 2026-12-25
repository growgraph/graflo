"""On a maintained manifest, reconcile writes and deletes stated edges as derived types."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types.container import GraphContainer
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.db.graph_tables.connection import GraphTablesConnection
from graflo.db.manager import ConnectionManager
from graflo.hq.container_write import define_schema
from graflo.hq.tables.parts import DerivedWriteError
from graflo.hq.tables.store import TablesStore
from graflo.link import reconcile as reconcile_module
from graflo.link.assertions import Evidence
from graflo.link.reconcile import _Read, reconcile
from graflo.link.statements import Statement, entity_key
from test.link.test_link_restamp import ZONE, _schema

RUNS = ("Unit", "Release", "runs")
LABEL = "Unit-runs-Release"


def _maintained(derived: bool | None) -> GraphManifest:
    """The fleet manifest, lifted, with ``runs`` marked derived, another edge, or none (``None``)."""
    config: dict[str, Any] = GraphManifest(graph_schema=_schema()).to_dict()
    config["maintained"] = True
    core = config["schema"]["core_schema"]
    if derived is not None:
        marked = next(
            e
            for e in core["edge_config"]["edges"]
            if ((e["source"], e["target"], e.get("relation")) == RUNS) == derived
        )
        marked["derived"] = True
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()
    return manifest


def _key(field: str, value: str) -> str:
    return entity_key({field: value}, [field])


def _read(*_: Any) -> _Read:
    """U-1 runs R-2 now; the stored U-1 runs R-1 is stated too, and no longer holds."""
    statement = Statement(
        id="s1",
        vertex_type="Unit",
        key=_key("serial", "U-1"),
        slot="runs",
        kind="relation",
        value=_key("rid", "R-2"),
        target_type="Release",
        record="m1",
    )
    stale = (_key("serial", "U-1"), _key("rid", "R-1"))
    return _Read(
        found=Evidence(
            statements=[statement], reserved={"s1": {"access_zones": ["eu"]}}
        ),
        when=None,
        stated={LABEL: {stale, (statement.key, str(statement.value))}},
        stored={LABEL: {stale: {"access_zones": ["eu"]}}},
        deletes=True,
    )


def _patched(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    async def write_derived_groups(
        schema: Any,
        groups: list[tuple[GraphContainer, Any]],
        conn_conf: Any,
        **kwargs: Any,
    ) -> None:
        calls.append({"groups": groups, **kwargs})

    async def write_container(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a maintained manifest is never written as a container")

    monkeypatch.setattr(reconcile_module, "_read", _read)
    monkeypatch.setattr(reconcile_module, "write_derived_groups", write_derived_groups)
    monkeypatch.setattr(reconcile_module, "write_container", write_container)
    return calls


def test_stated_edges_go_through_the_derived_write(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _patched(monkeypatch)

    report = asyncio.run(
        reconcile(_maintained(derived=True), GraphTablesConfig(root=tmp_path))
    )

    assert report.removed == {"runs": 1} and report.written == {"runs": 1}
    (call,) = calls
    assert call["removed"] == GraphContainer(
        edges={RUNS: [({"serial": "U-1"}, {"rid": "R-1"})]}
    )
    assert call["groups"] == [
        (
            GraphContainer(edges={RUNS: [({"serial": "U-1"}, {"rid": "R-2"}, {})]}),
            {"access_zones": ["eu"]},
        )
    ]


def _two_stamps(*_: Any) -> _Read:
    """Two units run releases under two zones: two groups, besides a stale edge."""
    read = _read()
    other = Statement(
        id="s2",
        vertex_type="Unit",
        key=_key("serial", "U-2"),
        slot="runs",
        kind="relation",
        value=_key("rid", "R-3"),
        target_type="Release",
        record="m2",
    )
    read.found.statements.append(other)
    read.found.reserved.update(
        {"s1": {"access_zones": [1]}, "s2": {"access_zones": [2]}}
    )
    read.stated[LABEL].add((other.key, str(other.value)))
    return read


def test_a_failure_mid_reconcile_leaves_the_store_as_it_was(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = _maintained(derived=True)
    conf = GraphTablesConfig(root=tmp_path)
    define_schema(manifest.require_schema(), conf, False)
    before = TablesStore(tmp_path).latest()
    monkeypatch.setattr(reconcile_module, "_read", _two_stamps)
    calls: list[int] = []
    write = GraphTablesConnection.write_derived

    def failing(self: Any, container: Any, removed: Any) -> None:
        calls.append(1)
        if len(calls) == 3:
            raise RuntimeError("stopped mid-reconcile")
        write(self, container, removed)

    monkeypatch.setattr(GraphTablesConnection, "write_derived", failing)

    with pytest.raises(RuntimeError, match="stopped mid-reconcile"):
        asyncio.run(reconcile(manifest, conf))

    assert len(calls) == 3
    assert TablesStore(tmp_path).latest() == before


@pytest.mark.parametrize("derived", [False, None], ids=["another edge", "no edge"])
def test_a_stated_edge_not_marked_derived_is_refused(
    derived: bool | None, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(reconcile_module, "_read", _read)

    with pytest.raises(DerivedWriteError, match="runs"):
        asyncio.run(
            reconcile(_maintained(derived=derived), GraphTablesConfig(root=tmp_path))
        )


def _stating(
    monkeypatch: pytest.MonkeyPatch, **given: tuple[str, dict[str, Any]]
) -> None:
    """The graph's statements: each id's release run by U-1, and its reserved properties."""
    found = Evidence(
        statements=[
            Statement(
                id=sid,
                vertex_type="Unit",
                key=_key("serial", "U-1"),
                slot="runs",
                kind="relation",
                value=_key("rid", rid),
                target_type="Release",
                record=f"m-{sid}",
            )
            for sid, (rid, _) in given.items()
        ],
        reserved={sid: reserved for sid, (_, reserved) in given.items()},
    )
    monkeypatch.setattr(reconcile_module, "read_statements", lambda *_, **__: found)


def _stored(conf: GraphTablesConfig) -> dict[str, list[int]]:
    """The zones of each release U-1 runs, as stored."""
    with ConnectionManager(connection_config=conf) as conn:
        rows = conn.fetch_all_edges("Unit", "Release", "runs")
    return {row[1]["rid"]: sorted(row[2][ZONE]) for row in rows}


def _zone(*zones: int) -> dict[str, Any]:
    return {ZONE: list(zones)}


def test_a_derived_edge_goes_with_its_last_statement(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest, conf = _maintained(derived=True), GraphTablesConfig(root=tmp_path)
    define_schema(manifest.require_schema(), conf, False)
    _stating(monkeypatch, s1=("R-1", _zone(1)), s2=("R-1", _zone(1)))
    asyncio.run(reconcile(manifest, conf))
    _stating(monkeypatch, s2=("R-1", _zone(1)))
    assert asyncio.run(reconcile(manifest, conf)).removed == {}
    assert _stored(conf) == {"R-1": [1]}

    _stating(monkeypatch)
    report = asyncio.run(reconcile(manifest, conf))

    assert report.removed == {"runs": 1} and _stored(conf) == {}


def test_a_derived_edge_takes_the_zones_its_statements_have_now(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest, conf = _maintained(derived=True), GraphTablesConfig(root=tmp_path)
    define_schema(manifest.require_schema(), conf, False)
    _stating(monkeypatch, s1=("R-1", _zone(1)), s2=("R-1", _zone(2)))
    asyncio.run(reconcile(manifest, conf))
    assert _stored(conf) == {"R-1": [1, 2]}
    before = TablesStore(tmp_path).latest()
    assert asyncio.run(reconcile(manifest, conf)).written == {}
    assert TablesStore(tmp_path).latest() == before

    _stating(monkeypatch, s2=("R-1", _zone(3)))
    report = asyncio.run(reconcile(manifest, conf))

    assert report.written == {"runs": 1} and report.removed == {}
    assert _stored(conf) == {"R-1": [3]}


def test_a_derived_edge_whose_statements_have_no_zones_is_deleted(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest, conf = _maintained(derived=True), GraphTablesConfig(root=tmp_path)
    define_schema(manifest.require_schema(), conf, False)
    _stating(monkeypatch, s1=("R-1", _zone(1)))
    asyncio.run(reconcile(manifest, conf))

    _stating(monkeypatch, s1=("R-1", {}))
    report = asyncio.run(reconcile(manifest, conf))

    assert report.removed == {"runs": 1} and report.unwritten == {"runs": 1}
    assert _stored(conf) == {}
