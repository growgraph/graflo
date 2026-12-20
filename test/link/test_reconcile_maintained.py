"""On a maintained schema, reconcile writes and deletes stated edges as derived types."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.schema.document import Schema
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.hq.tables.parts import DerivedWriteError
from graflo.link import reconcile as reconcile_module
from graflo.link.assertions import Evidence
from graflo.link.reconcile import _Read, reconcile
from graflo.link.statements import Statement, entity_key
from test.link.test_link_restamp import _schema

RUNS = ("Unit", "Release", "runs")
LABEL = "Unit-runs-Release"


def _maintained(derived: bool) -> Schema:
    """The fleet schema, lifted, with ``runs`` marked derived (or a Unit writer)."""
    config: dict[str, Any] = GraphManifest(graph_schema=_schema()).to_dict()
    config["maintained"] = True
    core = config["schema"]["core_schema"]
    if derived:
        runs = next(
            e
            for e in core["edge_config"]["edges"]
            if (e["source"], e["target"], e.get("relation")) == RUNS
        )
        runs["derived"] = True
    else:
        unit = next(v for v in core["vertex_config"]["vertices"] if v["name"] == "Unit")
        unit["writer"] = "container"
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()
    return manifest.require_schema()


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
        stored={LABEL: {stale}},
        deletes=True,
    )


def _patched(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    async def write_derived(
        schema: Any, container: GraphContainer, conn_conf: Any, **kwargs: Any
    ) -> None:
        calls.append({"container": container, **kwargs})

    async def write_container(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a maintained schema is never written as a container")

    monkeypatch.setattr(reconcile_module, "_read", _read)
    monkeypatch.setattr(reconcile_module, "write_derived", write_derived)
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
    removed, written = calls
    assert removed["removed"] == GraphContainer(
        edges={RUNS: [({"serial": "U-1"}, {"rid": "R-1"})]}
    )
    assert written["container"] == GraphContainer(
        edges={RUNS: [({"serial": "U-1"}, {"rid": "R-2"}, {})]}
    )
    assert written["stamp"] == {"access_zones": ["eu"]}


def test_a_stated_edge_not_marked_derived_is_refused(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(reconcile_module, "_read", _read)

    with pytest.raises(DerivedWriteError, match="runs"):
        asyncio.run(
            reconcile(_maintained(derived=False), GraphTablesConfig(root=tmp_path))
        )
