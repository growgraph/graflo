"""Record sync of owners that own child vertices: a changed record's children are replaced.

A record owns its assertions through ``derivedFrom`` and, through each
assertion, the ``about`` edges it draws. Release B edits r1 (new text, its two
assertions replaced by one), leaves r2 as it was and adds r3. Syncing B onto a
load of A must give the graph a bulk load of B gives: the old assertions are
gone with their edges, and only r1 and r3 are rewritten.
"""

from __future__ import annotations

import copy
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.aspects import plan_lift
from graflo.connections.onto import DBConfig
from graflo.db.sync import SyncWritten
from graflo.hq.ingestion_parameters import IngestionParams
from test.sync.live import export, ingest

DERIVED = {"source": "Assertion", "target": "Record", "relation": "derivedFrom"}
ABOUT = {"source": "Assertion", "target": "Entity", "relation": "about"}

CHILD_MANIFEST: dict[str, Any] = {
    "schema": {
        "metadata": {"name": "records", "version": "1.0.0"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "Record",
                        "properties": ["rid", "text"],
                        "identity": ["rid"],
                    },
                    {
                        "name": "Assertion",
                        "properties": ["aid", "quote"],
                        "identity": ["aid"],
                    },
                    {"name": "Entity", "properties": ["eid"], "identity": ["eid"]},
                ]
            },
            "edge_config": {"edges": [dict(DERIVED), dict(ABOUT)]},
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "records",
                "infer_edges": False,
                "pipeline": [
                    {"vertex": "Record", "from": {"rid": "rid", "text": "text"}},
                    {
                        "descend": {
                            "key": "assertions",
                            "pipeline": [
                                {
                                    "vertex": "Assertion",
                                    "from": {"aid": "aid", "quote": "quote"},
                                },
                                {"vertex": "Entity", "from": {"eid": "eid"}},
                                {
                                    "edge": {
                                        "from": "Assertion",
                                        "to": "Entity",
                                        "relation": "about",
                                    }
                                },
                            ],
                        }
                    },
                    {
                        "edge": {
                            "from": "Assertion",
                            "to": "Record",
                            "relation": "derivedFrom",
                        }
                    },
                ],
                "sync": {
                    "owns": "Record",
                    "edges": [dict(DERIVED), dict(ABOUT)],
                    "vertices": [{"type": "Assertion", "via": dict(DERIVED)}],
                },
            }
        ],
        "transforms": [],
    },
}

Release = dict[str, list[dict[str, Any]]]


def _record(rid: str | None, text: str, assertions: list[tuple[str, str, str]]):
    return {
        "rid": rid,
        "text": text,
        "assertions": [{"aid": a, "quote": q, "eid": e} for a, q, e in assertions],
    }


RELEASE_A: Release = {
    "records": [
        _record("r1", "one", [("a1", "q1", "e1"), ("a2", "q2", "e2")]),
        _record("r2", "two", [("a3", "q3", "e1")]),
    ]
}

RELEASE_B: Release = {
    "records": [
        _record("r1", "one, edited", [("a4", "q4", "e3")]),
        _record("r2", "two", [("a3", "q3", "e1")]),
        _record("r3", "three", [("a5", "q5", "e2")]),
    ]
}


def child_manifest(config: dict[str, Any] | None = None) -> GraphManifest:
    """The manifest, its owned type lifted with a field set by sync."""
    manifest = GraphManifest.from_config(copy.deepcopy(config or CHILD_MANIFEST))
    manifest.finish_init()
    lifted = apply_evolution(manifest, plan_lift(manifest, aspects=["sync"]))
    lifted.finish_init()
    return lifted


def assert_children_are_replaced(
    fresh_target: Callable[[str], DBConfig],
    tmp_path: Path,
    conn_cls: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rebuild B; then load A, sync B, sync B again; the graphs must agree."""
    manifest = child_manifest()
    written: dict[str, int] = {}
    real = conn_cls.sync_write_owners

    def recording(self, schema, chunk) -> SyncWritten:
        done = real(self, schema, chunk)
        written[chunk.class_name] = written.get(chunk.class_name, 0) + done.written
        return done

    monkeypatch.setattr(conn_cls, "sync_write_owners", recording)

    def run(
        conf: DBConfig, release: Release, mode: Literal["bulk", "sync"], name: str
    ) -> None:
        params = IngestionParams(mode=mode, staging_dir=tmp_path / name, batch_size=2)
        ingest(conf, release, params, manifest)

    conf = fresh_target("rebuild")
    run(conf, RELEASE_B, "bulk", "r")
    rebuilt = export(conf, manifest)

    conf = fresh_target("update")
    run(conf, RELEASE_A, "bulk", "a")
    run(conf, RELEASE_B, "sync", "s1")
    synced = export(conf, manifest)
    assert synced == rebuilt
    assert not any('"a1"' in a or '"a2"' in a for a in synced["Assertion"])
    assert written == {"Record": 2}

    written.clear()
    run(conf, RELEASE_B, "sync", "s2")
    assert export(conf, manifest) == rebuilt
    assert sum(written.values()) == 0
