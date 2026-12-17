"""Record sync of tombstones: a deleted owner leaves what a rebuild without its record leaves.

A sync block names ``deleted: gone``; a record with ``gone: true`` is a
tombstone. Syncing tombstones onto a load must give the graph a bulk load of
the records that remain gives: the owner's children and owned edges are gone,
and the owner itself, unless an edge another owner wrote still touches it; then
it stays key-only. Every scenario takes a factory of fresh, empty targets.
"""

from __future__ import annotations

import copy
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

from graflo.architecture.contract.manifest import GraphManifest
from graflo.connections.onto import DBConfig
from graflo.hq.ingestion_parameters import IngestionParams
from test.sync.children import CHILD_MANIFEST, child_manifest
from test.sync.children import _record as _child_record
from test.sync.live import export, ingest
from test.sync.test_update_equals_rebuild import MANIFEST, RELEASE_A, _work

Release = dict[str, list[dict[str, Any]]]


def _with_tombstones(config: dict[str, Any]) -> dict[str, Any]:
    config = copy.deepcopy(config)
    for resource in config["ingestion_model"]["resources"]:
        resource["sync"]["deleted"] = "gone"
    return config


def works_manifest() -> GraphManifest:
    """Works and authors, each block naming ``deleted: gone``, lifted."""
    return child_manifest(_with_tombstones(MANIFEST))


def records_manifest() -> GraphManifest:
    """Records owning their assertions, the block naming ``deleted: gone``, lifted."""
    return child_manifest(_with_tombstones(CHILD_MANIFEST))


def _run(
    conf: DBConfig,
    release: Release,
    mode: Literal["bulk", "sync"],
    staging: Path,
    manifest: GraphManifest,
    batch_size: int = 2,
) -> dict[str, list[str]]:
    params = IngestionParams(mode=mode, staging_dir=staging, batch_size=batch_size)
    ingest(conf, release, params, manifest)
    return export(conf, manifest)


# w5 shares every vertex it touches with w1 and w2; a9 is touched by no work.
LOADED: Release = {
    "works": [*RELEASE_A["works"], _work("w5", "Five", ["t1"], [("a1", "p2")])],
    "authors": [*RELEASE_A["authors"], {"aid": "a9", "name": "Di"}],
}
TOMBSTONES: Release = {
    "works": [{"wid": "w5", "gone": True}],
    "authors": [{"aid": "a1", "gone": True}, {"aid": "a9", "gone": True}],
}
REMAINING: Release = {
    "works": RELEASE_A["works"],
    "authors": [a for a in RELEASE_A["authors"] if a["aid"] != "a1"],
}


def assert_tombstones_delete_what_their_records_wrote(
    fresh_target: Callable[[str], DBConfig], tmp_path: Path
) -> None:
    """w5 goes with its edges; a9 goes; a1, still an author of w1 and w2, stays key-only."""
    manifest = works_manifest()
    rebuilt = _run(fresh_target("rebuild"), REMAINING, "bulk", tmp_path / "r", manifest)

    conf = fresh_target("update")
    _run(conf, LOADED, "bulk", tmp_path / "load", manifest)
    synced = _run(conf, TOMBSTONES, "sync", tmp_path / "s1", manifest)
    assert synced == rebuilt
    assert not any("w5" in w for w in synced["Work"])
    authors = synced["Author"]
    assert any('"a1"' in a for a in authors)
    assert not any("Ann" in a or '"a9"' in a for a in authors)

    # Tombstones replayed delete nothing more.
    assert _run(conf, TOMBSTONES, "sync", tmp_path / "s2", manifest) == rebuilt


RECORDS: Release = {
    "records": [
        _child_record("r1", "one", [("a1", "q1", "e1"), ("a2", "q2", "e2")]),
        _child_record("r2", "two", [("a3", "q3", "e1"), ("a6", "q6", "e2")]),
    ]
}


def assert_a_tombstone_deletes_the_children(
    fresh_target: Callable[[str], DBConfig], tmp_path: Path
) -> None:
    """r1's assertions go with their edges; r2's stay."""
    manifest = records_manifest()
    rebuilt = _run(
        fresh_target("rebuild"),
        {"records": RECORDS["records"][1:]},
        "bulk",
        tmp_path / "r",
        manifest,
    )

    conf = fresh_target("update")
    _run(conf, RECORDS, "bulk", tmp_path / "load", manifest)
    tombstone = {"records": [{"rid": "r1", "gone": True}]}
    synced = _run(conf, tombstone, "sync", tmp_path / "s", manifest)
    assert synced == rebuilt
    assert not any('"a1"' in a or '"a2"' in a for a in synced["Assertion"])


def assert_the_later_of_a_record_and_its_tombstone_wins(
    fresh_target: Callable[[str], DBConfig], tmp_path: Path
) -> None:
    """In one run, a tombstone after the record deletes it; a record after its tombstone stands."""
    manifest = records_manifest()
    edited = _child_record("r1", "one, edited", [("a4", "q4", "e1")])
    tombstone = {"rid": "r1", "gone": True}
    batches: list[tuple[str, list[dict[str, Any]], Release]] = [
        ("deleted", [edited, tombstone], {"records": RECORDS["records"][1:]}),
        ("written", [tombstone, edited], {"records": [edited, RECORDS["records"][1]]}),
    ]
    for name, records, remaining in batches:
        rebuilt = _run(
            fresh_target(f"rebuild-{name}"),
            remaining,
            "bulk",
            tmp_path / f"r-{name}",
            manifest,
        )
        conf = fresh_target(f"update-{name}")
        _run(conf, RECORDS, "bulk", tmp_path / f"load-{name}", manifest)
        synced = _run(
            conf,
            {"records": records},
            "sync",
            tmp_path / f"s-{name}",
            manifest,
            batch_size=1,
        )
        assert synced == rebuilt, name
