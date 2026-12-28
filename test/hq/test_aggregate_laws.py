"""Laws of a maintained manifest over drawn streams of records.

One fixed manifest has every kind of writer: works with versioned members and
derived output (staged as supports), a second writer of Work, a link table
(authorship), an edge root (citations), a container writer of source records
and reconcile, which writes the derived Topic that works and source records
name by key. Each stream mixes edits, tombstones, out-of-order versions and
repeats.

1. Upsert of the stream, bulk of it and sync from a prefix of it reach one
   version: the same graph, the same parts and the same supports.
2. Two alternative writers of Work: a write of a root the other holds is
   refused, and only that; an accepted stream reaches one version in every mode,
   and a staged one is refused exactly when both writers' last records write a root.
3. A database brought to the last version by a load then applies along any
   chain of the stream's versions holds what a load of that version gives.
"""

from __future__ import annotations

import asyncio
import copy
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.tables.aggregates import AlternativeWriterError
from graflo.connections.grafeo import GrafeoConfig
from graflo.hq.container_write import write_container_parts
from graflo.hq.derived_write import write_derived
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.tables.store import TablesStore
from test.bulk.contract import export, without_nulls
from test.hq.test_aggregate_parts import (
    ABOUT,
    DERIVED_FROM,
    HAS_TOPIC,
    MENTIONS,
    _Store,
    alternatives_config,
    tagging_config,
)
from test.hypothesis_budget import examples

#: Property laws run for seconds each: started first under xdist.
pytestmark = pytest.mark.heavy

LAW = tagging_config()


def _manifest() -> GraphManifest:
    manifest = GraphManifest.from_config(copy.deepcopy(LAW))
    manifest.finish_init()
    return manifest


# -- streams -------------------------------------------------------------------

WORKS = ["w1", "w2"]
_work_id = st.sampled_from(WORKS)
_version = st.integers(1, 4)


def _event(resource: str, record: st.SearchStrategy[dict[str, Any]]) -> Any:
    return st.tuples(st.just(resource), record)


_works = _event(
    "works",
    st.one_of(
        st.fixed_dictionaries(
            {
                "id": _work_id,
                "title": st.sampled_from(["A", "B"]),
                "updated_at": _version,
                "files": st.lists(
                    st.fixed_dictionaries({"url": st.sampled_from("abc")}),
                    max_size=2,
                    unique_by=lambda f: f["url"],
                ),
                "topics": st.lists(
                    st.fixed_dictionaries({"name": st.sampled_from(["t1", "t2"])}),
                    max_size=2,
                    unique_by=lambda t: t["name"],
                ),
            }
        ),
        st.fixed_dictionaries(
            {"id": _work_id, "withdrawn": st.just(True), "updated_at": _version}
        ),
    ),
)
_metrics = _event(
    "metrics",
    st.one_of(
        st.fixed_dictionaries(
            {"id": _work_id, "cited_by": st.integers(0, 3)},
            # a record that moved: its zones replace the writer's default
            optional={"zones": st.sampled_from([["x"], ["y"]])},
        ),
        st.fixed_dictionaries({"id": _work_id, "gone": st.just(True)}),
    ),
)
_authorship = _event(
    "authorship",
    st.fixed_dictionaries(
        {"aid": st.sampled_from(["a1", "a2"]), "work_id": _work_id},
        optional={"name": st.sampled_from(["Ann", "Bob"])},
    ).map(lambda r: r if "name" in r else {**r, "unlinked": True}),
)
_citations = _event(
    "citations",
    st.fixed_dictionaries(
        {"pair": st.permutations(WORKS).map(lambda w: w[:2])},
        optional={"context": st.sampled_from(["x", "y"])},
    ).map(
        lambda r: {
            "citing": r["pair"][0],
            "cited": r["pair"][1],
            **({"context": r["context"]} if "context" in r else {"retracted": True}),
        }
    ),
)
_record = st.sampled_from(["r1", "r2"])
_topic = st.sampled_from(["t1", "t2"])
_containers = _event(
    "container",
    st.fixed_dictionaries(
        {
            "write": st.dictionaries(
                _record,
                st.tuples(
                    st.lists(st.sampled_from("xy"), unique=True, max_size=2),
                    st.none() | _work_id,
                    st.lists(_topic, unique=True, max_size=2),
                ),
                max_size=2,
            ),
            "removed": st.lists(_record, unique=True, max_size=1),
        }
    ).map(lambda c: {**c, "removed": [r for r in c["removed"] if r not in c["write"]]}),
)


_link = st.tuples(_work_id, _topic)
_derived = _event(
    "derived",
    st.fixed_dictionaries(
        {
            "write": st.dictionaries(_topic, st.none() | st.just("L"), max_size=2),
            "removed": st.lists(_topic, unique=True, max_size=2),
            "links": st.lists(_link, unique=True, max_size=2),
            "unlinked": st.lists(_link, unique=True, max_size=2),
        }
    ).map(lambda d: {**d, "removed": [t for t in d["removed"] if t not in d["write"]]}),
)
#: The events a caller hands over as graphs, each a write of its own.
HANDED = ("container", "derived")


def _after_tombstones(events: list[tuple[str, Any]]) -> list[tuple[str, Any]]:
    """*events* without a works record older than an earlier tombstone of its work.

    A removed part keeps no version, so such a record is written again by an
    upsert in a later batch, while a fold of the whole stream skips it.
    """
    removed: dict[str, int] = {}
    kept = []
    for resource, record in events:
        if resource == "works":
            if record["updated_at"] <= removed.get(record["id"], 0):
                continue
            if record.get("withdrawn"):
                removed[record["id"]] = record["updated_at"]
        kept.append((resource, record))
    return kept


streams = (
    st.lists(
        st.one_of(_works, _metrics, _authorship, _citations, _containers, _derived),
        min_size=1,
        max_size=10,
    )
    .map(_after_tombstones)
    .filter(bool)
)


def _container(event: dict[str, Any]) -> GraphContainer:
    records = event["write"]
    assertions = [
        (uid, {"id": f"{uid}/{claim}", "claim": claim})
        for uid, (claims, _, _) in records.items()
        for claim in claims
    ]
    return GraphContainer(
        vertices={
            "SourceRecord": [{"uid": uid, "text": f"t{uid}"} for uid in records],
            "Assertion": [doc for _, doc in assertions],
        },
        edges={
            DERIVED_FROM: [
                ({"id": doc["id"]}, {"uid": uid}) for uid, doc in assertions
            ],
            ABOUT: [
                ({"uid": uid}, {"id": about})
                for uid, (_, about, _) in records.items()
                if about is not None
            ],
            MENTIONS: [
                ({"uid": uid}, {"name": topic})
                for uid, (_, _, topics) in records.items()
                for topic in topics
            ],
        },
    )


def _write_container(store: _Store, event: dict[str, Any]) -> None:
    asyncio.run(
        write_container_parts(
            store.manifest,
            _container(event),
            store.conf,
            writer="landing",
            removed={"SourceRecord": [{"uid": uid} for uid in event["removed"]]},
            stamp={"access_zones": ["eu"]},
        )
    )


def _write_derived(store: _Store, event: dict[str, Any]) -> None:
    def links(pairs: list[tuple[str, str]]) -> dict[Any, Any]:
        return {HAS_TOPIC: [({"id": w}, {"name": t}) for w, t in pairs]}

    asyncio.run(
        write_derived(
            store.manifest.require_schema(),
            GraphContainer(
                vertices={
                    "Topic": [
                        {"name": t, "label": v} for t, v in event["write"].items()
                    ]
                },
                edges=links(event["links"]),
            ),
            store.conf,
            removed=GraphContainer(
                vertices={"Topic": [{"name": t} for t in event["removed"]]},
                edges=links(event["unlinked"]),
            ),
            stamp={"access_zones": ["dz"]},
        )
    )


def _hand_over(store: _Store, event: tuple[str, dict[str, Any]]) -> None:
    kind, graph = event
    (_write_container if kind == "container" else _write_derived)(store, graph)


def _rows(events: list[tuple[str, Any]]) -> dict[str, Any]:
    rows: dict[str, Any] = {}
    for resource, record in events:
        if resource not in HANDED:
            rows.setdefault(resource, []).append(record)
    return rows


def _upsert(store: _Store, events: list[tuple[str, Any]]) -> None:
    """Write *events* in order: the records between two graphs handed over as one run."""
    segment: list[tuple[str, Any]] = []
    for event in [*events, None]:
        if event is not None and event[0] not in HANDED:
            segment.append(event)
            continue
        if segment:
            store.write(**_rows(segment))
            segment = []
        if event is not None:
            _hand_over(store, event)


def _handed(events: list[tuple[str, Any]]) -> list[tuple[str, Any]]:
    return [event for event in events if event[0] in HANDED]


# -- the laws ------------------------------------------------------------------

_SETTINGS = settings(
    max_examples=examples(50, floor=10),
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture],
)


def _work(wid: str, version: int, *topics: str) -> tuple[str, dict[str, Any]]:
    return (
        "works",
        {
            "id": wid,
            "title": "A",
            "updated_at": version,
            "files": [],
            "topics": [{"name": t} for t in topics],
        },
    )


def _derive(write: list[str], removed: list[str]) -> tuple[str, dict[str, Any]]:
    return (
        "derived",
        {
            "write": {t: None for t in write},
            "removed": removed,
            "links": [],
            "unlinked": [],
        },
    )


@_SETTINGS
@given(events=streams, cut=st.integers(0, 10))
# Reconcile's bare key outlives the edge that named it first ...
@example(events=[_work("w1", 1, "t1"), _derive(["t1"], []), _work("w1", 2)], cut=0)
# ... and once reconcile lets go, the key goes with the last edge.
@example(
    events=[
        _derive(["t1"], []),
        _work("w1", 1, "t1"),
        _derive([], ["t1"]),
        _work("w1", 2),
    ],
    cut=0,
)
# A batch holds two records: the third replaces w1's part, and its supports.
@example(events=[_work("w1", 1, "t1"), _work("w2", 1), _work("w1", 2, "t2")], cut=0)
# One writer's records of a root under two zones: the latest record's zones hold.
@example(
    events=[
        ("metrics", {"id": "w1", "cited_by": 1}),
        ("metrics", {"id": "w1", "cited_by": 2, "zones": ["x"]}),
        ("metrics", {"id": "w1", "cited_by": 3, "zones": ["y"]}),
    ],
    cut=1,
)
# An edge table left empty holds no untyped endpoint column; its index neither.
@example(
    events=[
        ("citations", {"citing": "w1", "cited": "w2", "retracted": True}),
        ("citations", {"citing": "w1", "cited": "w2", "context": "x"}),
        ("citations", {"citing": "w1", "cited": "w2", "retracted": True}),
    ],
    cut=0,
)
def test_upsert_bulk_and_sync_of_a_stream_reach_one_version(
    tmp_path_factory: Any, events: list[tuple[str, Any]], cut: int
) -> None:
    work = tmp_path_factory.mktemp("law")
    manifest = _manifest()

    upserted = _Store(work, manifest, name="upsert")
    _upsert(upserted, events)

    bulk = _Store(work, manifest, name="bulk")
    rows = _rows(events)
    if rows:
        bulk.write("bulk", **rows)
    for event in _handed(events):
        _hand_over(bulk, event)

    synced = _Store(work, manifest, name="sync")
    _upsert(synced, [e for e in events[:cut] if e[0] not in HANDED])
    if rows:
        synced.write("sync", **rows)
    for event in _handed(events):
        _hand_over(synced, event)

    if TablesStore(upserted.root).latest() is None:
        return
    expected = upserted.state()
    assert bulk.state() == expected
    assert synced.state() == expected


_alternatives = st.lists(
    st.tuples(
        st.sampled_from(["works", "imports"]),
        _work_id,
        st.none() | st.lists(st.sampled_from("abc"), unique=True, max_size=2),
    ),
    min_size=1,
    max_size=6,
)


def _alternative_rows(events: list[tuple[str, str, Any]]) -> dict[str, Any]:
    """Each writer's records, in order; one without files is a tombstone."""
    rows: dict[str, Any] = {}
    for n, (writer, wid, files) in enumerate(events):
        record: dict[str, Any] = {"id": wid, "updated": n}
        if files is None:
            record["withdrawn"] = True
        else:
            record |= {"title": f"{writer} {n}", "files": [{"url": u} for u in files]}
        rows.setdefault(writer, []).append(record)
    return rows


def _refused(store: _Store, mode: Any, rows: dict[str, Any]) -> bool:
    try:
        store.write(mode, **rows)
    except AlternativeWriterError:
        return True
    return False


@settings(_SETTINGS, max_examples=examples(30, floor=8))
@given(events=_alternatives, cut=st.integers(0, 6))
# The writer sorting last lets go, the one sorting first takes over.
@example(
    events=[("works", "w1", ["a"]), ("works", "w1", None), ("imports", "w1", ["b"])],
    cut=1,
)
def test_a_root_holds_the_part_of_one_alternative_writer(
    tmp_path_factory: Any, events: list[tuple[str, str, Any]], cut: int
) -> None:
    work = tmp_path_factory.mktemp("alternatives")
    manifest = GraphManifest.from_config(alternatives_config())
    manifest.finish_init()
    rows = _alternative_rows(events)

    upserted, synced = (_Store(work, manifest, name=n) for n in ("upsert", "sync"))
    holder: dict[str, str] = {}
    accepted = True
    for n, (writer, wid, files) in enumerate(events):
        event = _alternative_rows([("", "", None)] * n + [events[n]])
        event.pop("", None)
        refused = _refused(upserted, "upsert", event)
        assert refused == (files is not None and holder.get(wid, writer) != writer)
        if refused:
            accepted = False
            break
        if n < cut:
            synced.write(**event)
        if files is not None:
            holder[wid] = writer
        elif holder.get(wid) == writer:
            del holder[wid]

    last = {(writer, wid): files is not None for writer, wid, files in events}
    both = any(last.get(("works", wid)) and last.get(("imports", wid)) for wid in WORKS)
    bulk = _Store(work, manifest, name="bulk")
    assert _refused(bulk, "bulk", rows) == both
    assert _refused(synced, "sync", rows) == both
    if accepted:
        assert not both
        assert bulk.state() == synced.state() == upserted.state()


def _grafeo() -> GrafeoConfig:
    return GrafeoConfig(database=f"gf_law_{uuid4().hex[:8]}")


def _loaded(store: Path, version: str) -> GrafeoConfig:
    conf = _grafeo()
    engine = GraphEngine()
    engine.define_schema(_manifest(), conf)
    engine.tables(store).load(conf, version, batch_size=2)
    return conf


@_SETTINGS
@given(events=streams, data=st.data())
def test_load_then_applies_along_a_chain_of_versions_give_the_last_version(
    tmp_path_factory: Any, events: list[tuple[str, Any]], data: st.DataObject
) -> None:
    store = _Store(tmp_path_factory.mktemp("law"), _manifest())
    _upsert(store, events)
    versions = TablesStore(store.root).versions()
    if not versions:
        return
    chain = data.draw(
        st.lists(st.sampled_from(versions), min_size=1, unique=True).map(
            lambda picked: sorted(picked, key=versions.index)
        ),
        label="chain",
    )
    if chain[-1] != versions[-1]:
        chain.append(versions[-1])

    conf = _loaded(store.root, chain[0])
    engine = GraphEngine()
    for version in chain[1:]:
        engine.tables(store.root).apply(conf, version, batch_size=2)

    expected = _loaded(store.root, versions[-1])
    assert without_nulls(export(conf, LAW)) == without_nulls(export(expected, LAW))
