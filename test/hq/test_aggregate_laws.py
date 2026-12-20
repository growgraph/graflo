"""Laws of a maintained manifest over drawn streams of records.

One fixed manifest has every kind of writer: works with versioned members, a
second writer of Work, a link table (authorship), an edge root (citations)
and a container writer of source records. Each stream mixes edits,
tombstones, out-of-order versions and repeats.

1. Upsert of the stream, bulk of it and sync from a prefix of it reach one
   version: the same graph and the same parts.
2. A database brought to the last version by a load then applies along any
   chain of the stream's versions holds what a load of that version gives.
"""

from __future__ import annotations

import asyncio
import copy
from pathlib import Path
from typing import Any
from uuid import uuid4

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from graflo.architecture.contract.ingestion.aggregate import AggregateChoices
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.aspects import LiftSpec, plan_lift
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.schema.edge_ref import EdgeRef
from graflo.connections.grafeo import GrafeoConfig
from graflo.hq.container_write import write_container
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.tables.store import TablesStore
from test.architecture.test_aggregate_lift import _config as _library_config
from test.bulk.contract import export, without_nulls
from test.hq.test_aggregate_parts import _Store
from test.hypothesis_budget import examples

DERIVED_FROM = ("Assertion", "SourceRecord", "wasDerivedFrom")
ABOUT = ("SourceRecord", "Work", "about")
ZONED = {
    "name": "access_zones",
    "type": "LIST",
    "item_type": "STRING",
    "reserved": True,
}


def _law_config() -> dict[str, Any]:
    """The library lifted with four resources, then a container root added."""
    config = _library_config()
    vertices = config["schema"]["graph"]["vertex_config"]["vertices"]
    vertices[0]["properties"] = ["id", "title", "year", "cited_by", ZONED]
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
            "writer": "container",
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
        dict(zip(("source", "target", "relation"), DERIVED_FROM)),
        dict(zip(("source", "target", "relation"), ABOUT)),
    ]
    return out


LAW = _law_config()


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
        st.fixed_dictionaries({"id": _work_id, "cited_by": st.integers(0, 3)}),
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
_containers = _event(
    "container",
    st.fixed_dictionaries(
        {
            "write": st.dictionaries(
                _record,
                st.tuples(
                    st.lists(st.sampled_from("xy"), unique=True, max_size=2),
                    st.none() | _work_id,
                ),
                max_size=2,
            ),
            "removed": st.lists(_record, unique=True, max_size=1),
        }
    ).map(lambda c: {**c, "removed": [r for r in c["removed"] if r not in c["write"]]}),
)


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
        st.one_of(_works, _metrics, _authorship, _citations, _containers),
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
        for uid, (claims, _) in records.items()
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
                for uid, (_, about) in records.items()
                if about is not None
            ],
        },
    )


def _write_container(store: _Store, event: dict[str, Any]) -> None:
    asyncio.run(
        write_container(
            store.manifest.require_schema(),
            _container(event),
            store.conf,
            defines="SourceRecord",
            removed=[{"uid": uid} for uid in event["removed"]],
            stamp={"access_zones": ["eu"]},
        )
    )


def _rows(events: list[tuple[str, Any]]) -> dict[str, Any]:
    rows: dict[str, Any] = {}
    for resource, record in events:
        if resource != "container":
            rows.setdefault(resource, []).append(record)
    return rows


def _upsert(store: _Store, events: list[tuple[str, Any]]) -> None:
    """Write *events* in order: the records between two container writes as one run."""
    segment: list[tuple[str, Any]] = []
    for event in [*events, ("container", None)]:
        resource, record = event
        if resource != "container":
            segment.append(event)
            continue
        if segment:
            store.write(**_rows(segment))
            segment = []
        if record is not None:
            _write_container(store, record)


def _containers_of(events: list[tuple[str, Any]]) -> list[dict[str, Any]]:
    return [record for resource, record in events if resource == "container"]


# -- the laws ------------------------------------------------------------------

_SETTINGS = settings(
    max_examples=examples(50, floor=10),
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture],
)


@_SETTINGS
@given(events=streams, cut=st.integers(0, 10))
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
    for container in _containers_of(events):
        _write_container(bulk, container)

    synced = _Store(work, manifest, name="sync")
    _upsert(synced, [e for e in events[:cut] if e[0] != "container"])
    if rows:
        synced.write("sync", **rows)
    for container in _containers_of(events):
        _write_container(synced, container)

    if TablesStore(upserted.root).latest() is None:
        return
    expected = upserted.state()
    assert bulk.state() == expected
    assert synced.state() == expected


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
