"""The bulk contract: a bulk load holds the graph an upsert ingestion holds.

One manifest and one input, ingested twice through :class:`GraphEngine`, once
per mode, into two empty targets; the exported graphs must be equal. A backend
that declares ``supports_bulk_load`` runs :func:`assert_bulk_equals_upsert`
with a factory of fresh targets for it.

The input has, across several batches: repeated vertices whose later rows
replace some fields, set others to null and leave others absent; ``merge:
union`` lists holding nulls and repeats; parallel edges told apart by an edge
identity property; and repeated edges whose properties change.

A second input, :data:`ROWS_B`, differs from it in every way a diff between
two graph-tables versions can (:func:`assert_apply_equals_load`).
"""

from __future__ import annotations

import copy
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from graflo.architecture.contract.manifest import GraphManifest
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.connections.onto import DBConfig
from graflo.connections.sources import FilesConnConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.db.manager import ConnectionManager
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.store import TablesStore, target_identity
from graflo.hq.write_prepare import WriteContext, project_edges
from graflo.onto import DBType

MANIFEST: dict[str, Any] = {
    "schema": {
        "metadata": {"name": "bulk_contract", "version": "1.0.0"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "Person",
                        "properties": [
                            "pid",
                            "name",
                            "nick",
                            {
                                "name": "tags",
                                "type": "LIST",
                                "item_type": "STRING",
                                "merge": "union",
                            },
                        ],
                        "identity": ["pid"],
                    },
                    {
                        "name": "City",
                        "properties": ["cid", "label"],
                        "identity": ["cid"],
                    },
                ]
            },
            "edge_config": {
                "edges": [
                    {
                        "source": "Person",
                        "target": "City",
                        "relation": "lives_in",
                        "properties": ["role", "since"],
                        "identities": [["source", "target", "relation", "role"]],
                    }
                ]
            },
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "people",
                "pipeline": [
                    {
                        "vertex": "Person",
                        "from": {
                            "pid": "pid",
                            "name": "name",
                            "nick": "nick",
                            "tags": "tags",
                        },
                    },
                    {"vertex": "City", "from": {"cid": "cid", "label": "label"}},
                    {
                        "edge": {
                            "from": "Person",
                            "to": "City",
                            "relation": "lives_in",
                            "properties": ["role", "since"],
                        }
                    },
                ],
            }
        ],
        "transforms": [],
    },
}

ROWS: list[dict[str, Any]] = [
    {"pid": "p1", "name": "Ann", "nick": "a", "tags": ["x", None], "cid": "c1",
     "label": "Paris", "role": "home", "since": 2001},
    {"pid": "p2", "name": "Bo", "tags": ["y"], "cid": "c1", "role": "home", "since": 2010},
    {"pid": "p1", "name": "Ann B.", "nick": None, "tags": ["z", "x"], "cid": "c2",
     "label": "Lyon", "role": "work", "since": 2015},
    {"pid": "p3", "cid": "c2", "role": "home"},
    {"pid": "p1", "tags": None, "cid": "c1", "role": "home", "since": 2020},
    {"pid": "p2", "name": "Bob", "nick": "b", "cid": "c3", "label": "Nice",
     "role": "work", "since": 2021},
    {"pid": "p3", "name": "Cy", "tags": ["w"], "cid": "c2", "label": "Lyon 2e",
     "role": "home", "since": 1999},
]  # fmt: skip

#: Against :data:`ROWS`: ``p1`` renamed and its union list shrunk, a parallel
#: ``work`` edge beside its ``home`` one; ``p2`` loses its nick and its ``c3``
#: edge; ``p3`` and ``c2`` go with their edges; ``p4`` is new.
ROWS_B: list[dict[str, Any]] = [
    {"pid": "p1", "cid": "c1", "role": "work", "since": 2022},
    {"pid": "p1", "name": "Ann C.", "tags": ["x"], "cid": "c1", "label": "Paris",
     "role": "home", "since": 2020},
    {"pid": "p2", "name": "Bob", "tags": ["y"], "cid": "c1", "role": "home",
     "since": 2010},
    {"pid": "p4", "name": "Di", "cid": "c3", "label": "Nice", "role": "home",
     "since": 2023},
]  # fmt: skip


def without_union(config: dict[str, Any]) -> dict[str, Any]:
    """A copy of *config* with no ``merge: union``, for a target whose upsert refuses one."""
    out = copy.deepcopy(config)
    for vertex in out["schema"]["core_schema"]["vertex_config"]["vertices"]:
        for prop in vertex["properties"]:
            if isinstance(prop, dict):
                prop.pop("merge", None)
    return out


def manifest(config: dict[str, Any] | None = None) -> GraphManifest:
    out = GraphManifest.from_config(json.loads(json.dumps(config or MANIFEST)))
    out.finish_init()
    return out


def _with_data_relation() -> dict[str, Any]:
    out = copy.deepcopy(MANIFEST)
    out["schema"]["core_schema"]["edge_config"]["edges"].append(
        {"source": "Person", "target": "City", "properties": ["since"]}
    )
    out["ingestion_model"]["resources"][0]["pipeline"].append(
        {
            "edge": {
                "from": "Person",
                "to": "City",
                "relation_field": "kind",
                "properties": ["since"],
            }
        }
    )
    return out


def _with_replace_edge() -> dict[str, Any]:
    out = copy.deepcopy(MANIFEST)
    out["schema"]["core_schema"]["edge_config"]["edges"].append(
        {
            "source": "Person",
            "target": "City",
            "relation": "registered_in",
            "properties": ["since"],
            "merge": "replace",
        }
    )
    out["ingestion_model"]["resources"][0]["pipeline"].append(
        {
            "edge": {
                "from": "Person",
                "to": "City",
                "relation": "registered_in",
                "properties": ["since"],
            }
        }
    )
    return out


#: :data:`MANIFEST` plus ``registered_in``, a ``merge: replace`` edge: each
#: person keeps the city of its latest row.
REPLACE_MANIFEST: dict[str, Any] = _with_replace_edge()


#: :data:`MANIFEST` plus an edge between the same types whose relation is read
#: from each record's ``kind``, beside the declared ``lives_in``.
DATA_RELATION_MANIFEST: dict[str, Any] = _with_data_relation()


def grown(config: dict[str, Any]) -> dict[str, Any]:
    """*config* with a property more on each type and on its edge, one more type and edge."""
    out = copy.deepcopy(config)
    core = out["schema"]["core_schema"]
    person, city = core["vertex_config"]["vertices"]
    person["properties"].append({"name": "seen", "type": "INT"})
    city["properties"].append("region")
    core["vertex_config"]["vertices"].append(
        {"name": "Team", "properties": ["tid", "motto"], "identity": ["tid"]}
    )
    core["edge_config"]["edges"][0]["properties"].append("until")
    core["edge_config"]["edges"].append(
        {"source": "Person", "target": "Team", "relation": "plays_for"}
    )
    people = out["ingestion_model"]["resources"][0]["pipeline"]
    people[0]["from"]["seen"] = "seen"
    people[1]["from"]["region"] = "region"
    people[2]["edge"]["properties"].append("until")
    people += [
        {"vertex": "Team", "from": {"tid": "tid", "motto": "motto"}},
        {"edge": {"from": "Person", "to": "Team", "relation": "plays_for"}},
    ]
    return out


#: :data:`MANIFEST`, grown.
GROWN_MANIFEST: dict[str, Any] = grown(MANIFEST)

#: Rows for :data:`GROWN_MANIFEST`: ``p1`` and ``c1``, held already, gain the
#: added properties; ``p5`` is new.
ROWS_GROWN: list[dict[str, Any]] = [
    {"pid": "p1", "seen": 3, "cid": "c1", "region": "North", "role": "home",
     "until": 2030, "tid": "t1", "motto": "go"},
    {"pid": "p5", "name": "Eve", "seen": 1, "cid": "c1", "region": "North",
     "role": "work", "tid": "t1", "motto": "go"},
]  # fmt: skip


#: :data:`ROWS`, each with a ``kind``: two relations, one of them on two rows
#: that share endpoints.
ROWS_KIND: list[dict[str, Any]] = [
    dict(row, kind=kind)
    for row, kind in zip(
        ROWS,
        ["visited", "visited", "works_in", "visited", "visited", "works_in", "visited"],
        strict=True,
    )
]


def _registry(rows: list[dict[str, Any]] = ROWS) -> DataSourceRegistry:
    registry = DataSourceRegistry()
    registry.register(
        DataSourceFactory.create_in_memory_data_source(data=[dict(r) for r in rows]),
        resource_name="people",
    )
    return registry


def ingest(
    conf: DBConfig,
    params: IngestionParams,
    *,
    rows: list[dict[str, Any]] = ROWS,
    config: dict[str, Any] | None = None,
) -> None:
    """Ingest *rows* (the contract input) into *conf* in *params*' mode."""
    engine = GraphEngine(target_db_flavor=conf.connection_type)
    m = manifest(config)
    if params.mode != "bulk":
        engine.define_schema(m, conf)
    engine.ingest(m, conf, params, data_source_registry=_registry(rows))


def export(
    conf: DBConfig, config: dict[str, Any] | None = None
) -> dict[str, list[str]]:
    """The graph *conf* holds, every element as canonical JSON, sorted per type.

    A value JSON cannot hold, such as a datetime, is written as its text.
    """
    m = manifest(config)
    schema = m.require_schema()
    ctx = WriteContext.for_flavor(schema, conf.connection_type)
    vc = ctx.db_aware.vertex_config
    out: dict[str, list[str]] = {}
    with ConnectionManager(connection_config=conf) as db:
        for vertex in schema.core_schema.vertex_config.vertex_set:
            docs = db.fetch_all_docs(vc.vertex_dbname(vertex))
            out[vertex] = sorted(
                json.dumps(d, sort_keys=True, default=str) for d in docs
            )
        for edge in schema.core_schema.edge_config.values():
            stored = project_edges(ctx, edge, edge.relation, [])
            rows = db.fetch_all_edges(
                stored.source_class,
                stored.target_class,
                stored.relation_name,
                match_keys_source=stored.match_keys_source,
                match_keys_target=stored.match_keys_target,
                collection_name=stored.collection_name,
            )
            out[str(edge.edge_id)] = sorted(
                json.dumps(
                    [
                        [row[0].get(k) for k in stored.match_keys_source],
                        [row[1].get(k) for k in stored.match_keys_target],
                        row[2] if len(row) > 2 else {},
                    ],
                    sort_keys=True,
                    default=str,
                )
                for row in rows
            )
    return out


def emit_version(
    store: Path | FilesConnConfig,
    staging_dir: Path,
    *,
    batch_size: int = 2,
    rows: list[dict[str, Any]] = ROWS,
    rebuild: bool = False,
    config: dict[str, Any] | None = None,
) -> str:
    """Write *rows* as a new graph-tables version of *store*; its id.

    *store* is a local directory or a files connection to object storage;
    *config* is the manifest, :data:`MANIFEST` by default.
    """
    params = IngestionParams(
        mode="bulk", staging_dir=staging_dir, rebuild=rebuild, batch_size=batch_size
    )
    GraphEngine(target_db_flavor=DBType.GRAPH_TABLES).ingest(
        manifest(config),
        GraphTablesConfig(root=store),
        params,
        data_source_registry=_registry(rows),
    )
    latest = TablesStore(store).latest()
    assert latest is not None
    return latest


def without_nulls(graph: dict[str, list[str]]) -> dict[str, list[str]]:
    """*graph* with every null field left out: a version holds no absent field.

    A version row is an element's whole state, so a field no input set and one
    set to null are both null there; a load writes neither.
    """
    out: dict[str, list[str]] = {}
    for name, rows in graph.items():
        cleaned = []
        for text in rows:
            value = json.loads(text)
            if isinstance(value, dict):
                value = {k: v for k, v in value.items() if v is not None}
            else:
                source, target, props = value
                value = [
                    source,
                    target,
                    {k: v for k, v in props.items() if v is not None},
                ]
            cleaned.append(json.dumps(value, sort_keys=True))
        out[name] = sorted(cleaned)
    return out


def assert_version_loads_equal_bulk(
    fresh_target: Callable[[str], DBConfig], work: Path, *, batch_size: int = 2
) -> dict[str, list[str]]:
    """Load a version of the input in both modes; each holds the direct bulk graph.

    The input is emitted as a graph-tables version, then loaded in bulk into
    one fresh target and by upsert into another. Each must hold the graph a
    direct bulk load of the input holds, null fields aside (:func:`without_nulls`).

    Args:
        fresh_target: Returns a new, empty target for the given label.
        work: A new directory for the store and the staging directories.
        batch_size: Source rows per batch; small, so repeats span batches.
    """
    direct_conf = fresh_target("direct")
    ingest(
        direct_conf,
        IngestionParams(
            mode="bulk", staging_dir=work / "direct", batch_size=batch_size
        ),
    )
    direct = without_nulls(export(direct_conf))
    store = work / "store"
    version = emit_version(store, work / "emit", batch_size=batch_size)
    engine = GraphEngine()

    bulk_conf = fresh_target("load-bulk")
    engine.tables(store).load(
        bulk_conf, version, mode="bulk", staging_dir=work / "load"
    )
    assert without_nulls(export(bulk_conf)) == direct

    upsert_conf = fresh_target("load-upsert")
    engine.define_schema(manifest(), upsert_conf)
    engine.tables(store).load(upsert_conf, version, batch_size=batch_size)
    assert without_nulls(export(upsert_conf)) == direct
    return direct


def assert_apply_equals_load(
    fresh_target: Callable[[str], DBConfig], work: Path, *, batch_size: int = 2
) -> None:
    """Applying a diff between two versions gives the graph a load of the second gives.

    Version A holds :data:`ROWS`; version B is a rebuild over :data:`ROWS_B`.
    Each is loaded by upsert into a fresh target and exported. A third target
    loaded with A is then brought to B by an apply, and must hold B's graph;
    applying again from A changes nothing; and applying back to A, which
    deletes a parallel edge whose pair keeps another edge, gives A's graph.
    Null fields are left out of every comparison (:func:`without_nulls`).

    Args:
        fresh_target: Returns a new, empty target for the given label; it may
            hand out one database, emptied, every time.
        work: A new directory for the store and the staging directories.
        batch_size: Rows per batch, small so a table spans several.
    """
    store = work / "store"
    a = emit_version(store, work / "emit-a", batch_size=batch_size)
    b = emit_version(
        store, work / "emit-b", batch_size=batch_size, rows=ROWS_B, rebuild=True
    )
    engine = GraphEngine()
    loaded: dict[str, dict[str, list[str]]] = {}
    for label, version in (("load-a", a), ("load-b", b)):
        conf = fresh_target(label)
        engine.define_schema(manifest(), conf)
        engine.tables(store).load(conf, version, batch_size=batch_size)
        loaded[version] = without_nulls(export(conf))
    assert loaded[a] != loaded[b]

    conf = fresh_target("pipeline")
    engine.define_schema(manifest(), conf)
    engine.tables(store).load(conf, a, batch_size=batch_size)
    diff = engine.tables(store).apply(conf, b, batch_size=batch_size)
    assert (diff.a, diff.b) == (a, b) and diff.changed
    assert without_nulls(export(conf)) == loaded[b]

    engine.tables(store).apply(
        conf, b, base=a, assume_holds=True, batch_size=batch_size
    )
    assert without_nulls(export(conf)) == loaded[b]

    engine.tables(store).apply(conf, a, batch_size=batch_size)
    assert without_nulls(export(conf)) == loaded[a]


def assert_bulk_equals_upsert(
    fresh_target: Callable[[str], DBConfig],
    staging_dir: Path,
    *,
    batch_size: int = 2,
    config: dict[str, Any] | None = None,
) -> dict[str, list[str]]:
    """Ingest the input in both modes into fresh targets; return the common graph.

    The upsert graph is exported before the bulk target is asked for, so a
    backend with one database may hand out the same one, emptied, twice.

    Args:
        fresh_target: Returns a new, empty target for the given label.
        staging_dir: A new directory for the bulk run.
        batch_size: Source rows per batch; small, so repeats span batches.
        config: The manifest, :data:`MANIFEST` when ``None``.
    """
    upsert_conf = fresh_target("upsert")
    ingest(upsert_conf, IngestionParams(batch_size=batch_size), config=config)
    upserted = export(upsert_conf, config)
    bulk_conf = fresh_target("bulk")
    ingest(
        bulk_conf,
        IngestionParams(mode="bulk", staging_dir=staging_dir, batch_size=batch_size),
        config=config,
    )
    assert export(bulk_conf, config) == upserted
    return upserted


#: :data:`ROWS` with a name holding quotes and a newline: an importer reads it
#: only as a quoted multiline field, or not at all (TigerGraph's loader). It is
#: on ``p3``'s last row, so the version keeps it.
ROWS_TEXT: list[dict[str, Any]] = [
    *ROWS[:-1],
    {**ROWS[-1], "name": 'Cy "C"\nDee'},
]


def assert_bundle_equals_load(
    fresh_target: Callable[[str], DBConfig],
    work: Path,
    import_bundle: Callable[[TablesStore, str, Path], DBConfig],
    *,
    batch_size: int = 2,
) -> tuple[DBConfig, DBConfig]:
    """A bundle of a version, run by the database's own importer, holds the graph a bulk load of it holds.

    Args:
        fresh_target: Returns a new, empty target for the given label.
        work: A new directory for the store, the staging and the bundle.
        import_bundle: Writes a bundle of the version (store, version id)
            into the given directory, runs it, and returns the target that
            now holds it.
        batch_size: Source rows per batch; small, so repeats span batches.

    Returns:
        The target the version was loaded into, and the one the bundle was
        imported into, for further checks.
    """
    store_path = work / "store"
    version = emit_version(
        store_path, work / "emit", batch_size=batch_size, rows=ROWS_TEXT
    )
    load_conf = fresh_target("load")
    GraphEngine().tables(store_path).load(
        load_conf, version, mode="bulk", staging_dir=work / "load"
    )
    loaded = export(load_conf)
    imported_conf = import_bundle(TablesStore(store_path), version, work / "bundle")
    assert export(imported_conf) == loaded
    return load_conf, imported_conf


def assert_export_diffs_empty(
    fresh_target: Callable[[str], DBConfig], work: Path, *, batch_size: int = 2
) -> None:
    """A database loaded from version A exports to a version whose diff against A is empty.

    The export reads in pages of two rows, so paging is exercised, and the
    store then records that the database holds the exported version.
    """
    from graflo.hq.tables.diff import diff_versions
    from graflo.hq.tables.store import target_identity

    store_path = work / "store"
    version = emit_version(store_path, work / "emit", batch_size=batch_size)
    conf = fresh_target("export")
    engine = GraphEngine()
    engine.tables(store_path).load(
        conf, version, mode="bulk", staging_dir=work / "load"
    )
    exported = engine.tables(store_path).export(conf, work / "export", page_size=2)
    store = TablesStore(store_path)
    diff = diff_versions(store, version, exported)
    assert not diff.changed, diff.dumps()
    mark = store.watermark(target_identity(conf))
    assert mark is not None and mark.snapshot == exported


def assert_data_relation_export_diffs_empty(
    fresh_target: Callable[[str], DBConfig], work: Path
) -> None:
    """An edge whose relation is read from the data exports one table per relation.

    The version holds ``visited`` and ``works_in`` tables beside the declared
    ``lives_in`` between the same types; the export finds both relations in
    the database, leaves ``lives_in``'s edges to it, and diffs empty.
    """
    from graflo.hq.tables.diff import diff_versions

    store_path = work / "store"
    version = emit_version(
        store_path,
        work / "emit",
        rows=ROWS_KIND,
        config=DATA_RELATION_MANIFEST,
    )
    store = TablesStore(store_path)
    assert {"Person__visited__City", "Person__works_in__City"} <= set(
        store.snapshot(version).edges
    )
    conf = fresh_target("data_relation")
    engine = GraphEngine()
    engine.tables(store_path).load(
        conf, version, mode="bulk", staging_dir=work / "load"
    )
    exported = engine.tables(store_path).export(conf, work / "export", page_size=2)
    diff = diff_versions(store, version, exported)
    assert not diff.changed, diff.dumps()


def _with_types() -> dict[str, Any]:
    out = copy.deepcopy(MANIFEST)
    vertices = out["schema"]["core_schema"]["vertex_config"]["vertices"]
    # Type the identity and the name in place; keep the rest as the suite's
    # manifest has them (a backend without list properties drops ``tags``).
    as_string = {"pid", "name"}
    vertices[0]["properties"] = [
        {"name": p, "type": "STRING"} if isinstance(p, str) and p in as_string else p
        for p in vertices[0]["properties"]
    ] + [
        {"name": "born", "type": "DATETIME"},
        {"name": "score", "type": "FLOAT"},
    ]
    vertices[1]["properties"] = [{"name": "cid", "type": "STRING"}, "label"]
    edge = out["schema"]["core_schema"]["edge_config"]["edges"][0]
    edge["properties"] = ["role", {"name": "since", "type": "INT"}]
    person = out["ingestion_model"]["resources"][0]["pipeline"][0]
    person["from"].update({"born": "born", "score": "score"})
    return out


#: :data:`MANIFEST` with declared types: identities and a name as STRING, a
#: DATETIME, a FLOAT and an INT edge property.
TYPED_MANIFEST: dict[str, Any] = _with_types()

#: Input for :data:`TYPED_MANIFEST` as sources deliver it: identities with
#: whitespace (``" p1 "`` is ``p1``), blank strings, numbers as text, a datetime
#: with an offset, and two records with a value that fits no declared type
#: (``p8``'s ``since``, ``p9``'s partial date), which are refused whole.
ROWS_DIRTY: list[dict[str, Any]] = [
    {"pid": " p1 ", "name": " Ann ", "born": "2020-01-02 03:04:05+02:00",
     "score": "0.1", "cid": "c1", "label": "Paris", "role": "home",
     "since": " 2001 "},
    {"pid": "p1", "name": "", "cid": "c1 ", "role": "home", "since": "2010"},
    {"pid": "p2", "name": "Bo", "born": "2021-06-01T00:00:00Z", "score": 2,
     "cid": " c2", "label": "Lyon", "role": "work", "since": 2015},
    {"pid": "p8", "name": "Eve", "cid": "c8", "role": "home", "since": "soon"},
    {"pid": "p9", "name": "Fay", "born": "2020", "cid": "c9", "role": "home"},
    {"pid": "p3", "name": " ", "score": " 1.5 ", "cid": "c2", "role": "home"},
]  # fmt: skip


def assert_typed_paths_agree(
    fresh_target: Callable[[str], DBConfig], work: Path, *, batch_size: int = 2
) -> dict[str, list[str]]:
    """Upsert, bulk and a version load of dirty input give one graph, typed values stored alike.

    Every path stores each typed value in one form, so the three targets hold
    the same graph (null fields aside for the version, :func:`without_nulls`).
    The records whose value fits no declared type are refused on every path.
    The typed manifest is built from :data:`MANIFEST` as it is when called, so
    a suite that adapts the manifest to its backend runs this with it.
    """
    typed = _with_types()
    upsert_conf = fresh_target("typed_upsert")
    ingest(
        upsert_conf,
        IngestionParams(batch_size=batch_size),
        rows=ROWS_DIRTY,
        config=typed,
    )
    upserted = export(upsert_conf, typed)
    bulk_conf = fresh_target("typed_bulk")
    ingest(
        bulk_conf,
        IngestionParams(mode="bulk", staging_dir=work / "bulk", batch_size=batch_size),
        rows=ROWS_DIRTY,
        config=typed,
    )
    assert export(bulk_conf, typed) == upserted
    version = emit_version(
        work / "store",
        work / "emit",
        batch_size=batch_size,
        rows=ROWS_DIRTY,
        config=typed,
    )
    loaded_conf = fresh_target("typed_version")
    GraphEngine().tables(work / "store").load(
        loaded_conf, version, mode="bulk", staging_dir=work / "load"
    )
    assert without_nulls(export(loaded_conf, typed)) == without_nulls(upserted)
    persons = [json.loads(doc) for doc in upserted["Person"]]
    assert sorted(doc["pid"] for doc in persons) == ["p1", "p2", "p3"]
    return upserted


def assert_apply_reaches_a_grown_version(
    fresh_target: Callable[[str], DBConfig],
    work: Path,
    *,
    batch_size: int = 2,
) -> None:
    """An apply fills an empty target, and extends the schema of a populated one.

    A store holds :data:`ROWS`, is extended to :data:`MANIFEST` :func:`grown` and takes
    :data:`ROWS_GROWN`. The oracle is an apply of the grown version to an empty
    target, which must hold what a load of it gives; a target that held the
    first version and is brought to the grown one must hold the same.

    Args:
        fresh_target: As for :func:`assert_apply_equals_load`.
        work: A new directory for the store and the staging directories.
        batch_size: Rows per batch.
    """
    config = grown(MANIFEST)
    store = work / "store"
    first = emit_version(store, work / "emit-first", batch_size=batch_size)
    engine = GraphEngine()
    tables = engine.tables(store)
    tables.extend(manifest(config).require_schema())
    head = emit_version(
        store,
        work / "emit-grown",
        batch_size=batch_size,
        rows=ROWS_GROWN,
        config=config,
    )

    def emptied(label: str) -> DBConfig:
        # A backend with one database hands the same one out each time: what
        # the store recorded of it went with its rows.
        conf = fresh_target(label)
        TablesStore(store).forget_holds(target_identity(conf))
        return conf

    conf = emptied("grown-load")
    engine.define_schema(manifest(config), conf)
    tables.load(conf, head, batch_size=batch_size)
    loaded = without_nulls(export(conf, config))
    assert loaded["Team"] and any("region" in city for city in loaded["City"])

    conf = emptied("grown-fill")
    diff = tables.apply(conf, head, batch_size=batch_size)
    assert diff.a is None and diff.changed
    assert without_nulls(export(conf, config)) == loaded

    conf = emptied("grown-apply")
    tables.apply(conf, first, batch_size=batch_size)
    diff = tables.apply(conf, head, batch_size=batch_size)
    assert (diff.a, diff.b) == (first, head)
    assert without_nulls(export(conf, config)) == loaded
