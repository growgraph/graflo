"""Export a database to a graph-tables version, page by page.

A database loaded from version A exports to a version whose diff against A is
empty. The databases here run in process: embedded Grafeo, which reads in
pages, and a graph-tables store. The live backends run the same round trip in
their bulk-contract suites.
"""

from __future__ import annotations

import json
import tracemalloc
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
import yaml
from click.testing import CliRunner

from graflo.cli.main import graflo as graflo_cli
from graflo.connections.grafeo import GrafeoConfig
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.connections.onto import DBConfig
from graflo.db.manager import ConnectionManager
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.tables.diff import diff_versions
from graflo.hq.tables.export import UndeclaredPropertiesError
from graflo.hq.tables.store import TablesStore, target_identity
from graflo.hq.write_prepare import UnnamedRelationError
from test.bulk.contract import (
    DATA_RELATION_MANIFEST,
    ROWS,
    ROWS_B,
    ROWS_KIND,
    assert_data_relation_export_diffs_empty,
    emit_version,
    export,
    manifest,
)


def _grafeo(label: str) -> GrafeoConfig:
    return GrafeoConfig(database=f"gf_export_{label}_{uuid4().hex[:8]}")


def _loaded(tmp_path: Path, conf: DBConfig) -> tuple[Path, str]:
    """A store with version A of the contract input, A bulk-loaded into *conf*."""
    store = tmp_path / "store"
    version = emit_version(store, tmp_path / "emit")
    GraphEngine().tables(store).load(
        conf, version, mode="bulk", staging_dir=tmp_path / "load"
    )
    return store, version


@pytest.mark.parametrize(
    "target",
    [
        pytest.param(lambda tmp: _grafeo("rt"), id="grafeo"),
        pytest.param(lambda tmp: GraphTablesConfig(root=tmp / "db"), id="graph-tables"),
    ],
)
def test_an_exported_version_diffs_empty_against_the_loaded_one(
    tmp_path: Path, target: Any
) -> None:
    conf = target(tmp_path)
    store, loaded = _loaded(tmp_path, conf)

    exported = (
        GraphEngine().tables(store).export(conf, tmp_path / "export", page_size=2)
    )

    tables = TablesStore(store)
    diff = diff_versions(tables, loaded, exported)
    assert not diff.changed, diff.dumps()
    snapshot = tables.snapshot(exported)
    assert snapshot.run.kind == "export"
    assert snapshot.parent is None
    mark = tables.watermark(target_identity(conf))
    assert mark is not None and (mark.snapshot, mark.mode) == (exported, "export")


def _as_text(value: Any) -> Any:
    """*value* as a backend that stores every scalar as text returns it."""
    if isinstance(value, bool | int | float):
        return str(value)
    return value


@pytest.fixture
def scalars_as_text(monkeypatch: pytest.MonkeyPatch) -> None:
    """Grafeo reads return every non-string scalar as text, as PostgreSQL's do."""
    from graflo.db.grafeo.conn import GrafeoConnection

    iter_docs, iter_edges = GrafeoConnection.iter_docs, GrafeoConnection.iter_edges

    def docs_as_text(self, *args: Any, **kwargs: Any) -> Any:
        for page in iter_docs(self, *args, **kwargs):
            yield [{k: _as_text(v) for k, v in doc.items()} for doc in page]

    def edges_as_text(self, *args: Any, **kwargs: Any) -> Any:
        for page in iter_edges(self, *args, **kwargs):
            yield [
                [source, target, {k: _as_text(v) for k, v in (props or {}).items()}]
                for source, target, props in page
            ]

    monkeypatch.setattr(GrafeoConnection, "iter_docs", docs_as_text)
    monkeypatch.setattr(GrafeoConnection, "iter_edges", edges_as_text)


def test_a_backend_holding_scalars_as_text_exports_the_types_it_was_loaded_with(
    tmp_path: Path, scalars_as_text: None
) -> None:
    conf = _grafeo("text")
    store, loaded = _loaded(tmp_path, conf)

    exported = (
        GraphEngine().tables(store).export(conf, tmp_path / "export", page_size=2)
    )

    tables = TablesStore(store)
    diff = diff_versions(tables, loaded, exported)
    assert not diff.changed, diff.dumps()
    edge = tables.snapshot(exported).edges["Person__lives_in__City"]
    assert edge.columns["since"] == "int64"
    assert (
        "since" in tables.version_schema(exported).inferred()["Person__lives_in__City"]
    )


def test_relations_from_the_data_export_their_types_from_a_text_backend(
    tmp_path: Path, scalars_as_text: None
) -> None:
    assert_data_relation_export_diffs_empty(
        lambda label: _grafeo(f"text_{label}"), tmp_path / "work"
    )


def test_paged_reads_return_every_row_whatever_the_page(tmp_path: Path) -> None:
    conf = _grafeo("pages")
    _loaded(tmp_path, conf)
    with ConnectionManager(connection_config=conf) as db:
        whole = sorted(map(repr, db.fetch_all_docs("Person")))
        edges = sorted(map(repr, db.fetch_all_edges("Person", "City", "lives_in")))
        for size in (1, 2, len(whole), len(whole) + 1):
            pages = list(db.iter_docs("Person", page_size=size))
            assert all(len(page) <= size for page in pages)
            assert sorted(repr(d) for page in pages for d in page) == whole
            rows = [
                r
                for page in db.iter_edges("Person", "City", "lives_in", page_size=size)
                for r in page
            ]
            assert sorted(map(repr, rows)) == edges


def test_the_schema_defaults_to_the_one_of_the_version_the_database_holds(
    tmp_path: Path,
) -> None:
    conf = _grafeo("default")
    store, _ = _loaded(tmp_path, conf)
    other = _grafeo("unknown")

    with pytest.raises(ValueError, match="no single version"):
        GraphEngine().tables(store).export(other, tmp_path / "unknown")

    schema = manifest().require_schema()
    exported = (
        GraphEngine().tables(store).export(other, tmp_path / "given", schema=schema)
    )
    assert TablesStore(store).snapshot(exported).vertices == {}


def test_a_field_the_schema_does_not_declare_refuses_the_export(
    tmp_path: Path,
) -> None:
    conf = _grafeo("undeclared")
    store, loaded = _loaded(tmp_path, conf)
    with ConnectionManager(connection_config=conf) as db:
        db.execute("MATCH (p:Person) SET p.shoe_size = 42")

    with pytest.raises(UndeclaredPropertiesError, match=r"Person: \['shoe_size'\]"):
        GraphEngine().tables(store).export(conf, tmp_path / "export")
    assert TablesStore(store).latest() == loaded


@pytest.mark.parametrize(
    "target",
    [
        pytest.param(lambda tmp, label: _grafeo(label), id="grafeo"),
        pytest.param(
            lambda tmp, label: GraphTablesConfig(root=tmp / label),
            id="graph-tables",
        ),
    ],
)
def test_an_edge_whose_relation_comes_from_the_data_exports_a_table_per_relation(
    tmp_path: Path, target: Any
) -> None:
    assert_data_relation_export_diffs_empty(
        lambda label: target(tmp_path, label), tmp_path / "work"
    )


#: :data:`ROWS_KIND` with one record whose relation field is null.
ROWS_NULL_KIND = [
    dict(row, kind=None) if i == 3 else row for i, row in enumerate(ROWS_KIND)
]


def test_a_null_relation_exports_where_the_database_stores_it(
    tmp_path: Path,
) -> None:
    store = tmp_path / "store"
    version = emit_version(
        store, tmp_path / "emit", rows=ROWS_NULL_KIND, config=DATA_RELATION_MANIFEST
    )
    assert "Person____City" in TablesStore(store).snapshot(version).edges
    conf = GraphTablesConfig(root=tmp_path / "db")
    GraphEngine().tables(store).load(
        conf, version, mode="bulk", staging_dir=tmp_path / "load"
    )

    exported = (
        GraphEngine().tables(store).export(conf, tmp_path / "export", page_size=2)
    )

    assert not diff_versions(TablesStore(store), version, exported).changed


def test_a_cypher_target_refuses_rows_with_no_relation_before_writing(
    tmp_path: Path,
) -> None:
    store = tmp_path / "store"
    version = emit_version(
        store, tmp_path / "emit", rows=ROWS_NULL_KIND, config=DATA_RELATION_MANIFEST
    )
    conf = _grafeo("null")

    with pytest.raises(UnnamedRelationError, match="Person -> City: 1 rows"):
        GraphEngine().tables(store).load(
            conf, version, mode="bulk", staging_dir=tmp_path / "load"
        )
    with ConnectionManager(connection_config=conf) as db:
        assert db.fetch_all_docs("Person") == []


def test_an_upsert_into_a_cypher_target_refuses_rows_with_no_relation(
    tmp_path: Path,
) -> None:
    from graflo.hq.ingestion_parameters import IngestionParams
    from test.bulk.contract import _registry

    conf = _grafeo("upsert_null")
    graph = manifest(DATA_RELATION_MANIFEST)
    engine = GraphEngine(target_db_flavor=conf.connection_type)
    engine.define_schema(graph, conf)

    with pytest.raises(UnnamedRelationError, match="relationship needs a type"):
        engine.ingest(
            graph,
            conf,
            IngestionParams(batch_size=10, on_doc_error="fail"),
            data_source_registry=_registry(ROWS_NULL_KIND),
        )


def test_a_declared_relation_stored_under_another_name_is_left_to_its_edge(
    tmp_path: Path,
) -> None:
    """The profile stores ``lives_in`` as ``LIVES_IN``; the export does not read it twice."""
    config = json.loads(json.dumps(DATA_RELATION_MANIFEST))
    config["schema"]["db_profile"] = {
        "edge_specs": [
            {
                "source": "Person",
                "target": "City",
                "relation": "lives_in",
                "relation_name": "LIVES_IN",
            }
        ]
    }
    schema = manifest(config).require_schema()
    store = tmp_path / "store"
    version = emit_version(
        store, tmp_path / "emit", rows=ROWS_KIND, config=DATA_RELATION_MANIFEST
    )
    conf = _grafeo("renamed")
    GraphEngine().tables(store).load(
        conf,
        version,
        schema=schema,
        mode="bulk",
        staging_dir=tmp_path / "load",
    )
    with ConnectionManager(connection_config=conf) as db:
        assert db.edge_relations("Person", "City") == [
            "LIVES_IN",
            "visited",
            "works_in",
        ]

    exported = (
        GraphEngine()
        .tables(store)
        .export(conf, tmp_path / "export", schema=schema, page_size=2)
    )

    assert not diff_versions(TablesStore(store), version, exported).changed


def test_an_exported_database_is_brought_up_to_date_with_no_named_base(
    tmp_path: Path,
) -> None:
    conf = _grafeo("apply")
    store, _ = _loaded(tmp_path, conf)
    engine = GraphEngine()
    engine.tables(store).export(conf, tmp_path / "export")
    b = emit_version(store, tmp_path / "emit-b", rows=ROWS_B, rebuild=True)

    engine.tables(store).apply(conf, b)

    fresh = _grafeo("b")
    engine.define_schema(manifest(), fresh)
    engine.tables(store).load(fresh, b)
    assert export(conf) == export(fresh)


def test_the_cli_exports_a_database(tmp_path: Path) -> None:
    conf = GraphTablesConfig(root=tmp_path / "db")
    store, _ = _loaded(tmp_path, conf)
    conn = tmp_path / "conn.yaml"
    conn.write_text(
        yaml.safe_dump({"db_type": "graph_tables", "root": str(tmp_path / "db")})
    )

    result = CliRunner().invoke(
        graflo_cli,
        [
            "tables",
            "export",
            str(store),
            "--source-path",
            str(conn),
            "--staging-dir",
            str(tmp_path / "export"),
        ],
    )

    assert result.exit_code == 0, result.output
    assert "exported version" in result.output


@pytest.mark.performance
def test_export_memory_does_not_grow_with_the_graph(tmp_path: Path) -> None:
    """The Python peak of an export stays near one page as the graph grows.

    Staging and the fold run on disk and in DuckDB, outside what tracemalloc
    sees; what it sees is the pages read and staged.
    """

    def peak(n: int) -> int:
        rows = [
            {**ROWS[i % len(ROWS)], "pid": f"p{i}", "cid": f"c{i % 97}"}
            for i in range(n)
        ]
        work = tmp_path / str(n)
        store = work / "store"
        version = emit_version(store, work / "emit", rows=rows, batch_size=1000)
        conf = _grafeo(f"mem{n}")
        GraphEngine().tables(store).load(
            conf, version, mode="bulk", staging_dir=work / "load"
        )
        tracemalloc.start()
        try:
            GraphEngine().tables(store).export(conf, work / "export", page_size=500)
            return tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()

    small, large = peak(5_000), peak(20_000)
    assert large < 2 * small, (small, large)


class _ArangoShaped:
    """A connection that returns rows as ArangoDB stores them.

    Each document carries ``_key``; each edge carries its ``relation``.
    """

    def __init__(self, inner: Any) -> None:
        self.inner = inner

    def iter_docs(self, name: str, *, page_size: int) -> Any:
        for page in self.inner.iter_docs(name, page_size=page_size):
            yield [{"_key": f"k{i}", **doc} for i, doc in enumerate(page)]

    def iter_edges(self, source: str, target: str, relation: Any, **kw: Any) -> Any:
        for page in self.inner.iter_edges(source, target, relation, **kw):
            yield [
                [
                    row[0],
                    row[1],
                    {**(row[2] if len(row) > 2 else {}), "relation": relation},
                ]
                for row in page
            ]

    def edge_relations(self, *args: Any, **kwargs: Any) -> Any:
        return self.inner.edge_relations(*args, **kwargs)

    def close(self) -> None:
        self.inner.close()


def test_an_edge_identity_naming_the_relation_exports_the_key_it_was_written_with(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A table holds one relation, so ``relation`` is neither a column nor part of the key.

    The contract edge's identity names ``relation``. A database that stores
    the relation on each edge exports the keys the version was written with.
    """
    from graflo.connections.onto import ArangoConfig

    loaded_into = GraphTablesConfig(root=tmp_path / "db")
    store, loaded = _loaded(tmp_path, loaded_into)
    open_read = ConnectionManager.open_read_connection

    def arango_shaped(conf: DBConfig, *, require: Any) -> _ArangoShaped:
        return _ArangoShaped(open_read(loaded_into, require=require))

    monkeypatch.setattr(ConnectionManager, "open_read_connection", arango_shaped)
    exported = (
        GraphEngine()
        .tables(store)
        .export(
            ArangoConfig(uri="http://localhost:8529", database="shaped"),
            tmp_path / "export",
            page_size=2,
            schema=TablesStore(store).version_schema(loaded).authored,
        )
    )

    tables = TablesStore(store)
    diff = diff_versions(tables, loaded, exported)
    assert not diff.changed, diff.dumps()
    contract = tables.version_schema(exported).contract
    edge = contract.edge(("Person", "City", "lives_in"))
    assert "relation" not in {c.name for c in edge.columns}
