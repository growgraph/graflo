"""Export a database to a graph-tables version, page by page.

A database loaded from version A exports to a version whose diff against A is
empty. The databases here run in process: embedded Grafeo, which reads in
pages, and the file backend, which reads each type whole. The live backends
run the same round trip in their bulk-contract suites.
"""

from __future__ import annotations

import tracemalloc
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
import yaml
from click.testing import CliRunner

from graflo.cli.main import graflo as graflo_cli
from graflo.connections.grafeo import GrafeoConfig
from graflo.connections.graflo_backend import GraFloBackendConfig
from graflo.connections.onto import DBConfig
from graflo.db.manager import ConnectionManager
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.tables.diff import diff_versions
from graflo.hq.tables.export import DatabaseReader, UndeclaredFieldsError
from graflo.hq.tables.store import TablesStore, target_identity
from graflo.onto import DBType
from test.bulk.contract import ROWS, ROWS_B, emit_version, export, manifest


def _grafeo(label: str) -> GrafeoConfig:
    return GrafeoConfig(database=f"gf_export_{label}_{uuid4().hex[:8]}")


def _loaded(tmp_path: Path, conf: DBConfig) -> tuple[Path, str]:
    """A store with version A of the contract input, A bulk-loaded into *conf*."""
    store = tmp_path / "store"
    version = emit_version(store, tmp_path / "emit")
    GraphEngine().load_version(
        store, conf, version, mode="bulk", staging_dir=tmp_path / "load"
    )
    return store, version


@pytest.mark.parametrize(
    "target",
    [
        pytest.param(lambda tmp: _grafeo("rt"), id="grafeo"),
        pytest.param(
            lambda tmp: GraFloBackendConfig(output_dir=tmp / "db"), id="file-backend"
        ),
    ],
)
def test_an_exported_version_diffs_empty_against_the_loaded_one(
    tmp_path: Path, target: Any
) -> None:
    conf = target(tmp_path)
    store, loaded = _loaded(tmp_path, conf)

    exported = GraphEngine().export_version(
        store, conf, tmp_path / "export", page_size=2
    )

    tables = TablesStore(store)
    diff = diff_versions(tables, loaded, exported)
    assert not diff.changed, diff.dumps()
    snapshot = tables.snapshot(exported)
    assert snapshot.run.kind == "export"
    assert snapshot.parent is None
    mark = tables.watermark(target_identity(conf))
    assert mark is not None and (mark.snapshot, mark.mode) == (exported, "export")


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
        GraphEngine().export_version(store, other, tmp_path / "unknown")

    schema = manifest().require_schema()
    exported = GraphEngine().export_version(
        store, other, tmp_path / "given", schema=schema
    )
    assert TablesStore(store).snapshot(exported).vertices == {}


def test_a_field_the_schema_does_not_declare_refuses_the_export(
    tmp_path: Path,
) -> None:
    conf = _grafeo("undeclared")
    store, loaded = _loaded(tmp_path, conf)
    with ConnectionManager(connection_config=conf) as db:
        db.execute("MATCH (p:Person) SET p.shoe_size = 42")

    with pytest.raises(UndeclaredFieldsError, match=r"Person: \['shoe_size'\]"):
        GraphEngine().export_version(store, conf, tmp_path / "export")
    assert TablesStore(store).latest() == loaded


def test_an_edge_whose_relation_comes_from_the_data_is_refused() -> None:
    schema = manifest().require_schema().model_copy(deep=True)
    edge = next(iter(schema.core_schema.edge_config.values()))
    edge.relation = None

    with pytest.raises(ValueError, match="relation from the data"):
        DatabaseReader(schema, DBType.GRAFEO)


def test_an_exported_database_is_brought_up_to_date_with_no_named_base(
    tmp_path: Path,
) -> None:
    conf = _grafeo("apply")
    store, _ = _loaded(tmp_path, conf)
    engine = GraphEngine()
    engine.export_version(store, conf, tmp_path / "export")
    b = emit_version(store, tmp_path / "emit-b", rows=ROWS_B, rebuild=True)

    engine.apply_version(store, conf, b)

    fresh = _grafeo("b")
    engine.define_schema(manifest(), fresh)
    engine.load_version(store, fresh, b)
    assert export(conf) == export(fresh)


def test_the_cli_exports_a_database(tmp_path: Path) -> None:
    conf = GraFloBackendConfig(output_dir=tmp_path / "db")
    store, _ = _loaded(tmp_path, conf)
    conn = tmp_path / "conn.yaml"
    conn.write_text(
        yaml.safe_dump(
            {"db_type": "graflo_backend", "output_dir": str(tmp_path / "db")}
        )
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
        GraphEngine().load_version(
            store, conf, version, mode="bulk", staging_dir=work / "load"
        )
        tracemalloc.start()
        try:
            GraphEngine().export_version(store, conf, work / "export", page_size=500)
            return tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()

    small, large = peak(5_000), peak(20_000)
    assert large < 2 * small, (small, large)
