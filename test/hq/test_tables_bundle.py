"""Import bundles: a graph-tables version as files a database's own importer reads.

The graph is the SQL/PGQ test's, with typed properties added to ``Person``
(a list, a timestamp, a double, a boolean) and a secondary index on its
name. One name holds a newline and quotes: Neo4j imports it as a multiline
field, and TigerGraph's loader cannot read it, so it goes to an upsert.
Whether a bundle imports is checked against live databases in each backend's
``test_bundle.py``.
"""

from __future__ import annotations

import copy
import gzip
import os
from pathlib import Path
from typing import Any, cast

import pytest
import yaml
from click.testing import CliRunner

from graflo.cli.main import graflo as graflo_cli
from graflo.hq.tables.bundles import TARGETS, BundleTarget, write_bundle
from graflo.hq.tables.bundles.base import BUNDLE_FILE, BundleWriter
from graflo.hq.tables.bundles.neo4j import Neo4jBundleError, cell, check_name
from graflo.hq.tables.store import TablesStore
from test.hq.test_tables_ddl import MANIFEST, ROWS, _emit

GOLDENS = Path(__file__).parent / "goldens"
WRITE_GOLDENS = os.environ.get("GRAFLO_WRITE_BUNDLE_GOLDENS") == "1"


def _manifest() -> dict[str, Any]:
    config: dict[str, Any] = copy.deepcopy(MANIFEST)
    person = config["schema"]["core_schema"]["vertex_config"]["vertices"][0]
    person["properties"] += [
        {"name": "tags", "type": "LIST", "item_type": "STRING"},
        {"name": "born", "type": "DATETIME"},
        {"name": "score", "type": "DOUBLE"},
        {"name": "vip", "type": "BOOL"},
    ]
    config["schema"]["db_profile"] = {
        "vertex_indexes": {"Person": [{"properties": ["name"]}]}
    }
    resource = config["ingestion_model"]["resources"][0]
    resource["pipeline"][0]["from"].update(
        {"tags": "tags", "born": "born", "score": "score", "vip": "vip"}
    )
    return config


def _rows() -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = copy.deepcopy(ROWS)
    rows[0].update(
        name='Ann "A"\nSmith',
        tags=["a", "b"],
        born="2001-02-03T04:05:06+00:00",
        score=1.5,
        vip=True,
    )
    # A friend takes only its key: the row's other fields describe the row's person.
    rows[1].update(friend="p3", tags=[], score=2.0, vip=False)
    return rows


@pytest.fixture(scope="module")
def version(tmp_path_factory: pytest.TempPathFactory) -> tuple[TablesStore, str]:
    return _emit(tmp_path_factory.mktemp("bundle"), _manifest(), _rows())


def _render(out: Path, snapshot_id: str) -> str:
    """Every file of the bundle as text, in the order bundle.yaml lists them."""
    meta = yaml.safe_load((out / BUNDLE_FILE).read_text())
    parts = [f"=== {BUNDLE_FILE}", (out / BUNDLE_FILE).read_text()]
    for relative in meta["files"]:
        path = out / relative
        data = path.read_bytes()
        if relative.endswith(".gz"):
            data = gzip.decompress(data)
        parts += [f"=== {relative}", data.decode()]
    return (
        "\n".join(parts)
        .replace(snapshot_id, "<ID>")
        .replace(f"graflo: {meta['graflo']}", "graflo: <VERSION>")
    )


@pytest.mark.parametrize("target", TARGETS)
def test_each_bundle_is_the_golden_one(
    version: tuple[TablesStore, str], tmp_path: Path, target: BundleTarget
) -> None:
    store, snapshot_id = version
    write_bundle(store, snapshot_id, target, tmp_path / "b")
    text = _render(tmp_path / "b", snapshot_id)
    path = GOLDENS / f"bundle_{target}.txt"
    if WRITE_GOLDENS:
        path.write_text(text)
    assert text == path.read_text()


@pytest.mark.parametrize("target", TARGETS)
def test_a_bundle_counts_every_row_of_the_version(
    version: tuple[TablesStore, str], tmp_path: Path, target: BundleTarget
) -> None:
    store, snapshot_id = version
    manifest = write_bundle(store, snapshot_id, target, tmp_path / "b")
    snapshot = store.snapshot(snapshot_id)
    assert sum(manifest.vertices.values()) == sum(
        t.rows for t in snapshot.vertices.values()
    )
    assert sum(manifest.edges.values()) == sum(t.rows for t in snapshot.edges.values())
    assert manifest.snapshot_id == snapshot_id
    assert manifest.target == target
    assert not (tmp_path / "b" / ".staging").exists()
    on_disk = {
        str(p.relative_to(tmp_path / "b"))
        for p in (tmp_path / "b").rglob("*")
        if p.is_file()
    }
    assert on_disk == {*manifest.files, BUNDLE_FILE}


def test_a_row_the_tigergraph_loader_cannot_read_becomes_an_upsert(
    version: tuple[TablesStore, str], tmp_path: Path
) -> None:
    store, snapshot_id = version
    manifest = write_bundle(store, snapshot_id, "tigergraph", tmp_path / "b")
    upserts = [f for f in manifest.files if f.startswith("upserts/")]
    assert upserts == ["upserts/vertices-00000.json"]
    persons = (tmp_path / "b" / "data" / "v_Person.dat").read_text().splitlines()
    assert [line.split("~^|^~")[0] for line in persons] == ["p2", "p3"]
    script = (tmp_path / "b" / "load.sh").read_text()
    assert "upsert new_vertex_only=true upserts/vertices-00000.json" in script


def test_the_database_name_can_be_given(
    version: tuple[TablesStore, str], tmp_path: Path
) -> None:
    store, snapshot_id = version
    manifest = write_bundle(
        store, snapshot_id, "arango", tmp_path / "b", database="trips"
    )
    assert manifest.database == "trips"
    assert "--server.database 'trips'" in (tmp_path / "b" / "import.sh").read_text()


def test_a_given_staging_directory_is_kept(
    version: tuple[TablesStore, str], tmp_path: Path
) -> None:
    store, snapshot_id = version
    write_bundle(
        store, snapshot_id, "neo4j", tmp_path / "b", staging_dir=tmp_path / "s"
    )
    assert any((tmp_path / "s").iterdir())


@pytest.mark.parametrize("target", TARGETS)
def test_a_stopped_bundle_resumes_to_the_same_files(
    version: tuple[TablesStore, str],
    tmp_path: Path,
    target: BundleTarget,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store, snapshot_id = version

    def stop(self, schema, chunk) -> None:
        raise RuntimeError("stopped")

    with monkeypatch.context() as patch:
        patch.setattr(BundleWriter, "bulk_write_edges", stop)
        with pytest.raises(RuntimeError, match="stopped"):
            write_bundle(store, snapshot_id, target, tmp_path / "b")

    write_bundle(store, snapshot_id, target, tmp_path / "b")
    assert (
        _render(tmp_path / "b", snapshot_id)
        == (GOLDENS / f"bundle_{target}.txt").read_text()
    )
    assert not (tmp_path / "b" / ".staging").exists()


def test_a_staging_directory_of_another_bundle_is_refused(
    version: tuple[TablesStore, str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store, snapshot_id = version

    def stop(self, schema, chunk) -> None:
        raise RuntimeError("stopped")

    with monkeypatch.context() as patch:
        patch.setattr(BundleWriter, "bulk_write_edges", stop)
        with pytest.raises(RuntimeError, match="stopped"):
            write_bundle(store, snapshot_id, "neo4j", tmp_path / "b")

    with pytest.raises(ValueError, match="holds a bundle of version"):
        write_bundle(store, snapshot_id, "arango", tmp_path / "b")


def test_a_directory_holding_files_is_refused(
    version: tuple[TablesStore, str], tmp_path: Path
) -> None:
    store, snapshot_id = version
    (tmp_path / "b").mkdir()
    (tmp_path / "b" / "x").write_text("")
    with pytest.raises(ValueError, match="holds files"):
        write_bundle(store, snapshot_id, "neo4j", tmp_path / "b")
    (tmp_path / "s").mkdir()
    (tmp_path / "s" / "x").write_text("")
    with pytest.raises(ValueError, match="holds files"):
        write_bundle(
            store, snapshot_id, "neo4j", tmp_path / "c", staging_dir=tmp_path / "s"
        )


def test_an_unknown_target_is_refused(
    version: tuple[TablesStore, str], tmp_path: Path
) -> None:
    store, snapshot_id = version
    with pytest.raises(ValueError, match="no bundle for 'falkordb'"):
        write_bundle(store, snapshot_id, cast(BundleTarget, "falkordb"), tmp_path / "b")


def test_a_value_neo4j_cannot_import_refuses_the_bundle_and_leaves_no_description(
    tmp_path: Path,
) -> None:
    rows = _rows()
    rows[0]["tags"] = ["a\x1fb"]
    store, snapshot_id = _emit(tmp_path / "v", _manifest(), rows)
    with pytest.raises(Neo4jBundleError, match="delimiter"):
        write_bundle(store, snapshot_id, "neo4j", tmp_path / "b")
    assert not (tmp_path / "b" / BUNDLE_FILE).exists()


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (True, ("boolean", "true")),
        (7, ("long", "7")),
        (1.5, ("double", "1.5")),
        ("x", ("string", "x")),
        (["a", "b"], ("string[]", "a\x1fb")),
        ([], (None, "")),
    ],
)
def test_a_value_takes_the_neo4j_type_the_online_load_stores(
    value: Any, expected: tuple[str | None, str]
) -> None:
    assert cell(value) == expected


@pytest.mark.parametrize("value", [[1, "a"], [[1]], float("nan"), 2**64, {"a": 1}])
def test_a_value_neo4j_cannot_import_is_refused(value: Any) -> None:
    with pytest.raises(Neo4jBundleError):
        cell(value)


@pytest.mark.parametrize("name", ["a:b", "a=b", "a,b", "", "it's"])
def test_a_name_an_import_argument_cannot_hold_is_refused(name: str) -> None:
    with pytest.raises(Neo4jBundleError):
        check_name(name, "label")


def test_the_cli_writes_a_bundle(
    version: tuple[TablesStore, str], tmp_path: Path
) -> None:
    store, snapshot_id = version
    result = CliRunner().invoke(
        graflo_cli,
        [
            "tables",
            "bundle",
            str(store.root),
            snapshot_id,
            "--target",
            "tigergraph",
            "--out",
            str(tmp_path / "b"),
        ],
    )
    assert result.exit_code == 0, result.output
    assert "./load.sh" in result.output
    assert (tmp_path / "b" / BUNDLE_FILE).exists()
