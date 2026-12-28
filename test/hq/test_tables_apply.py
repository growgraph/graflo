"""Diffing graph-tables versions and applying a diff to a database.

The oracle is a load: a target that held version A and was brought to B by an
apply holds what a load of B gives (:func:`assert_apply_equals_load`). Grafeo
is embedded, so the target is a real backend without a container.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
import yaml
from click.testing import CliRunner
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.tables.manifest import VersionDiff
from graflo.cli.main import graflo as graflo_cli
from graflo.connections.grafeo import GrafeoConfig
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.hq.db_writer import DBWriter
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.api import TargetsNotApplied
from graflo.hq.tables.diff import diff_versions
from graflo.hq.tables.store import TablesStore, target_identity
from test.bulk.contract import (
    GROWN_MANIFEST,
    MANIFEST,
    ROWS_B,
    ROWS_GROWN,
    _registry,
    assert_apply_equals_load,
    assert_apply_reaches_a_grown_version,
    emit_version,
    export,
    manifest,
    without_nulls,
)

LIVES_IN = "Person__lives_in__City"


def _grafeo(label: str) -> GrafeoConfig:
    return GrafeoConfig(
        database=f"gf_apply_{label.replace('-', '_')}_{uuid4().hex[:8]}"
    )


def _versions(tmp_path: Path) -> tuple[Path, str, str]:
    store = tmp_path / "store"
    a = emit_version(store, tmp_path / "emit-a")
    b = emit_version(store, tmp_path / "emit-b", rows=ROWS_B, rebuild=True)
    return store, a, b


@pytest.fixture(scope="module")
def versions(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, str, str]:
    """A store holding versions A and B, which no test using it changes."""
    return _versions(tmp_path_factory.mktemp("versions"))


def _unrecorded(store: Path, version: str, label: str = "unrecorded") -> GrafeoConfig:
    """A target holding *version* that the store has no record of."""
    conf = _loaded(store, version, label)
    TablesStore(store).forget_holds(target_identity(conf))
    return conf


def _stop_after(monkeypatch: pytest.MonkeyPatch, writes: int) -> None:
    """Make the copy writer raise once it has written *writes* batches."""
    write, done = DBWriter._write_trusted_copy, 0

    async def stopping(self: DBWriter, gc: Any, conn_conf: Any) -> None:
        nonlocal done
        if done == writes:
            raise RuntimeError("stopped")
        done += 1
        await write(self, gc, conn_conf)

    monkeypatch.setattr(DBWriter, "_write_trusted_copy", stopping)


def _loaded(store: Path, version: str, label: str = "target") -> GrafeoConfig:
    conf = _grafeo(label)
    engine = GraphEngine()
    engine.define_schema(manifest(), conf)
    engine.tables(store).load(conf, version, batch_size=2)
    return conf


# -- the contract -----------------------------------------------------------------


def test_an_applied_diff_gives_the_graph_a_load_gives(tmp_path: Path) -> None:
    assert_apply_equals_load(_grafeo, tmp_path / "work")


# -- diff -------------------------------------------------------------------------


def test_a_diff_counts_each_change_per_table(
    tmp_path: Path,
    versions: tuple[Path, str, str],
) -> None:
    store, a, b = versions
    diff = diff_versions(TablesStore(store), a, b)
    assert diff.vertices["Person"].model_dump() == {
        "inserted": 1,  # p4
        "updated": 2,  # p1 renamed, p2's nick cleared
        "deleted": 1,  # p3
        "shared": False,
    }
    assert diff.vertices["City"].model_dump() == {
        "inserted": 0,
        "updated": 0,
        "deleted": 1,  # c2; c3 keeps its label
        "shared": False,
    }
    # A: p1-c1 home, p2-c1 home, p1-c2 work, p3-c2 home, p2-c3 work.
    # B: p1-c1 home, p1-c1 work, p2-c1 home, p4-c3 home.
    assert diff.edges[LIVES_IN].model_dump() == {
        "inserted": 2,
        "updated": 0,
        "deleted": 3,
        "shared": False,
    }


def test_a_version_diffed_with_itself_reads_no_table(
    tmp_path: Path,
    versions: tuple[Path, str, str],
) -> None:
    store, a, _ = versions
    diff = diff_versions(TablesStore(store), a, a)
    assert diff.changed == 0
    assert all(t.shared for t in [*diff.vertices.values(), *diff.edges.values()])


def test_a_diff_writes_the_changed_rows_where_asked(
    tmp_path: Path,
    versions: tuple[Path, str, str],
) -> None:
    import duckdb

    store, a, b = versions
    out = tmp_path / "changes"
    diff = diff_versions(TablesStore(store), a, b, out=out)
    assert VersionDiff.loads((out / "diff.yaml").read_text()) == diff
    person = out / "vertices" / "Person"
    assert sorted(p.name for p in person.iterdir()) == [
        "deleted.parquet",
        "inserted.parquet",
        "updated.parquet",
    ]
    assert sorted(p.name for p in (out / "vertices" / "City").iterdir()) == [
        "deleted.parquet"
    ]
    names = (
        duckdb.connect()
        .execute(
            f"SELECT name FROM read_parquet('{person / 'updated.parquet'}') ORDER BY pid"
        )
        .fetchall()
    )
    assert names == [("Ann C.",), ("Bob",)]
    with pytest.raises(ValueError, match="holds files"):
        diff_versions(TablesStore(store), a, b, out=out)


@settings(
    max_examples=8,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    before=st.dictionaries(
        st.sampled_from([f"p{i}" for i in range(6)]),
        st.sampled_from(["Ann", "Bo", "Cy"]),
        min_size=1,
    ),
    after=st.dictionaries(
        st.sampled_from([f"p{i}" for i in range(6)]),
        st.sampled_from(["Ann", "Bo", "Cy"]),
        min_size=1,
    ),
)
def test_a_diff_of_generated_versions_is_exact(
    tmp_path_factory: pytest.TempPathFactory,
    before: dict[str, str],
    after: dict[str, str],
) -> None:
    work = tmp_path_factory.mktemp("diff")
    store = work / "store"

    def rows(people: dict[str, str]) -> list[dict[str, Any]]:
        return [{"pid": pid, "name": name, "cid": "c1"} for pid, name in people.items()]

    a = emit_version(store, work / "a", rows=rows(before))
    b = emit_version(store, work / "b", rows=rows(after), rebuild=True)
    changes = diff_versions(TablesStore(store), a, b).vertices["Person"]
    assert changes.inserted == len(after.keys() - before.keys())
    assert changes.deleted == len(before.keys() - after.keys())
    assert changes.updated == sum(
        1 for pid in before.keys() & after.keys() if before[pid] != after[pid]
    )


# -- apply ------------------------------------------------------------------------


def test_apply_writes_upserts_then_edge_deletes_then_vertex_deletes(
    tmp_path: Path,
    versions: tuple[Path, str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store, a, b = versions
    conf = _loaded(store, a)
    calls: list[str] = []
    write, del_edges, del_vertices = (
        DBWriter._write_trusted_copy,
        DBWriter.delete_edges,
        DBWriter.delete_vertices,
    )

    async def record_write(self, gc, conn_conf) -> None:
        calls.extend(["upsert vertices"] * bool(gc.vertices))
        calls.extend(["upsert edges"] * bool(gc.edges))
        await write(self, gc, conn_conf)

    def record_edges(self, conn_conf, edge_id, endpoints) -> None:
        calls.append("delete edges")
        del_edges(self, conn_conf, edge_id, endpoints)

    def record_vertices(self, conn_conf, vertex, docs) -> None:
        calls.append("delete vertices")
        del_vertices(self, conn_conf, vertex, docs)

    monkeypatch.setattr(DBWriter, "_write_trusted_copy", record_write)
    monkeypatch.setattr(DBWriter, "delete_edges", record_edges)
    monkeypatch.setattr(DBWriter, "delete_vertices", record_vertices)
    GraphEngine().tables(store).apply(conf, b, batch_size=1)
    # B keeps no edge between the pairs whose edges go, so nothing is written
    # again after the edge deletes.
    phases = [c for i, c in enumerate(calls) if i == 0 or c != calls[i - 1]]
    assert phases == [
        "upsert vertices",
        "upsert edges",
        "delete edges",
        "delete vertices",
    ]


def test_an_edge_beside_a_deleted_parallel_one_is_kept(
    tmp_path: Path,
    versions: tuple[Path, str, str],
) -> None:
    """Deleting an edge removes its pair's other edges; apply writes them again."""
    store, a, b = versions
    conf = _loaded(store, b)
    GraphEngine().tables(store).apply(conf, a)
    edges = [json.loads(e) for e in export(conf)[str(("Person", "City", "lives_in"))]]
    assert [["p1"], ["c1"], {"role": "home", "since": 2020}] in edges
    assert not any(e[2]["role"] == "work" and e[1] == ["c1"] for e in edges)


def test_apply_clears_a_field_and_writes_a_union_list_whole(
    tmp_path: Path,
    versions: tuple[Path, str, str],
) -> None:
    store, a, b = versions
    conf = _loaded(store, a)
    people = {json.loads(p)["pid"]: json.loads(p) for p in export(conf)["Person"]}
    assert people["p2"]["nick"] == "b" and len(people["p1"]["tags"]) == 2
    GraphEngine().tables(store).apply(conf, b)
    graph = without_nulls(export(conf))
    people = {json.loads(p)["pid"]: json.loads(p) for p in graph["Person"]}
    assert "nick" not in people["p2"]
    assert people["p1"]["tags"] == ["x"]


def test_apply_records_the_version_the_target_then_holds(tmp_path: Path) -> None:
    store, a, b = _versions(tmp_path)
    conf = _loaded(store, a)
    GraphEngine().tables(store).apply(conf, b)
    mark = TablesStore(store).watermark(target_identity(conf))
    assert mark is not None and (mark.snapshot, mark.mode) == (b, "apply")


def test_an_apply_to_a_graph_with_no_recorded_version_is_refused(
    versions: tuple[Path, str, str],
) -> None:
    store, a, b = versions
    conf = _unrecorded(store, a)
    with pytest.raises(ValueError, match="records no version"):
        GraphEngine().tables(store).apply(conf, b)


@pytest.mark.parametrize("defined", [False, True])
def test_an_apply_fills_an_empty_target(
    versions: tuple[Path, str, str], defined: bool
) -> None:
    store, _, b = versions
    conf = _grafeo("empty")
    if defined:
        GraphEngine().define_schema(manifest(), conf)
    diff = GraphEngine().tables(store).apply(conf, b, batch_size=2)
    assert (diff.a, diff.b) == (None, b)
    assert VersionDiff.loads(diff.dumps()) == diff
    assert without_nulls(export(conf)) == without_nulls(
        export(_loaded(store, b, "whole"))
    )
    assert _held(store, conf) == b


def test_an_empty_target_said_to_hold_a_version_is_refused(
    versions: tuple[Path, str, str],
) -> None:
    store, a, b = versions
    with pytest.raises(ValueError, match="records no version"):
        GraphEngine().tables(store).apply(_grafeo("claimed"), b, base=a)


@pytest.mark.parametrize("by", ["apply", "load"])
def test_a_fill_that_stopped_is_finished_by_the_next_apply(
    versions: tuple[Path, str, str], monkeypatch: pytest.MonkeyPatch, by: str
) -> None:
    store, a, b = versions
    conf = _grafeo("stopped")
    tables = GraphEngine().tables(store)
    GraphEngine().define_schema(manifest(), conf)
    with monkeypatch.context() as stopping:
        _stop_after(stopping, 2)
        with pytest.raises(RuntimeError, match="stopped"):
            getattr(tables, by)(conf, a, batch_size=1)
    mark = TablesStore(store).watermark(target_identity(conf))
    assert mark is not None and (mark.snapshot, mark.applying) == (None, a)

    tables.apply(conf, b)

    assert without_nulls(export(conf)) == without_nulls(
        export(_loaded(store, b, "whole"))
    )


def test_an_upsert_load_that_stopped_is_finished_by_another(
    versions: tuple[Path, str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    store, a, _ = versions
    conf = _grafeo("load_again")
    tables = GraphEngine().tables(store)
    GraphEngine().define_schema(manifest(), conf)
    with monkeypatch.context() as stopping:
        _stop_after(stopping, 2)
        with pytest.raises(RuntimeError, match="stopped"):
            tables.load(conf, a, batch_size=1)
    tables.load(conf, a)
    assert _held(store, conf) == a


def test_a_stopped_apply_leaves_no_row_of_its_version_behind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``p4`` is in B alone: a diff from A to C, which hold the same rows, misses it."""
    store, a, b = _versions(tmp_path)
    conf = _loaded(store, a)
    tables = GraphEngine().tables(store)
    with monkeypatch.context() as stopping:
        _stop_after(stopping, 4)
        with pytest.raises(RuntimeError, match="stopped"):
            tables.apply(conf, b, batch_size=1)
    assert any('"p4"' in person for person in export(conf)["Person"])
    c = emit_version(store, tmp_path / "emit-c", rebuild=True)

    diff = tables.apply(conf, c)

    assert (diff.a, diff.b) == (b, c)
    assert without_nulls(export(conf)) == without_nulls(
        export(_loaded(store, c, "whole"))
    )
    assert _held(store, conf) == c


def test_an_apply_reaches_a_version_whose_schema_grew(tmp_path: Path) -> None:
    assert_apply_reaches_a_grown_version(_grafeo, tmp_path / "work")


def test_an_apply_extends_a_graph_tables_target(tmp_path: Path) -> None:
    assert_apply_reaches_a_grown_version(
        lambda label: GraphTablesConfig(root=tmp_path / f"db-{label}"),
        tmp_path / "work",
    )


def _grown_store(tmp_path: Path) -> str:
    """The store of :func:`_versions` extended from its head to the grown schema; the new head."""
    return (
        GraphEngine()
        .tables(tmp_path / "store")
        .extend(manifest(GROWN_MANIFEST).require_schema())
    )


def test_a_target_that_cannot_extend_its_schema_is_refused_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from graflo.db.grafeo.conn import GrafeoConnection

    store, a, _ = _versions(tmp_path)
    conf = _loaded(store, a)
    head = _grown_store(tmp_path)
    monkeypatch.setattr(GrafeoConnection, "supports_schema_extend", False)
    with pytest.raises(ValueError, match="adding types and properties"):
        GraphEngine().tables(store).apply(conf, head)
    mark = TablesStore(store).watermark(target_identity(conf))
    assert mark is not None and mark.versions == [a]


@pytest.mark.parametrize(("indexed", "refused"), [("region", False), ("label", True)])
def test_only_what_the_profile_says_of_held_properties_must_match(
    tmp_path: Path, indexed: str, refused: bool
) -> None:
    """An index over an added property is new to the target; one over a held one is not."""
    store, a, _ = _versions(tmp_path)
    conf = _loaded(store, a)
    grown = json.loads(json.dumps(GROWN_MANIFEST))
    grown["schema"]["db_profile"] = {
        "vertex_indexes": {"City": [{"properties": [indexed]}]}
    }
    tables = GraphEngine().tables(store)
    tables.extend(manifest(grown).require_schema())
    if refused:
        with pytest.raises(ValueError, match="another database profile"):
            tables.apply(conf)
        return
    tables.apply(conf)
    assert _held(store, conf) == tables.head()


def test_an_apply_from_another_version_names_both(
    tmp_path: Path,
    versions: tuple[Path, str, str],
) -> None:
    store, a, b = versions
    conf = _loaded(store, a)
    with pytest.raises(ValueError) as refused:
        GraphEngine().tables(store).apply(conf, a, base=b)
    assert a in str(refused.value) and b in str(refused.value)


def test_a_target_that_cannot_delete_is_refused(
    tmp_path: Path,
    versions: tuple[Path, str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from graflo.db.graph_tables.connection import GraphTablesConnection

    store, a, b = versions
    conf = GraphTablesConfig(root=tmp_path / "db")
    GraphEngine().tables(store).load(conf, a, mode="bulk", staging_dir=tmp_path / "s")
    monkeypatch.setattr(GraphTablesConnection, "supports_instance_delete", False)
    with pytest.raises(ValueError, match="delet"):
        GraphEngine().tables(store).apply(conf, b)


def test_versions_that_give_other_tables_are_refused(tmp_path: Path) -> None:
    store, a, _ = _versions(tmp_path)
    config = json.loads(json.dumps(MANIFEST))
    city = config["schema"]["core_schema"]["vertex_config"]["vertices"][1]
    city["properties"] = ["cid", "title"]
    config["ingestion_model"]["resources"][0]["pipeline"][1]["from"] = {
        "cid": "cid",
        "title": "label",
    }
    other = GraphManifest.from_config(config)
    other.finish_init()
    params = IngestionParams(mode="bulk", staging_dir=tmp_path / "c", rebuild=True)
    GraphEngine().ingest(
        other, GraphTablesConfig(root=store), params, data_source_registry=_registry()
    )
    c = TablesStore(store).latest()
    assert c is not None and c != a
    conf = _loaded(store, a)
    with pytest.raises(ValueError, match="other tables"):
        GraphEngine().tables(store).apply(conf, c)


def test_an_apply_stopped_twice_on_its_way_past_a_version_is_finished(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The record made while finishing B speaks of B's elements, not of those C adds."""
    store, a, _ = _versions(tmp_path)
    conf = _loaded(store, a)
    tables = GraphEngine().tables(store)
    tables.extend(manifest(GROWN_MANIFEST).require_schema())
    b = emit_version(store, tmp_path / "b", rows=ROWS_GROWN, config=GROWN_MANIFEST)
    further = json.loads(json.dumps(GROWN_MANIFEST))
    city = further["schema"]["core_schema"]["vertex_config"]["vertices"][1]
    city["properties"].append("zip")
    further["schema"]["db_profile"] = {
        "vertex_indexes": {"City": [{"properties": ["zip"]}]}
    }
    c = tables.extend(manifest(further).require_schema())
    for version in (b, c):
        with monkeypatch.context() as stopping:
            _stop_after(stopping, 1)
            with pytest.raises(RuntimeError, match="stopped"):
                tables.apply(conf, version, batch_size=1)

    tables.apply(conf, c)

    assert _held(store, conf) == c
    whole = _grafeo("whole")
    tables.apply(whole, c)
    assert without_nulls(export(conf, further)) == without_nulls(export(whole, further))


# -- the CLI ----------------------------------------------------------------------


def test_the_cli_diffs_and_applies(
    tmp_path: Path,
    versions: tuple[Path, str, str],
) -> None:
    store, a, b = versions
    conf = _loaded(store, a)
    target = tmp_path / "grafeo.yaml"
    target.write_text(yaml.safe_dump({"db_type": "grafeo", "database": conf.database}))
    runner = CliRunner()
    shown = runner.invoke(graflo_cli, ["tables", "diff", str(store), a, b])
    assert shown.exit_code == 0, shown.output
    assert VersionDiff.loads(shown.output) == diff_versions(TablesStore(store), a, b)

    refused = runner.invoke(
        graflo_cli,
        ["tables", "apply", str(store), "--target-path", str(target), "--from", b],
    )
    assert refused.exit_code != 0 and a in refused.output

    applied = runner.invoke(
        graflo_cli, ["tables", "apply", str(store), "--target-path", str(target)]
    )
    assert applied.exit_code == 0, applied.output
    mark = TablesStore(store).watermark(target_identity(conf))
    assert mark is not None and mark.snapshot == b


# -- watermarks -------------------------------------------------------------------


def test_an_upsert_load_over_a_graph_records_no_version(
    versions: tuple[Path, str, str],
) -> None:
    """The target then holds A and B together, which no version of the store is."""
    store, a, b = versions
    conf = _loaded(store, a, "over")
    tables = TablesStore(store)
    held = tables.watermark(target_identity(conf))
    assert held is not None and held.snapshot == a

    GraphEngine().tables(store).load(conf, b, batch_size=2)

    assert tables.watermark(target_identity(conf)) is None
    with pytest.raises(ValueError, match="records no version"):
        GraphEngine().tables(store).apply(conf, b)


def test_an_apply_under_another_profile_than_the_load_is_refused(
    versions: tuple[Path, str, str],
) -> None:
    """The target stores the names the load's profile gave."""
    store, a, b = versions
    conf = _loaded(store, a, "profile")
    renamed = manifest().require_schema().model_copy(deep=True)
    renamed.db_profile.vertex_storage_names = {"Person": "people"}
    renamed.finish_init()

    with pytest.raises(ValueError, match="another database profile"):
        GraphEngine().tables(store).apply(conf, b, schema=renamed)


# -- several targets --------------------------------------------------------------


def _held(store: Path, conf: GrafeoConfig) -> str | None:
    mark = TablesStore(store).watermark(target_identity(conf))
    return None if mark is None else mark.snapshot


def test_apply_all_brings_each_target_from_its_own_version(tmp_path: Path) -> None:
    store, a, b = _versions(tmp_path)
    behind, current = _loaded(store, a, "behind"), _loaded(store, b, "current")
    results = GraphEngine().tables(store).apply_all([behind, current])
    assert [r.target for r in results] == [
        target_identity(c).target_id() for c in (behind, current)
    ]
    assert all(r.error is None and r.diff is not None for r in results)
    first, second = (r.diff for r in results)
    assert first is not None and (first.a, first.b) == (a, b)
    assert second is not None and (second.a, second.b) == (b, b)
    assert _held(store, behind) == _held(store, current) == b
    assert without_nulls(export(behind)) == without_nulls(export(current))


def test_a_failing_target_keeps_its_version_and_the_others_go_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from graflo.hq.tables import apply as apply_module

    store, a, b = _versions(tmp_path)
    first, broken, last = (_loaded(store, a, n) for n in ("first", "broken", "last"))
    unloaded = _unrecorded(store, a, "unloaded")
    real = apply_module.apply_diff

    def apply_diff(schema, s, x, y, conn_conf, **kw):
        if conn_conf.database == broken.database:
            raise RuntimeError("connection lost")
        return real(schema, s, x, y, conn_conf, **kw)

    monkeypatch.setattr(apply_module, "apply_diff", apply_diff)
    with pytest.raises(TargetsNotApplied) as raised:
        GraphEngine().tables(store).apply_all([first, broken, unloaded, last])
    group = raised.value
    assert group.message.startswith("2 of 4 targets not applied")
    assert [type(e) for e in group.exceptions] == [RuntimeError, ValueError]
    assert group.exceptions[0].__notes__ == [
        f"target: {target_identity(broken).target_id()}"
    ]
    results = group.results
    assert [r.error is None for r in results] == [True, False, False, True]
    assert results[1].error == "RuntimeError: connection lost"
    assert results[2].error is not None and "records no version" in results[2].error
    assert (_held(store, first), _held(store, last)) == (b, b)
    assert (_held(store, broken), _held(store, unloaded)) == (a, None)

    # A later call catches the failed target up.
    monkeypatch.setattr(apply_module, "apply_diff", real)
    again = GraphEngine().tables(store).apply_all([broken])
    assert again[0].diff is not None and (again[0].diff.a, again[0].diff.b) == (a, b)
    assert _held(store, broken) == b


def test_the_cli_applies_to_several_targets_and_reports_a_failure(
    tmp_path: Path,
    versions: tuple[Path, str, str],
) -> None:
    store, a, b = versions
    loaded = _loaded(store, a, "cli-loaded")
    unloaded = _unrecorded(store, a, "cli-unloaded")
    paths = []
    for conf in (loaded, unloaded):
        path = tmp_path / f"{conf.database}.yaml"
        path.write_text(
            yaml.safe_dump({"db_type": "grafeo", "database": conf.database})
        )
        paths.append(path)
    runner = CliRunner()
    args = ["tables", "apply", str(store)]
    for path in paths:
        args += ["--target-path", str(path)]
    result = runner.invoke(graflo_cli, args)
    assert result.exit_code != 0
    assert f"{paths[0]}: applied version {a} -> {b}" in result.output
    assert f"{paths[1]}: not applied" in result.output
    assert "1 of 2 targets not applied" in result.output
    assert _held(store, loaded) == b

    both = runner.invoke(graflo_cli, [*args, "--from", a])
    assert both.exit_code == 2 and "one target" in both.output


def test_the_cli_fills_an_empty_target(
    tmp_path: Path, versions: tuple[Path, str, str]
) -> None:
    store, _, b = versions
    path = tmp_path / "empty.yaml"
    conf = _grafeo("cli-empty")
    path.write_text(yaml.safe_dump({"db_type": "grafeo", "database": conf.database}))
    result = CliRunner().invoke(
        graflo_cli, ["tables", "apply", str(store), "--target-path", str(path)]
    )
    assert result.exit_code == 0, result.output
    assert f"{path}: filled with version {b}" in result.output
