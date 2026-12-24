"""The catalog decides which versions exist; drop, gc and verify work on it."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.tables.layout import TablesLayout
from graflo.architecture.tables.manifest import TargetIdentity
from graflo.connections.sources import FilesConnConfig
from graflo.hq.tables import catalog
from graflo.hq.tables.catalog import MovedOnError
from graflo.hq.tables.lock import StoreLockedError, acquire, release
from graflo.hq.tables.ops import collect_garbage, drop_versions, verify_store
from graflo.hq.tables.store import TablesStore
from graflo.onto import DBType
from test.bulk.contract import emit_version, manifest
from test.hq.test_tables_s3 import endpoint, root  # noqa: F401  (fixtures)
from test.tables_seed import seed

SCHEMA = manifest().require_schema()
PEOPLE = GraphContainer(vertices={"Person": [{"pid": "p1", "name": "Ann"}]})
CITIES = GraphContainer(vertices={"City": [{"cid": "c1", "label": "Paris"}]})


def _chain(path: Path, *containers: GraphContainer) -> tuple[TablesStore, list[str]]:
    """A store at *path* holding one version per container, each on the last."""
    ids = [seed(path, SCHEMA, gc) for gc in containers]
    return TablesStore(path), ids


def _mark(store: TablesStore, snapshot_id: str, name: str = "db") -> TargetIdentity:
    target = TargetIdentity(db_type="neo4j", uri="bolt://localhost:7687", database=name)
    store.record_holds(target, snapshot_id, "bulk", SCHEMA)
    return target


# -- the catalog ---------------------------------------------------------------


def test_a_commit_planned_on_an_older_head_is_refused(tmp_path: Path) -> None:
    store, (first, second) = _chain(tmp_path / "s", PEOPLE, CITIES)
    seq = store.catalog().seq

    with pytest.raises(MovedOnError, match="moved on"):
        catalog.commit(store, "20990101T000000Z-abcd", planned_on=first, checked_at=seq)

    assert store.versions() == [first, second]


def test_a_change_that_loses_the_race_decides_again_on_the_new_entry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store, (first, second, third) = _chain(tmp_path / "s", PEOPLE, CITIES, PEOPLE)
    create_text = type(store.files).create_text
    raced = []

    def _race(self: Any, relative: str, text: str) -> bool:
        if relative.startswith("catalog/") and not raced:
            raced.append(relative)
            # Another change lands on the same entry first: a drop.
            drop_versions(store, [first])
        return create_text(self, relative, text)

    monkeypatch.setattr(type(store.files), "create_text", _race)
    seq = store.catalog().seq
    catalog.commit(store, "20990101T000000Z-abcd", planned_on=third, checked_at=seq)

    assert store.versions() == [second, third, "20990101T000000Z-abcd"]
    assert store.latest() == "20990101T000000Z-abcd"


def test_a_changed_reading_of_a_version_changes_no_other(tmp_path: Path) -> None:
    store, (only,) = _chain(tmp_path / "s", PEOPLE)
    snapshot, schema = store.snapshot(only), store.version_schema(only).authored
    snapshot.vertices.clear()
    schema.db_profile.db_flavor = DBType.NEO4J

    again = TablesStore(tmp_path / "s")
    assert set(again.snapshot(only).vertices) == {"Person"}
    held = again.version_schema(only).authored
    assert held.db_profile.db_flavor != DBType.NEO4J


def test_a_version_changed_on_disk_is_read_again(tmp_path: Path) -> None:
    store, (only,) = _chain(tmp_path / "s", PEOPLE)
    snapshot = store.snapshot(only)
    other = snapshot.model_copy(update={"graflo_version": "0.0.0"})
    store.write_text(store.layout.snapshot_file(only), other.dumps())

    assert store.snapshot(only).graflo_version == "0.0.0"


def test_a_snapshot_no_entry_lists_is_no_version(tmp_path: Path) -> None:
    store, (first,) = _chain(tmp_path / "s", PEOPLE)
    stray = "20990101T000000Z-abcd"
    store.write_text(
        TablesLayout.snapshot_file(stray),
        store.read_snapshot(first).model_copy(update={"id": stray}).dumps(),
    )

    assert store.versions() == [first]
    with pytest.raises(FileNotFoundError):
        store.snapshot(stray)


def test_a_store_without_a_catalog_is_refused(tmp_path: Path) -> None:
    store, _ = _chain(tmp_path / "s", PEOPLE)
    for path in store.files.list_files("catalog"):
        store.files.delete(path)

    with pytest.raises(ValueError, match="has no catalog"):
        TablesStore(tmp_path / "s").open()


# -- drop ----------------------------------------------------------------------


def test_drop_unlists_a_version_and_deletes_nothing(tmp_path: Path) -> None:
    store, (first, second) = _chain(tmp_path / "s", PEOPLE, CITIES)
    files = store.files.list_files("snapshots")

    result = drop_versions(store, [first])

    assert result.dropped == [first]
    assert store.versions() == [second]
    assert store.files.list_files("snapshots") == files
    assert store.catalog().change == "drop"


def test_the_head_is_never_dropped(tmp_path: Path) -> None:
    store, (_, second) = _chain(tmp_path / "s", PEOPLE, CITIES)

    with pytest.raises(ValueError, match="is the head"):
        drop_versions(store, [second])


def test_a_version_a_target_holds_is_dropped_only_with_its_watermark(
    tmp_path: Path,
) -> None:
    store, (first, second) = _chain(tmp_path / "s", PEOPLE, CITIES)
    target = _mark(store, first)

    with pytest.raises(ValueError, match="watermark names"):
        drop_versions(store, [first])
    assert store.versions() == [first, second]

    result = drop_versions(store, [first], forget_targets=True)
    assert result.forgotten_targets == [target.target_id()]
    assert store.watermark(target) is None


def test_keep_retains_the_newest_and_every_version_a_target_holds(
    tmp_path: Path,
) -> None:
    store, ids = _chain(tmp_path / "s", PEOPLE, CITIES, PEOPLE, CITIES)
    _mark(store, ids[1])

    result = drop_versions(store, keep=1)

    assert result.dropped == [ids[0], ids[2]]
    assert list(result.kept_for_targets) == [ids[1]]
    assert store.versions() == [ids[1], ids[3]]


# -- gc ------------------------------------------------------------------------


def test_gc_keeps_what_live_versions_reference_and_deletes_the_rest(
    tmp_path: Path,
) -> None:
    store, (first, second) = _chain(tmp_path / "s", PEOPLE, CITIES)
    # The second version shares the first's Person table.
    shared = store.snapshot(second).vertices["Person"].files[0].path
    assert TablesLayout.snapshot_of(shared) == first
    drop_versions(store, [first])

    preview = collect_garbage(store, dry_run=True)
    result = collect_garbage(store)

    assert preview.deleted == result.deleted
    assert TablesLayout.snapshot_file(first) in result.deleted
    assert shared not in result.deleted
    assert store.files.exists(shared)
    assert store.catalog().change == "gc"
    assert verify_store(store) == []


def test_gc_waits_for_the_run_holding_the_store(tmp_path: Path) -> None:
    store, _ = _chain(tmp_path / "s", PEOPLE)
    acquire(store, "busy-run")

    with pytest.raises(StoreLockedError):
        collect_garbage(store)

    release(store, "busy-run")


def test_a_run_that_checked_its_files_before_a_gc_does_not_commit(
    tmp_path: Path,
) -> None:
    store, (first,) = _chain(tmp_path / "s", PEOPLE)
    checked = store.catalog().seq
    collect_garbage(store)

    with pytest.raises(MovedOnError, match="garbage collection"):
        catalog.commit(
            store, "20990101T000000Z-abcd", planned_on=first, checked_at=checked
        )


def test_a_stopped_run_whose_parts_gc_deleted_writes_them_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store_path = tmp_path / "s"
    emit_version(store_path, tmp_path / "first")
    store = TablesStore(store_path)
    commit = catalog.commit

    def _stop(*args: object, **kwargs: object) -> object:
        raise RuntimeError("stopped")

    monkeypatch.setattr(catalog, "commit", _stop)
    with pytest.raises(RuntimeError, match="stopped"):
        emit_version(store_path, tmp_path / "second")
    removed = collect_garbage(store).deleted
    assert any(p.endswith(".parquet") for p in removed)

    monkeypatch.setattr(catalog, "commit", commit)
    version = emit_version(store_path, tmp_path / "second")

    assert store.latest() == version
    assert verify_store(store, digests=True) == []


def test_gc_keeps_the_index_of_a_live_edge_table(tmp_path: Path) -> None:
    store_path = tmp_path / "s"
    first = emit_version(store_path, tmp_path / "first")
    second = emit_version(store_path, tmp_path / "second")
    store = TablesStore(store_path)
    drop_versions(store, [first])

    collect_garbage(store)

    indexes = [
        f.path for t in store.snapshot(second).edges.values() for f in t.by_target
    ]
    assert indexes and all(store.files.exists(path) for path in indexes)
    assert verify_store(store, digests=True) == []


def test_a_version_being_applied_is_held_as_the_one_it_replaces(tmp_path: Path) -> None:
    store, (first, second, third) = _chain(tmp_path / "s", PEOPLE, CITIES, PEOPLE)
    target = _mark(store, first)
    store.record_holds(target, first, "apply", SCHEMA, applying=second)

    for version in (first, second):
        with pytest.raises(ValueError, match="a watermark names"):
            drop_versions(store, [version])
    result = drop_versions(store, [second], forget_targets=True)

    assert result.forgotten_targets == [target.target_id()]
    assert store.watermark(target) is None and store.versions() == [first, third]


# -- verify --------------------------------------------------------------------


def test_verify_finds_a_missing_part_and_a_stale_watermark(tmp_path: Path) -> None:
    store, (first, second) = _chain(tmp_path / "s", PEOPLE, CITIES)
    part = store.snapshot(second).vertices["City"].files[0].path
    store.files.delete(part)
    drop_versions(store, [first])
    target = TargetIdentity(db_type="neo4j", uri="bolt://h:7687")
    store.record_holds(target, first, "bulk", SCHEMA)

    findings = {f.where: f.problem for f in verify_store(store)}

    assert findings[part] == "missing"
    assert "not live" in findings[f"targets/{target.target_id()}.yaml"]


def test_verify_reads_row_counts_from_footers_and_bytes_only_when_asked(
    tmp_path: Path,
) -> None:
    store, (first,) = _chain(tmp_path / "s", PEOPLE)
    other_store, (other,) = _chain(
        tmp_path / "o",
        GraphContainer(vertices={"Person": [{"pid": "p9", "name": "Zed"}]}),
    )
    part = store.snapshot(first).vertices["Person"].files[0].path
    replacement = other_store.snapshot(other).vertices["Person"].files[0].path
    # Same row count and columns, other bytes.
    (Path(store.root) / part).write_bytes(
        (Path(other_store.root) / replacement).read_bytes()
    )

    assert verify_store(store) == []
    assert [f.problem for f in verify_store(store, digests=True)] == [
        "bytes differ from the recorded digest"
    ]


def test_verify_finds_columns_that_differ_from_snapshot_yaml(tmp_path: Path) -> None:
    store, (first, second) = _chain(tmp_path / "s", PEOPLE, CITIES)
    person = store.snapshot(first).vertices["Person"].files[0].path
    city = store.snapshot(second).vertices["City"].files[0].path
    (Path(store.root) / person).write_bytes((Path(store.root) / city).read_bytes())

    problems = [f.problem for f in verify_store(store) if f.where == person]

    assert problems and problems[0].startswith("columns differ")


def test_drop_gc_and_verify_on_object_storage(
    tmp_path: Path,
    root: FilesConnConfig,  # noqa: F811
) -> None:
    first = emit_version(root, tmp_path / "first")
    second = emit_version(root, tmp_path / "second")
    store = TablesStore(root)

    drop_versions(store, [first])
    deleted = collect_garbage(store).deleted

    assert TablesLayout.snapshot_file(first) in deleted
    assert store.versions() == [second]
    assert verify_store(store, digests=True) == []


# -- what snapshot.yaml says of a table ----------------------------------------

EDGE = ("Person", "City", "lives_in")
LIVES = GraphContainer(
    edges={EDGE: [({"pid": "p1"}, {"cid": "c1"}, {"role": "home", "since": 2001})]}
)


def test_every_table_names_its_key_columns(tmp_path: Path) -> None:
    store, (_, _, version) = _chain(tmp_path / "s", PEOPLE, CITIES, LIVES)
    snapshot = store.snapshot(version)

    assert snapshot.vertices["Person"].key == ["pid"]
    lives = snapshot.edges["Person__lives_in__City"]
    assert lives.source_key == ["_src_pid"]
    assert lives.target_key == ["_dst_cid"]
    assert lives.key == ["_src_pid", "_dst_cid", "role"]
    assert set(lives.key) <= set(lives.columns)


def test_a_run_that_touches_only_edges_keeps_its_endpoints_tables(
    tmp_path: Path,
) -> None:
    store, (_, cities, edges) = _chain(tmp_path / "s", PEOPLE, CITIES, LIVES)
    before, after = store.snapshot(cities), store.snapshot(edges)

    assert after.vertices == before.vertices
    written = {TablesLayout.snapshot_of(f.path) for f in after.files()} - {
        TablesLayout.snapshot_of(f.path) for f in before.files()
    }
    assert written == {edges}
    assert not any(
        "/vertices/" in p for p in store.files.list_files(f"snapshots/{edges}")
    )


# -- the command line ----------------------------------------------------------


def test_list_drop_gc_and_verify_from_the_command_line(tmp_path: Path) -> None:
    from click.testing import CliRunner

    from graflo.cli.main import graflo as graflo_cli

    store, (first, second) = _chain(tmp_path / "s", PEOPLE, CITIES)
    runner = CliRunner()

    def run(*args: str) -> Any:
        return runner.invoke(graflo_cli, ["tables", *args])

    listed = run("list", store.root)
    assert listed.exit_code == 0, listed.output
    assert listed.output.splitlines()[-1].startswith(f"* {second}")

    assert run("drop", store.root, second).exit_code != 0  # the head
    assert run("drop", store.root).exit_code != 0  # neither ids nor --keep
    dropped = run("drop", store.root, "--keep", "1")
    assert dropped.exit_code == 0 and f"dropped {first}" in dropped.output

    preview = run("gc", store.root, "--dry-run")
    assert "would delete" in preview.output and store.files.exists(
        TablesLayout.snapshot_file(first)
    )
    assert run("gc", store.root).exit_code == 0
    assert not store.files.exists(TablesLayout.snapshot_file(first))

    assert run("verify", store.root, "--digests").output.strip() == "ok"
    store.files.delete(store.snapshot(second).vertices["City"].files[0].path)
    broken = run("verify", store.root)
    assert broken.exit_code == 1 and "missing" in broken.output


def test_the_head_is_found_by_probing_never_by_listing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store, ids = _chain(tmp_path / "s", PEOPLE, CITIES, PEOPLE)
    for _ in range(40):  # history: a long catalog
        drop_versions(store, keep=len(ids))
        catalog.append(store, lambda c: catalog.entry(c, "gc", list(c.versions), []))
    files = type(store.files)
    probes: list[str] = []
    exists = files.exists

    def _listing(self: Any, relative_dir: str) -> list[str]:
        raise AssertionError(f"listed {relative_dir}")

    def _counting(self: Any, relative: str) -> bool:
        probes.append(relative)
        return exists(self, relative)

    monkeypatch.setattr(files, "list_files", _listing)
    monkeypatch.setattr(files, "exists", _counting)

    fresh = TablesStore(tmp_path / "s")
    assert fresh.latest() == ids[-1]
    assert len(probes) <= 2 * 7 + 2  # about 2 log2(entries): ~44 entries here
    probes.clear()
    assert fresh.latest() == ids[-1]
    assert len(probes) == 1  # unchanged: one check for the next entry

    seed(tmp_path / "s", SCHEMA, CITIES)  # another process commits
    assert fresh.latest() != ids[-1]
