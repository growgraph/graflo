"""A run's view reads the version the run would commit, and reads it by key in SQL."""

from __future__ import annotations

import copy
import json
import shutil
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.tables.layout import edge_table_name
from graflo.hq.tables.ops import verify_store
from graflo.hq.tables.store import TablesStore
from graflo.hq.tables.view import VersionView
from graflo.hq.tables.writer import VersionWriter
from graflo.util.typed_values import typed_key
from test.bulk.contract import REPLACE_MANIFEST, manifest
from test.hypothesis_budget import examples
from test.tables_seed import seed

EDGE = ("Person", "City", "lives_in")
#: A ``merge: replace`` edge: each person keeps its latest city.
REGISTERED = ("Person", "City", "registered_in")
SCHEMA = manifest(REPLACE_MANIFEST).require_schema()


def _with_untyped_fields() -> dict[str, Any]:
    """The replace manifest, plus a Person ``score`` and a ``lives_in`` ``weight`` the parent never holds."""
    config = copy.deepcopy(REPLACE_MANIFEST)
    core = config["schema"]["core_schema"]
    for vertex in core["vertex_config"]["vertices"]:
        if vertex["name"] == "Person":
            vertex["properties"].append("score")
    for edge in core["edge_config"]["edges"]:
        if edge.get("relation") == "lives_in":
            edge["properties"].append("weight")
    return config


#: :data:`SCHEMA` with two fields whose type the run infers: ints and floats mixed.
INFERRED = manifest(_with_untyped_fields()).require_schema()
_number = st.one_of(st.integers(0, 3), st.sampled_from([0.5, 2.0]))

_pid = st.sampled_from(["p1", "p2", "p3", "p4"])
_cid = st.sampled_from(["c1", "c2", "c3"])
_person = st.fixed_dictionaries(
    {"pid": _pid},
    optional={
        "name": st.sampled_from(["Ann", "Bo", "Cy"]),
        "nick": st.sampled_from(["a", "b"]),
        "tags": st.lists(st.sampled_from(["x", "y", "z"]), max_size=2),
        "score": _number,
    },
)
_city = st.fixed_dictionaries(
    {"cid": _cid}, optional={"label": st.sampled_from(["Paris", "Lyon"])}
)
_edge = st.tuples(
    _pid,
    _cid,
    st.fixed_dictionaries(
        {"role": st.sampled_from(["home", "work"])},
        optional={"since": st.integers(1990, 2030), "weight": _number},
    ),
)
_ops = st.lists(
    st.one_of(
        st.tuples(st.just("people"), st.lists(_person, min_size=1, max_size=3)),
        st.tuples(st.just("cities"), st.lists(_city, min_size=1, max_size=2)),
        st.tuples(st.just("edges"), st.lists(_edge, min_size=1, max_size=3)),
        st.tuples(st.just("drop people"), st.lists(_pid, min_size=1, max_size=2)),
        st.tuples(st.just("drop cities"), st.lists(_cid, min_size=1, max_size=2)),
        st.tuples(
            st.just("drop pairs"),
            st.lists(st.tuples(_pid, _cid), min_size=1, max_size=2),
        ),
        st.tuples(st.just("drop edges"), st.lists(_edge, min_size=1, max_size=2)),
        st.tuples(
            st.just("registrations"),
            st.lists(st.tuples(_pid, _cid), min_size=1, max_size=3),
        ),
        st.tuples(
            st.just("drop registrations"),
            st.lists(st.tuples(_pid, _cid), min_size=1, max_size=2),
        ),
        st.tuples(st.just("rolled back"), st.lists(_person, min_size=1, max_size=2)),
    ),
    min_size=1,
    max_size=10,
)

PARENT = GraphContainer(
    vertices={
        "Person": [
            {"pid": "p1", "name": "Ann", "tags": ["x"]},
            {"pid": "p2", "name": "Bo", "nick": "b"},
            {"pid": "p3", "name": "Cy", "tags": ["y", "z"]},
        ],
        "City": [{"cid": "c1", "label": "Paris"}, {"cid": "c2", "label": "Lyon"}],
    },
    edges={
        EDGE: [
            ({"pid": "p1"}, {"cid": "c1"}, {"role": "home", "since": 2001}),
            ({"pid": "p1"}, {"cid": "c2"}, {"role": "work", "since": 2010}),
            ({"pid": "p2"}, {"cid": "c1"}, {"role": "home"}),
            ({"pid": "p3"}, {"cid": "c2"}, {"role": "home", "since": 1999}),
        ],
        REGISTERED: [
            ({"pid": "p1"}, {"cid": "c1"}, {"since": 2001}),
            ({"pid": "p2"}, {"cid": "c2"}, {}),
        ],
    },
)


def _apply(writer: VersionWriter, op: tuple[str, Any]) -> None:
    kind, items = op
    if kind == "people":
        writer.stage(GraphContainer(vertices={"Person": [dict(p) for p in items]}))
    elif kind == "cities":
        writer.stage(GraphContainer(vertices={"City": [dict(c) for c in items]}))
    elif kind == "edges":
        rows = [({"pid": p}, {"cid": c}, dict(props)) for p, c, props in items]
        writer.stage(GraphContainer(edges={EDGE: rows}))
    elif kind == "drop people":
        writer.delete_vertices("Person", [{"pid": p} for p in items])
    elif kind == "drop cities":
        writer.delete_vertices("City", [{"cid": c} for c in items])
    elif kind == "drop pairs":
        writer.delete_edges(EDGE, [({"pid": p}, {"cid": c}) for p, c in items])
    elif kind == "registrations":
        rows = [({"pid": p}, {"cid": c}, {}) for p, c in items]
        writer.stage(GraphContainer(edges={REGISTERED: rows}))
    elif kind == "drop registrations":
        writer.delete_edges(REGISTERED, [({"pid": p}, {"cid": c}) for p, c in items])
    elif kind == "rolled back":
        try:
            with writer.group():
                writer.stage(
                    GraphContainer(vertices={"Person": [dict(p) for p in items]})
                )
                list(writer.view().vertex_records("Person"))
                raise _RolledBack
        except _RolledBack:
            pass
    else:
        writer.delete_edge_rows(
            EDGE, [({"pid": p}, {"cid": c}, dict(props)) for p, c, props in items]
        )


class _RolledBack(Exception):
    """Raised inside a group, so the group drops what it staged."""


#: Every table of the graph; reading them all is one kind of read.
ALL: tuple[Any, ...] = ("Person", "City", EDGE, REGISTERED)
_reads = st.lists(
    st.one_of(st.just(()), st.sampled_from([(t,) for t in ALL]), st.permutations(ALL)),
    min_size=10,
    max_size=10,
)


def _graph(view: VersionView, tables: Iterable[Any] = ALL) -> dict[Any, list[str]]:
    """The rows of *tables*, read in that order."""

    def text(value: Any) -> str:
        return json.dumps(value, sort_keys=True, default=str)

    return {
        table: sorted(
            text(row)
            for row in (
                view.vertex_records(table)
                if isinstance(table, str)
                else view.edge_records(table)
            )
        )
        for table in tables
    }


ADDRESSES = (
    [typed_key([p]) for p in ("p1", "p2", "p3", "p4")],
    [typed_key([c]) for c in ("c1", "c2", "c3")],
)


def _ends_found(view: Any) -> list[list[str]]:
    """Per end, the address of each edge's end, found by address."""
    if EDGE not in view.edge_ids():
        return [[], []]
    return [
        sorted(a for _, a, _ in view.edge_ends(EDGE, end, ADDRESSES[end]))
        for end in (0, 1)
    ]


def _ends_scanned(view: Any) -> list[list[str]]:
    """As :func:`_ends_found`, from a scan of every edge."""
    rows = list(view.edge_records(EDGE))
    return [
        sorted(typed_key([s["pid"]]) for s, _, _ in rows),
        sorted(typed_key([t["cid"]]) for _, t, _ in rows),
    ]


@given(ops=_ops, reads=_reads, late=st.lists(st.booleans(), min_size=10, max_size=10))
@example(
    ops=[("drop edges", [("p1", "c1", {"role": "home"})])],
    reads=[ALL] * 10,
    late=[False] * 10,
)
@example(ops=[("drop pairs", [("p1", "c2")])], reads=[ALL] * 10, late=[False] * 10)
@example(
    ops=[("drop people", ["p1"]), ("people", [{"pid": "p1", "name": "Z"}])],
    reads=[ALL] * 10,
    late=[False] * 10,
)
@example(
    ops=[("edges", [("p4", "c3", {"role": "home"})])],
    reads=[ALL] * 10,
    late=[False] * 10,
)
@example(
    ops=[("people", [{"pid": "p1", "tags": ["z"]}]), ("cities", [{"cid": "c3"}])],
    reads=[ALL] * 10,
    late=[False] * 10,
)
# p1's new city replaces its parent one; then the new one is dropped too.
@example(
    ops=[
        ("registrations", [("p1", "c2"), ("p3", "c3"), ("p3", "c1")]),
        ("drop registrations", [("p1", "c2")]),
    ],
    reads=[ALL] * 10,
    late=[False] * 10,
)
# The only float is replaced: the field types as integers again.
@example(
    ops=[
        ("people", [{"pid": "p1", "score": 0.5}, {"pid": "p2", "score": 1}]),
        ("people", [{"pid": "p1", "score": 3}]),
    ],
    reads=[ALL] * 10,
    late=[False] * 10,
)
# The only float goes with its source vertex.
@example(
    ops=[
        (
            "edges",
            [
                ("p1", "c1", {"role": "home", "weight": 0.5}),
                ("p2", "c1", {"role": "home", "weight": 1}),
            ],
        ),
        ("drop people", ["p1"]),
    ],
    reads=[ALL] * 10,
    late=[False] * 10,
)
# p1 goes and comes back, read alone; its edges before the delete stay gone.
@example(
    ops=[
        ("edges", [("p1", "c1", {"role": "work"})]),
        ("drop people", ["p1"]),
        ("people", [{"pid": "p1"}]),
        ("edges", [("p1", "c2", {"role": "home"})]),
    ],
    reads=[(), (), ("Person",), ALL, *[()] * 6],
    late=[False] * 10,
)
# Reading people folds the edges of p1, whose other end was dropped and came back.
@example(
    ops=[
        ("drop cities", ["c1"]),
        ("cities", [{"cid": "c1"}]),
        ("edges", [("p2", "c1", {"role": "work"})]),
        ("drop people", ["p1"]),
    ],
    reads=[(), (), (), ("Person", "City", EDGE, REGISTERED), *[()] * 6],
    late=[False] * 10,
)
# A group reads what it wrote, then drops it; the next write takes its batch number.
@example(
    ops=[
        ("rolled back", [{"pid": "p4"}]),
        ("people", [{"pid": "p1", "nick": "a"}]),
    ],
    reads=[ALL] * 10,
    late=[False] * 10,
)
# An edge read before its endpoint is written appears once the endpoint is read.
@example(
    ops=[
        ("edges", [("p4", "c3", {"role": "home"})]),
        ("people", [{"pid": "p4"}]),
        ("cities", [{"cid": "c3"}]),
    ],
    reads=[(EDGE,), ("Person",), ("City", EDGE), *[()] * 7],
    late=[True] * 10,
)
# A layer that only drops p1 merges over the one holding an edge of p1.
@example(
    ops=[("edges", [("p1", "c1", {"role": "work"})]), ("drop people", ["p1"])],
    reads=[ALL] * 10,
    late=[False] * 10,
)
# The only float is replaced after its layer merged with one of another type.
@example(
    ops=[
        ("people", [{"pid": "p1", "score": 0.5}, {"pid": "p2", "score": 1}]),
        ("cities", [{"cid": "c1"}, {"cid": "c3"}]),
        ("people", [{"pid": "p1", "score": 3}]),
    ],
    reads=[ALL] * 10,
    late=[False] * 10,
)
# Two layers that each drop a person, merged.
@example(
    ops=[("drop people", ["p1"]), ("drop people", ["p2"])],
    reads=[ALL] * 10,
    late=[False] * 10,
)
@settings(max_examples=examples(40), deadline=None)
@pytest.mark.heavy
def test_after_every_write_a_runs_view_is_the_version_it_would_commit(
    tmp_path_factory: Any,
    ops: list[tuple[str, Any]],
    reads: list[tuple[Any, ...]],
    late: list[bool],
) -> None:
    """Read some tables after some writes and all after the last, so a layer spans writes.

    A *late* read reads the view once the run has written again.
    """
    base = tmp_path_factory.mktemp("view")
    pristine = base / "pristine"
    seed(pristine, INFERRED, PARENT)
    shutil.copytree(pristine, base / "store")
    writer = VersionWriter(
        TablesStore(base / "store"), INFERRED, staging_dir=base / "runs"
    )
    try:
        written = 0
        for step in range(len(ops)):
            if written == step:
                _apply(writer, ops[step])
                written += 1
            tables = ALL if step == len(ops) - 1 else reads[step]
            if not tables:
                continue
            view = writer.view()
            if late[step] and written < len(ops):
                _apply(writer, ops[written])
                written += 1
            seen = _graph(view, tables)
            if EDGE in tables:
                assert _ends_found(view) == _ends_scanned(view)

            copy_dir = base / f"copy-{step}"
            shutil.copytree(pristine, copy_dir)
            replay = VersionWriter(
                TablesStore(copy_dir), INFERRED, staging_dir=base / "replay"
            )
            for earlier in ops[: step + 1]:
                _apply(replay, earlier)
            committed = replay.commit()
            version = VersionView(TablesStore(copy_dir), committed.id, None)

            assert seen == _graph(version, tables), (step, ops[step], tables)
            assert committed.edges[edge_table_name(EDGE)].by_target
            assert _ends_found(version) == _ends_scanned(version), (step, ops[step])
    finally:
        writer.abort()


def test_a_read_after_a_write_folds_only_what_was_staged_since_the_previous_read(
    tmp_path: Path,
) -> None:
    store_path = tmp_path / "store"
    seed(store_path, SCHEMA, PARENT)
    writer = VersionWriter(
        TablesStore(store_path), SCHEMA, staging_dir=tmp_path / "runs"
    )
    try:
        many = [{"pid": f"q{i}", "name": "N"} for i in range(500)]
        writer.stage(GraphContainer(vertices={"Person": many}))
        assert len(list(writer.view().vertex_records("Person"))) == 503
        assert writer.view_fold_rows >= 500

        for name in ("A", "B", "C"):
            writer.stage(
                GraphContainer(vertices={"Person": [{"pid": "p1", "name": name}]})
            )
            person = {d["pid"]: d for d in writer.view().vertex_records("Person")}
            # The new row and p1 as the view held it; nothing of the 500.
            assert writer.view_fold_rows == 2
            assert person["p1"]["name"] == name
            assert len(person) == 503
    finally:
        writer.abort()


def test_a_read_folds_only_the_table_it_asks_for(tmp_path: Path) -> None:
    store_path = tmp_path / "store"
    seed(store_path, SCHEMA, PARENT)
    with VersionWriter(
        TablesStore(store_path), SCHEMA, staging_dir=tmp_path / "runs"
    ) as writer:
        writer.stage(
            GraphContainer(
                vertices={"Person": [{"pid": "p4"}]},
                edges={EDGE: [({"pid": "p4"}, {"cid": "c1"}, {"role": "home"})]},
            )
        )

        assert len(list(writer.view().vertex_records("City"))) == 2
        assert writer.view_fold_rows == 0
        assert len(list(writer.view().vertex_records("Person"))) == 4
        assert writer.view_fold_rows == 1
        assert not writer._layers[-1].edges
        # c1 is only looked up: the layer holds no row of City.
        assert len(list(writer.view().edge_records(EDGE))) == 5
        assert writer.view_fold_rows == 2
        assert not any(layer.vertices.get("City") for layer in writer._layers)


def test_a_view_older_than_one_read_since_is_refused(tmp_path: Path) -> None:
    store_path = tmp_path / "store"
    seed(store_path, SCHEMA, PARENT)
    with VersionWriter(
        TablesStore(store_path), SCHEMA, staging_dir=tmp_path / "runs"
    ) as writer:
        older = writer.view()
        writer.stage(GraphContainer(vertices={"Person": [{"pid": "p4"}]}))
        assert len(list(writer.view().vertex_records("Person"))) == 4

        with pytest.raises(RuntimeError, match="older than one read since"):
            list(older.vertex_records("Person"))
        assert len(list(older.vertex_records("City"))) == 2


def test_the_layers_of_a_run_that_reads_after_every_write_stay_few(
    tmp_path: Path,
) -> None:
    store_path = tmp_path / "store"
    seed(store_path, SCHEMA, PARENT)
    writer = VersionWriter(
        TablesStore(store_path), SCHEMA, staging_dir=tmp_path / "runs"
    )
    try:
        for i in range(64):
            writer.stage(GraphContainer(vertices={"Person": [{"pid": f"q{i}"}]}))
            writer.view().vertex_table("Person")
            assert len(writer._layers) <= (i + 1).bit_length() + 1
        assert len(list(writer.view().vertex_records("Person"))) == 3 + 64
    finally:
        writer.abort()


def test_a_read_after_a_write_folds_only_the_touched_parent_rows(
    tmp_path: Path,
) -> None:
    store_path = tmp_path / "store"
    seed(store_path, SCHEMA, PARENT)
    writer = VersionWriter(
        TablesStore(store_path), SCHEMA, staging_dir=tmp_path / "runs"
    )
    try:
        writer.stage(GraphContainer(vertices={"Person": [{"pid": "p1", "nick": "a"}]}))
        person = {d["pid"]: d for d in writer.view().vertex_records("Person")}

        # Only p1's row and its parent row were folded; the others are read from the version.
        assert writer.view_fold_rows == 2
        assert person["p1"] == {"pid": "p1", "name": "Ann", "nick": "a", "tags": ["x"]}
        assert sorted(person) == ["p1", "p2", "p3"]
    finally:
        writer.abort()


def test_a_run_stopped_before_an_index_was_written_writes_it_on_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from graflo.hq.tables import emit

    store = TablesStore(tmp_path / "store")
    staging = tmp_path / "staging"
    first = VersionWriter(store, SCHEMA, staging_dir=staging, resumable=True)
    first.stage(PARENT)
    with monkeypatch.context() as patch:
        patch.setattr(emit, "write_edge_index", _stopped)
        with pytest.raises(RuntimeError, match="stopped"):
            first.commit()

    committed = VersionWriter(store, SCHEMA, staging_dir=staging, resumable=True)
    version = committed.commit()

    assert version.edges[edge_table_name(EDGE)].by_target
    assert verify_store(store, digests=True) == []
    view = VersionView(store, version.id, None)
    assert _ends_found(view) == _ends_scanned(view)


def _stopped(*_: Any) -> None:
    raise RuntimeError("stopped")


def test_vertices_and_edges_are_read_by_address(tmp_path: Path) -> None:
    store_path = tmp_path / "store"
    version = seed(store_path, SCHEMA, PARENT)
    view = VersionView(TablesStore(store_path), version, None)
    p1 = typed_key(["p1"])

    assert [d["name"] for d in view.vertex_records("Person", keys=[p1])] == ["Ann"]
    from_p1 = sorted(t["cid"] for _, t, _ in view.edge_records(EDGE, sources=[p1]))
    assert from_p1 == ["c1", "c2"]
    into_c2 = sorted(
        s["pid"] for s, _, _ in view.edge_records(EDGE, targets=[typed_key(["c2"])])
    )
    assert into_c2 == ["p1", "p3"]


def test_edges_are_read_by_a_composite_or_timestamp_address(tmp_path: Path) -> None:
    import datetime as dt

    from graflo.architecture.schema.document import Schema

    schema = Schema.model_validate(
        {
            "metadata": {"name": "visits", "version": "1.0.0"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "Visit",
                            "properties": [
                                {"name": "site", "type": "STRING"},
                                {"name": "at", "type": "DATETIME"},
                            ],
                            "identity": ["site", "at"],
                        },
                        {
                            "name": "Room",
                            "properties": [{"name": "rid", "type": "INT"}],
                            "identity": ["rid"],
                        },
                    ]
                },
                "edge_config": {
                    "edges": [{"source": "Visit", "target": "Room", "relation": "IN"}]
                },
            },
        }
    )
    t1 = dt.datetime(2026, 12, 1, 9, tzinfo=dt.UTC)
    t2 = dt.datetime(2026, 12, 1, 10, tzinfo=dt.UTC)
    visits = [{"site": "a", "at": t1}, {"site": "a", "at": t2}, {"site": "b", "at": t1}]
    edge = ("Visit", "Room", "IN")
    store = TablesStore(tmp_path / "store")
    with VersionWriter(store, schema, rebuild=True) as writer:
        writer.stage(
            GraphContainer(
                vertices={"Visit": visits, "Room": [{"rid": 1}, {"rid": 2}]},
                edges={
                    edge: [
                        ({"site": "a", "at": t1}, {"rid": 1}, {}),
                        ({"site": "a", "at": t2}, {"rid": 2}, {}),
                        ({"site": "b", "at": t1}, {"rid": 2}, {}),
                    ]
                },
            )
        )
        version = writer.commit()
    view = VersionView(store, version.id, store.version_schema(version.id).pinned())

    def rooms(*sources: tuple[str, dt.datetime | None]) -> list[int]:
        keys = [typed_key([site, at]) for site, at in sources]
        return sorted(t["rid"] for _, t, _ in view.edge_records(edge, sources=keys))

    assert rooms(("a", t1)) == [1]
    assert rooms(("a", t2), ("b", t1)) == [2, 2]
    assert rooms(("b", t2)) == []
    # A key with an absent member is matched by the edge's key, and matches none here.
    assert rooms(("a", None)) == []
    into_2 = sorted(
        s["site"] for s, _, _ in view.edge_records(edge, targets=[typed_key([2])])
    )
    assert into_2 == ["a", "b"]


def test_a_run_whose_untyped_key_holds_timestamps_refolds_each_read(
    tmp_path: Path,
) -> None:
    """A stored timestamp is in UTC, so an edge's endpoint key read back differs from the staged one."""
    import datetime as dt

    from graflo.architecture.schema.document import Schema

    schema = Schema.model_validate(
        {
            "metadata": {"name": "visits", "version": "1.0.0"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "Visit",
                            "properties": ["site", "at"],
                            "identity": ["site", "at"],
                        },
                        {"name": "Room", "properties": ["rid"], "identity": ["rid"]},
                    ]
                },
                "edge_config": {
                    "edges": [
                        {
                            "source": "Visit",
                            "target": "Room",
                            "relation": "IN",
                            "properties": ["note"],
                        }
                    ]
                },
            },
        }
    )
    edge = ("Visit", "Room", "IN")
    visit = {
        "site": "x",
        "at": dt.datetime(2026, 12, 1, 9, tzinfo=dt.timezone(dt.timedelta(hours=2))),
    }
    steps = [
        GraphContainer(
            vertices={"Visit": [visit], "Room": [{"rid": "r1"}]},
            edges={edge: [(visit, {"rid": "r1"}, {"note": "a"})]},
        ),
        GraphContainer(edges={edge: [(visit, {"rid": "r1"}, {"note": "b"})]}),
        GraphContainer(vertices={"Room": [{"rid": "r2"}]}),
    ]
    store = TablesStore(tmp_path / "store")
    with VersionWriter(store, schema, rebuild=True) as writer:
        for note, step in zip("abb", steps, strict=True):
            writer.stage(step)
            notes = [d["note"] for _, _, d in writer.view().edge_records(edge)]
            assert notes == [note]
            assert len(writer._layers) == 1
