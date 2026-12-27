"""Statements written as Assertions, read back, and reconciled with the stored edges."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any, Literal

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.aspects import LiftSpec, plan_lift
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.pipeline.runtime.parts import PartError
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.identity_digest import compute_vertex_identity
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.db.graph_tables.connection import GraphTablesConnection
from graflo.db.manager import ConnectionManager, write_run
from graflo.filter.onto import ComparisonOperator, FilterExpression
from graflo.hq.container_write import (
    define_schema,
    write_container,
    write_container_parts,
)
from graflo.hq.tables.store import TablesStore
from graflo.link import reconcile as reconcile_module
from graflo.link.assertions import (
    assertion_doc,
    graph_time,
    read_statements,
    stated_types,
    statement_container,
)
from graflo.link.reconcile import reconcile
from graflo.link.statements import (
    Basis,
    Statement,
    entity_key,
    resolve,
    slot_rules,
)

UNIT = entity_key({"serial": "U-1"}, ["serial"])


def _release(rid: str) -> str:
    return entity_key({"rid": rid}, ["rid"])


def _schema() -> Schema:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "fleet", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Unit",
                                "properties": [{"name": "serial", "type": "STRING"}],
                                "identity": ["serial"],
                            },
                            {
                                "name": "Release",
                                "properties": [
                                    {"name": "rid", "type": "STRING"},
                                    {"name": "released_at", "type": "DATETIME"},
                                    {"name": "build", "type": "INT"},
                                ],
                                "identity": ["rid"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {
                                "source": "Unit",
                                "target": "Release",
                                "relation": "runs",
                                "merge": "replace",
                            }
                        ]
                    },
                },
            }
        }
    )
    manifest.finish_init()
    lifted = apply_evolution(
        manifest,
        plan_lift(
            manifest,
            LiftSpec(mentions_for=["Unit", "Release"]),
            aspects=["provenance"],
        ),
    )
    return lifted.require_schema()


def _t(day: int, hour: int = 12) -> datetime:
    return datetime(2026, 10, day, hour, tzinfo=UTC)


def _runs(release: str, record: str, **kw: Any) -> Statement:
    return Statement(
        vertex_type="Unit",
        key=UNIT,
        slot="runs",
        kind="relation",
        value=_release(release),
        target_type="Release",
        record=record,
        quote=f"runs {release}",
        span_start=0,
        span_end=8,
        **kw,
    )


#: 3.1 stated, then denied for 3.0, then 3.2 planned for a later evening; and a
#: planned release date, a property.
STATEMENTS = [
    _runs("R-3.1", "m1"),
    _runs("R-3.1", "m2", polarity="denied"),
    _runs("R-3.0", "m2"),
    _runs("R-3.2", "m3", modality="planned", valid_from=_t(16, 20)),
    Statement(
        vertex_type="Release",
        key=_release("R-3.2"),
        slot="released_at",
        value="2026-10-19",
        modality="planned",
        valid_from=_t(19, 0),
        granularity="day",
        record="doc",
        quote="planned for 19 October",
    ),
    Statement(
        vertex_type="Release",
        key=_release("R-3.2"),
        slot="build",
        value=42,
        basis=Basis.RECORDED,
        record="doc",
    ),
]

RECORDS = [
    {"source_record_id": "m1", "written_at": "2026-10-13T11:05:00+00:00"},
    {"source_record_id": "m2", "written_at": "2026-10-14T12:00:00+00:00"},
    {"source_record_id": "m3", "written_at": "2026-10-16T09:00:00+00:00"},
    {"source_record_id": "doc"},
]


def _write(conf: GraphTablesConfig, schema: Schema, runs: list[str]) -> None:
    """The entities, the records, the stated ``runs`` edges and the statements."""
    graph = GraphContainer(
        vertices={
            "Unit": [{"serial": "U-1"}],
            "Release": [{"rid": r} for r in ("R-3.0", "R-3.1", "R-3.2", "R-9.9")],
            "SourceRecord": RECORDS,
        },
        edges={
            ("Unit", "Release", "runs"): [
                ({"serial": "U-1"}, {"rid": rid}, {}) for rid in runs
            ]
        },
    )
    asyncio.run(write_container(GraphManifest(graph_schema=schema), graph, conf))
    asyncio.run(
        write_container(
            GraphManifest(graph_schema=schema),
            statement_container(schema, STATEMENTS),
            conf,
        )
    )


def test_an_id_digests_the_record_the_span_and_the_triple() -> None:
    one = _runs("R-3.0", "m2")
    assert one.id == _runs("R-3.0", "m2").id
    assert one.id != _runs("R-3.0", "m3").id
    assert one.id != _runs("R-3.1", "m2").id


def test_one_sentence_about_two_entities_makes_two_statements() -> None:
    one, other = (
        Statement(
            vertex_type="Unit",
            key=entity_key({"serial": serial}, ["serial"]),
            slot="status",
            value="down",
            record="m1",
            span_start=0,
        )
        for serial in ("U-1", "U-2")
    )
    assert one.id != other.id


@pytest.mark.parametrize("statement", STATEMENTS)
def test_an_id_is_the_member_key_of_the_stored_row(statement: Statement) -> None:
    """The row alone gives the id, by the rule a cast keys a member with."""
    vertex = _schema().core_schema.vertex_config["Assertion"]
    row = assertion_doc(statement)
    stated = row.pop("assertion_id")
    root = {"type": "SourceRecord", "key": [statement.record]}
    assert compute_vertex_identity(row, vertex, root=root) == stated == statement.id


def test_a_statement_without_a_record_is_keyed_without_a_root() -> None:
    vertex = _schema().core_schema.vertex_config["Assertion"]
    loose = Statement(vertex_type="Unit", key=UNIT, slot="status", value="down")
    assert compute_vertex_identity(assertion_doc(loose), vertex) == loose.id


def test_one_assertion_is_one_triple() -> None:
    schema = _schema()
    assert stated_types(schema) == {"Unit", "Release"}
    built = statement_container(schema, STATEMENTS)
    docs = {d["assertion_id"]: d for d in built.vertices["Assertion"]}
    relation = docs[STATEMENTS[0].id]
    assert relation["predicate"] == "runs"
    assert (relation["subject_type"], relation["subject_key"]) == ("Unit", UNIT)
    assert (relation["object_type"], relation["value"]) == (
        "Release",
        _release("R-3.1"),
    )
    assert relation["basis"] == "extracted"
    prop = docs[STATEMENTS[4].id]
    assert (prop["predicate"], prop["value"], prop["modality"]) == (
        "released_at",
        "2026-10-19",
        "planned",
    )
    assert "object_type" not in prop
    assert docs[STATEMENTS[5].id]["value"] == "42"
    assert len(built.edges["Assertion", "Unit", "subject"]) == 4
    assert len(built.edges["Assertion", "Release", "object"]) == 4
    assert len(built.edges["Assertion", "Release", "subject"]) == 2
    assert len(built.edges["Assertion", "SourceRecord", "wasDerivedFrom"]) == 6


def test_a_statement_about_an_undeclared_type_is_refused() -> None:
    bad = Statement(vertex_type="Agent", key="{}", slot="label", value="x")
    with pytest.raises(ValueError, match="no Assertion -subject-> Agent"):
        statement_container(_schema(), [bad])


def test_statements_read_back_whole_and_about_one_entity(tmp_path) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    schema = _schema()
    _write(conf, schema, ["R-3.1"])
    with ConnectionManager(connection_config=conf) as conn:
        everything = read_statements(conn, schema)
        unit = read_statements(conn, schema, about=("Unit", {"serial": "U-1"}))
        release = read_statements(conn, schema, about=("Release", {"rid": "R-3.2"}))
        newest = graph_time(conn, schema)

    assert {s.id for s in everything.statements} == {s.id for s in STATEMENTS}
    by_id = {s.id: s for s in everything.statements}
    denied = by_id[STATEMENTS[1].id]
    assert (denied.kind, denied.polarity, denied.value) == (
        "relation",
        "denied",
        _release("R-3.1"),
    )
    assert denied.said_at == _t(14)
    assert (denied.record, denied.quote) == ("m2", "runs R-3.1")
    # A property's value comes back as the property's type.
    assert by_id[STATEMENTS[5].id].value == 42
    assert by_id[STATEMENTS[5].id].basis == Basis.RECORDED
    planned = by_id[STATEMENTS[4].id]
    assert (planned.kind, planned.value, planned.valid_from) == (
        "property",
        "2026-10-19",
        _t(19, 0),
    )
    assert planned.said_at is None

    assert {s.id for s in unit.statements} == {s.id for s in STATEMENTS[:4]}
    assert set(unit.records) == {"m1", "m2", "m3"}
    # R-3.2 is the object of one statement and the subject of two.
    assert {s.id for s in release.statements} == {
        STATEMENTS[3].id,
        STATEMENTS[4].id,
        STATEMENTS[5].id,
    }
    # The graph's own time is its newest record's.
    assert newest == _t(16, 9)


def _builds(n: int) -> list[Statement]:
    """*n* recorded ``build`` values of R-3.2, each its own statement."""
    return [
        Statement(
            vertex_type="Release",
            key=_release("R-3.2"),
            slot="build",
            value=i,
            basis=Basis.RECORDED,
            record="doc",
        )
        for i in range(n)
    ]


def test_a_whole_graph_read_has_no_cap(tmp_path) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    schema = _schema()
    _write(conf, schema, ["R-3.1"])
    many = _builds(1200)
    asyncio.run(
        write_container(
            GraphManifest(graph_schema=schema), statement_container(schema, many), conf
        )
    )
    with ConnectionManager(connection_config=conf) as conn:
        everything = read_statements(conn, schema)

    assert {s.id for s in everything.statements} == {s.id for s in [*STATEMENTS, *many]}
    assert not everything.truncated


def test_an_about_read_that_hits_its_cap_says_so(tmp_path) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    schema = _schema()
    _write(conf, schema, ["R-3.1"])
    asyncio.run(
        write_container(
            GraphManifest(graph_schema=schema),
            statement_container(schema, _builds(20)),
            conf,
        )
    )
    with ConnectionManager(connection_config=conf) as conn:
        capped = read_statements(
            conn, schema, about=("Release", {"rid": "R-3.2"}), limit=5
        )
        whole = read_statements(conn, schema, about=("Unit", {"serial": "U-1"}))

    assert capped.truncated
    assert len(capped.statements) <= 5
    assert not whole.truncated
    assert len(whole.statements) == 4


def _stored_runs(monkeypatch, rids: list[str]) -> None:
    """Reconcile sees *rids* as the stored ``runs`` targets, whatever the backend folds."""
    real = reconcile_module.stored_edges

    def stored(conn, schema, edge, **kw):
        if edge.relation != "runs":
            return real(conn, schema, edge, **kw)
        return [({"serial": "U-1"}, {"rid": rid}, {}) for rid in rids]

    monkeypatch.setattr(reconcile_module, "stored_edges", stored)


def test_reconcile_on_a_graph_that_cannot_delete_refuses_a_replace_edge(
    tmp_path, monkeypatch
) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    schema = _schema()
    _write(conf, schema, [])
    # Without deleting or folding, a target cannot keep a replace edge single-valued.
    monkeypatch.setattr(GraphTablesConnection, "supports_instance_delete", False)
    monkeypatch.setattr(GraphTablesConnection, "supports_folded_replace", False)
    # The corrected 3.1 and the pending 3.2 are stored; 3.0 is not.
    _stored_runs(monkeypatch, ["R-3.1", "R-3.2", "R-9.9"])
    with pytest.raises(ValueError, match="merge 'replace' holds one target"):
        asyncio.run(reconcile(GraphManifest(graph_schema=schema), conf))
    with ConnectionManager(connection_config=conf) as conn:
        assert conn.fetch_all_edges("Unit", "Release", "runs") == []


def test_reconcile_deletes_what_does_not_hold_and_restores_a_due_plan(
    tmp_path, monkeypatch
) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    schema = _schema()
    _write(conf, schema, [])
    deleted: list[Any] = []

    def _delete(schema, conn_conf, deletes):
        deleted.extend(
            (edge.relation, sorted(pair[1] for pair in pairs))
            for edge, pairs in deletes
        )

    monkeypatch.setattr(GraphTablesConnection, "supports_instance_delete", True)
    monkeypatch.setattr(reconcile_module, "_delete", _delete)
    _stored_runs(monkeypatch, ["R-3.1", "R-3.0", "R-3.2", "R-9.9"])
    report = asyncio.run(reconcile(GraphManifest(graph_schema=schema), conf))
    # R-9.9 no statement backs: never deleted.
    assert deleted == [("runs", sorted([_release("R-3.1"), _release("R-3.2")]))]
    assert (report.removed, report.kept, report.written) == ({"runs": 2}, {}, {})

    # Once the plan is due, 3.2 holds; deleted while pending, it is written back.
    deleted.clear()
    _stored_runs(monkeypatch, ["R-3.0", "R-9.9"])
    due = asyncio.run(reconcile(GraphManifest(graph_schema=schema), conf, as_of=_t(17)))
    assert deleted == [("runs", [_release("R-3.0")])]
    assert (due.removed, due.written) == ({"runs": 1}, {"runs": 1})


def test_a_written_value_is_visible_where_its_statements_are(
    tmp_path, monkeypatch
) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    base = _schema()
    manifest = GraphManifest(graph_schema=base)
    manifest.finish_init()
    zoned: dict[str, Literal["replace", "union"]] = {
        name: "replace" for name in ("Unit", "Release", "SourceRecord", "Assertion")
    }
    lifted = apply_evolution(
        manifest,
        plan_lift(
            manifest,
            LiftSpec(
                access_for=zoned,
                access_edges={
                    r: "replace"
                    for r in ("runs", "subject", "object", "wasDerivedFrom")
                },
            ),
            aspects=["access"],
        ),
    )
    schema = lifted.require_schema()
    graph = GraphContainer(
        vertices={
            "Unit": [{"serial": "U-1"}],
            "Release": [{"rid": r} for r in ("R-3.0", "R-3.1", "R-3.2")],
            "SourceRecord": RECORDS,
        }
    )
    asyncio.run(
        write_container(
            GraphManifest(graph_schema=schema), graph, conf, stamp={"access_zones": [1]}
        )
    )
    first, rest = STATEMENTS[:2], STATEMENTS[2:]
    for zone, part in ((1, first), (2, rest)):
        asyncio.run(
            write_container(
                GraphManifest(graph_schema=schema),
                statement_container(schema, part),
                conf,
                stamp={"access_zones": [zone]},
            )
        )
    # A reader of zone 1 sees the statements written there, and only those.
    with ConnectionManager(connection_config=conf) as conn:
        seen = read_statements(
            conn,
            schema,
            about=("Release", {"rid": "R-3.1"}),
            guard=FilterExpression(
                kind="leaf",
                property="access_zones",
                cmp_operator=ComparisonOperator.ANY_IN,
                value=[1],
            ),
        )
        everything = read_statements(
            conn,
            schema,
            guard=FilterExpression(
                kind="leaf",
                property="access_zones",
                cmp_operator=ComparisonOperator.ANY_IN,
                value=[1],
            ),
        )
    assert {s.id for s in seen.statements} == {s.id for s in first}
    assert {s.id for s in everything.statements} == {s.id for s in first}

    _stored_runs(monkeypatch, ["R-3.1"])
    report = asyncio.run(reconcile(GraphManifest(graph_schema=schema), conf))
    assert report.written == {"runs": 1}
    with ConnectionManager(connection_config=conf) as conn:
        rows = conn.fetch_all_edges("Unit", "Release", "runs")
    assert [(row[1]["rid"], row[2].get("access_zones")) for row in rows] == [
        ("R-3.0", [2])
    ]


def test_a_guard_hides_a_relation_with_its_target_its_run_and_agent_alone(
    tmp_path,
) -> None:
    """Without its target a relation is left out; without its run or agent it is read."""
    conf = GraphTablesConfig(root=tmp_path)
    manifest = GraphManifest(graph_schema=_schema())
    manifest.finish_init()
    names = ("Unit", "Release", "SourceRecord", "Assertion")
    schema = apply_evolution(
        manifest,
        plan_lift(
            manifest,
            LiftSpec(
                access_for=dict.fromkeys((*names, "Agent"), "replace"),
                access_edges=dict.fromkeys(
                    ("subject", "object", "wasDerivedFrom"), "replace"
                ),
            ),
            aspects=["access"],
        ),
    ).require_schema()
    hidden = GraphContainer(vertices={"Release": [{"rid": "R-3.1"}]})
    run = GraphContainer(vertices={"Activity": [{"activity_id": "c1"}]})
    agent = GraphContainer(vertices={"Agent": [{"agent_id": "ann"}]})
    shown = GraphContainer(
        vertices={"Unit": [{"serial": "U-1"}], "SourceRecord": RECORDS}
    )
    stated = statement_container(
        schema, [_confirmed(s, "ann") for s in _cast("c1", STATEMENTS[:1])]
    )
    for zone, graph in ((9, hidden), (8, run), (7, agent), (1, shown), (1, stated)):
        asyncio.run(
            write_container(
                GraphManifest(graph_schema=schema),
                graph,
                conf,
                stamp={"access_zones": [zone]},
            )
        )

    def seen(*zones: int) -> list[tuple[str, str | None, str | None]]:
        guard = FilterExpression(
            kind="leaf",
            property="access_zones",
            cmp_operator=ComparisonOperator.ANY_IN,
            value=list(zones),
        )
        with ConnectionManager(connection_config=conf) as conn:
            whole = read_statements(conn, schema, guard=guard)
            about = read_statements(
                conn, schema, about=("Unit", {"serial": "U-1"}), guard=guard
            )
        assert whole.statements == about.statements
        return [(s.id, s.activity, s.agent) for s in whole.statements]

    assert seen(1, 7, 8, 9) == [(STATEMENTS[0].id, "c1", _agent("ann"))]
    assert seen(1, 8, 9) == [(STATEMENTS[0].id, "c1", None)]
    assert seen(1, 9) == [(STATEMENTS[0].id, None, None)]
    assert seen(1, 8) == []


def _landed(*roots: str) -> GraphManifest:
    """The schema maintained, with a container writer ``landing`` of *roots*."""
    plain = GraphManifest(graph_schema=_schema())
    plain.finish_init()
    spec = LiftSpec.model_validate(
        {"container_writers": {"landing": {"defines": list(roots)}}}
    )
    manifest = apply_evolution(plain, plan_lift(plain, spec, aspects=["aggregate"]))
    manifest.finish_init()
    return manifest


def _cast(run: str, statements: list[Statement]) -> list[Statement]:
    """*statements* as cast *run* read them, each from its record's version ``<run>-hash``."""
    return [
        s.model_copy(update={"activity": run, "record_hash": f"{run}-hash"})
        for s in statements
    ]


class _Landing:
    """Casts landed whole through ``landing``: records, their statements, the run."""

    def __init__(self, conf: GraphTablesConfig) -> None:
        self.conf = conf
        self.manifest = _landed("SourceRecord", "Activity")

    def land(self, run: str, statements: list[Statement], *records: str, **kw: Any):
        graph = statement_container(
            self.manifest.require_schema(), _cast(run, statements)
        )
        graph.vertices["SourceRecord"] = [
            r for r in RECORDS if r["source_record_id"] in records
        ]
        graph.vertices["Activity"] = [
            {
                "activity_id": run,
                "activity_kind": "cast",
                "model": "m",
                "slice_digest": "d",
            }
        ]
        return self.write(graph, **kw)

    def write(self, graph: GraphContainer, **kw: Any):
        return asyncio.run(
            write_container_parts(
                self.manifest, graph, self.conf, writer="landing", **kw
            )
        )

    def statements(self) -> dict[str, Statement]:
        with ConnectionManager(connection_config=self.conf) as conn:
            found = read_statements(conn, self.manifest.require_schema())
        return {s.id: s for s in found.statements}

    def docs(self, storage: str) -> list[dict[str, Any]]:
        with ConnectionManager(connection_config=self.conf) as conn:
            return conn.fetch_all_docs(storage)


def test_a_re_cast_replaces_a_records_statements_and_names_its_run(tmp_path) -> None:
    landing = _Landing(GraphTablesConfig(root=tmp_path))
    landing.land("c1", STATEMENTS, "m1", "m2", "m3", "doc")
    before = len(TablesStore(tmp_path).versions())
    first = landing.statements()
    assert set(first) == {s.id for s in STATEMENTS}
    assert {(s.activity, s.record_hash) for s in first.values()} == {("c1", "c1-hash")}

    # The second cast reads one thing less in m2; the other records keep theirs.
    landing.land("c2", [STATEMENTS[2]], "m2")
    assert len(TablesStore(tmp_path).versions()) == before + 1, "one commit"
    second = landing.statements()
    assert set(second) == set(first) - {STATEMENTS[1].id}
    assert {i: s.activity for i, s in second.items() if s.record == "m2"} == {
        STATEMENTS[2].id: "c2"
    }
    assert {s.activity for s in second.values() if s.record != "m2"} == {"c1"}
    # The first run is a root of its own and keeps what it was written with.
    runs = {d["activity_id"]: d["model"] for d in landing.docs("Activity")}
    assert runs == {"c1": "m", "c2": "m"}


def test_a_record_and_the_run_it_names_are_replaced_apart(tmp_path) -> None:
    landing = _Landing(GraphTablesConfig(root=tmp_path))
    landing.land("c1", STATEMENTS[:1], "m1")

    # A landing that names the run by its key only leaves the run as it is.
    schema = landing.manifest.require_schema()
    named = statement_container(schema, _cast("c1", STATEMENTS[1:3]))
    named.vertices["SourceRecord"] = [RECORDS[1]]
    landing.write(named)
    (run,) = landing.docs("Activity")
    assert (run["activity_id"], run["model"]) == ("c1", "m")

    # The run written again, alone: its part is replaced, the statements stay.
    again = GraphContainer(vertices={"Activity": [{"activity_id": "c1"}]})
    landing.write(again)
    (run,) = landing.docs("Activity")
    assert run.get("model") is None
    found = landing.statements()
    assert set(found) == {s.id for s in STATEMENTS[:3]}
    assert {s.activity for s in found.values()} == {"c1"}


def test_a_removed_record_loses_its_statements(tmp_path) -> None:
    landing = _Landing(GraphTablesConfig(root=tmp_path))
    landing.land("c1", STATEMENTS, "m1", "m2", "m3", "doc")
    landing.land("c2", [], removed={"SourceRecord": [{"source_record_id": "m2"}]})
    assert set(landing.statements()) == {s.id for s in STATEMENTS if s.record != "m2"}
    assert "m2" not in {d["source_record_id"] for d in landing.docs("SourceRecord")}


def test_a_statement_of_no_record_cannot_be_landed(tmp_path) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    manifest = _landed("SourceRecord")
    loose = Statement(vertex_type="Unit", key=UNIT, slot="serial", value="U-1")
    graph = statement_container(manifest.require_schema(), [loose])
    with pytest.raises(PartError, match="reached from no 'SourceRecord'"):
        asyncio.run(write_container_parts(manifest, graph, conf, writer="landing"))


def test_a_statement_names_its_run_by_key_only() -> None:
    schema = _schema()
    cast = _cast("c1", STATEMENTS[:1])
    built = statement_container(schema, cast)
    assert set(built.vertices) == {"Assertion"}
    assert built.vertices["Assertion"][0]["record_hash"] == "c1-hash"
    assert built.edges["Assertion", "Activity", "wasGeneratedBy"] == [
        ({"assertion_id": cast[0].id}, {"activity_id": "c1"}, {})
    ]
    assert cast[0].id == STATEMENTS[0].id, "the run does not move the id"


def test_a_plain_re_cast_moves_a_statement_to_the_new_run(tmp_path) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    schema = _schema()
    _write(conf, schema, [])
    for run in ("c1", "c2"):
        graph = statement_container(schema, _cast(run, STATEMENTS))
        graph.vertices["Activity"] = [{"activity_id": run}]
        asyncio.run(write_container(GraphManifest(graph_schema=schema), graph, conf))
    with ConnectionManager(connection_config=conf) as conn:
        whole = read_statements(conn, schema)
        about = read_statements(conn, schema, about=("Unit", {"serial": "U-1"}))
    assert {s.activity for s in whole.statements} == {"c2"}
    assert len(about.statements) == 4
    assert {(s.activity, s.record_hash) for s in about.statements} == {
        ("c2", "c2-hash")
    }


def _agent(agent: str) -> str:
    return entity_key({"agent_id": agent}, ["agent_id"])


def _confirmed(statement: Statement, agent: str) -> Statement:
    """*statement* as the person *agent* confirmed it."""
    return statement.model_copy(
        update={"agent": _agent(agent), "basis": Basis.CONFIRMED}
    )


def test_a_confirmed_statement_names_who_confirmed_it(tmp_path) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    schema = _schema()
    _write(conf, schema, [])
    confirmed = _confirmed(STATEMENTS[2], "ann")
    assert confirmed.id == STATEMENTS[2].id, "the agent does not move the id"
    graph = statement_container(schema, [confirmed])
    assert set(graph.vertices) == {"Assertion"}
    assert graph.edges["Assertion", "Agent", "wasAttributedTo"] == [
        ({"assertion_id": confirmed.id}, {"agent_id": "ann"}, {})
    ]
    graph.vertices["Agent"] = [{"agent_id": "ann"}, {"agent_id": "bob"}]
    asyncio.run(write_container(GraphManifest(graph_schema=schema), graph, conf))

    def read() -> dict[str, tuple[str, Basis]]:
        with ConnectionManager(connection_config=conf) as conn:
            whole = read_statements(conn, schema)
            about = read_statements(conn, schema, about=("Unit", {"serial": "U-1"}))
        named = {s.id: (s.agent, s.basis) for s in whole.statements if s.agent}
        assert named == {s.id: (s.agent, s.basis) for s in about.statements if s.agent}
        return named

    assert read() == {confirmed.id: (_agent("ann"), Basis.CONFIRMED)}

    # Confirmed again by someone else: one agent, the last.
    again = statement_container(schema, [_confirmed(STATEMENTS[2], "bob")])
    asyncio.run(write_container(GraphManifest(graph_schema=schema), again, conf))
    assert read() == {confirmed.id: (_agent("bob"), Basis.CONFIRMED)}


def test_an_agent_is_named_by_the_key_its_type_declares() -> None:
    config = GraphManifest(graph_schema=_schema()).to_dict()
    for vertex in config["schema"]["core_schema"]["vertex_config"]["vertices"]:
        if vertex["name"] == "Agent":
            vertex["identity"] = ["desk", "login"]
            vertex["properties"] += ["desk", "login"]
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()
    who = {"desk": "north", "login": "ann"}
    named = STATEMENTS[0].model_copy(update={"agent": entity_key(who, who)})
    built = statement_container(manifest.require_schema(), [named])
    ((_, target, _),) = built.edges["Assertion", "Agent", "wasAttributedTo"]
    assert target == who


def test_an_agent_the_schema_has_no_edge_for_is_refused() -> None:
    """A schema lifted before statements were attributed."""
    config = GraphManifest(graph_schema=_schema()).to_dict()
    edges = config["schema"]["core_schema"]["edge_config"]["edges"]
    edges[:] = [
        e
        for e in edges
        if (e["source"], e["relation"]) != ("Assertion", "wasAttributedTo")
    ]
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()
    schema = manifest.require_schema()
    assert statement_container(schema, STATEMENTS[:1]).vertices
    with pytest.raises(ValueError, match="no Assertion -wasAttributedTo-> Agent"):
        statement_container(schema, [_confirmed(STATEMENTS[0], "ann")])


def test_a_re_cast_that_no_longer_confirms_drops_the_agent(tmp_path) -> None:
    landing = _Landing(GraphTablesConfig(root=tmp_path))
    landing.land("c1", [_confirmed(STATEMENTS[0], "ann")], "m1")
    (first,) = landing.statements().values()
    assert (first.agent, first.basis) == (_agent("ann"), Basis.CONFIRMED)

    landing.land("c2", STATEMENTS[:1], "m1")
    (second,) = landing.statements().values()
    assert (second.id, second.agent, second.basis) == (
        first.id,
        None,
        Basis.EXTRACTED,
    )


def test_a_derived_agent_is_named_by_key_while_a_statement_names_it(tmp_path) -> None:
    """Reconcile alone writes a derived agent; until it does, the edge keeps its key."""
    plain = GraphManifest(graph_schema=_schema())
    plain.finish_init()
    spec = LiftSpec.model_validate(
        {
            "container_writers": {"landing": {"defines": ["SourceRecord"]}},
            "derived": {"vertices": ["Agent"]},
        }
    )
    landing = _Landing(GraphTablesConfig(root=tmp_path))
    landing.manifest = apply_evolution(
        plain, plan_lift(plain, spec, aspects=["aggregate"])
    )
    landing.manifest.finish_init()
    schema = landing.manifest.require_schema()

    def land(statement: Statement) -> list[str]:
        graph = statement_container(schema, [statement])
        graph.vertices["SourceRecord"] = [RECORDS[0]]
        landing.write(graph)
        asyncio.run(reconcile(landing.manifest, landing.conf))
        return [d["agent_id"] for d in landing.docs("Agent")]

    assert land(_confirmed(STATEMENTS[0], "ann")) == ["ann"]
    (read,) = landing.statements().values()
    assert read.agent == _agent("ann")

    assert land(STATEMENTS[0]) == []


def test_an_exclusive_value_the_stored_graph_refuses_is_reported(tmp_path) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "fleet", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Unit",
                                "properties": [{"name": "serial", "type": "STRING"}],
                                "identity": ["serial"],
                            },
                            {
                                "name": "Product",
                                "properties": [{"name": "model", "type": "STRING"}],
                                "identity": ["model"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {
                                "source": "Unit",
                                "target": "Product",
                                "relation": "instanceOf",
                                "merge": "replace",
                                "exclusive": True,
                            }
                        ]
                    },
                },
            }
        }
    )
    manifest.finish_init()
    schema = apply_evolution(
        manifest,
        plan_lift(
            manifest,
            LiftSpec(mentions_for=["Unit", "Product"]),
            aspects=["provenance"],
        ),
    ).require_schema()
    # The catalog says SD-150; a text calls the charger an SD-60.
    graph = GraphContainer(
        vertices={
            "Unit": [{"serial": "U-1"}],
            "Product": [{"model": "SD-150"}, {"model": "SD-60"}],
            "SourceRecord": [{"source_record_id": "m1"}],
        },
        edges={
            ("Unit", "Product", "instanceOf"): [
                ({"serial": "U-1"}, {"model": "SD-150"}, {})
            ]
        },
    )
    asyncio.run(write_container(GraphManifest(graph_schema=schema), graph, conf))
    stated = Statement(
        vertex_type="Unit",
        key=UNIT,
        slot="instanceOf",
        kind="relation",
        value=entity_key({"model": "SD-60"}, ["model"]),
        target_type="Product",
        record="m1",
    )
    asyncio.run(
        write_container(
            GraphManifest(graph_schema=schema),
            statement_container(schema, [stated]),
            conf,
        )
    )

    report = asyncio.run(reconcile(GraphManifest(graph_schema=schema), conf))
    assert report.written == {"instanceOf": 1}
    (line,) = report.refused
    assert "holds Product" in line and "SD-150" in line and "refused" in line
    with ConnectionManager(connection_config=conf) as conn:
        rows = conn.fetch_all_edges("Unit", "Product", "instanceOf")
    assert [row[1]["model"] for row in rows] == ["SD-150"]


def test_a_schema_without_statements_reads_and_reconciles_nothing(tmp_path) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    plain = Schema.model_validate(
        {
            "metadata": {"name": "plain", "version": "1.0.0"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "Unit",
                            "properties": [{"name": "serial", "type": "STRING"}],
                            "identity": ["serial"],
                        }
                    ]
                },
                "edge_config": {"edges": []},
            },
        }
    )
    asyncio.run(
        write_container(
            GraphManifest(graph_schema=plain),
            GraphContainer(vertices={"Unit": [{"serial": "U-1"}]}),
            conf,
        )
    )
    assert statement_container(plain, []).vertices == {}
    with ConnectionManager(connection_config=conf) as conn:
        assert read_statements(conn, plain).statements == []
    assert (
        asyncio.run(reconcile(GraphManifest(graph_schema=plain), conf)).statements == 0
    )


def _define(conf: GraphTablesConfig, schema: Schema) -> None:
    """The store as a source run finds it: its schema defined in a version of its own."""
    define_schema(schema.model_copy(deep=True), conf, recreate=False)


def _versions(conf: GraphTablesConfig) -> list[str]:
    try:
        return TablesStore(conf.root).open(create=False).versions()
    except FileNotFoundError:
        return []


def _runs_targets(conn: Any) -> list[str]:
    return sorted(
        row[1]["rid"] for row in conn.fetch_all_edges("Unit", "Release", "runs")
    )


def test_statements_resolve_and_reconcile_in_one_run_commit_one_version(
    tmp_path,
) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    schema = _schema()
    _define(conf, schema)
    defined = _versions(conf)
    with write_run(conf, schema) as conn:
        # The entities, the records, a stored runs edge to 3.1, and the statements.
        _write(conf, schema, ["R-3.1"])
        assert _runs_targets(conn) == ["R-3.1"]

        # Resolve reads the run's own statements and records: 3.1 is withdrawn,
        # 3.2 is still planned at the newest record's time, so 3.0 holds.
        found = read_statements(conn, schema)
        assert {s.id for s in found.statements} == {s.id for s in STATEMENTS}
        when = graph_time(conn, schema)
        result = resolve(
            [s for s in found.statements if s.kind == "relation"],
            slot_rules(schema),
            as_of=when,
        )
        assert [f.value for f in result.current if f.slot == "runs"] == [
            _release("R-3.0")
        ]

        report = asyncio.run(reconcile(GraphManifest(graph_schema=schema), conf))
        assert (report.removed, report.written) == ({"runs": 1}, {"runs": 1})
        assert _runs_targets(conn) == ["R-3.0"]
        assert _versions(conf) == defined

    versions = _versions(conf)
    assert versions[:-1] == defined and len(versions) == len(defined) + 1
    with ConnectionManager(connection_config=conf) as conn:
        assert _runs_targets(conn) == ["R-3.0"]
        assert len(read_statements(conn, schema).statements) == len(STATEMENTS)
    # Reconciling the committed version again changes nothing.
    again = asyncio.run(reconcile(GraphManifest(graph_schema=schema), conf))
    assert (again.removed, again.written) == ({}, {})


def test_a_run_that_fails_after_reconcile_leaves_no_version(tmp_path) -> None:
    conf = GraphTablesConfig(root=tmp_path)
    schema = _schema()
    _define(conf, schema)
    defined = _versions(conf)
    with (
        pytest.raises(RuntimeError, match="after reconcile"),
        write_run(conf, schema),
    ):
        _write(conf, schema, ["R-3.1"])
        asyncio.run(reconcile(GraphManifest(graph_schema=schema), conf))
        raise RuntimeError("after reconcile")
    assert _versions(conf) == defined
    with ConnectionManager(connection_config=conf) as conn:
        assert _runs_targets(conn) == []
