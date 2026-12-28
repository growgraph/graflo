"""What statements and rows give together: entities, properties, relations and their zones."""

from __future__ import annotations

import copy
import itertools
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.aggregates import Support, support_doc
from graflo.link.facts import Facts, derive_facts, weigh
from graflo.link.labels import Stamp, UnionLabels
from graflo.link.statements import Basis, Statement, entity_key
from graflo.util.typed_values import typed_key

ZONE = "access_zones"
ZONED = {"name": ZONE, "type": "LIST", "item_type": "INT", "reserved": True}
REPORTED = ("Ticket", "Person", "reported_by")
HAS = ("Ticket", "Fault", "has")
RELATED = ("Ticket", "Ticket", "duplicates")

CONFIG: dict[str, Any] = {
    "maintained": True,
    "schema": {
        "metadata": {"name": "desk", "version": "1.0.0"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "Ticket",
                        "properties": [
                            {"name": "id", "type": "STRING"},
                            "title",
                            ZONED,
                        ],
                        "identity": ["id"],
                    },
                    {
                        "name": "Account",
                        "properties": [{"name": "id", "type": "STRING"}, ZONED],
                        "identity": ["id"],
                    },
                    {
                        "name": "Badge",
                        "properties": [{"name": "id", "type": "STRING"}, ZONED],
                        "identity": ["id"],
                    },
                    {
                        "name": "Person",
                        "properties": [
                            {"name": "email", "type": "STRING"},
                            {
                                "name": "name",
                                "type": "STRING",
                                "match": {"normalizer": "label_v1"},
                            },
                            {
                                "name": "name_normal",
                                "type": "STRING",
                                "derived": {"source": "name", "form": "normal"},
                            },
                            {"name": "since", "type": "DATE"},
                            {
                                "name": "teams",
                                "type": "LIST",
                                "item_type": "STRING",
                                "merge": "union",
                            },
                            ZONED,
                        ],
                        "identity": ["email"],
                        "derived": True,
                    },
                    {
                        "name": "Fault",
                        "properties": [{"name": "code", "type": "STRING"}, ZONED],
                        "identity": ["code"],
                        "derived": True,
                    },
                ]
            },
            "edge_config": {
                "edges": [
                    {
                        "source": "Ticket",
                        "target": "Person",
                        "relation": "reported_by",
                        "merge": "replace",
                        "properties": [{"name": "at", "type": "DATETIME"}, ZONED],
                        "derived": True,
                    },
                    {
                        "source": "Ticket",
                        "target": "Fault",
                        "relation": "has",
                        "properties": [ZONED],
                        "derived": True,
                    },
                    {
                        "source": "Ticket",
                        "target": "Ticket",
                        "relation": "duplicates",
                        "properties": [ZONED],
                    },
                ]
            },
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "tickets",
                "pipeline": [
                    {
                        "vertex": "Ticket",
                        "from": {"id": "id", "title": "title"},
                        "extraction_scope": "mapped_only",
                    },
                    {
                        "descend": {
                            "key": "reporter",
                            "pipeline": [{"vertex": "Person"}],
                        }
                    },
                ],
                "aggregate": {
                    "defines": [{"type": "Ticket", "properties": ["title"]}],
                    "deleted": "gone",
                },
            },
            *(
                {
                    "name": name,
                    "pipeline": [
                        {
                            "vertex": root,
                            "from": {"id": "id"},
                            "extraction_scope": "mapped_only",
                        },
                        {
                            "descend": {
                                "key": "person",
                                "pipeline": [{"vertex": "Person"}],
                            }
                        },
                    ],
                    "aggregate": {
                        "defines": [{"type": root, "properties": []}],
                        "deleted": "gone",
                    },
                }
                for name, root in (("accounts", "Account"), ("badges", "Badge"))
            ),
        ]
    },
}


def desk() -> GraphManifest:
    """Tickets, accounts and badges, whose rows state derived people and faults."""
    manifest = GraphManifest.from_config(copy.deepcopy(CONFIG))
    manifest.finish_init()
    return manifest


def person(email: str) -> str:
    return entity_key({"email": email}, ["email"])


def ticket(tid: str) -> str:
    return entity_key({"id": tid}, ["id"])


def fault(code: str) -> str:
    return entity_key({"code": code}, ["code"])


def stated(sid: str, slot: str, value: Any, key: str = "", **fields: Any) -> Statement:
    """A statement about the person Ann, or the entity *key* names."""
    fields = {"vertex_type": "Person", **fields}
    return Statement(
        id=sid, key=key or person("ann@x"), slot=slot, value=value, **fields
    )


def related(sid: str, code: str, **fields: Any) -> Statement:
    """A statement that ticket T-1 has the fault *code*."""
    return stated(
        sid,
        "has",
        fault(code),
        key=ticket("T-1"),
        vertex_type="Ticket",
        kind="relation",
        target_type="Fault",
        **fields,
    )


def row(
    writer: str, zones: Sequence[int] = (1,), at: str = "r1", **doc: Any
) -> Support:
    """A row of *writer* that gives a person."""
    doc = {"email": "ann@x", **doc}
    return Support(
        typed_key([doc["email"]]), writer, "Account", at, support_doc(doc), zones=zones
    )


def reported(writer: str, email: str, zones: Sequence[int] = (1,), **props: Any):
    """A row of *writer* that gives ticket T-1's reporter."""
    element = [{"id": "T-1"}, {"email": email}, props]
    return Support(email, writer, "Ticket", "T-1", support_doc(element), zones=zones)


def derive(
    statements: Sequence[Statement] = (),
    zones: Mapping[str, Sequence[int]] | None = None,
    rows: Mapping[Any, Sequence[Support]] | None = None,
    **kwargs: Any,
) -> Facts:
    """The facts of *statements*, each in zone 1 unless *zones* says otherwise, and *rows*."""
    return derive_facts(
        desk().require_schema(),
        statements,
        {s.id: {ZONE: list((zones or {}).get(s.id, (1,)))} for s in statements},
        rows or {},
        labels=UnionLabels(),
        **kwargs,
    )


def ann(facts: Facts) -> tuple[dict[str, Any], Stamp]:
    element = facts.vertices["Person"][person("ann@x")]
    return element.properties, element.stamp


EXISTS = stated("t", "rdf:type", "Person")


class TestEntities:
    def test_a_type_statement_gives_an_entity_in_its_zones(self) -> None:
        facts = derive([EXISTS, stated("t2", "rdf:type", "Person")], {"t2": [2]})

        assert ann(facts) == ({}, {ZONE: [1, 2]})

    def test_a_row_that_gives_more_than_the_key_defines(self) -> None:
        facts = derive(rows={"Person": [row("accounts", name="Ann")]})

        assert ann(facts) == ({"name": "Ann"}, {ZONE: [1]})

    def test_a_row_that_gives_the_key_alone_refers(self) -> None:
        refers = row("tickets", (7,), at="r2")
        assert derive(rows={"Person": [refers]}).vertices.get("Person", {}) == {}

        facts = derive(rows={"Person": [row("accounts", name="Ann"), refers]})

        assert ann(facts) == ({"name": "Ann"}, {ZONE: [1]})

    def test_every_row_defines_a_type_that_has_nothing_but_its_key(self) -> None:
        bare = Support(
            "E1", "tickets", "Ticket", "T-1", support_doc({"code": "E1"}), zones=[1]
        )

        assert set(derive(rows={"Fault": [bare]}).vertices["Fault"]) == {fault("E1")}

    def test_a_denied_type_statement_gives_no_entity(self) -> None:
        said: dict[str, Any] = {
            "said_at": datetime(2026, 1, 1, tzinfo=UTC),
            "record": "m1",
        }
        facts = derive(
            [
                stated("t", "rdf:type", "Person", **said),
                stated("d", "rdf:type", "Person", polarity="denied", **said),
            ]
        )

        assert facts.vertices.get("Person", {}) == {}

    def test_an_entity_whose_sources_have_no_zones_is_left_out(self) -> None:
        facts = derive([EXISTS], {"t": []})

        assert facts.vertices["Person"] == {} and facts.unlabelled == {"Person": 1}

    def test_a_source_without_zones_adds_none(self) -> None:
        facts = derive([EXISTS, stated("t2", "rdf:type", "Person")], {"t2": []})

        assert ann(facts)[1] == {ZONE: [1]}


class TestProperties:
    def test_a_row_outranks_a_statement_without_a_time(self) -> None:
        facts = derive(
            [EXISTS, stated("n", "name", "Annie")],
            rows={"Person": [row("accounts", name="Ann")]},
        )

        assert ann(facts)[0] == {"name": "Ann"}
        assert facts.conflicts == 1 and not facts.contested

    def test_one_value_from_a_row_and_a_statement_is_no_conflict(self) -> None:
        facts = derive(
            [EXISTS, stated("s", "since", "2020-03-01")],
            rows={"Person": [row("accounts", since="2020-03-01")]},
        )

        assert ann(facts)[0] == {"since": "2020-03-01"} and facts.conflicts == 0

    def test_a_value_some_reader_may_not_see_at_its_source_is_withheld(self) -> None:
        facts = derive(
            [EXISTS, stated("t2", "rdf:type", "Person"), stated("n", "name", "Ann")],
            {"t2": [2]},
        )

        assert ann(facts) == ({}, {ZONE: [1, 2]})
        assert facts.withheld == {"Person.name": 1}

    def test_a_withheld_value_does_not_contest_one_every_reader_sees(self) -> None:
        facts = derive(
            [EXISTS, stated("n", "name", "Ann"), stated("n2", "name", "Hidden")],
            {"n2": [9]},
        )

        assert ann(facts)[0] == {"name": "Ann"} and facts.conflicts == 0

    def test_rows_that_disagree_leave_the_slot_empty(self) -> None:
        rows = [row("accounts", name="Ann"), row("badges", name="A. Lee")]

        facts = derive(rows={"Person": rows})

        assert ann(facts)[0] == {} and facts.contested == {"Person.name": 1}

    @pytest.mark.parametrize(
        ("order", "name"),
        [(["badges", "accounts"], "A. Lee"), (["accounts"], "Ann")],
    )
    def test_the_preferred_resource_gives_the_value(
        self, order: list[str], name: str
    ) -> None:
        rows = [row("accounts", name="Ann"), row("badges", name="A. Lee")]

        facts = derive(rows={"Person": rows}, prefer={"Person": order})

        assert ann(facts)[0] == {"name": name} and facts.conflicts == 0

    def test_a_resource_is_preferred_only_where_it_states_the_slot(self) -> None:
        rows = [row("accounts", name="Ann"), row("badges", since="2020-01-01")]

        facts = derive(rows={"Person": rows}, prefer={"Person": ["badges"]})

        assert ann(facts)[0] == {"name": "Ann", "since": "2020-01-01"}

    def test_a_union_list_holds_every_member_that_stands(self) -> None:
        said: dict[str, Any] = {"record": "m1"}
        facts = derive(
            [
                EXISTS,
                stated("a", "teams", ["pumps", "valves"], **said),
                stated("d", "teams", ["valves"], polarity="denied", **said),
            ],
            rows={"Person": [row("accounts", teams=["field", "pumps"])]},
        )

        assert ann(facts)[0] == {"teams": ["field", "pumps"]}

    def test_a_statement_that_gives_nothing_is_counted(self) -> None:
        facts = derive(
            [
                EXISTS,
                stated("a", "height", "2 m"),
                stated("b", "since", "last spring"),
                stated("c", "name", "Bob", key=person("bob@x")),
                stated("d", "name_normal", "ann"),
                stated("e", "email", "ann@x"),
            ]
        )

        assert ann(facts)[0] == {}
        assert facts.unused == {
            "Person.height": 1,
            "Person.since": 1,
            "Person.name": 1,
            "Person.name_normal": 1,
        }


class TestRelations:
    def test_a_relation_takes_the_zones_of_what_gives_it(self) -> None:
        facts = derive([related("a", "E1"), related("b", "E1")], {"b": [2]})

        assert facts.edges[HAS][ticket("T-1"), fault("E1")].stamp == {ZONE: [1, 2]}

    def test_a_rows_relation_carries_its_properties(self) -> None:
        at = datetime(2026, 1, 2, tzinfo=UTC)

        facts = derive(rows={REPORTED: [reported("tickets", "ann@x", at=at)]})

        element = facts.edges[REPORTED][ticket("T-1"), person("ann@x")]
        assert element.properties == {"at": at} and element.stamp == {ZONE: [1]}

    def test_the_source_types_order_decides_a_single_valued_relation(self) -> None:
        rows = {REPORTED: [reported("tickets", "ann@x"), reported("badges", "bob@x")]}
        contested = derive(rows=rows)
        assert contested.edges.get(REPORTED, {}) == {}
        assert contested.contested == {"Ticket.reported_by": 1}

        facts = derive(rows=rows, prefer={"Ticket": ["badges"]})

        assert set(facts.edges[REPORTED]) == {(ticket("T-1"), person("bob@x"))}

    def test_a_statement_about_what_a_writer_owns_is_evidence_only(self) -> None:
        owned = stated("a", "title", "Leak", key=ticket("T-1"), vertex_type="Ticket")
        duplicate = stated(
            "b",
            "duplicates",
            ticket("T-2"),
            key=ticket("T-1"),
            vertex_type="Ticket",
            kind="relation",
            target_type="Ticket",
        )

        facts = derive([owned, duplicate])

        assert facts.edges == {} and facts.vertices == {}
        assert facts.evidence == {"Ticket.title": 1, "Ticket.duplicates": 1}


def test_the_order_of_statements_and_rows_does_not_matter() -> None:
    statements = [
        EXISTS,
        stated("t2", "rdf:type", "Person"),
        stated("n", "name", "Annie", basis=Basis.CONFIRMED),
        related("a", "E1"),
    ]
    rows = [
        row("accounts", name="Ann", teams=["b", "a"]),
        row("badges", name="A. Lee", teams=["c"]),
    ]

    def seen(facts: Facts) -> list[Any]:
        return [
            {
                name: {k: (e.properties, e.stamp) for k, e in by.items()}
                for name, by in held.items()
            }
            for held in (facts.vertices, facts.edges)
        ] + [facts.conflicts, facts.contested, facts.withheld]

    first = seen(derive(statements, rows={"Person": rows}))
    for shuffled in itertools.permutations(statements):
        assert seen(derive(shuffled, rows={"Person": rows[::-1]})) == first


class TestUnionLabels:
    def test_a_joint_derivation_shows_what_all_its_inputs_show(self) -> None:
        labels = UnionLabels()

        assert labels.label([[{ZONE: [1, 2]}, {ZONE: [2, 3]}]]) == {ZONE: [2]}
        assert labels.label([[{ZONE: [1]}, {ZONE: [2]}]]) is None
        assert labels.label([[{ZONE: [1]}, {ZONE: [2]}], [{ZONE: [3]}]]) == {ZONE: [3]}

    def test_a_value_that_is_no_list_must_agree(self) -> None:
        labels = UnionLabels()

        assert labels.label([[{"tenant": "a"}], [{"tenant": "a"}]]) == {"tenant": "a"}
        assert labels.label([[{"tenant": "a"}], [{"tenant": "b"}]]) is None
        assert not labels.admits({"tenant": "a"}, {"tenant": "b"})


def test_a_schema_without_reserved_properties_admits_everything() -> None:
    config = copy.deepcopy(CONFIG)
    core = config["schema"]["core_schema"]
    for owner in (*core["vertex_config"]["vertices"], *core["edge_config"]["edges"]):
        owner["properties"] = [p for p in owner["properties"] if p != ZONED]
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()
    schema: Schema = manifest.require_schema()

    facts = derive_facts(
        schema, [EXISTS, stated("n", "name", "Ann")], {}, {}, labels=UnionLabels()
    )

    assert ann(facts) == ({"name": "Ann"}, {})


class TestWeigh:
    """What a reader of some statements and rows sees hold, by the rules of the facts."""

    ACCOUNT = typed_key(["a-1"])

    def test_a_fact_names_the_rows_and_statements_behind_it(self) -> None:
        accounts = row("accounts", at=self.ACCOUNT, name="Ann", teams=["b", "a"])
        said = [EXISTS, stated("n", "name", "Annie"), stated("m", "teams", ["a", "c"])]

        rows: dict[Any, list[Support]] = {"Person": [accounts]}
        found = weigh(desk().require_schema(), said, rows)

        facts = derive(said, rows=rows)
        assert ann(facts)[0] == {"name": "Ann", "teams": ["a", "b", "c"]}
        held = {(f.slot, f.value): f.supports for f in found.resolution.current}
        by_id = {r.statement.id: r for r in found.rows}
        assert set(held) == {
            ("rdf:type", "Person"),
            ("name", "Ann"),
            *(("teams", team) for team in "abc"),
        }
        # Of a list each member is a value; the statement of the list is named whole.
        assert held["teams", "c"] == ["m"]
        (name,) = held["name", "Ann"]
        assert (by_id[name].resource, by_id[name].root) == ("accounts", "Account")
        assert by_id[name].root_key == {"id": "a-1"}
        assert by_id[name].statement.basis == Basis.RECORDED
        assert {r.statement.slot for r in found.rows} == {"rdf:type", "name", "teams"}

    def test_the_preferred_resource_is_believed(self) -> None:
        rows: dict[Any, list[Support]] = {
            "Person": [
                row("accounts", at=self.ACCOUNT, name="Ann"),
                row("badges", at=self.ACCOUNT, name="A. Lee"),
            ]
        }
        schema = desk().require_schema()

        assert not [
            f for f in weigh(schema, [], rows).resolution.current if f.slot == "name"
        ]
        found = weigh(schema, [], rows, prefer={"Person": ["badges"]})

        (name,) = [f for f in found.resolution.current if f.slot == "name"]
        assert name.value == "A. Lee"
        # The other row is there to see, behind nothing.
        assert {
            r.statement.value for r in found.rows if r.statement.slot == "name"
        } == {
            "Ann",
            "A. Lee",
        }

    def test_a_statement_about_what_a_writer_owns_is_resolved_too(self) -> None:
        title = stated("w", "title", "Down", key=ticket("T-1"), vertex_type="Ticket")
        found = weigh(desk().require_schema(), [title], {})
        assert [(f.slot, f.value) for f in found.resolution.current] == [
            ("title", "Down")
        ]
        assert found.rows == []
