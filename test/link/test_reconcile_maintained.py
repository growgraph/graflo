"""reconcile_derived keeps the derived types of a maintained manifest to what gives them."""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Sequence
from datetime import UTC, date, datetime
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.db.graph_tables.connection import GraphTablesConnection
from graflo.db.manager import ConnectionManager, write_run
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.store import TablesStore
from graflo.link import reconcile as reconcile_module
from graflo.link.assertions import Evidence
from graflo.link.facts import rows_about
from graflo.link.reconcile import DerivedReport, reconcile, reconcile_derived
from graflo.link.statements import Statement
from graflo.util.typed_values import typed_key
from test.link.test_link_facts import (
    CONFIG,
    REPORTED,
    ZONE,
    desk,
    related,
    reported,
    stated,
    ticket,
)


class _Desk:
    """The help desk's store, its rows, and the statements reconcile reads."""

    def __init__(self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
        self.manifest = desk()
        self.conf = GraphTablesConfig(root=tmp_path / "store")
        self.engine = GraphEngine()
        self.engine.define_schema(self.manifest, self.conf)
        self.found = Evidence()
        monkeypatch.setattr(
            reconcile_module, "read_statements", lambda *_, **__: self.found
        )

    def write(self, zones: Sequence[int] = (1,), **rows: list[dict[str, Any]]) -> None:
        registry = DataSourceRegistry()
        for resource, records in rows.items():
            registry.register(
                DataSourceFactory.create_in_memory_data_source(
                    data=copy.deepcopy(records)
                ),
                resource_name=resource,
            )
        self.engine.ingest(
            self.manifest,
            self.conf,
            IngestionParams(
                stamp_for=lambda *_: {ZONE: list(zones)}, mode="upsert", n_cores=1
            ),
            data_source_registry=registry,
        )

    def state(self, *statements: Statement, zones: Sequence[int] = (1,)) -> None:
        """Make *statements* the graph's, each in *zones*."""
        self.found = Evidence(
            statements=list(statements),
            reserved={s.id: {ZONE: list(zones)} for s in statements},
        )

    def reconcile(self, **kwargs: Any) -> DerivedReport:
        return asyncio.run(reconcile_derived(self.manifest, self.conf, **kwargs))

    @property
    def version(self) -> Any:
        return TablesStore(self.conf.root).latest()

    def people(self) -> dict[str, dict[str, Any]]:
        """Each stored person by email, without the properties that have no value."""
        with ConnectionManager(connection_config=self.conf) as conn:
            docs = conn.fetch_all_docs("Person")
        return {
            d["email"]: {
                k: v
                for k, v in d.items()
                if v not in (None, []) and not k.startswith("_") and k != "email"
            }
            for d in docs
        }

    def edges(self, relation: str, target: str) -> list[tuple[Any, dict[str, Any]]]:
        with ConnectionManager(connection_config=self.conf) as conn:
            rows = conn.fetch_all_edges("Ticket", target, relation)
        key = {"Person": "email", "Fault": "code"}[target]
        return sorted((r[1][key], r[2]) for r in rows)


@pytest.fixture
def store(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> _Desk:
    return _Desk(tmp_path, monkeypatch)


ANN = {"email": "ann@x", "name": "Ann Lee", "since": "2020-03-01", "teams": ["b", "a"]}


def test_rows_give_people_their_properties_and_relations(store: _Desk) -> None:
    store.write(
        accounts=[{"id": "a1", "person": ANN}],
        tickets=[{"id": "T-1", "title": "Leak", "reporter": {"email": "ann@x"}}],
    )
    assert store.people() == {}

    report = store.reconcile()

    assert report.written == {"Person": 1, "reported_by": 1} and report.removed == {}
    assert store.people() == {
        "ann@x": {
            "name": "Ann Lee",
            "name_normal": "ann lee",
            "since": "2020-03-01",
            "teams": ["a", "b"],
            ZONE: [1],
        }
    }
    assert [email for email, _ in store.edges("reported_by", "Person")] == ["ann@x"]


def test_a_second_run_changes_nothing(store: _Desk) -> None:
    store.write(
        accounts=[{"id": "a1", "person": {**ANN, "since": date(2020, 3, 1)}}],
        tickets=[{"id": "T-1", "reporter": {"email": "ann@x"}}],
    )
    store.state(
        related("s1", "E1"),
        stated("s2", "teams", ["c"]),
        stated("s3", "since", "2020-03-01"),
    )
    assert store.reconcile().conflicts == 0
    before = store.version

    report = store.reconcile()

    assert report.written == {} and report.removed == {}
    assert store.version == before


def test_an_edge_property_with_a_time_is_not_written_again(
    store: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    given = reported("tickets", "ann@x", at=datetime(2026, 1, 2, 3, tzinfo=UTC))
    monkeypatch.setattr(
        GraphTablesConnection,
        "supports",
        lambda _, name: [given] if name == REPORTED else [],
    )
    assert store.reconcile().written == {"reported_by": 1}

    assert store.reconcile().written == {}
    given = reported("tickets", "ann@x", at=datetime(2026, 1, 3, tzinfo=UTC))
    assert store.reconcile().written == {"reported_by": 1}
    assert store.reconcile().written == {}


def test_a_value_its_row_no_longer_gives_is_cleared(store: _Desk) -> None:
    store.write(accounts=[{"id": "a1", "person": ANN}])
    store.reconcile()

    store.write(accounts=[{"id": "a1", "person": {"email": "ann@x", "name": "Ann"}}])
    store.reconcile()

    assert store.people() == {"ann@x": {"name": "Ann", "name_normal": "ann", ZONE: [1]}}


def test_an_element_nothing_gives_any_more_is_deleted(store: _Desk) -> None:
    store.write(
        accounts=[{"id": "a1", "person": ANN}],
        tickets=[{"id": "T-1", "reporter": {"email": "ann@x"}}],
    )
    store.reconcile()

    store.write(accounts=[{"id": "a1", "gone": True}])
    report = store.reconcile()

    assert report.removed == {"Person": 1} and report.written == {}
    # The ticket still names her: her key stays, in the ticket's zones.
    assert store.people() == {"ann@x": {ZONE: [1]}}

    store.write(tickets=[{"id": "T-1", "gone": True}])
    assert store.reconcile().removed == {"reported_by": 1}
    assert store.people() == {}


def test_a_derived_edge_goes_with_its_last_statement(store: _Desk) -> None:
    store.write(tickets=[{"id": "T-1"}])
    store.state(related("s1", "E1"), related("s2", "E1"))
    store.reconcile()
    store.state(related("s2", "E1"))
    assert store.reconcile().removed == {}

    store.state()
    report = store.reconcile()

    assert report.removed == {"has": 1} and store.edges("has", "Fault") == []


def test_an_element_takes_the_zones_its_sources_have_now(store: _Desk) -> None:
    store.write(accounts=[{"id": "a1", "person": ANN}], tickets=[{"id": "T-1"}])
    store.state(related("s1", "E1"))
    store.reconcile()

    store.write(zones=(3,), accounts=[{"id": "a1", "person": ANN}])
    store.state(related("s1", "E1"), zones=(2, 3))
    report = store.reconcile()

    assert report.written == {"Person": 1, "has": 1} and report.removed == {}
    assert store.people()["ann@x"][ZONE] == [3]
    assert store.edges("has", "Fault") == [("E1", {ZONE: [2, 3]})]


def test_an_element_whose_sources_lose_their_zones_is_deleted(store: _Desk) -> None:
    store.write(tickets=[{"id": "T-1"}])
    store.state(related("s1", "E1"))
    store.reconcile()

    store.state(related("s1", "E1"), zones=())
    report = store.reconcile()

    assert report.removed == {"has": 1} and report.unwritten == {"has": 1}
    assert store.edges("has", "Fault") == []


def test_a_statement_about_what_a_writer_owns_changes_nothing(store: _Desk) -> None:
    store.write(tickets=[{"id": "T-1", "title": "Leak"}, {"id": "T-2"}])
    before = store.version
    store.state(
        stated("s1", "title", "Burst", key=ticket("T-1"), vertex_type="Ticket"),
        stated(
            "s2",
            "duplicates",
            ticket("T-2"),
            key=ticket("T-1"),
            vertex_type="Ticket",
            kind="relation",
            target_type="Ticket",
        ),
    )

    report = store.reconcile()

    assert report.evidence == {"Ticket.title": 1, "Ticket.duplicates": 1}
    assert store.version == before


def test_check_reports_what_a_run_would_change(store: _Desk) -> None:
    store.write(accounts=[{"id": "a1", "person": ANN}])
    before = store.version

    checked = store.reconcile(check=True)

    assert store.version == before and store.people() == {}
    assert checked == store.reconcile()
    assert checked.written == {"Person": 1}
    after = store.reconcile(check=True)
    assert after.written == {} and after.removed == {}


def test_reconcile_reads_the_open_run(store: _Desk) -> None:
    schema = store.manifest.require_schema()
    before = store.version

    async def ingest_and_reconcile() -> DerivedReport:
        await reconcile_derived(store.manifest, store.conf)
        return await reconcile_derived(store.manifest, store.conf)

    store.write(accounts=[{"id": "a1", "person": ANN}])
    with write_run(store.conf, schema, maintained=True):
        second = asyncio.run(ingest_and_reconcile())

    assert second.written == {} and store.version != before
    assert store.people()["ann@x"]["name"] == "Ann Lee"


def test_prefer_orders_the_resources(store: _Desk) -> None:
    store.write(
        accounts=[{"id": "a1", "person": ANN}],
        badges=[{"id": "b1", "person": {"email": "ann@x", "name": "A. Lee"}}],
    )
    assert store.reconcile().contested == {"Person.name": 1}
    assert "name" not in store.people()["ann@x"]

    store.reconcile(prefer={"Person": ["badges", "accounts"]})

    assert store.people()["ann@x"]["name"] == "A. Lee"


@pytest.mark.parametrize("prefer", [{"Persn": ["accounts"]}, {"Person": ["account"]}])
def test_prefer_refuses_a_name_the_manifest_lacks(
    store: _Desk, prefer: dict[str, list[str]]
) -> None:
    with pytest.raises(ValueError, match="prefer names no type or resource"):
        store.reconcile(prefer=prefer)


def test_the_callers_labels_decide_who_sees_an_element(store: _Desk) -> None:
    class Highest:
        """Zone n opens every zone below it: one zone stands for them all."""

        def label(self, derivations: Any) -> Any:
            return {ZONE: [min(max(s[ZONE]) for inputs in derivations for s in inputs)]}

        def admits(self, label: Any, support: Any) -> bool:
            return min(label[ZONE]) >= min(support[ZONE])

    store.write(zones=(2,), accounts=[{"id": "a1", "person": ANN}])
    store.state(
        stated("t", "rdf:type", "Person"), stated("s", "teams", ["c"]), zones=(5,)
    )

    report = store.reconcile(labels=Highest())

    assert report.withheld == {"Person.teams": 1}
    ann = store.people()["ann@x"]
    assert (ann[ZONE], ann["teams"]) == ([2], ["a", "b"])


def test_a_failure_mid_reconcile_leaves_the_store_as_it_was(
    store: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    store.write(tickets=[{"id": "T-1"}])
    store.state(related("s1", "E1"), related("s2", "E2"))
    store.found.reserved["s2"] = {ZONE: [2]}
    before = store.version
    calls: list[int] = []
    write = GraphTablesConnection.write_derived

    def failing(self: Any, container: Any, removed: Any) -> None:
        calls.append(1)
        if len(calls) == 2:
            raise RuntimeError("stopped mid-reconcile")
        write(self, container, removed)

    monkeypatch.setattr(GraphTablesConnection, "write_derived", failing)

    with pytest.raises(RuntimeError, match="stopped mid-reconcile"):
        store.reconcile()

    assert len(calls) == 2 and store.version == before


def test_each_kind_of_manifest_has_its_own_reconcile(store: _Desk) -> None:
    config = copy.deepcopy(CONFIG)
    config["maintained"] = False
    core = config["schema"]["core_schema"]
    for owner in (*core["vertex_config"]["vertices"], *core["edge_config"]["edges"]):
        owner.pop("derived", None)
    for resource in config["ingestion_model"]["resources"]:
        del resource["aggregate"]
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()

    with pytest.raises(ValueError, match="kept by reconcile$"):
        asyncio.run(reconcile_derived(manifest, store.conf))
    with pytest.raises(ValueError, match="kept by reconcile_derived$"):
        asyncio.run(reconcile(store.manifest, store.conf))


def test_the_rows_about_one_vertex_are_its_own_and_those_of_its_edges(
    store: _Desk,
) -> None:
    bob = {"email": "bob@x", "name": "Bob"}
    store.write(
        tickets=[
            {"id": "T-1", "title": "Down", "reporter": ANN},
            {"id": "ann@x", "title": "Named as a person is", "reporter": bob},
        ],
        accounts=[{"id": "a-1", "person": ANN}, {"id": "a-2", "person": bob}],
    )
    schema = store.manifest.require_schema()

    def about(vertex_type: str, **key: Any) -> dict[Any, set[tuple[str, str]]]:
        with ConnectionManager(connection_config=store.conf) as conn:
            assert isinstance(conn, GraphTablesConnection)
            found = rows_about(conn, schema, (vertex_type, key))
        return {
            name: {(s.writer, s.root_key) for s in supports}
            for name, supports in found.items()
        }

    ticket_1, account = typed_key(["T-1"]), typed_key(["a-1"])
    assert about("Person", email="ann@x") == {
        "Person": {("tickets", ticket_1), ("accounts", account)},
        REPORTED: {("tickets", ticket_1)},
    }
    assert about("Ticket", id="T-1") == {REPORTED: {("tickets", ticket_1)}}
    assert about("Account", id="a-1") == {} and about("Person", email="no@x") == {}
