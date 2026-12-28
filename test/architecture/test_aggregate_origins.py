"""Origins read from a maintained manifest's declarations, and what they replace.

Connector ownership is read from them; a ``merge: union`` property is refused
on a maintained manifest, at load and by both lifts.
"""

from __future__ import annotations

import copy
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.contract.origins import EdgeOrigin, VertexOrigin, origins
from graflo.architecture.contract.ownership import connector_owned_types
from graflo.architecture.evolution.aspects import LiftError, LiftSpec, plan_lift
from test.architecture.test_aggregate_lift import _config as _library_config
from test.hq.test_aggregate_parts import (
    ABOUT,
    CONFIG,
    DERIVED_FROM,
    HAS_TOPIC,
    alternatives_config,
    every_writer_config,
)

UNION_ZONES = {
    "name": "access_zones",
    "type": "LIST",
    "item_type": "STRING",
    "reserved": True,
    "merge": "union",
}


def _manifest(config: dict[str, Any]) -> GraphManifest:
    manifest = GraphManifest.from_config(copy.deepcopy(config))
    manifest.finish_init()
    return manifest


def _bound(*resources: str) -> GraphManifest:
    config = every_writer_config()
    config["bindings"] = {
        "connectors": [{"name": "feed", "kind": "push"}],
        "resource_connector": [{"resource": r, "connector": "feed"} for r in resources],
    }
    return _manifest(config)


class TestOrigins:
    def test_every_vertex_type_has_its_kind_and_writers(self) -> None:
        found = origins(_manifest(every_writer_config())).vertices

        assert found["Work"] == VertexOrigin(
            kind="root",
            writers={"metrics": ["cited_by"], "works": ["title", "year"]},
        )
        assert found["Location"] == VertexOrigin(
            kind="member", writers={"works": []}, root="Work"
        )
        assert found["SourceRecord"].kind == "root"
        assert found["SourceRecord"].writers == {"landing": ["text"]}
        assert found["Assertion"] == VertexOrigin(
            kind="member", writers={"landing": []}, root="SourceRecord"
        )
        assert found["Topic"] == VertexOrigin(kind="derived")
        assert found["Author"].writers == {"authorship": ["name"]}

    def test_every_stated_edge_has_one_writer_or_is_derived(self) -> None:
        found = origins(_manifest(every_writer_config()))

        def kind(edge_id: Any) -> tuple[str, *tuple[str, ...]]:
            origin = found.edge(edge_id)
            assert isinstance(origin, EdgeOrigin)
            return origin.kind, *origin.writers

        assert kind(("Work", "Location", "LOCATED_AT")) == ("member_edge", "works")
        assert kind(("Author", "Work", "AUTHORED")) == ("edge_root", "authorship")
        assert kind(("Work", "Work", "CITES")) == ("edge_root", "citations")
        assert kind(DERIVED_FROM) == ("member_edge", "landing")
        assert kind(ABOUT) == ("member_edge", "landing")
        assert kind(HAS_TOPIC) == ("derived",)

    def test_alternative_writers_are_all_origins_of_what_they_share(self) -> None:
        found = origins(_manifest(alternatives_config()))

        assert found.vertices["Work"] == VertexOrigin(
            kind="root",
            writers={
                "imports": ["title", "year"],
                "metrics": ["cited_by"],
                "works": ["title", "year"],
            },
            alternatives=["imports", "works"],
        )
        assert found.vertices["Location"].writers == {"imports": [], "works": []}
        located = found.edge(("Work", "Location", "LOCATED_AT"))
        assert located is not None and located.writers == ["imports", "works"]

    def test_a_plain_manifest_declares_no_origins(self) -> None:
        with pytest.raises(ValueError, match="plain manifest"):
            origins(_manifest(_library_config()))


class TestConnectorOwnership:
    def test_the_roots_and_members_a_fed_resource_defines_are_owned(self) -> None:
        assert connector_owned_types(_bound("works", "authorship")) == {
            "Work",
            "Location",
            "Author",
        }

    def test_a_type_a_fed_resource_names_by_key_is_not_owned(self) -> None:
        assert connector_owned_types(_bound("citations")) == frozenset()

    def test_container_writer_types_and_derived_types_are_never_owned(self) -> None:
        owned = connector_owned_types(_bound("works", "metrics", "citations"))

        assert not owned & {"SourceRecord", "Assertion", "Topic"}


class TestUnionRefused:
    def test_a_maintained_manifest_refuses_union_zones_at_load(self) -> None:
        config = copy.deepcopy(CONFIG)
        work = config["schema"]["core_schema"]["vertex_config"]["vertices"][0]
        work["properties"] = [*work["properties"][:-1], UNION_ZONES]

        with pytest.raises(ValueError, match=r"Work\.access_zones merges by union"):
            _manifest(config)

    def test_a_maintained_manifest_refuses_any_union_property(self) -> None:
        config = copy.deepcopy(CONFIG)
        work = config["schema"]["core_schema"]["vertex_config"]["vertices"][0]
        work["properties"].append(
            {"name": "tags", "type": "LIST", "item_type": "STRING", "merge": "union"}
        )

        with pytest.raises(ValueError, match=r"Work\.tags merges by union"):
            _manifest(config)

    def _derived(self, *properties: dict[str, Any], **edge: Any) -> dict[str, Any]:
        config = copy.deepcopy(CONFIG)
        core = config["schema"]["core_schema"]
        core["vertex_config"]["vertices"].append(
            {
                "name": "Topic",
                "properties": [{"name": "name", "type": "STRING"}, *properties],
                "identity": ["name"],
                "derived": True,
            }
        )
        core["edge_config"]["edges"].append(
            {
                "source": "Work",
                "target": "Topic",
                "relation": "about",
                "derived": True,
                **edge,
            }
        )
        return config

    def test_a_derived_type_may_hold_many_values(self) -> None:
        tags = {"name": "tags", "type": "LIST", "item_type": "STRING", "merge": "union"}

        manifest = _manifest(self._derived(tags, properties=[tags]))

        core = manifest.require_schema().core_schema
        assert core.vertex_config["Topic"].properties[1].merge == "union"

    def test_a_derived_type_refuses_union_zones(self) -> None:
        with pytest.raises(ValueError, match=r"Topic\.access_zones merges by union"):
            _manifest(self._derived(UNION_ZONES))

    def test_a_derived_edge_refuses_identities(self) -> None:
        config = self._derived(properties=["role"], identities=[["role"]])

        with pytest.raises(ValueError, match="keys a derived edge by its ends"):
            _manifest(config)

    def test_the_access_lift_refuses_union_on_a_maintained_manifest(self) -> None:
        manifest = _manifest(CONFIG)

        with pytest.raises(LiftError, match="replace only"):
            plan_lift(
                manifest, LiftSpec(access_for={"Location": "union"}), aspects=["access"]
            )

    def test_the_aggregate_lift_refuses_a_union_property(self) -> None:
        config = _library_config()
        location = config["schema"]["graph"]["vertex_config"]["vertices"][1]
        location["properties"].append(UNION_ZONES)

        with pytest.raises(LiftError, match=r"Location\.access_zones"):
            plan_lift(_manifest(config), LiftSpec(), aspects=["aggregate"])


def test_a_manifest_written_only_by_a_container_writer_has_origins() -> None:
    config = every_writer_config()
    (landing,) = config["ingestion_model"]["container_writers"]
    landing["aggregate"]["edges"] = [
        dict(zip(("source", "target", "relation"), DERIVED_FROM))
    ]
    config["ingestion_model"] = {"container_writers": [landing]}
    core = config["schema"]["core_schema"]
    core["vertex_config"]["vertices"] = [
        v
        for v in core["vertex_config"]["vertices"]
        if v["name"] in ("SourceRecord", "Assertion")
    ]
    core["edge_config"]["edges"] = [
        e
        for e in core["edge_config"]["edges"]
        if (e["source"], e["target"], e["relation"]) == DERIVED_FROM
    ]

    read = origins(_manifest(config))

    assert read.vertices["SourceRecord"].kind == "root"
    assert list(read.vertices["SourceRecord"].writers) == ["landing"]
    assert read.vertices["Assertion"] == VertexOrigin(
        kind="member", writers={"landing": []}, root="SourceRecord"
    )
    assert [(e.edge_id, e.kind, e.writers) for e in read.edges] == [
        (DERIVED_FROM, "member_edge", ["landing"])
    ]
