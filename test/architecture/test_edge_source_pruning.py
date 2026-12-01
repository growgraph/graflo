"""Removing an edge takes the resources and requests that existed only for it.

One master: an entity resource per class (``persons``, ``companies``,
``papers``) and a link resource per edge (``works_at_links``,
``authored_links``), each read by its own table connector; the two link
connectors share one connection proxy. ``person_links`` is fed by one
enumerated connector whose value picks the relation.
"""

from __future__ import annotations

import logging
from typing import Any

import pytest

from graflo.architecture.contract.bindings import APIConnector
from graflo.architecture.contract.bindings.connectors import TemplateValue
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    EdgeSelector,
    ManifestOp,
    ProjectManifestOp,
    RemoveEdgesOp,
    RemoveVerticesOp,
    apply_evolution,
)
from graflo.architecture.evolution.autogenerate import diff_manifests_verified
from graflo.migrate.io import manifest_hash

EDGES = [
    ("person", "company", "works_at"),
    ("person", "paper", "authored"),
    ("person", "person", "knows"),
    ("person", "person", "mentors"),
]
ENTITIES = {"persons": "person", "companies": "company", "papers": "paper"}


def _link(source: str, target: str, relation: str, **vertex: Any) -> list[dict]:
    return [
        {"vertex": source, **vertex},
        {"vertex": target, **vertex},
        {"edge": {"from": source, "to": target, "relation": relation}},
    ]


def _master(
    *,
    bound_by: str = "resource_name",
    entities: tuple[str, ...] = tuple(ENTITIES),
    link_vertex: dict[str, Any] | None = None,
    rel_values: list[str] | None = None,
    relation_map: dict[str, str] | None = None,
) -> GraphManifest:
    extra = link_vertex or {}
    resources: dict[str, list[dict]] = {
        name: [{"vertex": ENTITIES[name]}] for name in entities
    }
    resources["works_at_links"] = _link("person", "company", "works_at", **extra)
    resources["authored_links"] = _link("person", "paper", "authored", **extra)
    edge: dict[str, Any] = {"from": "person", "to": "person", "relation_field": "rel"}
    if relation_map is not None:
        edge.update(relation_map=relation_map, relation_map_only=True)
    resources["person_links"] = [
        {"vertex": "person", "from": {"id": "src"}},
        {"vertex": "person", "from": {"id": "dst"}},
        {"edge": edge},
    ]
    tables = [name for name in resources if name != "person_links"]
    connectors: list[dict[str, Any]] = [
        {"name": f"{name}_table", "table_name": name} for name in tables
    ]
    # Without values the relation comes from each row's own `rel`.
    links_api: dict[str, Any] = {"name": "links_api", "path": "/links"}
    if rel_values is not None:
        links_api.update(path="/links/{rel}", values={"rel": rel_values})
    connectors.append(links_api)
    owners = {f"{name}_table": name for name in tables} | {"links_api": "person_links"}
    rows: list[dict[str, str]] = []
    for connector in connectors:
        if bound_by == "resource_name":
            connector["resource_name"] = owners[connector["name"]]
        else:
            rows.append(
                {"resource": owners[connector["name"]], "connector": connector["name"]}
            )
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "people", "version": "1.0.0"},
                "core_schema": {
                    "vertex_config": {
                        "vertices": [
                            {"name": name, "properties": ["id"], "identity": ["id"]}
                            for name in ("person", "company", "paper")
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {"source": s, "target": t, "relation": r}
                            for s, t, r in EDGES
                        ]
                    },
                },
            },
            "ingestion_model": {
                "resources": [
                    {"name": name, "pipeline": pipeline}
                    for name, pipeline in resources.items()
                ]
            },
            "bindings": {
                "connectors": connectors,
                "resource_connector": rows,
                "connector_connection": [
                    {
                        "connector": c["name"],
                        "conn_proxy": "main_db"
                        if owners[c["name"]] in ENTITIES
                        else "links_db",
                    }
                    for c in connectors
                ],
            },
        }
    )
    manifest.finish_init()
    return manifest


def _resources(manifest: GraphManifest) -> set[str]:
    return {r.name for r in manifest.require_ingestion_model().resources}


def _connectors(manifest: GraphManifest) -> set[str]:
    bindings = manifest.bindings
    assert bindings is not None
    return {c.name or "" for c in bindings.connectors}


def _proxies(manifest: GraphManifest) -> set[str]:
    bindings = manifest.bindings
    assert bindings is not None
    return {row.conn_proxy for row in bindings.connector_connection_bindings}


def _rel_values(manifest: GraphManifest) -> list[TemplateValue] | None:
    bindings = manifest.bindings
    assert bindings is not None
    (connector,) = [c for c in bindings.connectors if c.name == "links_api"]
    assert isinstance(connector, APIConnector)
    return None if connector.values is None else list(connector.values["rel"])


def _apply(manifest: GraphManifest, op: ManifestOp) -> GraphManifest:
    return apply_evolution(manifest, [op], bump_version=False)


AUTHORED = EdgeSelector(source="person", target="paper", relation="authored")
WORKS_AT = EdgeSelector(source="person", target="company", relation="works_at")
KNOWS = EdgeSelector(source="person", target="person", relation="knows")

#: Every removal that takes ``authored`` and keeps ``person``.
TAKES_AUTHORED: dict[str, ManifestOp] = {
    "project": ProjectManifestOp(keep_edges=[WORKS_AT, KNOWS]),
    "relation": RemoveEdgesOp(relations=["authored"]),
    "triple": RemoveEdgesOp(edges=[AUTHORED]),
    "vertex": RemoveVerticesOp(names=["paper"]),
}


# -- a link resource goes with its edge ----------------------------------------


@pytest.mark.parametrize("bound_by", ["resource_name", "resource_connector"])
@pytest.mark.parametrize("op", sorted(TAKES_AUTHORED))
def test_a_link_resource_goes_with_its_edge(op, bound_by) -> None:
    out = _apply(_master(bound_by=bound_by), TAKES_AUTHORED[op])

    assert "authored_links" not in _resources(out)
    assert "authored_links_table" not in _connectors(out)
    # `works_at_links` still writes its edge and keeps the shared proxy.
    assert "works_at_links_table" in _connectors(out)
    assert "links_db" in _proxies(out)


def test_a_projection_keeps_only_the_sources_of_what_it_keeps() -> None:
    out = _apply(
        _master(rel_values=["knows"]),
        ProjectManifestOp(keep_vertices=["person", "company"], keep_edges=[KNOWS]),
    )

    assert _resources(out) == {"persons", "person_links"}
    assert _connectors(out) == {"persons_table", "links_api"}


def test_a_projection_names_no_link_resource_it_dropped(caplog) -> None:
    with caplog.at_level(logging.WARNING):
        out = _apply(_master(), TAKES_AUTHORED["project"])

    assert "authored_links" not in _resources(out)
    assert not [r for r in caplog.records if "authored_links" in r.getMessage()]


# -- a class with no entity resource keeps its link resource -------------------


@pytest.mark.parametrize("op", sorted(TAKES_AUTHORED))
def test_a_link_resource_without_an_entity_cover_stays_trimmed(op) -> None:
    # `persons` is gone: `works_at_links` also writes `person`, but only the
    # persons who work somewhere, so it covers nothing.
    out = _apply(_master(entities=("companies", "papers")), TAKES_AUTHORED[op])

    assert "authored_links" in _resources(out)
    assert "authored_links_table" in _connectors(out)


def test_a_projection_names_the_link_resource_it_kept(caplog) -> None:
    with caplog.at_level(logging.WARNING):
        _apply(_master(entities=("companies", "papers")), TAKES_AUTHORED["project"])

    (record,) = [r for r in caplog.records if "trimmed" in r.getMessage()]
    assert "authored_links" in record.getMessage()


def test_endpoints_only_looked_up_need_no_cover() -> None:
    out = _apply(
        _master(entities=(), link_vertex={"lookup_only": True}),
        TAKES_AUTHORED["relation"],
    )

    assert "authored_links" not in _resources(out)


# -- an enumerated value goes with the relation it picks -----------------------


@pytest.mark.parametrize("bound_by", ["resource_name", "resource_connector"])
def test_a_value_goes_with_the_relation_it_picks(bound_by) -> None:
    master = _master(bound_by=bound_by, rel_values=["knows", "mentors"])

    out = _apply(master, RemoveEdgesOp(relations=["mentors"]))

    assert _rel_values(out) == ["knows"]
    assert "person_links" in _resources(out)


def test_a_value_is_read_through_the_relation_map() -> None:
    master = _master(rel_values=["k", "m"], relation_map={"k": "knows", "m": "mentors"})

    out = _apply(master, RemoveEdgesOp(relations=["mentors"]))

    assert _rel_values(out) == ["k"]


def test_a_value_the_map_skips_reaches_no_edge_and_stays() -> None:
    master = _master(rel_values=["knows", "other"], relation_map={"knows": "knows"})

    out = _apply(master, RemoveEdgesOp(relations=["mentors"]))

    # `other` writes no edge and only `person`, so the removal changes nothing.
    assert _rel_values(out) == ["knows", "other"]


def test_a_relation_no_constant_fixes_keeps_the_connector() -> None:
    out = _apply(_master(), RemoveEdgesOp(relations=["mentors"]))

    assert "links_api" in _connectors(out)
    assert "person_links" in _resources(out)


def test_a_value_without_an_entity_cover_stays() -> None:
    master = _master(entities=("companies", "papers"), rel_values=["knows", "mentors"])

    out = _apply(master, RemoveEdgesOp(relations=["mentors"]))

    # The `knows` rows hold only the persons who know someone.
    assert _rel_values(out) == ["knows", "mentors"]


# -- the differ replays each removal -------------------------------------------


@pytest.mark.parametrize(
    "op",
    [*TAKES_AUTHORED.values(), RemoveEdgesOp(relations=["mentors"])],
    ids=[*TAKES_AUTHORED, "value"],
)
def test_a_diff_to_the_removal_replays(op) -> None:
    master = _master(rel_values=["knows", "mentors"])
    target = _apply(master, op)

    ops, warnings = diff_manifests_verified(master, target)

    assert warnings == []
    replayed = apply_evolution(master, ops, bump_version=False)
    assert manifest_hash(replayed) == manifest_hash(target)
