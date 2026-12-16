"""The access aspect and the generic fields it rests on: reserved properties, union merge."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution, invert_ops
from graflo.architecture.evolution.aspects import (
    ASPECTS,
    DEFAULT_ASPECTS,
    LiftError,
    LiftSpec,
    plan_lift,
)
from graflo.architecture.evolution.aspects.access import ACCESS_ZONES
from graflo.architecture.query import (
    AggregateQuery,
    NeighborQuery,
    NodeQuery,
    QueryCaps,
    ReservedPropertyError,
)
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.context.element_text import iter_elements
from graflo.architecture.schema.context.instance_shape import instance_json_schema
from graflo.architecture.schema.context.type_sheet import render_type_sheet
from graflo.architecture.schema.vertex import (
    Property,
    PropertyMergeConflict,
    merge_properties,
)
from graflo.rdf import ManifestRdfDeserializer, ManifestRdfSerializer

BASE_URI = "https://example.org/support/"


def _manifest() -> GraphManifest:
    manifest = GraphManifest.model_validate(
        {
            "schema": {
                "metadata": {"name": "support", "version": "1.0.0"},
                "core_schema": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Ticket",
                                "properties": ["key", "summary"],
                                "identity": ["key"],
                            },
                            {
                                "name": "Product",
                                "properties": ["sku", "name"],
                                "identity": ["sku"],
                            },
                            {
                                "name": "Alias",
                                "properties": ["label"],
                                "identity": ["label"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {
                                "source": "Ticket",
                                "target": "Product",
                                "relation": "about",
                            }
                        ]
                    },
                },
            }
        }
    )
    manifest.finish_init()
    return manifest


def _lifted(**spec: Any) -> GraphManifest:
    manifest = _manifest()
    ops = plan_lift(manifest, LiftSpec(**spec), aspects=["access"])
    lifted = apply_evolution(manifest, ops)
    lifted.finish_init()
    return lifted


def _property(manifest: GraphManifest, vertex: str, name: str) -> Property:
    schema = manifest.require_schema()
    return next(
        f for f in schema.core_schema.vertex_config.properties(vertex) if f.name == name
    )


# -- the aspect ------------------------------------------------------------------


def test_access_is_registered_and_not_lifted_by_default() -> None:
    assert ASPECTS["access"].needs_spec
    assert "access" not in DEFAULT_ASPECTS


def test_the_lift_adds_a_reserved_label_with_its_merge_mode() -> None:
    lifted = _lifted(
        access_for={"Ticket": "replace", "Alias": "union"},
        access_edges={"about": "replace"},
    )

    ticket = _property(lifted, "Ticket", ACCESS_ZONES)
    alias = _property(lifted, "Alias", ACCESS_ZONES)
    edge = next(iter(lifted.require_schema().core_schema.edge_config.values()))
    edge_zones = next(f for f in edge.properties if f.name == ACCESS_ZONES)

    assert ticket.reserved and ticket.merge == "replace"
    assert alias.reserved and alias.merge == "union"
    assert edge_zones.reserved and edge_zones.merge == "replace"
    assert str(ticket.type) == "LIST" and str(ticket.item_type) == "INT"


def test_an_edge_relation_takes_the_merge_mode_it_names() -> None:
    lifted = _lifted(access_for={"Ticket": "replace"}, access_edges={"about": "union"})

    edge = next(iter(lifted.require_schema().core_schema.edge_config.values()))
    edge_zones = next(f for f in edge.properties if f.name == ACCESS_ZONES)

    assert edge_zones.reserved and edge_zones.merge == "union"


def test_access_edges_is_a_map_of_merge_modes() -> None:
    with pytest.raises(ValidationError):
        LiftSpec(access_edges=["about"])  # ty: ignore[invalid-argument-type]


def test_the_lift_inverts_back_to_the_original() -> None:
    manifest = _manifest()
    ops = plan_lift(
        manifest, LiftSpec(access_for={"Ticket": "replace"}), aspects=["access"]
    )
    inverses, reasons = invert_ops(ops, manifest=manifest)
    assert reasons == [], reasons

    restored = apply_evolution(apply_evolution(manifest, ops), inverses)

    def core(m: GraphManifest) -> dict:
        return m.require_schema().core_schema.to_minimal_canonical_dict()

    assert core(restored) == core(manifest)


def test_access_labels_the_types_provenance_mints_in_the_same_lift() -> None:
    manifest = _manifest()
    ops = plan_lift(
        manifest,
        LiftSpec(
            provenance_for=["Ticket"],
            access_for={"SourceRecord": "replace"},
            access_edges={"wasDerivedFrom": "union"},
        ),
        aspects=["provenance", "access"],
    )
    lifted = apply_evolution(manifest, ops)
    lifted.finish_init()

    assert _property(lifted, "SourceRecord", ACCESS_ZONES).merge == "replace"
    assert _property(lifted, "Agent", ACCESS_ZONES).merge == "replace"
    derived = next(
        edge
        for edge in lifted.require_schema().core_schema.edge_config.values()
        if edge.relation == "wasDerivedFrom"
    )
    assert next(f for f in derived.properties if f.name == ACCESS_ZONES).merge == (
        "union"
    )


def test_union_is_refused_on_a_type_that_is_not_identity_only() -> None:
    with pytest.raises(LiftError, match=r"not identity-only: \['Product'\]"):
        plan_lift(
            _manifest(), LiftSpec(access_for={"Product": "union"}), aspects=["access"]
        )


def test_naming_the_aspect_labels_every_type_and_edge() -> None:
    lifted = _lifted()

    core = lifted.require_schema().core_schema
    for name in core.vertex_config.vertex_set:
        zones = _property(lifted, name, ACCESS_ZONES)
        assert zones.reserved and zones.merge == "replace"
    for edge in core.edge_config.values():
        zones = next(f for f in edge.properties if f.name == ACCESS_ZONES)
        assert zones.reserved and zones.merge == "replace"


def test_an_edge_with_no_relation_is_labelled() -> None:
    manifest = _manifest()
    data = manifest.model_dump(by_alias=True, exclude_none=True)
    data["schema"]["core_schema"]["edge_config"]["edges"].append(
        {"source": "Product", "target": "Ticket"}
    )
    manifest = GraphManifest.model_validate(data)
    manifest.finish_init()

    lifted = apply_evolution(
        manifest, plan_lift(manifest, LiftSpec(), aspects=["access"])
    )
    lifted.finish_init()

    bare = lifted.require_schema().core_schema.edge_config.edge_for(
        ("Product", "Ticket", None)
    )
    assert any(f.name == ACCESS_ZONES and f.reserved for f in bare.properties)


def test_a_lift_onto_a_backend_without_list_properties_is_refused() -> None:
    manifest = _manifest()
    data = manifest.model_dump(by_alias=True, exclude_none=True)
    data["schema"]["db_profile"] = {"db_flavor": "nebula"}
    manifest = GraphManifest.model_validate(data)
    manifest.finish_init()

    with pytest.raises(OpRefusal, match="cannot be stored as a property on backend"):
        plan_lift(manifest, LiftSpec(), aspects=["access"])


def test_a_relift_keeps_the_merge_mode_a_type_already_declares() -> None:
    lifted = _lifted(access_for={"Alias": "union"})

    assert plan_lift(lifted, LiftSpec(), aspects=["access"]) == []


@pytest.mark.parametrize(
    ("spec", "message"),
    [
        ({"access_for": {"Nope": "replace"}}, "lacks"),
        ({"access_edges": {"nope": "replace"}}, "lacks"),
    ],
)
def test_the_lift_refuses_what_it_cannot_plan(spec: dict, message: str) -> None:
    with pytest.raises(LiftError, match=message):
        plan_lift(_manifest(), LiftSpec(**spec), aspects=["access"])


def test_a_second_lift_adds_nothing() -> None:
    lifted = _lifted(
        access_for={"Ticket": "replace"}, access_edges={"about": "replace"}
    )

    assert (
        plan_lift(
            lifted,
            LiftSpec(
                access_for={"Ticket": "replace"}, access_edges={"about": "replace"}
            ),
            aspects=["access"],
        )
        == []
    )


def test_zones_declared_with_another_merge_mode_are_refused() -> None:
    lifted = _lifted()

    with pytest.raises(LiftError, match="merges by 'replace', not 'union'"):
        plan_lift(lifted, LiftSpec(access_for={"Alias": "union"}), aspects=["access"])


# -- reserved properties stay out of what a model sees ------------------------------


def test_a_reserved_field_is_left_out_of_every_model_facing_view() -> None:
    schema = _lifted(
        access_for={"Ticket": "replace"}, access_edges={"about": "replace"}
    ).require_schema()

    assert ACCESS_ZONES not in render_type_sheet(schema)
    assert ACCESS_ZONES not in str(instance_json_schema(schema))
    assert all(ACCESS_ZONES not in element.text for element in iter_elements(schema))
    assert schema.reserved_properties() == {ACCESS_ZONES}


# -- reserved properties cannot be queried ------------------------------------------


@pytest.mark.parametrize(
    "query",
    [
        NodeQuery(vertex_type="Ticket", projection=[ACCESS_ZONES]),
        NodeQuery(
            vertex_type="Ticket",
            filters={"property": ACCESS_ZONES, "cmp_operator": "==", "value": 1},
        ),
        NeighborQuery(
            vertex_type="Ticket",
            key="SUP-1",
            filters={"property": ACCESS_ZONES, "cmp_operator": "==", "value": 1},
        ),
        AggregateQuery(vertex_type="Ticket", group_by=ACCESS_ZONES),
    ],
)
def test_a_query_naming_a_reserved_field_is_refused(query) -> None:
    with pytest.raises(ReservedPropertyError) as raised:
        query.refuse_reserved({ACCESS_ZONES})

    assert ACCESS_ZONES not in str(raised.value)


def test_a_query_naming_other_fields_passes() -> None:
    NodeQuery(vertex_type="Ticket", projection=["key"]).refuse_reserved({ACCESS_ZONES})


def test_an_omitted_projection_is_narrowed_to_the_allow_list() -> None:
    narrowed = NodeQuery(vertex_type="Ticket").narrowed(
        QueryCaps(projection_allow_list=["key"])
    )

    assert narrowed.projection == ["key"]


# -- the generic field flags -------------------------------------------------------


def test_union_needs_a_list_field() -> None:
    with pytest.raises(ValueError, match="needs type LIST"):
        Property(name="x", type="INT", merge="union")


def test_default_flags_are_left_out_of_a_dump() -> None:
    assert Property(name="tags").to_dict() == {"name": "tags"}
    dumped = Property(
        name="z", type="LIST", item_type="INT", reserved=True, merge="union"
    ).to_dict()
    assert dumped["reserved"] is True and dumped["merge"] == "union"


def test_a_fold_refuses_a_reserved_field_meeting_a_readable_one() -> None:
    with pytest.raises(PropertyMergeConflict, match="reserved"):
        merge_properties(
            Property(name="z", type="LIST", item_type="INT", reserved=True),
            Property(name="z", type="LIST", item_type="INT"),
            owner="vertex 'Ticket'",
        )


def test_the_flags_round_trip_through_rdf() -> None:
    lifted = _lifted(access_for={"Alias": "union"})

    turtle = ManifestRdfSerializer(include_ontology=False).to_turtle(lifted, BASE_URI)
    restored = ManifestRdfDeserializer().from_turtle(turtle, BASE_URI.rstrip("/"))
    restored.finish_init()
    zones = _property(restored, "Alias", ACCESS_ZONES)

    assert zones.reserved and zones.merge == "union"
