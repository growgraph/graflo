"""The provenance aspect on its own: lineage becomes expressible, nothing else moves."""

from __future__ import annotations

import copy
import re

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution, invert_ops
from graflo.architecture.evolution.aspects import LiftError, LiftSpec, plan_lift
from graflo.architecture.evolution.aspects.provenance import plan_provenance
from graflo.architecture.evolution.aspects.provenance.vocabulary import (
    ASSERTION_KEYED_BY,
    assertion_vertex,
)

PROV = "http://www.w3.org/ns/prov#"

TICKETS: dict = {
    "schema": {
        "metadata": {"name": "support", "version": "1.0.0"},
        "graph": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "Ticket",
                        "properties": [{"name": "key", "type": "STRING"}],
                        "identity": ["key"],
                    },
                    {
                        "name": "Claim",
                        "properties": [{"name": "claim_id", "type": "STRING"}],
                        "identity": ["claim_id"],
                    },
                ]
            },
            "edge_config": {"edges": []},
        },
    }
}


def _manifest(config: dict = TICKETS) -> GraphManifest:
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()
    return manifest


def test_provenance_alone_adds_the_three_types_attribution_and_generation() -> None:
    ops = plan_provenance(_manifest())
    assert [op.op for op in ops] == ["add_vertices", "add_edges"]
    core = apply_evolution(_manifest(), ops).require_schema().core_schema
    assert core.vertex_config.vertex_set == {
        "Ticket",
        "Claim",
        "SourceRecord",
        "Agent",
        "Activity",
    }
    attributed, generated = core.edge_config.edges
    assert (attributed.source, attributed.relation, attributed.target) == (
        "SourceRecord",
        "wasAttributedTo",
        "Agent",
    )
    assert [f.name for f in attributed.properties] == ["role"]
    assert (generated.source, generated.relation, generated.target) == (
        "SourceRecord",
        "wasGeneratedBy",
        "Activity",
    )


def test_a_record_names_the_one_run_behind_its_current_version() -> None:
    core = apply_evolution(_manifest(), plan_provenance(_manifest()))
    schema = core.require_schema().core_schema
    activity = schema.vertex_config["Activity"]
    assert activity.identity == ["activity_id"]
    assert activity.semantics is not None
    assert activity.semantics.iri == f"{PROV}Activity"
    iris = {
        f.name: f.semantics.iri if f.semantics else None for f in activity.properties
    }
    assert iris == {
        "activity_id": None,
        "activity_kind": None,
        "started_at": f"{PROV}startedAtTime",
        "ended_at": f"{PROV}endedAtTime",
        "model": None,
        "slice_digest": None,
    }
    (edge,) = [e for e in schema.edge_config.edges if e.relation == "wasGeneratedBy"]
    assert edge.merge == "replace"
    assert edge.semantics is not None
    assert edge.semantics.iri == f"{PROV}wasGeneratedBy"


def test_the_source_record_carries_an_address_and_a_hash_never_content() -> None:
    core = apply_evolution(_manifest(), plan_provenance(_manifest()))
    record = core.require_schema().core_schema.vertex_config["SourceRecord"]
    assert {f.name for f in record.properties} == {
        "source_record_id",
        "source_uri",
        "media_type",
        "content_hash",
        "written_at",
        "retrieved_at",
        "lake_key",
        "lake_pointer",
    }
    assert record.identity == ["source_record_id"]
    assert record.semantics is not None
    assert record.semantics.iri == f"{PROV}Entity"


def test_attach_names_the_types_that_derive_from_a_source_record() -> None:
    ops = plan_provenance(_manifest(), attach=["Claim"])
    core = apply_evolution(_manifest(), ops).require_schema().core_schema
    relations = {(e.source, e.relation, e.target) for e in core.edge_config.edges}
    assert ("Claim", "wasDerivedFrom", "SourceRecord") in relations
    assert ("Ticket", "wasDerivedFrom", "SourceRecord") not in relations


def test_the_composed_lift_with_provenance_only_reads_provenance_for() -> None:
    spec = LiftSpec(provenance_for=["Claim"])
    ops = plan_lift(_manifest(), spec, aspects=["provenance"])
    core = apply_evolution(_manifest(), ops).require_schema().core_schema
    assert "SourceRecord" in core.vertex_config.vertex_set
    assert not any(name.endswith("State") for name in core.vertex_config.vertex_set)
    relations = {(e.source, e.relation) for e in core.edge_config.edges}
    assert ("Claim", "wasDerivedFrom") in relations


def test_provenance_for_an_unknown_type_is_refused() -> None:
    with pytest.raises(LiftError, match="does not have"):
        plan_lift(
            _manifest(), LiftSpec(provenance_for=["Nope"]), aspects=["provenance"]
        )


def test_mentions_for_points_source_record_at_each_type() -> None:
    ops = plan_lift(
        _manifest(), LiftSpec(mentions_for=["Ticket"]), aspects=["provenance"]
    )
    core = apply_evolution(_manifest(), ops).require_schema().core_schema
    (edge,) = [e for e in core.edge_config.edges if e.relation == "mentions"]
    assert (edge.source, edge.target) == ("SourceRecord", "Ticket")
    assert edge.semantics is not None
    assert edge.semantics.iri == "https://schema.org/mentions"
    derived = [e for e in core.edge_config.edges if e.relation == "wasDerivedFrom"]
    # Only a statement is derived from a record here; Ticket's facts are not.
    assert [(e.source, e.target) for e in derived] == [("Assertion", "SourceRecord")]


def test_a_type_records_can_name_is_one_they_can_state_things_about() -> None:
    ops = plan_lift(
        _manifest(), LiftSpec(mentions_for=["Ticket"]), aspects=["provenance"]
    )
    core = apply_evolution(_manifest(), ops).require_schema().core_schema
    assertion = core.vertex_config["Assertion"]
    # Keyed by what it states and where, digested into its id.
    assert assertion.identity == ["assertion_id"]
    assert assertion.identity_mode == "hash"
    assert set(assertion.hash_identity_properties) == {
        "subject_type",
        "subject_key",
        "predicate",
        "value",
        "object_type",
        "span_start",
    }
    assert "record_hash" in assertion.property_names
    assert {"predicate", "value", "quote", "polarity", "modality", "basis"} <= set(
        assertion.property_names
    )
    assert {"valid_from", "valid_to", "granularity", "span_start"} <= set(
        assertion.property_names
    )
    predicate = next(f for f in assertion.properties if f.name == "predicate")
    assert predicate.semantics is not None
    assert predicate.semantics.iri == (
        "http://www.w3.org/1999/02/22-rdf-syntax-ns#predicate"
    )
    triples = {(e.source, e.relation, e.target) for e in core.edge_config.edges}
    assert {
        ("Assertion", "subject", "Ticket"),
        ("Assertion", "object", "Ticket"),
        ("Assertion", "wasGeneratedBy", "Activity"),
        ("Assertion", "wasAttributedTo", "Agent"),
    } <= triples
    # A statement names the one cast that read it last, and the one agent behind it.
    lineage = [
        e
        for e in core.edge_config.edges
        if e.source == "Assertion"
        and e.relation in ("wasGeneratedBy", "wasAttributedTo")
    ]
    assert [e.merge for e in lineage] == ["replace", "replace"]


@pytest.mark.parametrize(
    ("key", "described"),
    [
        ({"identity": ["assertion_id"]}, "keyed by ['assertion_id']"),
        ({"hash_identity_properties": list(ASSERTION_KEYED_BY)}, "in 'id', not"),
    ],
    ids=["natural", "digest-stored-elsewhere"],
)
def test_an_assertion_keyed_otherwise_is_a_conflict(
    key: dict[str, list[str]], described: str
) -> None:
    config = _manifest().to_dict()
    vertex = assertion_vertex().to_dict()
    for field in ("identity", "hash_identity_properties"):
        vertex.pop(field, None)
    vertices = config["schema"]["core_schema"]["vertex_config"]["vertices"]
    vertices.append({**vertex, **key})
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()
    with pytest.raises(LiftError, match=re.escape(described)):
        plan_lift(manifest, LiftSpec(mentions_for=["Ticket"]), aspects=["provenance"])


def test_a_second_lift_of_the_statements_is_empty() -> None:
    spec = LiftSpec(mentions_for=["Ticket"])
    lifted = apply_evolution(
        _manifest(), plan_lift(_manifest(), spec, aspects=["provenance"])
    )
    lifted.finish_init()
    assert plan_lift(lifted, spec, aspects=["provenance"]) == []


def test_no_named_type_lifts_no_statements() -> None:
    ops = plan_lift(_manifest(), LiftSpec(), aspects=["provenance"])
    core = apply_evolution(_manifest(), ops).require_schema().core_schema
    assert "Assertion" not in core.vertex_config.vertex_set


def test_mentions_for_an_unknown_type_is_refused() -> None:
    with pytest.raises(LiftError, match="mentions_for names types.*Nope"):
        plan_lift(_manifest(), LiftSpec(mentions_for=["Nope"]), aspects=["provenance"])


def test_a_type_can_be_both_derived_from_and_mentioned() -> None:
    spec = LiftSpec(provenance_for=["Ticket"], mentions_for=["Ticket"])
    ops = plan_lift(_manifest(), spec, aspects=["provenance"])
    lifted = apply_evolution(_manifest(), ops)
    triples = {
        (e.source, e.relation, e.target)
        for e in lifted.require_schema().core_schema.edge_config.edges
    }
    assert {
        ("Ticket", "wasDerivedFrom", "SourceRecord"),
        ("SourceRecord", "mentions", "Ticket"),
    } <= triples
    again = plan_lift(lifted, spec, aspects=["provenance"])
    assert again == []


def test_a_type_the_aspect_would_mint_and_that_is_keyed_otherwise_is_refused() -> None:
    config = {
        "schema": {
            "metadata": {"name": "m", "version": "1.0.0"},
            "graph": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "Agent",
                            "properties": [{"name": "id", "type": "STRING"}],
                            "identity": ["id"],
                        }
                    ]
                },
                "edge_config": {"edges": []},
            },
        }
    }
    with pytest.raises(LiftError, match=r"Agent is keyed by \['id'\]"):
        plan_provenance(_manifest(config))


def _carrying_the_vocabulary() -> GraphManifest:
    """A kit's manifest: it carries the aspect's types, extended with its own fields."""
    lifted = apply_evolution(_manifest(), plan_provenance(_manifest()))
    config = lifted.model_dump(mode="json", by_alias=True)
    for vertex in config["schema"]["core_schema"]["vertex_config"]["vertices"]:
        if vertex["name"] == "Agent":
            vertex["properties"].append({"name": "email", "type": "STRING"})
            vertex["description"] = "A person, keyed by email."
    return _manifest(config)


def test_types_that_conform_are_kept_and_nothing_is_added_twice() -> None:
    manifest = _carrying_the_vocabulary()

    ops = plan_provenance(manifest, attach=["Ticket"])

    assert [op.op for op in ops] == ["add_edges"]
    core = apply_evolution(manifest, ops).require_schema().core_schema
    assert "email" in core.vertex_config.property_names("Agent")
    assert sorted(e.edge_id for e in core.edge_config.edges) == [
        ("SourceRecord", "Activity", "wasGeneratedBy"),
        ("SourceRecord", "Agent", "wasAttributedTo"),
        ("Ticket", "SourceRecord", "wasDerivedFrom"),
    ]


def test_a_manifest_already_lifted_plans_nothing() -> None:
    assert plan_provenance(_carrying_the_vocabulary()) == []


#: A kit that declares only what it fills: no content hash, no media type, no
#: role on the attribution, no field IRI, a narrower match on its agents.
PARTIAL_KIT: dict = {
    "schema": {
        "metadata": {"name": "kit", "version": "1.0.0"},
        "graph": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "SourceRecord",
                        "semantics": {"iri": f"{PROV}Entity"},
                        "properties": [
                            {"name": "source_record_id", "type": "STRING"},
                            {"name": "source_uri", "type": "STRING"},
                            {"name": "retrieved_at", "type": "DATETIME"},
                            {"name": "repo_id", "type": "STRING"},
                        ],
                        "identity": ["source_record_id"],
                    },
                    {
                        "name": "Agent",
                        "semantics": {
                            "iri": f"{PROV}Agent",
                            "exact_match": [f"{PROV}Agent"],
                        },
                        "properties": [{"name": "agent_id", "type": "STRING"}],
                        "identity": ["agent_id"],
                    },
                ]
            },
            "edge_config": {
                "edges": [
                    {
                        "source": "SourceRecord",
                        "target": "Agent",
                        "relation": "wasAttributedTo",
                    }
                ]
            },
        },
    }
}


def test_a_kit_that_carries_part_of_the_vocabulary_gains_the_rest() -> None:
    kit = _manifest(PARTIAL_KIT)

    lifted = apply_evolution(kit, plan_provenance(kit))

    core = lifted.require_schema().core_schema
    reference = apply_evolution(_manifest(), plan_provenance(_manifest()))
    whole = reference.require_schema().core_schema
    for name in ("SourceRecord", "Agent"):
        have = {f.name: f for f in core.vertex_config.properties(name)}
        for field in whole.vertex_config.properties(name):
            assert have[field.name].type == field.type
            assert have[field.name].semantics == field.semantics
        assert core.vertex_config[name].semantics == whole.vertex_config[name].semantics
    assert "repo_id" in core.vertex_config.property_names("SourceRecord")
    assert core.vertex_config["Activity"] == whole.vertex_config["Activity"]
    edge, generated = core.edge_config.edges
    assert [f.name for f in edge.properties] == ["role"]
    assert edge.semantics == whole.edge_config.edges[0].semantics
    assert generated == whole.edge_config.edges[1]
    assert plan_provenance(lifted) == []


def test_every_contradiction_is_named_at_once() -> None:
    config = copy.deepcopy(PARTIAL_KIT)
    record = config["schema"]["graph"]["vertex_config"]["vertices"][0]
    record["semantics"] = {"iri": "https://schema.org/Message"}
    record["properties"].append({"name": "content_hash", "type": "INT"})

    with pytest.raises(LiftError) as refused:
        plan_provenance(_manifest(config))

    assert "SourceRecord is grounded as 'https://schema.org/Message'" in str(
        refused.value
    )
    assert "SourceRecord.content_hash is" in str(refused.value)


def test_an_unknown_aspect_is_refused_by_name() -> None:
    with pytest.raises(LiftError, match="no aspect named"):
        plan_lift(_manifest(), aspects=["no-such-aspect"])


def test_the_provenance_lift_inverts_back_to_the_original() -> None:
    manifest = _manifest()
    ops = plan_provenance(manifest, attach=["Claim"])
    lifted = apply_evolution(manifest, ops)
    inverses, reasons = invert_ops(ops, manifest=manifest)
    assert reasons == [], reasons
    back = apply_evolution(lifted, inverses)
    assert back.require_schema().core_schema.vertex_config.vertex_set == {
        "Ticket",
        "Claim",
    }
