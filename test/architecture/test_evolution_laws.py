"""Algebraic laws of the contract operations, checked over generated inputs.

The example-based suites pin each law on one hand-built manifest per op. That
shows a law *can* hold; it does not show the law. Here the manifests and the ops
are generated from a small closed vocabulary, so a law is exercised against
every shape that vocabulary can express -- including the ones nobody thought to
write down, which is where a law that is only nearly true gives way.

Each law is stated as it is meant, not as it is known to pass. A law that does
not hold yet is marked ``xfail(strict=True)`` with the mechanism that breaks it,
on the smallest case that shows it: the suite stays green, and turns red the
moment the case holds, so the marker cannot outlive the defect it records. A
per-kind law checks a marked kind's pinned case before drawing; a law over
several manifests is drawn in the :data:`SCOPES` it holds in, and names the
pinned cases that keep it out of the others.

A refusal is a result, not a failure: an op that does not apply raises
``ValueError``, and the laws are stated over outcomes (a manifest, or a
refusal). Anything else escaping a handler is a crash and fails the test.

The per-op laws are parametrized by op kind, so one kind breaking a law does not
hide another behind it.
"""

from __future__ import annotations

import json
import re
import tempfile
from collections.abc import Collection
from typing import Any, Literal, NamedTuple

import pytest
from hypothesis import HealthCheck, Phase, assume, event, given, reject, settings
from hypothesis import strategies as st
from hypothesis.control import currently_in_test_context
from hypothesis.errors import UnsatisfiedAssumption
from hypothesis.stateful import (
    RuleBasedStateMachine,
    initialize,
    invariant,
    precondition,
    rule,
)

from graflo.architecture.contract.aggregate_inference import declared_choices
from graflo.architecture.contract.bindings import FileConnector
from graflo.architecture.contract.ingestion.steps.models import DescendActorConfig
from graflo.architecture.contract.ingestion.steps.ref import iter_edge_steps
from graflo.architecture.contract.ingestion.writes import vertex_writes
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import footprint
from graflo.architecture.evolution.apply import apply_evolution, apply_part
from graflo.architecture.evolution.aspects import LiftError
from graflo.architecture.evolution.aspects.aggregate import plan_aggregate
from graflo.architecture.evolution.autogenerate import (
    RenameHints,
    diff_manifests,
    diff_manifests_verified,
)
from graflo.architecture.evolution.canonicalize import canonical_payload
from graflo.architecture.evolution.codec import op_from_dict, op_to_dict, ops_to_dicts
from graflo.architecture.evolution.commit import (
    Commit,
    CommitError,
    RecipeRef,
    build_commit,
    build_multi_parent_commit,
    build_revert_commit,
    build_root_commit,
)
from graflo.architecture.evolution.footprint import (
    Slot,
    covers,
    depends_on,
    op_reads,
    op_slots,
    ops_independent,
    relation_aliases,
)
from graflo.architecture.evolution.hashing import manifest_hash, stable_hash
from graflo.architecture.evolution.history import (
    FileCommitStore,
    History,
    checkout,
    checkout_parent,
    verify_history,
)
from graflo.architecture.evolution.inverse import IRREVERSIBLE, invert_op, invert_ops
from graflo.architecture.evolution.laws.resources import RESOURCE_ORDER
from graflo.architecture.evolution.merge import merge_manifests
from graflo.architecture.evolution.merge3 import (
    ConflictResolution,
    MergeError,
    MergeRecipe,
    build_recipe,
    find_merge_base,
    merge_three_way,
    re_merge,
    split_by_slot,
    take_left,
    take_right,
)
from graflo.architecture.evolution.ops import (
    AddEdgesOp,
    AddVertexPropertiesOp,
    ManifestOp,
    MergeManifestsOp,
    RenameVertexPropertiesOp,
    SetMaintainedOp,
)
from graflo.architecture.evolution.slot_projection import (
    changes_outside,
    slot_contents,
)
from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.refusal import OpRefusal, Refusal
from test.hypothesis_budget import examples

#: Property laws run for seconds each: started first under xdist.
pytestmark = pytest.mark.heavy

# Derandomized and database-free: a law suite that passes or fails depending on
# the seed is a flaky test, not a law.
LAWS = settings(
    max_examples=examples(200),
    deadline=None,
    derandomize=True,
    database=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much],
)
#: One run per op kind: reduced profiles draw few examples of each, since
#: every kind is its own parameter.
PER_KIND = settings(LAWS, max_examples=examples(60, reduced=5))

#: Where a generated manifest may reach: the plain schema (types, properties,
#: edges, hierarchies), and the widenings on top of it -- lookup keys, indexes,
#: semantics and declared inverses (``extras``), and an ingestion block with its
#: bindings (``blocks``). A law over several manifests names the scopes it is
#: checked in; a scope it does not hold in is left out with the pinned cases
#: that show why, and comes back once those hold.
SCOPES: dict[str, dict[str, bool]] = {
    "schema": {"blocks": False, "extras": False},
    "keys": {"blocks": False, "extras": True},
    "ingestion": {"blocks": True, "extras": False},
    "all": {"blocks": True, "extras": True},
}

# The closed vocabulary. No two names share a canonical key, so a collision in a
# generated manifest is always one the generator intended.
VERTEX_POOL = ["person", "company", "city", "order"]
FIELD_POOL = ["name", "email", "since"]
RELATION_POOL = ["knows", "employs", "ships"]
EDGE_FIELD_POOL = ["weight", "note"]
#: The partner a pairable relation is declared inverse to.
INVERSE_OF = {"knows": "known_by", "employs": "employed_by"}
RESOURCE_POOL = ["intake", "feed", "dump", "audit", "replay"]
FLAVOR_POOL = ["arango", "neo4j", "tigergraph"]
IRI_POOL = ["https://example.org/a", "https://example.org/b"]
#: The one registry transform; a step references it by name.
TAG = {
    "name": "tag",
    "function": "tagged_key",
    "params": {"tag": "a"},
    "input": ["id"],
    "output": ["name"],
}
#: An inline transform step, which no registry entry backs.
RENAME_STEP = {"transform": {"rename": {"mail": "email"}}}

#: Every op kind the generator can draw: every op of the vocabulary, some in
#: two forms. A ``:variant`` names a form that addresses or does something
#: different from the bare kind, so it has a footprint, an inverse or a set of
#: refusals of its own -- ``remove_edges`` by relation or by triple,
#: ``add_inverse_edges`` for named relations or for every declared pair, a
#: ``canonicalize`` that only renames or one that merges.
KINDS = [
    "add_vertices",
    "remove_vertices",
    "rename_vertices",
    "add_vertex_properties",
    "remove_vertex_properties",
    "rename_vertex_properties",
    "change_property_types",
    "set_vertex_descriptions",
    "set_vertex_subclass_of",
    "add_edges",
    "remove_edges:relation",
    "remove_edges:triple",
    "retarget_edges",
    "rename_relations",
    "set_edge_descriptions",
    "set_edge_subproperty_of",
    "add_edge_properties",
    "remove_edge_properties",
    "add_edge_properties:edge",
    "remove_edge_properties:edge",
    "rename_edge_properties:edge",
    "change_property_types:edge",
    # ingestion
    "add_resources",
    "remove_resources",
    "replace_resources",
    "rename_resources",
    "reorder_resources",
    "add_resource_transforms",
    "ensure_extracted_properties",
    "set_inverse_emission",
    # identities and indexes
    "replace_identity",
    "add_secondary_identities",
    "remove_secondary_identities",
    "replace_edge_identities",
    "add_vertex_indexes",
    "remove_vertex_indexes",
    "add_edge_indexes",
    "remove_edge_indexes",
    # declared inverses
    "declare_edge_inverses",
    "retract_edge_inverses",
    "add_inverse_edges:named",
    "add_inverse_edges:all",
    "set_native_inverses",
    "set_edge_directed",
    # semantics, profile, bindings
    "set_vertex_semantics",
    "set_edge_semantics",
    "set_property_semantics",
    "set_property_semantics:edge",
    "set_property_descriptions",
    "set_property_descriptions:edge",
    "set_bindings",
    "set_db_profile",
    "sanitize",
    # aggregates
    "set_maintained",
    "set_type_marks",
    "set_resource_aggregates",
    "set_container_writers",
    # whole structure
    "canonicalize",
    "canonicalize:merge",
    "merge_vertices",
    "merge_edges",
    "project_manifest",
    "merge_manifests",
]


def _base(kind: str) -> str:
    return kind.partition(":")[0]


#: Kinds ``apply`` refuses whatever the manifest: a law about what an applied op
#: does has nothing to check for them, so each such law states the refusal
#: instead (:func:`test_a_binary_op_is_refused_where_ops_apply`).
REFUSED_BY_APPLY = {
    "merge_manifests": (
        "binary: apply refuses it as invalid-op, merge_manifests(left, right, op) "
        "is its only entry point"
    ),
}

#: Kinds no inverse is ever offered for, so the inverse law has nothing to say
#: about them: the ops declared irreversible, and a ``canonicalize`` that merges,
#: which discards where each member of a group came from.
WITHOUT_INVERSE = {
    kind: IRREVERSIBLE[_base(kind)] for kind in KINDS if _base(kind) in IRREVERSIBLE
} | {"canonicalize:merge": "a merging canonicalize discards each member's origin"}

APPLIED_KINDS = [kind for kind in KINDS if kind not in REFUSED_BY_APPLY]
REVERSIBLE_KINDS = [kind for kind in KINDS if kind not in WITHOUT_INVERSE]


# ── generators ──────────────────────────────────────────────────────────────


def _subset(pool: list[str]) -> st.SearchStrategy[list[str]]:
    return st.lists(st.sampled_from(pool), unique=True)


Triple = tuple[str, str, str]


def _selector(edge: Triple) -> dict[str, str]:
    return {"source": edge[0], "target": edge[1], "relation": edge[2]}


@st.composite
def _vertices(draw: st.DrawFn, name: str, extras: bool) -> dict[str, Any]:
    """One vertex type; with *extras*, sometimes grounded, a unit, a property's
    description, or a lookup key."""
    fields = ["id", *draw(_subset(FIELD_POOL))]
    properties: list[dict[str, Any]] = [{"name": f} for f in fields]
    vertex: dict[str, Any] = {
        "name": name,
        "properties": properties,
        "identity": ["id"],
    }
    if not extras:
        return vertex
    for prop in properties:
        if prop["name"] == "since" and draw(st.booleans()):
            prop["semantics"] = {"unit": "a"}
        if prop["name"] != "id" and draw(st.integers(0, 3)) == 0:
            prop["description"] = draw(st.sampled_from(["a", "b"]))
    if draw(st.booleans()):
        vertex["semantics"] = {"iri": draw(st.sampled_from(IRI_POOL))}
    if "email" in fields and draw(st.booleans()):
        vertex["secondary_identities"] = [
            {"name": "email_key", "properties": ["email"]}
        ]
    return vertex


@st.composite
def _profiles(
    draw: st.DrawFn,
    fields: dict[str, list[str]],
    edge_properties: dict[Triple, list[str]],
    native: list[str],
    flavor: str | None = None,
) -> dict[str, Any]:
    """A database profile: a flavor, and sometimes indexes, stored property
    names, defaults and native inverses."""
    flavor = flavor or draw(st.sampled_from(FLAVOR_POOL))
    profile: dict[str, Any] = {"db_flavor": flavor}
    indexable = [(v, f) for v, names in fields.items() for f in names if f != "id"]
    if indexable and draw(st.booleans()):
        vertex, field = draw(st.sampled_from(indexable))
        profile["vertex_indexes"] = {vertex: [{"properties": [field]}]}
    if indexable and draw(st.booleans()):
        vertex, field = draw(st.sampled_from(indexable))
        profile["vertex_property_names"] = {vertex: {field: f"{field}_attr"}}
    defaults: dict[str, Any] = {}
    if indexable and draw(st.booleans()):
        vertex, field = draw(st.sampled_from(indexable))
        defaults["vertices"] = {vertex: {field: "x"}}
    weighted = [(e, f) for e, names in edge_properties.items() for f in names]
    if weighted and draw(st.booleans()):
        edge, field = draw(st.sampled_from(weighted))
        profile["edge_specs"] = [
            {**_selector(edge), "indexes": [{"properties": [field]}]}
        ]
    if weighted and draw(st.booleans()):
        edge, field = draw(st.sampled_from(weighted))
        defaults["edges"] = [{**_selector(edge), "values": {field: "x"}}]
    if defaults:
        profile["default_property_values"] = defaults
    if flavor == "tigergraph" and native and draw(st.booleans()):
        profile["native_inverses"] = [draw(st.sampled_from(native))]
    return profile


@st.composite
def _pipelines(
    draw: st.DrawFn,
    vertices: list[str],
    edges: list[Triple],
    emitting: set[str],
    tagged: bool,
    fields: dict[str, list[str]],
    edge_properties: dict[Triple, list[str]],
    keys: dict[str, str],
) -> list[dict[str, Any]]:
    """A small pipeline over *vertices* and the *edges* between what it produces.

    Vertex steps, sometimes projecting, mapping document keys onto *fields* or
    found by a lookup key from *keys*; sometimes a router, bounded or open to
    every declared class; the registry transform; edge steps, sometimes with
    properties from *edge_properties*, a relation read through a map, an endpoint
    selector, or mirrored into an inverse where *emitting* has one, or one
    step holding its edges as links; and a
    nested level -- so every place a step names a class, a field, a relation
    or a key has one to meet.
    """
    produced = draw(
        st.lists(st.sampled_from(vertices), unique=True, min_size=1, max_size=2)
    )

    def mapped(vertex: str) -> dict[str, str]:
        field = draw(st.sampled_from(fields[vertex]))
        return {field: f"{field}_in"}

    # A resource finds a class by one key at every step that produces it.
    findable = [v for v in produced if v in keys]
    found = draw(_subset(findable)) if findable else []

    steps: list[dict[str, Any]] = []
    for vertex in produced:
        step: dict[str, Any] = {"vertex": vertex}
        if draw(st.booleans()):
            step["keep_properties"] = ["id"]
        if draw(st.booleans()):
            step["from"] = mapped(vertex)
        if vertex in found:
            step["find"] = keys[vertex]
        steps.append(step)
    if draw(st.booleans()):
        router: dict[str, Any] = {"type_field": "kind", "role": "routed"}
        if draw(st.booleans()):
            router["vertex_types"] = produced
            router["extraction_scope"] = "mapped_only"
        if draw(st.booleans()):
            router["type_map"] = {"K": draw(st.sampled_from(produced))}
        if draw(st.booleans()):
            vertex = draw(st.sampled_from(produced))
            router["vertex_from_map"] = {vertex: mapped(vertex)}
        if found:
            router["find"] = {vertex: keys[vertex] for vertex in found}
        steps.append({"vertex_router": router})
    if tagged and draw(st.booleans()):
        steps.append({"transform": {"call": {"use": TAG["name"]}}})
    reachable = [e for e in edges if e[0] in produced and e[1] in produced]
    if reachable:
        # One step may spell its edges as links, which carry no properties
        # and no relation map.
        linked = draw(st.booleans())
        drawn: list[dict[str, Any]] = []
        for source, target, relation in draw(
            st.lists(st.sampled_from(reachable), unique=True, max_size=2)
        ):
            edge: dict[str, Any] = {"from": source, "to": target, "relation": relation}
            if relation in emitting and draw(st.booleans()):
                edge["emit_inverse"] = True
            elif not linked and draw(st.booleans()):
                del edge["relation"]
                edge["relation_field"] = "rel"
                edge["relation_map"] = {"R": relation}
            fields_on = edge_properties[(source, target, relation)]
            if not linked and fields_on and draw(st.booleans()):
                edge["properties"] = [draw(st.sampled_from(fields_on))]
            if source in keys and draw(st.booleans()):
                edge["source_match"] = (
                    {source: keys[source]} if draw(st.booleans()) else keys[source]
                )
            drawn.append(edge)
        if linked and drawn:
            steps.append({"edge": {"links": drawn}})
        else:
            steps += [{"edge": edge} for edge in drawn]
    if draw(st.booleans()):
        nested: dict[str, Any] = {"vertex": draw(st.sampled_from(vertices))}
        if nested["vertex"] in found:
            nested["find"] = keys[nested["vertex"]]
        steps.append({"descend": {"key": "items", "pipeline": [nested]}})
    return steps


def _bindings(resources: list[str]) -> dict[str, Any]:
    """A bindings block wiring each of *resources* to a file connector of its own."""
    return {
        "connectors": [
            FileConnector(
                name=f"{name}_files", regex=f"{name}.*", resource_name=name
            ).to_dict(skip_defaults=False)
            for name in resources
        ],
        "resource_connector": [
            {"resource": name, "connector": f"{name}_files"} for name in resources
        ],
    }


def _emitting(edges: list[Triple], pairs: dict[str, str]) -> set[str]:
    """Relations an edge step can mirror: paired, with the inverse edge declared."""
    present = set(edges)
    return {
        relation
        for source, target, relation in edges
        if relation in pairs and (target, source, pairs[relation]) in present
    }


#: What a manifest must carry for an op kind to apply: ``native``, a declared
#: pair with no stored inverse edges on a TigerGraph profile; ``emission``, a
#: materialized pair and an ingestion block.
Need = Literal["native", "emission", "maintained"]

#: The kinds whose laws draw their manifest with a :data:`Need`. Left to chance,
#: their preconditions meet in so few manifests that a per-kind law spends its
#: budget rejecting draws, and can find none at all.
NEEDS: dict[str, Need] = {
    "set_native_inverses": "native",
    "set_inverse_emission": "emission",
    # They edit a maintained manifest and refuse on a plain one.
    "set_type_marks": "maintained",
    "set_resource_aggregates": "maintained",
    "set_container_writers": "maintained",
}


@st.composite
def _manifests(
    draw: st.DrawFn,
    min_vertices: int = 1,
    blocks: bool = True,
    extras: bool = True,
    need: Need | None = None,
) -> GraphManifest:
    """A manifest over the closed vocabulary.

    Always a schema of types, properties, edges and hierarchies. With *extras*,
    sometimes semantics, lookup keys, edge identities, a declared inverse pair
    or symmetric relation, and a database profile. With *blocks*, sometimes an
    ingestion block over the schema's types and a bindings block wiring some of
    its resources. *need* makes "sometimes" always for what one op kind needs
    (:data:`NEEDS`), so its law is not left to rejection sampling.
    """
    names = draw(
        st.lists(
            st.sampled_from(VERTEX_POOL), unique=True, min_size=min_vertices, max_size=3
        )
    )
    vertices = [draw(_vertices(name, extras)) for name in names]
    # Sometimes a hierarchy, so renames, removals and retargets meet references:
    # a vertex under an earlier one (acyclic by construction).
    for index, vertex in enumerate(vertices[1:], start=1):
        if draw(st.booleans()):
            parent = draw(st.sampled_from(names[:index]))
            vertex["subclass_of"] = [{"vertex": parent}]
    triples = draw(
        st.lists(
            st.tuples(
                st.sampled_from(names),
                st.sampled_from(names),
                st.sampled_from(RELATION_POOL),
            ),
            unique=True,
            max_size=3,
        )
    )
    edges: list[dict[str, Any]] = [
        {
            "source": source,
            "target": target,
            "relation": relation,
            "properties": [{"name": f} for f in draw(_subset(EDGE_FIELD_POOL))],
        }
        for source, target, relation in triples
    ]
    for edge in edges if extras else []:
        if draw(st.booleans()):
            edge["semantics"] = {"iri": draw(st.sampled_from(IRI_POOL))}
        for prop in edge["properties"]:
            if draw(st.integers(0, 3)) == 0:
                prop["description"] = draw(st.sampled_from(["a", "b"]))
        if {"name": "weight"} in edge["properties"] and draw(st.booleans()):
            edge["identities"] = [["source", "target", "weight"]]
    # And an edge under an earlier one on the same endpoints, which subsume trivially.
    for index, edge in enumerate(edges):
        same_ends = [
            e
            for e in edges[:index]
            if (e["source"], e["target"]) == (edge["source"], edge["target"])
        ]
        if same_ends and draw(st.booleans()):
            parent = draw(st.sampled_from(same_ends))
            edge["subproperty_of"] = [
                {
                    "edge": {
                        "source": parent["source"],
                        "target": parent["target"],
                        "relation": parent["relation"],
                    }
                }
            ]
    # Sometimes a declared inverse pair, its inverse edges sometimes declared
    # too; or a symmetric relation, whose edges the schema requires undirected.
    relations = sorted({edge["relation"] for edge in edges})
    pairable = [r for r in relations if r in INVERSE_OF]
    declared = (
        "pair"
        if need is not None
        else draw(st.sampled_from(["none", "pair", "symmetric"]))
        if extras
        else ""
    )
    inverses: list[dict[str, str]] = []
    symmetric: list[str] = []
    pairs: dict[str, str] = {}
    if declared == "pair" and pairable:
        relation = draw(st.sampled_from(pairable))
        inverses = [{"relation": relation, "inverse": INVERSE_OF[relation]}]
        pairs = {relation: INVERSE_OF[relation], INVERSE_OF[relation]: relation}
        if need == "emission" or (need is None and draw(st.booleans())):
            edges += [
                {
                    "source": edge["target"],
                    "target": edge["source"],
                    "relation": INVERSE_OF[relation],
                }
                for edge in list(edges)
                if edge["relation"] == relation
            ]
    elif declared == "symmetric" and (
        # An undirected edge cannot be a subproperty of a directed one.
        unparented := sorted(
            {e["relation"] for e in edges}
            - {e["relation"] for e in edges if e.get("subproperty_of")}
        )
    ):
        relation = draw(st.sampled_from(unparented))
        symmetric = [relation]
        for edge in edges:
            if edge["relation"] == relation:
                edge["directed"] = False
    triples = [(e["source"], e["target"], e["relation"]) for e in edges]
    emitting = _emitting(triples, pairs)

    schema: dict[str, Any] = {
        "metadata": {"name": "laws"},
        "graph": {
            "vertex_config": {"vertices": vertices},
            "edge_config": {
                "edges": edges,
                "inverses": inverses,
                "symmetric": symmetric,
            },
        },
    }
    if need == "native" or (extras and draw(st.booleans())):
        native = [pair["relation"] for pair in inverses if not emitting]
        schema["db_profile"] = draw(
            _profiles(
                {v["name"]: [p["name"] for p in v["properties"]] for v in vertices},
                {
                    (e["source"], e["target"], e["relation"]): [
                        p["name"] for p in e.get("properties", [])
                    ]
                    for e in edges
                },
                native,
                flavor="tigergraph" if need == "native" else None,
            )
        )
    payload: dict[str, Any] = {"schema": schema}
    if need in ("emission", "maintained") or (blocks and draw(st.booleans())):
        resources = draw(
            st.lists(
                st.sampled_from(RESOURCE_POOL), unique=True, min_size=1, max_size=2
            )
        )
        tagged = draw(st.booleans())
        payload["ingestion_model"] = {
            "resources": [
                {
                    "name": name,
                    "pipeline": draw(
                        _pipelines(
                            names,
                            triples,
                            emitting,
                            tagged,
                            {
                                v["name"]: [p["name"] for p in v["properties"]]
                                for v in vertices
                            },
                            {
                                (e["source"], e["target"], e["relation"]): [
                                    p["name"] for p in e.get("properties", [])
                                ]
                                for e in edges
                            },
                            {
                                v["name"]: v["secondary_identities"][0]["name"]
                                for v in vertices
                                if v.get("secondary_identities")
                            },
                        )
                    ),
                }
                for name in resources
            ],
            "transforms": [TAG] if tagged else [],
        }
        wired = draw(_subset(resources))
        if wired:
            payload["bindings"] = _bindings(wired)
    manifest = GraphManifest.from_dict(payload)
    if need == "maintained":
        # A manifest the lift refuses stays plain, and the op refuses it.
        manifest = _lifted(manifest) or manifest
    return manifest


def _lift_ops(manifest: GraphManifest) -> list[ManifestOp] | None:
    """The aggregate lift's ops for *manifest*, or ``None`` when it refuses."""
    ready = manifest.model_copy(deep=True)
    try:
        ready.finish_init()
        return plan_aggregate(ready)
    except (LiftError, ValueError):
        return None


def _lifted(manifest: GraphManifest) -> GraphManifest | None:
    """*manifest* made maintained by the aggregate lift, or ``None`` when it refuses."""
    ops = _lift_ops(manifest)
    if not ops:
        return None
    return apply_evolution(manifest, ops, bump_version=False)


def manifests(
    min_vertices: int = 1, blocks: bool = True, extras: bool = True
) -> st.SearchStrategy[GraphManifest]:
    """A manifest over the closed vocabulary; see :func:`_manifests`."""
    return _manifests(min_vertices, blocks, extras)


def _core(manifest: GraphManifest) -> Any:
    schema = manifest.graph_schema
    assert schema is not None
    return schema.core_schema


Payloads = dict[str, st.SearchStrategy[dict[str, Any]]]


def _payloads(manifest: GraphManifest) -> Payloads:
    """A payload strategy for each op kind that has something to address here.

    Mostly well-addressed, deliberately not always applicable: removing an
    identity property, renaming onto a name already taken, removing the last
    vertex, a resource the manifest does not have, a pair nothing declared are
    all drawn, because the laws are about refusals as much as about results.
    """
    view = _View(manifest)
    return (
        _element_payloads(manifest)
        | _ingestion_payloads(view)
        | _identity_payloads(view)
        | _inverse_payloads(view)
        | _semantics_payloads(view)
        | _structure_payloads(view)
    )


def _element_payloads(manifest: GraphManifest) -> Payloads:
    """Vertex and edge types, their properties and descriptions."""
    core = _core(manifest)
    present = sorted(core.vertex_config.vertex_set)
    absent = [name for name in VERTEX_POOL if name not in present]
    fields = {
        v.name: [f.name for f in v.properties] for v in core.vertex_config.vertices
    }
    edges = [(e.source, e.target, e.relation) for e in core.edge_config.edges]
    relations = sorted({relation for _, _, relation in edges})
    unused_relations = [r for r in RELATION_POOL if r not in relations]

    out: dict[str, st.SearchStrategy[dict[str, Any]]] = {}
    if absent:
        out["add_vertices"] = st.sampled_from(absent).map(
            lambda v: {
                "op": "add_vertices",
                "vertices": [{"name": v, "properties": ["id"], "identity": ["id"]}],
            }
        )
    if not present:
        return out

    vertex = st.sampled_from(present)
    field = st.sampled_from(FIELD_POOL)
    out["remove_vertices"] = vertex.map(
        lambda v: {"op": "remove_vertices", "names": [v]}
    )
    out["add_vertex_properties"] = st.tuples(vertex, field).map(
        lambda t: {"op": "add_vertex_properties", "additions": {t[0]: [t[1]]}}
    )
    out["remove_vertex_properties"] = st.tuples(
        vertex, st.sampled_from(["id", *FIELD_POOL])
    ).map(lambda t: {"op": "remove_vertex_properties", "removals": {t[0]: [t[1]]}})
    out["rename_vertex_properties"] = st.tuples(vertex, field, field).map(
        lambda t: {"op": "rename_vertex_properties", "renames": {t[0]: {t[1]: t[2]}}}
    )
    out["change_property_types"] = st.tuples(
        vertex, st.sampled_from(["STRING", "INT"])
    ).map(
        lambda t: {
            "op": "change_property_types",
            "vertices": {t[0]: {fields[t[0]][-1]: {"type": t[1]}}},
        }
    )
    out["set_vertex_descriptions"] = st.tuples(
        vertex, st.text("ab", min_size=1, max_size=3)
    ).map(lambda t: {"op": "set_vertex_descriptions", "descriptions": {t[0]: t[1]}})
    # A local parent (itself included, which is refused), an external one, or none.
    parent = st.one_of(
        st.sampled_from(present).map(lambda v: [{"vertex": v}]),
        st.just([{"iri": "https://example.org/Thing"}]),
        st.just([]),
    )
    out["set_vertex_subclass_of"] = st.tuples(vertex, parent).map(
        lambda t: {"op": "set_vertex_subclass_of", "subclass_of": {t[0]: t[1]}}
    )
    # Plain again, or the declarations the lift reads, or those already held.
    declared = [{"op": "set_maintained", "maintained": False}]
    if manifest.maintained:
        held = invert_op(SetMaintainedOp(maintained=False), manifest=manifest)
        assert held is not None
        declared.append(op_to_dict(held))
    else:
        lift = _lift_ops(manifest) or []
        declared += [op_to_dict(op) for op in lift if isinstance(op, SetMaintainedOp)]
    out["set_maintained"] = st.sampled_from(declared)
    vertex_marks = st.tuples(vertex, st.booleans()).map(
        lambda t: {"op": "set_type_marks", "vertices": {t[0]: {"derived": t[1]}}}
    )
    out["set_type_marks"] = vertex_marks
    # A new writer of a type, rarely loadable, or a held writer dropped.
    model = manifest.ingestion_model
    held_writers = sorted(w.name for w in (model.container_writers if model else []))
    writer_ops: list[st.SearchStrategy[dict[str, Any]]] = [
        st.sampled_from(present).map(
            lambda v: {
                "op": "set_container_writers",
                "writers": {"landing": {"defines": [{"type": v}]}},
            }
        )
    ]
    if held_writers:
        writer_ops.append(
            st.sampled_from(held_writers).map(
                lambda n: {"op": "set_container_writers", "writers": {n: None}}
            )
        )
    out["set_container_writers"] = st.one_of(*writer_ops)
    out["add_edges"] = st.tuples(vertex, vertex, st.sampled_from(RELATION_POOL)).map(
        lambda t: {
            "op": "add_edges",
            "edges": [{"source": t[0], "target": t[1], "relation": t[2]}],
        }
    )
    if absent:
        out["rename_vertices"] = st.tuples(vertex, st.sampled_from(absent)).map(
            lambda t: {"op": "rename_vertices", "renames": {t[0]: t[1]}}
        )
    if not edges:
        return out

    edge = st.sampled_from(edges)
    relation = st.sampled_from(relations)
    edge_field = st.sampled_from(EDGE_FIELD_POOL)
    out["set_type_marks"] = st.one_of(
        vertex_marks,
        st.tuples(edge, st.booleans()).map(
            lambda t: {
                "op": "set_type_marks",
                "edges": [{**_selector(t[0]), "derived": t[1]}],
            }
        ),
    )
    out["remove_edges:relation"] = relation.map(
        lambda r: {"op": "remove_edges", "relations": [r]}
    )
    out["remove_edges:triple"] = edge.map(
        lambda e: {
            "op": "remove_edges",
            "edges": [{"source": e[0], "target": e[1], "relation": e[2]}],
        }
    )
    out["retarget_edges"] = st.tuples(edge, vertex).map(
        lambda t: {
            "op": "retarget_edges",
            "edges": [
                {
                    "source": t[0][0],
                    "target": t[0][1],
                    "relation": t[0][2],
                    "new_target": t[1],
                }
            ],
        }
    )
    out["set_edge_descriptions"] = st.tuples(
        edge, st.one_of(st.none(), st.text("ab", min_size=1, max_size=3))
    ).map(
        lambda t: {
            "op": "set_edge_descriptions",
            "edges": [
                {
                    "source": t[0][0],
                    "target": t[0][1],
                    "relation": t[0][2],
                    "description": t[1],
                }
            ],
        }
    )
    # A local parent (itself included, which is refused), an external one, or none.
    edge_parent = st.one_of(
        edge.map(
            lambda e: [{"edge": {"source": e[0], "target": e[1], "relation": e[2]}}]
        ),
        st.just([{"iri": "https://example.org/related"}]),
        st.just([]),
    )
    out["set_edge_subproperty_of"] = st.tuples(edge, edge_parent).map(
        lambda t: {
            "op": "set_edge_subproperty_of",
            "edges": [
                {
                    "source": t[0][0],
                    "target": t[0][1],
                    "relation": t[0][2],
                    "subproperty_of": t[1],
                }
            ],
        }
    )
    out["add_edge_properties"] = st.tuples(relation, edge_field).map(
        lambda t: {"op": "add_edge_properties", "additions": {t[0]: [t[1]]}}
    )
    out["remove_edge_properties"] = st.tuples(relation, edge_field).map(
        lambda t: {"op": "remove_edge_properties", "removals": {t[0]: [t[1]]}}
    )

    def _on(e: tuple[str, str, str | None], **entry: Any) -> list[dict[str, Any]]:
        return [{"source": e[0], "target": e[1], "relation": e[2], **entry}]

    out["add_edge_properties:edge"] = st.tuples(edge, edge_field).map(
        lambda t: {
            "op": "add_edge_properties",
            "per_edge": _on(t[0], properties=[t[1]]),
        }
    )
    out["remove_edge_properties:edge"] = st.tuples(edge, edge_field).map(
        lambda t: {
            "op": "remove_edge_properties",
            "per_edge": _on(t[0], properties=[t[1]]),
        }
    )
    out["rename_edge_properties:edge"] = st.tuples(edge, edge_field, edge_field).map(
        lambda t: {
            "op": "rename_edge_properties",
            "per_edge": _on(t[0], renames={t[1]: t[2]}),
        }
    )
    out["change_property_types:edge"] = st.tuples(
        edge, edge_field, st.sampled_from(["STRING", "INT"])
    ).map(
        lambda t: {
            "op": "change_property_types",
            "per_edge": _on(t[0], properties={t[1]: {"type": t[2]}}),
        }
    )
    if unused_relations:
        out["rename_relations"] = st.tuples(
            relation, st.sampled_from(unused_relations)
        ).map(lambda t: {"op": "rename_relations", "renames": {t[0]: t[1]}})
    return out


class _View:
    """What a payload may address in one manifest, read once."""

    def __init__(self, manifest: GraphManifest) -> None:
        schema = manifest.graph_schema
        assert schema is not None
        core = schema.core_schema
        self.present = sorted(core.vertex_config.vertex_set)
        self.absent = [name for name in VERTEX_POOL if name not in self.present]
        self.fields = {
            v.name: [f.name for f in v.properties] for v in core.vertex_config.vertices
        }
        #: Each lookup key as a removal addresses it: by name, else by fields.
        self.secondaries: list[tuple[str, str | list[str]]] = [
            (v.name, s.name if s.name else list(s.properties))
            for v in core.vertex_config.vertices
            for s in v.secondary_identities
        ]
        #: The first named lookup key of each vertex, for steps that find by one.
        self.keys: dict[str, str] = {}
        for v in core.vertex_config.vertices:
            named = [s.name for s in v.secondary_identities if s.name]
            if named:
                self.keys[v.name] = named[0]
        self.edges: list[Triple] = [
            (e.source, e.target, e.relation)
            for e in core.edge_config.edges
            if e.relation is not None
        ]
        self.edge_properties: dict[Triple, list[str]] = {
            (e.source, e.target, e.relation): [f.name for f in e.properties]
            for e in core.edge_config.edges
            if e.relation is not None
        }
        self.relations = sorted({relation for _, _, relation in self.edges})
        self.unused_relations = [r for r in RELATION_POOL if r not in self.relations]
        edge_config = core.edge_config
        self.pairs: dict[str, str] = {}
        for pair in edge_config.inverses:
            self.pairs[pair.relation] = pair.inverse
            self.pairs[pair.inverse] = pair.relation
        self.declared = sorted(set(self.pairs) | set(edge_config.symmetric))
        profile = schema.db_profile
        self.vertex_indexes: list[tuple[str, list[str]]] = [
            (vertex, list(index.properties))
            for vertex, indexes in profile.vertex_indexes.items()
            for index in indexes
        ]
        #: Edges with a physical spec: the only ones an index op can address.
        self.spec_edges: list[Triple] = sorted(
            {
                (spec.source, spec.target, spec.relation)
                for spec in profile.edge_specs
                if spec.relation is not None
            }
        )
        self.edge_indexes: list[tuple[Triple, list[str]]] = [
            ((spec.source, spec.target, spec.relation), list(index.properties))
            for spec in profile.edge_specs
            if spec.relation is not None
            for index in spec.indexes
        ]
        ingestion = manifest.ingestion_model
        self.resources = (
            {r.name: r for r in ingestion.resources} if ingestion is not None else {}
        )
        self.unused_resources = [n for n in RESOURCE_POOL if n not in self.resources]
        self.aggregates = {
            name: r.aggregate
            for name, r in self.resources.items()
            if r.aggregate is not None
        }
        #: Each resource's pipeline levels: the root, and each nested level.
        self.levels: dict[str, list[list[int]]] = {
            name: [[]]
            + [
                [index]
                for index, step in enumerate(resource.pipeline)
                if isinstance(step, DescendActorConfig)
            ]
            for name, resource in self.resources.items()
        }
        self.edge_steps: list[tuple[str, dict[str, Any]]] = [
            (name, view.ref.model_dump(exclude_none=True))
            for name, resource in self.resources.items()
            for view in iter_edge_steps(list(resource.pipeline))
        ]


def _ingestion_payloads(view: _View) -> Payloads:
    """Resources, their pipelines' transform steps, projections and flags."""
    out: Payloads = {}
    if not view.present:
        return out
    named = st.sampled_from(sorted(view.resources) or RESOURCE_POOL)
    pipeline = _pipelines(
        view.present,
        view.edges,
        _emitting(view.edges, view.pairs),
        True,
        view.fields,
        view.edge_properties,
        view.keys,
    )
    # Whether the op registers the transform its steps may name: when it does
    # not and the manifest has not, the op is refused.
    brings = st.booleans()

    def resource_op(kind: str) -> Any:
        return lambda t: {
            "op": kind,
            "resources": [{"name": t[0], "pipeline": t[1]}],
            "transforms": [TAG] if t[2] else [],
        }

    out["add_resources"] = st.tuples(
        st.sampled_from(RESOURCE_POOL), pipeline, brings
    ).map(resource_op("add_resources"))
    out["replace_resources"] = st.tuples(named, pipeline, brings).map(
        resource_op("replace_resources")
    )
    out["remove_resources"] = named.map(
        lambda n: {"op": "remove_resources", "names": [n]}
    )
    # A resource's own block with its tombstone field changed, or a bare root that
    # rarely matches it.
    held = {
        name: block.model_dump(mode="json", by_alias=True, exclude_defaults=True)
        for name, block in view.aggregates.items()
    }
    out["set_resource_aggregates"] = st.tuples(
        named, st.sampled_from(view.present), st.booleans(), st.booleans()
    ).map(
        lambda t: {
            "op": "set_resource_aggregates",
            "aggregates": {
                t[0]: {**held[t[0]], **({"deleted": "gone"} if t[3] else {})}
                if t[2] and t[0] in held
                else {"defines": [{"type": t[1]}]}
            },
        }
    )
    if len(view.resources) > 1:
        out["reorder_resources"] = st.permutations(sorted(view.resources)).map(
            lambda order: {"op": "reorder_resources", "order": list(order)}
        )
    if view.resources and view.unused_resources:
        out["rename_resources"] = st.tuples(
            st.sampled_from(sorted(view.resources)),
            st.sampled_from(view.unused_resources),
        ).map(lambda t: {"op": "rename_resources", "renames": {t[0]: t[1]}})
    # A level of the resource, or a path through a step that is no descend.
    level = named.flatmap(
        lambda n: st.tuples(st.just(n), st.sampled_from([*view.levels.get(n, []), [0]]))
    )
    step = st.sampled_from([{"transform": {"call": {"use": TAG["name"]}}}, RENAME_STEP])
    out["add_resource_transforms"] = st.tuples(level, step, brings).map(
        lambda t: {
            "op": "add_resource_transforms",
            "additions": {t[0][0]: [t[1]]},
            "at": {t[0][0]: t[0][1]} if t[0][1] else {},
            "transforms": [TAG] if t[2] else [],
        }
    )
    out["ensure_extracted_properties"] = st.tuples(
        level, st.sampled_from(view.present), st.sampled_from(["id", *FIELD_POOL])
    ).map(
        lambda t: {
            "op": "ensure_extracted_properties",
            "additions": {
                t[0][0]: [{"vertex": t[1], "properties": [t[2]], "at": t[0][1]}]
            },
        }
    )
    if view.edge_steps:
        out["set_inverse_emission"] = st.tuples(
            st.sampled_from(view.edge_steps), st.booleans()
        ).map(
            lambda t: {
                "op": "set_inverse_emission",
                "steps": {t[0][0]: [t[0][1]]},
                "enabled": t[1],
            }
        )
    return out


def _identity_payloads(view: _View) -> Payloads:
    """Primary and lookup identities, edge keys, and authored indexes."""
    out: Payloads = {}
    if not view.present:
        return out
    vertex = st.sampled_from(view.present)
    any_field = st.sampled_from(["id", *FIELD_POOL])
    target = vertex.flatmap(
        lambda v: st.tuples(
            st.just(v),
            st.one_of(
                st.sampled_from(view.fields[v]).map(
                    lambda f: {"mode": "natural", "identity": [f]}
                ),
                st.sampled_from(view.fields[v]).map(
                    lambda f: {"mode": "hash", "hash_from": [f]}
                ),
                st.sampled_from([{"mode": "assigned"}, {"mode": "blank"}]),
            ),
        )
    )
    retire = st.sampled_from(
        [
            ("demote", "follow_new"),
            ("demote", "pin_to_retired"),
            ("keep", "follow_new"),
            ("drop", "follow_new"),
        ]
    )
    out["replace_identity"] = st.tuples(target, retire).map(
        lambda t: {
            "op": "replace_identity",
            "replacements": {
                t[0][0]: {"to": t[0][1], "retire": t[1][0], "endpoints": t[1][1]}
            },
        }
    )
    out["add_secondary_identities"] = st.dictionaries(
        vertex, any_field, min_size=1, max_size=2
    ).map(
        lambda d: {
            "op": "add_secondary_identities",
            "additions": {
                v: [{"name": f"{f}_key", "properties": [f]}] for v, f in d.items()
            },
        }
    )
    out["remove_secondary_identities"] = st.one_of(
        st.sampled_from(view.secondaries) if view.secondaries else st.nothing(),
        st.tuples(vertex, st.just("email_key")),
    ).map(lambda t: {"op": "remove_secondary_identities", "removals": {t[0]: [t[1]]}})
    out["add_vertex_indexes"] = st.dictionaries(
        vertex, st.tuples(any_field, st.booleans()), min_size=1, max_size=2
    ).map(
        lambda d: {
            "op": "add_vertex_indexes",
            "indexes": {
                v: [{"properties": [f], "unique": u}] for v, (f, u) in d.items()
            },
        }
    )
    out["remove_vertex_indexes"] = st.one_of(
        st.sampled_from(view.vertex_indexes) if view.vertex_indexes else st.nothing(),
        st.tuples(vertex, any_field.map(lambda f: [f])),
    ).map(lambda t: {"op": "remove_vertex_indexes", "indexes": {t[0]: [t[1]]}})
    if not view.edges:
        return out

    edge = st.sampled_from(view.edges)
    edge_field = st.sampled_from(EDGE_FIELD_POOL)
    keys = st.one_of(
        st.just([]),
        st.just([["source", "target"]]),
        edge_field.map(lambda f: [["source", "target", f]]),
    )
    out["replace_edge_identities"] = st.tuples(edge, keys).map(
        lambda t: {
            "op": "replace_edge_identities",
            "edges": [{**_selector(t[0]), "identities": t[1]}],
        }
    )
    specified = (
        st.one_of(st.sampled_from(view.spec_edges), edge) if view.spec_edges else edge
    )
    out["add_edge_indexes"] = st.tuples(specified, edge_field).map(
        lambda t: {
            "op": "add_edge_indexes",
            "edges": [{**_selector(t[0]), "indexes": [{"properties": [t[1]]}]}],
        }
    )
    out["remove_edge_indexes"] = st.one_of(
        st.sampled_from(view.edge_indexes) if view.edge_indexes else st.nothing(),
        st.tuples(edge, edge_field.map(lambda f: [f])),
    ).map(
        lambda t: {
            "op": "remove_edge_indexes",
            "edges": [{**_selector(t[0]), "properties": [t[1]]}],
        }
    )
    return out


def _inverse_payloads(view: _View) -> Payloads:
    """Declared inverse pairs and symmetric relations, and their realization."""
    out: Payloads = {
        "declare_edge_inverses": st.one_of(
            st.tuples(
                st.sampled_from(RELATION_POOL),
                st.sampled_from([*RELATION_POOL, *INVERSE_OF.values()]),
            ).map(lambda t: {"op": "declare_edge_inverses", "inverses": {t[0]: t[1]}}),
            st.sampled_from(RELATION_POOL).map(
                lambda r: {"op": "declare_edge_inverses", "symmetric": [r]}
            ),
        ),
        "retract_edge_inverses": st.sampled_from(view.declared or RELATION_POOL).map(
            lambda r: {"op": "retract_edge_inverses", "relations": [r]}
        ),
        "add_inverse_edges:named": st.sampled_from(
            sorted(view.pairs) or RELATION_POOL
        ).map(lambda r: {"op": "add_inverse_edges", "relations": [r]}),
        "add_inverse_edges:all": st.just({"op": "add_inverse_edges"}),
    }
    if not view.edges:
        return out
    paired = [r for r in view.relations if r in view.pairs] or view.relations
    out["set_native_inverses"] = st.tuples(st.sampled_from(paired), st.booleans()).map(
        lambda t: {"op": "set_native_inverses", "relations": [t[0]], "enabled": t[1]}
    )
    out["set_edge_directed"] = st.tuples(
        st.lists(st.sampled_from(view.edges), unique=True, min_size=1, max_size=2),
        st.booleans(),
    ).map(
        lambda t: {
            "op": "set_edge_directed",
            "edges": [_selector(e) for e in t[0]],
            "directed": t[1],
        }
    )
    return out


def _semantics_payloads(view: _View) -> Payloads:
    """Grounding of types, relations and properties, the wording of properties;
    the profile and bindings."""
    grounding = st.one_of(
        st.none(), st.sampled_from(IRI_POOL).map(lambda iri: {"iri": iri})
    )
    unit = st.one_of(st.none(), st.sampled_from(["a", "m"]).map(lambda u: {"unit": u}))
    wording = st.one_of(st.none(), st.sampled_from(["a", "b"]))
    out: Payloads = {
        "set_bindings": st.one_of(
            st.none(),
            st.lists(
                st.sampled_from(RESOURCE_POOL), unique=True, min_size=1, max_size=2
            ).map(_bindings),
        ).map(lambda b: {"op": "set_bindings", "bindings": b}),
        "set_db_profile": _profiles(
            view.fields,
            view.edge_properties,
            [r for r in view.relations if r in view.pairs],
        ).map(lambda p: {"op": "set_db_profile", "profile": p}),
        "sanitize": st.tuples(
            st.sampled_from(FLAVOR_POOL),
            st.one_of(
                st.none(),
                st.lists(
                    st.sampled_from([*VERTEX_POOL, *FIELD_POOL, *RELATION_POOL]),
                    unique=True,
                    min_size=1,
                    max_size=2,
                ),
            ),
        ).map(lambda t: {"op": "sanitize", "db_flavor": t[0], "reserved_words": t[1]}),
    }
    if view.present:
        vertex = st.sampled_from(view.present)
        out["set_vertex_semantics"] = st.dictionaries(
            vertex, grounding, min_size=1, max_size=2
        ).map(lambda d: {"op": "set_vertex_semantics", "semantics": d})
        property_of = vertex.flatmap(
            lambda v: st.tuples(
                st.just(v), st.sampled_from([*view.fields[v], *FIELD_POOL])
            )
        )
        out["set_property_semantics"] = st.tuples(property_of, unit).map(
            lambda t: {
                "op": "set_property_semantics",
                "targets": [
                    {"vertex": t[0][0], "property": t[0][1], "semantics": t[1]}
                ],
            }
        )
        out["set_property_descriptions"] = st.tuples(property_of, wording).map(
            lambda t: {
                "op": "set_property_descriptions",
                "targets": [
                    {"vertex": t[0][0], "property": t[0][1], "description": t[1]}
                ],
            }
        )
    if view.edges:
        edge = st.sampled_from(view.edges)
        out["set_edge_semantics"] = st.tuples(
            st.lists(edge, unique=True, min_size=1, max_size=2), grounding
        ).map(
            lambda t: {
                "op": "set_edge_semantics",
                "edges": [_selector(e) for e in t[0]],
                "semantics": t[1],
            }
        )
        out["set_property_semantics:edge"] = st.tuples(
            edge, st.sampled_from(EDGE_FIELD_POOL), unit
        ).map(
            lambda t: {
                "op": "set_property_semantics",
                "targets": [{**_selector(t[0]), "property": t[1], "semantics": t[2]}],
            }
        )
        out["set_property_descriptions:edge"] = st.tuples(
            edge, st.sampled_from(EDGE_FIELD_POOL), wording
        ).map(
            lambda t: {
                "op": "set_property_descriptions",
                "targets": [{**_selector(t[0]), "property": t[1], "description": t[2]}],
            }
        )
    return out


def _structure_payloads(view: _View) -> Payloads:
    """Ops over the whole structure: relabel, merge, project, merge manifests."""
    out: Payloads = {"merge_manifests": st.just({"op": "merge_manifests"})}
    if not view.present:
        return out
    vertex = st.sampled_from(view.present)
    renames: list[st.SearchStrategy[dict[str, Any]]] = [
        vertex.flatmap(
            lambda v: st.tuples(
                st.just(v), st.sampled_from(view.fields[v]), st.sampled_from(FIELD_POOL)
            )
        ).map(lambda t: {"properties": {t[0]: {t[1]: t[2]}}})
    ]
    if view.absent:
        renames.append(
            st.tuples(vertex, st.sampled_from(view.absent)).map(
                lambda t: {"vertices": {t[0]: t[1]}}
            )
        )
    if view.relations and view.unused_relations:
        renames.append(
            st.tuples(
                st.sampled_from(view.relations), st.sampled_from(view.unused_relations)
            ).map(lambda t: {"relations": {t[0]: t[1]}})
        )
    out["canonicalize"] = st.one_of(renames).map(lambda m: {"op": "canonicalize", **m})
    groups: list[st.SearchStrategy[dict[str, Any]]] = []
    if len(view.present) >= 2:
        groups.append(
            st.lists(vertex, min_size=2, max_size=2, unique=True).map(
                lambda g: {"vertices": {g[0]: g[1], g[1]: g[1]}}
            )
        )
    if len(view.relations) >= 2:
        groups.append(
            st.lists(
                st.sampled_from(view.relations), min_size=2, max_size=2, unique=True
            ).map(lambda g: {"relations": {g[0]: g[1], g[1]: g[1]}})
        )
    if groups:
        out["canonicalize:merge"] = st.tuples(
            st.one_of(groups), st.booleans(), st.booleans()
        ).map(
            lambda t: {
                "op": "canonicalize",
                **t[0],
                "accept": [
                    "map-merge",
                    *(["self-relation"] if t[1] else []),
                    *(["observation-fusion"] if t[2] else []),
                ],
            }
        )
    out["merge_vertices"] = st.tuples(
        vertex, st.sampled_from(VERTEX_POOL), st.booleans(), st.booleans()
    ).map(
        lambda t: {
            "op": "merge_vertices",
            "sources": [t[0]],
            "into": t[1],
            "accept": [
                *(["self-relation"] if t[2] else []),
                *(["observation-fusion"] if t[3] else []),
            ],
        }
    )
    if view.relations:
        out["merge_edges"] = st.tuples(
            st.sampled_from(view.relations), st.sampled_from(RELATION_POOL)
        ).map(lambda t: {"op": "merge_edges", "sources": [t[0]], "into": t[1]})
    keeps: list[st.SearchStrategy[dict[str, Any]]] = [
        st.tuples(
            st.lists(vertex, unique=True, min_size=1, max_size=2), st.integers(0, 1)
        ).map(lambda t: {"keep_vertices": t[0], "depth": t[1]})
    ]
    if view.edges:
        keeps.append(
            st.tuples(
                st.lists(
                    st.sampled_from(view.edges), unique=True, min_size=1, max_size=2
                ),
                st.booleans(),
            ).map(
                lambda t: {
                    "keep_edges": [_selector(e) for e in t[0]],
                    "keep_inverse_edges": t[1],
                }
            )
        )
    kept_resources = (
        st.one_of(st.none(), _subset(sorted(view.resources)))
        if view.resources
        else st.none()
    )
    out["project_manifest"] = st.tuples(
        st.one_of(keeps), kept_resources, st.sampled_from(["trim", "drop"])
    ).map(
        lambda t: {
            "op": "project_manifest",
            **t[0],
            "keep_resources": t[1],
            "partial_resources": t[2],
        }
    )
    return out


def _is_an_op(payload: dict[str, Any]) -> bool:
    """Whether the op model accepts *payload*.

    A rename onto its own name, a retarget that moves nothing: those are not
    ops, so they are not drawn -- unlike an op that is well formed and refused
    by the manifest it meets, which is a case the laws cover.
    """
    try:
        _op(payload)
    except ValueError:
        return False
    return True


def _op(payload: dict[str, Any]) -> ManifestOp:
    """The op *payload* spells -- ``merge_manifests`` too, which no revision holds."""
    if payload.get("op") == "merge_manifests":
        return MergeManifestsOp.model_validate(payload)
    return op_from_dict(payload)


def ops_for(
    manifest: GraphManifest,
    kind: str | None = None,
    without: Collection[str] = (),
) -> st.SearchStrategy[ManifestOp]:
    """Ops addressed at *manifest*: of one *kind*, or of any kind it admits.

    *without* names kinds a law leaves out of an any-kind draw; each law that
    does so says why in a named mapping beside it.
    """
    payloads = _payloads(manifest)
    if kind is not None:
        assume(kind in payloads)
        chosen = payloads[kind]
    else:
        applied = [
            k for k in payloads if k not in REFUSED_BY_APPLY and k not in without
        ]
        assume(applied)
        # The kind first, then its payloads: as uniform over kinds as `one_of`
        # over every kind's strategy, without Hypothesis validating all of them
        # on each draw -- which cost more than the laws themselves.
        chosen = st.sampled_from(applied).flatmap(payloads.__getitem__)
    return chosen.filter(_is_an_op).map(_op)


@st.composite
def manifest_and_op(
    draw: st.DrawFn, kind: str | None = None
) -> tuple[GraphManifest, ManifestOp]:
    manifest = draw(_manifests(need=NEEDS.get(kind or "")))
    return manifest, draw(ops_for(manifest, kind))


@st.composite
def manifest_and_two_ops(
    draw: st.DrawFn,
    blocks: bool = True,
    extras: bool = True,
    without: Collection[str] = (),
) -> tuple[GraphManifest, ManifestOp, ManifestOp]:
    """One base and two ops both drawn against it -- two branches, not a sequence."""
    manifest = draw(manifests(blocks=blocks, extras=extras))
    return (
        manifest,
        draw(ops_for(manifest, without=without)),
        draw(ops_for(manifest, without=without)),
    )


@st.composite
def manifest_and_sequence(draw: st.DrawFn) -> tuple[GraphManifest, list[ManifestOp]]:
    """A base and ops each drawn against the state the previous one produced."""
    manifest = draw(manifests())
    current, sequence = manifest, []
    for _ in range(draw(st.integers(min_value=2, max_value=3))):
        op = draw(ops_for(current))
        following = _apply(current, [op])
        assume(following is not None)
        assert following is not None
        current = following
        sequence.append(op)
    return manifest, sequence


# ── pinned cases ────────────────────────────────────────────────────────────


def _doc(manifest: dict[str, Any] | None = None, **schema: Any) -> dict[str, Any]:
    """A manifest payload for a pinned case: one schema graph, and other blocks."""
    profile = schema.pop("db_profile", None)
    graph = {
        "vertex_config": {"vertices": schema.pop("vertices")},
        "edge_config": {
            "edges": schema.pop("edges", []),
            "inverses": schema.pop("inverses", []),
            "symmetric": schema.pop("symmetric", []),
        },
    }
    assert not schema, schema
    doc: dict[str, Any] = {"schema": {"metadata": {"name": "laws"}, "graph": graph}}
    if profile is not None:
        doc["schema"]["db_profile"] = profile
    return {**doc, **(manifest or {})}


def _type(name: str, *fields: str, **extra: Any) -> dict[str, Any]:
    return {"name": name, "properties": ["id", *fields], "identity": ["id"], **extra}


def _edge(source: str, target: str, relation: str, **extra: Any) -> dict[str, Any]:
    return {"source": source, "target": target, "relation": relation, **extra}


def _kinds(
    kinds: list[str], defects: dict[str, tuple[str, dict[str, Any], dict[str, Any]]]
) -> list[Any]:
    """*kinds* as parameters, each in *defects* marked with its mechanism.

    A marked kind's law checks its pinned case first, so the marker fails the
    same way under every profile and turns red once the case holds.
    """
    return [
        pytest.param(
            kind,
            marks=pytest.mark.xfail(
                strict=True, raises=AssertionError, reason=defects[kind][0]
            )
            if kind in defects
            else (),
        )
        for kind in kinds
    ]


def _pinned_case(
    kind: str, defects: dict[str, tuple[str, dict[str, Any], dict[str, Any]]]
) -> tuple[GraphManifest, ManifestOp] | None:
    if kind not in defects:
        return None
    _reason, manifest, payload = defects[kind]
    return GraphManifest.from_dict(manifest), _op(payload)


# ── outcomes ────────────────────────────────────────────────────────────────


def _apply(manifest: GraphManifest, ops: list[ManifestOp]) -> GraphManifest | None:
    """The manifest *ops* produce, or ``None`` when one of them is refused.

    Only a refusal counts: any other exception is a crash, and fails the law.
    ``apply_evolution`` raises an op's own preconditions as ``OpRefusal`` and
    passes other refusals through as they are.
    """
    try:
        return apply_evolution(manifest, ops, bump_version=False, finish_init=False)
    except Refusal:
        return None


def _outcome(manifest: GraphManifest, ops: list[ManifestOp]) -> str:
    applied = _apply(manifest, ops)
    return "refused" if applied is None else manifest_hash(applied)


def _merge_outcome(
    base: GraphManifest,
    left: GraphManifest,
    right: GraphManifest,
    left_hints: RenameHints | None = None,
    right_hints: RenameHints | None = None,
) -> tuple[str, Any]:
    try:
        merged, result = merge_three_way(
            base, left, right, left_hints=left_hints, right_hints=right_hints
        )
    except MergeError:
        return ("error", None)
    if merged is None:
        return ("conflict", sorted(tuple(c.slot) for c in result.conflicts))
    return ("clean", manifest_hash(merged))


def _two_branches(
    case: tuple[GraphManifest, ManifestOp, ManifestOp],
) -> tuple[GraphManifest, GraphManifest, GraphManifest]:
    base, a, b = case
    left, right = _apply(base, [a]), _apply(base, [b])
    assume(left is not None and right is not None)
    assert left is not None and right is not None
    return base, left, right


# ── preservation ────────────────────────────────────────────────────────────


@pytest.mark.parametrize("kind", sorted(REFUSED_BY_APPLY))
@PER_KIND
@given(data=st.data())
def test_a_binary_op_is_refused_where_ops_apply(kind, data) -> None:
    """Whatever the manifest, ``apply`` refuses it as an op it does not run."""
    manifest, op = data.draw(manifest_and_op(kind))

    with pytest.raises(OpRefusal) as refused:
        apply_evolution(manifest, [op], bump_version=False, finish_init=False)
    assert refused.value.check == "invalid-op"


#: Kinds an applied op of which leaves a manifest ``finish_init`` changes or
#: refuses: the mechanism, and the smallest manifest and op that show it.
DOES_NOT_LOAD: dict[str, tuple[str, dict[str, Any], dict[str, Any]]] = {}


def _loads(manifest: GraphManifest, op: ManifestOp) -> None:
    raw = _apply(manifest, [op])
    assume(raw is not None)
    assert raw is not None
    try:
        finished = apply_evolution(manifest, [op], bump_version=False, finish_init=True)
    except OpRefusal as refusal:
        raise AssertionError(f"finish_init refuses what {op.op} left: {refusal}")

    assert manifest_hash(finished) == manifest_hash(raw)
    assert manifest_hash(GraphManifest.from_dict(finished.to_dict())) == manifest_hash(
        finished
    )


@pytest.mark.parametrize("kind", _kinds(APPLIED_KINDS, DOES_NOT_LOAD))
@PER_KIND
@given(data=st.data())
def test_an_op_that_applies_leaves_a_manifest_that_loads(kind, data) -> None:
    """Well-formed in, well-formed out -- and ``finish_init`` adds nothing.

    Inversion and diffing run with ``finish_init=False``, so they are only sound
    if an applied op never depends on that pass to repair its result.
    """
    if pinned := _pinned_case(kind, DOES_NOT_LOAD):
        _loads(*pinned)
    _loads(*data.draw(manifest_and_op(kind)))


#: ``knows`` mirrored into its declared inverse ``known_by`` by a flagged step.
_MIRRORED_KNOWS = _doc(
    {
        "ingestion_model": {
            "resources": [
                {
                    "name": "feed",
                    "pipeline": [
                        {"vertex": "company"},
                        {
                            "source": "company",
                            "target": "company",
                            "relation": "knows",
                            "emit_inverse": True,
                        },
                    ],
                }
            ]
        }
    },
    vertices=[_type("company"), _type("city")],
    edges=[
        _edge("company", "company", "knows"),
        _edge("company", "company", "known_by"),
    ],
    inverses=[{"relation": "known_by", "inverse": "knows"}],
)


def test_a_retarget_that_strands_an_emit_inverse_step_is_refused() -> None:
    """The step would mirror into ``city -> company known_by``, which no one declares."""
    manifest = GraphManifest.from_dict(_MIRRORED_KNOWS)
    op = _op(
        {
            "op": "retarget_edges",
            "edges": [
                {
                    "source": "company",
                    "target": "company",
                    "relation": "knows",
                    "new_target": "city",
                }
            ],
        }
    )

    with pytest.raises(OpRefusal, match="emit_inverse") as refused:
        apply_evolution(manifest, [op], bump_version=False, finish_init=False)
    assert refused.value.check == "invalid-result"


def test_a_retarget_that_moves_the_inverse_too_keeps_the_flag_live() -> None:
    manifest = GraphManifest.from_dict(_MIRRORED_KNOWS)
    op = _op(
        {
            "op": "retarget_edges",
            "edges": [
                {
                    "source": "company",
                    "target": "company",
                    "relation": "knows",
                    "new_target": "city",
                },
                {
                    "source": "company",
                    "target": "company",
                    "relation": "known_by",
                    "new_source": "city",
                },
            ],
        }
    )

    _loads(manifest, op)


def _declared_edges(manifest: GraphManifest) -> set[EdgeId]:
    schema = manifest.graph_schema
    if schema is None:
        return set()
    return {edge.edge_id for edge in schema.core_schema.edge_config.edges}


def _edges_named_by_steps(manifest: GraphManifest) -> set[Any]:
    """The edges a step or a link names outright: static endpoints and relation."""
    ingestion = manifest.ingestion_model
    if ingestion is None:
        return set()
    return {
        (view.source, view.target, view.relation)
        for resource in ingestion.resources
        for view in iter_edge_steps(resource.pipeline)
        if view.source is not None
        and view.target is not None
        and not view.relation_is_data_driven
    }


def _stops_naming(manifest: GraphManifest, op: ManifestOp) -> None:
    after = _apply(manifest, [op])
    assume(after is not None)
    assert after is not None
    dropped = _declared_edges(manifest) - _declared_edges(after)
    assert not dropped & _edges_named_by_steps(after)


@pytest.mark.parametrize("kind", APPLIED_KINDS)
@PER_KIND
@given(data=st.data())
def test_an_edge_an_op_stops_declaring_no_step_names(kind, data) -> None:
    """Removed, renamed or repointed, an edge leaves no step or link behind on it.

    A pipeline may name an edge the schema does not declare, so a step an op
    missed still loads: only this law sees it.
    """
    _stops_naming(*data.draw(manifest_and_op(kind)))


def test_a_linked_edge_retargeted_is_named_by_no_link() -> None:
    doc, payload = _LINKED_RETARGET
    _stops_naming(GraphManifest.from_dict(doc), _op(payload))


def _rewritten(before: GraphManifest, after: GraphManifest) -> set[Any]:
    """The resource and bindings slots whose content differs between two manifests."""
    schema = before.graph_schema
    declared = (
        {edge_id for edge_id, _ in schema.core_schema.edge_config.items()}
        if schema is not None
        else set()
    )

    def resources(manifest: GraphManifest) -> dict[str, Any]:
        ingestion = manifest.ingestion_model
        if ingestion is None:
            return {}
        out: dict[str, Any] = {}
        for r in ingestion.resources:
            payload = r.to_dict(skip_defaults=False)
            # What a block places is read from the ingestion model after every
            # op, outside every footprint; only its choices are the author's.
            # An edge type the schema gains has no choice yet: where a resource
            # defines no vertex, it is an edge root like every other edge.
            if r.aggregate is not None:
                choices = declared_choices([r])[r.name]
                choices.edge_roots = [
                    e for e in choices.edge_roots if e.edge_id in declared
                ]
                payload["aggregate"] = choices.to_dict(skip_defaults=False)
            out[r.name] = payload
        return out

    def bindings(manifest: GraphManifest) -> Any:
        block = manifest.bindings
        return block.to_dict(skip_defaults=False) if block is not None else None

    old, new = resources(before), resources(after)
    changed: set[Any] = {
        footprint.resource_slot(name)
        for name in old.keys() | new.keys()
        if old.get(name) != new.get(name)
    }
    if bindings(before) != bindings(after):
        changed.add(("bindings",))
    return changed


def _cascade_is_written(manifest: GraphManifest, op: ManifestOp) -> None:
    after = _apply(manifest, [op])
    assume(after is not None)
    assert after is not None
    writes = op_slots(op, manifest)

    unwritten = {
        slot
        for slot in _rewritten(manifest, after)
        if not any(footprint.covers(w, slot) for w in writes)
    }

    assert not unwritten, f"{op.op} rewrites {sorted(unwritten)} outside its writes"


def _ingesting(*resources: tuple[str, list[Any]]) -> dict[str, Any]:
    return {
        "ingestion_model": {
            "resources": [{"name": n, "pipeline": p} for n, p in resources]
        }
    }


_WEIGHTED_KNOWS = {
    "edge": {
        "from": "person",
        "to": "company",
        "relation": "knows",
        "properties": ["weight"],
    }
}
_WEIGHTED = _doc(
    _ingesting(
        ("intake", [{"vertex": "person"}, {"vertex": "company"}, _WEIGHTED_KNOWS])
    ),
    vertices=[_type("person"), _type("company")],
    edges=[_edge("person", "company", "knows", properties=["weight"])],
)
_KEEPING_NAME = _doc(
    _ingesting(("intake", [{"vertex": "person", "keep_properties": ["id", "name"]}])),
    vertices=[_type("person", "name")],
)

#: A pipeline shape for each rewrite walker the generator does not draw: the
#: manifest, and an op that rewrites its resource.
#: An edge spelled as a link of an edge step, and the op repointing it.
_LINKED_RETARGET: tuple[dict[str, Any], dict[str, Any]] = (
    _doc(
        _ingesting(
            (
                "intake",
                [
                    {"vertex": "person"},
                    {"vertex": "company"},
                    {
                        "edge": {
                            "links": [
                                {"from": "person", "to": "person", "relation": "knows"}
                            ]
                        }
                    },
                ],
            )
        ),
        vertices=[_type("person"), _type("company")],
        edges=[_edge("person", "person", "knows")],
    ),
    {
        "op": "retarget_edges",
        "edges": [
            {
                "source": "person",
                "target": "person",
                "relation": "knows",
                "new_target": "company",
            }
        ],
    },
)


def _aggregating(
    person: dict[str, Any], aggregate: dict[str, Any], *, knows: dict[str, Any]
) -> dict[str, Any]:
    """A maintained manifest whose one resource writes ``knows`` and ``employs``."""
    resource = {
        "name": "intake",
        "pipeline": [{"vertex": "person"}, {"vertex": "company"}],
        "aggregate": aggregate,
    }
    return _doc(
        {"maintained": True, "ingestion_model": {"resources": [resource]}},
        vertices=[person, _type("company")],
        edges=[
            _edge("person", "company", "knows", **knows),
            _edge("person", "company", "employs"),
        ],
    )


def _marking_knows(derived: bool) -> dict[str, Any]:
    edge = _edge("person", "company", "knows", derived=derived)
    return {"op": "set_type_marks", "edges": [edge]}


_KNOWS = _edge("person", "company", "knows")
_EMPLOYS = _edge("person", "company", "employs")

REWRITE_CASES: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {
    "edge root marked derived": (
        _aggregating(
            _type("person"),
            {"defines": [{"edge": _EMPLOYS}, {"edge": _KNOWS}]},
            knows={},
        ),
        _marking_knows(True),
    ),
    # The block names no ``knows`` before the op: only the pipeline tells.
    "derived edge given back to its writer": (
        _aggregating(
            _type("person"),
            {"defines": [{"edge": _EMPLOYS}]},
            knows={"derived": True},
        ),
        _marking_knows(False),
    ),
    "only vertex root marked derived": (
        _aggregating(
            _type("person", "name"),
            {
                "defines": [{"type": "person", "properties": ["name"]}],
                "edges": [_EMPLOYS, _KNOWS],
            },
            knows={},
        ),
        {"op": "set_type_marks", "vertices": {"person": {"derived": True}}},
    ),
    "linked edge retargeted": _LINKED_RETARGET,
    "edge property renamed": (
        _WEIGHTED,
        {"op": "rename_edge_properties", "renames": {"knows": {"weight": "score"}}},
    ),
    "edge property removed": (
        _WEIGHTED,
        {"op": "remove_edge_properties", "removals": {"knows": ["weight"]}},
    ),
    "kept field removed": (
        _KEEPING_NAME,
        {"op": "remove_vertex_properties", "removals": {"person": ["name"]}},
    ),
    "mapped relation renamed": (
        _doc(
            _ingesting(
                (
                    "intake",
                    [
                        {"vertex": "person"},
                        {"vertex": "company"},
                        {
                            "edge": {
                                "from": "person",
                                "to": "company",
                                "relation_field": "kind",
                                "relation_map": {"k": "knows"},
                            }
                        },
                    ],
                )
            ),
            vertices=[_type("person"), _type("company")],
            edges=[_edge("person", "company", "knows")],
        ),
        {"op": "rename_relations", "renames": {"knows": "met"}},
    ),
    "field renamed under an unbounded router": (
        _doc(
            _ingesting(("intake", [{"vertex_router": {"type_field": "kind"}}])),
            vertices=[_type("person", "name")],
        ),
        {"op": "rename_vertex_properties", "renames": {"person": {"name": "title"}}},
    ),
    "lookup class renamed": (
        _doc(
            _ingesting(
                (
                    "intake",
                    [
                        {
                            "vertex_router": {
                                "type_field": "kind",
                                "vertex_types": ["company", "person"],
                                "lookup_only": ["person"],
                            }
                        }
                    ],
                )
            ),
            vertices=[_type("person"), _type("company")],
        ),
        {"op": "rename_vertices", "renames": {"person": "human"}},
    ),
    "endpoint pinned to a retired key": (
        _doc(
            _ingesting(
                (
                    "intake",
                    [
                        {"vertex": "company"},
                        {"vertex": "person", "lookup_only": True},
                        {
                            "source": "company",
                            "target": "person",
                            "relation": "employs",
                        },
                    ],
                )
            ),
            vertices=[_type("person", "name"), _type("company")],
            edges=[_edge("company", "person", "employs")],
        ),
        {
            "op": "replace_identity",
            "replacements": {
                "person": {
                    "to": {"mode": "natural", "identity": ["name"]},
                    "retire": "demote",
                    "endpoints": "pin_to_retired",
                }
            },
        },
    ),
    "retired key dropped": (
        _KEEPING_NAME,
        {
            "op": "replace_identity",
            "replacements": {
                "person": {
                    "to": {"mode": "natural", "identity": ["name"]},
                    "retire": "drop",
                }
            },
        },
    ),
}


@pytest.mark.parametrize("case", list(REWRITE_CASES), ids=str)
def test_a_pinned_rewrite_is_in_its_writes(case) -> None:
    doc, payload = REWRITE_CASES[case]
    manifest, op = GraphManifest.from_dict(doc), _op(payload)
    after = _apply(manifest, [op])
    assert after is not None and _rewritten(manifest, after), "the case rewrites"

    _cascade_is_written(manifest, op)


@pytest.mark.parametrize("kind", APPLIED_KINDS)
@PER_KIND
@given(data=st.data())
def test_what_an_op_rewrites_in_ingestion_is_in_its_writes(kind, data) -> None:
    """Every resource an op rewrites, and the bindings, lie inside its write footprint.

    A cascade judged too narrowly lets the merge apply a rewrite the other side
    never saw; this law is what keeps the cascade rule honest. A maintained
    manifest is drawn for every kind: there an op also changes aggregate blocks.
    """
    need = NEEDS.get(kind) or data.draw(st.sampled_from([None, "maintained"]))
    manifest = data.draw(_manifests(need=need))
    op = data.draw(ops_for(manifest, kind))
    assume(manifest.ingestion_model is not None)
    _cascade_is_written(manifest, op)


def _writers(manifest: GraphManifest, renames: dict[str, dict[str, str]]) -> set:
    """``(resource, vertex, property)`` for each property a resource writes, renamed."""
    model = manifest.ingestion_model
    if model is None:
        return set()
    vertex_config = manifest.require_schema().core_schema.vertex_config
    transforms = {t.name: t for t in model.transforms if t.name}
    return {
        (resource.name, vertex, renames.get(vertex, {}).get(prop, prop))
        for resource in model.resources
        for vertex, props in vertex_writes(resource, vertex_config, transforms).items()
        for prop in props
    }


#: Each way a step can read a property: by name as the level's subject, only
#: through ``from`` (a later step naming the key), by name though ``from``
#: names the key (stated ``full``), through ``keep_properties`` left out, and
#: as a lookup that writes nothing.
_RENAME_READERS = {
    "subject": [{"vertex": "company"}],
    "through-from": [
        {"vertex": "person"},
        {"vertex": "company", "from": {"id": "cid"}},
    ],
    "stated-full": [
        {"vertex": "person"},
        {"vertex": "company", "from": {"id": "cid"}, "extraction_scope": "full"},
    ],
    "kept-out": [{"vertex": "company", "keep_properties": ["id"]}],
    "lookup": [
        {"vertex": "person"},
        {"vertex": "company", "from": {"id": "cid"}, "lookup_only": True},
    ],
    "router": [
        {"vertex": "person"},
        {
            "vertex_router": {
                "type_field": "kind",
                "vertex_types": ["company"],
                "from": {"id": "cid"},
            }
        },
    ],
}


@pytest.mark.parametrize("pipeline", _RENAME_READERS.values(), ids=_RENAME_READERS)
def test_a_property_rename_keeps_who_writes_each_property(pipeline) -> None:
    """A step that read the old property only through ``from`` gains no field."""
    manifest = GraphManifest.from_config(
        _doc(
            _ingesting(("intake", pipeline)),
            vertices=[_type("person"), _type("company", "name")],
        )
    )
    op = RenameVertexPropertiesOp(renames={"company": {"name": "label"}})
    after = _apply(manifest, [op])
    assert after is not None
    assert _writers(after, {}) == _writers(manifest, op.renames)


# ── inversion ───────────────────────────────────────────────────────────────


@pytest.mark.parametrize("kind", REVERSIBLE_KINDS)
@PER_KIND
@given(data=st.data())
def test_an_inverse_restores_the_manifest(kind, data) -> None:
    """Exact or absent: an inverse that is offered lands back on the pre-state."""
    manifest, op = data.draw(manifest_and_op(kind))
    forward = _apply(manifest, [op])
    assume(forward is not None)
    assert forward is not None
    inverse = invert_op(op, manifest=manifest)
    assume(inverse is not None)
    assert inverse is not None

    restored = _apply(forward, [inverse])

    assert restored is not None, f"the inverse of {op.op} is refused"
    assert manifest_hash(restored) == manifest_hash(manifest)


@LAWS
@given(manifest_and_sequence())
def test_a_sequence_inverts_in_reverse(case) -> None:
    manifest, sequence = case
    inverses, blockers = invert_ops(sequence, manifest=manifest)
    assume(not blockers)
    forward = _apply(manifest, sequence)
    assert forward is not None

    restored = _apply(forward, inverses)

    assert restored is not None, "the inverse sequence is refused"
    assert manifest_hash(restored) == manifest_hash(manifest)


# ── diffing ─────────────────────────────────────────────────────────────────


def _registry(manifest: GraphManifest) -> list[str]:
    ingestion = manifest.ingestion_model
    return sorted(t.name or "" for t in ingestion.transforms) if ingestion else []


_EMAIL_KEYED = _type(
    "person",
    "email",
    secondary_identities=[{"name": "email_key", "properties": ["email"]}],
)

#: Pairs of manifests whose diff does not replay to the target, each with the
#: mechanism; the pinned test below turns red once a case holds.
DIFF_DEFECTS: dict[str, tuple[str, dict[str, Any], dict[str, Any]]] = {}

#: The scopes the diff law is drawn in.
DIFF_SCOPES = list(SCOPES)


def _diff_replays(base: GraphManifest, target: GraphManifest) -> None:
    """The diff replays to *target*, or says where no op can express the change.

    Two differences have no op: dropping the ingestion block whole, and a
    transform registry entry added or removed with no resource step bringing
    it. Outside those the diff replays exactly with no residue; inside them it
    either still replays or says that it does not -- it never passes an
    incomplete change set as complete.
    """
    ops, warnings = diff_manifests_verified(base, target)
    dropped = base.ingestion_model is not None and target.ingestion_model is None
    registry_moved = target.ingestion_model is not None and _registry(
        base
    ) != _registry(target)
    replayed = _outcome(base, ops) == manifest_hash(target)

    if dropped or registry_moved:
        assert warnings or replayed
    else:
        assert not warnings
        assert replayed


@pytest.mark.parametrize("scope", DIFF_SCOPES)
@LAWS
@given(data=st.data())
def test_a_diff_replays_to_its_target(scope, data) -> None:
    base = data.draw(manifests(**SCOPES[scope]))
    target = data.draw(manifests(**SCOPES[scope]))

    _diff_replays(base, target)


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            case,
            marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=reason),
            id=key,
        )
        for key, (reason, *case) in DIFF_DEFECTS.items()
    ],
)
def test_a_pinned_diff_replays_to_its_target(case) -> None:
    base, target = case
    _diff_replays(GraphManifest.from_dict(base), GraphManifest.from_dict(target))


@LAWS
@given(data=st.data())
def test_a_property_and_an_edge_on_its_type_diff_both_ways(data) -> None:
    """On a maintained manifest the property can be what gives the edge its root."""
    base = data.draw(_manifests(need="maintained"))
    assume(base.maintained)
    gain = data.draw(ops_for(base, "add_vertex_properties"))
    assert isinstance(gain, AddVertexPropertiesOp)
    (name, *_) = gain.additions
    loop = {"source": name, "target": name}
    relation = data.draw(st.sampled_from(RELATION_POOL))
    edge = AddEdgesOp.model_validate({"edges": [{**loop, "relation": relation}]})
    grown = _apply(base, [gain, edge])
    if grown is None:
        reject()

    _diff_replays(base, grown)
    _diff_replays(grown, base)


@pytest.mark.parametrize(
    "kind", ["remove_vertices", "merge_vertices", "remove_resources", "set_type_marks"]
)
@LAWS
@given(data=st.data())
def test_an_edge_placed_by_another_change_diffs(kind, data) -> None:
    """The derived order can meet the edge before what lets a block place it."""
    base = data.draw(_manifests(need="maintained"))
    assume(base.maintained)
    changed = _apply(base, [data.draw(ops_for(base, kind))])
    if changed is None:
        reject()
    grown = _apply(changed, [data.draw(ops_for(changed, "add_edges"))])
    if grown is None:
        reject()

    _diff_replays(base, grown)


def _keyed(key_properties: list[str] | None, *steps: dict[str, Any]) -> GraphManifest:
    """``person`` with a lookup key ``email_key`` on *key_properties*, read by *steps*."""
    person = _type("person", "email", "phone")
    if key_properties is not None:
        person["secondary_identities"] = [
            {"name": "email_key", "properties": key_properties}
        ]
    return GraphManifest.from_dict(
        _doc(
            _ingesting(("intake", list(steps))),
            vertices=[person, _type("company")],
            edges=[_edge("person", "company", "works_at")],
        )
    )


_WORKS_AT = {"from": "person", "to": "company", "relation": "works_at"}


@pytest.mark.parametrize(
    ("base", "target"),
    [
        pytest.param(
            _keyed(["email"], {"vertex": "person", "find": "email_key"}),
            _keyed(None, {"vertex": "person"}),
            id="find",
        ),
        pytest.param(
            _keyed(
                ["email"],
                {"vertex": "person"},
                {"vertex": "company"},
                {"edge": {**_WORKS_AT, "source_match": "email_key"}},
            ),
            _keyed(
                None, {"vertex": "person"}, {"vertex": "company"}, {"edge": _WORKS_AT}
            ),
            id="edge selector",
        ),
        pytest.param(
            _keyed(["email"], {"vertex": "person", "find": "email_key"}),
            _keyed(["phone"], {"vertex": "person", "find": "email_key"}),
            id="re-keyed under its name",
        ),
    ],
)
def test_a_diff_drops_a_lookup_key_a_kept_resource_selects(base, target) -> None:
    """The resource stops selecting the key before the key goes."""
    _diff_replays(base, target)


@LAWS
@given(manifests())
def test_a_manifest_differs_from_itself_by_nothing(manifest) -> None:
    assert diff_manifests(manifest, manifest) == ([], [])


# ── commutation and merge ───────────────────────────────────────────────────


def _pinned(edges: list[dict[str, Any]], inverses: list[dict[str, str]] | None = None):
    """A two-type manifest for a pinned case the generator rarely reaches."""
    return GraphManifest.from_dict(
        {
            "schema": {
                "metadata": {"name": "laws"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": n,
                                "properties": [{"name": "id"}],
                                "identity": ["id"],
                            }
                            for n in ("person", "company")
                        ]
                    },
                    "edge_config": {"edges": edges, "inverses": inverses or []},
                },
            }
        }
    )


SELF_KNOWS = {"source": "company", "target": "company", "relation": "knows"}
PERSON_KNOWS = {"source": "person", "target": "person", "relation": "knows"}

#: A relation-wide edge property op and an edge added to that relation: the op
#: reaches the new edge in one order only.
GROWN_RELATION = (
    _pinned([PERSON_KNOWS]),
    op_from_dict({"op": "add_edge_properties", "additions": {"knows": ["weight"]}}),
    op_from_dict({"op": "add_edges", "edges": [SELF_KNOWS]}),
)

#: A whole-manifest op and a change to a type it drops: one order refuses.
PROJECTED_AWAY = (
    _pinned([PERSON_KNOWS]),
    op_from_dict({"op": "project_manifest", "keep_vertices": ["person"]}),
    op_from_dict({"op": "add_vertex_properties", "additions": {"company": ["name"]}}),
)

#: Realizing every declared inverse and an edge added to a paired relation:
#: the new edge gets its inverse in one order only.
REALIZED_ALL = (
    _pinned(
        [{"source": "person", "target": "company", "relation": "knows"}],
        [{"relation": "knows", "inverse": "known_by"}],
    ),
    op_from_dict({"op": "add_inverse_edges"}),
    op_from_dict({"op": "add_edges", "edges": [SELF_KNOWS]}),
)


# Pairs of ops drawn against one base that once broke a law over them, each
# checked as a regression case beside the drawn ones.

#: A profile naming an edge, set on one side, and the edge removed on the other.
PROFILE_OVER_A_REMOVED_EDGE = (
    GraphManifest.from_dict(
        _doc(
            vertices=[_type("person")],
            edges=[{**PERSON_KNOWS, "properties": ["weight"]}],
        )
    ),
    op_from_dict({"op": "remove_vertices", "names": ["person"]}),
    op_from_dict(
        {
            "op": "set_db_profile",
            "profile": {
                "db_flavor": "neo4j",
                "edge_specs": [
                    {**PERSON_KNOWS, "indexes": [{"properties": ["weight"]}]}
                ],
            },
        }
    ),
)
#: An index named by a profile, and the type it indexes renamed.
PROFILE_BESIDE_A_RENAME = (
    GraphManifest.from_dict(_doc(vertices=[_type("person", "name")])),
    op_from_dict({"op": "rename_vertices", "renames": {"person": "company"}}),
    op_from_dict(
        {
            "op": "set_db_profile",
            "profile": {"vertex_indexes": {"person": [{"properties": ["name"]}]}},
        }
    ),
)

#: A lookup key withdrawn, and an index added on its fields.
INDEX_OVER_A_WITHDRAWN_KEY = (
    GraphManifest.from_dict(_doc(vertices=[_EMAIL_KEYED])),
    op_from_dict(
        {"op": "remove_secondary_identities", "removals": {"person": ["email_key"]}}
    ),
    op_from_dict(
        {"op": "add_vertex_indexes", "indexes": {"person": [{"properties": ["email"]}]}}
    ),
)

#: A property removal, and the removal of an index on it: the property's
#: removal rewrites the index, so the index is gone in one order only.
INDEX_ON_A_REMOVED_FIELD = (
    GraphManifest.from_dict(
        _doc(
            vertices=[_type("person", "since")],
            db_profile={"vertex_indexes": {"person": [{"properties": ["since"]}]}},
        )
    ),
    op_from_dict({"op": "remove_vertex_properties", "removals": {"person": ["since"]}}),
    op_from_dict({"op": "remove_vertex_indexes", "indexes": {"person": [["since"]]}}),
)

#: A re-keying, and an index added on the key it retires: the re-keying drops
#: the old key's indexes, so it conflicts with an index added beside it.
INDEX_BESIDE_A_REKEYING = (
    GraphManifest.from_dict(_doc(vertices=[_type("person")])),
    op_from_dict(
        {
            "op": "replace_identity",
            "replacements": {
                "person": {
                    "to": {"mode": "assigned"},
                    "retire": "demote",
                    "endpoints": "follow_new",
                }
            },
        }
    ),
    op_from_dict(
        {
            "op": "add_vertex_indexes",
            "indexes": {"person": [{"properties": ["id"], "unique": False}]},
        }
    ),
)

#: A property removal, and the withdrawal of a key on it: the property cannot go
#: while the key names it.
KEY_ON_A_REMOVED_FIELD = (
    GraphManifest.from_dict(_doc(vertices=[_EMAIL_KEYED])),
    op_from_dict({"op": "remove_vertex_properties", "removals": {"person": ["email"]}}),
    op_from_dict(
        {"op": "remove_secondary_identities", "removals": {"person": ["email_key"]}}
    ),
)

#: Bindings wiring a resource the manifest lacks, and an unrelated removal.
BINDINGS_BESIDE_A_REMOVAL = (
    GraphManifest.from_dict(
        _doc(
            {
                "ingestion_model": {
                    "resources": [
                        {"name": "intake", "pipeline": [{"vertex": "person"}]}
                    ]
                }
            },
            vertices=[_type("person"), _type("company")],
        )
    ),
    op_from_dict({"op": "remove_vertices", "names": ["company"]}),
    _op({"op": "set_bindings", "bindings": _bindings(["intake", "feed"])}),
)

#: Two removals whose cascades each trim one pipeline.
TWO_CASCADES_INTO_ONE_PIPELINE = (
    GraphManifest.from_dict(
        _doc(
            {
                "ingestion_model": {
                    "resources": [
                        {"name": "intake", "pipeline": [{"vertex": "person"}]},
                        {
                            "name": "feed",
                            "pipeline": [{"vertex": "person"}, {"vertex": "company"}],
                        },
                    ]
                }
            },
            vertices=[_type("person"), _type("company")],
        )
    ),
    op_from_dict({"op": "remove_vertices", "names": ["company"]}),
    op_from_dict({"op": "remove_vertices", "names": ["person"]}),
)


#: A type added on one side, and its names recorded for a flavor on the other.
SANITIZED_BESIDE_A_NEW_TYPE = (
    GraphManifest.from_dict(
        _doc(vertices=[_type("person"), _type("company"), _type("city")])
    ),
    op_from_dict({"op": "add_vertices", "vertices": [_type("order")]}),
    op_from_dict({"op": "sanitize", "db_flavor": "tigergraph"}),
)

#: A type added on one side, and a relation's edges made undirected on the other.
UNDIRECTED_BESIDE_A_NEW_TYPE = (
    GraphManifest.from_dict(
        _doc(
            vertices=[_type("person"), _type("company"), _type("city")],
            edges=[
                _edge("person", "person", "employs"),
                _edge("person", "company", "employs"),
            ],
        )
    ),
    op_from_dict({"op": "add_vertices", "vertices": [_type("order")]}),
    op_from_dict(
        {
            "op": "set_edge_directed",
            "edges": [
                _edge("person", "person", "employs"),
                _edge("person", "company", "employs"),
            ],
            "directed": False,
        }
    ),
)

#: An edge property added relation-wide, and its grounding set on one edge.
GROUNDING_BESIDE_ITS_PROPERTY = (
    GraphManifest.from_dict(
        _doc(
            vertices=[_type("person"), _type("company")],
            edges=[_edge("person", "person", "knows")],
        )
    ),
    op_from_dict({"op": "add_edge_properties", "additions": {"knows": ["weight"]}}),
    op_from_dict(
        {
            "op": "set_property_semantics",
            "targets": [{**_edge("person", "person", "knows"), "property": "weight"}],
        }
    ),
)

#: A relation's first edge added, and a pair declared for that relation.
DECLARED_BESIDE_THE_FIRST_EDGE = (
    GraphManifest.from_dict(_doc(vertices=[_type("person")])),
    op_from_dict({"op": "add_edges", "edges": [_edge("person", "person", "knows")]}),
    op_from_dict({"op": "declare_edge_inverses", "inverses": {"knows": "employs"}}),
)

#: A relation's only edges removed with their endpoint, and a profile declaring
#: the relation natively inverse.
NATIVE_INVERSE_OVER_A_REMOVED_RELATION = (
    GraphManifest.from_dict(
        _doc(
            vertices=[_type("person"), _type("company")],
            edges=[_edge("company", "person", "employs")],
            inverses=[{"relation": "employs", "inverse": "employed_by"}],
        )
    ),
    op_from_dict({"op": "remove_vertices", "names": ["company"]}),
    op_from_dict(
        {
            "op": "set_db_profile",
            "profile": {"db_flavor": "tigergraph", "native_inverses": ["employs"]},
        }
    ),
)

#: A relation's only edges removed with their endpoint, and the relation folded
#: into another by `canonicalize`.
CANONICALIZED_OVER_A_REMOVED_RELATION = (
    GraphManifest.from_dict(
        _doc(
            vertices=[_type("company"), _type("person")],
            edges=[
                _edge("company", "company", "knows"),
                _edge("company", "company", "employs"),
            ],
        )
    ),
    op_from_dict({"op": "remove_vertices", "names": ["company"]}),
    op_from_dict(
        {
            "op": "canonicalize",
            "relations": {"employs": "knows", "knows": "knows"},
            "accept": ["map-merge"],
        }
    ),
)

#: A resource added with an edge step matching `person` on its key, and the
#: key retired with the steps matching on it repointed.
PINNED_BESIDE_A_NEW_STEP = (
    GraphManifest.from_dict(
        _doc(
            vertices=[_type("person", "name"), _type("company")],
            edges=[_edge("company", "person", "employs")],
        )
    ),
    _op(
        {
            "op": "add_resources",
            "resources": [
                {
                    "name": "intake",
                    "pipeline": [
                        {"vertex": "company"},
                        {"vertex": "person", "lookup_only": True},
                        {"source": "company", "target": "person"},
                    ],
                }
            ],
            "transforms": [],
        }
    ),
    op_from_dict(
        {
            "op": "replace_identity",
            "replacements": {
                "person": {
                    "to": {"mode": "natural", "identity": ["name"]},
                    "retire": "demote",
                    "endpoints": "pin_to_retired",
                }
            },
        }
    ),
)

#: A resource casting `person` added, and its key re-stated with the old one
#: demoted and the steps matching on it repointed.
REKEYED_BESIDE_A_NEW_RESOURCE = (
    GraphManifest.from_dict(_doc(vertices=[_type("person", "name")])),
    _op(
        {
            "op": "add_resources",
            "resources": [{"name": "intake", "pipeline": [{"vertex": "person"}]}],
            "transforms": [],
        }
    ),
    op_from_dict(
        {
            "op": "replace_identity",
            "replacements": {
                "person": {
                    "to": {"mode": "natural", "identity": ["id"]},
                    "retire": "demote",
                    "endpoints": "pin_to_retired",
                }
            },
        }
    ),
)

#: A field added to `company`, and a resource casting `company` added.
FIELD_BESIDE_A_NEW_RESOURCE = (
    GraphManifest.from_dict(
        _doc(
            vertices=[_type("person"), _type("company")],
            edges=[_edge("person", "person", "knows")],
        )
    ),
    op_from_dict({"op": "add_vertex_properties", "additions": {"company": ["name"]}}),
    _op(
        {
            "op": "add_resources",
            "resources": [{"name": "intake", "pipeline": [{"vertex": "company"}]}],
            "transforms": [],
        }
    ),
)

#: Kinds left out of the commute law's draw, with the mechanism; each returns
#: once a pinned case for it holds.
COMMUTE_WITHOUT: dict[str, str] = {}
#: Kinds left out of the clean-merge law's draw, likewise.
CLEAN_MERGE_WITHOUT: dict[str, str] = {}


def _pinned_pairs(*cases: tuple[str, Any, str]) -> list[Any]:
    """``(id, case, mechanism)`` as strict-xfail parameters."""
    return [
        pytest.param(
            case,
            marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=reason),
            id=key,
        )
        for key, case, reason in cases
    ]


def _cases(*cases: tuple[str, Any]) -> list[Any]:
    """``(id, case)`` as parameters."""
    return [pytest.param(case, id=key) for key, case in cases]


def _holds(law: Any, case: Any) -> None:
    """*law* on one case: it holds, or the case falls outside its premise."""
    try:
        law(case)
    except UnsatisfiedAssumption:
        pass


#: The scopes the commute, merge-symmetry and clean-merge laws are drawn in.
MERGE_SCOPES = ["schema", "keys", "ingestion", "all"]


def _two_ops(
    scope: str, without: Collection[str] = ()
) -> st.SearchStrategy[tuple[GraphManifest, ManifestOp, ManifestOp]]:
    reach = SCOPES[scope]
    return manifest_and_two_ops(
        blocks=reach["blocks"], extras=reach["extras"], without=without
    )


def _commutes(case: tuple[GraphManifest, ManifestOp, ManifestOp]) -> None:
    manifest, a, b = case
    assume(ops_independent(a, b, manifest))

    assert _outcome(manifest, [a, b]) == _outcome(manifest, [b, a])


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_independent_ops_commute(scope, data) -> None:
    """Neither writes where the other writes or reads: one outcome, either order."""
    _commutes(data.draw(_two_ops(scope, COMMUTE_WITHOUT)))


@pytest.mark.parametrize(
    "case",
    _cases(
        ("grown relation", GROWN_RELATION),
        ("projected away", PROJECTED_AWAY),
        ("realized all", REALIZED_ALL),
        ("index over a withdrawn key", INDEX_OVER_A_WITHDRAWN_KEY),
        ("bindings beside a removal", BINDINGS_BESIDE_A_REMOVAL),
        ("declared beside the first edge", DECLARED_BESIDE_THE_FIRST_EDGE),
        ("profile beside a rename", PROFILE_BESIDE_A_RENAME),
        ("sanitized beside a new type", SANITIZED_BESIDE_A_NEW_TYPE),
        ("grounding beside its property", GROUNDING_BESIDE_ITS_PROPERTY),
        (
            "native inverse over a removed relation",
            NATIVE_INVERSE_OVER_A_REMOVED_RELATION,
        ),
        (
            "canonicalized over a removed relation",
            CANONICALIZED_OVER_A_REMOVED_RELATION,
        ),
        ("pinned beside a new step", PINNED_BESIDE_A_NEW_STEP),
        ("index on a removed field", INDEX_ON_A_REMOVED_FIELD),
        ("key on a removed field", KEY_ON_A_REMOVED_FIELD),
    ),
)
def test_pinned_independent_ops_commute(case) -> None:
    _holds(_commutes, case)


def _footprints_are_stable(case: tuple[GraphManifest, ManifestOp, ManifestOp]) -> None:
    manifest, a, b = case
    assume(ops_independent(a, b, manifest))
    checked = 0
    for first, second in ((a, b), (b, a)):
        after = _apply(manifest, [first])
        if after is None:
            continue
        checked += 1
        assert op_slots(second, after) == op_slots(second, manifest), (
            f"{first.op} moved what {second.op} writes"
        )
        assert op_reads(second, after) == op_reads(second, manifest), (
            f"{first.op} moved what {second.op} reads"
        )
    if currently_in_test_context():
        event(f"orders checked={checked}")


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_an_independent_op_leaves_the_others_footprint_alone(scope, data) -> None:
    """Footprints taken against the base hold after an independent op runs.

    Independence is judged on each op's footprint against the base; that is
    sound only if neither op moves the other's footprint, so the judgement
    still holds at the state the second op actually meets.
    """
    _footprints_are_stable(data.draw(_two_ops(scope, COMMUTE_WITHOUT)))


@pytest.mark.parametrize(
    "case",
    _cases(
        ("rekeyed beside a new resource", REKEYED_BESIDE_A_NEW_RESOURCE),
        ("field beside a new resource", FIELD_BESIDE_A_NEW_RESOURCE),
        ("pinned beside a new step", PINNED_BESIDE_A_NEW_STEP),
    ),
)
def test_a_pinned_independent_op_leaves_the_others_footprint_alone(case) -> None:
    _holds(_footprints_are_stable, case)


def _merge_is_symmetric(case: tuple[GraphManifest, ManifestOp, ManifestOp]) -> None:
    base, left, right = _two_branches(case)

    assert _merge_outcome(base, left, right) == _merge_outcome(base, right, left)


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_merge_does_not_depend_on_which_side_is_left(scope, data) -> None:
    _merge_is_symmetric(data.draw(_two_ops(scope)))


#: The kinds that change what a resource's aggregate block places, or its choices.
BLOCK_KINDS = [
    "add_edges",
    "add_vertex_properties",
    "remove_vertex_properties",
    "replace_resources",
    "retarget_edges",
    "set_resource_aggregates",
    "set_type_marks",
]


@LAWS
@given(data=st.data())
def test_a_merge_of_maintained_manifests_does_not_depend_on_which_side_is_left(
    data,
) -> None:
    """The aggregate blocks too: each side adds to them, or edits their choices."""
    base = data.draw(_manifests(need="maintained"))
    assume(base.maintained)
    one, other = (
        data.draw(st.sampled_from(BLOCK_KINDS).flatmap(lambda k: ops_for(base, k)))
        for _ in range(2)
    )
    _merge_is_symmetric((base, one, other))


@pytest.mark.parametrize(
    "case",
    _cases(
        ("grown relation", GROWN_RELATION),
        ("profile over a removed edge", PROFILE_OVER_A_REMOVED_EDGE),
        ("bindings beside a removal", BINDINGS_BESIDE_A_REMOVAL),
        ("two cascades into one pipeline", TWO_CASCADES_INTO_ONE_PIPELINE),
        ("index on a removed field", INDEX_ON_A_REMOVED_FIELD),
        ("key on a removed field", KEY_ON_A_REMOVED_FIELD),
        ("index beside a re-keying", INDEX_BESIDE_A_REKEYING),
    ),
)
def test_pinned_merge_does_not_depend_on_which_side_is_left(case) -> None:
    _holds(_merge_is_symmetric, case)


def _clean_merge_loses_nothing(
    case: tuple[GraphManifest, ManifestOp, ManifestOp],
) -> None:
    """A clean merge is each side's change applied on top of the other.

    That is what "nothing was lost" means for a merge, and it is checkable: what
    the left changed and the right did not must apply to the right and land on
    the merged manifest, and the other way round. A change both sides made is
    agreement and is already in both. A merge that is clean and fails this
    dropped something. The run order is judged apart: each side's own holds.
    """
    _merge_loses_nothing(*_two_branches(case))


def _order_free(manifest: GraphManifest | None) -> str:
    """The content hash of *manifest* with its resources in the order of their names."""
    if manifest is None:
        return "refused"
    ingestion = manifest.ingestion_model
    names = sorted(r.name for r in ingestion.resources) if ingestion else []
    if len(names) < 2:
        return manifest_hash(manifest)
    ordered = _apply(manifest, [_op({"op": "reorder_resources", "order": names})])
    assert ordered is not None
    return manifest_hash(ordered)


def _merge_loses_nothing(
    base: GraphManifest,
    left: GraphManifest,
    right: GraphManifest,
    left_hints: RenameHints | None = None,
    right_hints: RenameHints | None = None,
) -> None:
    left_ops, left_residue = diff_manifests_verified(base, left, hints=left_hints)
    right_ops, right_residue = diff_manifests_verified(base, right, hints=right_hints)
    # A change no op expresses cannot be merged, and the merge says so.
    assume(not left_residue and not right_residue)
    merged, _ = merge_three_way(
        base, left, right, left_hints=left_hints, right_hints=right_hints
    )
    assume(merged is not None)
    assert merged is not None

    # Agreement is per slot, as the merge decides it: the differ spells each
    # side as one op per kind, so a change both made sits inside ops that differ.
    left_ops = [piece for op in left_ops for piece in split_by_slot(op, base)]
    right_ops = [piece for op in right_ops for piece in split_by_slot(op, base)]
    left_dicts, right_dicts = ops_to_dicts(left_ops), ops_to_dicts(right_ops)
    left_only = [op for op, d in zip(left_ops, left_dicts) if d not in right_dicts]
    right_only = [op for op, d in zip(right_ops, right_dicts) if d not in left_dicts]

    # The run order apart: resources one side adds go last when its ops are
    # applied on top of the other, so the two applications differ there.
    assert _order_free(_apply(right, left_only)) == _order_free(merged)
    assert _order_free(_apply(left, right_only)) == _order_free(merged)
    for side, other_ops in ((left, right_ops), (right, left_ops)):
        if not any(op.op == "reorder_resources" for op in other_ops):
            assert _run_order(merged, side) == _run_order(side, merged)


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_a_clean_merge_loses_neither_side(scope, data) -> None:
    _clean_merge_loses_nothing(data.draw(_two_ops(scope, CLEAN_MERGE_WITHOUT)))


@pytest.mark.parametrize(
    "case",
    _cases(
        ("grown relation", GROWN_RELATION),
        ("profile over a removed edge", PROFILE_OVER_A_REMOVED_EDGE),
        ("two cascades into one pipeline", TWO_CASCADES_INTO_ONE_PIPELINE),
        ("undirected beside a new type", UNDIRECTED_BESIDE_A_NEW_TYPE),
    ),
)
def test_a_pinned_clean_merge_loses_neither_side(case) -> None:
    _holds(_clean_merge_loses_nothing, case)


# ── several ops per side ────────────────────────────────────────────────────
#
# The merge judges every op of a side by its footprint against the base, but a
# side's second op applies to the state its first op produced. The laws above
# draw one op per side, where the two coincide; these draw a sequence per side.

#: A base, and the ops each side applied to it in turn.
TwoSequences = tuple[GraphManifest, list[ManifestOp], list[ManifestOp]]


def _draw_sequence(
    draw: st.DrawFn, manifest: GraphManifest, without: Collection[str]
) -> list[ManifestOp]:
    current, sequence = manifest, []
    for _ in range(draw(st.integers(min_value=1, max_value=3))):
        op = draw(ops_for(current, without=without))
        following = _apply(current, [op])
        assume(following is not None)
        assert following is not None
        current = following
        sequence.append(op)
    return sequence


@st.composite
def manifest_and_two_sequences(
    draw: st.DrawFn,
    blocks: bool = True,
    extras: bool = True,
    without: Collection[str] = (),
) -> TwoSequences:
    """One base and two branches, each one to three ops long.

    Each op is drawn against its own side's state after the ops before it, as
    in :func:`manifest_and_sequence`; the two sides share only the base.
    """
    manifest = draw(manifests(blocks=blocks, extras=extras))
    left = _draw_sequence(draw, manifest, without)
    return manifest, left, _draw_sequence(draw, manifest, without)


def _two_sequences(
    scope: str, without: Collection[str] = ()
) -> st.SearchStrategy[TwoSequences]:
    reach = SCOPES[scope]
    return manifest_and_two_sequences(
        blocks=reach["blocks"], extras=reach["extras"], without=without
    )


def _side(
    base: GraphManifest, sequence: list[ManifestOp]
) -> tuple[GraphManifest, RenameHints]:
    """A side's state, and its renames as the hints a tracked merge reads."""
    state = _apply(base, sequence)
    assert state is not None, "a drawn sequence applies"
    if currently_in_test_context():
        event(f"ops on a side={len(sequence)}")
    return state, RenameHints.from_ops(sequence, base=base)


def _sides(
    case: TwoSequences,
) -> tuple[GraphManifest, GraphManifest, RenameHints, GraphManifest, RenameHints]:
    base, left_sequence, right_sequence = case
    return base, *_side(base, left_sequence), *_side(base, right_sequence)


def _sequences_merge_symmetrically(case: TwoSequences) -> None:
    base, left, left_hints, right, right_hints = _sides(case)

    assert _merge_outcome(base, left, right, left_hints, right_hints) == (
        _merge_outcome(base, right, left, right_hints, left_hints)
    )


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_a_merge_of_sequences_does_not_depend_on_which_side_is_left(
    scope, data
) -> None:
    _sequences_merge_symmetrically(data.draw(_two_sequences(scope)))


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_a_clean_merge_of_sequences_loses_neither_side(scope, data) -> None:
    base, left, left_hints, right, right_hints = _sides(
        data.draw(_two_sequences(scope, CLEAN_MERGE_WITHOUT))
    )
    _merge_loses_nothing(base, left, right, left_hints, right_hints)


class _Footprint(NamedTuple):
    writes: frozenset[Slot]
    reads: frozenset[Slot]


def _meets(one: _Footprint, other: _Footprint) -> bool:
    """Whether the writes meet, or either side writes what the other reads."""
    if any(covers(a, b) or covers(b, a) for a in one.writes for b in other.writes):
        return True
    return any(
        depends_on(read, written)
        for reader, writer in ((one, other), (other, one))
        for read in reader.reads
        for written in writer.writes
    )


def _as_merged(
    base: GraphManifest, state: GraphManifest, hints: RenameHints
) -> list[ManifestOp]:
    """A side's ops as the merge takes them: its diff from the base, split by slot."""
    found, residue = diff_manifests_verified(base, state, hints=hints)
    assume(not residue)
    return [piece for op in found for piece in split_by_slot(op, base)]


def _real_footprints(base: GraphManifest, side: list[ManifestOp]) -> list[_Footprint]:
    """Each op's footprint at the state it applies to: after the ops before it."""
    current = base
    found = []
    for op in side:
        found.append(
            _Footprint(
                frozenset(op_slots(op, current)), frozenset(op_reads(op, current))
            )
        )
        current = apply_part(current, [op])
    return found


def _base_footprint(base: GraphManifest, side: list[ManifestOp]) -> _Footprint:
    """A side's footprint as the merge takes it: every op's, against the base."""
    aliases = relation_aliases(side)
    return _Footprint(
        frozenset(slot for op in side for slot in op_slots(op, base)),
        frozenset(slot for op in side for slot in op_reads(op, base, aliases)),
    )


def _footprints_lift(case: TwoSequences) -> None:
    """What a side's op meets where it runs, the side's footprint at the base meets.

    The merge decides whether two sides collide from footprints taken against
    the base, each side's reads translated through the relations its own
    renames introduced (:func:`relation_aliases`). A side's later op runs on the
    state its earlier ops left, where its footprint can differ: a rename moves
    what the next op's cascade reaches. The judgement is sound while every such
    difference stays inside the side's footprint at the base, as seen from the
    other side. Checked against each of the other side's ops where it really
    runs, and against that side's footprint at the base: together they carry a
    collision of two ops at their real states to a collision of the two sides
    at the base, which is what the merge reports.
    """
    base, left, left_hints, right, right_hints = _sides(case)
    sides = [_as_merged(base, left, left_hints), _as_merged(base, right, right_hints)]
    real = [_real_footprints(base, side) for side in sides]
    at_base = [_base_footprint(base, side) for side in sides]
    for this, other in ((0, 1), (1, 0)):
        for op, where_it_runs in zip(sides[this], real[this]):
            for probe in [at_base[other], *real[other]]:
                if _meets(where_it_runs, probe):
                    assert _meets(at_base[this], probe), (
                        f"{op.op} meets the other side where it runs, "
                        "but its side's footprint at the base does not"
                    )


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_footprints_taken_at_the_base_hold_for_a_sides_later_ops(scope, data) -> None:
    _footprints_lift(data.draw(_two_sequences(scope)))


# ── a decision is local ─────────────────────────────────────────────────────


#: Kinds whose pieces do not land where the whole op lands.
SPLIT_APART: dict[str, tuple[str, dict[str, Any], dict[str, Any]]] = {}

#: Cases whose pieces once did not land where the whole op lands, checked
#: before the drawn ones: the manifest, and the op.
SPLIT_CASES: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {
    # Every edge of one relation must agree on `directed`.
    "set_edge_directed": (
        _doc(
            vertices=[_type("person"), _type("company")],
            edges=[
                _edge("person", "person", "knows"),
                _edge("person", "company", "knows"),
            ],
        ),
        {
            "op": "set_edge_directed",
            "edges": [
                _edge("person", "person", "knows"),
                _edge("person", "company", "knows"),
            ],
            "directed": False,
        },
    ),
}


def _split_is_the_op(manifest: GraphManifest, op: ManifestOp) -> None:
    assert _outcome(manifest, split_by_slot(op, manifest)) == _outcome(manifest, [op])


@pytest.mark.parametrize("kind", _kinds(KINDS, SPLIT_APART))
@PER_KIND
@given(data=st.data())
def test_an_op_split_by_slot_is_the_op(kind, data) -> None:
    """Its pieces, applied in order, land where the op lands -- or are refused."""
    if pinned := _pinned_case(kind, SPLIT_APART):
        _split_is_the_op(*pinned)
    if kind in SPLIT_CASES:
        manifest, payload = SPLIT_CASES[kind]
        _split_is_the_op(GraphManifest.from_dict(manifest), _op(payload))
    _split_is_the_op(*data.draw(manifest_and_op(kind)))


@pytest.mark.parametrize("kind", [k for k in KINDS if k not in REFUSED_BY_APPLY])
@PER_KIND
@given(data=st.data())
def test_an_op_serializes_to_a_payload_that_loads_back(kind, data) -> None:
    """A change set is stored as payloads; each loads back to the same payload.

    The payload is the op's canonical form, so a set-valued list comes back
    sorted: the loaded op is the same op, not always an equal object.
    ``merge_manifests`` is not a stored op: the codec refuses it by design.
    """
    _manifest, op = data.draw(manifest_and_op(kind))
    payload = op_to_dict(op)
    assert op_to_dict(op_from_dict(payload)) == payload


def _describe_vertex(vertex: str, text: str) -> dict[str, Any]:
    return {"op": "set_vertex_descriptions", "descriptions": {vertex: text}}


def _retype(vertex: str, field: str, type_: str) -> dict[str, Any]:
    return {
        "op": "change_property_types",
        "vertices": {vertex: {field: {"type": type_}}},
    }


def _triple(edge: tuple[str, str, str]) -> dict[str, str]:
    return {"source": edge[0], "target": edge[1], "relation": edge[2]}


def _describe_edge(edge: tuple[str, str, str], text: str) -> dict[str, Any]:
    return {
        "op": "set_edge_descriptions",
        "edges": [{**_triple(edge), "description": text}],
    }


def _contention(
    manifest: GraphManifest, element: tuple[str, str]
) -> st.SearchStrategy[tuple[dict[str, Any], dict[str, Any]]]:
    """Two payloads that write one slot of *element* differently, in either order.

    Only pairs that collide whenever both apply: a rename or an edit of another
    field never meets its counterpart, so it would not make a conflict.
    """
    core = _core(manifest)
    kind, name = element
    texts = st.lists(
        st.text("ab", min_size=1, max_size=3), min_size=2, max_size=2, unique=True
    )
    if kind == "vertex":
        pairs = [
            texts.map(
                lambda t: (_describe_vertex(name, t[0]), _describe_vertex(name, t[1]))
            ),
            texts.map(
                lambda t: (
                    {"op": "remove_vertices", "names": [name]},
                    _describe_vertex(name, t[0]),
                )
            ),
        ]
        fields = [
            f.name
            for v in core.vertex_config.vertices
            if v.name == name
            for f in v.properties
            if f.name != "id"
        ]
        if fields:
            field = st.sampled_from(fields)
            pairs += [
                field.map(
                    lambda f: (_retype(name, f, "STRING"), _retype(name, f, "INT"))
                ),
                st.tuples(field, st.sampled_from(["STRING", "INT"])).map(
                    lambda t: (
                        {"op": "remove_vertex_properties", "removals": {name: [t[0]]}},
                        _retype(name, t[0], t[1]),
                    )
                ),
            ]
    else:
        edge = st.sampled_from(
            [
                (e.source, e.target, e.relation)
                for e in core.edge_config.edges
                if e.relation == name
            ]
        )
        pairs = [
            st.tuples(edge, texts).map(
                lambda t: (_describe_edge(t[0], t[1][0]), _describe_edge(t[0], t[1][1]))
            ),
            st.tuples(edge, texts).map(
                lambda t: (
                    {"op": "remove_edges", "edges": [_triple(t[0])]},
                    _describe_edge(t[0], t[1][0]),
                )
            ),
        ]
    return st.tuples(st.one_of(pairs), st.booleans()).map(
        lambda t: (t[0][1], t[0][0]) if t[1] else t[0]
    )


def _run_order(manifest: GraphManifest, other: GraphManifest) -> list[str]:
    """*manifest*'s resources that *other* also holds, in the order they run."""

    def names(m: GraphManifest) -> list[str]:
        ingestion = m.ingestion_model
        return [r.name for r in ingestion.resources] if ingestion is not None else []

    held = set(names(other))
    return [name for name in names(manifest) if name in held]


def _step(manifest: GraphManifest, payload: dict[str, Any]) -> GraphManifest:
    """*manifest* after *payload*; itself when the op is malformed or refused."""
    if not _is_an_op(payload):
        return manifest
    return _apply(manifest, [_op(payload)]) or manifest


@st.composite
def manifest_and_two_contending_branches(
    draw: st.DrawFn, blocks: bool = True, extras: bool = True
) -> tuple[GraphManifest, GraphManifest, GraphManifest]:
    """A base and two descendants that collide on two or three elements.

    The collisions are built, not filtered for. Each branch also takes up to one
    unrelated op: that is what a decision must not carry along with it.
    """
    base = draw(manifests(min_vertices=2, blocks=blocks, extras=extras))
    core = _core(base)
    elements = [("vertex", v) for v in sorted(core.vertex_config.vertex_set)] + [
        ("relation", r)
        for r in sorted({e.relation for e in core.edge_config.edges if e.relation})
    ]
    hot = draw(st.lists(st.sampled_from(elements), min_size=2, max_size=3, unique=True))
    left = right = base
    for element in hot:
        a, b = draw(_contention(base, element))
        left, right = _step(left, a), _step(right, b)

    def unrelated(branch: GraphManifest) -> GraphManifest:
        payloads = [
            s for k, s in _payloads(branch).items() if k not in REFUSED_BY_APPLY
        ]
        if not payloads or not draw(st.booleans()):
            return branch
        return _step(branch, draw(st.one_of(payloads)))

    return base, unrelated(left), unrelated(right)


def _pipeline_of(name: str, *steps: dict[str, Any]) -> dict[str, Any]:
    return {"name": name, "pipeline": list(steps)}


_FROM_EMAIL = {"vertex": "person", "from": {"name": "email"}}

_INTAKE = _pipeline_of("intake", {"vertex": "person"})
_INTAKE_WIRED = {
    "bindings": {
        "connectors": [
            {"name": "intake_files", "resource_name": "intake", "regex": "intake.*"}
        ],
        "resource_connector": [{"resource": "intake", "connector": "intake_files"}],
    }
}
_FEED_CITY = _pipeline_of("feed", {"vertex": "person"}, {"vertex": "city"})
_FEED_COMPANY = _pipeline_of("feed", {"vertex": "person"}, {"vertex": "company"})
_EMAIL_FED = {
    "ingestion_model": {
        "resources": [
            _pipeline_of("intake", _FROM_EMAIL),
            _pipeline_of("feed", _FROM_EMAIL, {"vertex": "city"}),
        ]
    }
}

#: Three-way merges where flipping one decision once moved something outside
#: what that conflict reaches: a base, a left and a right.
_COMPANY_INTAKE = {
    "ingestion_model": {"resources": [_pipeline_of("intake", {"vertex": "company"})]}
}

DECISION_CASES: dict[str, tuple[dict[str, Any], dict[str, Any], dict[str, Any]]] = {
    # One decision creates the ingestion block and the other leaves none; no
    # op takes a block away, so a diff of the two results cannot say so.
    "a block created beside bindings set": (
        _doc(vertices=[_type("person"), _type("company")]),
        _doc(
            _COMPANY_INTAKE,
            vertices=[
                _type("person", description="a"),
                _type("company", description="a"),
            ],
        ),
        _doc(
            {"bindings": _bindings(["feed"])},
            vertices=[
                _type("person", description="aa"),
                _type("company", description="aa"),
            ],
        ),
    ),
    "a block created for a type the other side removes": (
        _doc(vertices=[_type("person"), _type("company")]),
        _doc(
            _COMPANY_INTAKE,
            vertices=[
                _type("person", description="a"),
                _type("company", description="a"),
            ],
        ),
        _doc(vertices=[_type("person", description="aa")]),
    ),
    # Keeping a resource the other decision drops puts it back before the one
    # added beside it, which the diff between the two results spells as a reorder.
    "a kept resource takes its place in the run order": (
        _doc(
            _COMPANY_INTAKE,
            vertices=[_type("person"), _type("company", "name", "email")],
            edges=[_edge("company", "company", "knows")],
        ),
        _doc(
            {
                "ingestion_model": {
                    "resources": [_pipeline_of("feed", {"vertex": "company"})]
                }
            },
            vertices=[
                _type("person"),
                {
                    "name": "company",
                    "properties": ["id", {"name": "name", "type": "STRING"}, "email"],
                    "identity": ["id"],
                },
            ],
        ),
        _doc(
            _COMPANY_INTAKE,
            vertices=[_type("person"), _type("company", "email")],
            edges=[_edge("company", "company", "knows")],
        ),
    ),
    # A conflict on one resource held the side's other resources as well.
    "resources replaced together": (
        _doc(
            {"ingestion_model": {"resources": [_INTAKE, _FEED_CITY]}},
            vertices=[_type("person", "email"), _type("company"), _type("city")],
        ),
        _doc(
            {"ingestion_model": {"resources": [_INTAKE, _FEED_COMPANY]}},
            vertices=[
                _type("person", "email"),
                _type("company", description="a"),
                _type("city"),
            ],
        ),
        _doc(
            _EMAIL_FED,
            vertices=[
                _type("person", "name"),
                _type("company", description="aa"),
                _type("city", description="b"),
            ],
        ),
    ),
    # A superclass set under a contested ancestor followed that ancestor's
    # decision, not its own.
    "one op held by two conflicts": (
        _doc(
            vertices=[
                _type("order", "name"),
                _type("city", "name"),
                _type("company", subclass_of=[{"vertex": "city"}]),
            ]
        ),
        _doc(
            vertices=[
                {
                    **_type("order"),
                    "properties": ["id", {"name": "name", "type": "STRING"}],
                },
                _type("company"),
            ]
        ),
        _doc(
            vertices=[
                {
                    **_type("order", subclass_of=[{"vertex": "company"}]),
                    "properties": ["id", {"name": "name", "type": "INT"}],
                },
                {
                    **_type("city"),
                    "properties": ["id", {"name": "name", "type": "INT"}],
                },
                _type("company", subclass_of=[{"vertex": "city"}]),
            ]
        ),
    ),
    # A resource conflict holds a type removal whose cascade trims it; the
    # conflict reaches the type, so withholding the removal stays inside it.
    "removal held by a resource conflict": (
        _doc(
            {"ingestion_model": {"resources": [_INTAKE, _FEED_CITY]}},
            vertices=[_type("person", "email"), _type("company"), _type("city")],
        ),
        _doc(
            {"ingestion_model": {"resources": [_INTAKE, _FEED_COMPANY]}},
            vertices=[_type("person", "email"), _type("company", description="a")],
        ),
        _doc(
            _EMAIL_FED,
            vertices=[
                _type("person", "name"),
                _type("company", description="aa"),
                _type("city", description="b"),
            ],
        ),
    ),
    # Taking the removal withholds the repointing of a wired resource; against
    # the manifest it applies to, the removal no longer cascades into that
    # resource or its bindings.
    "removal after a withheld repointing": (
        _doc(
            {"ingestion_model": {"resources": [_INTAKE]}, **_INTAKE_WIRED},
            vertices=[_type("person"), _type("company"), _type("city")],
        ),
        _doc(
            {
                "ingestion_model": {
                    "resources": [_pipeline_of("intake", {"vertex": "company"})]
                },
                **_INTAKE_WIRED,
            },
            vertices=[
                _type("person"),
                _type("company", description="a"),
                _type("city", description="a"),
            ],
        ),
        _doc(
            {"ingestion_model": {"resources": [_INTAKE]}, **_INTAKE_WIRED},
            vertices=[_type("person"), _type("city", description="b")],
        ),
    ),
}

#: Three-way merges where flipping one decision moves something outside what
#: that conflict reaches, each with the mechanism.
DECISION_DEFECTS: dict[
    str, tuple[str, dict[str, Any], dict[str, Any], dict[str, Any]]
] = {}

#: The scopes the decision law is drawn in.
DECISION_SCOPES = list(SCOPES)


@pytest.mark.parametrize("scope", DECISION_SCOPES)
@LAWS
@given(data=st.data())
def test_a_decision_changes_nothing_outside_its_conflict(scope, data) -> None:
    """Flipping one conflict's decision moves only what that conflict reaches.

    Each side's change set is one op per kind for the whole manifest; a decision
    that held a whole op would take the side's unrelated edits along with it.
    """
    _decision_is_local(
        *data.draw(manifest_and_two_contending_branches(**SCOPES[scope]))
    )


@pytest.mark.parametrize(
    "case",
    [pytest.param(case, id=key) for key, case in DECISION_CASES.items()]
    + [
        pytest.param(
            case,
            marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=reason),
            id=key,
        )
        for key, (reason, *case) in DECISION_DEFECTS.items()
    ],
)
def test_a_pinned_decision_changes_nothing_outside_its_conflict(case) -> None:
    _holds(
        lambda docs: _decision_is_local(*(GraphManifest.from_dict(d) for d in docs)),
        case,
    )


def _decision_is_local(
    base: GraphManifest, left: GraphManifest, right: GraphManifest
) -> None:
    try:
        _none, result = merge_three_way(base, left, right)
    except MergeError:
        assume(False)
        return
    if currently_in_test_context():
        event(f"conflicts={min(len(result.conflicts), 3)}")
    assume(len(result.conflicts) >= 2)

    def merged(flip: int | None) -> GraphManifest | None:
        decisions = [
            take_right(c) if i == flip else take_left(c)
            for i, c in enumerate(result.conflicts)
        ]
        try:
            return merge_three_way(base, left, right, resolutions=decisions)[0]
        except MergeError:
            return None

    all_left = merged(None)
    assume(all_left is not None)
    assert all_left is not None
    for flip, conflict in enumerate(result.conflicts):
        flipped = merged(flip)
        if flipped is None:
            continue
        # A conflict reaches the slots the ops it holds write, footprints taken
        # against the base: the decision is what applies or withholds those
        # ops, and the conflict shows them. What moved is judged by content,
        # not by how a diff of the two results would spell it; a changed slot
        # is accounted for as an op's own changes are (`changes_outside`).
        reach = {tuple(conflict.slot)} | {
            slot
            for op in [*conflict.left_ops, *conflict.right_ops]
            for slot in op_slots(op, base)
        }
        outside = changes_outside(
            reach, slot_contents(all_left), slot_contents(flipped)
        )
        assert not outside, f"flipping {conflict.slot} changed {outside} outside it"
        # The run order is no slot's content: it is the relative order of the
        # resources, which a decision not over the order leaves as it was.
        assert RESOURCE_ORDER in reach or _run_order(all_left, flipped) == _run_order(
            flipped, all_left
        ), f"flipping {conflict.slot} reordered the resources"


# ── a union does not depend on which side is left ──────────────────────────


#: The policies the side-swap law is drawn under. ``prefix_right`` is left out:
#: it renames the right side's clashing names, so it is asymmetric by definition.
SWAP_POLICIES = ["error", "union_right"]

_OTHER_SIDE = {"left": "right", "right": "left"}


def _flip(entry: dict[str, Any]) -> dict[str, Any]:
    return {_OTHER_SIDE.get(key, key): value for key, value in entry.items()}


def _swapped(op: MergeManifestsOp) -> MergeManifestsOp:
    """*op* with its sides exchanged: members, property alignments, maps, names."""
    payload = op.to_dict()
    for key in ("vertex_equivalences", "relation_equivalences"):
        flipped = []
        for equivalence in payload.get(key, []):
            equivalence = _flip(equivalence)
            if "properties" in equivalence:
                equivalence["properties"] = [
                    _flip(p) for p in equivalence["properties"]
                ]
            if "key_spaces" in equivalence:
                equivalence["key_spaces"] = _flip(equivalence["key_spaces"])
            flipped.append(equivalence)
        payload[key] = flipped
    for key in ("renames", "canonical_maps", "origins"):
        if payload.get(key):
            payload[key] = _flip(payload[key])
    return MergeManifestsOp.model_validate(payload)


@st.composite
def _with_side_ordered_fields(
    draw: st.DrawFn, manifest: GraphManifest, composite: set[str]
) -> GraphManifest:
    """*manifest* with some of the fields a union folds in side order set.

    Descriptions on types, edges and properties; unnamed lookup keys, which
    take positional names; and the types named in *composite* keyed on
    ``id`` and ``name``, in either column order.
    """
    payload = manifest.to_dict()
    core = payload["schema"]["core_schema"]
    text = st.sampled_from(["a", "b"])
    for vertex in core["vertex_config"]["vertices"]:
        if draw(st.booleans()):
            vertex["description"] = draw(text)
        fields = [p["name"] for p in vertex["properties"]]
        for prop in vertex["properties"]:
            if draw(st.integers(0, 3)) == 0:
                prop["description"] = draw(text)
        if "name" in fields and vertex["name"] in composite:
            vertex["identity"] = draw(st.permutations(["id", "name"]))
        unnamed = [f for f in ("email", "since") if f in fields]
        if unnamed and not vertex["secondary_identities"]:
            vertex["secondary_identities"] = [
                {"properties": [f]} for f in draw(_subset(unnamed))
            ]
    for edge in core["edge_config"]["edges"]:
        if draw(st.booleans()):
            edge["description"] = draw(text)
    try:
        return GraphManifest.from_dict(payload)
    except ValueError:
        assume(False)
        raise


def _sorted_parts(entry: dict[str, Any], separator: str) -> None:
    if "description" in entry:
        parts = entry["description"].split(separator)
        entry["description"] = separator.join(sorted(parts))


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True)


_POSITIONAL_SECONDARY = re.compile(r"secondary_\d+")


def _union_ingestion(manifest: GraphManifest) -> Any:
    """The ingestion block with resources in one order: a union runs one side's first."""
    if manifest.ingestion_model is None:
        return None
    payload = canonical_payload(manifest.ingestion_model)
    if "resources" in payload:
        payload["resources"] = sorted(payload["resources"], key=_canonical_json)
    return payload


def _union_hash(manifest: GraphManifest) -> str:
    """The content hash with the union's side-ordered fields put in one order.

    Exactly the fields the canonical form preserves that a union sets in side
    order: ``Vertex.identity``, ``Vertex.filters``, ``IdentityFunnel.branches``,
    positional secondary-identity names, and type, edge and property
    descriptions (joined by `` / ``, properties by a blank line).
    """
    schema = manifest.graph_schema
    core = canonical_payload(schema.core_schema) if schema is not None else None
    vertices = (core or {}).get("vertex_config", {}).get("vertices", [])
    edges = (core or {}).get("edge_config", {}).get("edges", [])
    for vertex in vertices:
        if "identity" in vertex:
            vertex["identity"] = sorted(vertex["identity"])
        if "filters" in vertex:
            vertex["filters"] = sorted(vertex["filters"], key=_canonical_json)
        funnel = vertex.get("identity_funnel")
        if funnel and "branches" in funnel:
            funnel["branches"] = sorted(funnel["branches"], key=_canonical_json)
        if "secondary_identities" in vertex:
            vertex["secondary_identities"] = sorted(
                (
                    {**s, "name": "secondary_n"}
                    if _POSITIONAL_SECONDARY.fullmatch(s.get("name") or "")
                    else s
                    for s in vertex["secondary_identities"]
                ),
                key=_canonical_json,
            )
        _sorted_parts(vertex, " / ")
        for prop in vertex.get("properties", []):
            _sorted_parts(prop, "\n\n")
        if "properties" in vertex:
            vertex["properties"].sort(key=_canonical_json)
    for edge in edges:
        _sorted_parts(edge, " / ")
        for prop in edge.get("properties", []):
            _sorted_parts(prop, "\n\n")
        if "properties" in edge:
            edge["properties"].sort(key=_canonical_json)
    # The lists holding them are sorted by content, which the above changed.
    vertices.sort(key=_canonical_json)
    edges.sort(key=_canonical_json)
    return stable_hash(
        {
            "core_schema": core,
            "db_profile": (
                canonical_payload(schema.db_profile) if schema is not None else None
            ),
            "ingestion_model": _union_ingestion(manifest),
            "bindings": (
                canonical_payload(manifest.bindings)
                if manifest.bindings is not None
                else None
            ),
        }
    )


def _names(manifest: GraphManifest) -> tuple[list[str], list[str]]:
    core = _core(manifest)
    vertices = sorted(core.vertex_config.vertex_set)
    relations = sorted({e.relation for e in core.edge_config.edges if e.relation})
    return vertices, relations


@st.composite
def _equivalences(
    draw: st.DrawFn,
    left: list[str],
    right: list[str],
    fields: dict[str, dict[str, list[str]]] | None = None,
) -> list[dict[str, Any]]:
    """Equivalences over two name lists: shared names, and one cross pair.

    Each shared name is mostly declared one to one. A cross pair joins a name
    only the left has with one only the right has, named after either, and,
    given *fields*, sometimes aligns one property of each onto one name.
    """
    out: list[dict[str, Any]] = [
        {"left": name, "right": name}
        for name in sorted(set(left) & set(right))
        if draw(st.integers(0, 15))
    ]
    left_only = [n for n in left if n not in right]
    right_only = [n for n in right if n not in left]
    if left_only and right_only and draw(st.booleans()):
        a, b = draw(st.sampled_from(left_only)), draw(st.sampled_from(right_only))
        pair: dict[str, Any] = {
            "left": a,
            "right": b,
            "into": draw(st.sampled_from([a, b])),
        }
        if fields is not None:
            own_a = [f for f in fields["left"][a] if f != "id"]
            own_b = [f for f in fields["right"][b] if f != "id"]
            aligned = [
                (f, g)
                for f in own_a
                for g in own_b
                if f != g and f not in own_b and g not in own_a
            ]
            if aligned and draw(st.booleans()):
                f, g = draw(st.sampled_from(aligned))
                pair["properties"] = [
                    {"left": f, "right": g, "into": draw(st.sampled_from([f, g]))}
                ]
        out.append(pair)
    return out


@st.composite
def _union_ops(
    draw: st.DrawFn, left: GraphManifest, right: GraphManifest, name_conflict: str
) -> MergeManifestsOp:
    """An empty declaration, or equivalences and a canonical map over both sides."""
    if not draw(st.booleans()):
        return MergeManifestsOp.model_validate({"name_conflict": name_conflict})
    lv, lr = _names(left)
    rv, rr = _names(right)
    fields = {
        side: {
            v.name: [f.name for f in v.properties]
            for v in _core(manifest).vertex_config.vertices
        }
        for side, manifest in (("left", left), ("right", right))
    }
    vertex_equivalences = draw(_equivalences(lv, rv, fields))
    relation_equivalences = draw(_equivalences(lr, rr))
    payload: dict[str, Any] = {
        "name_conflict": name_conflict,
        "vertex_equivalences": vertex_equivalences,
        "relation_equivalences": relation_equivalences,
    }
    # A vocabulary renaming one undeclared name onto one neither side uses.
    declared = {
        side: {e[side] for e in vertex_equivalences} for side in ("left", "right")
    }
    undeclared = [
        (side, name)
        for side, names in (("left", lv), ("right", rv))
        for name in names
        if name not in declared[side]
    ]
    fresh = [n for n in VERTEX_POOL if n not in lv and n not in rv]
    if undeclared and fresh and draw(st.booleans()):
        side, name = draw(st.sampled_from(undeclared))
        scope = draw(st.sampled_from([side, "both"]))
        payload["canonical_maps"] = {
            scope: {"vertices": {name: draw(st.sampled_from(fresh))}}
        }
    # Resources and connectors are addresses, never unioned: the right side's
    # clashing ones are renamed apart.
    resources = {
        side: {r.name for r in m.ingestion_model.resources}
        if m.ingestion_model
        else set()
        for side, m in (("left", left), ("right", right))
    }
    connectors = {
        side: {c.name for c in m.bindings.connectors if c.name} if m.bindings else set()
        for side, m in (("left", left), ("right", right))
    }
    clashing = sorted(resources["left"] & resources["right"])
    if clashing:
        payload["renames"] = {
            "right": {
                "resources": {name: f"{name}_right" for name in clashing},
                "connectors": {
                    name: f"{name}_right"
                    for name in sorted(connectors["left"] & connectors["right"])
                },
            }
        }
    try:
        return MergeManifestsOp.model_validate(payload)
    except ValueError:
        assume(False)
        raise


@st.composite
def two_manifests_and_a_union(
    draw: st.DrawFn, scope: str, name_conflict: str
) -> tuple[GraphManifest, GraphManifest, MergeManifestsOp]:
    """Two unrelated manifests and a union declaration over them.

    A type keyed on a composite is keyed so on both sides, which may write its
    columns in different orders.
    """
    composite = set(draw(_subset(VERTEX_POOL)))
    left = draw(_with_side_ordered_fields(draw(manifests(**SCOPES[scope])), composite))
    right = draw(_with_side_ordered_fields(draw(manifests(**SCOPES[scope])), composite))
    return left, right, draw(_union_ops(left, right, name_conflict))


def _union(
    left: GraphManifest, right: GraphManifest, op: MergeManifestsOp
) -> GraphManifest | None:
    """The union, or ``None`` when it is refused."""
    try:
        return merge_manifests(left, right, op)
    except ValueError as refusal:
        if currently_in_test_context():
            event(f"refused: {type(refusal).__name__}")
        return None


def _union_ignores_side_order(
    case: tuple[GraphManifest, GraphManifest, MergeManifestsOp],
) -> None:
    left, right, op = case
    forward = _union(left, right, op)
    backward = _union(right, left, _swapped(op))
    if currently_in_test_context():
        declared = bool(op.vertex_equivalences or op.relation_equivalences)
        event(f"declared={declared} refused={forward is None}")
        if forward is not None and backward is not None:
            moved = manifest_hash(forward) != manifest_hash(backward)
            event(f"side-ordered fields differ={moved}")

    assert (forward is None) == (backward is None), "refused in one order only"
    if forward is not None and backward is not None:
        assert _union_hash(forward) == _union_hash(backward)


@pytest.mark.parametrize("name_conflict", SWAP_POLICIES)
@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_a_union_does_not_depend_on_which_side_is_left(
    scope, name_conflict, data
) -> None:
    """``merge(A, B, op)`` is ``merge(B, A, op')`` up to the side-ordered fields.

    ``op'`` is ``op`` with its sides exchanged; the two are refused together or
    not at all.
    """
    _union_ignores_side_order(
        data.draw(two_manifests_and_a_union(scope, name_conflict))
    )


def test_a_pinned_union_keeps_the_stored_names_of_either_side() -> None:
    """A stored property name on the right side survives as one on the left does."""
    left = GraphManifest.from_dict(_doc(vertices=[_type("company", "name")]))
    right = GraphManifest.from_dict(
        _doc(
            vertices=[_type("person", "name")],
            db_profile={"vertex_property_names": {"person": {"name": "name_attr"}}},
        )
    )
    _union_ignores_side_order((left, right, MergeManifestsOp()))


# ── three-way merges associate ─────────────────────────────────────────────


def _branch(draw: st.DrawFn, base: GraphManifest) -> GraphManifest:
    """*base* after zero to two drawn ops, each against the state before it."""
    current = base
    for _ in range(draw(st.integers(0, 2))):
        payloads = [
            s for k, s in _payloads(current).items() if k not in REFUSED_BY_APPLY
        ]
        if not payloads:
            break
        current = _step(current, draw(st.one_of(payloads)))
    return current


@st.composite
def manifest_and_three_branches(
    draw: st.DrawFn, blocks: bool = True, extras: bool = True
) -> tuple[GraphManifest, GraphManifest, GraphManifest, GraphManifest]:
    """A base and three descendants, each its own short sequence of ops."""
    base = draw(manifests(blocks=blocks, extras=extras))
    return base, _branch(draw, base), _branch(draw, base), _branch(draw, base)


@st.composite
def manifest_and_three_contending_branches(
    draw: st.DrawFn, blocks: bool = True, extras: bool = True
) -> tuple[GraphManifest, GraphManifest, GraphManifest, GraphManifest]:
    """A base and three descendants meeting on built collisions and disjoint edits.

    Two of the three collide on two or three elements, as the decision law's
    branches do, in any position; the third is a short sequence of ops.
    """
    base, left, right = draw(
        manifest_and_two_contending_branches(blocks=blocks, extras=extras)
    )
    third = _branch(draw, base)
    order = draw(st.permutations([left, right, third]))
    return base, order[0], order[1], order[2]


def _merged(
    base: GraphManifest, left: GraphManifest | str, right: GraphManifest | str
) -> GraphManifest | str:
    """``merge3(base, left, right)``, or why it is not clean.

    The reason is an input's own (a grouping's inner merge), ``conflict``, or
    ``error`` for a ``MergeError``.
    """
    if isinstance(left, str):
        return left
    if isinstance(right, str):
        return right
    try:
        merged, _result = merge_three_way(base, left, right)
    except MergeError:
        return "error"
    return "conflict" if merged is None else merged


def _merges_associate(
    case: tuple[GraphManifest, GraphManifest, GraphManifest, GraphManifest],
) -> None:
    base, left, middle, right = case
    inner_first = _merged(base, left, middle)
    inner_last = _merged(base, middle, right)
    first = _merged(base, inner_first, right)
    last = _merged(base, left, inner_last)

    def status(inner: GraphManifest | str, outer: GraphManifest | str) -> str:
        if isinstance(inner, str):
            return f"inner {inner}"
        return "clean" if not isinstance(outer, str) else f"outer {outer}"

    s1, s2 = status(inner_first, first), status(inner_last, last)
    if currently_in_test_context():
        base_hash = manifest_hash(base)
        changed = sum(manifest_hash(b) != base_hash for b in (left, middle, right))
        event(f"branches changed={changed}")
        event(f"(L+M)+R {s1}")
        event(f"L+(M+R) {s2}")
        if "error" in s1 or "error" in s2:
            event("MergeError in a grouping")
        event(f"both clean={s1 == s2 == 'clean'}")

    if _share_an_added_resource(base, (left, middle, right)):
        # A merge orders by name what no side orders, and the next merge reads
        # that as a side's order: the run order may depend on the grouping.
        if not isinstance(first, str) and not isinstance(last, str):
            assert _order_free(first) == _order_free(last)
        return
    assert (s1 == "clean") == (s2 == "clean"), f"(L+M)+R is {s1}, L+(M+R) is {s2}"
    if not isinstance(first, str) and not isinstance(last, str):
        assert manifest_hash(first) == manifest_hash(last)


def _share_an_added_resource(
    base: GraphManifest, branches: tuple[GraphManifest, ...]
) -> bool:
    def names(m: GraphManifest) -> set[str]:
        return (
            {r.name for r in m.ingestion_model.resources}
            if m.ingestion_model
            else set()
        )

    added = [names(branch) - names(base) for branch in branches]
    return any(a & b for i, a in enumerate(added) for b in added[i + 1 :])


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_three_way_merges_associate(scope, data) -> None:
    """``(L+M)+R`` and ``L+(M+R)`` over one base: both clean and equal, or neither.

    The run order apart, where two branches add the same resource.
    """
    _merges_associate(data.draw(manifest_and_three_branches(**SCOPES[scope])))


@pytest.mark.parametrize("scope", MERGE_SCOPES)
@LAWS
@given(data=st.data())
def test_contending_three_way_merges_associate(scope, data) -> None:
    """The same law over branches built to collide, so conflicts are common."""
    _merges_associate(
        data.draw(manifest_and_three_contending_branches(**SCOPES[scope]))
    )


# ── a history stays replayable ─────────────────────────────────────────────


#: The machine's budget: each run is a sequence of steps that replays and
#: stores the whole history after every one, so a run costs the square of its
#: length; reduced profiles run shorter histories. No explain phase: its tracing
#: makes shrinking a failing run outlast the test timeout.
HISTORY = settings(
    LAWS,
    max_examples=examples(400, reduced=20),
    stateful_step_count=examples(20, floor=12),
    phases=[Phase.explicit, Phase.reuse, Phase.generate, Phase.shrink],
)
#: The machine's own time limit, in seconds. Under the full profile it runs
#: close to the suite's per-test timeout, and over it when it shares the CPU
#: with other xdist workers; pytest-timeout then ends the worker, which xdist
#: reports as a crash with no traceback. ``faulthandler_timeout`` has no
#: per-test form, so a run past the suite's limit still dumps every stack there
#: and goes on.
HISTORY_TIMEOUT = 900

#: Kinds the machine does not draw, with the mechanism.
HISTORY_WITHOUT: dict[str, str] = {}


def test_a_merge_of_types_keyed_apart_is_refused() -> None:
    """A type re-keyed earlier in a history, then merged with one keyed apart."""
    manifest = GraphManifest.from_dict(
        _doc(vertices=[_type("person", "name"), _type("company")])
    )
    rekeyed = _apply(
        manifest,
        [
            _op(
                {
                    "op": "replace_identity",
                    "replacements": {
                        "person": {"to": {"mode": "natural", "identity": ["name"]}}
                    },
                }
            )
        ],
    )
    assert rekeyed is not None
    merge = _op({"op": "merge_vertices", "sources": ["company"], "into": "person"})

    assert _apply(rekeyed, [merge]) is None


def test_a_diff_that_clears_a_type_is_recorded() -> None:
    """The diff from a typed property to an untyped one records as a commit."""
    typed, untyped = (
        GraphManifest.from_dict(
            _doc(vertices=[{**_type("city"), "properties": ["id", prop]}])
        )
        for prop in ({"name": "name", "type": "STRING"}, "name")
    )
    ops, residue = diff_manifests_verified(typed, untyped)
    assert not residue
    try:
        commit = build_commit(typed, ops)
    except ValueError as refused:
        raise AssertionError(f"the diff does not record: {refused}") from refused
    assert commit.tree == manifest_hash(untyped)


class HistoryMachine(RuleBasedStateMachine):
    """Commits, forks, three-way merges, re-merges and reverts over one base.

    The machine keeps its own record of the manifest each commit must check out
    to -- the drawn op applied, the merge result, the inverses applied -- and
    after every step checks that the history, replayed and stored, agrees.
    Merges and reverts are recorded the way ``graflo merge3`` and ``graflo
    revert`` record them.
    """

    def __init__(self) -> None:
        super().__init__()
        self.base: GraphManifest | None = None
        self.history = History()
        #: The manifest each commit must check out to.
        self.trees: dict[str, GraphManifest] = {}
        #: Branch name -> tip commit id.
        self.branches: dict[str, str] = {}
        #: Each recorded merge commit -> its merge base.
        self.merge_bases: dict[str, str] = {}
        #: Merges whose recipe was replayed; their inputs never change after.
        self.replayed: set[str] = set()
        self.store = tempfile.TemporaryDirectory()

    def teardown(self) -> None:
        merges = len(self.merge_bases)
        event(f"history: commits={min(len(self.history.commits), 10)}")
        event(f"history: merges={min(merges, 3)}")
        self.store.cleanup()

    def _base(self) -> GraphManifest:
        assert self.base is not None
        return self.base

    @initialize(base=manifests())
    def start(self, base: GraphManifest) -> None:
        root = build_root_commit(base)
        self.base = base
        self.history = History(commits=[root])
        self.trees[root.id] = base
        self.branches["main"] = root.id

    def _record(self, branch: str, commit: Commit, manifest: GraphManifest) -> None:
        if commit.id in self.trees:
            # The same ops on the same parents: the same commit, already held.
            event("recorded twice")
        else:
            self.history = self.history.extend(commit)
            self.trees[commit.id] = manifest
        self.branches[branch] = commit.id

    def _commit_on(
        self, data: st.DataObject, tip: str
    ) -> tuple[Commit, GraphManifest] | None:
        """A drawn op committed on *tip*: the first of three draws that changes it.

        Drawn without a filter, so a payload that is no op costs a try rather
        than the whole run.
        """
        manifest = self.trees[tip]
        payloads = [
            s
            for k, s in _payloads(manifest).items()
            if k not in REFUSED_BY_APPLY and k not in HISTORY_WITHOUT
        ]
        for _ in range(3):
            payload = data.draw(st.one_of(payloads), label="op")
            if not _is_an_op(payload):
                continue
            op = _op(payload)
            after = _apply(manifest, [op])
            if after is None:
                event("commit: an op refused")
                continue
            try:
                commit = build_commit(manifest, [op], parents=[tip], label=op.op)
            except CommitError:
                event("commit: an op that changes nothing")
                continue
            return commit, after
        return None

    def _branch(self, data: st.DataObject) -> str:
        return data.draw(st.sampled_from(sorted(self.branches)), label="branch")

    @rule(data=st.data())
    def commit(self, data: st.DataObject) -> None:
        branch = self._branch(data)
        made = self._commit_on(data, self.branches[branch])
        if made is not None:
            self._record(branch, *made)
            event("recorded: commit")

    @precondition(lambda self: len(self.branches) < 4)
    @rule(data=st.data())
    def fork(self, data: st.DataObject) -> None:
        tip = self.branches[self._branch(data)]
        self.branches[f"b{len(self.branches)}"] = tip

    def _merge(
        self,
        data: st.DataObject,
        branch: str,
        parents: tuple[str, str],
        recorded: MergeRecipe | None,
    ) -> None:
        """Merge *parents* onto *branch*, deciding each conflict left or right."""
        ancestor = find_merge_base(self.history, *parents)
        assert ancestor is not None, "one root: every two commits share an ancestor"
        states = (
            self.trees[ancestor],
            self.trees[parents[0]],
            self.trees[parents[1]],
        )
        prior: list[ConflictResolution] = []
        decisions: list[ConflictResolution] = []
        try:
            if recorded is None:
                merged, result = merge_three_way(*states)
            else:
                merged, result = re_merge(recorded, *states)
                prior = list(recorded.resolutions)
            choose = st.sampled_from([take_left, take_right])
            decisions = [data.draw(choose)(c) for c in result.conflicts]
            if decisions:
                merged, result = merge_three_way(
                    *states, resolutions=[*prior, *decisions]
                )
        except MergeError:
            event("merge: MergeError")
            return
        if merged is None:
            event("merge: conflicts left after deciding each")
            return
        event(f"merge: conflicts decided={min(len(decisions), 3)}")
        recipe = build_recipe(*states, resolutions=[*prior, *decisions])
        try:
            commit = build_multi_parent_commit(
                states[1],
                merged,
                parents=list(parents),
                label="merge",
                recipe=RecipeRef(
                    hash=recipe.content_hash(),
                    kind=recipe.kind,
                    payload=recipe.to_dict(),
                ),
            )
        except CommitError as refused:
            event(f"merge: not recorded, {str(refused)[:40]}")
            return
        self._record(branch, commit, merged)
        self.merge_bases[commit.id] = ancestor
        event(f"recorded: {'re-merge' if recorded else 'merge'}")

    @precondition(lambda self: len(set(self.branches.values())) > 1)
    @rule(data=st.data())
    def merge(self, data: st.DataObject) -> None:
        """Merge another head into a branch; one already in it adds nothing."""
        branch = self._branch(data)
        tip = self.branches[branch]
        merged_in = self.history.ancestors(tip, include_self=True)
        others = sorted({t for t in self.branches.values() if t not in merged_in})
        if not others:
            event("merge: every other head is already in this one")
            return
        other = data.draw(st.sampled_from(others), label="other")
        self._merge(data, branch, (tip, other), None)

    @precondition(lambda self: bool(self.merge_bases))
    @rule(data=st.data())
    def advance_and_remerge(self, data: st.DataObject) -> None:
        """Commit on one parent of a recorded merge, and merge again by its recipe."""
        recorded = self.history.require(
            data.draw(st.sampled_from(sorted(self.merge_bases)), label="merge")
        )
        assert recorded.recipe is not None
        parents = [recorded.parents[0], recorded.parents[1]]
        side = data.draw(st.sampled_from([0, 1]), label="side")
        made = self._commit_on(data, parents[side])
        if made is None:
            return
        branch = f"b{len(self.branches)}"
        self._record(branch, *made)
        parents[side] = made[0].id
        self._merge(
            data,
            branch,
            (parents[0], parents[1]),
            MergeRecipe.model_validate(recorded.recipe.payload),
        )

    @precondition(lambda self: len(self.history.commits) > 1)
    @rule(data=st.data())
    def revert(self, data: st.DataObject) -> None:
        branch = self._branch(data)
        tip = self.branches[branch]
        undoable = [c for c in self.history.first_parent_path(tip) if c.ops]
        if not undoable:
            event("revert: nothing on this branch")
            return
        target = data.draw(st.sampled_from(undoable), label="target")
        try:
            commit = build_revert_commit(
                self.trees[tip],
                target,
                before=checkout_parent(self._base(), self.history, target.id),
                parents=[tip],
            )
        except CommitError:
            event("revert: refused (CommitError)")
            return
        assert target.first_parent is not None
        inverses, blockers = invert_ops(
            list(target.ops), manifest=self.trees[target.first_parent]
        )
        assert not blockers
        reverted = _apply(self.trees[tip], inverses)
        assert reverted is not None
        if target.id == tip:
            assert manifest_hash(reverted) == target.tree_before
        event(f"recorded: revert, of the tip={target.id == tip}")
        self._record(branch, commit, reverted)

    @invariant()
    def the_history_verifies(self) -> None:
        if self.base is not None:
            assert verify_history(self.base, self.history) == []

    @invariant()
    def each_head_checks_out_to_what_was_made(self) -> None:
        for tip in set(self.branches.values()):
            replayed = checkout(self._base(), self.history, tip)
            assert manifest_hash(replayed) == manifest_hash(self.trees[tip])

    @invariant()
    def a_recorded_merge_replays_unchanged(self) -> None:
        """Re-merged by its recipe on the same inputs: no conflict, the same tree."""
        for merge_id, ancestor in sorted(self.merge_bases.items()):
            if merge_id in self.replayed:
                continue
            commit = self.history.require(merge_id)
            assert commit.recipe is not None
            left, right = commit.parents
            merged, result = re_merge(
                MergeRecipe.model_validate(commit.recipe.payload),
                self.trees[ancestor],
                self.trees[left],
                self.trees[right],
            )
            assert not result.conflicts
            assert not [w for w in result.warnings if "new since" in w]
            assert merged is not None and manifest_hash(merged) == commit.tree
            self.replayed.add(merge_id)

    @invariant()
    def the_store_round_trips(self) -> None:
        store = FileCommitStore(self.store.name)
        store.save(self.history)
        loaded = {c.id: c for c in store.load().commits}
        assert loaded == {c.id: c for c in self.history.commits}


HistoryMachine.TestCase.settings = HISTORY
TestHistoryMachine = pytest.mark.timeout(HISTORY_TIMEOUT)(
    pytest.mark.heavy(first=True)(HistoryMachine.TestCase)
)
