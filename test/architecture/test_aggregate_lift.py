"""The aggregate aspect: declarations read from the ingestion model, and the ops that carry them.

The lift reads what each resource writes (:mod:`.writes`), places each element
(:func:`infer_aggregates`) and makes the manifest maintained with one
``set_maintained``. A maintained manifest must declare exactly what its model
writes, and its declarations are then edited with ``set_resource_aggregates``.
"""

from __future__ import annotations

import copy
import pathlib
import re
from collections.abc import Callable
from typing import Any

import pytest
import yaml

from graflo.architecture.contract.aggregate_inference import infer_aggregates
from graflo.architecture.contract.ingestion.aggregate import (
    AggregateChoices,
    ResourceAggregate,
)
from graflo.architecture.contract.ingestion.steps.models import VertexActorConfig
from graflo.architecture.contract.ingestion.writes import vertex_writes
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution, invert_ops
from graflo.architecture.evolution.aspects import (
    ASPECTS,
    DEFAULT_ASPECTS,
    LiftError,
    LiftSpec,
    plan_lift,
)
from graflo.architecture.evolution.aspects.provenance.vocabulary import (
    source_record_vertex,
)
from graflo.architecture.evolution.autogenerate import diff_manifests
from graflo.architecture.evolution.canonicalize import canonical_payload
from graflo.architecture.evolution.ops import (
    ReplaceResourcesOp,
    SetContainerWritersOp,
    SetMaintainedOp,
    SetResourceAggregatesOp,
)
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.edge_ref import EdgeRef

EXAMPLES_DIR = pathlib.Path(__file__).resolve().parents[2] / "examples"

LOCATED_AT = {"source": "Work", "target": "Location", "relation": "LOCATED_AT"}
AUTHORED = {"source": "Author", "target": "Work", "relation": "AUTHORED"}
CITES = {"source": "Work", "target": "Work", "relation": "CITES"}


def _config() -> dict[str, Any]:
    """Works with their files, authorship rows and citation rows, plain."""
    return {
        "schema": {
            "metadata": {"name": "library"},
            "graph": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "Work",
                            "properties": ["id", "title", "year"],
                            "identity": ["id"],
                        },
                        {
                            "name": "Location",
                            "properties": [{"name": "url", "type": "STRING"}],
                            "hash_identity_properties": ["url"],
                        },
                        {
                            "name": "Author",
                            "properties": ["aid", "name"],
                            "identity": ["aid"],
                        },
                    ]
                },
                "edge_config": {
                    "edges": [
                        dict(LOCATED_AT),
                        {**AUTHORED, "properties": ["position"]},
                        {**CITES, "properties": ["context"]},
                    ]
                },
            },
        },
        "ingestion_model": {
            "resources": [
                {
                    "name": "works",
                    "pipeline": [
                        {"vertex": "Work"},
                        {
                            "descend": {
                                "key": "files",
                                "pipeline": [{"vertex": "Location"}],
                            }
                        },
                    ],
                },
                {
                    "name": "authorship",
                    "pipeline": [
                        {"vertex": "Author"},
                        {"vertex": "Work", "from": {"id": "work_id"}},
                    ],
                },
                {
                    "name": "citations",
                    "pipeline": [
                        {"vertex": "Work", "from": {"id": "citing"}},
                        {"vertex": "Work", "from": {"id": "cited"}},
                    ],
                },
            ]
        },
    }


SPEC = LiftSpec(
    aggregate={"works": AggregateChoices(deleted="withdrawn", version="updated_at")}
)


def _manifest(config: dict[str, Any] | None = None) -> GraphManifest:
    manifest = GraphManifest.from_config(copy.deepcopy(config or _config()))
    manifest.finish_init()
    return manifest


def _lifted() -> GraphManifest:
    manifest = _manifest()
    lifted = apply_evolution(manifest, plan_lift(manifest, SPEC, aspects=["aggregate"]))
    lifted.finish_init()
    return lifted


def _block(manifest: GraphManifest, resource: str) -> ResourceAggregate:
    model = manifest.require_ingestion_model()
    block = next(r for r in model.resources if r.name == resource).aggregate
    assert block is not None
    return block


def _lifted_config() -> dict[str, Any]:
    return _lifted().to_dict()


def _resource(config: dict[str, Any], name: str) -> dict[str, Any]:
    return next(r for r in config["ingestion_model"]["resources"] if r["name"] == name)


def _refusal(config: dict[str, Any]) -> str:
    with pytest.raises(ValueError) as raised:
        _manifest(config)
    return str(raised.value)


# ── what each resource writes ───────────────────────────────────────────────


def test_a_step_writes_its_from_keys_or_under_full_scope_every_property() -> None:
    manifest = _manifest()
    core = manifest.require_schema().core_schema
    resources = {r.name: r for r in manifest.require_ingestion_model().resources}

    def writes(name: str) -> dict[str, frozenset[str]]:
        return vertex_writes(resources[name], core.vertex_config, {})

    assert writes("works") == {
        "Work": frozenset({"title", "year"}),
        "Location": frozenset({"url"}),
    }
    # The second step naming a type in its level maps only its `from` keys.
    assert writes("authorship") == {
        "Author": frozenset({"name"}),
        "Work": frozenset(),
    }
    # The first copies the record's same-named fields: it seems to write Work.
    assert writes("citations") == {"Work": frozenset({"title", "year"})}


# ── the lift ────────────────────────────────────────────────────────────────


def test_aggregate_is_registered_and_not_lifted_by_default() -> None:
    assert not ASPECTS["aggregate"].needs_spec
    assert "aggregate" not in DEFAULT_ASPECTS


def test_the_lift_narrows_a_foreign_key_then_declares_in_one_op() -> None:
    manifest = _manifest()
    ops = plan_lift(manifest, SPEC, aspects=["aggregate"])

    assert [type(op) for op in ops] == [ReplaceResourcesOp, SetMaintainedOp]
    narrowed = ops[0]
    assert isinstance(narrowed, ReplaceResourcesOp)
    (citations,) = narrowed.resources
    assert citations.name == "citations"
    scopes = [
        step.extraction_scope
        for step in citations.pipeline
        if isinstance(step, VertexActorConfig)
    ]
    assert scopes == ["mapped_only", None]

    declared = ops[1]
    assert isinstance(declared, SetMaintainedOp) and declared.maintained
    assert set(declared.aggregates) == {"works", "authorship", "citations"}
    assert set(declared.member_of) == {"Location"}


def test_the_blocks_place_roots_references_members_and_edge_roots() -> None:
    lifted = _lifted()

    works = _block(lifted, "works")
    assert [(r.type, r.properties) for r in works.vertex_roots] == [
        ("Work", ["title", "year"])
    ]
    assert [e.edge_id for e in works.edges] == [("Work", "Location", "LOCATED_AT")]
    assert (works.deleted, works.version) == ("withdrawn", "updated_at")

    # Work is a reference of authorship: written by key beside its edge.
    authorship = _block(lifted, "authorship")
    assert authorship.root_types == ["Author"]
    assert [e.edge_id for e in authorship.edges] == [("Author", "Work", "AUTHORED")]

    # No vertex root: each edge the resource emits is an edge root.
    citations = _block(lifted, "citations")
    assert citations.vertex_roots == []
    assert [r.edge_id for r in citations.edge_roots] == [("Work", "Work", "CITES")]

    location = lifted.require_schema().core_schema.vertex_config["Location"]
    assert location.member_of is not None
    assert location.member_of.type == "Work"
    assert lifted.maintained


def test_lifting_twice_is_lifting_once() -> None:
    assert plan_lift(_lifted(), SPEC, aspects=["aggregate"]) == []


def test_a_value_a_block_holds_wins_over_the_spec() -> None:
    spec = LiftSpec(aggregate={"works": AggregateChoices(deleted="gone")})
    assert plan_lift(_lifted(), spec, aspects=["aggregate"]) == []


def test_the_lift_is_undone_by_its_inverse() -> None:
    manifest = _manifest()
    ops = plan_lift(manifest, SPEC, aspects=["aggregate"])
    lifted = apply_evolution(manifest, ops, bump_version=False)
    undo, blockers = invert_ops(ops, manifest=manifest)
    assert not blockers
    restored = apply_evolution(lifted, undo, bump_version=False)
    assert canonical_payload(restored) == canonical_payload(manifest)


def _second_title_writer(config: dict[str, Any]) -> None:
    config["ingestion_model"]["resources"].append(
        {
            "name": "titles",
            "pipeline": [
                {
                    "vertex": "Work",
                    "from": {"id": "id", "title": "title"},
                    "extraction_scope": "mapped_only",
                }
            ],
        }
    )


def _orphan_member(config: dict[str, Any]) -> None:
    config["ingestion_model"]["resources"].append(
        {"name": "files", "pipeline": [{"vertex": "Location"}]}
    )


@pytest.mark.parametrize(
    ("edit", "spec", "expected"),
    [
        pytest.param(
            lambda config: None,
            LiftSpec(aggregate={"ghost": AggregateChoices()}),
            "the spec's aggregate section names no resource: ['ghost']",
            id="unknown-resource",
        ),
        pytest.param(
            _second_title_writer,
            SPEC,
            "property Work.title is written by ['works', 'titles']",
            id="two-writers",
        ),
        pytest.param(
            _orphan_member,
            SPEC,
            "files: writes 'Location', a hash type, which no edge joins to a root",
            id="member-without-root",
        ),
    ],
)
def test_a_lift_that_cannot_place_an_element_names_it(
    edit: Callable[[dict[str, Any]], None], spec: LiftSpec, expected: str
) -> None:
    config = _config()
    edit(config)
    with pytest.raises(LiftError) as raised:
        plan_lift(_manifest(config), spec, aspects=["aggregate"])
    assert expected in str(raised.value)


def test_a_lift_refused_for_two_writers_names_every_such_element() -> None:
    config = _config()
    resources = config["ingestion_model"]["resources"]
    citations = next(r for r in resources if r["name"] == "citations")
    resources += [
        {
            "name": "titles",
            "pipeline": [
                {
                    "vertex": "Work",
                    "from": {"id": "id", "title": "title", "year": "year"},
                    "extraction_scope": "mapped_only",
                }
            ],
        },
        {**copy.deepcopy(citations), "name": "recitations"},
    ]
    with pytest.raises(LiftError) as raised:
        plan_lift(_manifest(config), SPEC, aspects=["aggregate"])
    message = str(raised.value)
    for expected in (
        "property Work.title is written by ['works', 'titles']",
        "property Work.year is written by ['works', 'titles']",
        "edge ('Work', 'Work', 'CITES') is written by ['citations', 'recitations']",
    ):
        assert expected in message


def test_the_spec_names_alternative_writers_and_a_block_keeps_the_mark() -> None:
    config = _config()
    _second_title_writer(config)
    marked = AggregateChoices(alternative=["Work"])
    works = SPEC.aggregate["works"].model_copy(update={"alternative": ["Work"]})
    spec = LiftSpec(aggregate={"works": works, "titles": marked})
    plain = _manifest(config)

    lifted = apply_evolution(plain, plan_lift(plain, spec, aspects=["aggregate"]))
    lifted.finish_init()

    for resource in ("works", "titles"):
        assert _block(lifted, resource).vertex_roots[0].alternative
    # Nothing is marked by itself, and a re-lift without the spec keeps the marks.
    assert plan_lift(lifted, aspects=["aggregate"]) == []


@pytest.mark.parametrize("named", ["Author", "Location"])
def test_an_alternative_type_the_resource_does_not_define_is_refused(
    named: str,
) -> None:
    spec = LiftSpec(aggregate={"works": AggregateChoices(alternative=[named])})
    with pytest.raises(LiftError, match=rf"works: the spec marks \['{named}'\]"):
        plan_lift(_manifest(), spec, aspects=["aggregate"])


def test_a_choice_needs_its_owner_property() -> None:
    with pytest.raises(ValueError, match="without owner_property"):
        AggregateChoices.model_validate({"owner_properties": [dict(AUTHORED)]})


def _example_manifests() -> list[pathlib.Path]:
    return sorted(EXAMPLES_DIR.glob("*/manifest*.yaml"))


@pytest.mark.parametrize(
    "path", _example_manifests(), ids=lambda p: f"{p.parent.name}/{p.name}"
)
def test_every_example_the_lift_accepts_loads(path: pathlib.Path) -> None:
    """Accepted: the result loads and a second lift plans nothing. Refused: it names why."""
    manifest = GraphManifest.from_config(yaml.safe_load(path.read_text()))
    manifest.finish_init()
    try:
        ops = plan_lift(manifest, aspects=["aggregate"])
    except LiftError as exc:
        reason = str(exc)
        assert reason.startswith(
            (
                "the aggregate aspect cannot place: ",
                "the lifted manifest does not load: ",
                "cannot lift a manifest with no schema block",
            )
        ), reason
        return
    lifted = apply_evolution(manifest, ops, bump_version=False)
    lifted.finish_init()
    assert lifted.maintained
    assert plan_lift(lifted, aspects=["aggregate"]) == []


# ── the declarations at load, edge roots included ───────────────────────────


def _drifted_group(config: dict[str, Any]) -> None:
    _resource(config, "works")["aggregate"]["defines"] = [
        {"type": "Work", "properties": ["title"]}
    ]


def _dropped_member(config: dict[str, Any]) -> None:
    vertices = config["schema"]["core_schema"]["vertex_config"]["vertices"]
    next(v for v in vertices if v["name"] == "Location").pop("member_of")


def _edge_root_not_written(config: dict[str, Any]) -> None:
    _resource(config, "works")["aggregate"]["defines"].append({"edge": dict(CITES)})


def _edge_root_and_member_edge(config: dict[str, Any]) -> None:
    _resource(config, "citations")["aggregate"]["edges"] = [dict(CITES)]


@pytest.mark.parametrize(
    ("edit", "expected"),
    [
        pytest.param(
            _drifted_group,
            "works: declares property groups {'Work': ['title']}, but its ingestion "
            "model writes {'Work': ['title', 'year']}",
            id="property-group",
        ),
        pytest.param(
            _dropped_member,
            "'Location' is declared no member, but its ingestion model makes it a "
            "member of 'Work'",
            id="member-mark",
        ),
        pytest.param(
            _edge_root_not_written,
            "works: states edge ('Work', 'Work', 'CITES'), which it does not write",
            id="edge-root-not-written",
        ),
        pytest.param(
            _edge_root_and_member_edge,
            "citations: edge ('Work', 'Work', 'CITES') is both an edge root and a "
            "member edge",
            id="edge-root-and-member-edge",
        ),
    ],
)
def test_a_maintained_manifest_declares_exactly_what_its_model_writes(
    edit: Callable[[dict[str, Any]], None], expected: str
) -> None:
    config = _lifted_config()
    edit(config)
    assert expected in _refusal(config)


def test_the_inference_reads_the_choices_but_never_the_placement() -> None:
    manifest = _lifted()
    core = manifest.require_schema().core_schema
    resources = list(manifest.require_ingestion_model().resources)
    produced = manifest.require_ingestion_model().produced_vertex_names()
    inferred = infer_aggregates(core, resources, produced=produced, transforms={})
    assert not inferred.problems
    # Without choices the author's deleted and version are not inferred.
    assert inferred.blocks["works"].deleted is None
    assert inferred.blocks["citations"] == _block(manifest, "citations")


# ── the ops ─────────────────────────────────────────────────────────────────


def test_making_the_manifest_plain_removes_every_declaration_and_inverts() -> None:
    lifted = _lifted()
    op = SetMaintainedOp(maintained=False)
    plain = apply_evolution(lifted, [op], bump_version=False)

    assert not plain.maintained
    assert all(r.aggregate is None for r in plain.require_ingestion_model().resources)
    vertices = plain.require_schema().core_schema.vertex_config.vertices
    assert all(v.member_of is None for v in vertices)

    undo, blockers = invert_ops([op], manifest=lifted)
    assert not blockers
    restored = apply_evolution(plain, undo, bump_version=False)
    assert canonical_payload(restored) == canonical_payload(lifted)


def test_a_maintained_manifest_needs_a_block_per_resource() -> None:
    op = SetMaintainedOp(
        maintained=True,
        aggregates={"works": _block(_lifted(), "works")},
    )
    with pytest.raises(OpRefusal, match=r"missing: \['authorship', 'citations'\]"):
        apply_evolution(_manifest(), [op], bump_version=False)


def _marked_config() -> dict[str, Any]:
    config = _lifted_config()
    config["schema"]["core_schema"]["vertex_config"]["vertices"].append(
        {"name": "Topic", "properties": ["tid"], "identity": ["tid"], "derived": True}
    )
    config["schema"]["core_schema"]["edge_config"]["edges"].append(
        {
            "source": "Author",
            "target": "Author",
            "relation": "COAUTHOR",
            "derived": True,
        }
    )
    return config


def test_making_the_manifest_plain_clears_the_marks_and_its_inverse_restores_them() -> (
    None
):
    marked = _manifest(_marked_config())
    op = SetMaintainedOp(maintained=False)
    plain = apply_evolution(marked, [op], bump_version=False)
    core = plain.require_schema().core_schema
    assert not core.vertex_config["Topic"].derived
    assert not any(edge.derived for _, edge in core.edge_config.items())

    undo, blockers = invert_ops([op], manifest=marked)
    assert not blockers
    assert isinstance(undo[0], SetMaintainedOp)
    assert set(undo[0].marks.vertices) == {"Topic"}
    assert [e.edge_id for e in undo[0].marks.edges] == [
        ("Author", "Author", "COAUTHOR")
    ]
    restored = apply_evolution(plain, undo, bump_version=False)
    assert canonical_payload(restored) == canonical_payload(marked)


def test_a_relift_keeps_the_derived_marks() -> None:
    config = _marked_config()
    del _resource(config, "works")["aggregate"]["deleted"]
    marked = _manifest(config)
    ops = plan_lift(marked, SPEC, aspects=["aggregate"])
    assert [type(op) for op in ops] == [SetMaintainedOp]

    relifted = apply_evolution(marked, ops, bump_version=False)
    core = relifted.require_schema().core_schema
    assert core.vertex_config["Topic"].derived
    assert [e for e, edge in core.edge_config.items() if edge.derived] == [
        ("Author", "Author", "COAUTHOR")
    ]
    assert _block(relifted, "works").deleted == "withdrawn"


def test_a_relift_of_a_block_listed_in_another_order_is_empty() -> None:
    config = _lifted_config()
    group = _resource(config, "works")["aggregate"]["defines"][0]
    group["properties"] = list(reversed(group["properties"]))
    assert plan_lift(_manifest(config), SPEC, aspects=["aggregate"]) == []


def test_set_maintained_carries_no_declarations_when_turning_off() -> None:
    with pytest.raises(ValueError, match="carries none"):
        SetMaintainedOp(maintained=False, aggregates={"works": ResourceAggregate()})


@pytest.mark.parametrize(
    "op",
    [
        pytest.param(
            SetResourceAggregatesOp(aggregates={"works": ResourceAggregate()}),
            id="block",
        ),
    ],
)
def test_the_edit_ops_refuse_a_plain_manifest(op: Any) -> None:
    with pytest.raises(OpRefusal, match="edits a maintained manifest") as raised:
        apply_evolution(_manifest(), [op], bump_version=False)
    assert raised.value.check == "not-applicable"


def test_an_edit_that_leaves_the_declarations_wrong_is_refused() -> None:
    block = ResourceAggregate.model_validate(
        {
            **_block(_lifted(), "works").to_dict(),
            "defines": [{"type": "Work", "properties": ["title"]}],
        }
    )
    op = SetResourceAggregatesOp(aggregates={"works": block})
    with pytest.raises(OpRefusal, match="declares property groups") as raised:
        apply_evolution(_lifted(), [op], bump_version=False)
    assert raised.value.check == "invalid-result"


def test_an_edit_that_keeps_the_declarations_right_applies_and_inverts() -> None:
    lifted = _lifted()
    block = _block(lifted, "works").model_copy(update={"deleted": "gone"})
    op = SetResourceAggregatesOp(aggregates={"works": block})
    edited = apply_evolution(lifted, [op], bump_version=False)
    assert _block(edited, "works").deleted == "gone"

    undo, blockers = invert_ops([op], manifest=lifted)
    assert not blockers
    restored = apply_evolution(edited, undo, bump_version=False)
    assert canonical_payload(restored) == canonical_payload(lifted)


# ── link tables: edge roots beside a vertex root ───────────────────────────

AUTHORED_ID = ("Author", "Work", "AUTHORED")

LINKS = LiftSpec(
    aggregate={
        "works": AggregateChoices(deleted="withdrawn", version="updated_at"),
        "authorship": AggregateChoices(
            deleted="unlinked", edge_roots=[EdgeRef.of(AUTHORED_ID)]
        ),
    }
)


def _linked() -> GraphManifest:
    manifest = _manifest()
    lifted = apply_evolution(
        manifest, plan_lift(manifest, LINKS, aspects=["aggregate"])
    )
    lifted.finish_init()
    return lifted


def test_a_link_table_s_edge_is_a_root_beside_its_vertex_root() -> None:
    block = _block(_linked(), "authorship")
    assert block.root_types == ["Author"]
    assert [root.edge_id for root in block.edge_roots] == [AUTHORED_ID]
    assert block.edges == []


def test_a_relift_keeps_the_link_table_s_edge_roots() -> None:
    lifted = _linked()
    assert plan_lift(lifted, SPEC, aspects=["aggregate"]) == []


@pytest.mark.parametrize(
    ("edge", "expected"),
    [
        pytest.param(
            CITES,
            "names ('Work', 'Work', 'CITES') an edge root, but writes no such edge",
            id="not-written",
        ),
        pytest.param(
            LOCATED_AT,
            "names ('Work', 'Location', 'LOCATED_AT') an edge root, but it is a via edge",
            id="via-edge",
        ),
    ],
)
def test_an_edge_root_the_lift_cannot_place_is_named(
    edge: dict[str, Any], expected: str
) -> None:
    spec = LiftSpec(
        aggregate={"works": AggregateChoices(edge_roots=[EdgeRef.model_validate(edge)])}
    )
    with pytest.raises(LiftError, match=re.escape(expected)):
        plan_lift(_manifest(), spec, aspects=["aggregate"])


# ── container writers ──────────────────────────────────────────────────────

DERIVED_FROM = {"source": "Assertion", "target": "SourceRecord", "relation": "FROM"}
ABOUT = {"source": "SourceRecord", "target": "Work", "relation": "ABOUT"}
LANDING = LiftSpec(container_writers={"landing": {"defines": ["SourceRecord"]}})


def _landed_config() -> dict[str, Any]:
    """The library with source records and their assertions, which no resource writes."""
    config = _config()
    graph = config["schema"]["graph"]
    graph["vertex_config"]["vertices"] += [
        {
            "name": "SourceRecord",
            "properties": ["uid", "text"],
            "identity": ["uid"],
        },
        {
            "name": "Assertion",
            "properties": [{"name": "claim", "type": "STRING"}],
            "hash_identity_properties": ["claim"],
        },
    ]
    graph["edge_config"]["edges"] += [dict(DERIVED_FROM), dict(ABOUT)]
    return config


def _landed() -> GraphManifest:
    manifest = _manifest(_landed_config())
    out = apply_evolution(manifest, plan_lift(manifest, LANDING, aspects=["aggregate"]))
    out.finish_init()
    return out


def test_the_lift_completes_a_container_writer_from_its_roots() -> None:
    landed = _landed()
    (writer,) = landed.require_ingestion_model().container_writers
    assert writer.name == "landing"
    assert [(r.type, r.properties) for r in writer.aggregate.vertex_roots] == [
        ("SourceRecord", ["text"])
    ]
    assert [e.edge_id for e in writer.aggregate.edges] == [
        ("Assertion", "SourceRecord", "FROM"),
        ("SourceRecord", "Work", "ABOUT"),
    ]
    member_of = landed.require_schema().core_schema.vertex_config["Assertion"].member_of
    assert member_of is not None and member_of.type == "SourceRecord"
    assert member_of.via.edge_id == ("Assertion", "SourceRecord", "FROM")


def test_lifting_a_container_writer_twice_is_lifting_once() -> None:
    assert plan_lift(_landed(), LANDING, aspects=["aggregate"]) == []


def test_a_relift_without_the_writer_in_the_spec_keeps_it() -> None:
    landed = _landed()
    assert plan_lift(landed, LiftSpec(), aspects=["aggregate"]) == []


def test_the_container_writer_lift_is_undone_by_its_inverse() -> None:
    manifest = _manifest(_landed_config())
    ops = plan_lift(manifest, LANDING, aspects=["aggregate"])
    undo, blockers = invert_ops(ops, manifest=manifest)
    assert not blockers
    lifted = apply_evolution(manifest, ops, bump_version=False)
    restored = apply_evolution(lifted, undo, bump_version=False)
    assert canonical_payload(restored) == canonical_payload(manifest)


def test_a_container_writer_of_a_resource_root_takes_what_the_resources_leave() -> None:
    config = _landed_config()
    work = config["schema"]["graph"]["vertex_config"]["vertices"][0]
    work["properties"].append("summary")
    works = _resource(config, "works")
    works["pipeline"][0] = {
        "vertex": "Work",
        "from": {"id": "id", "title": "title", "year": "year"},
        "extraction_scope": "mapped_only",
    }
    manifest = _manifest(config)
    spec = LiftSpec(
        container_writers={"landing": {"defines": ["SourceRecord", "Work"]}}
    )
    landed = apply_evolution(manifest, plan_lift(manifest, spec, aspects=["aggregate"]))
    landed.finish_init()

    (writer,) = landed.require_ingestion_model().container_writers
    groups = {r.type: r.properties for r in writer.aggregate.vertex_roots}
    assert groups == {"SourceRecord": ["text"], "Work": ["summary"]}


@pytest.mark.parametrize(
    ("edit", "spec", "message"),
    [
        pytest.param(
            lambda config: None,
            LiftSpec(container_writers={"landing": {"defines": ["Ghost"]}}),
            "container writer 'landing' defines ['Ghost']",
            id="undeclared-root",
        ),
        pytest.param(
            lambda config: config["schema"]["graph"]["edge_config"]["edges"].append(
                {**DERIVED_FROM, "relation": "QUOTED_IN"}
            ),
            LANDING,
            "'Assertion' joins the container writers' roots by several edges",
            id="two-joins",
        ),
        pytest.param(
            lambda config: config["schema"]["graph"]["edge_config"]["edges"].append(
                {"source": "Assertion", "target": "Work", "relation": "ABOUT"}
            ),
            LiftSpec(
                container_writers={
                    "landing": {"defines": ["SourceRecord"]},
                    "works": {"defines": ["Work"]},
                }
            ),
            "'Assertion' joins the container writers' roots by several edges",
            id="joins-to-two-writers-roots",
        ),
    ],
)
def test_a_container_writer_the_lift_cannot_complete_is_refused(
    edit: Callable[[dict[str, Any]], None], spec: LiftSpec, message: str
) -> None:
    config = _landed_config()
    edit(config)
    with pytest.raises(LiftError, match=re.escape(message)):
        plan_lift(_manifest(config), spec, aspects=["aggregate"])


def test_any_aspect_can_fix_the_edge_that_places_its_member(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _landed_config()
    config["schema"]["graph"]["edge_config"]["edges"].append(
        {**DERIVED_FROM, "relation": "QUOTED_IN"}
    )
    quoted = ("Assertion", "SourceRecord", "QUOTED_IN")
    declaring = ASPECTS["state"].model_copy(
        update={"member_via": {"Assertion": quoted}}
    )
    monkeypatch.setitem(
        ASPECTS,
        "provenance",
        ASPECTS["provenance"].model_copy(update={"member_via": {}}),
    )
    monkeypatch.setitem(ASPECTS, "state", declaring)

    manifest = _manifest(config)
    lifted = apply_evolution(
        manifest, plan_lift(manifest, LANDING, aspects=["aggregate"])
    )
    lifted.finish_init()

    member_of = lifted.require_schema().core_schema.vertex_config["Assertion"].member_of
    assert member_of is not None and member_of.via.edge_id == quoted


@pytest.mark.parametrize(
    "roots", [["SourceRecord", "Activity"], ["Activity", "SourceRecord"]]
)
def test_the_provenance_vocabulary_places_an_assertion_under_its_record(
    roots: list[str],
) -> None:
    """Also joined to Activity and Agent, and to SourceRecord as a type it can be about."""
    config = {"schema": _config()["schema"]}
    config["schema"]["graph"]["vertex_config"]["vertices"].append(
        source_record_vertex().to_dict()
    )
    spec = LiftSpec(
        mentions_for=["Work", "SourceRecord"],
        container_writers={"landing": {"defines": roots}},
    )
    manifest = _manifest(config)
    ops = plan_lift(manifest, spec, aspects=["provenance", "aggregate"])
    lifted = apply_evolution(manifest, ops)
    lifted.finish_init()

    member_of = lifted.require_schema().core_schema.vertex_config["Assertion"].member_of
    assert member_of is not None and member_of.type == "SourceRecord"
    assert member_of.via.edge_id == ("Assertion", "SourceRecord", "wasDerivedFrom")
    (writer,) = lifted.require_ingestion_model().container_writers
    stated = {e.edge_id for e in writer.aggregate.edges}
    assert ("Assertion", "Activity", "wasGeneratedBy") in stated
    assert ("Assertion", "Agent", "wasAttributedTo") in stated
    assert plan_lift(lifted, spec, aspects=["provenance", "aggregate"]) == []


def test_set_container_writers_edits_a_writer_and_inverts() -> None:
    landed = _landed()
    op = SetContainerWritersOp(
        writers={
            "landing": ResourceAggregate(
                defines=[{"type": "SourceRecord", "properties": ["text"]}],
                edges=[DERIVED_FROM],
            )
        }
    )
    edited = apply_evolution(landed, [op], bump_version=False)
    (writer,) = edited.require_ingestion_model().container_writers
    assert [e.edge_id for e in writer.aggregate.edges] == [
        ("Assertion", "SourceRecord", "FROM")
    ]

    undo, blockers = invert_ops([op], manifest=landed)
    assert not blockers
    restored = apply_evolution(edited, undo, bump_version=False)
    assert canonical_payload(restored) == canonical_payload(landed)


def _schema_only() -> GraphManifest:
    config = _landed_config()
    return _manifest({"schema": config["schema"]})


def test_a_manifest_without_resources_lifts_to_its_container_writer() -> None:
    manifest = _schema_only()
    ops = plan_lift(manifest, LANDING, aspects=["aggregate"])
    lifted = apply_evolution(manifest, ops, bump_version=False)
    model = lifted.require_ingestion_model()
    assert [w.name for w in model.container_writers] == ["landing"]
    assert plan_lift(lifted, LANDING, aspects=["aggregate"]) == []

    undo, blockers = invert_ops(ops, manifest=manifest)
    assert not blockers
    restored = apply_evolution(lifted, undo, bump_version=False)
    assert restored.ingestion_model is None
    assert canonical_payload(restored) == canonical_payload(manifest)


def test_set_container_writers_creates_and_drops_the_ingestion_block() -> None:
    config = _landed_config()
    vertices = config["schema"]["graph"]["vertex_config"]["vertices"]
    config["schema"]["graph"]["vertex_config"]["vertices"] = [
        v for v in vertices if v["name"] == "SourceRecord"
    ]
    config["schema"]["graph"]["edge_config"]["edges"] = []
    manifest = _manifest({"schema": config["schema"], "maintained": True})
    op = SetContainerWritersOp(
        writers={
            "landing": ResourceAggregate(
                defines=[{"type": "SourceRecord", "properties": ["text"]}]
            )
        }
    )
    written = apply_evolution(manifest, [op], bump_version=False)
    model = written.require_ingestion_model()
    assert [w.name for w in model.container_writers] == ["landing"]

    undo, blockers = invert_ops([op], manifest=manifest)
    assert not blockers
    restored = apply_evolution(written, undo, bump_version=False)
    assert canonical_payload(restored) == canonical_payload(manifest)

    for base, target in ((manifest, written), (written, manifest)):
        ops, warnings = diff_manifests(base, target)
        assert not warnings
        reached = apply_evolution(base, ops, bump_version=False)
        assert canonical_payload(reached) == canonical_payload(target)


def test_set_container_writers_refuses_a_manifest_that_no_longer_loads() -> None:
    op = SetContainerWritersOp(writers={"landing": None})
    with pytest.raises(OpRefusal, match="no writer states its via edge"):
        apply_evolution(_landed(), [op], bump_version=False)


# ── lookups become references ───────────────────────────────────────────────

BY_CODE = {"name": "code", "properties": ["code"]}


def _lookup_config(*steps: dict[str, Any], **work: Any) -> dict[str, Any]:
    """The library with a ``reviews`` resource: an author's review of a looked-up work."""
    config = _config()
    vertices = config["schema"]["graph"]["vertex_config"]["vertices"]
    vertices[0].update(work)
    vertices.append(
        {"name": "Review", "properties": ["rid", "text"], "identity": ["rid"]}
    )
    config["schema"]["graph"]["edge_config"]["edges"].append(
        {"source": "Review", "target": "Work", "relation": "OF"}
    )
    config["ingestion_model"]["resources"].append(
        {
            "name": "reviews",
            "infer_edges": False,
            "pipeline": [
                *steps,
                {"edge": {"from": "Review", "to": "Work", "relation": "OF"}},
            ],
        }
    )
    return config


def _lift(config: dict[str, Any], spec: LiftSpec = SPEC) -> GraphManifest:
    manifest = _manifest(config)
    lifted = apply_evolution(manifest, plan_lift(manifest, spec, aspects=["aggregate"]))
    lifted.finish_init()
    return lifted


def _vertex_steps(manifest: GraphManifest, resource: str) -> list[VertexActorConfig]:
    model = manifest.require_ingestion_model()
    pipeline = next(r for r in model.resources if r.name == resource).pipeline
    return [step for step in pipeline if isinstance(step, VertexActorConfig)]


def test_a_lookup_by_the_primary_key_becomes_a_key_only_reference() -> None:
    lookup = {
        "vertex": "Work",
        "from": {"id": "work_id", "title": "work_title"},
        "lookup_only": True,
    }
    lifted = _lift(_lookup_config({"vertex": "Review"}, lookup))

    _, work = _vertex_steps(lifted, "reviews")
    assert not work.lookup_only
    assert work.from_doc == {"id": "work_id"}
    assert work.extraction_scope == "mapped_only"
    # A record without the key still writes neither the vertex nor its edge.
    assert work.identity_optional
    block = _block(lifted, "reviews")
    assert block.root_types == ["Review"]
    assert [e.edge_id for e in block.edges] == [("Review", "Work", "OF")]
    assert plan_lift(lifted, SPEC, aspects=["aggregate"]) == []


def test_a_lookup_ahead_of_the_records_subject_leaves_its_scope() -> None:
    lookup = {"vertex": "Work", "from": {"id": "work_id"}, "lookup_only": True}
    review = {"vertex": "Review", "from": {"rid": "review_id"}}
    lifted = _lift(_lookup_config(lookup, review))

    _, subject = _vertex_steps(lifted, "reviews")
    # Review copies the record's own fields; as the second step it would not.
    assert subject.extraction_scope == "full"
    assert _block(lifted, "reviews").vertex_roots[0].properties == ["text"]


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        pytest.param(
            _lookup_config(
                {"vertex": "Review"},
                {
                    "vertex": "Work",
                    "from": {"code": "work_code"},
                    "find": "code",
                    "lookup_only": True,
                },
                properties=["id", "title", "year", "code"],
                secondary_identities=[BY_CODE],
            ),
            "reviews: finds 'Work' by 'code'",
            id="secondary-identity",
        ),
        pytest.param(
            _lookup_config(
                {"vertex": "Review"}, {"vertex": "Work", "lookup_only": True}
            ),
            "reviews: looks 'Work' up, and its from does not map ['id']",
            id="key-not-mapped",
        ),
        pytest.param(
            _lookup_config(
                {"vertex": "Review"},
                {"transform": {"rename": {"work_year": "year"}}},
                {"vertex": "Work", "from": {"id": "work_id"}, "lookup_only": True},
            ),
            "reviews: looks 'Work' up, and the transforms beside it write its ['year']",
            id="filled-by-a-transform",
        ),
        pytest.param(
            _lookup_config(
                {"vertex": "Review"},
                {
                    "vertex_router": {
                        "type_field": "kind",
                        "type_map": {"work": "Work"},
                        "type_map_only": True,
                        "lookup_only": True,
                    }
                },
            ),
            "reviews: a vertex_router looks its records up",
            id="router",
        ),
    ],
)
def test_a_lookup_that_names_no_key_is_refused(
    config: dict[str, Any], expected: str
) -> None:
    with pytest.raises(LiftError) as raised:
        plan_lift(_manifest(config), SPEC, aspects=["aggregate"])
    assert expected in str(raised.value)


# ── derived types the spec names ────────────────────────────────────────────

DERIVED = {"vertices": ["Author"], "edges": [dict(AUTHORED)]}


def test_the_spec_names_the_derived_types() -> None:
    spec = LiftSpec.model_validate({"aggregate": SPEC.aggregate, "derived": DERIVED})
    config = _config()
    # An authorship row then holds only supports: its work carries them.
    lifted = _lift(config, spec)

    core = lifted.require_schema().core_schema
    assert core.vertex_config["Author"].derived
    assert [e for e, edge in core.edge_config.items() if edge.derived] == [
        ("Author", "Work", "AUTHORED")
    ]
    block = _block(lifted, "authorship")
    assert [(r.type, r.properties) for r in block.vertex_roots] == [("Work", [])]
    assert block.edges == []
    assert plan_lift(lifted, spec, aspects=["aggregate"]) == []
    # The marks stay with a re-lift whose spec names none.
    assert plan_lift(lifted, SPEC, aspects=["aggregate"]) == []


def test_an_end_of_a_derived_edge_is_a_reference_beside_a_root() -> None:
    config = _lookup_config(
        {"vertex": "Review"}, {"vertex": "Work", "from": {"id": "work_id"}}
    )
    of = {"source": "Review", "target": "Work", "relation": "OF"}
    spec = LiftSpec.model_validate(
        {"aggregate": SPEC.aggregate, "derived": {"edges": [of]}}
    )
    block = _block(_lift(config, spec), "reviews")
    assert block.root_types == ["Review"]
    assert block.edges == []


@pytest.mark.parametrize(
    ("derived", "expected"),
    [
        ({"vertices": ["Ghost"]}, "names no type of the schema: ['Ghost']"),
        (
            {"edges": [{**AUTHORED, "relation": "WROTE"}]},
            "names no edge of the schema: [('Author', 'Work', 'WROTE')]",
        ),
    ],
)
def test_an_unknown_derived_type_is_refused(
    derived: dict[str, Any], expected: str
) -> None:
    spec = LiftSpec.model_validate({"derived": derived})
    with pytest.raises(LiftError, match=re.escape(expected)):
        plan_lift(_manifest(), spec, aspects=["aggregate"])


def test_a_derived_type_is_named_once() -> None:
    with pytest.raises(ValueError, match="more than once"):
        LiftSpec.model_validate({"derived": {"vertices": ["Author", "Author"]}})


# ── a relation read through a closed map ────────────────────────────────────


@pytest.mark.parametrize("closed", [True, False])
def test_a_relation_read_through_a_closed_map_is_its_listed_edges(closed: bool) -> None:
    config = _config()
    edges = config["schema"]["graph"]["edge_config"]["edges"]
    edges.append({"source": "Work", "target": "Work", "relation": "EXTENDS"})
    _resource(config, "citations").update(
        infer_edges=False,
        pipeline=[
            {"vertex": "Work", "from": {"id": "citing"}},
            {"vertex": "Work", "from": {"id": "cited"}},
            {
                "edge": {
                    "from": "Work",
                    "to": "Work",
                    "relation_field": "kind",
                    "relation_map": {"cites": "CITES", "extends": "EXTENDS"},
                    "relation_map_only": closed,
                }
            },
        ],
    )
    if not closed:
        with pytest.raises(LiftError, match="whose relation a step reads"):
            _lift(config)
        return
    block = _block(_lift(config), "citations")
    assert [r.edge_id for r in block.edge_roots] == [
        ("Work", "Work", "CITES"),
        ("Work", "Work", "EXTENDS"),
    ]
