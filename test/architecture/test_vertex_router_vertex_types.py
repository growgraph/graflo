"""``vertex_types``: the classes a ``vertex_router`` may produce.

The list bounds the router's output after ``type_map`` resolves a value, so
two routers on one discriminator column can split its classes between them.
Every evolution op keeps what a router routes: each raw value reaches its old
class renamed, or nothing if that class went. Where the bounded form cannot
say that, the router is closed over the values it accepted.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from graflo.architecture.contract.ingestion.resource import (
    find_vertex_producing_levels,
    pipeline_has_unbounded_router,
    role_reach,
    step_looks_up,
    step_produces_vertices,
)
from graflo.architecture.contract.ingestion.steps.models import (
    ActorConfig,
    DescendActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.ingestion.steps.parse import (
    as_actor_step,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    CanonicalizeOp,
    MergeVerticesOp,
    ProjectManifestOp,
    RemoveVerticesOp,
    RenameVerticesOp,
    apply_evolution,
)
from graflo.architecture.evolution.canonicalize import canonical_payload
from graflo.architecture.evolution.laws.resources import _widen_router_projection
from graflo.architecture.evolution.ops.accept import accept_of
from graflo.architecture.evolution.rewrite import (
    close_routers_in_pipeline,
    evolve_router,
    mark_lookup_only_in_pipeline,
    pass_through_classes,
)
from graflo.hq.document_caster import DocumentCaster
from graflo.hq.ingestion_parameters import IngestionParams
from test.hypothesis_budget import examples

CLASSES = ("Machine", "Line", "Sensor")


def _canonical_step(step):
    return canonical_payload(as_actor_step(step))


#: One column, two routers: the plant router takes machines and lines, the
#: probe router sensors -- spelled ``S`` or by name.
PLANT = {
    "type": "vertex_router",
    "type_field": "kind",
    "role": "plant",
    "from": {"id": "obj"},
    "vertex_types": ["Machine", "Line"],
}
PROBE = {
    "type": "vertex_router",
    "type_field": "kind",
    "role": "probe",
    "from": {"id": "obj"},
    "type_map": {"S": "Sensor"},
    "vertex_types": ["Sensor"],
}
MONITORS = {
    "type": "edge",
    "source_role": "probe",
    "target_role": "plant",
    "relation": "monitors",
}


def _manifest(*steps: dict[str, Any], strict_references: bool = True) -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "plant", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {"name": name, "properties": ["id"], "identity": ["id"]}
                            for name in CLASSES
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {
                                "source": "Sensor",
                                "target": "Machine",
                                "relation": "monitors",
                            },
                            {"source": "Machine", "target": "Line"},
                        ]
                    },
                },
            },
            "ingestion_model": {
                "resources": [{"name": "objects", "pipeline": [*steps]}]
            },
        }
    )
    manifest.finish_init(strict_references=strict_references)
    return manifest


def _cast(manifest: GraphManifest, rows: list[dict[str, Any]]) -> dict[str, list]:
    caster = DocumentCaster(manifest.require_ingestion_model())
    graph = asyncio.run(
        caster.cast_batch(rows, "objects", params=IngestionParams())
    ).graph
    return {
        name: sorted(dict(doc)["id"] for doc in graph.vertices.get(name, []))
        for name in graph.vertices
    }


def _pipeline(manifest: GraphManifest) -> list[ActorConfig]:
    return list(manifest.require_ingestion_model().resources[0].pipeline)


def _router(manifest: GraphManifest, role: str) -> VertexRouterActorConfig:
    return next(
        s
        for s in _pipeline(manifest)
        if isinstance(s, VertexRouterActorConfig) and s.role == role
    )


def _steps(pipeline: list[dict[str, Any]]) -> list[ActorConfig]:
    return [as_actor_step(step) for step in pipeline]


def _as_router(step: dict[str, Any]) -> VertexRouterActorConfig:
    router = as_actor_step(step)
    assert isinstance(router, VertexRouterActorConfig)
    return router


def _rows(*kinds: str) -> list[dict[str, Any]]:
    return [{"kind": kind, "obj": f"{kind.lower()}{i}"} for i, kind in enumerate(kinds)]


class TestRouting:
    def test_two_routers_split_one_column_between_them(self) -> None:
        cast = _cast(
            _manifest(PLANT, PROBE), _rows("Machine", "Line", "S", "Sensor", "Ghost")
        )
        assert cast == {
            "Machine": ["machine0"],
            "Line": ["line1"],
            "Sensor": ["s2", "sensor3"],
        }

    def test_a_table_entry_outside_the_list_is_skipped(self) -> None:
        router = {**PLANT, "type_map": {"S": "Sensor"}}
        assert _cast(_manifest(router), _rows("S", "Line")) == {"Line": ["line1"]}

    def test_with_type_map_only_a_row_passes_both(self) -> None:
        router = {
            **PLANT,
            "type_map": {"M": "Machine", "L": "Line", "S": "Sensor"},
            "type_map_only": True,
            "vertex_types": ["Machine", "Sensor"],
        }
        cast = _cast(_manifest(router), _rows("M", "L", "S", "Machine"))
        assert cast == {"Machine": ["m0"], "Sensor": ["s2"]}

    @pytest.mark.parametrize(
        "router",
        [
            PLANT,
            PROBE,
            {**PROBE, "type_map_only": True},
            {**PLANT, "vertex_types": None, "type_map": {"S": "Sensor"}},
        ],
    )
    def test_the_static_rule_is_the_runtime_rule(self, router) -> None:
        for kind in ("Machine", "Line", "Sensor", "S", "Ghost"):
            routed = _as_router(router).route(kind, CLASSES)
            cast = _cast(_manifest(router), _rows(kind))
            assert list(cast) == ([routed] if routed else [])


class TestValidation:
    def test_the_list_is_a_sorted_set(self) -> None:
        config = VertexRouterActorConfig.model_validate(
            {**PLANT, "vertex_types": ["Line", "Machine", "Line"]}
        )
        assert config.vertex_types == ["Line", "Machine"]

    def test_two_orders_canonicalize_alike(self) -> None:
        forward = _canonical_step({**PLANT, "vertex_types": ["Machine", "Line"]})
        backward = _canonical_step({**PLANT, "vertex_types": ["Line", "Machine"]})
        assert forward == backward

    def test_an_empty_list_is_refused(self) -> None:
        with pytest.raises(ValueError, match="at least one class"):
            VertexRouterActorConfig.model_validate({**PLANT, "vertex_types": []})

    @pytest.mark.parametrize(
        "setting",
        [
            {"lookup_only": ["Sensor"]},
            {"vertex_from_map": {"Sensor": {"id": "obj"}}},
        ],
    )
    def test_a_setting_for_an_unlisted_class_is_refused(self, setting) -> None:
        with pytest.raises(ValueError, match="excludes"):
            VertexRouterActorConfig.model_validate({**PLANT, **setting})

    def test_an_undeclared_class_is_refused(self) -> None:
        with pytest.raises(ValueError, match="Ghost"):
            _manifest(
                {**PLANT, "vertex_types": ["Machine", "Ghost"]},
                strict_references=True,
            )

    def test_a_per_class_selector_the_role_cannot_hold_is_refused(self) -> None:
        edge = {**MONITORS, "target_match": {"Sensor": "identity"}}
        with pytest.raises(ValueError, match="can never hold"):
            _manifest(PLANT, PROBE, edge)


class TestReach:
    @pytest.mark.parametrize(
        ("router", "reach"),
        [
            (PLANT, {"Machine", "Line"}),
            ({**PROBE, "type_map_only": True}, {"Sensor"}),
            (
                {**PLANT, "type_map": {"S": "Sensor"}, "type_map_only": True},
                set(),
            ),
            (
                {"vertex_router": {"type_field": "kind", "vertex_types": ["Machine"]}},
                {"Machine"},
            ),
        ],
    )
    def test_a_bounded_router_reaches_its_list(self, router, reach) -> None:
        model = _as_router(router)
        assert model.reach() == reach
        assert model.reach(CLASSES) == reach
        assert step_produces_vertices(model, known_vertices=CLASSES) == reach
        assert not model.unbounded

    def test_an_unbounded_router_reaches_every_declared_class(self) -> None:
        router = _as_router({"type": "vertex_router", "type_field": "kind"})
        assert router.reach() is None
        assert router.reach(CLASSES) == set(CLASSES)
        assert router.unbounded and router.passes_through

    def test_a_bounded_router_is_an_explicit_producer(self) -> None:
        bare = {"type": "vertex_router", "type_field": "kind"}
        pipeline = _steps([bare, {"descend": {"key": "parts", "pipeline": [PROBE]}}])
        assert find_vertex_producing_levels(
            pipeline, "Sensor", known_vertices=CLASSES
        ) == [[1]]
        assert find_vertex_producing_levels(
            pipeline, "Line", known_vertices=CLASSES
        ) == [[]]

    def test_a_pipeline_of_bounded_routers_does_not_widen(self) -> None:
        assert not pipeline_has_unbounded_router(_steps([PLANT, PROBE]))

    def test_roles_hold_their_routers_reach(self) -> None:
        assert role_reach(_steps([PLANT, PROBE])) == {
            "plant": {"Machine", "Line"},
            "probe": {"Sensor"},
        }

    def test_lookup_only_true_covers_only_the_list(self) -> None:
        router = as_actor_step({**PLANT, "lookup_only": True})
        assert step_looks_up(router, "Machine")
        assert not step_looks_up(router, "Sensor")


# --- the evolution invariant --------------------------------------------------

DECLARED = frozenset({"A", "B", "C", "D"})
RAW = ("a", "b", "c", "A", "B", "C", "D", "N")

_classes = st.sampled_from(sorted(DECLARED))


@st.composite
def _routers(draw) -> VertexRouterActorConfig:
    router: dict[str, Any] = {"type": "vertex_router", "type_field": "kind"}
    table = draw(st.dictionaries(st.sampled_from(RAW[:5]), _classes, max_size=4))
    if table:
        router["type_map"] = table
    if draw(st.booleans()):
        router["type_map_only"] = True
    if draw(st.booleans()):
        router["vertex_types"] = sorted(draw(st.sets(_classes, min_size=1, max_size=3)))
    projections = st.sampled_from([{"id": "x"}, {"id": "y"}, {"id": "x", "n": "z"}])
    if draw(st.booleans()):
        router["from"] = draw(projections)
    projected = draw(
        st.sets(st.sampled_from(router.get("vertex_types") or sorted(DECLARED)))
    )
    if projected:
        router["vertex_from_map"] = {c: draw(projections) for c in sorted(projected)}
    return _as_router(router)


@st.composite
def _class_maps(draw) -> dict[str, str | None]:
    kind = draw(st.sampled_from(["rename", "merge", "remove"]))
    if kind == "rename":
        return {draw(_classes): "N"}
    members = draw(st.sets(_classes, min_size=1, max_size=3))
    if kind == "remove":
        return dict.fromkeys(members)
    target = draw(st.sampled_from([*sorted(members), "N"]))
    return dict.fromkeys(members, target)


def _projection(routers: list[VertexRouterActorConfig], value: str, declared) -> Any:
    """The ``from`` map the router routing *value* applies to its class."""
    for router in routers:
        routed = router.route(value, declared)
        if routed:
            return (router.vertex_from_map or {}).get(routed, router.from_doc)
    return None


def _routes(routers: list[VertexRouterActorConfig], value: str, declared) -> str | None:
    """The class *routers* send *value* to; at most one of them may."""
    routed = [r for router in routers if (r := router.route(value, declared))]
    assert len(routed) <= 1, (value, routers)
    return routed[0] if routed else None


def _after(declared: frozenset[str], mapping: dict[str, str | None]) -> set[str]:
    return (set(declared) - set(mapping)) | {v for v in mapping.values() if v}


class TestEvolutionInvariant:
    @settings(max_examples=examples(400), deadline=None)
    @given(router=_routers(), mapping=_class_maps())
    def test_every_value_routes_to_its_class_renamed(self, router, mapping) -> None:
        evolved = evolve_router(router, mapping, declared=DECLARED)
        reach = router.reach(DECLARED)
        after = _after(DECLARED, mapping)
        for value in RAW:
            was = _routes([router], value, DECLARED)
            now = _routes(evolved, value, after)
            expected = None if was is None else mapping.get(was, was)
            if now == expected:
                # ...and a row still routed keeps the projection it had.
                if now is not None:
                    assert _projection(evolved, value, after) == _projection(
                        [router], value, DECLARED
                    )
                continue
            # A new name may come to route as itself, when the router owned
            # every class renamed onto it.
            owners = {old for old, new in mapping.items() if new == value}
            assert was is None and now == value and value not in DECLARED
            assert reach is not None and owners <= reach

    @settings(max_examples=examples(300), deadline=None)
    @given(
        split=st.sets(_classes, min_size=1, max_size=3),
        mapping=_class_maps(),
    )
    def test_disjoint_routers_stay_disjoint(self, split, mapping) -> None:
        rest = sorted(DECLARED - split)
        if not rest:
            return
        first = _as_router({"type_field": "kind", "vertex_types": sorted(split)})
        second = _as_router({"type_field": "kind", "vertex_types": rest})
        evolved = [
            evolve_router(r, mapping, declared=DECLARED) for r in (first, second)
        ]
        after = _after(DECLARED, mapping)
        for value in RAW:
            routed = [_routes(r, value, after) for r in evolved]
            assert None in routed, (value, evolved)


class TestOps:
    def test_a_rename_renames_the_list_and_keeps_the_old_value(self) -> None:
        renamed = apply_evolution(
            _manifest(PLANT, PROBE), [RenameVerticesOp(renames={"Machine": "Asset"})]
        )
        plant = _router(renamed, "plant")
        assert plant.vertex_types == ["Asset", "Line"]
        assert plant.type_map == {"Machine": "Asset"}
        assert "Machine" not in (_router(renamed, "probe").type_map or {})
        assert _cast(renamed, _rows("Machine")) == {"Asset": ["machine0"]}

    def test_the_shorthand_spelling_is_renamed_in_place(self) -> None:
        shorthand = {
            "vertex_router": {
                "type_field": "kind",
                "role": "plant",
                "vertex_types": ["Machine"],
                "vertex_from_map": {"Machine": {"id": "obj"}},
            }
        }
        renamed = apply_evolution(
            _manifest(shorthand), [RenameVerticesOp(renames={"Machine": "Asset"})]
        )
        dumped = renamed.require_ingestion_model().resources[0].to_dict()
        payload = dumped["pipeline"][0]["vertex_router"]
        assert payload["vertex_types"] == ["Asset"]
        assert payload["vertex_from_map"] == {"Asset": {"id": "obj"}}

    def test_merging_a_listed_class_with_an_unlisted_one_closes_the_router(
        self,
    ) -> None:
        plant = {**PLANT, "vertex_types": ["Machine"]}
        line = {**PLANT, "role": "line", "vertex_types": ["Line"]}
        merged = apply_evolution(
            _manifest(plant, line),
            [
                CanonicalizeOp(
                    vertices={"Line": "Machine", "Machine": "Machine"},
                    accept=accept_of("map-merge", "self-relation"),
                )
            ],
        )
        assert _router(merged, "plant").vertex_types == ["Machine"]
        assert not _router(merged, "plant").type_map_only
        closed = _router(merged, "line")
        assert closed.type_map == {"Line": "Machine"}
        assert closed.type_map_only is True
        # Each row is produced once: the routers still split the column.
        cast = _cast(merged, _rows("Machine", "Line"))
        assert cast == {"Machine": ["line1", "machine0"]}

    def test_merging_classes_the_router_owns_keeps_it_open(self) -> None:
        merged = apply_evolution(
            _manifest(PLANT, PROBE),
            [
                MergeVerticesOp(
                    sources=["Machine", "Line"],
                    into="Unit",
                    accept=accept_of("self-relation"),
                )
            ],
        )
        plant = _router(merged, "plant")
        assert plant.vertex_types == ["Unit"]
        assert plant.type_map == {"Machine": "Unit", "Line": "Unit"}
        assert not plant.type_map_only

    def test_merging_a_looked_up_class_with_a_written_one_is_refused(self) -> None:
        plant = {**PLANT, "lookup_only": ["Machine"]}
        with pytest.raises(ValueError, match="only looks up"):
            apply_evolution(
                _manifest(plant),
                [
                    MergeVerticesOp(
                        sources=["Machine", "Line"],
                        into="Unit",
                        accept=accept_of("self-relation"),
                    )
                ],
            )

    def test_a_removal_trims_the_list(self) -> None:
        trimmed = apply_evolution(
            _manifest(PLANT, PROBE, MONITORS), [RemoveVerticesOp(names=["Line"])]
        )
        assert _router(trimmed, "plant").vertex_types == ["Machine"]

    def test_a_router_left_with_nothing_goes_with_the_edges_on_its_role(
        self,
    ) -> None:
        trimmed = apply_evolution(
            _manifest(PLANT, PROBE, MONITORS), [RemoveVerticesOp(names=["Sensor"])]
        )
        (step,) = _pipeline(trimmed)
        assert isinstance(step, VertexRouterActorConfig) and step.role == "plant"

    def test_a_removed_table_entry_does_not_pass_its_key_through(self) -> None:
        router = {
            "type": "vertex_router",
            "type_field": "kind",
            "role": "any",
            "from": {"id": "obj"},
            "type_map": {"Line": "Machine"},
        }
        trimmed = apply_evolution(
            _manifest(router), [RemoveVerticesOp(names=["Machine"])]
        )
        assert _cast(trimmed, _rows("Line", "Sensor")) == {"Sensor": ["sensor1"]}

    def test_projection_keeps_a_bounded_resource_only_when_its_list_survives(
        self,
    ) -> None:
        kept = apply_evolution(
            _manifest(PROBE), [ProjectManifestOp(keep_vertices=["Sensor", "Machine"])]
        )
        assert _router(kept, "probe").vertex_types == ["Sensor"]
        emptied = apply_evolution(
            _manifest(PROBE), [ProjectManifestOp(keep_vertices=["Machine", "Line"])]
        )
        assert emptied.ingestion_model is None

    def test_field_projection_leaves_a_router_that_cannot_produce_the_class(
        self,
    ) -> None:
        router = _as_router({**PROBE, "keep_properties": ["id"]})
        level: list[ActorConfig] = [router]
        assert (
            _widen_router_projection(
                router, "Machine", ["key"], level=level, vertex_config=None
            )
            is router
        )
        widened = _widen_router_projection(
            router, "Sensor", ["key"], level=level, vertex_config=None
        )
        assert isinstance(widened, VertexRouterActorConfig)
        assert widened.keep_properties == ["id", "key"]

    def test_lookup_marking_skips_a_router_that_cannot_produce_the_class(
        self,
    ) -> None:
        marked = mark_lookup_only_in_pipeline(_steps([PLANT, PROBE]), "Sensor")
        assert isinstance(marked[0], VertexRouterActorConfig)
        assert isinstance(marked[1], VertexRouterActorConfig)
        assert marked[0].lookup_only is False
        assert marked[1].lookup_only == ["Sensor"]

    def test_merge_closes_a_bounded_router_over_its_listed_classes(self) -> None:
        (closed,) = close_routers_in_pipeline(
            _steps([PLANT]), ["Machine", "Line", "Sensor"]
        )
        assert isinstance(closed, VertexRouterActorConfig)
        assert closed.type_map == {"Machine": "Machine", "Line": "Line"}
        assert closed.type_map_only is True

    def test_merging_classes_projected_differently_splits_the_router(self) -> None:
        router = {
            "type": "vertex_router",
            "type_field": "kind",
            "role": "plant",
            "vertex_from_map": {"Machine": {"id": "obj"}, "Line": {"id": "line_no"}},
        }
        merged = apply_evolution(
            _manifest(router),
            [
                MergeVerticesOp(
                    sources=["Machine", "Line"],
                    into="Unit",
                    accept=accept_of("self-relation"),
                )
            ],
        )
        routers = [
            r for r in _pipeline(merged) if isinstance(r, VertexRouterActorConfig)
        ]
        assert len(routers) == len(_pipeline(merged))
        assert [(r.type_map, r.vertex_from_map) for r in routers] == [
            ({"Line": "Unit", "Sensor": "Sensor"}, {"Unit": {"id": "line_no"}}),
            ({"Machine": "Unit"}, {"Unit": {"id": "obj"}}),
        ]
        assert {r.role for r in routers} == {"plant"}
        rows = [
            {"kind": "Machine", "obj": "m1", "line_no": "x"},
            {"kind": "Line", "obj": "x", "line_no": "l1"},
        ]
        assert _cast(merged, rows) == {"Unit": ["l1", "m1"]}


#: An open router mapping one shared ``from`` onto every class it routes.
_SHARED_FROM = {
    "type": "vertex_router",
    "type_field": "kind",
    "from": {"key": "vertex_id", "label": "name"},
}

_DECLARED = {
    "Press": ["key", "label"],
    "Conveyor": ["conveyor_no", "label"],
    "Hose": ["cable_no"],
}


def _close_one(
    pipeline: list[dict[str, Any]], vocabulary: list[str], **kwargs: Any
) -> ActorConfig:
    return close_routers_in_pipeline(_steps(pipeline), vocabulary, **kwargs)[0]


def _closed_router(
    pipeline: list[dict[str, Any]], vocabulary: list[str], **kwargs: Any
) -> VertexRouterActorConfig:
    closed = _close_one(pipeline, vocabulary, **kwargs)
    assert isinstance(closed, VertexRouterActorConfig)
    return closed


class TestClosingKeepsPassThroughProjections:
    """Closing never refuses a ``from`` target the open router skipped per class."""

    def test_a_class_lacking_a_target_keeps_the_part_it_declares(self) -> None:
        closed = _closed_router(
            [_SHARED_FROM], sorted(_DECLARED), declared_properties=_DECLARED
        )

        assert closed.type_map_only is True
        assert closed.vertex_from_map == {
            "Conveyor": {"label": "name"},
            "Hose": {},
        }

    def test_a_class_the_table_already_names_is_left_alone(self) -> None:
        router = {**_SHARED_FROM, "type_map": {"conveyor": "Conveyor"}}

        closed = _closed_router(
            [router], sorted(_DECLARED), declared_properties=_DECLARED
        )

        assert closed.vertex_from_map == {"Hose": {}}

    def test_an_authored_entry_is_kept(self) -> None:
        router = {**_SHARED_FROM, "vertex_from_map": {"Hose": {"cable_no": "id"}}}

        closed = _closed_router(
            [router], sorted(_DECLARED), declared_properties=_DECLARED
        )

        assert closed.vertex_from_map == {
            "Hose": {"cable_no": "id"},
            "Conveyor": {"label": "name"},
        }

    def test_a_bounded_router_already_checked_its_classes(self) -> None:
        router = {**_SHARED_FROM, "vertex_types": ["Press", "Conveyor"]}

        closed = _closed_router(
            [router], sorted(_DECLARED), declared_properties=_DECLARED
        )

        assert closed.vertex_from_map is None

    def test_a_router_under_descend_is_closed_the_same_way(self) -> None:
        pipeline = [{"descend": {"key": "items", "pipeline": [dict(_SHARED_FROM)]}}]

        closed = _close_one(pipeline, ["Press", "Hose"], declared_properties=_DECLARED)

        assert isinstance(closed, DescendActorConfig)
        (router,) = closed.pipeline
        assert isinstance(router, VertexRouterActorConfig)
        assert router.vertex_from_map == {"Hose": {}}

    def test_without_declared_properties_only_the_table_is_closed(self) -> None:
        closed = _closed_router([_SHARED_FROM], sorted(_DECLARED))

        assert closed.vertex_from_map is None
        assert closed.type_map == {name: name for name in sorted(_DECLARED)}

    def test_values_the_side_passed_through_are_followed_through_a_rename(
        self,
    ) -> None:
        router = {**_SHARED_FROM, "type_map": {"Conveyor": "Belt"}}
        declared = {**_DECLARED, "Belt": ["conveyor_no"]}

        closed = _closed_router(
            [router],
            ["Press", "Conveyor"],
            declared_properties=declared,
            pass_through={"Press", "Conveyor"},
        )

        assert closed.vertex_from_map == {"Belt": {}}

    def test_the_side_pass_through_classes_exclude_named_ones(self) -> None:
        bounded = {**_SHARED_FROM, "vertex_types": ["Press"], "role": "b"}
        named = {**_SHARED_FROM, "type_map": {"conveyor": "Conveyor"}, "role": "a"}

        assert pass_through_classes(_steps([named]), sorted(_DECLARED)) == {
            "Press",
            "Hose",
        }
        assert pass_through_classes(_steps([bounded]), sorted(_DECLARED)) == set()
