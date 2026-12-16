"""The one walk the evolution rewrites share: scope, rebuilding, and addressed edits."""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest

from graflo.architecture.contract.ingestion.steps import (
    ActorConfig,
    DescendActorConfig,
    TransformActorConfig,
    VertexActorConfig,
    as_actor_step,
)
from graflo.architecture.evolution.pipeline_fold import (
    Scope,
    fold_pipeline,
    replace_at,
    revised,
)

EVOLUTION = Path(__file__).parents[2] / "graflo" / "architecture" / "evolution"


def _steps(*payloads: dict[str, Any]) -> list[ActorConfig]:
    return [as_actor_step(payload) for payload in payloads]


PIPELINE = _steps(
    {"vertex": "person"},
    {"transform": {"rename": {"n": "name"}}},
    {
        "descend": {
            "key": "orders",
            "pipeline": [
                {"vertex": "order"},
                {"transform": {"rename": {"t": "total"}}},
                {"descend": {"key": "lines", "pipeline": [{"vertex": "line"}]}},
            ],
        }
    },
)


def _scopes(pipeline: list[ActorConfig], **kwargs: Any) -> dict[str, frozenset[str]]:
    """The classes in scope at each transform, keyed by its first rename value."""
    seen: dict[str, frozenset[str]] = {}

    def record(step: ActorConfig, scope: Scope) -> ActorConfig:
        if isinstance(step, TransformActorConfig) and step.rename:
            seen[next(iter(step.rename.values()))] = scope.vertices
        return step

    fold_pipeline(pipeline, record, **kwargs)
    return seen


class TestScope:
    def test_a_level_sees_its_own_classes_and_those_around_it(self) -> None:
        assert _scopes(PIPELINE) == {
            "name": frozenset({"person"}),
            "total": frozenset({"person", "order"}),
        }

    def test_classes_from_outside_the_pipeline_are_in_scope_everywhere(self) -> None:
        scopes = _scopes(PIPELINE, available={"tenant"})
        assert all("tenant" in classes for classes in scopes.values())

    def test_an_unbounded_router_brings_every_declared_class(self) -> None:
        pipeline = _steps(
            {"vertex_router": {"type_field": "kind"}},
            {"transform": {"rename": {"n": "name"}}},
        )
        assert _scopes(pipeline, declared={"a", "b"}) == {"name": frozenset({"a", "b"})}


class TestFold:
    def test_an_unchanged_pipeline_comes_back_as_the_same_steps(self) -> None:
        out = fold_pipeline(PIPELINE, lambda step, _scope: step)
        assert all(new is old for new, old in zip(out, PIPELINE, strict=True))

    def test_a_change_deep_down_rebuilds_only_the_descends_above_it(self) -> None:
        def rename_line(step: ActorConfig, _scope: Scope) -> ActorConfig:
            if isinstance(step, VertexActorConfig) and step.vertex == "line":
                return revised(step, vertex="item")
            return step

        out = fold_pipeline(PIPELINE, rename_line)
        assert out[0] is PIPELINE[0]
        outer = out[2]
        assert isinstance(outer, DescendActorConfig) and outer is not PIPELINE[2]
        assert isinstance(PIPELINE[2], DescendActorConfig)
        assert outer.pipeline[0] is PIPELINE[2].pipeline[0]
        inner = outer.pipeline[2]
        assert isinstance(inner, DescendActorConfig)
        assert inner.pipeline[0] == VertexActorConfig(vertex="item")

    def test_a_step_may_become_several_or_none(self) -> None:
        def split_or_drop(step: ActorConfig, _scope: Scope) -> Any:
            if isinstance(step, VertexActorConfig) and step.vertex == "person":
                return [step, revised(step, vertex="contact")]
            if isinstance(step, TransformActorConfig):
                return None
            return step

        out = fold_pipeline(PIPELINE[:2], split_or_drop)
        assert out == _steps({"vertex": "person"}, {"vertex": "contact"})

    def test_drop_emptied_drops_only_a_descend_the_fold_emptied(self) -> None:
        pipeline = _steps(
            {"descend": {"key": "a", "pipeline": [{"vertex": "x"}]}},
            {"descend": {"key": "b", "pipeline": []}},
        )

        def drop_vertices(step: ActorConfig, _scope: Scope) -> ActorConfig | None:
            return None if isinstance(step, VertexActorConfig) else step

        kept = fold_pipeline(pipeline, drop_vertices, drop_emptied=True)
        assert kept == pipeline[1:]
        assert len(fold_pipeline(pipeline, drop_vertices)) == 2


class TestRevised:
    def test_an_equal_change_is_no_change(self) -> None:
        step = VertexActorConfig(vertex="person")
        assert revised(step, vertex="person") is step

    def test_a_change_is_validated(self) -> None:
        step = as_actor_step({"vertex_router": {"type_field": "kind"}})
        with pytest.raises(ValueError, match="at least one class"):
            revised(step, vertex_types=[])


class TestReplaceAt:
    def test_the_addressed_level_is_replaced(self) -> None:
        out = replace_at(
            PIPELINE, [2, 2], lambda level: [*level, *_steps({"vertex": "sku"})]
        )
        outer = out[2]
        assert isinstance(outer, DescendActorConfig)
        inner = outer.pipeline[2]
        assert isinstance(inner, DescendActorConfig)
        assert [
            s.vertex for s in inner.pipeline if isinstance(s, VertexActorConfig)
        ] == [
            "line",
            "sku",
        ]
        assert out[0] is PIPELINE[0]

    @pytest.mark.parametrize(
        ("path", "message"),
        [([7], "out of range"), ([0], "not a descend")],
    )
    def test_a_path_that_does_not_resolve_is_refused(
        self, path: list[int], message: str
    ) -> None:
        with pytest.raises(ValueError, match=message):
            replace_at(PIPELINE, path, lambda level: level)


def test_no_evolution_module_edits_steps_as_dicts() -> None:
    """Steps reach the evolution engine as models, and stay models there."""
    offenders = []
    for path in EVOLUTION.rglob("*.py"):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module is not None:
                imported = {alias.name for alias in node.names}
                if node.module.endswith("pipeline_dicts") or (
                    "normalize_actor_step" in imported
                ):
                    offenders.append(f"{path.relative_to(EVOLUTION)}:{node.lineno}")
    assert offenders == []


def test_removing_a_vertex_drops_a_nested_link_to_its_role() -> None:
    """A link left addressing an unfilled role goes, even when its step stays."""
    from graflo.architecture.contract.ingestion.steps import EdgeActorConfig
    from graflo.architecture.evolution.rewrite import (
        rewrite_remove_vertices_in_pipeline,
    )

    pipeline = _steps(
        {"vertex": "a", "role": "x"},
        {"vertex": "b", "role": "y"},
        {"vertex": "c", "role": "z"},
        {
            "descend": {
                "key": "items",
                "pipeline": [
                    {"vertex": "d"},
                    {
                        "edge": {
                            "links": [
                                {"source_role": "x", "target_role": "y"},
                                {"source_role": "x", "target_role": "z"},
                            ]
                        }
                    },
                ],
            }
        },
    )
    out = rewrite_remove_vertices_in_pipeline(pipeline, {"c"})
    descend = out[-1]
    assert isinstance(descend, DescendActorConfig)
    edge = descend.pipeline[-1]
    assert isinstance(edge, EdgeActorConfig)
    assert [(link.source_role, link.target_role) for link in edge.links or []] == [
        ("x", "y")
    ]
