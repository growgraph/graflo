"""Where names live in a manifest: one declaration, and what is derived from it."""

from __future__ import annotations

import typing
from typing import Any

import pytest
from pydantic import BaseModel

from graflo.architecture.contract.ingestion.steps import (
    ActorConfig,
    EdgeActorConfig,
    VertexActorConfig,
    as_actor_step,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.footprint import PROPERTY_NAMES, vertex_slot
from graflo.architecture.evolution.laws import FootprintError
from graflo.architecture.evolution.ops import RenameRelationsOp, RenameVerticesOp
from graflo.architecture.evolution.pipeline_fold import (
    checking_steps,
    fold_pipeline,
    revised,
)
from graflo.architecture.evolution.references import (
    TABLE,
    Context,
    Kind,
    reads,
    references,
    renamed,
)


def _models_in(annotation: Any, found: set[type[BaseModel]]) -> None:
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        found.add(annotation)
        return
    for arg in typing.get_args(annotation):
        _models_in(arg, found)


def _reachable(root: type[BaseModel]) -> set[type[BaseModel]]:
    seen: set[type[BaseModel]] = set()
    todo: list[type[BaseModel]] = [root]
    while todo:
        cls = todo.pop()
        if cls in seen:
            continue
        seen.add(cls)
        for field in cls.model_fields.values():
            found: set[type[BaseModel]] = set()
            _models_in(field.annotation, found)
            todo.extend(found)
    return seen


def test_every_model_a_manifest_reaches_declares_where_it_holds_names() -> None:
    missing = sorted(cls.__qualname__ for cls in _reachable(GraphManifest) - set(TABLE))
    assert missing == []


def _steps(*payloads: dict[str, Any]) -> list[ActorConfig]:
    return [as_actor_step(payload) for payload in payloads]


class TestReads:
    def test_a_vertex_step_reads_its_vertex_and_what_it_maps(self) -> None:
        step = as_actor_step({"vertex": "person", "from": {"name": "full_name"}})
        assert reads(step) == {
            vertex_slot("person"),
            (*vertex_slot("person"), PROPERTY_NAMES),
            (*vertex_slot("person"), "property", "name"),
        }

    def test_an_endpoint_addressed_by_role_reads_what_the_role_holds(self) -> None:
        step = as_actor_step({"edge": {"source_role": "buyer", "to": "order"}})
        held = reads(step, Context(roles={"buyer": frozenset({"person"})}))
        assert vertex_slot("person") in held
        assert vertex_slot("person") not in reads(step)

    def test_a_role_any_class_may_fill_reads_the_vertex_name_space(self) -> None:
        step = as_actor_step({"edge": {"source_role": "who", "to": "order"}})
        assert ("vertex",) in reads(step, Context(roles={"who": None}))

    def test_references_carry_their_owner(self) -> None:
        step = as_actor_step({"vertex": "person", "find": "by_email"})
        assert {(r.kind, r.name, r.owner) for r in references(step)} == {
            (Kind.VERTEX, "person", None),
            (Kind.SECONDARY, "by_email", "person"),
        }


class TestRenamed:
    def test_names_are_mapped_at_once_so_a_swap_holds(self) -> None:
        step = as_actor_step({"edge": {"from": "a", "to": "b", "relation": "r"}})
        out = renamed(step, {Kind.VERTEX: {"a": "b", "b": "a"}})
        assert isinstance(out, EdgeActorConfig)
        assert (out.source, out.target) == ("b", "a")

    def test_a_model_that_names_nothing_renamed_is_the_same_object(self) -> None:
        step = VertexActorConfig(vertex="person")
        assert renamed(step, {Kind.VERTEX: {"order": "purchase"}}) is step

    def test_renamed_keys_that_disagree_are_refused(self) -> None:
        step = as_actor_step(
            {
                "edge": {
                    "from": "a",
                    "to": "c",
                    "source_match": {"a": "by_email", "b": "by_phone"},
                }
            }
        )
        with pytest.raises(ValueError, match="two selectors"):
            renamed(step, {Kind.VERTEX: {"a": "ab", "b": "ab"}})


_MANIFEST: dict[str, Any] = {
    "schema": {
        "metadata": {"name": "renames"},
        "core_schema": {
            "vertex_config": {
                "vertices": [
                    {"name": name, "properties": ["id"], "identity": ["id"]}
                    for name in ("a", "b", "hub")
                ]
            },
            "edge_config": {
                "edges": [
                    {"source": "a", "target": "b", "relation": "knows"},
                    {"source": "a", "target": "b", "relation": "via", "by": "hub"},
                ]
            },
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "r",
                "pipeline": [
                    {"vertex": "a"},
                    {"vertex": "b"},
                    {"edge": {"from": "a", "to": "b", "relation": "knows"}},
                ],
                "sync": {
                    "owns": "a",
                    "edges": [{"source": "a", "target": "b", "relation": "knows"}],
                },
            }
        ]
    },
}


def _renamed_manifest(op: Any) -> GraphManifest:
    manifest = GraphManifest.from_dict(_MANIFEST)
    manifest.finish_init()
    return apply_evolution(manifest, [op], bump_version=False)


class TestRenamesReachEveryReference:
    def test_a_vertex_rename_reaches_the_sync_block(self) -> None:
        sync = (
            _renamed_manifest(RenameVerticesOp(renames={"a": "c"}))
            .require_ingestion_model()
            .resources[0]
            .sync
        )
        assert sync is not None
        assert sync.owns == "c"
        assert [(e.source, e.relation) for e in sync.edges] == [("c", "knows")]

    def test_a_relation_rename_reaches_the_sync_block(self) -> None:
        sync = (
            _renamed_manifest(RenameRelationsOp(renames={"knows": "likes"}))
            .require_ingestion_model()
            .resources[0]
            .sync
        )
        assert sync is not None
        assert [e.relation for e in sync.edges] == ["likes"]

    def test_a_vertex_rename_reaches_the_vertex_an_indirect_edge_is_defined_by(
        self,
    ) -> None:
        schema = _renamed_manifest(
            RenameVerticesOp(renames={"hub": "station"})
        ).require_schema()
        by = {e.relation: e.by for e in schema.core_schema.edge_config.edges}
        assert by["via"] == "station"


class TestStepCheck:
    def test_a_step_changed_without_a_write_reaching_it_is_refused(self) -> None:
        pipeline = _steps({"vertex": "a"}, {"vertex": "b"})

        def leak(step: ActorConfig, _scope: Any) -> ActorConfig:
            if isinstance(step, VertexActorConfig) and step.vertex == "b":
                return revised(step, vertex="c")
            return step

        with checking_steps({vertex_slot("a")}), pytest.raises(FootprintError):
            fold_pipeline(pipeline, leak)

    def test_a_step_changed_by_a_write_it_reads_passes(self) -> None:
        pipeline = _steps({"vertex": "a"})

        def rename(step: ActorConfig, _scope: Any) -> ActorConfig:
            return renamed(step, {Kind.VERTEX: {"a": "c"}})

        with checking_steps({vertex_slot("a"), vertex_slot("c")}):
            assert fold_pipeline(pipeline, rename) == _steps({"vertex": "c"})
