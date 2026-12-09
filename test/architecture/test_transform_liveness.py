"""Removing what a transform feeds removes the transform, and only then."""

from __future__ import annotations

import asyncio
from typing import Any

from graflo.architecture.contract.ingestion.steps import TransformActorConfig
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    ProjectManifestOp,
    RemoveVertexPropertiesOp,
    apply_evolution,
)
from graflo.hq.document_caster import DocumentCaster
from graflo.hq.ingestion_parameters import IngestionParams

PERSON = {"name": "person", "properties": ["id", "email", "name"], "identity": ["id"]}
CITY = {"name": "city", "properties": ["id", "label"], "identity": ["id"]}
RENAME_MAIL = {"transform": {"rename": {"mail": "email"}}}
ROWS = [{"id": 1, "mail": "a@x", "name": "Ann", "town": {"id": 7, "label": "Oslo"}}]


def _manifest(
    pipeline: list[dict[str, Any]],
    vertices: list[dict[str, Any]] | None = None,
    edges: list[dict[str, Any]] | None = None,
) -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "people"},
                "graph": {
                    "vertex_config": {"vertices": vertices or [PERSON]},
                    "edge_config": {"edges": edges or []},
                },
            },
            "ingestion_model": {"resources": [{"name": "rows", "pipeline": pipeline}]},
        }
    )
    manifest.finish_init()
    return manifest


def _transforms(manifest: GraphManifest) -> list[TransformActorConfig]:
    def walk(steps: list[Any]) -> list[TransformActorConfig]:
        found = []
        for step in steps:
            if isinstance(step, TransformActorConfig):
                found.append(step)
            found.extend(walk(getattr(step, "pipeline", [])))
        return found

    return walk(manifest.require_ingestion_model().resources[0].pipeline)


def _remove(manifest: GraphManifest, removals: dict[str, list[str]]) -> GraphManifest:
    return apply_evolution(
        manifest, [RemoveVertexPropertiesOp(removals=removals)], bump_version=False
    )


def _vertices(manifest: GraphManifest) -> dict[str, list[dict[str, Any]]]:
    caster = DocumentCaster(manifest.require_ingestion_model())
    try:
        result = asyncio.run(caster.cast_batch(ROWS, "rows", params=IngestionParams()))
    finally:
        caster.close()
    return {
        name: [dict(d) for d in docs] for name, docs in result.graph.vertices.items()
    }


def test_a_transform_feeding_only_a_removed_property_goes() -> None:
    manifest = _manifest([RENAME_MAIL, {"vertex": "person"}])

    pruned = _remove(manifest, {"person": ["email"]})

    assert _transforms(pruned) == []
    assert _vertices(pruned) == {"person": [{"id": 1, "name": "Ann"}]}


def test_a_transform_another_step_still_reads_stays() -> None:
    account = {"name": "account", "properties": ["id", "email"], "identity": ["id"]}
    manifest = _manifest(
        [RENAME_MAIL, {"vertex": "person"}, {"vertex": "account"}],
        vertices=[PERSON, account],
    )

    kept = _remove(manifest, {"person": ["email"]})

    assert len(_transforms(kept)) == 1


def test_a_transform_an_edge_weight_reads_stays() -> None:
    manifest = _manifest(
        [
            RENAME_MAIL,
            {"vertex": "person"},
            {"key": "town", "pipeline": [{"vertex": "city"}]},
        ],
        vertices=[PERSON, CITY],
        edges=[{"source": "person", "target": "city", "properties": ["email"]}],
    )

    kept = _remove(manifest, {"person": ["email"]})

    assert len(_transforms(kept)) == 1


def test_a_chain_of_transforms_feeding_only_the_removed_property_goes() -> None:
    manifest = _manifest(
        [
            {"transform": {"rename": {"mail": "raw_email"}}},
            {"transform": {"rename": {"raw_email": "email"}}},
            {"vertex": "person"},
        ]
    )

    assert _transforms(_remove(manifest, {"person": ["email"]})) == []


def test_a_rename_whose_source_another_step_reads_stays() -> None:
    """Dropping it would hand ``mail`` back to the step that reads it by name."""
    contact = {"name": "contact", "properties": ["id", "mail"], "identity": ["id"]}
    manifest = _manifest(
        [RENAME_MAIL, {"vertex": "person"}, {"vertex": "contact"}],
        vertices=[PERSON, contact],
    )

    assert len(_transforms(_remove(manifest, {"person": ["email"]}))) == 1


def test_a_transform_dead_before_the_op_stays_at_a_level_it_does_not_reach() -> None:
    manifest = _manifest(
        [
            {"vertex": "person"},
            {
                "key": "town",
                "pipeline": [
                    {"transform": {"rename": {"zip": "postcode"}}},
                    {"vertex": "city"},
                ],
            },
        ],
        vertices=[PERSON, CITY],
    )

    assert len(_transforms(_remove(manifest, {"person": ["email"]}))) == 1


def test_a_projection_drops_a_descend_its_dead_transforms_alone_filled() -> None:
    team = {"name": "team", "properties": ["id"], "identity": ["id"]}
    manifest = _manifest(
        [
            {"vertex": "person"},
            {"vertex": "team", "from": {"id": "team_id"}},
            {
                "key": "town",
                "pipeline": [
                    {"transform": {"rename": {"label": "name"}}},
                    {"vertex": "city"},
                ],
            },
        ],
        vertices=[PERSON, team, CITY],
        edges=[
            {"source": "person", "target": "team"},
            {"source": "person", "target": "city"},
        ],
    )

    projected = apply_evolution(
        manifest,
        [ProjectManifestOp(keep_vertices=["person", "team"])],
        bump_version=False,
    )

    pipeline = projected.require_ingestion_model().resources[0].pipeline
    assert [step.type for step in pipeline] == ["vertex", "vertex"]
