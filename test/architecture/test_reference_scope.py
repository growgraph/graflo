"""Which row columns a vertex step fills by name: the level's subject and its references."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from graflo.architecture.contract.ingestion.steps import VertexActorConfig
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import RemoveVerticesOp, apply_evolution
from graflo.hq.document_caster import DocumentCaster
from graflo.hq.ingestion_parameters import IngestionParams

EMPLOYEE = {
    "name": "Employee",
    "properties": ["id", "email", "name"],
    "identity": ["id"],
    "secondary_identities": [{"name": "by_email", "properties": ["email"]}],
}
DEPARTMENT = {"name": "Department", "properties": ["id", "name"], "identity": ["id"]}
ROWS = [
    {"id": 1, "email": "a@x", "name": "Ann", "manager_id": None, "dept_id": 9},
    {"id": 2, "email": "b@x", "name": "Bob", "manager_id": 1, "dept_id": 9},
]


def _manifest(
    pipeline: list[dict[str, Any]],
    vertices: list[dict[str, Any]],
    edges: list[dict[str, Any]] | None = None,
) -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "org"},
                "graph": {
                    "vertex_config": {"vertices": vertices},
                    "edge_config": {"edges": edges or []},
                },
            },
            "ingestion_model": {
                "resources": [{"name": "employees", "pipeline": pipeline}]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _vertices(manifest: GraphManifest, rows: list[dict[str, Any]]) -> dict[str, list]:
    caster = DocumentCaster(manifest.require_ingestion_model())
    try:
        result = asyncio.run(
            caster.cast_batch(rows, "employees", params=IngestionParams())
        )
    finally:
        caster.close()
    return {
        name: _sorted([dict(doc) for doc in docs])
        for name, docs in result.graph.vertices.items()
    }


def _sorted(docs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(docs, key=lambda doc: sorted(doc.items()))


def _manager_vertices(lookup: dict[str, Any]) -> list[dict[str, Any]]:
    manifest = _manifest(
        [
            {"vertex": "Employee", "role": "employee"},
            {"vertex": "Employee", "role": "manager", **lookup},
        ],
        [EMPLOYEE],
    )
    return _vertices(manifest, ROWS)["Employee"]


def test_a_reference_takes_only_what_its_from_names() -> None:
    """The manager is not given the employee's email and name."""
    assert _manager_vertices({"from": {"id": "manager_id"}}) == _sorted(
        [
            {"email": "a@x", "id": 1, "name": "Ann"},
            {"email": "b@x", "id": 2, "name": "Bob"},
            {"id": 1},
        ]
    )


def test_a_reference_by_lookup_key_takes_no_key_of_the_row() -> None:
    """Bob's id never travels with his manager's email, so Bob keeps his own.

    The manager document carries the lookup key alone, which matches an
    endpoint and writes no vertex of its own.
    """
    rows = [dict(row, manager_email="a@x" if row["id"] == 2 else None) for row in ROWS]
    manifest = _manifest(
        [
            {"vertex": "Employee", "role": "employee"},
            {
                "vertex": "Employee",
                "role": "manager",
                "from": {"email": "manager_email"},
            },
        ],
        [EMPLOYEE],
    )
    assert _vertices(manifest, rows)["Employee"] == _sorted(
        [
            {"email": "a@x", "id": 1, "name": "Ann"},
            {"email": "b@x", "id": 2, "name": "Bob"},
        ]
    )


def test_a_reference_to_another_class_takes_none_of_the_row_s_columns() -> None:
    manifest = _manifest(
        [{"vertex": "Employee"}, {"vertex": "Department", "from": {"id": "dept_id"}}],
        [EMPLOYEE, DEPARTMENT],
    )
    assert _vertices(manifest, ROWS[:1])["Department"] == [{"id": 9}]


def test_the_first_step_fills_from_the_row_whatever_its_from() -> None:
    """A record's own entity with a renamed key, ahead of a reference read by name."""
    person = {"name": "Person", "properties": ["pid", "name"], "identity": ["pid"]}
    country = {"name": "Country", "properties": ["code"], "identity": ["code"]}
    manifest = _manifest(
        [{"vertex": "Person", "from": {"pid": "person_id"}}, {"vertex": "Country"}],
        [person, country],
    )
    rows = [{"person_id": 5, "name": "Eve", "code": "FR"}]
    assert _vertices(manifest, rows) == {
        "Person": [{"name": "Eve", "pid": 5}],
        "Country": [{"code": "FR"}],
    }


@pytest.mark.parametrize(
    ("first", "expected"),
    [
        pytest.param({}, [{"id": 9, "name": "Ann"}], id="first step: the subject"),
        pytest.param(
            {"extraction_scope": "mapped_only"}, [{"id": 9}], id="mapped_only stated"
        ),
    ],
)
def test_a_reference_declared_first_is_the_subject_unless_it_says_otherwise(
    first: dict[str, Any], expected: list[dict[str, Any]]
) -> None:
    manifest = _manifest(
        [
            {"vertex": "Department", "from": {"id": "dept_id"}, **first},
            {"vertex": "Employee"},
        ],
        [EMPLOYEE, DEPARTMENT],
    )
    assert _vertices(manifest, ROWS[:1])["Department"] == expected


def test_a_stated_full_scope_fills_a_reference_from_the_row() -> None:
    manifest = _manifest(
        [
            {"vertex": "Employee"},
            {
                "vertex": "Department",
                "from": {"id": "dept_id"},
                "extraction_scope": "full",
            },
        ],
        [EMPLOYEE, DEPARTMENT],
    )
    assert _vertices(manifest, ROWS[:1])["Department"] == [{"id": 9, "name": "Ann"}]


def test_a_router_after_the_subject_routes_references() -> None:
    """A polymorphic reference: the router reads another entity's key."""
    manifest = _manifest(
        [
            {"vertex": "Employee"},
            {
                "vertex_router": {
                    "type_field": "target_type",
                    "from": {"id": "target_id"},
                    "role": "target",
                }
            },
        ],
        [EMPLOYEE, DEPARTMENT],
    )
    rows = [dict(ROWS[0], target_type="Department", target_id=9)]
    assert _vertices(manifest, rows)["Department"] == [{"id": 9}]


def test_removing_the_subject_keeps_a_reference_a_reference() -> None:
    """The step promoted to the level's first states the scope it ran under."""
    manifest = _manifest(
        [
            {"vertex": "Employee"},
            {"vertex": "Department", "from": {"id": "dept_id"}},
            {"vertex": "Employee", "role": "manager", "from": {"id": "manager_id"}},
        ],
        [
            EMPLOYEE,
            DEPARTMENT,
            {"name": "Team", "properties": ["id"], "identity": ["id"]},
        ],
    )
    evolved = apply_evolution(manifest, [RemoveVerticesOp(names=["Team"])])
    removed = apply_evolution(manifest, [RemoveVerticesOp(names=["Employee"])])
    level = removed.require_ingestion_model().resources[0].pipeline
    assert level == [
        VertexActorConfig.model_validate(
            {
                "vertex": "Department",
                "from": {"id": "dept_id"},
                "extraction_scope": "mapped_only",
            }
        )
    ]
    assert evolved.require_ingestion_model().resources[0].pipeline == (
        manifest.require_ingestion_model().resources[0].pipeline
    )
