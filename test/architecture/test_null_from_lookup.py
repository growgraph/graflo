"""A vertex step whose ``from`` names its entity, read from a row where that is null."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.hq.document_caster import DocumentCaster
from graflo.hq.ingestion_parameters import IngestionParams

REPORTS_TO = ("Employee", "Employee", "reports_to")


def _manifest(lookup: dict[str, Any], edge: dict[str, Any]) -> GraphManifest:
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "org"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Employee",
                                "properties": ["id", "email", "name"],
                                "identity": ["id"],
                                "secondary_identities": [
                                    {"name": "by_email", "properties": ["email"]}
                                ],
                            }
                        ]
                    },
                    "edge_config": {
                        "edges": [
                            {
                                "source": "Employee",
                                "target": "Employee",
                                "relation": "reports_to",
                            }
                        ]
                    },
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "employees",
                        "pipeline": [
                            {"vertex": "Employee", "role": "employee"},
                            {"vertex": "Employee", "role": "manager", **lookup},
                            {
                                "edge": {
                                    "source_role": "employee",
                                    "target_role": "manager",
                                    "relation": "reports_to",
                                    **edge,
                                }
                            },
                        ],
                    }
                ]
            },
        }
    )
    manifest.finish_init()
    return manifest


def _edges(manifest: GraphManifest, rows: list[dict[str, Any]]) -> list[tuple]:
    caster = DocumentCaster(manifest.require_ingestion_model())
    try:
        result = asyncio.run(
            caster.cast_batch(rows, "employees", params=IngestionParams())
        )
    finally:
        caster.close()
    return [
        (dict(source), dict(target))
        for source, target, *_ in result.graph.edges.get(REPORTS_TO, [])
    ]


@pytest.mark.parametrize(
    ("lookup", "edge", "rows", "expected"),
    [
        pytest.param(
            {"from": {"id": "manager_id"}, "lookup_only": True},
            {},
            [{"id": 1, "manager_id": None}, {"id": 2, "manager_id": 1}],
            [({"id": 2}, {"id": 1})],
            id="by identity",
        ),
        pytest.param(
            {"from": {"email": "manager_email"}, "lookup_only": True},
            {"target_match": "by_email"},
            [
                {"id": 1, "email": "a@x", "manager_email": None},
                {"id": 2, "email": "b@x", "manager_email": "a@x"},
            ],
            [({"id": 2}, {"email": "a@x"})],
            id="by lookup key",
        ),
    ],
)
def test_a_root_row_gets_no_edge_to_itself(
    lookup: dict[str, Any],
    edge: dict[str, Any],
    rows: list[dict[str, Any]],
    expected: list[tuple],
) -> None:
    """A null reference names no entity; the row's own columns do not stand in."""
    assert _edges(_manifest(lookup, edge), rows) == expected


def test_a_from_mapping_no_key_still_reads_the_row_s_identity() -> None:
    """A null non-key column leaves the entity the row's own key names."""
    manifest = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": "people"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Person",
                                "properties": ["id", "name"],
                                "identity": ["id"],
                            }
                        ]
                    },
                    "edge_config": {"edges": []},
                },
            },
            "ingestion_model": {
                "resources": [
                    {
                        "name": "people",
                        "pipeline": [
                            {"vertex": "Person", "from": {"name": "full_name"}}
                        ],
                    }
                ]
            },
        }
    )
    manifest.finish_init()
    caster = DocumentCaster(manifest.require_ingestion_model())
    try:
        result = asyncio.run(
            caster.cast_batch(
                [{"id": 7, "full_name": None}], "people", params=IngestionParams()
            )
        )
    finally:
        caster.close()
    assert [dict(doc) for doc in result.graph.vertices["Person"]] == [{"id": 7}]
