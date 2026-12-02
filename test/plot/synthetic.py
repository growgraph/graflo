"""A seeded synthetic manifest for timing plots on large, relation-heavy schemas.

The schema has ``vertices`` vertex types and ``relations`` declared edges. A
``parallel`` share of the relations join a pair of types that is already
joined, so the vertex figure has many parallel edges between one pair. Each
resource upserts a few vertex types, so the source figures are not empty.
"""

from __future__ import annotations

import random
from typing import Any

from graflo.architecture.contract.manifest import GraphManifest


def synthetic_manifest_dict(
    *,
    vertices: int = 100,
    relations: int = 1000,
    parallel: float = 0.6,
    fields: int = 6,
    resources: int = 10,
    seed: int = 0,
) -> dict[str, Any]:
    """A manifest document with the given shape, the same for the same arguments.

    Args:
        vertices: Number of vertex types.
        relations: Number of declared edges, each with its own relation name.
        parallel: Share of edges whose (source, target) pair is already joined.
        fields: Properties per vertex type, the first one its identity.
        resources: Resources, each upserting a handful of vertex types.
        seed: Seed of the generator.
    """
    rng = random.Random(seed)
    names = [f"type_{i:03d}" for i in range(vertices)]
    vertex_docs = [
        {
            "name": name,
            "properties": [f"{name}_f{j}" for j in range(fields)],
            "identity": [f"{name}_f0"],
        }
        for name in names
    ]
    pairs: list[tuple[str, str]] = []
    edge_docs = []
    for i in range(relations):
        if pairs and rng.random() < parallel:
            source, target = rng.choice(pairs)
        else:
            source, target = rng.choice(names), rng.choice(names)
            pairs.append((source, target))
        edge_docs.append(
            {"source": source, "target": target, "relation": f"rel_{i:04d}"}
        )
    resource_docs = [
        {
            "name": f"source_{k:02d}",
            "pipeline": [
                {"vertex": name} for name in rng.sample(names, k=min(5, vertices))
            ],
        }
        for k in range(resources)
    ]
    return {
        "schema": {
            "metadata": {
                "name": f"synthetic_{vertices}x{relations}",
                "version": "0.0.1",
            },
            "graph": {
                "vertex_config": {"vertices": vertex_docs},
                "edge_config": {"edges": edge_docs},
            },
            "db_profile": {},
        },
        "ingestion_model": {"resources": resource_docs},
    }


def synthetic_manifest(**kwargs: Any) -> GraphManifest:
    """:func:`synthetic_manifest_dict` as a validated manifest."""
    return GraphManifest.from_config(synthetic_manifest_dict(**kwargs))
