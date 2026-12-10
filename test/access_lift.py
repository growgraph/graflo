"""Test helper: a schema lifted with the access aspect, every type labelled."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.aspects import LiftSpec, plan_lift
from graflo.architecture.schema import Schema
from graflo.architecture.schema.vertex import PropertyMerge


def lift_access(
    schema: Schema | Mapping[str, Any],
    *,
    vertices: Mapping[str, PropertyMerge] | None = None,
    edges: Mapping[str, PropertyMerge] | None = None,
) -> Schema:
    """*schema* (or a schema block) with ``access_zones`` on every type and edge."""
    block = (
        schema.to_dict(skip_defaults=False)
        if isinstance(schema, Schema)
        else dict(schema)
    )
    manifest = GraphManifest.model_validate({"schema": block})
    manifest.finish_init()
    spec = LiftSpec(access_for=dict(vertices or {}), access_edges=dict(edges or {}))
    lifted = apply_evolution(
        manifest, plan_lift(manifest, spec, aspects=["access"]), bump_version=False
    )
    lifted.finish_init()
    return lifted.require_schema()
