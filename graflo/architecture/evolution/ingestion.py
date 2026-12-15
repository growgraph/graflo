"""Edge steps' ``emit_inverse`` flags: setting them, and finding the ones a change strands."""

from __future__ import annotations

from collections.abc import Mapping

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.ingestion.steps.ref import (
    EdgeStepRef,
    iter_edge_steps,
    with_emit_inverse,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import EdgeId
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.edge import EdgeConfig, inverse_map
from graflo.architecture.schema.inverse_realization import (
    materialized_inverse_id,
)

from .refusal_subjects import names


def set_emit_inverse_flags(
    manifest: GraphManifest, steps: dict[str, list[EdgeStepRef]], enabled: bool
) -> None:
    """Set or clear ``emit_inverse`` on the addressed steps, in place.

    The mechanical half of :func:`apply_set_inverse_emission`, shared with the
    ops that move flags as a consequence of a schema change.

    Raises:
        OpRefusal: naming an unknown resource, or a ref that is not an edge step.
    """
    ingestion = manifest.ingestion_model
    if ingestion is None:
        raise OpRefusal(
            "set_inverse_emission requires ingestion_model",
            check="missing-block",
            subjects=("ingestion_model",),
        )
    by_name = {resource.name: resource for resource in ingestion.resources}
    unknown = sorted(set(steps) - set(by_name))
    if unknown:
        raise OpRefusal(
            f"set_inverse_emission: unknown resources: {unknown}",
            check="unknown-resource",
            subjects=names(unknown),
        )
    payload = ingestion.to_dict(skip_defaults=False)
    for resource_payload in payload.get("resources", []):
        refs = steps.get(resource_payload.get("name"))
        if not refs:
            continue
        pipeline = by_name[resource_payload["name"]].pipeline
        for ref in refs:
            try:
                pipeline = with_emit_inverse(pipeline, ref, enabled)
            except ValueError as exc:
                raise OpRefusal(
                    f"set_inverse_emission: resource {resource_payload['name']!r}: {exc}",
                    check="unknown-step",
                    subjects=(f"{resource_payload['name']}:{ref}",),
                ) from exc
        resource_payload["pipeline"] = pipeline
    manifest.ingestion_model = IngestionModel.model_validate(payload)


def _flag_is_live(
    view_static: EdgeId | None, written: set[str] | None, edge_config: EdgeConfig
) -> bool:
    """Whether a flagged step can mirror into anything under ``edge_config``."""
    if view_static is not None:
        return materialized_inverse_id(edge_config, view_static) is not None
    paired = inverse_map(edge_config.inverses)
    materialized = {
        edge.relation
        for edge in edge_config.edges
        if edge.relation is not None
        and materialized_inverse_id(edge_config, edge.edge_id) is not None
    }
    if written is None:
        return bool(materialized)
    return any(name in paired and name in materialized for name in written)


def stranded_emission_flags(
    manifest: GraphManifest,
    before: EdgeConfig,
    after: EdgeConfig,
    moved: Mapping[EdgeId, EdgeId] | None = None,
) -> dict[str, list[EdgeStepRef]]:
    """Flagged steps that mirrored into something under *before* and into nothing under *after*.

    Removing an inverse edge strands the flags that fed it. A flag that was
    already idle before the change is not the change's to clear. A step whose
    edge the change re-ids (*moved*, old id to new) is read at its new id
    under *after*.
    """
    ingestion = manifest.ingestion_model
    if ingestion is None:
        return {}
    moved = moved or {}
    stranded: dict[str, list[EdgeStepRef]] = {}
    for resource in ingestion.resources:
        refs = [
            view.ref
            for view in iter_edge_steps(resource.pipeline)
            if view.emit_inverse
            and _flag_is_live(view.static_edge_id, view.relations_written(), before)
            and not _flag_is_live(
                moved.get(view.static_edge_id, view.static_edge_id)
                if view.static_edge_id is not None
                else None,
                view.relations_written(),
                after,
            )
        ]
        if refs:
            stranded[resource.name] = refs
    return stranded
