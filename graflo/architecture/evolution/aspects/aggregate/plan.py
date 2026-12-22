"""Planning the aggregate aspect: declarations from the ingestion model, then ``maintained``.

Before reading what each resource writes, the lift narrows the steps that only
seem to write a type: where several resources write one vertex type, a step
whose ``from`` maps the type's key, and which copies the record's same-named
fields as the first step of its level, gets ``extraction_scope: mapped_only``.
What the model then writes is read by
:func:`~graflo.architecture.contract.aggregate_inference.infer_aggregates`; an
element it cannot place refuses the lift, naming it. The declarations go into
one ``set_maintained``, so the lift never passes through a half-declared manifest.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence

from graflo.architecture.contract.aggregate import union_fields
from graflo.architecture.contract.aggregate_inference import (
    declared_choices,
    infer_aggregates,
    member_mark_drift,
)
from graflo.architecture.contract.ingestion.aggregate import AggregateChoices
from graflo.architecture.contract.ingestion.resource import ResourceConfig
from graflo.architecture.contract.ingestion.steps.models import (
    ActorConfig,
    DescendActorConfig,
)
from graflo.architecture.contract.ingestion.transform import ProtoTransform
from graflo.architecture.contract.ingestion.writes import (
    foreign_key_steps,
    vertex_writes,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema.vertex import VertexConfig

from ...canonicalize import canonical_payload
from ...laws.aggregates import held_marks
from ...ops import (
    ManifestOp,
    ReplaceResourcesOp,
    SetMaintainedOp,
)
from ...pipeline_fold import revised
from ..base import LiftError


def plan_aggregate(
    manifest: GraphManifest,
    choices: Mapping[str, AggregateChoices] | None = None,
) -> list[ManifestOp]:
    """The ops that make *manifest* maintained.

    Args:
        manifest: The manifest to lift, already ``finish_init()``-ed.
        choices: The spec's ``aggregate`` section, by resource name. A value
            a block already holds is kept.

    Raises:
        LiftError: no schema, a choice for no resource, a ``merge: union``
            property, or an element the lift cannot place; and any refusal of
            the lifted manifest at load.
    """
    from ...apply import apply_evolution

    schema = manifest.graph_schema
    if schema is None:
        raise LiftError("cannot lift a manifest with no schema block")
    model = manifest.ingestion_model
    resources = list(model.resources) if model is not None else []
    unknown = sorted(set(choices or ()) - {r.name for r in resources})
    if unknown:
        raise LiftError(f"the spec's aggregate section names no resource: {unknown}")
    if union := union_fields(schema.core_schema):
        raise LiftError(
            f"fields {union} merge by union; a maintained manifest replaces every "
            "write, so lift access without union in access_for or access_edges, "
            "or set merge: replace"
        )

    vertex_config = schema.core_schema.vertex_config
    transforms = {t.name: t for t in model.transforms if t.name} if model else {}
    produced = model.produced_vertex_names() if model is not None else {}
    narrowed = _narrow_foreign_keys(resources, vertex_config, transforms, produced)
    lifted = [narrowed.get(r.name, r) for r in resources]
    inferred = infer_aggregates(
        schema.core_schema,
        lifted,
        produced=produced,
        transforms=transforms,
        choices=_merged_choices(declared_choices(resources), choices or {}),
    )
    if inferred.problems:
        raise LiftError(
            "the aggregate aspect cannot place: " + "; ".join(inferred.problems)
        )

    ops: list[ManifestOp] = []
    if narrowed:
        ops.append(ReplaceResourcesOp(resources=list(narrowed.values())))
    held = {
        r.name: canonical_payload(r.aggregate) if r.aggregate is not None else None
        for r in resources
    }
    implied = {name: canonical_payload(b) for name, b in inferred.blocks.items()}
    drift = member_mark_drift(vertex_config, inferred.member_of)
    marks = {v.name: v.member_of for v in vertex_config.vertices}
    marks.update({vertex: want for vertex, (_, want) in drift.items()})
    # One op carries every declaration, so no op in the list leaves a
    # manifest that is half declared; the derived and writer marks are the
    # author's and ride along unchanged.
    if not manifest.maintained or drift or held != implied:
        ops.append(
            SetMaintainedOp(
                maintained=True,
                aggregates=dict(inferred.blocks),
                member_of={v: m for v, m in sorted(marks.items()) if m is not None},
                marks=held_marks(manifest),
            )
        )
    if ops:
        try:
            apply_evolution(manifest, ops, bump_version=False)
        except ValueError as exc:
            raise LiftError(f"the lifted manifest does not load: {exc}") from exc
    return ops


def _narrow_foreign_keys(
    resources: Sequence[ResourceConfig],
    vertex_config: VertexConfig,
    transforms: Mapping[str, ProtoTransform],
    produced: Mapping[str, set[str]],
) -> dict[str, ResourceConfig]:
    """Resources whose foreign-key steps on a shared type state ``mapped_only``."""
    writers: dict[str, list[str]] = {}
    for resource in resources:
        made = produced.get(resource.name, set())
        writes = vertex_writes(resource, vertex_config, transforms)
        for vertex, props in writes.items():
            if props and vertex in made:
                writers.setdefault(vertex, []).append(resource.name)
    shared = {vertex for vertex, names in writers.items() if len(names) > 1}
    out: dict[str, ResourceConfig] = {}
    for resource in resources:
        targets = {
            id(step)
            for vertex in sorted(shared)
            for step in foreign_key_steps(resource, vertex_config, vertex)
        }
        if targets:
            out[resource.name] = revised(
                resource, pipeline=_with_mapped_only(resource.pipeline, targets)
            )
    return out


def _with_mapped_only(
    pipeline: Sequence[ActorConfig], targets: Collection[int]
) -> list[ActorConfig]:
    out: list[ActorConfig] = []
    for step in pipeline:
        if isinstance(step, DescendActorConfig):
            inner = _with_mapped_only(step.pipeline, targets)
            if any(a is not b for a, b in zip(inner, step.pipeline, strict=True)):
                step = revised(step, pipeline=inner)
        elif id(step) in targets:
            step = revised(step, extraction_scope="mapped_only")
        out.append(step)
    return out


def _merged_choices(
    held: Mapping[str, AggregateChoices], given: Mapping[str, AggregateChoices]
) -> dict[str, AggregateChoices]:
    """*given* under *held*: a value a block already holds wins."""
    out: dict[str, AggregateChoices] = {}
    for name in sorted(set(held) | set(given)):
        have = held.get(name) or AggregateChoices()
        want = given.get(name) or AggregateChoices()
        owners = {e.edge_id: e for e in want.owner_properties}
        owners.update({e.edge_id: e for e in have.owner_properties})
        rows = {e.edge_id: e for e in [*want.edge_roots, *have.edge_roots]}
        out[name] = AggregateChoices(
            deleted=have.deleted or want.deleted,
            version=have.version or want.version,
            owner_properties=[owners[k] for k in sorted(owners, key=str)],
            edge_roots=[rows[k] for k in sorted(rows, key=str)],
        )
    return out


__all__ = ["plan_aggregate"]
