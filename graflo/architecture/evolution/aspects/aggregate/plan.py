"""Planning the aggregate aspect: declarations from the ingestion model, then ``maintained``.

Before reading what each resource writes, the lift turns the lookups that name a
vertex by its primary key into references (:mod:`.lookups`) and narrows the
steps that only seem to write a type: where several resources write one vertex type, a step
whose ``from`` maps the type's key, and which copies the record's same-named
fields as the first step of its level, gets ``extraction_scope: mapped_only``.
What the model then writes is read by
:func:`~graflo.architecture.contract.aggregate_inference.infer_aggregates`; an
element it cannot place refuses the lift, naming it. A container writer the
spec names gets its block from what the resources leave (:func:`_writer_block`).
The declarations go into one ``set_maintained``, so the lift never passes
through a half-declared manifest.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence

from graflo.architecture.contract.aggregate import union_fields
from graflo.architecture.contract.aggregate_inference import (
    MINTED,
    AggregateInference,
    declared_choices,
    infer_aggregates,
    member_mark_drift,
)
from graflo.architecture.contract.ingestion.aggregate import (
    AggregateChoices,
    AggregateEdge,
    AggregateRoot,
    ContainerWriter,
    ContainerWriterChoices,
    ResourceAggregate,
)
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
from graflo.architecture.schema import CoreSchema
from graflo.architecture.schema.edge_ref import EdgeRef
from graflo.architecture.schema.vertex import MemberOf, VertexConfig

from ...canonicalize import canonical_payload
from ...laws.aggregates import held_marks
from ...ops import (
    ManifestOp,
    ReplaceResourcesOp,
    SetMaintainedOp,
)
from ...pipeline_fold import revised
from ..base import LiftError
from ..registry import member_via
from ..spec import DerivedTypes
from .lookups import lookups_as_references


def plan_aggregate(
    manifest: GraphManifest,
    choices: Mapping[str, AggregateChoices] | None = None,
    writers: Mapping[str, ContainerWriterChoices] | None = None,
    derived: DerivedTypes | None = None,
) -> list[ManifestOp]:
    """The ops that make *manifest* maintained.

    Args:
        manifest: The manifest to lift, already ``finish_init()``-ed.
        choices: The spec's ``aggregate`` section, by resource name. A value
            a block already holds is kept.
        writers: The spec's ``container_writers`` section: each writer's
            block is written from its roots. A writer the manifest holds and
            the spec leaves out is kept as declared.
        derived: The spec's ``derived`` section, added to the marks held.

    Raises:
        LiftError: no schema, a choice for no resource, an unknown derived
            type, a ``merge: union`` property, a lookup that needs a read, or
            an element the lift cannot place; and any refusal of the lifted
            manifest at load.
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

    core = _with_derived(schema.core_schema, derived or DerivedTypes())
    vertex_config = core.vertex_config
    transforms = {t.name: t for t in model.transforms if t.name} if model else {}
    produced = model.produced_vertex_names() if model is not None else {}
    changed = _narrow_foreign_keys(resources, vertex_config, transforms, produced)
    referenced, reads = lookups_as_references(
        [changed.get(r.name, r) for r in resources], vertex_config, transforms
    )
    changed |= referenced
    lifted = [changed.get(r.name, r) for r in resources]
    inferred = infer_aggregates(
        core,
        lifted,
        produced=produced,
        transforms=transforms,
        choices=_merged_choices(declared_choices(resources), choices or {}),
    )
    if problems := [*reads, *inferred.problems]:
        raise LiftError("the aggregate aspect cannot place: " + "; ".join(problems))

    for name, choice in sorted((choices or {}).items()):
        block = inferred.blocks.get(name) or ResourceAggregate()
        if others := sorted(set(choice.alternative) - set(block.root_types)):
            raise LiftError(
                f"{name}: the spec marks {others} alternative, which it does not "
                f"define; it defines {block.root_types}"
            )

    ops: list[ManifestOp] = []
    if changed:
        ops.append(
            ReplaceResourcesOp(
                resources=[changed[r.name] for r in resources if r.name in changed]
            )
        )
    held = {
        r.name: canonical_payload(r.aggregate) if r.aggregate is not None else None
        for r in resources
    }
    implied = {name: canonical_payload(b) for name, b in inferred.blocks.items()}
    writers = writers or {}
    held_container = list(model.container_writers) if model is not None else []
    kept = [w for w in held_container if w.name not in writers]
    placed = _container_members(
        core,
        {
            *(root for w in kept for root in w.aggregate.root_types),
            *(root for choice in writers.values() for root in choice.defines),
        },
        inferred.member_of,
    )
    container = [
        *kept,
        *(
            ContainerWriter(
                name=name,
                aggregate=_writer_block(core, inferred, name, choice, placed),
            )
            for name, choice in sorted(writers.items())
        ),
    ]
    drift = member_mark_drift(vertex_config, inferred.member_of, container)
    marks = {v.name: v.member_of for v in vertex_config.vertices}
    marks.update({vertex: want for vertex, (_, want) in drift.items()})
    marks.update(placed)
    held_writers = [canonical_payload(w) for w in held_container]
    type_marks = held_marks(core)
    # One op carries every declaration, so no op in the list leaves a
    # manifest that is half declared.
    if (
        not manifest.maintained
        or drift
        or held != implied
        or type_marks != held_marks(schema.core_schema)
        or held_writers != [canonical_payload(w) for w in container]
        or any(vertex_config[v].member_of != m for v, m in placed.items())
    ):
        ops.append(
            SetMaintainedOp(
                maintained=True,
                aggregates=dict(inferred.blocks),
                member_of={v: m for v, m in sorted(marks.items()) if m is not None},
                marks=type_marks,
                container_writers=container,
            )
        )
    if ops:
        try:
            apply_evolution(manifest, ops, bump_version=False)
        except ValueError as exc:
            raise LiftError(f"the lifted manifest does not load: {exc}") from exc
    return ops


def _with_derived(core: CoreSchema, derived: DerivedTypes) -> CoreSchema:
    """*core* with the types *derived* names marked; *core* itself when none is.

    Raises:
        LiftError: A type *core* does not declare.
    """
    if not derived.vertices and not derived.edges:
        return core
    marked = core.model_copy(deep=True)
    edges = dict(marked.edge_config.items())
    if unknown := sorted(set(derived.vertices) - marked.vertex_config.vertex_set):
        raise LiftError(
            f"the spec's derived section names no type of the schema: {unknown}"
        )
    if missing := [e.edge_id for e in derived.edges if e.edge_id not in edges]:
        raise LiftError(
            f"the spec's derived section names no edge of the schema: {missing}"
        )
    for vertex in derived.vertices:
        marked.vertex_config[vertex].derived = True
    for edge in derived.edges:
        edges[edge.edge_id].derived = True
    return marked


def _container_members(
    core: CoreSchema,
    roots: Collection[str],
    resource_members: Mapping[str, MemberOf],
) -> dict[str, MemberOf]:
    """The member marks the container writers' *roots* take, over all writers.

    A ``hash`` or ``blank`` type no resource writes as a member is a member
    through the one declared, non-derived edge that joins it to a root, or
    through the edge an aspect's vocabulary names for it. A type already marked
    under one of the roots keeps its mark.

    Raises:
        LiftError: Several edges join such a type to the roots.
    """
    out: dict[str, MemberOf] = {}
    for vertex in core.vertex_config.vertices:
        if vertex.member_of is not None:
            if vertex.member_of.type in roots:
                out[vertex.name] = vertex.member_of
            continue
        if (
            vertex.identity_mode not in MINTED
            or vertex.name in resource_members
            or vertex.derived
        ):
            continue
        joins = {
            edge_id: root
            for edge_id, edge in core.edge_config.items()
            for root in roots
            if not edge.derived and {edge.source, edge.target} == {vertex.name, root}
        }
        named = member_via(vertex.name)
        if named is not None and any(e == named for e, _ in core.edge_config.items()):
            joins = {e: root for e, root in joins.items() if e == named}
        if len(joins) > 1:
            raise LiftError(
                f"{vertex.name!r} joins the container writers' roots by several "
                f"edges {sorted(str(e) for e in joins)}, and a member has one via "
                "edge; declare its member_of and the writers in the manifest"
            )
        for (source, target, relation), root in joins.items():
            out[vertex.name] = MemberOf(
                type=root, via=EdgeRef(source=source, target=target, relation=relation)
            )
    return out


def _writer_block(
    core: CoreSchema,
    inferred: AggregateInference,
    name: str,
    choice: ContainerWriterChoices,
    placed: Mapping[str, MemberOf],
) -> ResourceAggregate:
    """A container writer's block, from what the resources leave of its roots.

    Each root's group is every property but its identity, reserved and derived
    ones and those a resource's group names; its edges are the declared,
    non-derived edges at a root or one of its members (*placed*) that no resource
    states, but those at a member of another writer's root.

    Raises:
        LiftError: A root the schema does not declare.
    """
    vc = core.vertex_config
    unknown = sorted(set(choice.defines) - vc.vertex_set)
    if unknown:
        raise LiftError(
            f"container writer {name!r} defines {unknown}, which the schema does "
            "not declare"
        )
    blocks = list(inferred.blocks.values())
    taken = {(r.type, p) for b in blocks for r in b.vertex_roots for p in r.properties}
    stated = {e.edge_id for b in blocks for e in [*b.edges, *b.edge_roots]}
    roots = []
    owned = set(choice.defines) | {
        name for name, mark in placed.items() if mark.type in choice.defines
    }
    elsewhere = (set(placed) | set(inferred.member_of)) - owned
    for root in choice.defines:
        identity = set(vc.identity_properties(root))
        roots.append(
            AggregateRoot(
                type=root,
                properties=[
                    p.name
                    for p in vc.properties(root)
                    if p.name not in identity
                    and not p.reserved
                    and p.derived is None
                    and (root, p.name) not in taken
                ],
            )
        )
    edges = [
        AggregateEdge(source=s, target=t, relation=r)
        for (s, t, r), edge in sorted(core.edge_config.items(), key=lambda i: str(i[0]))
        if not edge.derived
        and {s, t} & owned
        and not {s, t} & elsewhere
        and (s, t, r) not in stated
    ]
    return ResourceAggregate(defines=list(roots), edges=edges)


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
            alternative=sorted({*have.alternative, *want.alternative}),
        )
    return out


__all__ = ["plan_aggregate"]
