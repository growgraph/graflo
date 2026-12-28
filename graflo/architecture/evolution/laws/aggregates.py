"""The laws of the aggregate ops: how each applies, what it writes and reads, how it is undone.

A plain manifest refuses the declarations and a maintained one needs them, so
``set_maintained`` moves between the two with every declaration in one op, and
the edit ops refuse on a plain manifest. Each op refuses when the manifest it
leaves does not load.

After any other op on a maintained manifest, :func:`reinfer_declarations`
re-reads the property groups, member edges, edge roots and the member marks of
``hash`` and ``blank`` types from what the resources write, or refuses, which
stands only if no later op of the sequence settles it. It keeps the author's
choices (``deleted``, ``version``, ``owner_property``, ``alternative``,
edge roots beside a vertex root, natural member marks, ``derived``, and the container
writers, whose blocks are declared, never read off a pipeline).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from graflo.architecture.contract.ingestion.aggregate import (
    AggregateEdgeRoot,
    ContainerWriter,
    ResourceAggregate,
)
from graflo.architecture.contract.ingestion.model import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema import CoreSchema
from graflo.architecture.schema.edge_ref import EdgeRef
from graflo.architecture.schema.vertex import MemberOf

from .. import ops
from ..footprint import (
    RelationAliases,
    Slot,
    _pipeline_reads,
    depends_on,
    edge_slot,
    property_slot,
    resource_name_slot,
    resource_slot,
    vertex_slot,
)
from ..ops import (
    EdgeMarks,
    ManifestOp,
    SetContainerWritersOp,
    SetMaintainedOp,
    SetResourceAggregatesOp,
    SetTypeMarksOp,
    TypeMarks,
    VertexMarks,
)
from ..refusal_subjects import edge_subject, names
from . import register

#: The manifest's ``maintained`` field.
MAINTAINED: Slot = ("maintained",)

#: Under a vertex's slot, its member mark.
MEMBER_OF = "member_of"

#: Under a vertex's or an edge's slot, its ``derived`` mark.
MARKS = "marks"


def writer_slot(name: str) -> Slot:
    """A container writer's slot: its name and its block."""
    return ("container-writer", name)


def _writer_names(manifest: GraphManifest | None) -> list[str]:
    if manifest is None or manifest.ingestion_model is None:
        return []
    return [w.name for w in manifest.ingestion_model.container_writers]


def _resource_names(manifest: GraphManifest | None) -> list[str]:
    if manifest is None or manifest.ingestion_model is None:
        return []
    return [r.name for r in manifest.ingestion_model.resources]


def _vertex_names(manifest: GraphManifest | None) -> list[str]:
    if manifest is None or manifest.graph_schema is None:
        return []
    return [v.name for v in manifest.graph_schema.core_schema.vertex_config.vertices]


def _block_reads(blocks: Iterable[ResourceAggregate]) -> set[Slot]:
    reads: set[Slot] = set()
    for block in blocks:
        for root in block.vertex_roots:
            reads.add(vertex_slot(root.type))
            reads |= {property_slot(root.type, p) for p in root.properties}
        for entry in [*block.edges, *block.edge_roots]:
            source, target, relation = entry.edge_id
            reads |= {vertex_slot(source), vertex_slot(target)}
            reads.add(edge_slot(source, target, relation))
    return reads


def _edge_ids(manifest: GraphManifest | None) -> list[tuple[str, str, str | None]]:
    if manifest is None or manifest.graph_schema is None:
        return []
    return [
        edge_id for edge_id, _ in manifest.graph_schema.core_schema.edge_config.items()
    ]


def _type_marks_slots(manifest: GraphManifest | None) -> set[Slot]:
    """The mark slot of every vertex and edge type of *manifest*."""
    return {(*vertex_slot(name), MARKS) for name in _vertex_names(manifest)} | {
        (*edge_slot(*edge_id), MARKS) for edge_id in _edge_ids(manifest)
    }


def _marks_reads(vertices: Iterable[str], edges: Iterable[EdgeMarks]) -> set[Slot]:
    reads: set[Slot] = {vertex_slot(name) for name in vertices}
    for entry in edges:
        source, target, relation = entry.edge_id
        reads |= {vertex_slot(source), vertex_slot(target)}
        reads.add(edge_slot(source, target, relation))
    return reads


def held_marks(core: CoreSchema | None) -> TypeMarks:
    """The ``derived`` marks *core* holds, marked types only."""
    if core is None:
        return TypeMarks()
    return TypeMarks(
        vertices={
            v.name: VertexMarks(derived=True)
            for v in core.vertex_config.vertices
            if v.derived
        },
        edges=[
            EdgeMarks(source=s, target=t, relation=r, derived=True)
            for (s, t, r), edge in core.edge_config.items()
            if edge.derived
        ],
    )


def _refuse_unknown_types(
    manifest: GraphManifest,
    op_name: str,
    vertices: Iterable[str],
    edges: Iterable[EdgeMarks],
) -> None:
    present = set(_vertex_names(manifest))
    unknown = sorted(set(vertices) - present)
    if unknown:
        raise OpRefusal(
            f"{op_name}: unknown vertices: {unknown}",
            check="unknown-vertex",
            subjects=names(unknown),
        )
    edge_ids = set(_edge_ids(manifest))
    missing = sorted(
        edge_subject(*entry.edge_id) for entry in edges if entry.edge_id not in edge_ids
    )
    if missing:
        raise OpRefusal(
            f"{op_name}: unknown edges: {missing}",
            check="unknown-edge",
            subjects=tuple(missing),
        )


def _set_marks(
    manifest: GraphManifest,
    vertices: dict[str, VertexMarks],
    edges: Iterable[EdgeMarks],
    *,
    whole: bool,
) -> None:
    """Set the named types' marks; with *whole*, every other type's are cleared."""
    if manifest.graph_schema is None:
        return
    core = manifest.graph_schema.core_schema
    by_edge = {entry.edge_id: entry for entry in edges}
    for vertex in core.vertex_config.vertices:
        marks = vertices.get(vertex.name)
        if marks is None and not whole:
            continue
        vertex.derived = marks.derived if marks is not None else False
    for edge_id, edge in core.edge_config.items():
        entry = by_edge.get(edge_id)
        if entry is None and not whole:
            continue
        edge.derived = entry.derived if entry is not None else False


def _mark_reads(marks: Iterable[MemberOf | None]) -> set[Slot]:
    reads: set[Slot] = set()
    for mark in marks:
        if mark is not None:
            reads |= {vertex_slot(mark.type), edge_slot(*mark.via.edge_id)}
    return reads


def _refuse_unless_loads(
    manifest: GraphManifest, op_name: str, subjects: Iterable[str]
) -> None:
    try:
        manifest.finish_init()
    except ValueError as exc:
        raise OpRefusal(
            f"{op_name}: {exc}", check="invalid-result", subjects=names(subjects)
        ) from exc


def _refuse_unless_maintained(manifest: GraphManifest, op_name: str) -> None:
    if not manifest.maintained:
        raise OpRefusal(
            f"{op_name} edits a maintained manifest; set_maintained makes one, "
            "with every declaration",
            check="not-applicable",
            subjects=("maintained",),
        )


def _set_maintained_writes(
    op: SetMaintainedOp, base: GraphManifest | None
) -> set[Slot]:
    # On or off, the op sets every resource's block, every container writer
    # and every type's marks.
    return {
        MAINTAINED,
        ("container-writer",),
        *(resource_slot(name) for name in _resource_names(base)),
        *((*vertex_slot(name), MEMBER_OF) for name in _vertex_names(base)),
        *_type_marks_slots(base),
    }


def _set_maintained_reads(
    op: SetMaintainedOp, base: GraphManifest | None, aliases: RelationAliases | None
) -> set[Slot]:
    # The op addresses every resource and every type, so a resource or a type
    # added or removed beside it moves what it writes.
    reads: set[Slot] = {("vertex",), ("edge",), ("resource-name",)}
    reads |= {resource_name_slot(name) for name in op.aggregates}
    reads |= {vertex_slot(name) for name in op.member_of}
    return (
        reads
        | _block_reads(op.aggregates.values())
        | _block_reads(w.aggregate for w in op.container_writers)
        | _mark_reads(op.member_of.values())
        | _marks_reads(op.marks.vertices, op.marks.edges)
    )


def _invert_set_maintained(op: SetMaintainedOp, manifest: GraphManifest) -> ManifestOp:
    """Restore the prior flag and, on a maintained manifest, its declarations."""
    del op
    if not manifest.maintained:
        return SetMaintainedOp(maintained=False)
    model = manifest.ingestion_model
    schema = manifest.graph_schema
    resources = model.resources if model is not None else []
    vertices = schema.core_schema.vertex_config.vertices if schema is not None else []
    return SetMaintainedOp(
        maintained=True,
        aggregates={
            r.name: r.aggregate.model_copy(deep=True)
            for r in resources
            if r.aggregate is not None
        },
        member_of={
            v.name: v.member_of.model_copy(deep=True)
            for v in vertices
            if v.member_of is not None
        },
        marks=held_marks(
            manifest.graph_schema.core_schema if manifest.graph_schema else None
        ),
        container_writers=[
            w.model_copy(deep=True) for w in (model.container_writers if model else [])
        ],
    )


def apply_set_maintained(manifest: GraphManifest, op: SetMaintainedOp) -> None:
    """Set ``maintained`` and replace every aggregate block, member mark and type mark.

    Container writers create the ingestion block if absent.
    """
    present = set(_resource_names(manifest))
    if op.maintained:
        unknown = sorted(set(op.aggregates) - present)
        if unknown:
            raise OpRefusal(
                f"set_maintained: unknown resources: {unknown}",
                check="unknown-resource",
                subjects=names(unknown),
            )
        missing = sorted(present - set(op.aggregates))
        if missing:
            raise OpRefusal(
                "set_maintained: a maintained manifest needs one aggregate block "
                f"per resource; missing: {missing}",
                check="not-applicable",
                subjects=names(missing),
            )
        _refuse_unknown_types(
            manifest,
            "set_maintained",
            [*op.member_of, *op.marks.vertices],
            op.marks.edges,
        )
    manifest.maintained = op.maintained
    model = manifest.ingestion_model or IngestionModel()
    model.container_writers = [w.model_copy(deep=True) for w in op.container_writers]
    for resource in model.resources:
        block = op.aggregates.get(resource.name)
        resource.aggregate = block.model_copy(deep=True) if block is not None else None
    # Assigned once filled: a block holding nothing normalizes to no block.
    manifest.ingestion_model = model
    if manifest.graph_schema is not None:
        for vertex in manifest.graph_schema.core_schema.vertex_config.vertices:
            mark = op.member_of.get(vertex.name)
            vertex.member_of = mark.model_copy(deep=True) if mark is not None else None
    _set_marks(manifest, op.marks.vertices, op.marks.edges, whole=True)
    _refuse_unless_loads(manifest, "set_maintained", ["maintained"])


def _resources_writing(
    base: GraphManifest | None, vertices: Iterable[str], edges: Iterable[EdgeMarks]
) -> set[Slot]:
    """The resources of *base* whose pipeline may write one of the types.

    Read off the pipeline, not the block: a ``derived`` edge is in no block, and
    clearing its mark puts it in its writer's. An edge counts where both its ends
    do, since inference writes edges no step names.
    """
    if base is None or base.ingestion_model is None:
        return set()
    wanted = [{vertex_slot(name)} for name in vertices]
    wanted += [{vertex_slot(e.source), vertex_slot(e.target)} for e in edges]
    slots: set[Slot] = set()
    for resource in base.ingestion_model.resources:
        reads = _pipeline_reads(resource, base)
        if any(
            all(any(depends_on(read, slot) for read in reads) for slot in ends)
            for ends in wanted
        ):
            slots.add(resource_slot(resource.name))
    return slots


def _set_type_marks_writes(op: SetTypeMarksOp, base: GraphManifest | None) -> set[Slot]:
    # A mark decides whether a writer's block holds the type, and with it the
    # block's edge roots, which are the author's choices.
    return (
        {(*vertex_slot(name), MARKS) for name in op.vertices}
        | {(*edge_slot(*entry.edge_id), MARKS) for entry in op.edges}
        | _resources_writing(base, op.vertices, op.edges)
    )


def _set_type_marks_reads(
    op: SetTypeMarksOp, base: GraphManifest | None, aliases: RelationAliases | None
) -> set[Slot]:
    return {MAINTAINED} | _marks_reads(op.vertices, op.edges)


def _invert_set_type_marks(
    op: SetTypeMarksOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each named type's prior marks."""
    if manifest.graph_schema is None:
        return None
    core = manifest.graph_schema.core_schema
    vertex_config = core.vertex_config
    edges = dict(core.edge_config.items())
    if not set(op.vertices) <= vertex_config.vertex_set or any(
        entry.edge_id not in edges for entry in op.edges
    ):
        return None
    return SetTypeMarksOp(
        vertices={
            name: VertexMarks(derived=vertex_config[name].derived)
            for name in op.vertices
        },
        edges=[
            EdgeMarks(
                source=entry.source,
                target=entry.target,
                relation=entry.relation,
                derived=edges[entry.edge_id].derived,
            )
            for entry in op.edges
        ],
    )


def apply_set_type_marks(manifest: GraphManifest, op: SetTypeMarksOp) -> None:
    """Set the ``derived`` marks of the named types of a maintained manifest."""
    _refuse_unless_maintained(manifest, "set_type_marks")
    _refuse_unknown_types(manifest, "set_type_marks", op.vertices, op.edges)
    _set_marks(manifest, op.vertices, op.edges, whole=False)


def _set_resource_aggregates_writes(
    op: SetResourceAggregatesOp, base: GraphManifest | None
) -> set[Slot]:
    return {resource_slot(name) for name in op.aggregates}


def _set_resource_aggregates_reads(
    op: SetResourceAggregatesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    # What else a resource writes is not read, though its block must place it: a
    # merge fits the block to the state it meets (:func:`fitted_aggregates`).
    reads: set[Slot] = {
        MAINTAINED,
        *(resource_name_slot(name) for name in op.aggregates),
    }
    return reads | _block_reads(op.aggregates.values())


def _invert_set_resource_aggregates(
    op: SetResourceAggregatesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each resource's prior block."""
    model = manifest.ingestion_model
    if model is None:
        return None
    prior = {r.name: r.aggregate for r in model.resources if r.name in op.aggregates}
    blocks = {name: b for name, b in prior.items() if b is not None}
    if set(blocks) != set(op.aggregates):
        return None
    return SetResourceAggregatesOp(
        aggregates={name: b.model_copy(deep=True) for name, b in blocks.items()}
    )


def apply_set_resource_aggregates(
    manifest: GraphManifest, op: SetResourceAggregatesOp
) -> None:
    """Replace the aggregate block of resources of a maintained manifest."""
    _refuse_unless_maintained(manifest, "set_resource_aggregates")
    model = manifest.ingestion_model
    present = {r.name for r in model.resources} if model is not None else set()
    unknown = sorted(set(op.aggregates) - present)
    if model is None or unknown:
        raise OpRefusal(
            f"set_resource_aggregates: unknown resources: {unknown or sorted(op.aggregates)}",
            check="unknown-resource",
            subjects=names(unknown or op.aggregates),
        )
    for resource in model.resources:
        if resource.name in op.aggregates:
            resource.aggregate = op.aggregates[resource.name].model_copy(deep=True)
    _refuse_unless_loads(manifest, "set_resource_aggregates", op.aggregates)


def _set_container_writers_writes(
    op: SetContainerWritersOp, base: GraphManifest | None
) -> set[Slot]:
    return {writer_slot(name) for name in op.writers}


def _set_container_writers_reads(
    op: SetContainerWritersOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    blocks = [b for b in op.writers.values() if b is not None]
    return {MAINTAINED, ("resource-name",)} | _block_reads(blocks)


def _invert_set_container_writers(
    op: SetContainerWritersOp, manifest: GraphManifest
) -> ManifestOp:
    """Restore each named writer's prior block, or its absence."""
    model = manifest.ingestion_model
    held = {w.name: w.aggregate for w in (model.container_writers if model else [])}
    return SetContainerWritersOp(
        writers={
            name: (held[name].model_copy(deep=True) if name in held else None)
            for name in op.writers
        }
    )


def apply_set_container_writers(
    manifest: GraphManifest, op: SetContainerWritersOp
) -> None:
    """Add, replace or remove container writers of a maintained manifest.

    A new writer goes after the others, a replaced one keeps its place. The
    ingestion block is created if absent.
    """
    _refuse_unless_maintained(manifest, "set_container_writers")
    model = manifest.ingestion_model or IngestionModel()
    try:
        given = {
            name: ContainerWriter(name=name, aggregate=block.model_copy(deep=True))
            for name, block in op.writers.items()
            if block is not None
        }
    except ValueError as exc:
        raise OpRefusal(
            f"set_container_writers: {exc}",
            check="invalid-result",
            subjects=names(op.writers),
        ) from exc
    dropped = {name for name, block in op.writers.items() if block is None}
    kept = [
        given.pop(w.name, w) for w in model.container_writers if w.name not in dropped
    ]
    model.container_writers = [*kept, *given.values()]
    manifest.ingestion_model = model
    _refuse_unless_loads(manifest, "set_container_writers", op.writers)


def reinfer_declarations(manifest: GraphManifest, op_name: str) -> None:
    """Make a maintained manifest's declarations follow what its resources write.

    A block whose property groups, member edges or edge roots differ from what
    its resource writes is replaced by the implied one, with the author's
    choices kept; a block that agrees is left as declared. The member mark of
    each ``hash`` or ``blank`` type follows likewise. A plain manifest is left
    alone; one without a schema or an ingestion block is only checked to load.

    Raises:
        OpRefusal: ``invalid-result`` when the ingestion model does not build,
            places an element twice or nowhere, or the result does not load.
    """
    from graflo.architecture.contract.aggregate_inference import (
        compared_parts,
        declared_choices,
        infer_aggregates,
        member_mark_drift,
    )

    schema, model = manifest.graph_schema, manifest.ingestion_model
    if not manifest.maintained:
        return
    if schema is None or model is None:
        _refuse_unless_loads(manifest, op_name, ["maintained"])
        return
    try:
        manifest.normalize()
        produced = manifest._build()
    except ValueError as exc:
        raise OpRefusal(
            f"{op_name}: {exc}", check="invalid-result", subjects=("maintained",)
        ) from exc
    core = schema.core_schema
    declared = {edge_id for edge_id, _ in core.edge_config.items()}
    inferred = infer_aggregates(
        core,
        model.resources,
        produced=produced,
        transforms={t.name: t for t in model.transforms if t.name},
        choices={
            name: chosen.model_copy(
                update={
                    # An edge the op took out of the schema is no longer a choice.
                    "edge_roots": [
                        ref for ref in chosen.edge_roots if ref.edge_id in declared
                    ]
                }
            )
            for name, chosen in declared_choices(model.resources).items()
        },
    )
    if inferred.problems:
        raise OpRefusal(
            f"{op_name}: the aggregate declarations cannot follow the ingestion "
            "model: " + "; ".join(inferred.problems),
            check="invalid-result",
            subjects=("maintained",),
        )
    changed = False
    for resource in model.resources:
        implied = inferred.blocks.get(resource.name)
        if implied is None:
            continue
        if resource.aggregate is None or compared_parts(
            resource.aggregate
        ) != compared_parts(implied):
            resource.aggregate = implied
            changed = True
    for vertex, (_, want) in member_mark_drift(
        core.vertex_config, inferred.member_of, model.container_writers
    ).items():
        core.vertex_config[vertex].member_of = want
        changed = True
    if changed:
        # The runtimes read the blocks they were built from: build them again.
        _refuse_unless_loads(manifest, op_name, ["maintained"])
        return
    try:
        manifest._validate_aggregates(produced, inferred)
    except ValueError as exc:
        raise OpRefusal(
            f"{op_name}: {exc}", check="invalid-result", subjects=("maintained",)
        ) from exc


def fitted_aggregates(
    manifest: GraphManifest, op: SetResourceAggregatesOp
) -> SetResourceAggregatesOp:
    """*op* with each block placing what its resource writes in *manifest*.

    The op refuses a block that misses something its resource writes. A block
    stated on another state keeps the author's choices here, and its groups,
    edges and roots are read again. *op* itself when it cannot be fitted, so
    that applying it says why.
    """
    trial = manifest.model_copy(deep=True)
    model = trial.ingestion_model
    if model is None:
        return op
    for resource in model.resources:
        if (block := op.aggregates.get(resource.name)) is not None:
            resource.aggregate = block.model_copy(deep=True)
    try:
        reinfer_declarations(trial, op.op)
    except OpRefusal:
        return op
    fitted = {r.name: r.aggregate for r in model.resources if r.aggregate is not None}
    if not set(op.aggregates) <= set(fitted):
        return op
    return SetResourceAggregatesOp(
        aggregates={name: fitted[name] for name in op.aggregates}
    )


def edge_roots_by_resource(manifest: GraphManifest) -> dict[str, set[EdgeId]]:
    """The edge roots of each resource's block."""
    model = manifest.ingestion_model
    return {
        r.name: {root.edge_id for root in r.aggregate.edge_roots}
        for r in (model.resources if model is not None else [])
        if r.aggregate is not None
    }


def as_edge_roots(
    manifest: GraphManifest, wanted: Mapping[str, set[EdgeId]]
) -> SetResourceAggregatesOp | None:
    """The op making edge roots of the member edges *wanted* names, by resource.

    ``None`` when no block of *manifest* holds one of them as a member edge.
    """
    model = manifest.ingestion_model
    blocks: dict[str, ResourceAggregate] = {}
    for resource in model.resources if model is not None else []:
        block, edges = resource.aggregate, wanted.get(resource.name, set())
        if block is None or not any(e.edge_id in edges for e in block.edges):
            continue
        roots = [
            AggregateEdgeRoot(edge=EdgeRef.of(e.edge_id))
            for e in block.edges
            if e.edge_id in edges
        ]
        blocks[resource.name] = ResourceAggregate(
            defines=[*block.defines, *roots],
            edges=[e for e in block.edges if e.edge_id not in edges],
            deleted=block.deleted,
            version=block.version,
        )
    if not blocks:
        return None
    return fitted_aggregates(manifest, SetResourceAggregatesOp(aggregates=blocks))


register(
    ops.SetMaintainedOp,
    apply=apply_set_maintained,
    writes=_set_maintained_writes,
    reads=_set_maintained_reads,
    invert=_invert_set_maintained,
    rewrites_ingestion=True,
    states_declarations=True,
)


register(
    ops.SetTypeMarksOp,
    apply=apply_set_type_marks,
    writes=_set_type_marks_writes,
    reads=_set_type_marks_reads,
    invert=_invert_set_type_marks,
    split=(("vertices", "keys"), ("edges", "items")),
    rewrites_ingestion=True,
)


register(
    ops.SetResourceAggregatesOp,
    apply=apply_set_resource_aggregates,
    writes=_set_resource_aggregates_writes,
    reads=_set_resource_aggregates_reads,
    invert=_invert_set_resource_aggregates,
    split=(("aggregates", "keys"),),
    rewrites_ingestion=True,
    states_declarations=True,
)


register(
    ops.SetContainerWritersOp,
    apply=apply_set_container_writers,
    writes=_set_container_writers_writes,
    reads=_set_container_writers_reads,
    invert=_invert_set_container_writers,
    split=(("writers", "keys"),),
    rewrites_ingestion=True,
    states_declarations=True,
)
