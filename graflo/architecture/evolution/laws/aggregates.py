"""The laws of the aggregate ops: how each applies, what it writes and reads, how it is undone.

A plain manifest refuses the declarations and a maintained one needs them, so
``set_maintained`` moves between the two with every declaration in one op, and
the edit ops refuse on a plain manifest. Each op refuses when the manifest it
leaves does not load.

After any other op on a maintained manifest, :func:`reinfer_declarations`
re-reads the property groups, member edges, edge roots and the member marks of
``hash`` and ``blank`` types from what the resources write, keeping the
author's choices (``deleted``, ``version``, ``owner_property``, edge roots
beside a vertex root, natural member marks, ``derived`` and ``writer``).
"""

from __future__ import annotations

from collections.abc import Iterable

from graflo.architecture.contract.aggregate_inference import MINTED
from graflo.architecture.contract.ingestion.aggregate import ResourceAggregate
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.vertex import MemberOf

from .. import ops
from ..footprint import (
    RelationAliases,
    Slot,
    edge_slot,
    property_slot,
    resource_name_slot,
    resource_slot,
    vertex_slot,
)
from ..ops import (
    EdgeMarks,
    ManifestOp,
    SetMaintainedOp,
    SetResourceAggregatesOp,
    SetTypeMarksOp,
    SetVertexMemberOfOp,
    TypeMarks,
    VertexMarks,
)
from ..refusal_subjects import edge_subject, names
from . import register

#: The manifest's ``maintained`` field.
MAINTAINED: Slot = ("maintained",)

#: Under a vertex's slot, its member mark.
MEMBER_OF = "member_of"

#: Under a vertex's or an edge's slot, its ``derived`` and ``writer`` marks.
MARKS = "marks"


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


def held_marks(manifest: GraphManifest) -> TypeMarks:
    """The ``derived`` and ``writer`` marks *manifest* holds, marked types only."""
    if manifest.graph_schema is None:
        return TypeMarks()
    core = manifest.graph_schema.core_schema
    return TypeMarks(
        vertices={
            v.name: VertexMarks(derived=v.derived, writer=v.writer)
            for v in core.vertex_config.vertices
            if v.derived or v.writer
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
        vertex.writer = marks.writer if marks is not None else None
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
    # On or off, the op sets every resource's block and every type's marks.
    return {
        MAINTAINED,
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
        marks=held_marks(manifest),
    )


def apply_set_maintained(manifest: GraphManifest, op: SetMaintainedOp) -> None:
    """Set ``maintained`` and replace every aggregate block, member mark and type mark."""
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
    if manifest.ingestion_model is not None:
        for resource in manifest.ingestion_model.resources:
            block = op.aggregates.get(resource.name)
            resource.aggregate = (
                block.model_copy(deep=True) if block is not None else None
            )
    if manifest.graph_schema is not None:
        for vertex in manifest.graph_schema.core_schema.vertex_config.vertices:
            mark = op.member_of.get(vertex.name)
            vertex.member_of = mark.model_copy(deep=True) if mark is not None else None
    _set_marks(manifest, op.marks.vertices, op.marks.edges, whole=True)
    _refuse_unless_loads(manifest, "set_maintained", ["maintained"])


def _set_type_marks_writes(op: SetTypeMarksOp, base: GraphManifest | None) -> set[Slot]:
    return {(*vertex_slot(name), MARKS) for name in op.vertices} | {
        (*edge_slot(*entry.edge_id), MARKS) for entry in op.edges
    }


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
            name: VertexMarks(
                derived=vertex_config[name].derived, writer=vertex_config[name].writer
            )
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
    """Set the ``derived`` and ``writer`` marks of the named types of a maintained manifest."""
    _refuse_unless_maintained(manifest, "set_type_marks")
    _refuse_unknown_types(manifest, "set_type_marks", op.vertices, op.edges)
    _set_marks(manifest, op.vertices, op.edges, whole=False)


def _set_vertex_member_of_writes(
    op: SetVertexMemberOfOp, base: GraphManifest | None
) -> set[Slot]:
    return {(*vertex_slot(name), MEMBER_OF) for name in op.member_of}


def _set_vertex_member_of_reads(
    op: SetVertexMemberOfOp, base: GraphManifest | None, aliases: RelationAliases | None
) -> set[Slot]:
    reads: set[Slot] = {MAINTAINED, *(vertex_slot(name) for name in op.member_of)}
    return reads | _mark_reads(op.member_of.values())


def _invert_set_vertex_member_of(
    op: SetVertexMemberOfOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each vertex's prior mark, ``None`` included."""
    schema = manifest.graph_schema
    if schema is None:
        return None
    vertex_config = schema.core_schema.vertex_config
    if not set(op.member_of) <= vertex_config.vertex_set:
        return None
    return SetVertexMemberOfOp(
        member_of={
            name: (
                mark.model_copy(deep=True)
                if (mark := vertex_config[name].member_of) is not None
                else None
            )
            for name in op.member_of
        }
    )


def apply_set_vertex_member_of(
    manifest: GraphManifest, op: SetVertexMemberOfOp
) -> None:
    """Declare, replace or clear the member mark of vertex types of a maintained manifest."""
    _refuse_unless_maintained(manifest, "set_vertex_member_of")
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "set_vertex_member_of requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )
    vertex_config = schema.core_schema.vertex_config
    unknown = sorted(set(op.member_of) - vertex_config.vertex_set)
    if unknown:
        raise OpRefusal(
            f"set_vertex_member_of: unknown vertices: {unknown}",
            check="unknown-vertex",
            subjects=names(unknown),
        )
    minted = sorted(
        name for name in op.member_of if vertex_config[name].identity_mode in MINTED
    )
    if minted:
        raise OpRefusal(
            f"set_vertex_member_of: the member marks of {minted} are read from "
            "the ingestion model, since their identity is hash or blank",
            check="not-applicable",
            subjects=names(minted),
        )
    for vertex in vertex_config.vertices:
        if vertex.name in op.member_of:
            mark = op.member_of[vertex.name]
            vertex.member_of = mark.model_copy(deep=True) if mark is not None else None


def _set_resource_aggregates_writes(
    op: SetResourceAggregatesOp, base: GraphManifest | None
) -> set[Slot]:
    return {resource_slot(name) for name in op.aggregates}


def _set_resource_aggregates_reads(
    op: SetResourceAggregatesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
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
        schema.validate()
        produced = model.validate(
            schema.core_schema, target_db_flavor=schema.db_profile.db_flavor
        )
    except ValueError as exc:
        raise OpRefusal(
            f"{op_name}: {exc}", check="invalid-result", subjects=("maintained",)
        ) from exc
    core = schema.core_schema
    inferred = infer_aggregates(
        core,
        model.resources,
        produced=produced,
        transforms={t.name: t for t in model.transforms if t.name},
        choices=declared_choices(model.resources),
    )
    if inferred.problems:
        raise OpRefusal(
            f"{op_name}: the aggregate declarations cannot follow the ingestion "
            "model: " + "; ".join(inferred.problems),
            check="invalid-result",
            subjects=("maintained",),
        )
    for resource in model.resources:
        implied = inferred.blocks.get(resource.name)
        if implied is None:
            continue
        if resource.aggregate is None or compared_parts(
            resource.aggregate
        ) != compared_parts(implied):
            resource.aggregate = implied
    for vertex, (_, want) in member_mark_drift(
        core.vertex_config, inferred.member_of
    ).items():
        core.vertex_config[vertex].member_of = want
    _refuse_unless_loads(manifest, op_name, ["maintained"])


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
    ops.SetVertexMemberOfOp,
    apply=apply_set_vertex_member_of,
    writes=_set_vertex_member_of_writes,
    reads=_set_vertex_member_of_reads,
    invert=_invert_set_vertex_member_of,
    split=(("member_of", "keys"),),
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
