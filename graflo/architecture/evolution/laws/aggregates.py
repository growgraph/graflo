"""The laws of the aggregate ops: how each applies, what it writes and reads, how it is undone.

A plain manifest refuses the declarations and a maintained one needs them, so
``set_maintained`` moves between the two with every declaration in one op, and
the two edit ops refuse on a plain manifest. Each op refuses when the manifest
it leaves does not load.
"""

from __future__ import annotations

from collections.abc import Iterable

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
    ManifestOp,
    SetMaintainedOp,
    SetResourceAggregatesOp,
    SetVertexMemberOfOp,
)
from ..refusal_subjects import names
from . import register

#: The manifest's ``maintained`` field.
MAINTAINED: Slot = ("maintained",)

#: Under a vertex's slot, its member mark.
MEMBER_OF = "member_of"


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
    # On or off, the op sets every resource's block and every vertex's mark.
    return {
        MAINTAINED,
        *(resource_slot(name) for name in _resource_names(base)),
        *((*vertex_slot(name), MEMBER_OF) for name in _vertex_names(base)),
    }


def _set_maintained_reads(
    op: SetMaintainedOp, base: GraphManifest | None, aliases: RelationAliases | None
) -> set[Slot]:
    # The op addresses every resource and every vertex, so a resource or a
    # vertex added or removed beside it moves what it writes.
    reads: set[Slot] = {("vertex",), ("resource-name",)}
    reads |= {resource_name_slot(name) for name in op.aggregates}
    reads |= {vertex_slot(name) for name in op.member_of}
    return (
        reads
        | _block_reads(op.aggregates.values())
        | _mark_reads(op.member_of.values())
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
    )


def _refuse_plain_with_marks(manifest: GraphManifest) -> None:
    """Refuse to make plain a manifest whose derived or writer marks would be lost."""
    if manifest.graph_schema is None:
        return
    core = manifest.graph_schema.core_schema
    # The op carries neither mark, so it could not restore them.
    kept = sorted(
        [v.name for v in core.vertex_config.vertices if v.derived or v.writer]
        + [str(edge_id) for edge_id, e in core.edge_config.items() if e.derived]
    )
    if kept:
        raise OpRefusal(
            "set_maintained: clear the derived and writer marks before making "
            f"the manifest plain: {kept}",
            check="not-applicable",
            subjects=names(kept),
        )


def apply_set_maintained(manifest: GraphManifest, op: SetMaintainedOp) -> None:
    """Set ``maintained`` and replace every aggregate block and member mark."""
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
        unknown = sorted(set(op.member_of) - set(_vertex_names(manifest)))
        if unknown:
            raise OpRefusal(
                f"set_maintained: unknown vertices: {unknown}",
                check="unknown-vertex",
                subjects=names(unknown),
            )
    else:
        _refuse_plain_with_marks(manifest)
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
    _refuse_unless_loads(manifest, "set_maintained", ["maintained"])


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
    for vertex in vertex_config.vertices:
        if vertex.name in op.member_of:
            mark = op.member_of[vertex.name]
            vertex.member_of = mark.model_copy(deep=True) if mark is not None else None
    _refuse_unless_loads(manifest, "set_vertex_member_of", op.member_of)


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


register(
    ops.SetMaintainedOp,
    apply=apply_set_maintained,
    writes=_set_maintained_writes,
    reads=_set_maintained_reads,
    invert=_invert_set_maintained,
    rewrites_ingestion=True,
)


register(
    ops.SetVertexMemberOfOp,
    apply=apply_set_vertex_member_of,
    writes=_set_vertex_member_of_writes,
    reads=_set_vertex_member_of_reads,
    invert=_invert_set_vertex_member_of,
    split=(("member_of", "keys"),),
)


register(
    ops.SetResourceAggregatesOp,
    apply=apply_set_resource_aggregates,
    writes=_set_resource_aggregates_writes,
    reads=_set_resource_aggregates_reads,
    invert=_invert_set_resource_aggregates,
    split=(("aggregates", "keys"),),
    rewrites_ingestion=True,
)
