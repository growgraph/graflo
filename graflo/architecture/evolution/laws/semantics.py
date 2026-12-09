"""The laws of the semantics ops: how each applies, what it writes and reads, how it is undone."""

from __future__ import annotations

from collections.abc import Hashable, Iterable
from typing import Any

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.refusal import OpRefusal

from .. import ops
from ..footprint import (
    RelationAliases,
    Slot,
    _edge_selector_reads,
    _reads_nothing,
    edge_field_slot,
    edge_slot,
    field_slot,
    vertex_slot,
)
from ..ops import (
    EdgeDescriptionTarget,
    EdgeFieldDescriptionTarget,
    EdgeFieldSemanticsTarget,
    EdgeSubpropertyTarget,
    FieldDescriptionTarget,
    FieldSemanticsTarget,
    ManifestOp,
    SetEdgeDescriptionsOp,
    SetEdgeSemanticsOp,
    SetEdgeSubpropertyOfOp,
    SetFieldDescriptionsOp,
    SetFieldSemanticsOp,
    SetVertexDescriptionsOp,
    SetVertexSemanticsOp,
    SetVertexSubclassOfOp,
)
from ..refusal_subjects import edge_subject, edges, names, prop_subject
from . import register
from ._shared import _edges, _superclass_reads, _superproperty_reads


def _set_edge_semantics_writes(
    op: ops.SetEdgeSemanticsOp, base: GraphManifest | None
) -> set[Slot]:
    return {(*edge_slot(*entry.edge_id()), "semantics") for entry in op.edges}


def _set_edge_descriptions_writes(
    op: ops.SetEdgeDescriptionsOp, base: GraphManifest | None
) -> set[Slot]:
    return {(*edge_slot(*entry.edge_id()), "description") for entry in op.edges}


def _set_edge_subproperty_of_writes(
    op: ops.SetEdgeSubpropertyOfOp, base: GraphManifest | None
) -> set[Slot]:
    return {(*edge_slot(*entry.edge_id()), "subproperty_of") for entry in op.edges}


def _set_vertex_semantics_writes(
    op: ops.SetVertexSemanticsOp, base: GraphManifest | None
) -> set[Slot]:
    return {(*vertex_slot(name), "semantics") for name in op.semantics}


def _set_vertex_descriptions_writes(
    op: ops.SetVertexDescriptionsOp, base: GraphManifest | None
) -> set[Slot]:
    return {(*vertex_slot(name), "description") for name in op.descriptions}


def _set_vertex_subclass_of_writes(
    op: ops.SetVertexSubclassOfOp, base: GraphManifest | None
) -> set[Slot]:
    return {(*vertex_slot(name), "subclass_of") for name in op.subclass_of}


def _field_part_writes(part: str) -> Any:
    """The writes of an op setting *part* (``semantics``, ``description``) per property."""

    def writes(
        op: SetFieldSemanticsOp | SetFieldDescriptionsOp, base: GraphManifest | None
    ) -> set[Slot]:
        slots: set[Slot] = set()
        for target in op.targets:
            if isinstance(target, (FieldSemanticsTarget, FieldDescriptionTarget)):
                slots.add((*field_slot(target.vertex, target.field), part))
            else:
                slots.add((*edge_slot(*target.edge_id()), "field", target.field, part))
        return slots

    return writes


def _set_vertex_subclass_of_reads(
    op: ops.SetVertexSubclassOfOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    return _superclass_reads(
        (parent for parents in op.subclass_of.values() for parent in parents),
        base,
    )


def _set_edge_subproperty_of_reads(
    op: ops.SetEdgeSubpropertyOfOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for entry in op.edges:
        reads |= {vertex_slot(entry.source), vertex_slot(entry.target)}
        reads |= _superproperty_reads(entry.edge_id(), entry.subproperty_of, base)
    return reads


def _field_targets_reads(
    op: SetFieldSemanticsOp | SetFieldDescriptionsOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for target in op.targets:
        if isinstance(target, (EdgeFieldSemanticsTarget, EdgeFieldDescriptionTarget)):
            reads |= {vertex_slot(target.source), vertex_slot(target.target)}
            # The property it addresses, which lives under the relation.
            reads.add((*edge_field_slot(*target.edge_id()), target.field))
    return reads


def _chains(
    heads: list[Hashable], links: Iterable[tuple[Hashable, Hashable]]
) -> list[list[int]]:
    """The indices of *heads* grouped by the connected part of *links* each sits in."""
    root: dict[Hashable, Hashable] = {}

    def find(node: Hashable) -> Hashable:
        while root.setdefault(node, node) != node:
            root[node] = root[root[node]]
            node = root[node]
        return node

    for child, parent in links:
        root[find(child)] = find(parent)
    groups: dict[Hashable, list[int]] = {}
    for index, head in enumerate(heads):
        groups.setdefault(find(head), []).append(index)
    return list(groups.values())


def _subclass_of_joined(
    pieces: list[SetVertexSubclassOfOp], base: GraphManifest | None
) -> list[list[int]]:
    """Pieces on one class chain, through the base's links or the new ones.

    Acyclicity holds of a chain, not of a link: cutting a link and closing the
    reverse one are valid only together. Each chain is all base or all new
    while the pieces apply, and both are acyclic.
    """
    every = [list(range(len(pieces)))]
    schema = None if base is None else base.graph_schema
    if schema is None:
        return every
    links = [
        (vertex.name, parent.vertex)
        for vertex in schema.core_schema.vertex_config.vertices
        for parent in vertex.subclass_of
        if parent.vertex is not None
    ]
    links += [
        (name, parent.vertex)
        for piece in pieces
        for name, parents in piece.subclass_of.items()
        for parent in parents
        if parent.vertex is not None
    ]
    return _chains([next(iter(piece.subclass_of)) for piece in pieces], links)


def _subproperty_of_joined(
    pieces: list[SetEdgeSubpropertyOfOp], base: GraphManifest | None
) -> list[list[int]]:
    """Pieces on one property chain, as :func:`_subclass_of_joined` for edges."""
    every = [list(range(len(pieces)))]
    schema = None if base is None else base.graph_schema
    if schema is None:
        return every
    links: list[tuple[Hashable, Hashable]] = [
        (edge.edge_id, parent.edge.edge_id)
        for edge in schema.core_schema.edge_config.edges
        for parent in edge.subproperty_of
        if parent.edge is not None
    ]
    links += [
        (target.edge_id(), parent.edge.edge_id)
        for piece in pieces
        for target in piece.edges
        for parent in target.subproperty_of
        if parent.edge is not None
    ]
    return _chains([piece.edges[0].edge_id() for piece in pieces], links)


def _invert_set_vertex_semantics(
    op: SetVertexSemanticsOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each vertex's prior grounding, ``None`` included.

    Clearing is expressible (the payload value is optional), so grounding is
    cleanly reversible: the inverse of "ground it" is "put back whatever was
    there", which for a previously ungrounded type is nothing.
    """
    schema = manifest.graph_schema
    if schema is None:
        return None
    by_name = {v.name: v for v in schema.core_schema.vertex_config.vertices}
    prior: dict[str, Any] = {}
    for name in op.semantics:
        vertex = by_name.get(name)
        if vertex is None:
            return None
        prior[name] = vertex.semantics
    return SetVertexSemanticsOp(semantics=prior)


def _invert_set_vertex_subclass_of(
    op: SetVertexSubclassOfOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each vertex's prior superclasses, an empty list included."""
    schema = manifest.graph_schema
    if schema is None:
        return None
    by_name = {v.name: v for v in schema.core_schema.vertex_config.vertices}
    prior = {}
    for name in op.subclass_of:
        vertex = by_name.get(name)
        if vertex is None:
            return None
        prior[name] = [p.model_copy(deep=True) for p in vertex.subclass_of]
    return SetVertexSubclassOfOp(subclass_of=prior)


def _invert_set_vertex_descriptions(
    op: SetVertexDescriptionsOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each vertex's prior description, ``None`` included."""
    schema = manifest.graph_schema
    if schema is None:
        return None
    by_name = {v.name: v for v in schema.core_schema.vertex_config.vertices}
    prior: dict[str, str | None] = {}
    for name in op.descriptions:
        vertex = by_name.get(name)
        if vertex is None:
            return None
        prior[name] = vertex.description
    return SetVertexDescriptionsOp(descriptions=prior)


def _invert_set_edge_descriptions(
    op: SetEdgeDescriptionsOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each edge's prior description, ``None`` included."""
    existing = {(e.source, e.target, e.relation): e for e in _edges(manifest)}
    prior: list[EdgeDescriptionTarget] = []
    for target in op.edges:
        edge = existing.get(target.edge_id())
        if edge is None:
            return None
        prior.append(
            EdgeDescriptionTarget(
                source=target.source,
                target=target.target,
                relation=target.relation,
                description=edge.description,
            )
        )
    return SetEdgeDescriptionsOp(edges=prior)


def _invert_set_edge_subproperty_of(
    op: SetEdgeSubpropertyOfOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each edge's prior superproperties, an empty list included."""
    existing = {(e.source, e.target, e.relation): e for e in _edges(manifest)}
    prior: list[EdgeSubpropertyTarget] = []
    for target in op.edges:
        edge = existing.get(target.edge_id())
        if edge is None:
            return None
        prior.append(
            EdgeSubpropertyTarget(
                source=target.source,
                target=target.target,
                relation=target.relation,
                subproperty_of=[p.model_copy(deep=True) for p in edge.subproperty_of],
            )
        )
    return SetEdgeSubpropertyOfOp(edges=prior)


def _invert_set_edge_semantics(
    op: SetEdgeSemanticsOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the prior grounding, but only when every selected edge shared it.

    The payload carries one value for the whole selection, so a selection whose
    edges were grounded differently has no single inverse expressible as one op.
    Returning ``None`` says "not invertible" rather than inventing a value that
    would silently flatten them.
    """
    existing = {(e.source, e.target, e.relation): e for e in _edges(manifest)}
    priors: list[Any] = []
    for selector in op.edges:
        edge = existing.get((selector.source, selector.target, selector.relation))
        if edge is None:
            return None
        priors.append(edge.semantics)

    first = priors[0]
    if any(prior != first for prior in priors[1:]):
        return None
    return SetEdgeSemanticsOp(edges=list(op.edges), semantics=first)


def _invert_field_part(part: str) -> Any:
    """The inverse of an op setting *part* per property: each prior value back."""

    def invert(
        op: SetFieldSemanticsOp | SetFieldDescriptionsOp, manifest: GraphManifest
    ) -> ManifestOp | None:
        schema = manifest.graph_schema
        if schema is None:
            return None
        by_name = {v.name: v for v in schema.core_schema.vertex_config.vertices}
        by_edge_id = {e.edge_id: e for e in _edges(manifest)}
        targets: list[Any] = []
        for target in op.targets:
            holder = (
                by_name.get(target.vertex)
                if isinstance(target, (FieldSemanticsTarget, FieldDescriptionTarget))
                else by_edge_id.get(target.edge_id())
            )
            if holder is None:
                return None
            field = next((f for f in holder.properties if f.name == target.field), None)
            if field is None:
                return None
            targets.append(target.model_copy(update={part: getattr(field, part)}))
        return type(op)(targets=targets)

    return invert


def apply_set_vertex_semantics(
    manifest: GraphManifest, op: SetVertexSemanticsOp
) -> None:
    """Attach, replace or clear the grounding on selected vertex types."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "set_vertex_semantics requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    vertex_config = schema.core_schema.vertex_config
    unknown = sorted(set(op.semantics) - vertex_config.vertex_set)
    if unknown:
        raise OpRefusal(
            f"set_vertex_semantics: unknown vertices: {unknown}",
            check="unknown-vertex",
            subjects=names(unknown),
        )

    for vertex in vertex_config.vertices:
        if vertex.name not in op.semantics:
            continue
        value = op.semantics[vertex.name]
        vertex.semantics = value.model_copy(deep=True) if value is not None else None

    schema.finish_init()


def apply_set_vertex_subclass_of(
    manifest: GraphManifest, op: SetVertexSubclassOfOp
) -> None:
    """Declare, replace or clear the superclasses of selected vertex types."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "set_vertex_subclass_of requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    vertex_config = schema.core_schema.vertex_config
    unknown = sorted(set(op.subclass_of) - vertex_config.vertex_set)
    if unknown:
        raise OpRefusal(
            f"set_vertex_subclass_of: unknown vertices: {unknown}",
            check="unknown-vertex",
            subjects=names(unknown),
        )

    for vertex in vertex_config.vertices:
        if vertex.name in op.subclass_of:
            vertex.subclass_of = [
                p.model_copy(deep=True) for p in op.subclass_of[vertex.name]
            ]

    try:
        schema.finish_init()
    except ValueError as exc:
        # A self parent or a cycle is only visible on the whole hierarchy.
        raise OpRefusal(
            str(exc), check="invalid-result", subjects=names(op.subclass_of)
        ) from exc


def apply_set_vertex_descriptions(
    manifest: GraphManifest, op: SetVertexDescriptionsOp
) -> None:
    """Set, replace or clear the description on selected vertex types."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "set_vertex_descriptions requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    vertex_config = schema.core_schema.vertex_config
    unknown = sorted(set(op.descriptions) - vertex_config.vertex_set)
    if unknown:
        raise OpRefusal(
            f"set_vertex_descriptions: unknown vertices: {unknown}",
            check="unknown-vertex",
            subjects=names(unknown),
        )

    for vertex in vertex_config.vertices:
        if vertex.name in op.descriptions:
            vertex.description = op.descriptions[vertex.name]

    schema.finish_init()


def apply_set_edge_descriptions(
    manifest: GraphManifest, op: SetEdgeDescriptionsOp
) -> None:
    """Set, replace or clear the description on selected edges."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "set_edge_descriptions requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    by_edge_id = {edge.edge_id: edge for edge in schema.core_schema.edge_config.edges}
    unknown_ids = [
        target.edge_id() for target in op.edges if target.edge_id() not in by_edge_id
    ]
    unknown = sorted(str(edge_id) for edge_id in unknown_ids)
    if unknown:
        raise OpRefusal(
            f"set_edge_descriptions: unknown edges: {unknown}",
            check="unknown-edge",
            subjects=edges(unknown_ids),
        )

    for target in op.edges:
        by_edge_id[target.edge_id()].description = target.description

    schema.finish_init()


def apply_set_edge_subproperty_of(
    manifest: GraphManifest, op: SetEdgeSubpropertyOfOp
) -> None:
    """Declare, replace or clear the superproperties of selected edges."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "set_edge_subproperty_of requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    by_edge_id = {edge.edge_id: edge for edge in schema.core_schema.edge_config.edges}
    unknown_ids = [
        target.edge_id() for target in op.edges if target.edge_id() not in by_edge_id
    ]
    unknown = sorted(str(edge_id) for edge_id in unknown_ids)
    if unknown:
        raise OpRefusal(
            f"set_edge_subproperty_of: unknown edges: {unknown}",
            check="unknown-edge",
            subjects=edges(unknown_ids),
        )

    for target in op.edges:
        by_edge_id[target.edge_id()].subproperty_of = [
            p.model_copy(deep=True) for p in target.subproperty_of
        ]

    try:
        schema.finish_init()
    except ValueError as exc:
        # A self parent, a cycle or a parent whose endpoints do not subsume
        # the child's is only visible on the whole hierarchy.
        raise OpRefusal(
            str(exc),
            check="invalid-result",
            subjects=edges(target.edge_id() for target in op.edges),
        ) from exc


def apply_set_edge_semantics(manifest: GraphManifest, op: SetEdgeSemanticsOp) -> None:
    """Attach, replace or clear the grounding on selected edge relations."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "set_edge_semantics requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    by_edge_id = {edge.edge_id: edge for edge in schema.core_schema.edge_config.edges}
    unknown_ids = [
        selector.edge_id()
        for selector in op.edges
        if selector.edge_id() not in by_edge_id
    ]
    unknown = sorted(str(edge_id) for edge_id in unknown_ids)
    if unknown:
        raise OpRefusal(
            f"set_edge_semantics: unknown edges: {unknown}",
            check="unknown-edge",
            subjects=edges(unknown_ids),
        )

    for selector in op.edges:
        edge = by_edge_id[selector.edge_id()]
        edge.semantics = (
            op.semantics.model_copy(deep=True) if op.semantics is not None else None
        )

    schema.finish_init()


def _target_fields(
    manifest: GraphManifest, op: SetFieldSemanticsOp | SetFieldDescriptionsOp
) -> list[tuple[Any, Any]]:
    """Each target of *op* with the property it addresses; refuses an unknown one."""
    kind = op.op
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            f"{kind} requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    vertex_config = schema.core_schema.vertex_config
    vertex_kinds = (FieldSemanticsTarget, FieldDescriptionTarget)
    vertex_targets = [t for t in op.targets if isinstance(t, vertex_kinds)]
    edge_targets = [t for t in op.targets if not isinstance(t, vertex_kinds)]

    unknown_vertices = sorted(
        {target.vertex for target in vertex_targets} - vertex_config.vertex_set
    )
    if unknown_vertices:
        raise OpRefusal(
            f"{kind}: unknown vertices: {unknown_vertices}",
            check="unknown-vertex",
            subjects=names(unknown_vertices),
        )
    by_edge_id = {edge.edge_id: edge for edge in schema.core_schema.edge_config.edges}
    unknown_edge_ids = [
        target.edge_id()
        for target in edge_targets
        if target.edge_id() not in by_edge_id
    ]
    unknown_edges = sorted(str(edge_id) for edge_id in unknown_edge_ids)
    if unknown_edges:
        raise OpRefusal(
            f"{kind}: unknown edges: {unknown_edges}",
            check="unknown-edge",
            subjects=edges(unknown_edge_ids),
        )

    by_name = {vertex.name: vertex for vertex in vertex_config.vertices}
    holders = [(target, by_name[target.vertex]) for target in vertex_targets] + [
        (target, by_edge_id[target.edge_id()]) for target in edge_targets
    ]
    found: list[tuple[Any, Any]] = []
    missing: list[str] = []
    missing_subjects: list[str] = []
    for target, holder in holders:
        field = next((f for f in holder.properties if f.name == target.field), None)
        if field is not None:
            found.append((target, field))
            continue
        if isinstance(target, vertex_kinds):
            label = target.vertex
            owner = target.vertex
        else:
            label = str(target.edge_id())
            owner = edge_subject(*target.edge_id())
        missing.append(f"{label}.{target.field}")
        missing_subjects.append(prop_subject(owner, target.field))
    if missing:
        # Naming the property rather than the vertex: the likely mistake is a
        # stale field name after a rename, and "unknown vertex" would send the
        # reader looking in the wrong place.
        raise OpRefusal(
            f"{kind}: unknown properties: {sorted(missing)}",
            check="unknown-property",
            subjects=names(missing_subjects),
        )
    return found


def apply_set_field_semantics(manifest: GraphManifest, op: SetFieldSemanticsOp) -> None:
    """Attach, replace or clear the grounding on selected vertex or edge properties."""
    for target, field in _target_fields(manifest, op):
        field.semantics = (
            target.semantics.model_copy(deep=True)
            if target.semantics is not None
            else None
        )
    manifest.require_schema().finish_init()


def apply_set_field_descriptions(
    manifest: GraphManifest, op: SetFieldDescriptionsOp
) -> None:
    """Set or clear the description of selected vertex or edge properties."""
    for target, field in _target_fields(manifest, op):
        field.description = target.description
    manifest.require_schema().finish_init()


register(
    ops.SetVertexSemanticsOp,
    apply=apply_set_vertex_semantics,
    writes=_set_vertex_semantics_writes,
    reads=_reads_nothing,
    invert=_invert_set_vertex_semantics,
    split=(("semantics", "keys"),),
)


register(
    ops.SetVertexSubclassOfOp,
    apply=apply_set_vertex_subclass_of,
    writes=_set_vertex_subclass_of_writes,
    reads=_set_vertex_subclass_of_reads,
    invert=_invert_set_vertex_subclass_of,
    split=(("subclass_of", "keys"),),
    joined=_subclass_of_joined,
)


register(
    ops.SetVertexDescriptionsOp,
    apply=apply_set_vertex_descriptions,
    writes=_set_vertex_descriptions_writes,
    reads=_reads_nothing,
    invert=_invert_set_vertex_descriptions,
    split=(("descriptions", "keys"),),
)


register(
    ops.SetEdgeDescriptionsOp,
    apply=apply_set_edge_descriptions,
    writes=_set_edge_descriptions_writes,
    reads=_edge_selector_reads,
    invert=_invert_set_edge_descriptions,
    split=(("edges", "items"),),
)


register(
    ops.SetEdgeSubpropertyOfOp,
    apply=apply_set_edge_subproperty_of,
    writes=_set_edge_subproperty_of_writes,
    reads=_set_edge_subproperty_of_reads,
    invert=_invert_set_edge_subproperty_of,
    split=(("edges", "items"),),
    joined=_subproperty_of_joined,
)


register(
    ops.SetEdgeSemanticsOp,
    apply=apply_set_edge_semantics,
    writes=_set_edge_semantics_writes,
    reads=_edge_selector_reads,
    invert=_invert_set_edge_semantics,
    split=(("edges", "items"),),
)


register(
    ops.SetFieldSemanticsOp,
    apply=apply_set_field_semantics,
    writes=_field_part_writes("semantics"),
    reads=_field_targets_reads,
    invert=_invert_field_part("semantics"),
    split=(("targets", "items"),),
)


register(
    ops.SetFieldDescriptionsOp,
    apply=apply_set_field_descriptions,
    writes=_field_part_writes("description"),
    reads=_field_targets_reads,
    invert=_invert_field_part("description"),
    split=(("targets", "items"),),
)
