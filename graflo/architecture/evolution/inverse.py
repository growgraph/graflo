"""Inverses for the subset of contract operations that have one.

Several ops are lossy — ``merge_vertices`` discards which source each property
came from, ``change_field_types`` discards the previous type when narrowing,
``sanitize`` and ``project_manifest`` drop material outright. There is no
information anywhere from which to reconstruct the prior state, so a generic
``downgrade()`` is not achievable and pretending otherwise would produce a
manifest that merely *looks* restored.

What is achievable is an inverse for the reversible subset, computed against the
**pre-state** manifest: inverting ``remove_vertices`` requires the removed
:class:`Vertex` models, and they exist only before the op runs.

:func:`invert_op` returns ``None`` for an irreversible op. Callers decide what
that means; :mod:`~graflo.architecture.evolution.revision` prefers replaying
from a base, which is always correct, and only falls back to inverses when no
base is available.
"""

from __future__ import annotations

import logging
from typing import Any

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import EdgeId, Index
from graflo.architecture.schema.edge import inverse_map

from .ops import (
    AddEdgeIndexesOp,
    AddEdgePropertiesOp,
    AddEdgesOp,
    AddInverseEdgesOp,
    AddResourcesOp,
    AddSecondaryIdentitiesOp,
    AddVertexIndexesOp,
    AddVertexPropertiesOp,
    AddVerticesOp,
    CanonicalizeOp,
    DeclareEdgeInversesOp,
    EdgeDescriptionTarget,
    EdgeFieldSemanticsTarget,
    EdgeIdentitiesEntry,
    EdgeIndexEntry,
    EdgePropertyAdditions,
    EdgePropertyRemovals,
    EdgePropertyRenames,
    EdgeRetargetEntry,
    EdgeSelector,
    EdgeSubpropertyTarget,
    FieldSemanticsTarget,
    ManifestOp,
    RemoveEdgeIndexesOp,
    RemoveEdgePropertiesOp,
    RemoveEdgesOp,
    RemoveResourcesOp,
    RemoveSecondaryIdentitiesOp,
    RemoveVertexIndexesOp,
    RemoveVertexPropertiesOp,
    RemoveVerticesOp,
    RenameEdgePropertiesOp,
    RenameRelationsOp,
    RenameResourcesOp,
    RenameVertexPropertiesOp,
    RenameVerticesOp,
    ReorderResourcesOp,
    ReplaceEdgeIdentitiesOp,
    ReplaceIdentityOp,
    ReplaceResourcesOp,
    RetargetEdgesOp,
    RetractEdgeInversesOp,
    SetBindingsOp,
    SetDbProfileOp,
    SetEdgeDescriptionsOp,
    SetEdgeDirectedOp,
    SetEdgeSemanticsOp,
    SetEdgeSubpropertyOfOp,
    SetFieldSemanticsOp,
    SetInverseEmissionOp,
    SetNativeInversesOp,
    SetVertexDescriptionsOp,
    SetVertexSemanticsOp,
    SetVertexSubclassOfOp,
)

logger = logging.getLogger(__name__)

#: Ops with no inverse, and why. Consulted by :func:`irreversible_reason`.
IRREVERSIBLE: dict[str, str] = {
    "merge_vertices": (
        "merging discards which source each property and identity came from"
    ),
    "merge_edges": "merging discards the source relations' individual definitions",
    "change_field_types": (
        "the previous field type is not recoverable once overwritten"
    ),
    "sanitize": "the profile names it replaces are not recorded",
    "project_manifest": "projection drops elements outright",
    "merge_manifests": "merge is binary; there is no single prior manifest",
    "add_resource_transforms": (
        "appended pipeline steps are not tracked per-op; there is no "
        "remove_resource_transforms op"
    ),
    "ensure_extracted_fields": (
        "widened projections are not tracked per-op; there is no narrowing op"
    ),
}


def is_reversible(op: ManifestOp) -> bool:
    """Whether *op* has a total inverse."""
    return irreversible_reason(op) is None


def irreversible_reason(op: ManifestOp) -> str | None:
    """Why *op* cannot be inverted, or ``None`` when it can.

    ``canonicalize`` is reversible exactly when it only renames: a group of
    more than one class or relation is a merge, which discards where each
    property and identity came from.
    """
    if isinstance(op, CanonicalizeOp) and op.merges:
        return (
            "canonicalize merges classes or relations, which discards which "
            "source each property and identity came from"
        )
    return IRREVERSIBLE.get(getattr(op, "op", ""))


def invert_op(op: ManifestOp, *, manifest: GraphManifest) -> ManifestOp | None:
    """The op undoing *op*, computed against the **pre-state** *manifest*.

    Returns ``None`` when *op* is irreversible, and when it is reversible in
    general but not from this *manifest*. *manifest* must be the manifest as it
    was *before* *op* was applied — that is where the information an inverse
    needs still exists.

    An inverse is exact or absent. The handlers derive a candidate from the op's
    payload, and the payload says what the op *named*, not what it *did*: a
    removal names a property the type never had and is skipped forward, a
    relation-addressed op meets edges that disagree, a removal cascades over
    elements no single op restores. So the candidate is replayed, and one that
    does not land back on *manifest* is not offered.
    """
    if not is_reversible(op):
        return None

    handler = INVERTERS.get(op.op)
    if handler is None:
        logger.debug("no inverse handler for op %r", op.op)
        return None
    inverse = handler(op, manifest)
    if inverse is None or not _restores(manifest, op, inverse):
        return None
    return inverse


def _restores(manifest: GraphManifest, op: ManifestOp, inverse: ManifestOp) -> bool:
    """Whether *inverse* after *op* lands back on *manifest*, by content hash."""
    from .apply import apply_evolution
    from .hashing import manifest_hash

    try:
        round_trip = apply_evolution(
            manifest, [op, inverse], bump_version=False, finish_init=False
        )
    except ValueError:
        return False
    return manifest_hash(round_trip) == manifest_hash(manifest)


def invert_ops(
    ops: list[ManifestOp], *, manifest: GraphManifest
) -> tuple[list[ManifestOp], list[str]]:
    """Inverses for *ops* in reverse order, plus reasons for any that lack one.

    Each inverse is computed against the state *before* its own op, so the ops
    are replayed forward to reconstruct those intermediate states.
    """
    from .apply import apply_evolution
    from .hashing import manifest_hash

    states: list[GraphManifest] = [manifest]
    current = manifest
    for op in ops:
        current = apply_evolution(current, [op], bump_version=False, finish_init=False)
        states.append(current)

    inverses: list[ManifestOp] = []
    blockers: list[str] = []
    for index in range(len(ops) - 1, -1, -1):
        op = ops[index]
        reason = irreversible_reason(op)
        if reason is not None:
            blockers.append(f"{op.op}: {reason}")
            continue
        inverse = invert_op(op, manifest=states[index])
        if inverse is None:
            if manifest_hash(states[index]) == manifest_hash(states[index + 1]):
                # The forward op changed nothing (every entry it named was
                # already there), so the identity is its inverse.
                continue
            blockers.append(f"{op.op}: no inverse could be derived")
            continue
        inverses.append(inverse)
    return inverses, blockers


def inverse_per_op(
    ops: list[ManifestOp], *, manifest: GraphManifest
) -> list[ManifestOp | None]:
    """Each op's inverse, aligned with *ops*; ``None`` where there is none.

    Each inverse is computed against the state before its own op, as in
    :func:`invert_ops`. An op that changed nothing also gets ``None``.
    """
    from .apply import apply_evolution

    out: list[ManifestOp | None] = []
    current = manifest
    for op in ops:
        out.append(invert_op(op, manifest=current))
        current = apply_evolution(current, [op], bump_version=False, finish_init=False)
    return out


# -- per-op inverses ----------------------------------------------------


def _invert_add_vertices(op: AddVerticesOp, _manifest: GraphManifest) -> ManifestOp:
    return RemoveVerticesOp(names=[vertex.name for vertex in op.vertices])


def _invert_remove_vertices(
    op: RemoveVerticesOp, manifest: GraphManifest
) -> ManifestOp | None:
    vertices = _vertices(manifest)
    restored = [vertices[name] for name in op.names if name in vertices]
    if len(restored) != len(op.names):
        return None
    # Exact only when nothing cascaded: incident edges, profile entries and
    # pipeline steps go with the vertices, and re-adding the vertices brings none
    # of that back. ``invert_op`` replays the candidate and withholds it then.
    return AddVerticesOp(vertices=restored)


def _selectors(edges: list[Any]) -> list[EdgeSelector]:
    return [
        EdgeSelector(source=edge.source, target=edge.target, relation=edge.relation)
        for edge in edges
    ]


def _invert_add_edges(op: AddEdgesOp, _manifest: GraphManifest) -> ManifestOp:
    # ``apply_add_edges`` rejects an edge that already exists, so every listed
    # triple is new and removing exactly those triples is the exact inverse.
    return RemoveEdgesOp(edges=_selectors(op.edges))


def _invert_remove_edges(
    op: RemoveEdgesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore every edge the op addressed, by relation and by triple alike."""
    relations = set(op.relations)
    edge_ids = {selector.edge_id() for selector in op.edges}
    edges = [
        edge
        for edge in _edges(manifest)
        if edge.relation in relations or edge.edge_id in edge_ids
    ]
    if not edges or edge_ids - {edge.edge_id for edge in edges}:
        return None
    return AddEdgesOp(edges=edges)


def _invert_add_vertex_properties(
    op: AddVertexPropertiesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Remove only what the op added: a name already present is skipped forward."""
    vertices = _vertices(manifest)
    removals: dict[str, list[str]] = {}
    for name in op.additions:
        vertex = vertices.get(name)
        if vertex is None:
            return None
        present = {field.name for field in vertex.properties}
        added = [field for field in op.field_names(name) if field not in present]
        if added:
            removals[name] = added
    return RemoveVertexPropertiesOp(removals=removals) if removals else None


def _invert_remove_vertex_properties(
    op: RemoveVertexPropertiesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Re-declare what was removed: the fields themselves, not just their names.

    A field carries a type, a description and a grounding, and a name alone
    brings back none of them. A name the type never had was skipped forward and
    is skipped here too.
    """
    vertices = _vertices(manifest)
    additions: dict[str, list[Any]] = {}
    for name, fields in op.removals.items():
        vertex = vertices.get(name)
        if vertex is None:
            return None
        declared = {field.name: field for field in vertex.properties}
        restored = [declared[field] for field in fields if field in declared]
        if restored:
            additions[name] = restored
    return AddVertexPropertiesOp(additions=additions) if additions else None


def _by_relation_or_edge(
    manifest: GraphManifest, per_edge: dict[EdgeId, list[Any]]
) -> tuple[dict[str, list[Any]], dict[EdgeId, list[Any]]]:
    """*per_edge* collapsed to one entry per relation where every edge agrees.

    A relation whose edges all carry the same non-empty entry is addressed as
    the relation; the rest stay per edge, so siblings that disagree are each
    restored exactly.
    """
    by_relation: dict[str, list[Any]] = {}
    for edge in _edges(manifest):
        if edge.relation is not None:
            by_relation.setdefault(edge.relation, []).append(edge.edge_id)
    relation_wide: dict[str, list[Any]] = {}
    rest = dict(per_edge)
    for relation, edge_ids in by_relation.items():
        entries = [per_edge.get(edge_id, []) for edge_id in edge_ids]
        first = entries[0]
        if first and all(_same_entries(entry, first) for entry in entries[1:]):
            relation_wide[relation] = first
            for edge_id in edge_ids:
                rest.pop(edge_id, None)
    return relation_wide, {edge_id: entry for edge_id, entry in rest.items() if entry}


def _same_entries(a: list[Any], b: list[Any]) -> bool:
    def _key(entry: Any) -> Any:
        return entry if isinstance(entry, str) else entry.to_dict(skip_defaults=False)

    return [_key(x) for x in a] == [_key(x) for x in b]


def _selector(edge_id: EdgeId) -> dict[str, Any]:
    return {"source": edge_id[0], "target": edge_id[1], "relation": edge_id[2]}


def _invert_add_edge_properties(
    op: AddEdgePropertiesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Remove only what the op added, from each edge it added it to.

    The forward op skips a name an edge already has, so what it added is read
    per edge off the pre-state; a relation whose edges all gained the same
    names is removed relation-wide, the rest per edge.
    """
    edges = {edge.edge_id: edge for edge in _edges(manifest)}
    relations = {edge_id[2] for edge_id in edges if edge_id[2] is not None}
    if set(op.additions) - relations or any(
        entry.edge_id() not in edges for entry in op.per_edge
    ):
        return None
    added: dict[EdgeId, list[Any]] = {}
    for edge_id, edge in edges.items():
        present = {field.name for field in edge.properties}
        names: list[str] = []
        for entry in op.additions_for(edge_id):
            name = entry if isinstance(entry, str) else entry.name
            if name not in present and name not in names:
                names.append(name)
        added[edge_id] = names
    removals, per_edge = _by_relation_or_edge(manifest, added)
    if not removals and not per_edge:
        return None
    return RemoveEdgePropertiesOp(
        removals=removals,
        per_edge=[
            EdgePropertyRemovals(**_selector(edge_id), fields=names)
            for edge_id, names in per_edge.items()
        ],
    )


def _invert_remove_edge_properties(
    op: RemoveEdgePropertiesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Re-declare what was removed, on each edge, as that edge declared it.

    A relation whose edges all declared the same fields gets them back
    relation-wide, the rest per edge. ``invert_op`` withholds the result when
    re-adding does not reproduce the pre-state (property order, profile
    entries the removal pruned).
    """
    restored: dict[EdgeId, list[Any]] = {}
    for edge in _edges(manifest):
        removed = op.removals_for(edge.edge_id)
        restored[edge.edge_id] = [f for f in edge.properties if f.name in removed]
    additions, per_edge = _by_relation_or_edge(manifest, restored)
    if not additions and not per_edge:
        return None
    return AddEdgePropertiesOp(
        additions=additions,
        per_edge=[
            EdgePropertyAdditions(**_selector(edge_id), properties=fields)
            for edge_id, fields in per_edge.items()
        ],
    )


def _invert_rename_vertices(
    op: RenameVerticesOp, _manifest: GraphManifest
) -> ManifestOp:
    return RenameVerticesOp(renames=_flip(op.renames))


def _invert_rename_relations(
    op: RenameRelationsOp, _manifest: GraphManifest
) -> ManifestOp:
    return RenameRelationsOp(renames=_flip(op.renames))


def _invert_rename_resources(
    op: RenameResourcesOp, _manifest: GraphManifest
) -> ManifestOp:
    return RenameResourcesOp(renames=_flip(op.renames))


def _invert_rename_vertex_properties(
    op: RenameVertexPropertiesOp, _manifest: GraphManifest
) -> ManifestOp:
    return RenameVertexPropertiesOp(
        renames={name: _flip(mapping) for name, mapping in op.renames.items()}
    )


def _invert_rename_edge_properties(
    op: RenameEdgePropertiesOp, _manifest: GraphManifest
) -> ManifestOp:
    return RenameEdgePropertiesOp(
        renames={name: _flip(mapping) for name, mapping in op.renames.items()},
        per_edge=[
            EdgePropertyRenames(
                **_selector(entry.edge_id()), renames=_flip(entry.renames)
            )
            for entry in op.per_edge
        ],
    )


def _invert_add_vertex_indexes(
    op: AddVertexIndexesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Remove only the field-sets the op registered; registration is idempotent."""
    profile = _profile(manifest)
    removals: dict[str, list[list[str]]] = {}
    for name, indexes in op.indexes.items():
        present = (
            {tuple(ix.fields) for ix in profile.vertex_indexes.get(name, [])}
            if profile is not None
            else set()
        )
        added = [list(ix.fields) for ix in indexes if tuple(ix.fields) not in present]
        if added:
            removals[name] = added
    return RemoveVertexIndexesOp(indexes=removals) if removals else None


def _invert_remove_vertex_indexes(
    op: RemoveVertexIndexesOp, manifest: GraphManifest
) -> ManifestOp | None:
    profile = _profile(manifest)
    if profile is None:
        return None
    restored: dict[str, list[Index]] = {}
    for name, field_lists in op.indexes.items():
        wanted = {tuple(fields) for fields in field_lists}
        present = [
            index
            for index in profile.vertex_indexes.get(name, [])
            if tuple(index.fields) in wanted
        ]
        if len(present) != len(wanted):
            return None
        restored[name] = present
    return AddVertexIndexesOp(indexes=restored) if restored else None


def _invert_add_edge_indexes(
    op: AddEdgeIndexesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Remove what the op added; absent when that would drop a spec it found.

    The removal drops a spec it leaves bare, so a bare spec in the pre-state
    would not come back.
    """
    from .physical import is_bare_edge_spec

    profile = _profile(manifest)
    for entry in op.edges:
        spec = None if profile is None else _edge_spec(profile, entry)
        if spec is not None and is_bare_edge_spec(spec):
            return None
    return RemoveEdgeIndexesOp(
        edges=[
            EdgeIndexEntry(
                source=entry.source,
                target=entry.target,
                relation=entry.relation,
                purpose=entry.purpose,
                fields=[list(index.fields) for index in entry.indexes],
            )
            for entry in op.edges
        ]
    )


def _invert_remove_edge_indexes(
    op: RemoveEdgeIndexesOp, manifest: GraphManifest
) -> ManifestOp | None:
    profile = _profile(manifest)
    if profile is None:
        return None
    entries: list[EdgeIndexEntry] = []
    for entry in op.edges:
        spec = _edge_spec(profile, entry)
        if spec is None:
            return None
        wanted = {tuple(fields) for fields in entry.fields}
        present = [
            index
            for index in getattr(spec, "indexes", [])
            if tuple(index.fields) in wanted
        ]
        if len(present) != len(wanted):
            return None
        entries.append(
            EdgeIndexEntry(
                source=entry.source,
                target=entry.target,
                relation=entry.relation,
                purpose=entry.purpose,
                indexes=present,
            )
        )
    return AddEdgeIndexesOp(edges=entries) if entries else None


def _invert_set_edge_directed(
    op: SetEdgeDirectedOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Flip back only the edges that actually change, grouped by prior value."""
    by_prior: dict[bool, list[EdgeSelector]] = {True: [], False: []}
    existing = {(e.source, e.target, e.relation): e for e in _edges(manifest)}
    for selector in op.edges:
        edge = existing.get((selector.source, selector.target, selector.relation))
        if edge is None:
            return None
        by_prior[bool(edge.directed)].append(selector)

    groups = [(value, sel) for value, sel in by_prior.items() if sel]
    if len(groups) != 1:
        # Restoring mixed prior values needs two ops; the revision layer emits
        # one inverse per op, so refuse rather than restore half of it.
        return None
    directed, selectors = groups[0]
    return SetEdgeDirectedOp(edges=selectors, directed=directed)


def _invert_set_bindings(
    op: SetBindingsOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the bindings block the op replaced.

    Total: the op sets the block to a value or to ``None``, and the inverse
    sets it back to whatever is there now -- including ``None``, which is why
    the field is optional rather than required.
    """
    del op
    current = manifest.bindings
    return SetBindingsOp(
        bindings=current.model_copy(deep=True) if current is not None else None
    )


def _invert_set_db_profile(
    op: SetDbProfileOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the database profile the op replaced."""
    del op
    schema = manifest.graph_schema
    if schema is None:
        return None
    return SetDbProfileOp(profile=schema.db_profile.model_copy(deep=True))


def _invert_add_secondary_identities(
    op: AddSecondaryIdentitiesOp, _manifest: GraphManifest
) -> ManifestOp | None:
    removals: dict[str, list[str]] = {}
    for name, entries in op.additions.items():
        names = [entry.name for entry in entries if entry.name]
        if len(names) != len(entries):
            return None  # unnamed entries cannot be addressed for removal
        removals[name] = names
    return RemoveSecondaryIdentitiesOp(removals=removals)


def _invert_remove_secondary_identities(
    op: RemoveSecondaryIdentitiesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the withdrawn entries, resolving selectors the way the forward op does.

    A selector is a name, a field list, or the bare ``secondary`` shorthand;
    only the forward op's matcher knows all three, so it is reused rather than
    re-implemented against names alone.
    """
    from .identity import _matches_selector

    vertices = _vertices(manifest)
    additions: dict[str, list[Any]] = {}
    for name, selectors in op.removals.items():
        vertex = vertices.get(name)
        if vertex is None:
            return None
        declared = len(vertex.secondary_identities)
        present: list[Any] = []
        for selector in selectors:
            matched = [
                entry
                for entry in vertex.secondary_identities
                if _matches_selector(entry, selector, declared)
            ]
            if len(matched) != 1:
                return None
            if matched[0] not in present:
                present.append(matched[0])
        additions[name] = present
    return AddSecondaryIdentitiesOp(additions=additions) if additions else None


def _invert_replace_edge_identities(
    op: ReplaceEdgeIdentitiesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each edge's prior uniqueness keys from the pre-state.

    Partial by design: ``Edge.finish_init`` folds every non-endpoint identity
    token into ``properties``, and no single op both restores the keys and
    removes those properties. A new key naming a token that is neither an
    endpoint nor an existing property therefore has no inverse; returning
    ``None`` says so rather than restoring the keys and leaving the property.
    """
    existing = {(e.source, e.target, e.relation): e for e in _edges(manifest)}
    entries: list[EdgeIdentitiesEntry] = []
    for entry in op.edges:
        edge = existing.get(entry.edge_id())
        if edge is None:
            return None
        declared = {field.name for field in edge.properties} | {"source", "target"}
        if any(token not in declared for key in entry.identities for token in key):
            return None
        entries.append(
            EdgeIdentitiesEntry(
                source=entry.source,
                target=entry.target,
                relation=entry.relation,
                identities=[list(key) for key in edge.identities],
            )
        )
    return ReplaceEdgeIdentitiesOp(edges=entries)


def _invert_retarget_edges(op: RetargetEdgesOp, _manifest: GraphManifest) -> ManifestOp:
    """Retarget back: the new endpoints select, the old ones become the target."""
    return RetargetEdgesOp(
        edges=[
            EdgeRetargetEntry(
                source=entry.new_source or entry.source,
                target=entry.new_target or entry.target,
                relation=entry.relation,
                new_source=entry.source if entry.new_source else None,
                new_target=entry.target if entry.new_target else None,
            )
            for entry in op.edges
        ]
    )


def _invert_declare_edge_inverses(
    op: DeclareEdgeInversesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Retract exactly the declarations the op newly made."""
    schema = manifest.graph_schema
    edge_config = None if schema is None else schema.core_schema.edge_config
    declared = (
        {}
        if edge_config is None
        else inverse_map(edge_config.inverses, edge_config.symmetric)
    )
    # Naming both sides of one pair is a valid retraction, so no pair dedup.
    relations = sorted(
        {relation for relation in op.inverses if relation not in declared}
        | {name for name in op.symmetric if name not in declared}
    )
    return RetractEdgeInversesOp(relations=relations) if relations else None


def _invert_retract_edge_inverses(
    op: RetractEdgeInversesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Re-declare the retracted pairs and symmetric relations."""
    schema = manifest.graph_schema
    if schema is None:
        return None
    edge_config = schema.core_schema.edge_config
    named = set(op.relations)
    pairs = {
        pair.relation: pair.inverse
        for pair in edge_config.inverses
        if pair.relation in named or pair.inverse in named
    }
    symmetric = [name for name in edge_config.symmetric if name in named]
    if not pairs and not symmetric:
        return None
    return DeclareEdgeInversesOp(inverses=pairs, symmetric=symmetric)


def _invert_add_inverse_edges(
    op: AddInverseEdgesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Remove exactly the edges the forward op creates against this pre-state.

    Planned by the forward op's own derivation, so an inverse edge that already
    existed, or one realized natively, is accounted for the same way both ways.
    The declared pairs are not the op's to undo: it never declares.
    """
    from .inverse_edges import plan_inverse_edges

    if manifest.graph_schema is None:
        return None
    try:
        _, created = plan_inverse_edges(manifest.graph_schema, op.relations)
    except ValueError:
        return None
    if not created:
        return None
    return RemoveEdgesOp(edges=_selectors(created))


def _invert_set_native_inverses(
    op: SetNativeInversesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the prior state of the selected relations that actually change."""
    profile = _profile(manifest)
    if profile is None:
        return None
    changed = [
        relation
        for relation in op.relations
        if profile.has_native_inverse(relation) != op.enabled
    ]
    if not changed:
        return None
    return SetNativeInversesOp(relations=changed, enabled=not op.enabled)


def _invert_set_inverse_emission(
    op: SetInverseEmissionOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the prior flag of the addressed steps that actually change."""
    from graflo.architecture.contract.ingestion.steps.ref import find_edge_step

    ingestion = manifest.ingestion_model
    if ingestion is None:
        return None
    by_name = {resource.name: resource for resource in ingestion.resources}
    changed: dict[str, list] = {}
    for name, refs in op.steps.items():
        resource = by_name.get(name)
        if resource is None:
            return None
        flipped = [
            ref
            for ref in refs
            if (view := find_edge_step(resource.pipeline, ref)) is not None
            and view.emit_inverse != op.enabled
        ]
        if flipped:
            changed[name] = flipped
    if not changed:
        return None
    return SetInverseEmissionOp(steps=changed, enabled=not op.enabled)


def _invert_replace_identity(
    op: ReplaceIdentityOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each vertex's prior identity policy, read from the pre-state."""
    from .autogenerate import _identity_target

    vertices = _vertices(manifest)
    restored: dict[str, dict[str, Any]] = {}
    for name, spec in op.replacements.items():
        vertex = vertices.get(name)
        if vertex is None:
            return None
        if spec.retire != "keep":
            # Demotion and dropping mutate secondary identities and properties
            # too; restoring only the primary key would leave the rest changed.
            return None
        restored[name] = {"to": _identity_target(vertex), "retire": "keep"}
    return ReplaceIdentityOp(replacements=restored) if restored else None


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


def _invert_set_field_semantics(
    op: SetFieldSemanticsOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each property's prior grounding. Per-target, so always expressible."""
    schema = manifest.graph_schema
    if schema is None:
        return None
    by_name = {v.name: v for v in schema.core_schema.vertex_config.vertices}
    by_edge_id = {e.edge_id: e for e in _edges(manifest)}
    targets: list[FieldSemanticsTarget | EdgeFieldSemanticsTarget] = []
    for target in op.targets:
        holder = (
            by_name.get(target.vertex)
            if isinstance(target, FieldSemanticsTarget)
            else by_edge_id.get(target.edge_id())
        )
        if holder is None:
            return None
        field = next((f for f in holder.properties if f.name == target.field), None)
        if field is None:
            return None
        targets.append(target.model_copy(update={"semantics": field.semantics}))
    return SetFieldSemanticsOp(targets=targets)


def _invert_add_resources(
    op: AddResourcesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Remove the added resources -- unless the op also registered transforms.

    ``apply_add_resources`` rejects a name already present, so every listed
    resource is new. A transform the op registered, though, stays registered
    after ``remove_resources``, and no op withdraws one; so an op that brought
    a transform the pre-state did not hold has no single-op inverse.
    """
    if op.transforms:
        held = (
            {t.name for t in manifest.ingestion_model.transforms}
            if manifest.ingestion_model is not None
            else set()
        )
        if any(t.name not in held for t in op.transforms):
            return None
    return RemoveResourcesOp(names=[resource.name for resource in op.resources])


def _invert_remove_resources(
    op: RemoveResourcesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the removed resources -- unless bindings wired them.

    Removal also prunes the bindings that served the resource -- its
    ``resource_connector`` entries and a connector bound by ``resource_name`` --
    and no op restores those, so a wired resource has no single-op inverse.
    """
    if manifest.ingestion_model is None:
        return None
    by_name = {r.name: r for r in manifest.ingestion_model.resources}
    if any(name not in by_name for name in op.names):
        return None
    removed = set(op.names)
    if manifest.bindings is not None and (
        any(
            _bound_resource(entry) in removed
            for entry in manifest.bindings.resource_connector
        )
        or any(
            connector.resource_name in removed
            for connector in manifest.bindings.connectors
        )
    ):
        return None
    return AddResourcesOp(resources=[by_name[name] for name in op.names])


def _invert_replace_resources(
    op: ReplaceResourcesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Put back the definitions the op replaced -- unless it registered transforms.

    A transform the op registered stays registered after the definitions are
    put back, and no op withdraws one, as for ``add_resources``.
    """
    if manifest.ingestion_model is None:
        return None
    by_name = {r.name: r for r in manifest.ingestion_model.resources}
    if any(resource.name not in by_name for resource in op.resources):
        return None
    held = {t.name for t in manifest.ingestion_model.transforms}
    if any(t.name not in held for t in op.transforms):
        return None
    return ReplaceResourcesOp(
        resources=[by_name[resource.name] for resource in op.resources]
    )


def _invert_reorder_resources(
    op: ReorderResourcesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Put the named resources back in the order they ran before."""
    if manifest.ingestion_model is None:
        return None
    named = set(op.order)
    before = [r.name for r in manifest.ingestion_model.resources if r.name in named]
    if len(before) != len(named):
        return None
    return ReorderResourcesOp(order=before)


def _bound_resource(entry: Any) -> str | None:
    """The resource a ``resource_connector`` entry names, whether model or mapping."""
    if isinstance(entry, dict):
        value = entry.get("resource")
        return value if isinstance(value, str) else None
    return entry.resource


def _invert_canonicalize(op: CanonicalizeOp, _manifest: GraphManifest) -> ManifestOp:
    """Reverse every rename; attribute maps re-key onto the renamed class."""
    return CanonicalizeOp(
        vertices={new: old for old, new in op.vertices.items() if old != new},
        relations={new: old for old, new in op.relations.items() if old != new},
        properties={
            op.vertices.get(vertex, vertex): {
                new: old for old, new in renames.items() if old != new
            }
            for vertex, renames in op.properties.items()
            if any(old != new for old, new in renames.items())
        },
    )


#: Each reversible op kind's inverse builder: ``(op, pre-state) -> inverse | None``.
#: With :data:`IRREVERSIBLE`, it partitions the op vocabulary.
INVERTERS: dict[str, Any] = {
    "add_vertices": _invert_add_vertices,
    "remove_vertices": _invert_remove_vertices,
    "add_edges": _invert_add_edges,
    "remove_edges": _invert_remove_edges,
    "add_vertex_properties": _invert_add_vertex_properties,
    "remove_vertex_properties": _invert_remove_vertex_properties,
    "add_edge_properties": _invert_add_edge_properties,
    "remove_edge_properties": _invert_remove_edge_properties,
    "rename_vertices": _invert_rename_vertices,
    "rename_relations": _invert_rename_relations,
    "rename_resources": _invert_rename_resources,
    "rename_vertex_properties": _invert_rename_vertex_properties,
    "canonicalize": _invert_canonicalize,
    "rename_edge_properties": _invert_rename_edge_properties,
    "add_vertex_indexes": _invert_add_vertex_indexes,
    "remove_vertex_indexes": _invert_remove_vertex_indexes,
    "add_edge_indexes": _invert_add_edge_indexes,
    "remove_edge_indexes": _invert_remove_edge_indexes,
    "set_edge_directed": _invert_set_edge_directed,
    "set_bindings": _invert_set_bindings,
    "set_db_profile": _invert_set_db_profile,
    "set_vertex_semantics": _invert_set_vertex_semantics,
    "set_vertex_descriptions": _invert_set_vertex_descriptions,
    "set_vertex_subclass_of": _invert_set_vertex_subclass_of,
    "set_edge_descriptions": _invert_set_edge_descriptions,
    "set_edge_subproperty_of": _invert_set_edge_subproperty_of,
    "set_edge_semantics": _invert_set_edge_semantics,
    "set_field_semantics": _invert_set_field_semantics,
    "add_secondary_identities": _invert_add_secondary_identities,
    "remove_secondary_identities": _invert_remove_secondary_identities,
    "retarget_edges": _invert_retarget_edges,
    "add_inverse_edges": _invert_add_inverse_edges,
    "declare_edge_inverses": _invert_declare_edge_inverses,
    "retract_edge_inverses": _invert_retract_edge_inverses,
    "set_native_inverses": _invert_set_native_inverses,
    "set_inverse_emission": _invert_set_inverse_emission,
    "replace_identity": _invert_replace_identity,
    "replace_edge_identities": _invert_replace_edge_identities,
    "add_resources": _invert_add_resources,
    "remove_resources": _invert_remove_resources,
    "replace_resources": _invert_replace_resources,
    "reorder_resources": _invert_reorder_resources,
}


# -- accessors ----------------------------------------------------------


def _flip(mapping: dict[str, str]) -> dict[str, str]:
    """Invert a rename map.

    Sound only because the rename ops reject non-injective maps at construction
    (``validate_rename_map_is_injective``): flipping ``{a: c, b: c}`` would silently
    drop one entry and make the "inverse" lossy. The flipped map is itself validated
    when the inverse op is constructed, so a violation surfaces rather than replaying
    a corrupted manifest.
    """
    return {new: old for old, new in mapping.items()}


def _vertices(manifest: GraphManifest) -> dict[str, Any]:
    schema = manifest.graph_schema
    if schema is None:
        return {}
    return {v.name: v for v in schema.core_schema.vertex_config.vertices}


def _edges(manifest: GraphManifest) -> list[Any]:
    schema = manifest.graph_schema
    if schema is None:
        return []
    return list(schema.core_schema.edge_config.edges)


def _profile(manifest: GraphManifest) -> Any:
    schema = manifest.graph_schema
    return None if schema is None else schema.db_profile


def _edge_spec(profile: Any, entry: EdgeIndexEntry) -> Any:
    key = (entry.source, entry.target, entry.relation, entry.purpose)
    for spec in getattr(profile, "edge_specs", []):
        if spec.physical_key == key:
            return spec
    return None


__all__ = [
    "INVERTERS",
    "IRREVERSIBLE",
    "invert_op",
    "invert_ops",
    "irreversible_reason",
    "is_reversible",
]
