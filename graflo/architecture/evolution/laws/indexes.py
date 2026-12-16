"""The laws of the indexes ops: how each applies, what it writes and reads, how it is undone."""

from __future__ import annotations

from typing import Any

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import Index
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.database_features import EdgePhysicalSpec

from .. import ops
from ..footprint import (
    PROPERTY,
    RelationAliases,
    Slot,
    _edge_triple_writes,
    _reads_profile,
    property_slot,
    relation_slot,
    vertex_slot,
)
from ..ops import (
    AddEdgeIndexesOp,
    AddVertexIndexesOp,
    EdgeIndexEntry,
    ManifestOp,
    RemoveEdgeIndexesOp,
    RemoveVertexIndexesOp,
)
from ..physical import bare_edge_spec, is_bare_edge_spec
from ..refusal_subjects import edge_subject, names, prop_subject
from . import register
from ._shared import _profile


def _vertex_indexes_writes(
    op: ops.AddVertexIndexesOp | ops.RemoveVertexIndexesOp,
    base: GraphManifest | None,
) -> set[Slot]:
    return {(*vertex_slot(vertex), "index") for vertex in op.indexes}


@_reads_profile
@_reads_profile
def _remove_vertex_indexes_reads(
    op: ops.RemoveVertexIndexesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    """The fields each index is on: removing one of them rewrites the index."""
    return {
        property_slot(vertex, field)
        for vertex, indexes in op.indexes.items()
        for fields in indexes
        for field in fields
    }


@_reads_profile
def _edge_indexes_reads(
    op: ops.AddEdgeIndexesOp | ops.RemoveEdgeIndexesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for entry in op.edges:
        reads |= {vertex_slot(entry.source), vertex_slot(entry.target)}
        if entry.relation is not None:
            reads.add((*relation_slot(entry.relation), PROPERTY))
    return reads


@_reads_profile
def _add_vertex_indexes_reads(
    op: ops.AddVertexIndexesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for vertex, indexes in op.indexes.items():
        for index in indexes:
            reads |= {property_slot(vertex, field) for field in index.properties}
    return reads


def _invert_add_vertex_indexes(
    op: AddVertexIndexesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Remove only the field-sets the op registered; registration is idempotent."""
    profile = _profile(manifest)
    removals: dict[str, list[list[str]]] = {}
    for name, indexes in op.indexes.items():
        present = (
            {tuple(ix.properties) for ix in profile.vertex_indexes.get(name, [])}
            if profile is not None
            else set()
        )
        added = [
            list(ix.properties) for ix in indexes if tuple(ix.properties) not in present
        ]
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
            if tuple(index.properties) in wanted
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
    from ..physical import is_bare_edge_spec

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
                properties=[list(index.properties) for index in entry.indexes],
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
        wanted = {tuple(fields) for fields in entry.properties}
        present = [
            index
            for index in getattr(spec, "indexes", [])
            if tuple(index.properties) in wanted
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


def _edge_spec(profile: Any, entry: EdgeIndexEntry) -> Any:
    key = (entry.source, entry.target, entry.relation, entry.purpose)
    for spec in getattr(profile, "edge_specs", []):
        if spec.physical_key == key:
            return spec
    return None


def _derived_secondary_identity_field_sets(
    manifest: GraphManifest, vertex_name: str
) -> set[frozenset[str]]:
    schema = manifest.graph_schema
    if schema is None:
        return set()
    for vertex in schema.core_schema.vertex_config.vertices:
        if vertex.name == vertex_name:
            return {entry.field_set for entry in vertex.secondary_identities}
    return set()


def apply_add_vertex_indexes(manifest: GraphManifest, op: AddVertexIndexesOp) -> None:
    """Author secondary indexes on vertices."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "add_vertex_indexes requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    vertex_config = schema.core_schema.vertex_config
    unknown = sorted(set(op.indexes) - vertex_config.vertex_set)
    if unknown:
        raise OpRefusal(
            f"add_vertex_indexes: unknown vertices: {unknown}",
            check="unknown-vertex",
            subjects=names(unknown),
        )

    for vertex_name, indexes in op.indexes.items():
        declared = {
            field.name
            for vertex in vertex_config.vertices
            if vertex.name == vertex_name
            for field in vertex.properties
        }
        for index in indexes:
            missing = [name for name in index.properties if name not in declared]
            if missing:
                raise OpRefusal(
                    f"add_vertex_indexes: vertex '{vertex_name}' does not declare "
                    f"{missing}",
                    check="unknown-property",
                    subjects=names(prop_subject(vertex_name, name) for name in missing),
                )
            schema.db_profile.add_vertex_index(vertex_name, index.model_copy(deep=True))

    schema.finish_init()


def apply_remove_vertex_indexes(
    manifest: GraphManifest, op: RemoveVertexIndexesOp
) -> None:
    """Withdraw authored vertex indexes, refusing to touch derived ones."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "remove_vertex_indexes requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    unknown = sorted(set(op.indexes) - schema.core_schema.vertex_config.vertex_set)
    if unknown:
        raise OpRefusal(
            f"remove_vertex_indexes: unknown vertices: {unknown}",
            check="unknown-vertex",
            subjects=names(unknown),
        )

    for vertex_name, field_lists in op.indexes.items():
        derived = _derived_secondary_identity_field_sets(manifest, vertex_name)
        doomed = {frozenset(fields) for fields in field_lists}
        collision = sorted(sorted(entry) for entry in doomed & derived)
        if collision:
            raise OpRefusal(
                f"remove_vertex_indexes: vertex '{vertex_name}' indexes {collision} "
                "are derived from secondary_identities and would be re-registered by "
                "the next finish_init; use RemoveSecondaryIdentitiesOp instead",
                check="still-referenced",
                subjects=(vertex_name,),
            )

        existing = schema.db_profile.vertex_indexes.get(vertex_name, [])
        present = {frozenset(index.properties) for index in existing}
        unmatched = sorted(sorted(entry) for entry in doomed - present)
        if unmatched:
            raise OpRefusal(
                f"remove_vertex_indexes: vertex '{vertex_name}' has no index on "
                f"{unmatched}",
                check="unknown-index",
                subjects=(vertex_name,),
            )
        schema.db_profile.vertex_indexes[vertex_name] = [
            index for index in existing if frozenset(index.properties) not in doomed
        ]

    # finish_init prunes any entry this emptied — an empty list and an absent
    # key mean the same thing but hash differently.
    schema.finish_init()


def _edge_spec_for(
    manifest: GraphManifest, key: tuple[str, str, str | None, str | None]
) -> EdgePhysicalSpec | None:
    schema = manifest.graph_schema
    if schema is None:
        return None
    for spec in schema.db_profile.edge_specs:
        if spec.physical_key == key:
            return spec
    return None


def apply_add_edge_indexes(manifest: GraphManifest, op: AddEdgeIndexesOp) -> None:
    """Author secondary indexes on edge physical specs."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "add_edge_indexes requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    known_edges = {edge.edge_id for edge in schema.core_schema.edge_config.edges}
    for entry in op.edges:
        edge_id = (entry.source, entry.target, entry.relation)
        if edge_id not in known_edges:
            raise OpRefusal(
                f"add_edge_indexes: unknown edge: {edge_id}",
                check="unknown-edge",
                subjects=(edge_subject(*edge_id),),
            )
        if not entry.indexes:
            raise OpRefusal(
                f"add_edge_indexes: edge {edge_id} lists no indexes",
                check="invalid-op",
                subjects=(edge_subject(*edge_id),),
            )

        spec = _edge_spec_for(manifest, entry.physical_key())
        if spec is None:
            # The edge is declared (checked above); its first index for this
            # purpose brings the spec, which the last one's removal drops.
            spec = bare_edge_spec(entry.physical_key())
            schema.db_profile.edge_specs.append(spec)
        existing = {frozenset(index.properties) for index in spec.indexes}
        additions: list[Index] = []
        for index in entry.indexes:
            if frozenset(index.properties) in existing:
                raise OpRefusal(
                    f"add_edge_indexes: {entry.physical_key()} already indexes "
                    f"{index.properties}",
                    check="already-exists",
                    subjects=(edge_subject(*edge_id),),
                )
            existing.add(frozenset(index.properties))
            additions.append(index.model_copy(deep=True))
        spec.indexes = [*spec.indexes, *additions]

    schema.finish_init()


def apply_remove_edge_indexes(manifest: GraphManifest, op: RemoveEdgeIndexesOp) -> None:
    """Withdraw authored indexes from edge physical specs."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "remove_edge_indexes requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    known_edges = {edge.edge_id for edge in schema.core_schema.edge_config.edges}
    for entry in op.edges:
        edge_id = (entry.source, entry.target, entry.relation)
        if not entry.properties:
            raise OpRefusal(
                f"remove_edge_indexes: edge {entry.physical_key()} lists no fields",
                check="invalid-op",
                subjects=(edge_subject(*edge_id),),
            )
        spec = _edge_spec_for(manifest, entry.physical_key())
        if spec is None and edge_id not in known_edges:
            raise OpRefusal(
                f"remove_edge_indexes: no physical spec for {entry.physical_key()}",
                check="unknown-edge",
                subjects=(edge_subject(*edge_id),),
            )
        if spec is None:
            # A declared edge with no spec for this purpose holds no index to remove.
            raise OpRefusal(
                f"remove_edge_indexes: no physical spec for {entry.physical_key()}",
                check="unknown-index",
                subjects=(edge_subject(*edge_id),),
            )
        doomed = {frozenset(fields) for fields in entry.properties}
        present = {frozenset(index.properties) for index in spec.indexes}
        unmatched = sorted(sorted(item) for item in doomed - present)
        if unmatched:
            raise OpRefusal(
                f"remove_edge_indexes: {entry.physical_key()} has no index on "
                f"{unmatched}",
                check="unknown-index",
                subjects=(edge_subject(*edge_id),),
            )
        spec.indexes = [
            index for index in spec.indexes if frozenset(index.properties) not in doomed
        ]
        if is_bare_edge_spec(spec):
            # An empty spec and an absent one mean the same thing but hash
            # differently, so the one this emptied goes.
            schema.db_profile.edge_specs = [
                other for other in schema.db_profile.edge_specs if other is not spec
            ]

    schema.finish_init()


register(
    ops.AddVertexIndexesOp,
    apply=apply_add_vertex_indexes,
    writes=_vertex_indexes_writes,
    reads=_add_vertex_indexes_reads,
    invert=_invert_add_vertex_indexes,
    split=(("indexes", "keys"),),
)


register(
    ops.RemoveVertexIndexesOp,
    apply=apply_remove_vertex_indexes,
    writes=_vertex_indexes_writes,
    reads=_remove_vertex_indexes_reads,
    invert=_invert_remove_vertex_indexes,
    split=(("indexes", "keys"),),
)


register(
    ops.AddEdgeIndexesOp,
    apply=apply_add_edge_indexes,
    writes=_edge_triple_writes,
    reads=_edge_indexes_reads,
    invert=_invert_add_edge_indexes,
    split=(("edges", "items"),),
)


register(
    ops.RemoveEdgeIndexesOp,
    apply=apply_remove_edge_indexes,
    writes=_edge_triple_writes,
    reads=_edge_indexes_reads,
    invert=_invert_remove_edge_indexes,
    split=(("edges", "items"),),
)
