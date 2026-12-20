"""The schema's aggregate marks: ``member_of``, ``derived`` and ``writer``.

A member type is a weak entity: it belongs to one root type and is reached from
it through its via edge. A derived type is written by reconcile only. A root
type marked ``writer: container`` is defined by a container writer. This module
checks that the marks agree with each other and with the declared vertices and
edges; what they mean for the writers is checked against the manifest
(:mod:`graflo.architecture.contract.aggregate`).
"""

from __future__ import annotations

from graflo.architecture.schema.edge import EdgeConfig
from graflo.architecture.schema.vertex import VertexConfig


def member_types(vertex_config: VertexConfig) -> dict[str, str]:
    """Each member type, mapped to its root type."""
    return {
        v.name: v.member_of.type
        for v in vertex_config.vertices
        if v.member_of is not None
    }


def derived_vertex_types(vertex_config: VertexConfig) -> set[str]:
    """The vertex types marked ``derived``."""
    return {v.name for v in vertex_config.vertices if v.derived}


def container_root_types(vertex_config: VertexConfig) -> set[str]:
    """The root types a container writer defines."""
    return {v.name for v in vertex_config.vertices if v.writer == "container"}


def has_aggregate_marks(vertex_config: VertexConfig, edge_config: EdgeConfig) -> bool:
    """Whether any vertex or edge type carries ``member_of``, ``derived`` or ``writer``."""
    return any(
        v.member_of is not None or v.derived or v.writer is not None
        for v in vertex_config.vertices
    ) or any(e.derived for _, e in edge_config.items())


def aggregate_mark_errors(
    vertex_config: VertexConfig, edge_config: EdgeConfig
) -> list[str]:
    """Why the marks contradict each other or the schema; empty when they agree."""
    errors: list[str] = []
    members = member_types(vertex_config)
    derived = derived_vertex_types(vertex_config)
    vertices = vertex_config.vertex_set
    declared = dict(edge_config.items())
    for vertex in vertex_config.vertices:
        name = vertex.name
        if vertex.writer == "container" and vertex.identity_mode != "natural":
            errors.append(
                f"{name!r} is defined by a container writer, so its key must be "
                f"one the writer carries; its identity is {vertex.identity_mode}"
            )
        member_of = vertex.member_of
        if member_of is None:
            continue
        root = member_of.type
        if root not in vertices:
            errors.append(
                f"{name!r} is a member of {root!r}, which the schema does not declare"
            )
        elif root in members:
            errors.append(
                f"{name!r} is a member of {root!r}, which is itself a member of "
                f"{members[root]!r}; a member's root is a root type"
            )
        elif root in derived:
            errors.append(
                f"{name!r} is a member of {root!r}, which is derived; reconcile "
                "writes no aggregate"
            )
        # A member's key digests its own identity fields with its root's key.
        if vertex.identity_mode == "assigned":
            errors.append(
                f"{name!r} is a member, keyed by its root's key and its own "
                "identity fields; an assigned identity has none"
            )
        elif vertex.identity_mode == "natural":
            errors.append(
                f"{name!r} is a member, keyed by a digest of its root's key and "
                "its own identity fields; declare its identity as hash over "
                f"{list(vertex.identity)}"
            )
        via = member_of.via
        if {via.source, via.target} != {name, root}:
            errors.append(
                f"{name!r} is a member of {root!r} via edge {via.edge_id}, which "
                f"does not join {name!r} to {root!r}"
            )
        elif via.edge_id not in declared:
            errors.append(
                f"{name!r} is a member of {root!r} via edge {via.edge_id}, which "
                "the schema does not declare"
            )
        elif declared[via.edge_id].derived:
            errors.append(
                f"{name!r} is a member of {root!r} via edge {via.edge_id}, which "
                "is derived; a via edge is written with its root"
            )
    for edge_id, edge in declared.items():
        if not edge.derived:
            continue
        for end in (edge.source, edge.target):
            if end in members:
                errors.append(
                    f"derived edge {edge_id} touches {end!r}, a member of "
                    f"{members[end]!r}; only its root's writer writes a member's edges"
                )
                break
    return errors


__all__ = [
    "aggregate_mark_errors",
    "container_root_types",
    "derived_vertex_types",
    "has_aggregate_marks",
    "member_types",
]
