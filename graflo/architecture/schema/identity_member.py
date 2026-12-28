"""Member identity: a key composed of the root's key and the member's own fields.

A member type (``member_of``) is a weak entity. Its own identity fields, its
partial key, tell apart the members of one root; its key is the digest of
them together with its root's type and key (rule
:data:`~graflo.architecture.schema.identity_digest.MEMBER_RULE`), stored where
its ``hash`` identity is. Two roots therefore never share a member.

The cast keys a member from its record's root
(:mod:`~graflo.architecture.schema.record_root`): the one vertex of its root type
that carries a field of the resource's property group of that type. A ``blank``
member keeps its Skolem key, which already digests every keyed vertex of its
record, its root among them.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import Any

import rfc8785

from graflo.architecture.graph_types.location import LocationIndex
from graflo.architecture.graph_types.transform import VertexRep
from graflo.architecture.schema.identity_blank import (
    has_no_value,
    identity_value_text,
)
from graflo.architecture.schema.identity_digest import DigestPlans
from graflo.architecture.schema.record_root import RecordRootError, record_root
from graflo.architecture.schema.vertex import (
    SYNTHETIC_ID_FIELD,
    Vertex,
    VertexConfig,
)

AccVertex = Mapping[str, Mapping[LocationIndex, list[VertexRep]]]


def member_root(
    acc_vertex: AccVertex,
    vertex_config: VertexConfig,
    member: str,
    group: Collection[str],
) -> dict[str, Any]:
    """``{"type", "key"}`` of the root of *member* in one record's cast.

    The key holds the text of each identity value of the record's root of
    the member's root type, as a blank key renders its neighbours.

    Args:
        acc_vertex: The record's vertices, by type and location.
        vertex_config: The schema's vertices.
        member: The member type.
        group: The resource's property group of the member's root type.

    Raises:
        RecordRootError: The record defines no vertex of the root type, or
            several.
    """
    member_of = vertex_config._get_vertex_by_name(member).member_of
    assert member_of is not None
    root = member_of.type
    vertex = vertex_config._get_vertex_by_name(root)
    props = {p.name: p for p in vertex.properties}

    def key(doc: Mapping[str, Any]) -> bytes | None:
        values = [doc.get(f) for f in vertex.identity]
        if not values or any(has_no_value(v) for v in values):
            return None
        return rfc8785.dumps(
            [
                identity_value_text(v, props.get(f))
                for f, v in zip(vertex.identity, values)
            ]
        )

    docs = [
        rep.vertex
        for reps in acc_vertex.get(root, {}).values()
        for rep in reps
        if rep.find is None
    ]
    found = record_root(docs, group, key, root_type=root)
    if not found:
        raise RecordRootError(
            f"the record casts {member!r}, a member of {root!r}, and defines no "
            f"{root!r}; a member is keyed by its record's root"
        )
    return root_ref(vertex, found[0])


def root_ref(root: Vertex, doc: Mapping[str, Any]) -> dict[str, Any]:
    """``{"type", "key"}`` of the *root* vertex *doc*, as a member's key digests it."""
    props = {p.name: p for p in root.properties}
    return {
        "type": root.name,
        "key": [identity_value_text(doc.get(f), props.get(f)) for f in root.identity],
    }


def ensure_member_identities_in_acc_vertex(
    acc_vertex: AccVertex,
    plans: DigestPlans,
    groups: Mapping[str, Collection[str]],
) -> None:
    """Key every ``hash`` member of one record's cast with its root's key.

    Run after the other digest identities and before blank keys, which digest
    the record's keyed vertices, members included. A member that already
    carries its key keeps it.

    Args:
        acc_vertex: The record's vertices, by type and location.
        plans: The schema's digest plans.
        groups: The resource's property group of each root type it defines.

    Raises:
        RecordRootError: See :func:`member_root`.
    """
    vertex_config = plans.vertex_config
    for name, by_location in acc_vertex.items():
        if not by_location:
            continue
        plan = plans.plan(name)
        if plan is None or plan.vertex.member_of is None:
            continue
        field = plan.vertex.identity[0] if plan.vertex.identity else SYNTHETIC_ID_FIELD
        root: dict[str, Any] | None = None
        for reps in by_location.values():
            for rep in reps:
                if rep.find is not None:
                    continue
                if root is None:
                    root = member_root(
                        acc_vertex,
                        vertex_config,
                        name,
                        groups.get(plan.vertex.member_of.type, ()),
                    )
                plan.ensure(rep.vertex, field, root=root)


__all__ = [
    "ensure_member_identities_in_acc_vertex",
    "member_root",
]
