"""Pure merge helpers for logical vertices and edges."""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from functools import reduce

from graflo.architecture.graph_types import EdgeId
from graflo.architecture.refusal import Refusal, RefusalKind
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.hierarchy import rewrite_edge_refs
from graflo.architecture.schema.identity_funnel import IdentityFunnel
from graflo.architecture.schema.semantics import fold_descriptions, merge_semantics
from graflo.architecture.schema.vertex import (
    SecondaryIdentity,
    SuperClass,
    Vertex,
    union_property_lists,
)
from graflo.filter.onto import FilterExpression


class VertexMergeError(Refusal):
    """Two vertex declarations that cannot be unioned into one.

    Identity is the subject of every rule here. The four modes are mutually
    exclusive by construction, a funnel's branch order *is* its key, and a
    secondary identity's name is what an edge step selects by -- so none of
    them has a weaker-wins ordering the union could apply on the author's
    behalf.

    ``into_name`` is the merged vertex the union was heading for, and
    ``properties`` the offending names where the rule has them (the hash
    properties, a secondary identity's field-set). ``subjects`` is empty: this
    layer has no notion of left, right or merged -- it is reached from
    merge, from ``merge_vertices`` and from a per-side canonicalize alike --
    so the caller that knows the scope builds the ids.
    """

    def __init__(
        self,
        message: str,
        *,
        check: RefusalKind,
        into_name: str,
        properties: tuple[str, ...] = (),
    ) -> None:
        super().__init__(message, check=check)
        self.into_name = into_name
        self.properties = properties


class EdgeMergeError(Refusal):
    """Two declarations of one logical edge that disagree on what it is.

    ``edge_id`` leaves ``type`` and ``by`` out so two sources can describe one
    logical edge, which is what makes the disagreement expressible at all.
    """

    def __init__(self, message: str, *, check: RefusalKind, edge_id: EdgeId) -> None:
        super().__init__(message, check=check)
        self.edge_id = edge_id


def _merge_identity_funnels(
    vertices: list[Vertex], into_name: str
) -> IdentityFunnel | None:
    """Carry an identity funnel through a merge, refusing to invent one.

    Branch order *is* the policy, and branch ids take part in the digest, so
    concatenating two different funnels would silently rekey existing data.
    A single funnel (or several identical ones) carries through; anything else
    is the author's call to make explicitly.
    """
    funnels = [v.identity_funnel for v in vertices if v.identity_funnel is not None]
    if not funnels:
        return None
    first = funnels[0]
    divergent = [f for f in funnels[1:] if f != first]
    if divergent:
        raise VertexMergeError(
            f"Cannot merge into vertex '{into_name}': sources declare different "
            "identity funnels. Branch order and branch ids determine the key, so "
            "they cannot be unioned automatically — replace the identity "
            "explicitly with the funnel you want.",
            check="identity-funnel-conflict",
            into_name=into_name,
        )
    return first


_POSITIONAL_SECONDARY_NAME = re.compile(r"secondary_\d+")


def is_positional_secondary_name(name: str | None) -> bool:
    """Whether *name* is the auto-name ``Vertex`` assigns by list position."""
    return name is not None and _POSITIONAL_SECONDARY_NAME.fullmatch(name) is not None


def _union_secondary_identities(
    vertices: list[Vertex], into_name: str, primary: list[str]
) -> list[SecondaryIdentity]:
    """Union secondary identities across *vertices*, subsumed entries dropped.

    A set that equals the merged primary identity is dropped rather than kept: it is
    subsumed by the primary, and ``Vertex._validated_secondary_identities`` rejects a
    restatement of the primary outright. Names are a real constraint either way —
    edge steps select by name — so a name reused for two different field-sets
    raises, and so does one field-set carrying two different names: the merged
    vertex can honour only one, and dropping the other breaks every step that
    selected it. Positional auto-names (``secondary_<n>``) carry no such claim:
    they are dropped here and re-derived by the merged vertex, and an authored
    name wins over one for the same field-set.
    """
    primary_set = frozenset(primary)
    by_field_set: dict[frozenset[str], SecondaryIdentity] = {}
    names: dict[str, frozenset[str]] = {}

    for vertex in vertices:
        for entry in vertex.secondary_identities:
            if is_positional_secondary_name(entry.name):
                entry = entry.model_copy(update={"name": None})
            # The name is claimed before any subsumption check: a name that
            # disappears because its field-set equals the primary must still
            # not be reused for a different field-set by another source.
            if entry.name is not None:
                claimed = names.get(entry.name)
                if claimed is not None and claimed != entry.field_set:
                    raise VertexMergeError(
                        f"Cannot merge into vertex '{into_name}': secondary identity "
                        f"name '{entry.name}' refers to {sorted(claimed)} and "
                        f"{sorted(entry.field_set)} on different sources",
                        check="secondary-identity-conflict",
                        into_name=into_name,
                        properties=tuple(sorted(claimed | entry.field_set)),
                    )
                names[entry.name] = entry.field_set
            if entry.field_set == primary_set:
                continue
            prior = by_field_set.get(entry.field_set)
            if prior is None or (prior.name is None and entry.name is not None):
                by_field_set[entry.field_set] = entry
            elif (
                prior.name is not None
                and entry.name is not None
                and prior.name != entry.name
            ):
                raise VertexMergeError(
                    f"Cannot merge into vertex '{into_name}': secondary identity "
                    f"{sorted(entry.field_set)} is named '{prior.name}' and "
                    f"'{entry.name}' on different sources; edge steps select by "
                    "name, so align the names before merging",
                    check="secondary-identity-conflict",
                    into_name=into_name,
                    properties=tuple(sorted(entry.field_set)),
                )

    return list(by_field_set.values())


def synthetic_key_fields(vertex: Vertex) -> frozenset[str]:
    """The fields *vertex* keys on that no record carries.

    Only a digest identity (hash or funnel) has them: the cast replaces a
    record's own value there with the digest, and ``Vertex`` refuses a real
    column there. A blank or assigned key keeps a value the record supplies.
    """
    if vertex.identity_mode != "hash":
        return frozenset()
    return frozenset(vertex.identity)


def _plain_key(vertex: Vertex) -> tuple[str, ...] | None:
    """*vertex*'s natural key, or ``None`` if it keys another way."""
    if (
        vertex.blank
        or vertex.assigned
        or vertex.hash_identity_properties
        or vertex.identity_funnel is not None
    ):
        return None
    return tuple(vertex.identity)


def refuse_disagreeing_keys(
    vertices: list[Vertex],
    into_name: str,
    *,
    check: RefusalKind = "identity-disagreement",
    remedy: str = "declare the merged identity in a merge_manifests equivalence",
) -> None:
    """Refuse merging *vertices* whose keys no merged key can serve.

    Two members with different natural keys would merge onto the union of the
    keys, which no record carries; a member with a natural key and one keyed by
    a digest would merge onto the digest, which the first member's records
    cannot compute. Either way the merged type keys on fields its records lack.
    The refusal carries *check*, and its message ends with *remedy*.
    """
    plain = {v.name: key for v in vertices if (key := _plain_key(v))}
    digest = sorted(
        v.name
        for v in vertices
        if v.hash_identity_properties or v.identity_funnel is not None
    )
    if len({frozenset(key) for key in plain.values()}) > 1 or (plain and digest):
        keyed = "; ".join(f"{name}={list(key)}" for name, key in plain.items())
        hashed = f"; digest-keyed: {digest}" if plain and digest else ""
        raise VertexMergeError(
            f"Cannot merge into vertex '{into_name}': its sources key their "
            f"records differently ({keyed}{hashed}), so the merged key would "
            "need fields some records lack. Give the sources one key first, or "
            f"{remedy}.",
            check=check,
            into_name=into_name,
        )


def merge_vertex_models(
    vertices: list[Vertex],
    into_name: str,
    *,
    retype_remedy: str | None = None,
    rekeyed: bool = False,
) -> Vertex:
    """Merge vertex definitions into a single :class:`Vertex`.

    Identity mode is carried through the merge: ``blank`` / ``assigned`` propagate when
    any source declares them, and ``hash_identity_properties`` / ``secondary_identities``
    are unioned. The mutual exclusions enforced by :meth:`Vertex.set_identity` are
    checked here so the failure names the merge rather than surfacing from pydantic.
    ``retype_remedy`` replaces the fix a property type clash suggests.

    ``rekeyed``: the caller replaces the merged identity with one it declares,
    so the sources' own key modes (funnel, hash properties, ``blank``,
    ``assigned``) are set aside rather than reconciled; their disagreement
    cannot reach the result. Their synthetic key fields go with them, unless
    another source carries the name as a real column.
    """
    if not vertices:
        raise ValueError("merge_vertex_models requires at least one vertex")
    synthetic: set[str] = set()
    if rekeyed:
        synthetic = set().union(*(synthetic_key_fields(v) for v in vertices))
        synthetic -= {
            name
            for v in vertices
            for name in v.property_names
            if name not in synthetic_key_fields(v)
        }
        vertices = [
            v.model_copy(
                update={
                    "identity_funnel": None,
                    "hash_identity_properties": [],
                    "blank": False,
                    "assigned": False,
                }
            )
            for v in vertices
        ]

    props = union_property_lists(
        (f for v in vertices for f in v.properties if f.name not in synthetic),
        owner=f"vertex {into_name!r}",
        retype_remedy=retype_remedy,
    )

    identity_out: list[str] = []
    seen_id: set[str] = set(synthetic)
    for v in vertices:
        for x in v.identity:
            if x not in seen_id:
                identity_out.append(x)
                seen_id.add(x)

    # Deduplicated like every other list field; merge runs this merge twice
    # (per side, then at union), so a repeated filter would otherwise compound.
    filters_out: list[FilterExpression] = []
    seen_filters: set[str] = set()
    for v in vertices:
        for f in v.filters:
            key = json.dumps(
                f.to_dict(skip_defaults=False), sort_keys=True, default=str
            )
            if key not in seen_filters:
                seen_filters.add(key)
                filters_out.append(f)

    desc_out = fold_descriptions((v.description for v in vertices), " / ")

    blank_out = any(v.blank for v in vertices)
    assigned_out = any(v.assigned for v in vertices)
    if blank_out and assigned_out:
        raise VertexMergeError(
            f"Cannot merge into vertex '{into_name}': sources mix blank and assigned "
            "identity modes, which are mutually exclusive",
            check="identity-mode-conflict",
            into_name=into_name,
        )

    hash_out: list[str] = []
    seen_hash: set[str] = set()
    for v in vertices:
        for name in v.hash_identity_properties:
            if name not in seen_hash:
                hash_out.append(name)
                seen_hash.add(name)
    if assigned_out and hash_out:
        raise VertexMergeError(
            f"Cannot merge into vertex '{into_name}': an assigned source cannot be "
            f"merged with hash-identity sources (hash properties: {hash_out})",
            check="identity-mode-conflict",
            into_name=into_name,
            properties=tuple(hash_out),
        )
    if blank_out and hash_out:
        # The one pair neither this kernel nor ``Vertex.set_identity`` used to
        # refuse. It validates, and ``identity_mode`` reads ``blank`` first, so
        # the merged vertex keys on a generated id and the declared digest is
        # never consulted -- rows that should have deduplicated silently do not.
        raise VertexMergeError(
            f"Cannot merge into vertex '{into_name}': a blank source cannot be "
            f"merged with hash-identity sources (hash properties: {hash_out}). A "
            "blank vertex keys on a generated id, so the digest would never be "
            "consulted.",
            check="identity-mode-conflict",
            into_name=into_name,
            properties=tuple(hash_out),
        )

    funnel_out = _merge_identity_funnels(vertices, into_name)
    if funnel_out is not None:
        if hash_out:
            raise VertexMergeError(
                f"Cannot merge into vertex '{into_name}': sources mix an identity "
                f"funnel with flat hash properties {hash_out}. Express the flat key "
                "as a funnel branch first, then merge.",
                check="identity-funnel-conflict",
                into_name=into_name,
                properties=tuple(hash_out),
            )
        if assigned_out or blank_out:
            raise VertexMergeError(
                f"Cannot merge into vertex '{into_name}': an identity funnel cannot "
                "be merged with assigned or blank sources",
                check="identity-funnel-conflict",
                into_name=into_name,
            )

    marks = [(v.member_of, v.derived, v.writer) for v in vertices]
    if any(mark != marks[0] for mark in marks):
        raise VertexMergeError(
            f"Cannot merge into vertex '{into_name}': sources disagree on its "
            "aggregate marks (member_of, derived, writer); align them before merging",
            check="mark-disagreement",
            into_name=into_name,
        )
    member_of, derived, writer = marks[0]

    secondary_out = _union_secondary_identities(vertices, into_name, identity_out)
    if blank_out and secondary_out:
        raise VertexMergeError(
            f"Cannot merge into vertex '{into_name}': a blank source cannot be merged "
            "with sources declaring secondary_identities — a blank vertex has no "
            "source-visible key to match on",
            check="secondary-identity-conflict",
            into_name=into_name,
            properties=tuple(
                sorted({f for entry in secondary_out for f in entry.properties})
            ),
        )

    return Vertex(
        name=into_name,
        properties=props,
        identity=identity_out,
        filters=filters_out,
        description=desc_out,
        blank=blank_out,
        assigned=assigned_out,
        hash_identity_properties=hash_out,
        identity_funnel=funnel_out,
        secondary_identities=secondary_out,
        semantics=reduce(merge_semantics, (v.semantics for v in vertices), None),
        subclass_of=_union_superclasses(vertices, into_name),
        member_of=member_of.model_copy(deep=True) if member_of is not None else None,
        derived=derived,
        writer=writer,
    )


def _union_superclasses(vertices: list[Vertex], into_name: str) -> list[SuperClass]:
    """Every source's superclasses, once each, except one merged into the result.

    A source that was a subclass of another source becomes a subclass of
    itself once both are one vertex, which says nothing.
    """
    merged = {v.name for v in vertices} | {into_name}
    out: list[SuperClass] = []
    for vertex in vertices:
        for parent in vertex.subclass_of:
            if parent.vertex in merged or parent in out:
                continue
            out.append(parent.model_copy(deep=True))
    return out


def merge_edge_pair(a: Edge, b: Edge, *, retype_remedy: str | None = None) -> Edge:
    """Merge two edges with the same :attr:`~graflo.architecture.schema.edge.Edge.edge_id`.

    ``type`` / ``by`` must agree: ``edge_id`` leaves them out so two sources can
    describe one logical edge, but a ``DIRECT`` edge and an ``INDIRECT`` one via
    some vertex are different physical things with no weaker-wins ordering
    between them (unlike ``directed``), so disagreement raises rather than
    keeping one side's silently. ``retype_remedy`` replaces the fix a property
    type clash suggests.
    """
    if (a.type, a.by) != (b.type, b.by):
        raise EdgeMergeError(
            f"Cannot merge edge {a.edge_id!r}: sources disagree on type/by "
            f"({a.type!r}, {a.by!r}) vs ({b.type!r}, {b.by!r})",
            check="edge-type-disagreement",
            edge_id=a.edge_id,
        )
    if (a.merge, a.exclusive) != (b.merge, b.exclusive):
        raise EdgeMergeError(
            f"Cannot merge edge {a.edge_id!r}: sources disagree on how many "
            f"targets a source holds (merge {a.merge!r}, exclusive {a.exclusive}) "
            f"vs (merge {b.merge!r}, exclusive {b.exclusive}); align them before "
            "merging",
            check="edge-type-disagreement",
            edge_id=a.edge_id,
        )
    if a.derived != b.derived:
        raise EdgeMergeError(
            f"Cannot merge edge {a.edge_id!r}: one source marks it derived and the "
            "other does not; align them before merging",
            check="mark-disagreement",
            edge_id=a.edge_id,
        )
    props = union_property_lists(
        a.properties + b.properties,
        owner=f"edge {a.edge_id!r}",
        retype_remedy=retype_remedy,
    )

    # Each key distinguishes parallel edges; a side that declares none has one
    # edge per endpoint pair, so the other side's keys hold for it too. Two
    # different key sets would constrain each side by keys its edges lack.
    keys_a = {tuple(identity) for identity in a.identities}
    keys_b = {tuple(identity) for identity in b.identities}
    if keys_a and keys_b and keys_a != keys_b:
        raise EdgeMergeError(
            f"Cannot merge edge {a.edge_id!r}: sources key parallel edges "
            f"differently ({a.identities} vs {b.identities}); declare the same "
            "identities on both before merging",
            check="edge-type-disagreement",
            edge_id=a.edge_id,
        )
    identities_out = [list(identity) for identity in (a.identities or b.identities)]

    desc_out = fold_descriptions((a.description, b.description), " / ")

    return Edge(
        source=a.source,
        target=a.target,
        relation=a.relation,
        description=desc_out,
        identities=identities_out,
        properties=props,
        type=a.type,
        by=a.by,
        merge=a.merge,
        exclusive=a.exclusive,
        derived=a.derived,
        # Undirected wins: it is the weaker assertion, and treating a merged
        # undirected edge as directed would let AddInverseEdgesOp synthesize an
        # inverse that duplicates it.
        directed=a.directed and b.directed,
        semantics=merge_semantics(a.semantics, b.semantics),
        subproperty_of=[
            *a.subproperty_of,
            *(p for p in b.subproperty_of if p not in a.subproperty_of),
        ],
    )


def redirect_and_merge_edges(
    edges: Sequence[Edge], mapping: dict[str, str]
) -> list[Edge]:
    """Apply vertex *mapping* to endpoints, then merge duplicate edge identities."""

    def _map_endpoint(n: str) -> str:
        return mapping.get(n, n)

    redirected: list[Edge] = []
    for e in edges:
        redirected.append(
            e.model_copy(
                update={
                    "source": _map_endpoint(e.source),
                    "target": _map_endpoint(e.target),
                }
            )
        )

    by_id: dict[EdgeId, Edge] = {}
    for e in redirected:
        eid = e.edge_id
        if eid not in by_id:
            by_id[eid] = e
        else:
            by_id[eid] = merge_edge_pair(by_id[eid], e)
    return rewrite_edge_refs(by_id.values(), vertex_map=mapping)


def remap_relation_and_merge_edges(
    edges: Sequence[Edge], relation_map: dict[str, str]
) -> list[Edge]:
    """Remap edge relation names and merge duplicate edge identities."""
    if not relation_map:
        return list(edges)
    edge_map: dict[EdgeId, EdgeId] = {}
    remapped: list[Edge] = []
    for edge in edges:
        relation = (
            relation_map.get(edge.relation, edge.relation)
            if edge.relation is not None
            else None
        )
        edge_map[edge.edge_id] = (edge.source, edge.target, relation)
        remapped.append(
            edge
            if relation == edge.relation
            else edge.model_copy(update={"relation": relation})
        )
    by_id: dict[EdgeId, Edge] = {}
    for edge in remapped:
        if edge.edge_id in by_id:
            by_id[edge.edge_id] = merge_edge_pair(by_id[edge.edge_id], edge)
            continue
        by_id[edge.edge_id] = edge
    return rewrite_edge_refs(by_id.values(), edge_map=edge_map)
