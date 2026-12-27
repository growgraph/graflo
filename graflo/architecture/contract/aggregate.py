"""The aggregate contract of a manifest, checked at load.

A manifest is *maintained* when ``maintained`` is true: every resource then
carries an ``aggregate`` block, each element has one origin, and a record
replaces what it wrote. A plain manifest carries none of the declarations.
:func:`aggregate_errors` lists every way a manifest breaks this, including
declarations that differ from what its ingestion model writes
(:mod:`.aggregate_inference`); what can only be seen in the records (a
tombstone without a root) is refused when they are written.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, NamedTuple

from graflo.architecture.contract.ingestion.aggregate import (
    AggregateEdge,
    AggregateRoot,
    ContainerWriter,
    ResourceAggregate,
)
from graflo.architecture.schema.aggregate import (
    derived_vertex_types,
    has_aggregate_marks,
    member_types,
)

if TYPE_CHECKING:
    from graflo.architecture.contract.aggregate_inference import AggregateInference
    from graflo.architecture.contract.ingestion.resource import ResourceConfig
    from graflo.architecture.contract.ingestion.transform import ProtoTransform
    from graflo.architecture.graph_types import EdgeId
    from graflo.architecture.schema import CoreSchema
    from graflo.architecture.schema.vertex import MemberOf


def aggregate_errors(
    *,
    maintained: bool,
    core_schema: CoreSchema | None,
    resources: Sequence[ResourceConfig],
    produced: Mapping[str, set[str]],
    transforms: Mapping[str, ProtoTransform] | None = None,
    inferred: AggregateInference | None = None,
    container_writers: Sequence[ContainerWriter] = (),
) -> list[str]:
    """Why the manifest's aggregate declarations cannot be honoured; empty when they can.

    Args:
        maintained: The manifest's ``maintained`` field.
        core_schema: The manifest's schema, if any.
        resources: Every resource of the ingestion model.
        produced: The vertex types each resource can produce, by resource name.
        transforms: The named transforms a ``call.use`` step references.
        inferred: What the ingestion model implies, with the choices *resources*
            hold, when the caller has it; computed otherwise.
        container_writers: The ingestion model's writers without a pipeline.
    """
    if not maintained:
        return _plain_errors(core_schema, resources, container_writers)
    errors = [
        f"{r.name}: a maintained manifest needs an aggregate block on every resource"
        for r in resources
        if r.aggregate is None
    ]
    if core_schema is None or errors:
        return errors
    errors = _maintained_errors(core_schema, resources, produced, container_writers)
    errors += _union_errors(core_schema) + _derived_key_errors(core_schema)
    if errors:
        return errors
    if inferred is None:
        from graflo.architecture.contract.aggregate_inference import (
            declared_choices,
            infer_aggregates,
        )

        inferred = infer_aggregates(
            core_schema,
            resources,
            produced=produced,
            transforms=transforms or {},
            choices=declared_choices(resources),
        )
    return _drift_errors(core_schema, resources, inferred, container_writers)


def _plain_errors(
    core_schema: CoreSchema | None,
    resources: Sequence[ResourceConfig],
    container_writers: Sequence[ContainerWriter],
) -> list[str]:
    errors = [
        f"{r.name}: an aggregate block needs a maintained manifest (maintained: true)"
        for r in resources
        if r.aggregate is not None
    ] + [
        f"{w.name}: a container writer needs a maintained manifest (maintained: true)"
        for w in container_writers
    ]
    if core_schema is not None and has_aggregate_marks(
        core_schema.vertex_config, core_schema.edge_config
    ):
        errors.append(
            "member_of and derived need a maintained manifest (maintained: true)"
        )
    return errors


class Contested(NamedTuple):
    """A property or an edge type with writers that may not share it."""

    name: str | EdgeId
    """The root type, or the edge type."""
    attr: str | None
    """The property; none for an edge."""
    writers: list[str]
    unmarked: dict[str, str]
    """Where another writer marks the element's root type ``alternative``, those
    that define it without the mark: writer to root type."""

    def __str__(self) -> str:
        element = f"edge {self.name}"
        if self.attr is not None:
            element = f"property {self.name}.{self.attr}"
        missing = "".join(
            f"; {writer!r} does not mark {root!r} alternative"
            for writer, root in self.unmarked.items()
        )
        return f"{element} is written by {self.writers}{missing}"


def contested(
    blocks: Mapping[str, ResourceAggregate], members: Mapping[str, str]
) -> list[Contested]:
    """Every property and edge type with several writers that are not alternatives.

    Each has one writer, except that the alternative writers of a root type may
    share its properties and the member edges that belong to it: a root holds one
    of their parts, so no property and no edge is written twice.

    Args:
        blocks: Every writer's block, by name.
        members: Each member type, mapped to its root type.
    """
    claims: dict[
        tuple[str | EdgeId, str | None], list[tuple[str, AggregateRoot | None]]
    ] = {}
    by_type = dict(members)
    for writer, block in blocks.items():
        for root in block.vertex_roots:
            for prop in root.properties:
                claims.setdefault((root.type, prop), []).append((writer, root))
        for entry in block.edges:
            owner = block.owner_root(entry, by_type)
            claims.setdefault((entry.edge_id, None), []).append((writer, owner))
        for edge_root in block.edge_roots:
            claims.setdefault((edge_root.edge_id, None), []).append((writer, None))
    out = []
    for (name, attr), held in claims.items():
        writers = [writer for writer, _ in held]
        roots = [root for _, root in held if root is not None]
        same = len(roots) == len(held) and len({root.type for root in roots}) == 1
        marked = {root.alternative for root in roots}
        if len(held) == 1 or (
            same and marked == {True} and len(set(writers)) == len(writers)
        ):
            continue
        unmarked = {
            writer: root.type
            for writer, root in held
            if same and True in marked and root is not None and not root.alternative
        }
        out.append(Contested(name, attr, writers, unmarked))
    return sorted(out, key=lambda c: (c.attr is None, str(c.name), c.attr or ""))


class _Writer(NamedTuple):
    """A resource or a container writer, as the contract checks it."""

    name: str
    block: ResourceAggregate
    made: set[str]
    """The vertex types it writes."""
    may_emit: Callable[[EdgeId], bool]
    """Whether it can write an edge type."""
    reads_relation: Callable[[EdgeId], bool]
    """Whether it can write an edge type under a relation only the data names."""


def _resource_writer(resource: ResourceConfig, made: set[str]) -> _Writer:
    from graflo.architecture.contract.ingestion.emits import may_emit, step_may_write
    from graflo.architecture.contract.ingestion.steps.ref import iter_edge_steps

    assert resource.aggregate is not None  # aggregate_errors refused it
    return _Writer(
        name=resource.name,
        block=resource.aggregate,
        made=made,
        may_emit=lambda edge_id: may_emit(resource, edge_id, made),
        reads_relation=lambda edge_id: any(
            view.relations_written() is None and step_may_write(view, edge_id)
            for view in iter_edge_steps(resource.pipeline)
        ),
    )


def _container_writer(
    writer: ContainerWriter, via_edges: Mapping[str, EdgeId]
) -> _Writer:
    """A container writer writes what it declares: its roots, the members its
    via edges reach, its edges and their ends."""
    own = {entry.edge_id for entry in writer.aggregate.edges}
    return _Writer(
        name=writer.name,
        block=writer.aggregate,
        made=set(writer.aggregate.root_types)
        | {member for member, via in via_edges.items() if via in own}
        | {end for edge_id in own for end in edge_id[:2]},
        may_emit=own.__contains__,
        reads_relation=lambda _: False,
    )


def _maintained_errors(
    core_schema: CoreSchema,
    resources: Sequence[ResourceConfig],
    produced: Mapping[str, set[str]],
    container_writers: Sequence[ContainerWriter],
) -> list[str]:
    vertex_config = core_schema.vertex_config
    vertices = vertex_config.vertex_set
    declared = dict(core_schema.edge_config.items())
    members = member_types(vertex_config)
    derived = derived_vertex_types(vertex_config)
    derived_edges = {edge_id for edge_id, edge in declared.items() if edge.derived}
    via_edges = {
        v.name: v.member_of.via.edge_id
        for v in vertex_config.vertices
        if v.member_of is not None
    }

    errors: list[str] = []
    edge_entries: dict[
        EdgeId, list[tuple[str, ResourceAggregate, AggregateEdge | None]]
    ] = {}
    member_writers: dict[str, set[str]] = {}
    writers = [
        *(_resource_writer(r, produced[r.name]) for r in resources),
        *(_container_writer(w, via_edges) for w in container_writers),
    ]
    for name, block, made, may_emit, reads_relation in writers:
        defined = set(block.root_types)
        own_edges = {entry.edge_id for entry in block.edges}
        edge_roots = {root.edge_id for root in block.edge_roots}
        for edge_id in sorted(edge_roots & own_edges, key=str):
            errors.append(
                f"{name}: edge {edge_id} is both an edge root and a member edge"
            )

        for root in sorted(defined):
            if block.root_types.count(root) > 1:
                errors.append(f"{name}: defines {root!r} more than once")
        for part in block.vertex_roots:
            root = part.type
            if root not in vertices:
                errors.append(
                    f"{name}: defines {root!r}, which the schema does not declare"
                )
                continue
            if root in members:
                errors.append(
                    f"{name}: defines {root!r}, a member of {members[root]!r}; a "
                    "member is written with its root"
                )
            elif root in derived:
                errors.append(
                    f"{name}: defines {root!r}, which is derived; reconcile writes it"
                )
            elif (mode := vertex_config[root].identity_mode) != "natural":
                errors.append(
                    f"{name}: defines {root!r}, whose identity is {mode}; a root's "
                    "key is one its records carry"
                )
            if root not in made:
                errors.append(f"{name}: defines {root!r}, which it does not produce")
            if part.alternative and edge_roots:
                errors.append(
                    f"{name}: marks {root!r} alternative beside edge roots; its part "
                    "of a root goes with the last of its edges, so which writer "
                    "holds a root would depend on the order of the rows"
                )
            known = set(vertex_config.property_names(root))
            identity = set(vertex_config.identity_properties(root))
            for prop in part.properties:
                if prop not in known:
                    errors.append(
                        f"{name}: property group of {root!r} names {prop!r}, which "
                        "the type does not declare"
                    )
                elif prop in identity:
                    errors.append(
                        f"{name}: property group of {root!r} names {prop!r}, an "
                        "identity property, which belongs to every group"
                    )

        for entry in [*block.edges, *block.edge_roots]:
            edge_id = entry.edge_id
            edge_entries.setdefault(edge_id, []).append(
                (name, block, entry if isinstance(entry, AggregateEdge) else None)
            )
            edge = declared.get(edge_id)
            if edge is None:
                errors.append(
                    f"{name}: states edge {edge_id}, which the schema does not declare"
                )
                continue
            if edge.derived:
                errors.append(
                    f"{name}: states edge {edge_id}, which is derived; reconcile "
                    "writes it"
                )
            if not may_emit(edge_id):
                errors.append(f"{name}: states edge {edge_id}, which it does not write")
            if reads_relation(edge_id):
                # Its edges are deleted by type, which must be known here.
                errors.append(
                    f"{name}: states edge {edge_id}, whose relation a step reads "
                    "from the data"
                )
            if isinstance(entry, AggregateEdge) and (
                reason := _owner_error(name, entry, block, members, core_schema)
            ):
                errors.append(reason)

        for member, root in sorted(members.items()):
            if via_edges[member] not in own_edges:
                continue
            if root not in defined:
                errors.append(
                    f"{name}: states the via edge of {member!r} without defining "
                    f"its root {root!r}"
                )
            member_writers.setdefault(member, set()).add(name)

        for vertex in sorted(made):
            if vertex in defined or vertex in derived:
                continue
            if vertex in members:
                if name not in member_writers.get(vertex, ()):
                    errors.append(
                        f"{name}: writes {vertex!r}, a member of {members[vertex]!r} "
                        "whose via edge it does not state"
                    )
                continue
            # A reference: key only, and it exists while an edge touches it. An
            # end of a derived edge is named by the record's support of the edge.
            if not any(
                vertex in e[:2]
                for e in {*own_edges, *edge_roots, *derived_edges}
                if e in own_edges | edge_roots or may_emit(e)
            ):
                errors.append(
                    f"{name}: writes {vertex!r} as a reference, which none of its "
                    "edges touches"
                )

        for edge_id in sorted(declared, key=str):
            if edge_id in own_edges | edge_roots or declared[edge_id].derived:
                continue
            if may_emit(edge_id):
                errors.append(
                    f"{name}: writes edge {edge_id}, which is neither among its "
                    "edges nor derived"
                )

    errors += map(str, contested({w.name: w.block for w in writers}, members))
    for member, root in sorted(members.items()):
        if member in member_writers:
            continue
        errors.append(
            f"member {member!r} of {root!r}: no writer states its via edge "
            f"{via_edges[member]}"
        )
    for edge_id, edge in sorted(declared.items(), key=lambda item: str(item[0])):
        for stated in edge_entries.get(edge_id, ()):
            for end in (edge.source, edge.target):
                if end not in members or edge_id == via_edges[end]:
                    continue
                reason = _outside_reason(stated, end, members, member_writers)
                if reason is not None:
                    errors.append(
                        f"edge {edge_id} touches {end!r}, a member of "
                        f"{members[end]!r}, from outside its aggregate: {reason}"
                    )
                    break
    return errors


def _outside_reason(
    stated: tuple[str, ResourceAggregate, AggregateEdge | None],
    end: str,
    members: Mapping[str, str],
    member_writers: Mapping[str, set[str]],
) -> str | None:
    """Why an edge a writer states at the member *end* lies outside its root's part.

    The edge must be a member edge of the part that holds the member: stated by
    a writer of the member, and belonging to the member's root.
    """
    writer, block, entry = stated
    if writer not in member_writers.get(end, ()):
        return f"{writer!r} states it"
    if entry is None:
        return f"it is an edge root of {writer!r}, whose ends are references"
    root = block.owner_root(entry, dict(members))
    if root is not None and root.type != members[end]:  # none: _owner_error refuses it
        return f"{writer!r} places it in the part of {root.type!r}"
    return None


def union_fields(core_schema: CoreSchema) -> list[str]:
    """The ``merge: union`` properties a maintained manifest refuses, sorted.

    Each as ``type.field`` or ``edge id.field``. Every write replaces, and a
    root's zones are the union of its writers' parts. On a ``derived`` type an
    unreserved one is allowed: it holds many values, which reconcile computes
    from the element's supports each time.
    """
    owners = [
        *(
            (v.name, v.derived, v.properties)
            for v in core_schema.vertex_config.vertices
        ),
        *(
            (str(edge_id), edge.derived, edge.properties)
            for edge_id, edge in core_schema.edge_config.items()
        ),
    ]
    return sorted(
        f"{owner}.{p.name}"
        for owner, derived, properties in owners
        for p in properties
        if p.merge == "union" and (p.reserved or not derived)
    )


def _union_errors(core_schema: CoreSchema) -> list[str]:
    return [
        f"{field} merges by union; on a maintained manifest every write replaces, "
        "and a root's zones are the union of its writers' (set merge: replace)"
        for field in union_fields(core_schema)
    ]


def _derived_key_errors(core_schema: CoreSchema) -> list[str]:
    return [
        f"edge {edge_id} is derived and declares identities {edge.identities}; "
        "reconcile keys a derived edge by its ends"
        for edge_id, edge in core_schema.edge_config.items()
        if edge.derived and edge.identities
    ]


def _owner_error(
    name: str,
    entry: AggregateEdge,
    block: ResourceAggregate,
    members: Mapping[str, str],
    core_schema: CoreSchema,
) -> str | None:
    """Why the root an edge belongs to cannot be read; None when it can."""
    edge_id = entry.edge_id
    owner = block.owner_side(entry, dict(members))
    if owner is not None:
        if entry.owner_property is not None:
            return (
                f"{name}: edge {edge_id} belongs to the {owner[0]!r} at its "
                f"{owner[1]}; it takes no owner_property"
            )
        return None
    if entry.owner_property is None:
        return (
            f"{name}: edge {edge_id} touches no root it defines; name the identity "
            "property that holds its root's key as owner_property"
        )
    if len(block.vertex_roots) != 1:
        return (
            f"{name}: edge {edge_id} names its root by owner_property, which needs "
            f"the resource to define one root, not {sorted(block.root_types)}"
        )
    edge = dict(core_schema.edge_config.items()).get(edge_id)
    identities = list(edge.identities) if edge is not None else []
    if entry.owner_property in ("source", "target", "relation") or not any(
        entry.owner_property in identity for identity in identities
    ):
        return (
            f"{name}: owner_property {entry.owner_property!r} of edge {edge_id} is "
            f"not an identity property of the edge ({identities})"
        )
    root = block.vertex_roots[0].type
    if (
        root in core_schema.vertex_config.vertex_set
        and len(core_schema.vertex_config.identity_properties(root)) != 1
    ):
        # The field holds one value, so it names a root by one field.
        return (
            f"{name}: edge {edge_id} names its root by owner_property, which needs "
            f"{root!r} to have a single identity property"
        )
    return None


def _drift_errors(
    core_schema: CoreSchema,
    resources: Sequence[ResourceConfig],
    inferred: AggregateInference,
    container_writers: Sequence[ContainerWriter],
) -> list[str]:
    """Where the declarations differ from what the ingestion model writes.

    Compared: each resource's roots with their property groups, its edge roots
    and its member edges, and the member mark of each minted type. The rest of
    a block is the author's.
    """
    from graflo.architecture.contract.aggregate_inference import (
        compared_parts,
        member_mark_drift,
    )

    errors = list(inferred.problems)
    for resource in resources:
        block = resource.aggregate
        implied = inferred.blocks.get(resource.name)
        if block is None or implied is None:
            continue
        name = resource.name
        wanted = compared_parts(implied)
        for label, have in compared_parts(block).items():
            want = wanted[label]
            if have != want:
                errors.append(
                    f"{name}: declares {label} {have}, but its ingestion model "
                    f"writes {want}"
                )
    drift = member_mark_drift(
        core_schema.vertex_config, inferred.member_of, container_writers
    )
    for vertex, (have, want) in sorted(drift.items()):
        errors.append(
            f"{vertex!r} is declared {_placement(have)}, but its ingestion model "
            f"makes it {_placement(want)}"
        )
    return errors


def _placement(member_of: MemberOf | None) -> str:
    if member_of is None:
        return "no member"
    return f"a member of {member_of.type!r} via {member_of.via.edge_id}"


__all__ = ["Contested", "aggregate_errors", "contested", "union_fields"]
