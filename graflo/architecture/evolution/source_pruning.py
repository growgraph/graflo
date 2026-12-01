"""Which record sources a removal leaves with nothing to contribute.

A record source is a resource, or one request a connector bound to it makes.
Its *reach* is the classes and edges it can write. A removal kills a source
when everything it reached is gone. A source that reached an edge is judged
on its edges: once they are all gone, a class it still writes counts as gone
when an *entity source* writes it, a kept resource that writes no edge at
all, since the class was there only as an endpoint. Another source with edges
is no cover: its rows hold only the instances its edges touch.

The removal cascades (``remove_vertices``, ``remove_edges``, and through them
``project_manifest``) call :func:`prune_sources_for_removed` before they trim
pipelines, since reach is read off the steps as declared.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping, Sequence
from typing import Any

from pydantic import BaseModel, ConfigDict

from graflo.architecture.contract.ingestion.resource import (
    iter_steps,
    role_reach,
    step_looks_up,
    step_produces_vertices,
)
from graflo.architecture.contract.ingestion.routing import routed_field_source
from graflo.architecture.contract.ingestion.steps import (
    ActorConfig,
    EdgeActorConfig,
    EdgeLinkConfig,
    TransformActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.ingestion.steps.ref import relations_written
from graflo.architecture.contract.ingestion.transform import ProtoTransform
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import EdgeId


class RecordReach(BaseModel):
    """What a record source can write.

    ``vertices`` are the classes its steps produce; ``written`` leaves out a
    class every producing step only looks up. ``edges`` are the declared edges
    its edge steps can write.
    """

    model_config = ConfigDict(frozen=True)

    vertices: frozenset[str]
    written: frozenset[str]
    edges: frozenset[EdgeId]


def _step_relations(
    intent: EdgeActorConfig | EdgeLinkConfig,
    level: Sequence[ActorConfig] | None,
    constants: Mapping[str, Any],
    transforms: Mapping[str, ProtoTransform],
) -> set[str] | None:
    """Relations *intent* can write from a record carrying *constants*; ``None`` is any.

    On a top-level *level*, a ``relation_field`` whose source field the
    constants fix resolves the way the runtime does: through ``relation_map``,
    an unmapped value naming the relation, unless ``relation_map_only``.
    """
    from_key = isinstance(intent, EdgeActorConfig) and intent.relation_from_key
    if level is not None and intent.relation_field and not from_key:
        source = routed_field_source(level, intent.relation_field, transforms).name
        fixed = constants.get(source) if source is not None else None
        if isinstance(fixed, str):
            if not isinstance(intent, EdgeActorConfig):
                return {fixed}
            mapping = intent.relation_map or {}
            if intent.relation_map_only and fixed not in mapping:
                return set()
            return {mapping.get(fixed, fixed)}
    # A step with no relation adopts whichever relation is declared on its ends.
    return relations_written(intent) or None


def _endpoint(
    fixed: str | None,
    role: str | None,
    roles: Mapping[str, frozenset[str] | None],
    vertices: Collection[str],
) -> set[str] | None:
    """Classes one side of an edge intent can name; ``None`` is any."""
    if fixed is not None:
        return {fixed}
    held = roles.get(role) if role is not None else None
    return set(vertices) if held is None else set(held) & set(vertices)


def record_reach(
    pipeline: Sequence[ActorConfig],
    constants: Mapping[str, Any],
    *,
    declared_vertices: Collection[str],
    declared_edges: Collection[EdgeId],
    transforms: Mapping[str, ProtoTransform],
) -> RecordReach:
    """What *pipeline* can write from a record carrying *constants*.

    A top-level ``vertex_router`` routes the value the constants fix for the
    source field its ``type_field`` reads (:func:`routed_field_source`), and a
    top-level edge step resolves its ``relation_field`` the same way. Every
    other step, at any level, counts with all it can write. A side of an edge
    taken from a role names a class the record reaches in that role.
    """
    vertices: set[str] = set()
    written: set[str] = set()

    def produce(step: ActorConfig, names: Collection[str]) -> None:
        for name in names:
            vertices.add(name)
            if not step_looks_up(step, name):
                written.add(name)

    for step in pipeline:
        if isinstance(step, TransformActorConfig):
            continue
        if isinstance(step, VertexRouterActorConfig):
            source = routed_field_source(pipeline, step.type_field, transforms).name
            fixed = constants.get(source) if source is not None else None
            if isinstance(fixed, str | int | float | bool):
                vertex = step.route(fixed, declared_vertices)
                if vertex is not None:
                    produce(step, [vertex])
                continue
        for inner in iter_steps([step]):
            produce(
                inner, step_produces_vertices(inner, known_vertices=declared_vertices)
            )

    roles = role_reach(pipeline)
    top = {id(step) for step in pipeline}
    edges: set[EdgeId] = set()
    for step in iter_steps(pipeline):
        if not isinstance(step, EdgeActorConfig):
            continue
        level = pipeline if id(step) in top else None
        for intent in step.intents():
            relations = _step_relations(intent, level, constants, transforms)
            sources = _endpoint(intent.source, intent.source_role, roles, vertices)
            targets = _endpoint(intent.target, intent.target_role, roles, vertices)
            edges.update(
                edge_id
                for edge_id in declared_edges
                if (sources is None or edge_id[0] in sources)
                and (targets is None or edge_id[1] in targets)
                and (relations is None or edge_id[2] in relations)
            )
    return RecordReach(
        vertices=frozenset(vertices),
        written=frozenset(written),
        edges=frozenset(edges),
    )


class _Removal(BaseModel):
    """What a cascade removes."""

    model_config = ConfigDict(frozen=True)

    vertices: frozenset[str]
    edges: frozenset[EdgeId]

    def edges_gone(self, reach: RecordReach) -> bool:
        """Whether *reach* wrote an edge and the removal takes every one."""
        return bool(reach.edges) and reach.edges <= self.edges

    def remaining(self, reach: RecordReach) -> frozenset[str]:
        """The classes *reach* still writes after the removal."""
        return reach.written - self.vertices

    def dead(self, reach: RecordReach, covered: Collection[str]) -> bool:
        """Whether a source with *reach* has nothing left to contribute.

        Every class it reached is removed; or every edge it wrote is, and each
        class it still writes is in *covered*.
        """
        if reach.vertices and reach.vertices <= self.vertices:
            return True
        return self.edges_gone(reach) and self.remaining(reach) <= set(covered)


def prune_sources_for_removed(
    manifest: GraphManifest,
    *,
    removed_vertices: set[str],
    removed_edges: set[EdgeId],
    declared_vertices: Collection[str],
    declared_edges: Collection[EdgeId],
) -> set[str]:
    """Drop the connector requests a removal leaves dead; return the dead resources.

    Runs before the resources are trimmed, and *declared_vertices* and
    *declared_edges* are the schema before the removal.

    A resource is dead when every edge it wrote is removed and every class it
    still writes is written by an entity source, a resource that writes no
    edge. The caller drops it. A resource that never wrote an edge is left to
    the vertex cascade.

    A request is judged in each resource it is bound to: by the same rule, or
    when every class it reached is removed. It is dead when it is dead in every
    one of them. An enumerated connector loses each value all of whose requests
    are dead, and is dropped when a variable has no value left; any other
    connector is dropped when its request is dead. A connector bound to no
    resource, or named as another connector's parent, is left alone.
    """
    ingestion = manifest.ingestion_model
    if ingestion is None or not (removed_vertices or removed_edges):
        return set()
    removal = _Removal(
        vertices=frozenset(removed_vertices), edges=frozenset(removed_edges)
    )
    pipelines = {resource.name: resource.pipeline for resource in ingestion.resources}
    transforms = ingestion.transforms_by_name

    def reach(resource: str, constants: Mapping[str, Any]) -> RecordReach:
        return record_reach(
            pipelines[resource],
            constants,
            declared_vertices=declared_vertices,
            declared_edges=declared_edges,
            transforms=transforms,
        )

    whole = {name: reach(name, {}) for name in pipelines}
    covered = frozenset(
        cls for r in whole.values() if not r.edges for cls in removal.remaining(r)
    )
    dead_resources = {name for name, r in whole.items() if removal.dead(r, covered)}
    # A resource every class of which is removed is the vertex cascade's.
    dead_resources = {name for name in dead_resources if whole[name].edges}
    _prune_requests(manifest, removal, covered, reach)
    return dead_resources


def _prune_requests(
    manifest: GraphManifest,
    removal: _Removal,
    covered: frozenset[str],
    reach: Callable[[str, Mapping[str, Any]], RecordReach],
) -> None:
    """Drop the connectors and values whose requests *removal* leaves dead, in place."""
    from graflo.architecture.contract.bindings import (
        APIConnector,
        Bindings,
        TemplatedConnector,
    )
    from graflo.architecture.contract.bindings.core import ResourceConnectorBinding

    bindings = manifest.bindings
    ingestion = manifest.ingestion_model
    if bindings is None or ingestion is None:
        return
    present = {resource.name for resource in ingestion.resources}
    rows = [
        ResourceConnectorBinding.model_validate(row) if isinstance(row, dict) else row
        for row in bindings.resource_connector
    ]
    bound: dict[str, set[str]] = {}
    for connector in bindings.connectors:
        if connector.resource_name is not None:
            bound.setdefault(connector.hash, set()).add(connector.resource_name)
    for row in rows:
        for connector_hash in bindings.resolve_connector_refs_to_hashes(
            [row.connector]
        ):
            bound.setdefault(connector_hash, set()).add(row.resource)
    parents = {
        parent.hash
        for connector in bindings.connectors
        if isinstance(connector, APIConnector)
        and (parent := bindings.get_parent_connector(connector)) is not None
    }

    def dead(constants: Mapping[str, Any], resources: set[str]) -> bool:
        judged = resources & present
        return bool(judged) and all(
            removal.dead(reach(name, constants), covered) for name in judged
        )

    dropped: set[str] = set()
    replaced: dict[str, Any] = {}
    for connector in bindings.connectors:
        resources = bound.get(connector.hash)
        if not resources or connector.hash in parents:
            continue
        if not isinstance(connector, TemplatedConnector) or not connector.values:
            if all(dead(c, resources) for c in connector.row_constants()):
                dropped.add(connector.hash)
            continue
        combinations = connector.row_constants()
        kept: dict[str, list[Any]] = {}
        for name, items in connector.values.items():
            kept[name] = [
                item
                for item in items
                if not all(
                    dead(c, resources)
                    for c in combinations
                    if type(c[name]) is type(item) and c[name] == item
                )
            ]
        if any(not items for items in kept.values()):
            dropped.add(connector.hash)
        elif kept != connector.values:
            payload = connector.to_dict(skip_defaults=False)
            payload["values"] = kept
            replaced[connector.hash] = type(connector).model_validate(payload)

    if not dropped and not replaced:
        return

    def ref(reference: str) -> str | None:
        """*reference* as it should read now; ``None`` when its connector is gone."""
        hashes = bindings.resolve_connector_refs_to_hashes([reference])
        if hashes & dropped:
            return None
        for old_hash in hashes:
            if old_hash in replaced and reference == old_hash:
                return replaced[old_hash].hash
        return reference

    data = bindings.to_dict(skip_defaults=False)
    data["connectors"] = [
        (replaced.get(c.hash) or c).to_dict(skip_defaults=False)
        for c in bindings.connectors
        if c.hash not in dropped
    ]
    data["resource_connector"] = [
        {**row.to_dict(), "connector": new}
        for row in rows
        if (new := ref(row.connector)) is not None
    ]
    data["connector_connection"] = [
        {**row.to_dict(), "connector": new}
        for row in bindings.connector_connection_bindings
        if (new := ref(row.connector)) is not None
    ]
    manifest.bindings = Bindings.model_validate(data)
