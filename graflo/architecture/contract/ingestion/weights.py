"""Declare on each schema edge the fields its vertex weights write.

A weight copies vertex properties onto an edge (:meth:`Weight.edge_properties` names
them). The writer adds no field the schema does not declare, so each copied
field is declared on the edge it lands on, typed like the vertex property.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING

from graflo.architecture.graph_types.index_config import Weight
from graflo.architecture.schema.vertex import Property

from .resource import ResourceConfig, iter_steps
from .steps.models import EdgeActorConfig

if TYPE_CHECKING:
    from graflo.architecture.schema.core import CoreSchema
    from graflo.architecture.schema.edge import Edge


def declare_weight_properties(core_schema: CoreSchema, config: ResourceConfig) -> None:
    """Declare the fields *config*'s vertex weights write on the edges they reach.

    Covers static ``edge`` steps (a step with an endpoint role, or with links,
    writes no vertex weights) and ``extra_weights`` entries. An edge the schema
    does not declare is left alone: nothing of it is written.

    Raises:
        ValueError: A weight field disagrees with the edge's own declaration.
    """
    for step in iter_steps(config.pipeline):
        if not isinstance(step, EdgeActorConfig) or not step.vertex_weights:
            continue
        if step.links or step.source_role or step.target_role:
            continue
        if step.source is None or step.target is None:
            continue
        edge = _step_edge(core_schema, step)
        if edge is not None:
            edge.declare_properties(
                _weight_properties(core_schema, step.vertex_weights)
            )
    for entry in config.extra_weights:
        edge = core_schema.edge_config.declared(entry.edge.edge_id)
        if edge is not None and entry.vertex_weights:
            edge.declare_properties(
                _weight_properties(core_schema, entry.vertex_weights)
            )


def _step_edge(core_schema: CoreSchema, step: EdgeActorConfig) -> Edge | None:
    """The declared edge a static step writes, as the step resolves it.

    A step that names no relation and reads none from the data takes the one
    relation its endpoints declare.
    """
    source, target, relation = step.source, step.target, step.relation
    assert source is not None and target is not None
    ec = core_schema.edge_config
    from_data = step.relation_field is not None or step.relation_from_key
    if relation is None and not from_data:
        declared = {
            e.relation for e in ec.edges if e.source == source and e.target == target
        }
        if len(declared) == 1:
            (relation,) = declared
    return ec.declared((source, target, relation))


def _weight_properties(
    core_schema: CoreSchema, weights: Iterable[Weight]
) -> list[Property]:
    vc = core_schema.vertex_config
    fields: list[Property] = []
    for weight in weights:
        if weight.name is None or not vc.has_vertex(weight.name):
            continue
        declared = {f.name: f for f in vc.properties(weight.name)}
        for edge_field, field in weight.edge_properties(
            vc.identity_properties(weight.name)
        ).items():
            source = declared.get(field)
            fields.append(
                Property(
                    name=edge_field,
                    type=source.type if source else None,
                    item_type=source.item_type if source else None,
                )
            )
    return fields
