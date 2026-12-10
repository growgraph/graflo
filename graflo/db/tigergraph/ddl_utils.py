"""TigerGraph DDL-aligned edge projections."""

from __future__ import annotations

from graflo.architecture.schema.db_aware import EdgeConfigDBAware
from graflo.architecture.schema.edge import DEFAULT_TIGERGRAPH_RELATION_WEIGHTNAME, Edge


def tigergraph_ddl_edge_projection(edge: Edge, ec: EdgeConfigDBAware) -> Edge:
    """Mirror :meth:`TigerGraphConnection._edge_for_tigergraph_ddl` without a connection."""
    ew = ec.effective_weights(edge)
    edge_copy = edge.model_copy(deep=True)
    if ew is not None:
        edge_copy.properties = [f.model_copy(deep=True) for f in ew.direct]
    else:
        edge_copy.properties = []
    return edge_copy


def edge_identity_discriminator_properties(edge: Edge) -> set[str]:
    """Discriminator tokens (aligned with TigerGraph ADD DIRECTED EDGE).

    The identity token ``relation`` becomes a discriminator only for an edge
    whose relation is read from the data (``relation`` unset), which the type
    stores as an attribute. A fixed relation is the edge type's name, so it
    tells no two edges of the type apart, and no row carries a value for it.
    """
    stores_relation = edge.relation is None
    fields: set[str] = set()
    for identity_key in edge.identities:
        for token in identity_key:
            if token in {"source", "target"}:
                continue
            if token == "relation":
                if stores_relation:
                    fields.add(DEFAULT_TIGERGRAPH_RELATION_WEIGHTNAME)
                continue
            if token not in {"_from", "_to"}:
                fields.add(token)
    return fields


def edge_identity_discriminator_property_names(edge: Edge) -> list[str]:
    """Sorted discriminator tokens (aligned with TigerGraph ADD DIRECTED EDGE)."""
    return sorted(edge_identity_discriminator_properties(edge))
