"""Identity-only types: elements that state nothing but their key.

A reserved label that merges by ``union`` lets every writer that names an
element add its own value. That is safe only where the element carries nothing
a writer did not state itself: every non-reserved property is part of a key, is
derived from one, or is the source of a derived key field. Any other field is
written last-writer-wins, so a union label would expose a value first written
under another label.
"""

from __future__ import annotations

from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.key_contract import key_contract
from graflo.architecture.schema.vertex import Vertex

#: The endpoint tokens of an edge identity, which name no edge property.
_ENDPOINTS = frozenset({"source", "target"})


def identity_only_vertex(vertex: Vertex) -> bool:
    """Whether every non-reserved property of *vertex* is, or follows from, a key."""
    contract = key_contract(vertex)
    identity = set(contract.identity_properties) | {
        name for key in contract.keys for name in key.fields
    }
    sources = {
        f.derived.source
        for f in vertex.properties
        if f.derived is not None and f.name in identity
    }
    return all(
        f.reserved
        or f.name in identity
        or f.name in sources
        or (f.derived is not None and f.derived.source in identity)
        for f in vertex.properties
    )


def identity_only_edge(edge: Edge) -> bool:
    """Whether every non-reserved property of *edge* is part of its identities."""
    identity = {token for key in edge.identities for token in key} - _ENDPOINTS
    return all(f.reserved or f.name in identity for f in edge.properties)


__all__ = ["identity_only_edge", "identity_only_vertex"]
