"""Which vertex types a manifest's connectors own.

A type that a bound resource ingests has an authoritative source: the
connector. A producer that only reads about entities -- an extractor reading
text -- should link to such an entity, never create it or write its
properties, so a misread key cannot become a vertex the source never had.

On a maintained manifest the declarations say it: the roots and members a
connector-fed resource defines (:func:`~graflo.architecture.contract.origins.origins`).
A plain manifest declares none, so its steps are read instead.
"""

from __future__ import annotations

from graflo.architecture.contract.ingestion.resource import (
    iter_steps,
    step_finds,
    step_looks_up,
    step_produces_vertices,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.contract.origins import origins


def connector_owned_types(manifest: GraphManifest) -> frozenset[str]:
    """Vertex types written by a resource that some connector feeds.

    On a maintained manifest, the roots and members such a resource defines; a
    type it names by key, a container root and a derived type are not owned.
    On a plain one, every type its steps produce, but a step that only looks
    a type up (``lookup_only``) or finds it by a secondary identity (``find``)
    references it and does not own it. A manifest without bindings or an
    ingestion model owns nothing.
    """
    if manifest.bindings is None or manifest.ingestion_model is None:
        return frozenset()
    if manifest.maintained:
        found = origins(manifest)
        fed = set(found.connector_fed)
        return frozenset(
            name
            for name, origin in found.vertices.items()
            if origin.kind in ("root", "member") and fed & set(origin.writers)
        )
    known = (
        {v.name for v in manifest.graph_schema.core_schema.vertex_config.vertices}
        if manifest.graph_schema is not None
        else None
    )
    owned: set[str] = set()
    for resource in manifest.ingestion_model.resources:
        if not manifest.bindings.get_connectors_for_resource(resource.name):
            continue
        for step in iter_steps(resource.pipeline):
            for vertex in step_produces_vertices(step, known_vertices=known):
                if step_looks_up(step, vertex):
                    continue
                if step_finds(step, vertex, known_vertices=known) is not None:
                    continue
                owned.add(vertex)
    return frozenset(owned)
