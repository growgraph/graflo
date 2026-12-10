"""Assembly phase for turning extracted observations into graph edges."""

from __future__ import annotations

import logging
from collections import ChainMap
from collections.abc import Collection, Mapping
from typing import Any

from graflo.architecture.graph_types import (
    AssemblyContext,
    EdgeId,
    LocationIndex,
    VertexRep,
)
from graflo.architecture.graph_types.edge_derivation import (
    EdgeDerivation,
    EdgeDerivationRegistry,
    selector_for,
)
from graflo.architecture.graph_types.merge import fuse_doc_basis
from graflo.architecture.schema.edge import (
    DEFAULT_TIGERGRAPH_RELATION_WEIGHTNAME,
    Edge,
    EdgeConfig,
    inverse_map,
)
from graflo.architecture.schema.vertex import VertexConfig
from graflo.onto import PRIMARY_IDENTITY_SELECTOR, DBType

from .actor.edge_render import (
    EndpointLocations,
    observations_by_path,
    render_edge,
    render_weights,
)

logger = logging.getLogger(__name__)

#: ``(source, target, relation)`` triples already reported as unmirrorable, so a
#: step that cannot mirror says so once rather than once per document.
_reported_unmirrored: set[EdgeId] = set()

#: Per class, the match properties of its last fuse and the endpoints it gave.
Fused = dict[str, tuple[tuple[str, ...], EndpointLocations]]


class RecordViews:
    """What edge assembly computes once per record and every edge intent reads.

    The fused endpoints per class, the observations by location path, and the
    match properties per edge and step. Each would otherwise be rebuilt per intent,
    and an edge step inside a list emits one intent per item.
    """

    __slots__ = ("fused", "match_properties", "obs_by_path")

    def __init__(self, ctx: AssemblyContext) -> None:
        self.fused: Fused = {}
        self.obs_by_path = observations_by_path(ctx.obs_buffer)
        self.match_properties: dict[
            tuple[EdgeId, int], tuple[list[str], list[str]]
        ] = {}


def mirrored_edge_id(
    edge_id: EdgeId,
    *,
    inverse_pairs: Mapping[str, str],
    edge_config: EdgeConfig,
) -> EdgeId | None:
    """The declared inverse edge of ``edge_id``, or None when there is nothing to write.

    ``(s, t, a)`` mirrors to ``(t, s, b)`` when ``a`` has a declared inverse ``b``
    **and** that inverse edge (or a relation-less template between the same
    types) is declared. The second condition is what makes a pair
    *materialized*: a pair that is only declared, or that the database
    maintains, has no edge to write into, and an undeclared edge would be
    dropped at the writer without a word.
    """
    source, target, relation = edge_id
    if relation is None:
        return None
    inverse = inverse_pairs.get(relation)
    if inverse is None or inverse == relation:
        return None
    if (target, source, inverse) in edge_config or (
        target,
        source,
        None,
    ) in edge_config:
        return target, source, inverse
    return None


def _resolved_relation_input_field(
    edge: Edge,
    *,
    derivation: EdgeDerivation | None,
    target_db_flavor: DBType | None,
) -> str | None:
    """Document/ctx field used to read per-document relation when schema relation is unset."""
    if edge.relation is not None:
        return None
    if derivation is not None and derivation.relation_field is not None:
        return derivation.relation_field
    if target_db_flavor == DBType.TIGERGRAPH:
        return DEFAULT_TIGERGRAPH_RELATION_WEIGHTNAME
    return None


def _fuse_vertices_for_edge(
    ctx: AssemblyContext,
    vertex_config: VertexConfig,
    source: str,
    target: str,
    *,
    source_fields: list[str],
    target_fields: list[str],
    fused: Fused | None = None,
) -> dict[str, dict[LocationIndex, list[VertexRep]]]:
    """Merge endpoint observations on the fields they will be matched on.

    Merging on the primary identity would be wrong for endpoints matched by a
    secondary identity: those documents carry no primary key, so every one of
    them would look keyless and collapse into a single document.

    When both endpoints are the same vertex type the bucket is shared, so it is
    merged once on the union of both field-sets — conservative, and it never
    produces the keyless collapse.

    A class is fused when its match properties change, not once per edge: with
    *fused*, a class whose last fuse used the same fields is not fused again,
    since a fuse is idempotent and nothing else changes ``ctx.acc_vertex``
    while edges are assembled.

    Returns:
        The endpoints edges are rendered from, per class and location. Reps
        stay apart per tag set in ``ctx.acc_vertex``, so what each writes is
        kept; an edge sees one endpoint per key whatever the tags, so a
        reference beside a write neither doubles an edge nor makes a self-loop.
    """
    if source == target:
        basis = list(dict.fromkeys([*source_fields, *target_fields]))
        bases: list[tuple[str, list[str]]] = [(source, basis)]
    else:
        bases = [(source, source_fields), (target, target_fields)]

    endpoints: dict[str, dict[LocationIndex, list[VertexRep]]] = {}
    for vname, fields in bases:
        index_keys = tuple(fields)
        last = fused.get(vname) if fused is not None else None
        if last is not None and last[0] == index_keys:
            endpoints[vname] = last[1]
            continue
        by_location = EndpointLocations()
        for lindex, vlist in ctx.acc_vertex[vname].items():
            merged = fuse_doc_basis(vlist, index_keys)
            ctx.acc_vertex[vname][lindex] = merged
            if len({(rep.lookup_only, rep.find) for rep in merged}) > 1:
                merged = [
                    VertexRep(vertex=doc)
                    for doc in fuse_doc_basis(
                        [dict(rep.vertex) for rep in merged], index_keys
                    )
                ]
            by_location[lindex] = merged
        endpoints[vname] = by_location
        if fused is not None:
            fused[vname] = (index_keys, by_location)
    return endpoints


def _match_properties(
    vertex_config: VertexConfig,
    edge: Any,
    derivation: EdgeDerivation | None,
    edge_derivation: EdgeDerivationRegistry | None,
) -> tuple[list[str], list[str]]:
    """The fields the source and target of *edge* are matched on, for one step."""
    source_selector = (
        selector_for(derivation.source_match, edge.source)
        if derivation is not None
        else None
    )
    target_selector = (
        selector_for(derivation.target_match, edge.target)
        if derivation is not None
        else None
    )
    # An endpoint the step leaves on the primary identity is matched the way
    # the writer will match it: by an attached class's selector, or by another
    # step's selector registered for this edge.
    registered = (
        edge_derivation.endpoint_match_for(edge.edge_id)
        if edge_derivation is not None
        else None
    )
    if registered is not None:
        if source_selector in (None, PRIMARY_IDENTITY_SELECTOR):
            source_selector = registered.source
        if target_selector in (None, PRIMARY_IDENTITY_SELECTOR):
            target_selector = registered.target
    return (
        vertex_config.match_properties(edge.source, source_selector),
        vertex_config.match_properties(edge.target, target_selector),
    )


def _emit_edge_documents(
    *,
    ctx: AssemblyContext,
    vertex_config: VertexConfig,
    edge: Any,
    lindex: LocationIndex | None,
    relation_input_field: str | None = None,
    derivation: EdgeDerivation | None = None,
    edge_derivation: EdgeDerivationRegistry | None = None,
    edge_config: EdgeConfig | None = None,
    inverse_pairs: Mapping[str, str] | None = None,
    views: RecordViews | None = None,
) -> set[tuple[str, str]]:
    """Render one edge intent into ``ctx.acc_global``; the ``(source, target)`` pairs written.

    A step that sets ``emit_inverse`` also writes the declared inverse of each
    relation it resolved (see :func:`mirrored_edge_id`). The mirror is taken
    after weights are rendered, so it carries exactly what the forward edge
    carries, and after the relation is resolved, so it does not matter whether
    the relation was fixed, read from a field, mapped, or taken from a key.
    """
    # A step's derivation lives as long as the runtime, so its id keys it here.
    key = (edge.edge_id, id(derivation))
    cached = views.match_properties.get(key) if views is not None else None
    if cached is None:
        cached = _match_properties(vertex_config, edge, derivation, edge_derivation)
        if views is not None:
            views.match_properties[key] = cached
    source_fields, target_fields = cached
    endpoints = _fuse_vertices_for_edge(
        ctx,
        vertex_config,
        edge.source,
        edge.target,
        source_fields=source_fields,
        target_fields=target_fields,
        fused=views.fused if views is not None else None,
    )
    edges = render_edge(
        edge=edge,
        vertex_config=vertex_config,
        ctx=ctx,
        lindex=lindex,
        endpoints=endpoints,
        relation_input_field=relation_input_field,
        derivation=derivation,
        source_match_properties=source_fields,
        target_match_properties=target_fields,
        obs_by_path=views.obs_by_path if views is not None else None,
    )
    vertex_rules: list = []
    if edge_derivation is not None:
        vertex_rules = edge_derivation.vertex_weights_for(edge.edge_id)
    # Weights read the endpoint view too, so a class both referenced and
    # written here yields one document per vertex, not one per tag set.
    edges = render_weights(
        edge,
        vertex_config,
        ChainMap(endpoints, ctx.acc_vertex),
        edges,
        vertex_weights=vertex_rules,
    )
    mirror = (
        derivation is not None
        and derivation.emit_inverse
        and edge_config is not None
        and inverse_pairs is not None
    )
    emitted: set[tuple[str, str]] = set()
    for relation, edocs in edges.items():
        ctx.acc_global[edge.source, edge.target, relation] += edocs
        if not edocs:
            continue
        emitted.add((edge.source, edge.target))
        if derivation is not None and derivation.emit_inverse:
            # A step that mirrors is the authority on the reverse reading between
            # these endpoints, for every edge it writes -- including an edge whose
            # relation has no inverse to mirror. Left to inference, that edge
            # would be written under whatever inverse edge happens to be declared.
            emitted.add((edge.target, edge.source))
        if not mirror:
            continue
        assert edge_config is not None and inverse_pairs is not None
        forward_id = (edge.source, edge.target, relation)
        inverse_id = mirrored_edge_id(
            forward_id, inverse_pairs=inverse_pairs, edge_config=edge_config
        )
        if inverse_id is None:
            if forward_id not in _reported_unmirrored:
                _reported_unmirrored.add(forward_id)
                logger.info(
                    "emit_inverse: %s has no materialized inverse (no declared "
                    "pair, or its inverse edge is not declared); nothing is mirrored",
                    forward_id,
                )
            continue
        ctx.acc_global[inverse_id] += [
            (target_doc, source_doc, dict(weight))
            for source_doc, target_doc, weight in edocs
        ]
    return emitted


def _matches_selector(selector: EdgeId, edge_id: EdgeId) -> bool:
    ss, st, sr = selector
    es, et, er = edge_id
    return ss == es and st == et and (sr is None or sr == er)


def _is_inference_allowed(
    edge_id: EdgeId,
    *,
    infer_edge_only: set[EdgeId],
    infer_edge_except: set[EdgeId],
) -> bool:
    if infer_edge_only and not any(
        _matches_selector(selector, edge_id) for selector in infer_edge_only
    ):
        return False
    return not (
        infer_edge_except
        and any(_matches_selector(selector, edge_id) for selector in infer_edge_except)
    )


def assemble_edges(
    *,
    ctx: AssemblyContext,
    vertex_config: VertexConfig,
    edge_config: EdgeConfig,
    infer_edges: bool,
    infer_edge_only: set[EdgeId] | None = None,
    infer_edge_except: set[EdgeId] | None = None,
    target_db_flavor: DBType | None = None,
    edge_derivation: EdgeDerivationRegistry | None = None,
    inverse_pairs: Mapping[str, str] | None = None,
    inferable: Collection[EdgeId] | None = None,
) -> None:
    """Assemble all edge documents after extraction finishes.

    Args:
        inverse_pairs: ``{relation: declared inverse}`` for paired relations,
            symmetric ones excluded. Computed from ``edge_config`` when omitted;
            a caller assembling many documents passes it once.
        inferable: The edges inference may write; every edge of
            ``edge_config`` when omitted. An edge a step registers per document
            is left out, so one record's edge type is not inferred for another.
    """
    if infer_edge_only is None:
        infer_edge_only = set()
    if infer_edge_except is None:
        infer_edge_except = set()
    if inverse_pairs is None and any(
        intent.derivation is not None and intent.derivation.emit_inverse
        for intent in ctx.edge_intents
    ):
        inverse_pairs = inverse_map(edge_config.inverses)

    # Pairs an explicit edge actor already produced -- mirrored ones included.
    # Inference skips them so it does not duplicate authored edges — the same
    # intent as the documented per-resource auto-exclusion, applied at
    # (source, target) granularity.
    explicit_pairs: set[tuple[str, str]] = set()
    views = RecordViews(ctx)

    for intent in ctx.edge_intents:
        edge = intent.edge
        relation_input = _resolved_relation_input_field(
            edge,
            derivation=intent.derivation,
            target_db_flavor=target_db_flavor,
        )
        explicit_pairs |= _emit_edge_documents(
            ctx=ctx,
            vertex_config=vertex_config,
            edge=edge,
            lindex=intent.location,
            relation_input_field=relation_input,
            derivation=intent.derivation,
            edge_derivation=edge_derivation,
            edge_config=edge_config,
            inverse_pairs=inverse_pairs,
            views=views,
        )
    ctx.extraction.edge_intents = []

    if not infer_edges:
        return

    populated = {v for v, dd in ctx.acc_vertex.items() if any(dd.values())}
    # A snapshot of the edges among the populated types: another cast worker may
    # register an edge on this config while this document is assembled.
    for edge_id in edge_config.ids_between(populated):
        edge = edge_config.edge_for(edge_id)
        s, t, _ = edge_id
        if (s, t) in explicit_pairs:
            continue
        if inferable is not None and edge_id not in inferable:
            continue
        if not _is_inference_allowed(
            edge_id,
            infer_edge_only=infer_edge_only,
            infer_edge_except=infer_edge_except,
        ):
            continue
        relation_input = _resolved_relation_input_field(
            edge,
            derivation=None,
            target_db_flavor=target_db_flavor,
        )
        # Deliberately does not record (s, t): `edge_config.items()` yields each
        # edge_id once, so recording the pair could only ever suppress a *different*
        # relation between the same two vertex types. Two declared relations on one
        # pair are both inferable, and dropping one of them by iteration order was
        # silent edge loss.
        _emit_edge_documents(
            ctx=ctx,
            vertex_config=vertex_config,
            edge=edge,
            lindex=None,
            relation_input_field=relation_input,
            derivation=None,
            edge_derivation=edge_derivation,
            views=views,
        )
