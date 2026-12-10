"""Edge creation and weight management for graph assembly."""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from functools import partial
from itertools import combinations, product, zip_longest
from typing import Any

from graflo.architecture.graph_types import (
    ActionContext,
    AssemblyContext,
    EdgeCastingType,
    LocationIndex,
    VertexRep,
    Weight,
    context_dict_from_transform_buffer_item,
)
from graflo.architecture.graph_types.edge_derivation import EdgeDerivation
from graflo.architecture.graph_types.location import PathStep
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import VertexConfig
from graflo.architecture.util import project_dict
from graflo.util.paths import lookup_field

logger = logging.getLogger(__name__)


class EndpointLocations(dict[LocationIndex, list[VertexRep]]):
    """One class's endpoints by location, with the locations under each prefix.

    An edge intent reads only the locations under its own position. Indexed
    once per class and record, that read costs the size of the subtree, not of
    the record; scanning every location per intent made a list of N items,
    each with an edge step, cost N squared. Not to be changed once read.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._by_prefix: dict[tuple, list[LocationIndex]] | None = None
        self._sorted: set[tuple] = set()

    def under(self, lindex: LocationIndex | None) -> list[LocationIndex]:
        """The locations at or below *lindex* (every one, for None), shallowest first."""
        if self._by_prefix is None:
            by_prefix: defaultdict[tuple, list[LocationIndex]] = defaultdict(list)
            for loc in self:
                path = loc.path
                for depth in range(len(path) + 1):
                    by_prefix[path[:depth]].append(loc)
            self._by_prefix = dict(by_prefix)
        key = () if lindex is None else lindex.path
        locs = self._by_prefix.get(key, [])
        if key not in self._sorted:
            # Stable by depth, as sorted(lindex.filter(...)) orders them.
            locs.sort(key=len)
            self._sorted.add(key)
        return locs


def _locations_under(
    by_loc: Mapping[LocationIndex, list[VertexRep]], lindex: LocationIndex | None
) -> list[LocationIndex]:
    """The locations of *by_loc* at or below *lindex*, shallowest first."""
    if isinstance(by_loc, EndpointLocations):
        return list(by_loc.under(lindex))
    locs = list(by_loc)
    if lindex is not None:
        locs = lindex.filter(locs)
    return sorted(locs)


def dress_vertices(
    items_dd: defaultdict[LocationIndex, list[VertexRep]],
    transform_buffer: defaultdict[LocationIndex, list[Any]],
) -> defaultdict[LocationIndex, list[tuple[VertexRep, dict]]]:
    new_items_dd: defaultdict[LocationIndex, list[tuple[VertexRep, dict]]] = (
        defaultdict(list)
    )
    for va, vlist in items_dd.items():
        if va in transform_buffer and len(transform_buffer[va]) == len(vlist):
            transformed_docs = [
                context_dict_from_transform_buffer_item(x) for x in transform_buffer[va]
            ]
            new_items_dd[va] = list(zip(vlist, transformed_docs))
        else:
            new_items_dd[va] = list(zip(vlist, [{}] * len(vlist)))
    return new_items_dd


def observations_by_path(
    obs_buffer: Mapping[LocationIndex, dict[str, Any]],
) -> dict[tuple, dict[str, Any]]:
    """The merged observations of a record keyed by location path.

    Built once per record, so a lookup walks a location's ancestors as
    prefixes of its path instead of building a location per ancestor.
    """
    return {loc.path: doc for loc, doc in obs_buffer.items()}


def _lookup_obs_buffer(
    obs_by_path: Mapping[tuple, dict[str, Any]],
    lindex: LocationIndex | None,
    field: str,
    *,
    dotted: bool = False,
) -> tuple[bool, Any]:
    """*field* in the observation at *lindex* or the nearest ancestor holding it."""
    if lindex is None:
        return False, None
    path = lindex.path
    for depth in range(len(path), -1, -1):
        doc = obs_by_path.get(path[:depth])
        if isinstance(doc, dict):
            if field in doc:
                return True, doc[field]
            if dotted:
                found, value = lookup_field(doc, field)
                if found:
                    return True, value
    return False, None


def _lookup_obs_buffer_at_locations(
    obs_by_path: Mapping[tuple, dict[str, Any]],
    field: str,
    locations: tuple[LocationIndex | None, ...],
    *,
    dotted: bool = False,
) -> tuple[bool, Any]:
    for loc in locations:
        found, value = _lookup_obs_buffer(obs_by_path, loc, field, dotted=dotted)
        if found:
            return True, value
    return False, None


def select_iterator(casting_type: EdgeCastingType):
    if casting_type == EdgeCastingType.PAIR:
        iterator: Callable[..., Iterable[Any]] = zip
    elif casting_type == EdgeCastingType.PRODUCT:
        iterator = product
    elif casting_type == EdgeCastingType.COMBINATIONS:

        def iterator(*x):
            return partial(combinations, r=2)(x[0])

    return iterator


def filter_nonindexed(
    items_tdressed: defaultdict[LocationIndex, list[tuple[VertexRep, dict]]],
    index: Any,
) -> defaultdict[LocationIndex, list[tuple[VertexRep, dict]]]:
    """Filter items to only include those with indexed fields."""
    for va, vlist in items_tdressed.items():
        items_tdressed[va] = [
            item for item in vlist if any(k in item[0].vertex for k in index)
        ]
    return items_tdressed


def count_unique_by_position_variable(tuples_list: list, fillvalue: Any = None) -> list:
    """For each position in the tuples, returns the number of different elements."""
    if not tuples_list:
        return []
    transposed = zip_longest(*tuples_list, fillvalue=fillvalue)
    return [len(set(position)) for position in transposed]


def _filter_source_target_lindexes(
    derivation: EdgeDerivation | None,
    source_locs: list[LocationIndex],
    target_locs: list[LocationIndex],
) -> tuple[list[LocationIndex], list[LocationIndex]]:
    """Apply match/exclude filters from ingestion derivation to source/target locations."""
    d = derivation or EdgeDerivation()
    if d.match_source is not None:
        source_locs = [loc for loc in source_locs if d.match_source in loc]
    if d.exclude_source is not None:
        source_locs = [loc for loc in source_locs if d.exclude_source not in loc]
    if d.match_target is not None:
        target_locs = [loc for loc in target_locs if d.match_target in loc]
    if d.exclude_target is not None:
        target_locs = [loc for loc in target_locs if d.exclude_target not in loc]
    if d.match is not None:
        source_locs = [loc for loc in source_locs if d.match in loc]
        target_locs = [loc for loc in target_locs if d.match in loc]
    return source_locs, target_locs


def _compute_location_groups(
    source_locs: list[LocationIndex],
    target_locs: list[LocationIndex],
    source_path_spec: list[int],
    target_path_spec: list[int],
) -> tuple[list[list[LocationIndex]], list[list[LocationIndex]]]:
    """Group source and target locations for edge iteration."""
    source_branch_idx = next(
        (i for i, n in enumerate(source_path_spec) if n != 1), len(source_path_spec)
    )
    target_branch_idx = next(
        (i for i, n in enumerate(target_path_spec) if n != 1), len(target_path_spec)
    )

    if set(source_locs) == set(target_locs):
        return [source_locs], [target_locs]

    if (
        source_branch_idx < len(source_path_spec) - 1
        and target_branch_idx < len(target_path_spec) - 1
    ):
        # Pair the two sides branch by branch only when they branch over the
        # same keys (two lists of one length); a branch over roles or keys
        # one side lacks pairs nothing.
        source_by_branch: dict[PathStep, list[LocationIndex]] = {}
        for loc in source_locs:
            source_by_branch.setdefault(loc[source_branch_idx], []).append(loc)
        target_by_branch: dict[PathStep, list[LocationIndex]] = {}
        for loc in target_locs:
            target_by_branch.setdefault(loc[target_branch_idx], []).append(loc)
        if set(source_by_branch) == set(target_by_branch):
            keys = sorted(source_by_branch, key=lambda k: (isinstance(k, str), k))
            return (
                [source_by_branch[key] for key in keys],
                [target_by_branch[key] for key in keys],
            )

    return [source_locs], [target_locs]


def _iter_emitter_receiver_group_pairs(
    source_groups: list[list[LocationIndex]],
    target_groups: list[list[LocationIndex]],
    derivation: EdgeDerivation | None,
    source_name: str,
    target_name: str,
) -> Iterator[tuple[list[LocationIndex], list[LocationIndex]]]:
    """Yield (emitter_group, receiver_group) pairs for edge iteration."""
    if source_name != target_name:
        yield from zip(source_groups, target_groups)
        return

    d = derivation or EdgeDerivation()
    if d.match_source is not None and d.match_target is not None:
        yield from zip(source_groups, target_groups)
        return

    for source_group, target_group in zip(source_groups, target_groups):
        same_group = set(source_group) == set(target_group)
        if same_group:
            if len(source_group) <= 1:
                if source_group:
                    yield (source_group, target_group)
            else:
                yield (source_group[:1], source_group[1:])
        else:
            if not source_group:
                continue
            yield (source_group[:1], target_group)


def _choose_casting(
    source_loc: LocationIndex,
    target_loc: LocationIndex,
    source_name: str,
    target_name: str,
) -> EdgeCastingType:
    """Choose casting strategy per (source_loc, target_loc) pair."""
    if source_loc == target_loc:
        if source_name == target_name:
            return EdgeCastingType.COMBINATIONS
        if source_name != target_name:
            return EdgeCastingType.PRODUCT
        return EdgeCastingType.PAIR
    return EdgeCastingType.PRODUCT


def _extract_relation_from_key(
    source_loc: LocationIndex,
    target_loc: LocationIndex,
    source_min_depth: int,
    target_min_depth: int,
) -> str | None:
    """Extract relation name from location path."""
    if source_min_depth <= target_min_depth and len(target_loc) > 1:
        rel = target_loc[-2]
    elif len(source_loc) > 1:
        rel = source_loc[-2]
    else:
        return None
    return str(rel).replace("-", "_") if rel is not None else None


def render_edge(
    edge: Edge,
    vertex_config: VertexConfig,
    ctx: AssemblyContext | ActionContext,
    lindex: LocationIndex | None = None,
    *,
    relation_input_field: str | None = None,
    derivation: EdgeDerivation | None = None,
    source_match_properties: list[str] | None = None,
    target_match_properties: list[str] | None = None,
    endpoints: Mapping[str, Mapping[LocationIndex, list[VertexRep]]] | None = None,
    obs_by_path: Mapping[tuple, dict[str, Any]] | None = None,
) -> defaultdict[str | None, list]:
    """Create edges between source and target vertices.

    Args:
        relation_input_field: Document/ctx field for per-document relationship labels when
            ``edge.relation`` is unset (e.g. TigerGraph default column).
        derivation: Ingestion-only location / field wiring (edge pipeline step).
        source_match_properties: Fields the source endpoint is matched on. Defaults to
            the vertex's primary identity; a secondary identity is passed when the
            edge step selects one.
        target_match_properties: Same, for the target endpoint.
        endpoints: Observations to read the endpoints from, per class and
            location; ``ctx.acc_vertex`` when omitted. Must hold both classes.
        obs_by_path: :func:`observations_by_path` of ``ctx.obs_buffer``, which
            a caller rendering many edges of one record builds once.
    """
    acc_vertex = ctx.acc_vertex
    transform_buffer = ctx.transform_buffer
    obs_buffer = (
        obs_by_path if obs_by_path is not None else observations_by_path(ctx.obs_buffer)
    )
    source = edge.source
    target = edge.target

    source_identity = (
        source_match_properties
        if source_match_properties is not None
        else vertex_config.identity_properties(source)
    )
    target_identity = (
        target_match_properties
        if target_match_properties is not None
        else vertex_config.identity_properties(target)
    )

    if endpoints is None:
        source_by_loc = acc_vertex[source]
        target_by_loc = acc_vertex[target]
    else:
        source_by_loc = endpoints[source]
        target_by_loc = endpoints[target]
    if not source_by_loc or not target_by_loc:
        return defaultdict(list)

    # Shallowest first, on the inferred path too: between two vertices of one
    # type the first location emits, and that must be the outer one, not
    # whichever was recorded first. Locations of one depth keep their order.
    source_locs = _locations_under(source_by_loc, lindex)
    target_locs = _locations_under(target_by_loc, lindex)

    source_locs, target_locs = _filter_source_target_lindexes(
        derivation, source_locs, target_locs
    )

    if not (source_locs and target_locs):
        return defaultdict(list)

    source_by_loc = defaultdict(list, {loc: source_by_loc[loc] for loc in source_locs})
    target_by_loc = defaultdict(list, {loc: target_by_loc[loc] for loc in target_locs})

    source_min_depth = min(loc.depth() for loc in source_by_loc)
    target_min_depth = min(loc.depth() for loc in target_by_loc)

    source_dressed = dress_vertices(source_by_loc, transform_buffer)
    target_dressed = dress_vertices(target_by_loc, transform_buffer)
    source_dressed = filter_nonindexed(source_dressed, source_identity)
    target_dressed = filter_nonindexed(target_dressed, target_identity)

    edges: defaultdict[str | None, list] = defaultdict(list)

    # Homogeneous edge: both ends use the same vertex bucket. Compare location *sets*,
    # not list object identity (source_locs is target_locs was almost always False).
    if source == target and set(source_locs) == set(target_locs):
        path_spec = count_unique_by_position_variable([loc.path for loc in source_locs])
        source_path_spec = target_path_spec = path_spec
    else:
        source_path_spec = count_unique_by_position_variable(
            [loc.path for loc in source_locs]
        )
        target_path_spec = count_unique_by_position_variable(
            [loc.path for loc in target_locs]
        )

    source_groups, target_groups = _compute_location_groups(
        source_locs, target_locs, source_path_spec, target_path_spec
    )

    for source_group, target_group in _iter_emitter_receiver_group_pairs(
        source_groups, target_groups, derivation, source, target
    ):
        for source_loc in source_group:
            source_items = source_dressed[source_loc]
            for target_loc in target_group:
                target_items = target_dressed[target_loc]

                casting = _choose_casting(
                    source_loc,
                    target_loc,
                    source,
                    target,
                )
                iterator = select_iterator(casting)

                for (u_rep, u_tr), (v_rep, v_tr) in iterator(
                    source_items, target_items
                ):
                    u_doc = u_rep.vertex
                    v_doc = v_rep.vertex

                    weight: dict[str, Any] = {}
                    if edge.properties:
                        for field in edge.properties:
                            field_name = field.name
                            found, value = _lookup_obs_buffer_at_locations(
                                obs_buffer, field_name, (source_loc, target_loc, lindex)
                            )
                            if found:
                                weight[field_name] = value
                            if field_name in u_doc:
                                weight[field_name] = u_doc[field_name]
                            if field_name in v_doc:
                                weight[field_name] = v_doc[field_name]
                            if field_name in u_tr:
                                weight[field_name] = u_tr[field_name]
                            if field_name in v_tr:
                                weight[field_name] = v_tr[field_name]

                    source_proj = project_dict(u_doc, source_identity)
                    target_proj = project_dict(v_doc, target_identity)

                    extracted_relation = None

                    if relation_input_field is not None:
                        found_relation, relation_value = (
                            _lookup_obs_buffer_at_locations(
                                obs_buffer,
                                relation_input_field,
                                (source_loc, target_loc, lindex),
                                dotted=True,
                            )
                        )
                        if not found_relation:
                            found_relation, relation_value = lookup_field(
                                u_tr, relation_input_field
                            )
                        if not found_relation:
                            found_relation, relation_value = lookup_field(
                                v_tr, relation_input_field
                            )
                        if found_relation:
                            extracted_relation = relation_value
                        if (
                            derivation is not None
                            and derivation.relation_field == relation_input_field
                        ):
                            keep, extracted_relation = derivation.map_relation(
                                extracted_relation
                            )
                            if not keep:
                                continue

                    use_key = (
                        derivation.relation_from_key
                        if derivation is not None
                        else False
                    )
                    if extracted_relation is None and use_key and len(target_loc) > 1:
                        extracted_relation = _extract_relation_from_key(
                            source_loc, target_loc, source_min_depth, target_min_depth
                        )

                    if use_key and extracted_relation is None:
                        continue

                    relation = (
                        extracted_relation
                        if extracted_relation is not None
                        else edge.relation
                    )
                    edges[relation].append((source_proj, target_proj, weight))
    return edges


def render_weights(
    edge: Edge,
    vertex_config: VertexConfig,
    acc_vertex: Mapping[str, Mapping[LocationIndex, list]],
    edges: defaultdict[str | None, list],
    *,
    vertex_weights: list[Weight] | None = None,
) -> defaultdict[str | None, list]:
    """Put the attributes of each weight entry's vertices on the record's edges.

    An entry read from one vertex goes on every edge. An entry read from as many
    vertices as a relation has edges pairs them by position; any other count
    goes on every edge from the first vertex, with a warning. *acc_vertex*
    maps each class to its vertex reps per location.
    """
    vertex_weights = vertex_weights or []
    entries: list[tuple[str, list[dict]]] = []

    for w in vertex_weights:
        weights: list[dict] = []
        vertex = w.name
        if vertex is None or not vertex_config.has_vertex(vertex):
            continue
        vertex_lists = acc_vertex.get(vertex, {})

        keys = sorted(vertex_lists)
        if not keys:
            continue
        vertex_sample = [item.vertex for item in vertex_lists[keys[0]]]

        if w.filter:
            vertex_sample = [
                doc
                for doc in vertex_sample
                if all(q in doc and doc[q] == v for q, v in w.filter.items())
            ]
        if vertex_sample:
            # The names the schema declares on the edge (Weight.edge_properties).
            written = w.edge_properties(vertex_config.identity_properties(vertex))
            for doc in vertex_sample:
                weights.append(
                    {
                        edge_field: doc[field]
                        for edge_field, field in written.items()
                        if field in doc
                    }
                )
        if weights:
            entries.append((vertex, weights))
    if entries:
        for r, edocs in edges.items():
            edges[r] = [
                (u, v, {**attrs, **_weight_for(edge, entries, index, len(edocs))})
                for index, (u, v, attrs) in enumerate(edocs)
            ]
    return edges


#: Weight/edge count mismatches already reported, so each is logged once.
_reported_weight_mismatches: set[tuple[Any, ...]] = set()


def _weight_for(
    edge: Edge, entries: list[tuple[str, list[dict]]], index: int, count: int
) -> dict:
    """The weight attributes of edge *index* out of *count*, over every entry."""
    merged: dict = {}
    for vertex, weights in entries:
        if len(weights) == count:
            merged.update(weights[index])
            continue
        if len(weights) > 1:
            key = (edge.edge_id, vertex, len(weights), count)
            if key not in _reported_weight_mismatches:
                _reported_weight_mismatches.add(key)
                logger.warning(
                    "edge %s: %d '%s' weight vertices for %d edges; every edge "
                    "takes the first",
                    edge.edge_id,
                    len(weights),
                    vertex,
                    count,
                )
        merged.update(weights[0])
    return merged
