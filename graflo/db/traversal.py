"""Backend-neutral multi-hop traversal, composed from single-hop primitives.

Every backend that can answer ``fetch_edges`` gets correct multi-hop semantics
from this module, in one shape: a
:class:`~graflo.architecture.graph_types.container.GraphContainer`. Backends with
a native multi-hop query override :meth:`Connection.graph_neighbors` for a single
round trip, and the conformance suite asserts the override agrees with this
default rather than merely "returning something".

Direction is decided per edge, not per request: an edge declared
``directed=False`` is followed both ways whatever the caller asked for, and a
backend that physically cannot follow the requested direction fails loudly
*before* any query runs, rather than returning a partial neighbourhood.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, Any

from graflo.architecture.graph_types import EdgeDirection, EdgeId, GraphContainer
from graflo.architecture.query.timeout import Deadline, QueryTimeoutError
from graflo.architecture.schema import Schema
from graflo.architecture.schema.edge_direction import reversed_direction
from graflo.architecture.schema.inverse_realization import resolve_relation
from graflo.db.edge_direction_support import (
    UnsupportedEdgeDirectionError,
    assert_direction_supported,
)
from graflo.onto import DBType

if TYPE_CHECKING:
    from graflo.architecture.schema.edge import Edge
    from graflo.db.conn import Connection
    from graflo.filter.onto import FilterExpression

logger = logging.getLogger(__name__)

#: Hard stop on accumulated edges when the caller sets no limit. Traversal
#: without a bound is how one agent request reads an entire graph.
DEFAULT_EDGE_LIMIT = 1000


def _edge_direction_for(edge: Edge, requested: EdgeDirection) -> EdgeDirection:
    """Direction actually followed for *edge*.

    An undirected edge is bidirectional regardless of the request; this mirrors
    :func:`default_direction_for_edge` on the schema plane so both planes agree
    about what ``directed: false`` means.
    """
    if not edge.directed:
        return EdgeDirection.ANY
    return requested


def edge_query_name(db_aware: Any, edge: Edge, flavor: Any) -> str | None:
    """The identifier a backend's read path uses for *edge*.

    Backends name edge types in incompatible ways, and no single accessor covers
    them: ``edge_storage_name`` is Arango-only by construction (it builds an edge
    *collection* name and returns ``None`` elsewhere), the Cypher family and
    Nebula key on the relation type, and PostgreSQL keys on a derived table name.
    Resolving that here keeps the choice in one place instead of in every caller.
    """
    if flavor == DBType.POSTGRES:
        from graflo.db.postgres.target_write import edge_table_name

        return edge_table_name(edge.source, edge.target, edge.relation)

    storage = db_aware.edge_config.runtime(edge).storage_name()
    if storage is not None:
        return storage
    return db_aware.edge_config.relation_dbname(edge) or edge.relation


def _far_endpoint(edge_id: EdgeId, anchor_type: str) -> str:
    """The vertex type at the other end of *edge_id* from *anchor_type*."""
    source, target, _relation = edge_id
    return target if source == anchor_type else source


def select_edges(
    schema: Schema, edge_types: Sequence[str] | None
) -> list[tuple[Edge, str | None]]:
    """Declared edges a walk may follow, each with the inverse name it is read through.

    With no allow-list every declared edge is followed as stored. A relation
    name is resolved through the declared inverses
    (:func:`~graflo.architecture.schema.inverse_realization.resolve_relation`):
    a name that labels declared edges selects them as stored, and a name that is
    only the declared inverse of one -- nothing stored under it -- selects those
    edges read backwards. The second element is that inverse name, or ``None``
    for an edge read as stored.
    """
    if edge_types is None:
        return [(edge, None) for edge in schema.core_schema.edge_config.edges]
    selected: list[tuple[Edge, str | None]] = []
    for name in dict.fromkeys(edge_types):
        for resolved in resolve_relation(schema, name):
            selected.append((resolved.edge, name if resolved.reversed else None))
    return selected


def _incident_edges(
    selected: Sequence[tuple[Edge, str | None]], vertex_type: str
) -> list[tuple[Edge, str | None]]:
    """The selected edges touching *vertex_type*."""
    return [
        (edge, read_as)
        for edge, read_as in selected
        if vertex_type in (edge.source, edge.target)
    ]


def _vertex_identity_value(
    conn: Connection, schema: Schema, vertex_type: str, doc: dict[str, Any]
) -> str | None:
    """Address of *doc*, as the backend expects it in an edge query.

    Delegates to :meth:`Connection.vertex_address` so a backend that composes
    its vertex id from several fields (NebulaGraph) is addressed the way it
    stores things, rather than by the first identity field alone. The
    ``_key`` / ``id`` / ``_id`` fallbacks stay for docs that carry a native id
    but none of the declared identity fields.
    """
    vertex = schema.core_schema.vertex_config[vertex_type]
    address = conn.vertex_address(doc, vertex.identity)
    if address is not None:
        return address
    for fallback in ("_key", "id", "_id"):
        value = doc.get(fallback)
        if value is not None:
            return str(value)
    return None


def bfs_neighbors(
    conn: Connection,
    *,
    anchor_type: str,
    anchor_key: str | dict[str, Any],
    hops: int = 1,
    direction: EdgeDirection = EdgeDirection.OUT,
    edge_types: Sequence[str] | None = None,
    filters: Any | None = None,
    limit: int | None = None,
    schema: Schema | None = None,
    guard: FilterExpression | None = None,
    timeout_s: float | None = None,
) -> GraphContainer:
    """Breadth-first neighbourhood around one anchor, as a ``GraphContainer``.

    Args:
        conn: Live connection. Only ``fetch_edges`` and ``fetch_docs`` are used —
            never ``execute``, which must stay off any agent-reachable path.
        anchor_type: Logical vertex type of the anchor.
        anchor_key: Anchor identity value, or a field mapping to resolve.
        hops: Maximum hop distance, at least 1.
        direction: Orientations followed from each frontier vertex.
        edge_types: Restrict to these logical relation names. A declared
            inverse that stores nothing is a valid name:
            it reads the forward edge from its target, and the result reports
            it under the name asked for, endpoints in that reading's order.
        filters: Optional edge filter, rendered per backend dialect.
        limit: Maximum accumulated edges. Defaults to ``DEFAULT_EDGE_LIMIT``.
        schema: Required — logical names must be resolved to storage names, or
            the "universal layer" leaks backend naming to the caller.
        guard: A trusted predicate, in stored names, that every vertex and edge
            on a path must satisfy, the anchor included, as the Cypher backends
            apply it to ``nodes(path)`` and ``relationships(path)``. Evaluated
            in process, so a hidden element is never stepped through: an edge
            is reported only when it and both its ends pass.
        timeout_s: Seconds the whole walk may run, on a connection that
            declares ``supports_query_timeout``. One deadline: each read is
            given what is left of it, and none starts once nothing is.

    Returns:
        GraphContainer: reached vertices and edges, deduplicated.

    Raises:
        ValueError: if *hops* < 1, *schema* is missing, or *anchor_type* is not
            declared in the schema.
        UnsupportedEdgeDirectionError: if a backend cannot follow an edge in the
            requested direction.
        QueryTimeoutError: if the walk ran past *timeout_s*.
    """
    deadline = Deadline(None) if timeout_s is None else conn.query_deadline(timeout_s)
    with deadline.spent():
        return _bfs_neighbors(
            conn,
            anchor_type=anchor_type,
            anchor_key=anchor_key,
            hops=hops,
            direction=direction,
            edge_types=edge_types,
            filters=filters,
            limit=limit,
            schema=schema,
            guard=guard,
            deadline=deadline,
        )


def _bfs_neighbors(
    conn: Connection,
    *,
    anchor_type: str,
    anchor_key: str | dict[str, Any],
    hops: int,
    direction: EdgeDirection,
    edge_types: Sequence[str] | None,
    filters: Any | None,
    limit: int | None,
    schema: Schema | None,
    guard: FilterExpression | None,
    deadline: Deadline,
) -> GraphContainer:
    """:func:`bfs_neighbors`, every read spending *deadline*."""
    if hops < 1:
        raise ValueError(f"hops must be >= 1, got {hops}")
    if schema is None:
        raise ValueError(
            "graph_neighbors requires a schema: logical vertex and relation names "
            "cannot be resolved to storage names without one"
        )
    if anchor_type not in schema.core_schema.vertex_config.vertex_set:
        raise ValueError(
            f"Unknown vertex type {anchor_type!r}; declared: "
            f"{sorted(schema.core_schema.vertex_config.vertex_set)}"
        )

    max_edges = DEFAULT_EDGE_LIMIT if limit is None else limit
    db_aware = schema.resolve_db_aware(conn.flavor)
    edge_config = schema.core_schema.edge_config
    selected = select_edges(schema, edge_types)

    container = GraphContainer()
    anchor_id = _resolve_anchor_id(
        conn, schema, db_aware, anchor_type, anchor_key, deadline
    )
    if anchor_id is None:
        return container
    if guard is not None and not _admitted_docs(
        guard,
        _hydrate_far_endpoints(
            conn, db_aware, schema, anchor_type, [anchor_id], deadline, constrained=True
        ),
    ):
        return container

    visited: set[tuple[str, str]] = {(anchor_type, anchor_id)}
    frontier: list[tuple[str, str]] = [(anchor_type, anchor_id)]
    seen_edges: set[tuple[EdgeId, str]] = set()
    edge_count = 0

    for _hop in range(hops):
        if not frontier or edge_count >= max_edges:
            break
        next_frontier: list[tuple[str, str]] = []
        for current_type, current_id in frontier:
            for edge, read_as in _incident_edges(selected, current_type):
                if edge_count >= max_edges:
                    break
                # Read through its inverse name, the stored edge is followed
                # from the other end.
                effective = _edge_direction_for(
                    edge,
                    direction if read_as is None else reversed_direction(direction),
                )
                anchor_side = _anchor_side(edge, current_type, effective)
                if anchor_side is None:
                    continue
                # The paired type the database maintains for this relation, on a
                # backend where reverse reachability is a schema-time decision.
                native_inverse_type = db_aware.db_profile.native_inverse_of(
                    edge.relation, edge_config
                )
                # Assert before querying: a backend that cannot follow this
                # orientation must fail rather than silently return the half it
                # can answer.
                assert_direction_supported(
                    conn.flavor,
                    anchor_side,
                    has_native_inverse=native_inverse_type is not None,
                    edge_is_undirected=not edge.directed,
                )
                rows = _fetch_edge_rows(
                    conn,
                    db_aware=db_aware,
                    edge=edge,
                    anchor_type=current_type,
                    anchor_id=current_id,
                    direction=anchor_side,
                    filters=filters,
                    remaining=max_edges - edge_count,
                    native_inverse_type=native_inverse_type,
                    deadline=deadline,
                )
                if not rows:
                    continue
                far_type = _far_endpoint(edge.edge_id, current_type)
                # Reported under the name asked for: whether the inverse is
                # stored, maintained by the database or only declared, one
                # question gets one shape of answer.
                edge_id = (
                    edge.edge_id
                    if read_as is None
                    else (edge.target, edge.source, read_as)
                )
                pending: list[tuple[dict[str, Any], str | None]] = []
                far_ids: list[str] = []
                for row in rows:
                    properties, source_key, target_key = normalize_edge_row(
                        row, conn.flavor
                    )
                    if guard is not None and not _admits(guard, properties):
                        continue
                    marker = (edge_id, _row_marker(properties, source_key, target_key))
                    if marker in seen_edges:
                        continue
                    seen_edges.add(marker)
                    # Normalize the endpoints into the row so a consumer reads
                    # one shape whatever backend answered.
                    near, far_end = (
                        (source_key, target_key)
                        if read_as is None
                        else (target_key, source_key)
                    )
                    far = target_key if source_key == current_id else source_key
                    pending.append(
                        ({**properties, "source": near, "target": far_end}, far)
                    )
                    if far is not None:
                        far_ids.append(far)

                docs = _hydrate_far_endpoints(
                    conn,
                    db_aware,
                    schema,
                    far_type,
                    far_ids,
                    deadline,
                    constrained=guard is not None,
                )
                if guard is not None:
                    docs = _admitted_docs(guard, docs)
                # Without a guard every edge row is reported, as before; with
                # one, only an edge whose far end the guard lets through.
                shown: set[str] | None = None if guard is None else set()
                for doc in docs:
                    identity = _vertex_identity_value(conn, schema, far_type, doc)
                    if identity is None:
                        continue
                    if shown is not None:
                        shown.add(identity)
                    if (far_type, identity) in visited:
                        continue
                    visited.add((far_type, identity))
                    container.vertices.setdefault(far_type, []).append(doc)
                    next_frontier.append((far_type, identity))
                for row, far in pending:
                    if shown is not None and far not in shown:
                        continue
                    container.edges.setdefault(edge_id, []).append(row)
                    edge_count += 1
        frontier = next_frontier

    if edge_count >= max_edges:
        logger.debug(
            "graph_neighbors hit the edge limit (%s); result is truncated", max_edges
        )
    container.pick_unique()
    return container


def _admits(guard: FilterExpression, doc: dict[str, Any]) -> bool:
    """Whether *guard* lets *doc* through; a document it cannot read fails it."""
    try:
        return bool(guard.matches(doc))
    except Exception:
        return False


def _admitted_docs(
    guard: FilterExpression, docs: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    return [doc for doc in docs if _admits(guard, doc)]


def _anchor_side(
    edge: Edge, anchor_type: str, direction: EdgeDirection
) -> EdgeDirection | None:
    """Direction to pass to ``fetch_edges`` when anchored at *anchor_type*, or None.

    ``direction`` is relative to the anchor, exactly as ``fetch_edges`` reads
    it: ``OUT`` follows edges that leave the anchor, ``IN`` edges that arrive.
    An edge type can only leave its source type and arrive at its target type,
    so from the other end there is nothing to follow and the edge is skipped --
    which is also what a directed pattern ``(anchor)-[r]->(far)`` matches. A
    self-typed edge sits at both ends and always uses the requested direction.
    """
    is_source = edge.source == anchor_type
    is_target = edge.target == anchor_type
    if is_source and is_target:
        return direction
    # From one end of a two-type edge only one orientation can exist, so ``ANY``
    # narrows to it: a backend that cannot read backwards is then asked only
    # for what the walk actually needs.
    if is_source and direction is not EdgeDirection.IN:
        return EdgeDirection.OUT
    if is_target and direction is not EdgeDirection.OUT:
        return EdgeDirection.IN
    return None


def check_anchor_fields(
    schema: Schema, db_aware: Any, vertex_type: str, fields: Iterable[str]
) -> None:
    """Refuse an anchor key that names a property *vertex_type* does not declare.

    A native traversal writes the anchor's field name into its query text, and
    the name arrives with the request, so an undeclared one is not merely a
    miss: it is an injection point. Checking against the schema closes it for
    every backend at once.

    Raises:
        ValueError: naming the undeclared field and the declared ones.
    """
    vertex = schema.core_schema.vertex_config[vertex_type]
    declared = set(vertex.property_names) | set(
        db_aware.vertex_config.identity_fields(vertex_type)
    )
    for field in fields:
        if field not in declared:
            raise ValueError(
                f"Cannot match {vertex_type!r} on {field!r}: not a declared "
                f"property; declared: {sorted(declared)}"
            )


def _resolve_anchor_id(
    conn: Connection,
    schema: Schema,
    db_aware: Any,
    anchor_type: str,
    anchor_key: str | dict[str, Any],
    deadline: Deadline,
) -> str | None:
    """Resolve *anchor_key* to the id string the backend indexes on.

    A complete primary identity is addressed directly, with no read; any other
    mapping of declared properties is matched and the first hit addressed.
    ``Connection.graph_neighbors`` only ever passes the former.
    """
    if not isinstance(anchor_key, dict):
        return str(anchor_key)
    check_anchor_fields(schema, db_aware, anchor_type, anchor_key)
    identity_fields = list(schema.core_schema.vertex_config[anchor_type].identity)
    if identity_fields and set(anchor_key) == set(identity_fields):
        return conn.vertex_address(anchor_key, identity_fields)
    storage = db_aware.vertex_config.vertex_dbname(anchor_type)
    leaves = [
        {"field": field, "cmp_operator": "==", "value": value}
        for field, value in anchor_key.items()
    ]
    filters = leaves[0] if len(leaves) == 1 else {"AND": leaves}
    docs = conn.fetch_docs(storage, filters=filters, limit=1, **deadline.kwargs())
    if not docs:
        return None
    return _vertex_identity_value(conn, schema, anchor_type, docs[0])


def _fetch_edge_rows(
    conn: Connection,
    *,
    db_aware: Any,
    edge: Edge,
    anchor_type: str,
    anchor_id: str,
    direction: EdgeDirection,
    filters: Any | None,
    remaining: int,
    native_inverse_type: str | None = None,
    deadline: Deadline | None = None,
) -> list[dict[str, Any]]:
    """One hop over one declared edge, in storage terms.

    ``native_inverse_type`` and the edge's undirectedness travel with the
    request: a backend whose reverse reachability is fixed at schema time
    answers an inbound read from them, and every other backend ignores them.
    The read is given what is left of *deadline*.
    """
    timed = (deadline or Deadline(None)).kwargs()
    edge_storage = edge_query_name(db_aware, edge, conn.flavor)
    anchor_storage = db_aware.vertex_config.vertex_dbname(anchor_type)
    far_type = _far_endpoint(edge.edge_id, anchor_type)
    far_storage = db_aware.vertex_config.vertex_dbname(far_type)
    try:
        return list(
            conn.fetch_edges(
                anchor_storage,
                anchor_id,
                edge_type=edge_storage,
                to_type=far_storage,
                filters=filters,
                limit=remaining,
                direction=direction,
                native_inverse_type=native_inverse_type,
                edge_is_undirected=not edge.directed,
                **timed,
            )
            or []
        )
    except (NotImplementedError, UnsupportedEdgeDirectionError, QueryTimeoutError):
        # A direction the backend cannot follow is a refusal, not a miss, and a
        # read the database stopped is not an empty one: swallowing either
        # would return the part of the neighbourhood that the module exists to
        # never silently drop.
        raise
    except Exception:
        logger.exception(
            "graph_neighbors: fetch_edges failed for %s anchored at %s",
            edge.edge_id,
            anchor_id,
        )
        return []


#: Keys under which each backend's ``fetch_edges`` reports the two endpoints of
#: a dict row. A backend reads only its own pair: a union of every backend's
#: names would read another backend's column as an endpoint. The Cypher
#: backends answer with ``(start, type, end)`` triples instead.
EDGE_ROW_ENDPOINT_KEYS: dict[DBType, tuple[str, str]] = {
    DBType.ARANGO: ("_from", "_to"),
    DBType.POSTGRES: ("source_id", "target_id"),
    DBType.NEBULA: ("_src", "_dst"),
    DBType.TIGERGRAPH: ("from_id", "to_id"),
    DBType.GRAFLO_BACKEND: ("_from_key", "_to_key"),
}

#: Rows already reported as unresolvable, keyed by flavor and sorted column
#: names, so a mismatch is reported once per shape instead of once per row.
_reported_unresolved: set[tuple[str, ...]] = set()


def _strip_collection(value: Any) -> str | None:
    """``collection/key`` -> ``key``; anything else stringified."""
    if value is None:
        return None
    text = str(value)
    return text.split("/", 1)[1] if "/" in text else text


def normalize_edge_row(
    row: Any, flavor: DBType
) -> tuple[dict[str, Any], str | None, str | None]:
    """Reduce a backend's edge row to (properties, source key, target key).

    ``fetch_edges`` returns whatever shape each driver finds natural: the
    Cypher family yields the driver's ``(start props, type, end props)`` triple, every other backend a dict naming its endpoints under the keys in
    :data:`EDGE_ROW_ENDPOINT_KEYS`. The endpoint keys are left out of the
    properties.
    """
    if isinstance(row, (tuple, list)):
        start = row[0] if len(row) > 0 and isinstance(row[0], dict) else {}
        end = row[2] if len(row) > 2 and isinstance(row[2], dict) else {}
        properties = row[1] if len(row) > 1 and isinstance(row[1], dict) else {}
        return (
            dict(properties),
            _first_present(start, ("id", "_key", "_id")),
            _first_present(end, ("id", "_key", "_id")),
        )
    if not isinstance(row, dict):
        return {}, None, None
    properties = dict(row)
    keys = EDGE_ROW_ENDPOINT_KEYS.get(flavor)
    source = target = None
    if keys is not None:
        source_key, target_key = keys
        source = _strip_collection(properties.pop(source_key, None))
        target = _strip_collection(properties.pop(target_key, None))
    if source is None and target is None and row:
        # Neither endpoint resolved, so the caller will drop this row from the
        # neighbourhood. Silent loss reads as "no such neighbour", which is
        # indistinguishable from a correct empty result -- say so instead.
        shape = (str(flavor), *sorted(str(k) for k in row))
        if shape not in _reported_unresolved:
            _reported_unresolved.add(shape)
            logger.warning(
                "normalize_edge_row: no endpoint keys in a %s edge row with columns "
                "%s; rows of this shape are dropped from traversal. Expected %s.",
                flavor,
                sorted(str(k) for k in row),
                list(keys) if keys is not None else "a (start, properties, end) triple",
            )
    return properties, source, target


def _first_present(doc: dict[str, Any], keys: tuple[str, ...]) -> str | None:
    for key in keys:
        value = doc.get(key)
        if value is not None:
            return _strip_collection(value)
    return None


def _match_any(field: str, values: list[str]) -> dict[str, Any]:
    """Filter matching *field* against any of *values*.

    A composite with a single dependency is rejected by ``FilterExpression``
    (only ``NOT`` is unary), so the one-value case has to render as a bare leaf.
    """
    leaves = [
        {"field": field, "cmp_operator": "==", "value": value} for value in values
    ]
    return leaves[0] if len(leaves) == 1 else {"OR": leaves}


def _row_marker(
    properties: dict[str, Any], source: str | None, target: str | None
) -> str:
    """Stable identity for an edge row, for cross-hop deduplication."""
    for key in ("_id", "_key", "id"):
        value = properties.get(key)
        if value is not None:
            return str(value)
    return f"{source}->{target}|" + repr(
        sorted((k, str(v)) for k, v in properties.items())
    )


def _hydrate_far_endpoints(
    conn: Connection,
    db_aware: Any,
    schema: Schema,
    far_type: str,
    ids: list[str],
    deadline: Deadline | None = None,
    *,
    constrained: bool = False,
) -> list[dict[str, Any]]:
    """Fetch the vertex documents for already-normalized far-endpoint *ids*.

    A failed read is logged and answered as empty, unless *constrained* (a
    guarded walk): then it raises, since a guarded read that failed is not an
    empty one.
    """
    if not ids:
        return []

    storage = db_aware.vertex_config.vertex_dbname(far_type)
    identity_fields = db_aware.vertex_config.identity_fields(far_type)
    if not identity_fields:
        return []
    key_field = identity_fields[0]
    filters = _match_any(key_field, list(dict.fromkeys(ids)))
    timed = (deadline or Deadline(None)).kwargs()
    try:
        return list(conn.fetch_docs(storage, filters=filters, **timed) or [])
    except QueryTimeoutError:
        raise
    except Exception:
        if constrained:
            raise
        logger.exception("graph_neighbors: hydrating %s endpoints failed", far_type)
        return []
