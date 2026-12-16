"""TigerGraph document and edge data operations."""

from __future__ import annotations

import json
import logging
from typing import Any
from urllib.parse import quote

import requests
from requests import exceptions as requests_exceptions
from suthing import batched

from graflo.architecture.graph_types import EdgeDirection
from graflo.architecture.schema.vertex import PropertyType
from graflo.db.aggregation import check_aggregation
from graflo.db.conn import (
    DEFAULT_DELETE_CHUNK_SIZE,
    consume_insert_edges_kwargs,
    deletable_docs,
    deletable_endpoints,
)
from graflo.db.edge_direction_support import assert_direction_supported
from graflo.db.resolve import (
    DEFAULT_RESOLVE_CHUNK_SIZE,
    build_match_filter,
    distinct_keys,
    index_matches_by_doc,
    key_tuple,
)
from graflo.db.tigergraph.document_utils import (
    clean_document,
    extract_id,
)
from graflo.db.tigergraph.document_utils import (
    json_serializer_alias as _json_serializer,
)
from graflo.db.tigergraph.gsql_parsers import parse_restpp_response
from graflo.db.tigergraph.values import null_value, stored_value
from graflo.filter.onto import (
    BoundParams,
    ComparisonOperator,
    FilterExpression,
    conjoin,
    parse_filter_expression,
)
from graflo.onto import AggregationType, DBType, ExpressionFlavor
from graflo.util.transform import pick_unique_dict

logger = logging.getLogger(__name__)


class TigerGraphWriteError(RuntimeError):
    """The server refused a write, or the request to it failed."""


#: The comparisons a REST++ ``filter`` reads.
_REST_COMPARISONS = frozenset(
    {
        ComparisonOperator.EQ,
        ComparisonOperator.NEQ,
        ComparisonOperator.GT,
        ComparisonOperator.GE,
        ComparisonOperator.LT,
        ComparisonOperator.LE,
    }
)


def _rest_expressible(expression: FilterExpression) -> bool:
    """Whether *expression* is one plain comparison of a field, as REST++ reads it."""
    return (
        expression.kind == "leaf"
        and expression.property is not None
        and expression.unary_op is None
        and expression.cmp_operator in _REST_COMPARISONS
    )


def tigergraph_vertex_endpoint(graph: str, vertex_type: str, vertex_id: str) -> str:
    """REST++ path of one vertex."""
    return f"/graph/{graph}/vertices/{vertex_type}/{quote(str(vertex_id), safe='')}"


def tigergraph_edge_endpoint(
    graph: str,
    source_type: str,
    source_id: str,
    edge_type: str,
    target_type: str,
    target_id: str,
) -> str:
    """REST++ path of the edges of one type between two vertices."""
    return (
        f"/graph/{graph}/edges/{source_type}/{quote(str(source_id), safe='')}/"
        f"{edge_type}/{target_type}/{quote(str(target_id), safe='')}"
    )


def _restpp_rows(response: dict[str, Any] | list[Any]) -> list[dict[str, Any]]:
    """The result rows of a REST++ vertex read; an error response raises."""
    if isinstance(response, dict):
        if response.get("error"):
            raise RuntimeError(f"REST++ API error: {response.get('message', response)}")
        rows = response.get("results") or []
    else:
        rows = response
    return [row for row in rows if isinstance(row, dict)]


def _gsql_parameter_type(value: Any) -> str:
    """The GSQL type an interpreted query declares for a bound *value*."""
    if isinstance(value, bool):
        return "BOOL"
    if isinstance(value, int):
        return "INT"
    if isinstance(value, float):
        return "DOUBLE"
    if isinstance(value, str):
        return "STRING"
    if isinstance(value, list) and value:
        return f"SET<{_gsql_parameter_type(value[0])}>"
    raise ValueError(f"a {type(value).__name__} value is not a GSQL parameter")


def _gsql_parameter_text(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return repr(value) if isinstance(value, float) else str(value)


def interpreted_select(
    graph_name: str,
    class_name: str,
    predicate: FilterExpression,
    output: str,
    limit: int | None = None,
) -> tuple[str, dict[str, Any]]:
    """An interpreted ``SELECT`` of *class_name* vertices matching *predicate*, and its parameters.

    The filter's values are declared parameters of the query, passed beside
    it (a set as one entry per member), never written into its text.
    *output* is the ``PRINT`` statement, over the selection ``MATCHED``.
    """
    params = BoundParams(ExpressionFlavor.GSQL, prefix="gf_")
    where_clause = predicate(doc_name="s", kind=ExpressionFlavor.GSQL, params=params)
    declared = ", ".join(
        f"{_gsql_parameter_type(v)} {name}" for name, v in params.values.items()
    )
    limit_clause = f" LIMIT {int(limit)}" if limit is not None else ""
    query = (
        f"INTERPRET QUERY ({declared}) FOR GRAPH {graph_name} {{\n"
        f"  SEED = {{{class_name}.*}};\n"
        f"  MATCHED = SELECT s FROM SEED:s WHERE {where_clause}{limit_clause};\n"
        f"  {output}\n"
        f"}}"
    )
    values = {
        name: [_gsql_parameter_text(v) for v in value]
        if isinstance(value, list)
        else _gsql_parameter_text(value)
        for name, value in params.values.items()
    }
    return query, values


def _wrap_tg_exception(func):
    def wrapper(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except Exception:
            raise

    return wrapper


_REVERSED_ROW_KEYS: tuple[tuple[str, str], ...] = (
    ("from_id", "to_id"),
    ("from_type", "to_type"),
    ("from", "to"),
)


def _as_forward_rows(rows: Any, forward_type: str | None) -> list[Any]:
    """Rows read from a reverse edge type, restated in the forward orientation.

    A reverse read is an *outgoing* query on the paired type, so REST++ reports
    the anchor as ``from`` and names the reverse type. Every other backend
    answers an inbound read with the edge as stored; restating the row here
    keeps one orientation for callers, whichever type answered.
    """
    if isinstance(rows, dict):
        rows = [rows]
    out: list[Any] = []
    for row in rows or []:
        if not isinstance(row, dict):
            out.append(row)
            continue
        forward = dict(row)
        for near, far in _REVERSED_ROW_KEYS:
            for key, other in ((near, far), (far, near)):
                if other in row:
                    forward[key] = row[other]
                else:
                    forward.pop(key, None)
        if forward_type is not None:
            forward.pop("edge_type", None)
            forward["e_type"] = forward_type
        out.append(forward)
    return out


def stored_attributes(
    doc: dict[str, Any], types: dict[str, str]
) -> dict[str, dict[str, Any]]:
    """*doc*'s attributes as REST++ upsert values, each as its declared type holds it.

    A null declared attribute is written as its type's default, as a loading
    job stores an empty field: TigerGraph keeps no null, and a null replaces
    the stored value as on every other backend. An attribute the server does
    not declare is passed as it is, and left out when null.
    """
    out: dict[str, dict[str, Any]] = {}
    for name, value in clean_document(doc).items():
        gsql_type = types.get(name)
        if gsql_type is None:
            if value is not None:
                out[name] = {"value": value}
            continue
        stored = (
            stored_value(value, gsql_type)
            if value is not None
            else null_value(gsql_type)
        )
        if stored is not None:
            out[name] = {"value": stored}
    return out


def vertex_upsert_payload(
    data: list[dict[str, Any]],
    vname: str,
    vindex: tuple[str, ...],
    types: dict[str, str],
) -> dict[str, Any]:
    """
    Transforms a list of dictionaries into the TigerGraph REST++ batch upsert JSON format.

    The composite Primary ID is created by concatenating the values of the fields
    specified in vindex with an underscore '_'. Index fields are included in the
    vertex attributes since PRIMARY KEY fields are automatically accessible as
    attributes in TigerGraph queries.

    Attribute values are wrapped in {"value": ...} format as required by TigerGraph REST++ API.

    Args:
        data: List of document dictionaries to upsert
        vname: Target vertex name
        vindex: Tuple of index fields used to create the composite Primary ID
        types: Declared GSQL type per attribute of *vname*

    Returns:
        Dictionary in TigerGraph REST++ batch upsert format:
        {"vertices": {vname: {vertex_id: {attr_name: {"value": attr_value}, ...}}}}
    """
    # Initialize the required JSON structure for vertices
    payload: dict[str, Any] = {"vertices": {vname: {}}}
    vertex_map = payload["vertices"][vname]

    for record in data:
        try:
            # Composite ids join the key values with "_"; key fields stay
            # attributes, which PRIMARY KEY types read them from.
            vertex_id = "_".join(str(record[key]) for key in vindex)
            vertex_map[vertex_id] = stored_attributes(record, types)
        except KeyError as e:
            logger.warning(
                f"Record is missing a required index field: {e}. Skipping record: {record}"
            )
            continue

    return payload


def edge_upsert_payloads(
    edges_data: list[tuple[dict, dict, dict]],
    source_class: str,
    target_class: str,
    edge_type: str,
    match_keys_source: tuple[str, ...],
    match_keys_target: tuple[str, ...],
    types: dict[str, str],
) -> list[dict[str, Any]]:
    """
    Transforms edge data into multiple TigerGraph REST++ batch upsert JSON payloads.

    Groups edges by (source_id, target_id, edge_type) and collects all weight combinations
    for each triple. Then creates separate payloads by "zipping" the weight lists across
    all (source_id, target_id, edge_type) groups.

    Args:
        edges_data: List of tuples (source_doc, target_doc, edge_props)
        source_class: Source vertex type name
        target_class: Target vertex type name
        edge_type: Edge type/relation name (e.g., "relates")
        match_keys_source: Tuple of index fields for source vertex
        match_keys_target: Tuple of index fields for target vertex
        types: Declared GSQL type per attribute of *edge_type*

    Returns:
        List of payload dictionaries in TigerGraph REST++ format:
        [{"edges": {source_v_type: {source_id: {edge_type: {target_v_type: {target_id: attributes}}}}}}, ...]
    """
    from collections import defaultdict

    # Step 1: Group edges by (source_id, target_id, edge_type) and collect weight combinations
    # Structure: {(source_id, target_id, edge_type): [weight_dict1, weight_dict2, ...]}
    uvr_weights_map: defaultdict[tuple[str, str, str], list[dict]] = defaultdict(list)

    for source_doc, target_doc, edge_props in edges_data:
        source_id = extract_id(source_doc, match_keys_source)
        target_id = extract_id(target_doc, match_keys_target)
        if not source_id or not target_id:
            logger.warning(
                f"Missing source_id ({source_id}) or target_id ({target_id}) for edge"
            )
            continue
        uvr_weights_map[(source_id, target_id, edge_type)].append(
            stored_attributes(edge_props or {}, types)
        )

    # Step 2: Find the maximum number of weights across all (u, v, r) groups
    # This determines how many payloads we need to create (k payloads for k max elements)
    max_weights = (
        max(len(weights_list) for weights_list in uvr_weights_map.values())
        if uvr_weights_map
        else 0
    )

    if max_weights == 0:
        return []

    # Step 3: Create k payloads by "zipping" weight lists across all (u, v, r) groups
    # Unlike Python's zip() which stops at the shortest iterable, we create k payloads
    # where k is the maximum group size. Payload i contains element i from each group
    # (if that group has an element at index i).
    payloads = []
    for weight_idx in range(max_weights):
        payload: dict[str, Any] = {"edges": {source_class: {}}}
        source_map = payload["edges"][source_class]
        filled = False

        # Iterate through all (u, v, r) groups and take element at weight_idx
        for uvr_key, weights_list in uvr_weights_map.items():
            # Skip if this group doesn't have a weight at this index
            if weight_idx >= len(weights_list):
                continue

            source_id, target_id, _edge_type_key = uvr_key
            weight_attrs = weights_list[weight_idx]

            # Build nested structure
            if source_id not in source_map:
                source_map[source_id] = {edge_type: {}}

            if edge_type not in source_map[source_id]:
                source_map[source_id][edge_type] = {target_class: {}}

            if target_class not in source_map[source_id][edge_type]:
                source_map[source_id][edge_type][target_class] = {}

            target_map = source_map[source_id][edge_type][target_class]

            # Add edge at this index from this (u, v, r) group
            target_map[target_id] = weight_attrs
            filled = True

        if filled:
            payloads.append(payload)

    return payloads


class TigerGraphDataOps:
    def __init__(self, conn) -> None:
        self._conn = conn
        self._types: dict[str, dict[str, dict[str, str]]] = {}

    def forget_types(self) -> None:
        """Drop the attribute types read from the server; the next write reads them again."""
        self._types.clear()

    def attribute_types(self, type_name: str) -> dict[str, str]:
        """``{attribute: GSQL type}`` of a vertex or edge type, as the server declares it.

        Read once per graph with ``SHOW VERTEX *`` and ``SHOW EDGE *``, and again
        when a type is not yet known.
        """
        graph = self._conn._require_configured_graph_name()
        known = self._types.get(graph)
        if known is None or type_name not in known:
            known = self._read_types(graph)
            known.setdefault(type_name, {})
            self._types[graph] = known
        return known[type_name]

    def _read_types(self, graph: str) -> dict[str, dict[str, str]]:
        from graflo.db.tigergraph.gsql_parsers import (
            parse_show_edge_ddl,
            parse_show_vertex_ddl,
        )

        out: dict[str, dict[str, str]] = {}
        for ddl in parse_show_vertex_ddl(
            str(self._conn._execute_gsql(f"USE GRAPH {graph}\nSHOW VERTEX *"))
        ):
            out[ddl.name] = {a.name: a.declared_type for a in ddl.attributes}
        for ddl in parse_show_edge_ddl(
            str(self._conn._execute_gsql(f"USE GRAPH {graph}\nSHOW EDGE *"))
        ):
            out[ddl.name] = {a.name: a.declared_type for a in ddl.attributes}
        return out

    def _generate_upsert_payload(
        self, data: list[dict[str, Any]], vname: str, vindex: tuple[str, ...]
    ) -> dict[str, Any]:
        """*data* as one REST++ upsert payload (:func:`vertex_upsert_payload`)."""
        return vertex_upsert_payload(data, vname, vindex, self.attribute_types(vname))

    def _upsert_data(
        self,
        payload: dict[str, Any],
        params: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """POST *payload* to REST++ ``/graph/{graph}`` and return the answer.

        *params* go on the URL (``new_vertex_only``, ``vertex_must_exist``).

        Raises:
            TigerGraphWriteError: The request failed, or the server answered
                with an error.
        """
        graph_name = self._conn._require_configured_graph_name()
        url = f"{self._conn.restpp_url}/graph/{graph_name}"
        body = json.dumps(payload, default=_json_serializer)

        def post(use_basic_auth: bool) -> requests.Response:
            headers = {
                "Content-Type": "application/json",
                **self._conn._get_auth_headers(use_basic_auth=use_basic_auth),
            }
            return self._conn._http.post(
                url,
                headers=headers,
                params=params,
                data=body,
                timeout=120,
                verify=self._conn.ssl_verify,
            )

        try:
            response = post(use_basic_auth=False)
            if (
                response.status_code == 401
                and self._conn.api_token
                and self._conn.config.username
                and self._conn.config.password
            ):
                # TigerGraph 4.2.1 can refuse a valid token (REST-10018).
                response = post(use_basic_auth=True)
        except requests_exceptions.RequestException as e:
            raise TigerGraphWriteError(
                f"upsert to graph {graph_name} failed: {e}"
            ) from e
        if not response.ok:
            raise TigerGraphWriteError(
                f"upsert to graph {graph_name} failed with HTTP "
                f"{response.status_code}: {response.text[:2000]}"
            )
        try:
            result = response.json()
        except ValueError as e:
            raise TigerGraphWriteError(
                f"upsert to graph {graph_name} answered: {response.text[:2000]}"
            ) from e
        if not isinstance(result, dict) or result.get("error"):
            message = result.get("message") if isinstance(result, dict) else result
            raise TigerGraphWriteError(
                f"upsert to graph {graph_name} was rejected: {message}"
            )
        return result

    def upsert_docs_batch(self, docs, class_name, match_keys, **kwargs):
        """Upsert *docs* as vertices of *class_name* in one REST++ request.

        Composite ids join the *match_keys* values with ``_``. With
        ``new_vertex_only=True`` a vertex already present is left as it is.

        Raises:
            TigerGraphWriteError: The server rejected the batch.
        """
        if kwargs.pop("dry", False):
            logger.debug(f"Dry run: would upsert {len(docs)} documents to {class_name}")
            return
        new_vertex_only = kwargs.pop("new_vertex_only", False)
        payload = self._generate_upsert_payload(docs, class_name, tuple(match_keys))
        if not payload["vertices"][class_name]:
            logger.warning(f"No valid vertices to upsert for {class_name}")
            return
        params = {"new_vertex_only": "true"} if new_vertex_only else None
        result = self._upsert_data(payload, params)
        logger.debug(
            "Upserted %s vertices to %s: %s",
            len(payload["vertices"][class_name]),
            class_name,
            result,
        )
        return result

    def _generate_edge_upsert_payloads(
        self,
        edges_data: list[tuple[dict, dict, dict]],
        source_class: str,
        target_class: str,
        edge_type: str,
        match_keys_source: tuple[str, ...],
        match_keys_target: tuple[str, ...],
    ) -> list[dict[str, Any]]:
        """*edges_data* as REST++ upsert payloads (:func:`edge_upsert_payloads`)."""
        return edge_upsert_payloads(
            edges_data,
            source_class,
            target_class,
            edge_type,
            match_keys_source,
            match_keys_target,
            self.attribute_types(edge_type),
        )

    def insert_edges_batch(
        self,
        docs_edges: list[list[dict[str, Any]]] | list[Any] | None,
        source_class: str,
        target_class: str,
        relation_name: str,
        match_keys_source: tuple[str, ...],
        match_keys_target: tuple[str, ...],
        filter_uniques: bool = True,
        head: int | None = None,
        **kwargs: Any,
    ) -> None:
        """
        Batch insert/upsert edges using TigerGraph REST++ API.

        Handles edge data in tuple format: [(source_doc, target_doc, edge_props), ...]
        or dict format: [{"_source_aux": {...}, "_target_aux": {...}, "_edge_props": {...}}, ...]

        Args:
            docs_edges: List of edge documents (tuples or dicts)
            source_class: Source vertex type name
            target_class: Target vertex type name
            relation_name: Edge type/relation name
            match_keys_source: Keys to match source vertices
            match_keys_target: Keys to match target vertices
            filter_uniques: If True, filter duplicate edges (used)
            head: Optional limit on number of edges to insert (used)
            **kwargs: Additional options:
                - dry: If True, don't execute the query
                - collection_name: Alternative edge type name (used if relation_name is None)
                - uniq_weight_fields: Unused in TigerGraph (ArangoDB-specific)
                - uniq_weight_collections: Unused in TigerGraph (ArangoDB-specific)
                - relationship_merge_properties: Unused (Cypher property-graph backends only)
                - vertex_must_exist: Write an edge only when both endpoints exist.

        Raises:
            TigerGraphWriteError: The server rejected a payload.
        """
        vertex_must_exist = bool(kwargs.pop("vertex_must_exist", False))
        opts = consume_insert_edges_kwargs(kwargs)
        dry = opts.dry
        collection_name = opts.collection_name
        if dry:
            if docs_edges is not None:
                logger.debug(f"Dry run: would insert {len(docs_edges)} edges")
            return

        # Process edges list
        if isinstance(docs_edges, list):
            if head is not None:
                docs_edges = docs_edges[:head]
            if filter_uniques:
                docs_edges = pick_unique_dict(docs_edges)

        # Normalize edge data format - handle both tuple and dict formats
        if docs_edges is None:
            return
        normalized_edges = []
        for edge_item in docs_edges:
            try:
                if isinstance(edge_item, tuple) and len(edge_item) == 3:
                    # Tuple format: (source_doc, target_doc, edge_props)
                    source_doc, target_doc, edge_props = edge_item
                    normalized_edges.append((source_doc, target_doc, edge_props))
                elif isinstance(edge_item, dict):
                    # Dict format: {"_source_aux": {...}, "_target_aux": {...}, "_edge_props": {...}}
                    source_doc = edge_item.get("_source_aux", {})
                    target_doc = edge_item.get("_target_aux", {})
                    edge_props = edge_item.get("_edge_props", {})
                    normalized_edges.append((source_doc, target_doc, edge_props))
                else:
                    logger.warning(f"Unexpected edge format: {edge_item}")
            except Exception as e:
                logger.error(f"Error normalizing edge item: {e}")
                continue

        if not normalized_edges:
            logger.warning("No valid edges to insert")
            return

        resolved_edge_type = (relation_name or collection_name or "").strip()
        if not resolved_edge_type:
            raise ValueError(
                "Edge type must be specified via relation_name or collection_name"
            )

        payloads = self._generate_edge_upsert_payloads(
            normalized_edges,
            source_class,
            target_class,
            resolved_edge_type,
            tuple(match_keys_source),
            tuple(match_keys_target),
        )
        if not payloads:
            logger.warning(
                f"No valid edges to upsert for edge type {resolved_edge_type}"
            )
            return
        params = {"vertex_must_exist": "true"} if vertex_must_exist else None
        for i, payload in enumerate(payloads):
            result = self._upsert_data(payload, params)
            logger.debug(
                "Upserted edges of type %s (payload %s/%s): %s",
                resolved_edge_type,
                i + 1,
                len(payloads),
                result,
            )

    def _render_rest_filter(
        self,
        filters: list | dict | FilterExpression | None,
        property_types: dict[str, PropertyType] | None = None,
    ) -> str:
        """Convert filter expressions to REST++ filter format.

        REST++ filter format: "field=value" or "field>value" etc.
        Format: fieldoperatorvalue (no spaces, quotes for string values)
        Example: "hindex=10" or "hindex>20" or 'name="John"'

        Args:
            filters: Filter expression to convert
            property_types: Optional mapping of field names to PropertyType enum values

        Returns:
            str: REST++ filter string (empty if no filters)
        """
        if filters is not None:
            if not isinstance(filters, FilterExpression):
                ff = FilterExpression.from_dict(filters)
            else:
                ff = filters

            # Use GSQL flavor with empty doc_name to trigger REST++ format
            # Pass property_types to help with proper value quoting
            result = ff(
                doc_name="",
                kind=self._conn.expression_flavor(),
                property_types=property_types,
            )
            return result if isinstance(result, str) else ""
        else:
            return ""

    def fetch_docs(
        self,
        class_name: str,
        filters: list[Any] | dict[str, Any] | FilterExpression | None = None,
        limit: int | None = None,
        return_keys: list[str] | None = None,
        unset_keys: list[str] | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """
        Fetch documents (vertices) with filtering and projection using REST++ API.

        Args:
            class_name: Vertex type name (or dbname)
            filters: Filter expression (list, dict, or FilterExpression)
            limit: Maximum number of documents to return
            return_keys: Keys to return (projection)
            unset_keys: Keys to exclude (projection)
            **kwargs: Additional parameters
                property_types: Optional mapping of field names to PropertyType enum values
                           Used to properly quote string values in filters
                           If not provided and vertex_config is provided, will be auto-detected
                vertex_config: Optional VertexConfig object to use for property type lookup

        Returns:
            list: List of fetched documents
        """
        if filters is not None:
            expression = parse_filter_expression(filters)
            if not _rest_expressible(expression):
                # REST++ answers a filter it cannot read (``&&``, ``||``, ``!``)
                # with no rows rather than an error, so only one plain
                # comparison goes there; the rest is written in GSQL.
                return self._fetch_docs_interpreted(
                    class_name, expression, limit, return_keys, unset_keys
                )
        try:
            graph_name = self._conn._require_configured_graph_name()

            # Get property_types from kwargs or auto-detect from vertex_config
            property_types = kwargs.get("property_types")
            vertex_config = kwargs.get("vertex_config")

            if property_types is None and vertex_config is not None:
                property_types = {
                    f.name: f.type for f in vertex_config.properties(class_name)
                }

            # Build REST++ filter string with property type information
            filter_str = self._render_rest_filter(
                filters, property_types=property_types
            )

            # Build REST++ API endpoint with query parameters manually
            # Format: /graph/{graph_name}/vertices/{vertex_type}?filter=...&limit=...
            # Example: /graph/g22c97325/vertices/Author?filter=hindex>20&limit=10

            endpoint = f"/graph/{graph_name}/vertices/{class_name}"
            query_parts = []

            if filter_str:
                # URL-encode the filter string to handle special characters
                encoded_filter = quote(filter_str, safe="=<>!&|")
                query_parts.append(f"filter={encoded_filter}")
            if limit is not None:
                query_parts.append(f"limit={limit}")

            if query_parts:
                endpoint = f"{endpoint}?{'&'.join(query_parts)}"

            logger.debug(f"Calling REST++ API: {endpoint}")

            # Call REST++ API directly (no params dict, we built the URL ourselves)
            response = self._conn._call_restpp_api(endpoint)

            # Parse REST++ response (vertices only)
            result: list[dict[str, Any]] = parse_restpp_response(
                response, is_edge=False
            )

            # Check for errors
            if isinstance(response, dict) and response.get("error"):
                raise RuntimeError(
                    f"REST++ API error: {response.get('message', response)}"
                )

            # Apply projection (client-side projection is acceptable for result formatting)
            if return_keys is not None:
                result = [
                    {k: doc.get(k) for k in return_keys if k in doc}
                    for doc in result
                    if isinstance(doc, dict)
                ]
            elif unset_keys is not None:
                result = [
                    {k: v for k, v in doc.items() if k not in unset_keys}
                    for doc in result
                    if isinstance(doc, dict)
                ]

            return result

        except Exception as e:
            logger.error(f"Error fetching documents from {class_name} via REST++: {e}")
            raise

    def _fetch_docs_interpreted(
        self,
        class_name: str,
        filters: FilterExpression,
        limit: int | None,
        return_keys: list[str] | None,
        unset_keys: list[str] | None,
    ) -> list[dict[str, Any]]:
        """:meth:`fetch_docs` as an interpreted GSQL ``SELECT ... WHERE``."""
        graph_name = self._conn._require_configured_graph_name()
        gsql_query, params = interpreted_select(
            graph_name, class_name, filters, "PRINT MATCHED;", limit
        )
        docs = [
            self._vertex_payload_to_doc(item)
            for entry in self._conn._run_interpreted_query(gsql_query, params)
            for item in entry.get("MATCHED", []) or []
        ]
        if return_keys is not None:
            return [{k: doc[k] for k in return_keys if k in doc} for doc in docs]
        if unset_keys is not None:
            return [
                {k: v for k, v in doc.items() if k not in unset_keys} for doc in docs
            ]
        return docs

    def _vertices_by_id(
        self, vertex_type: str, limit: int | None = None
    ) -> dict[str, dict[str, Any]]:
        """Every vertex of *vertex_type*: primary id to stored attributes."""
        graph_name = self._conn._require_configured_graph_name()
        params = {"limit": str(limit)} if limit is not None else None
        response = self._conn._call_restpp_api(
            f"/graph/{graph_name}/vertices/{vertex_type}", params=params
        )
        return {
            str(row.get("v_id")): dict(row.get("attributes") or {})
            for row in _restpp_rows(response)
        }

    def fetch_vertices_at(
        self, class_name: str, addresses: list[str] | tuple[str, ...]
    ) -> list[dict[str, Any]]:
        """The vertices of *class_name* whose primary id is one of *addresses*.

        One REST++ read per id: REST++ reads a vertex by id, not by a list.
        A read that fails raises.
        """
        graph_name = self._conn._require_configured_graph_name()
        docs: list[dict[str, Any]] = []
        for address in dict.fromkeys(addresses):
            response = self._conn._call_restpp_api(
                tigergraph_vertex_endpoint(graph_name, class_name, address)
            )
            docs.extend(
                dict(row.get("attributes") or {}) for row in _restpp_rows(response)
            )
        return docs

    def fetch_all_docs(
        self, class_name: str, *, limit: int | None = None
    ) -> list[dict[str, Any]]:
        """Every vertex of *class_name*, as its stored attributes."""
        return list(self._vertices_by_id(class_name, limit).values())

    def fetch_all_edges(
        self,
        source_class: str,
        target_class: str,
        edge_type: str | None,
        *,
        limit: int | None = None,
    ) -> list[list[dict[str, Any]]]:
        """Every *edge_type* edge from *source_class* to *target_class*.

        One REST++ read per source vertex: edges are reached from a known
        endpoint only.

        Returns:
            ``[source attributes, target attributes, edge attributes]`` triples.
        """
        sources = self._vertices_by_id(source_class)
        targets = (
            sources
            if target_class == source_class
            else self._vertices_by_id(target_class)
        )
        out: list[list[dict[str, Any]]] = []
        for source_id, source_doc in sources.items():
            for edge in self._conn._get_edges(source_class, source_id, edge_type):
                if edge.get("to_type") != target_class:
                    continue
                target_doc = targets.get(str(edge.get("to_id")))
                if target_doc is None:
                    continue
                out.append([source_doc, target_doc, dict(edge.get("attributes") or {})])
                if limit is not None and len(out) >= limit:
                    return out
        return out

    def fetch_edges(
        self,
        from_type: str,
        from_id: str,
        edge_type: str | None = None,
        to_type: str | None = None,
        to_id: str | None = None,
        filters: list[Any] | dict[str, Any] | FilterExpression | None = None,
        limit: int | None = None,
        return_keys: list[str] | None = None,
        unset_keys: list[str] | None = None,
        direction: EdgeDirection = EdgeDirection.OUT,
        native_inverse_type: str | None = None,
        edge_is_undirected: bool = False,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """
        Fetch edges from TigerGraph using REST API.

        In TigerGraph, you must know at least one vertex ID before you can fetch edges.
        Uses REST API which handles special characters in vertex IDs.

        **Direction is a schema-time property here, not a query option.** REST++
        ``/edges/{type}/{id}`` returns outgoing edges of directed types plus every
        orientation of undirected ones. Reaching a *directed* edge backwards is
        only possible through the paired type created by
        ``WITH REVERSE_EDGE``, so ``IN`` / ``ANY`` require either
        ``edge_is_undirected`` or an explicit ``native_inverse_type``; otherwise
        this raises rather than silently returning a half-neighbourhood.

        Args:
            from_type: Anchor vertex type (required)
            from_id: Anchor vertex ID (required)
            edge_type: Optional edge type to filter by
            to_type: Optional target vertex type to filter by (not used in REST API)
            to_id: Optional target vertex ID to filter by (not used in REST API)
            filters: A filter on the edge rows, in stored names; REST++ reads
                none, so it is applied to the rows it returns
            limit: Maximum number of edges to return (not supported by REST API)
            return_keys: Keys to return (projection)
            unset_keys: Keys to exclude (projection)
            direction: Orientations to follow from the anchor
            native_inverse_type: Name of the database-maintained inverse type
                (the declared inverse of a relation listed in
                ``db_profile.native_inverses``), required for IN / ANY on a
                directed edge
            edge_is_undirected: Whether ``edge_type`` was created as
                ``UNDIRECTED EDGE``, in which case REST already answers both ways
            **kwargs: Additional parameters

        Returns:
            list: List of fetched edges

        Raises:
            UnsupportedEdgeDirectionError: for IN / ANY on a directed edge type
                with no reverse type declared.
        """
        try:
            if not from_type or not from_id:
                raise ValueError(
                    "from_type and from_id are required for fetching edges in TigerGraph"
                )

            assert_direction_supported(
                DBType.TIGERGRAPH,
                direction,
                has_native_inverse=native_inverse_type is not None,
                edge_is_undirected=edge_is_undirected,
            )

            # Use REST API to get edges
            # Returns: list of edge dictionaries
            logger.debug(
                f"Fetching edges using REST API: from_type={from_type}, "
                f"from_id={from_id}, edge_type={edge_type}, direction={direction.value}"
            )

            # Handle None edge_type
            edge_type_str = edge_type if edge_type is not None else None
            # An undirected type already answers both orientations; otherwise the
            # reverse orientation *is* a separate, outgoing query on the paired type.
            if direction is EdgeDirection.OUT or edge_is_undirected:
                edges = self._conn._get_edges(from_type, from_id, edge_type_str)
            elif direction is EdgeDirection.IN:
                edges = _as_forward_rows(
                    self._conn._get_edges(from_type, from_id, native_inverse_type),
                    edge_type_str,
                )
            else:
                forward = self._conn._get_edges(from_type, from_id, edge_type_str)
                backward = _as_forward_rows(
                    self._conn._get_edges(from_type, from_id, native_inverse_type),
                    edge_type_str,
                )
                edges = list(forward or []) + backward

            # Parse REST API response format
            # _get_edges() returns list of edge dicts from REST++ API
            # Format: [{"e_type": "...", "from_id": "...", "to_id": "...", "attributes": {...}}, ...]
            # The REST API returns edges in a flat format with e_type, from_id, to_id, attributes
            if isinstance(edges, list):
                # Process each edge to normalize format
                result = []
                for edge in edges:
                    if isinstance(edge, dict):
                        # Normalize edge format - REST API returns flat structure
                        normalized_edge = {}

                        # Extract edge type (rename e_type to edge_type for consistency)
                        normalized_edge["edge_type"] = edge.get(
                            "e_type", edge.get("edge_type", "")
                        )

                        # Extract from/to IDs and types
                        normalized_edge["from_id"] = edge.get("from_id", "")
                        normalized_edge["from_type"] = edge.get("from_type", "")
                        normalized_edge["to_id"] = edge.get("to_id", "")
                        normalized_edge["to_type"] = edge.get("to_type", "")

                        # Handle nested "from"/"to" objects if present (some API versions)
                        if "from" in edge and isinstance(edge["from"], dict):
                            normalized_edge["from_id"] = edge["from"].get(
                                "id",
                                edge["from"].get("v_id", normalized_edge["from_id"]),
                            )
                            normalized_edge["from_type"] = edge["from"].get(
                                "type",
                                edge["from"].get(
                                    "v_type", normalized_edge["from_type"]
                                ),
                            )

                        if "to" in edge and isinstance(edge["to"], dict):
                            normalized_edge["to_id"] = edge["to"].get(
                                "id", edge["to"].get("v_id", normalized_edge["to_id"])
                            )
                            normalized_edge["to_type"] = edge["to"].get(
                                "type",
                                edge["to"].get("v_type", normalized_edge["to_type"]),
                            )

                        # Extract attributes and merge into normalized edge
                        attributes = edge.get("attributes", {})
                        if attributes:
                            normalized_edge.update(attributes)
                        else:
                            # If no attributes key, include all other fields as attributes
                            for k, v in edge.items():
                                if k not in (
                                    "e_type",
                                    "edge_type",
                                    "from",
                                    "to",
                                    "from_id",
                                    "to_id",
                                    "from_type",
                                    "to_type",
                                    "directed",
                                ):
                                    normalized_edge[k] = v

                        result.append(normalized_edge)
            elif isinstance(edges, dict):
                # Single edge dict - normalize and wrap in list
                normalized_edge = {}
                normalized_edge["edge_type"] = edges.get(
                    "e_type", edges.get("edge_type", "")
                )
                normalized_edge["from_id"] = edges.get("from_id", "")
                normalized_edge["to_id"] = edges.get("to_id", "")

                if "from" in edges and isinstance(edges["from"], dict):
                    normalized_edge["from_id"] = edges["from"].get(
                        "id", edges["from"].get("v_id", normalized_edge["from_id"])
                    )
                if "to" in edges and isinstance(edges["to"], dict):
                    normalized_edge["to_id"] = edges["to"].get(
                        "id", edges["to"].get("v_id", normalized_edge["to_id"])
                    )

                attributes = edges.get("attributes", {})
                if attributes:
                    normalized_edge.update(attributes)
                else:
                    for k, v in edges.items():
                        if k not in (
                            "e_type",
                            "edge_type",
                            "from",
                            "to",
                            "from_id",
                            "to_id",
                        ):
                            normalized_edge[k] = v

                result = [normalized_edge]
            else:
                # Fallback for unexpected types
                result: list[dict[str, Any]] = []
                logger.debug(f"Unexpected edges type: {type(edges)}")

            # REST++ reads no edge filter: applied here, before the limit.
            if filters is not None:
                expression = parse_filter_expression(filters)
                result = [row for row in result if expression.matches(row)]

            # Apply limit if specified (client-side since REST API doesn't support it)
            if limit is not None and limit > 0:
                result = result[:limit]

            # Apply projection (client-side projection is acceptable for result formatting)
            if return_keys is not None:
                result = [
                    {k: doc.get(k) for k in return_keys if k in doc}
                    for doc in result
                    if isinstance(doc, dict)
                ]
            elif unset_keys is not None:
                result = [
                    {k: v for k, v in doc.items() if k not in unset_keys}
                    for doc in result
                    if isinstance(doc, dict)
                ]

            return result

        except Exception as e:
            logger.error(f"Error fetching edges via REST API: {e}")
            raise

    def delete_vertices(
        self,
        class_name: str,
        key_docs: list[dict[str, Any]],
        match_keys: tuple[str, ...],
        *,
        chunk_size: int = DEFAULT_DELETE_CHUNK_SIZE,
    ) -> None:
        """Remove vertices by id; TigerGraph removes their edges with them.

        The id is built from *match_keys* the way an upsert builds it.
        """
        graph_name = self._conn._require_configured_graph_name()
        for doc in deletable_docs(key_docs, match_keys):
            vertex_id = extract_id(doc, match_keys)
            if vertex_id is None:
                continue
            self._conn._call_restpp_api(
                tigergraph_vertex_endpoint(graph_name, class_name, vertex_id),
                method="DELETE",
            )

    def delete_edges(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        endpoints: list[tuple[dict[str, Any], dict[str, Any]]],
        match_keys_source: tuple[str, ...],
        match_keys_target: tuple[str, ...],
        *,
        collection_name: str | None = None,
        chunk_size: int = DEFAULT_DELETE_CHUNK_SIZE,
    ) -> None:
        """Remove the edges of one type between endpoint pairs, by vertex id."""
        if relation_name is None:
            raise ValueError(
                "A TigerGraph edge is removed by its edge type; none given"
            )
        graph_name = self._conn._require_configured_graph_name()
        for source, target in deletable_endpoints(
            endpoints, match_keys_source, match_keys_target
        ):
            source_id = extract_id(source, match_keys_source)
            target_id = extract_id(target, match_keys_target)
            if source_id is None or target_id is None:
                continue
            self._conn._call_restpp_api(
                tigergraph_edge_endpoint(
                    graph_name,
                    source_class,
                    source_id,
                    relation_name,
                    target_class,
                    target_id,
                ),
                method="DELETE",
            )

    def resolve_vertices(
        self,
        class_name: str,
        key_docs: list[dict[str, Any]],
        match_keys: tuple[str, ...],
        return_keys: tuple[str, ...],
        *,
        chunk_size: int = DEFAULT_RESOLVE_CHUNK_SIZE,
        guard: FilterExpression | None = None,
    ) -> dict[int, list[dict[str, Any]]]:
        """Resolve vertices by an arbitrary field-set using an interpreted query.

        The REST++ ``filter`` parameter is conjunction-only, so the generic
        ``fetch_docs`` path cannot express a batched ``OR`` over many keys.
        An interpreted GSQL query can, keeping the lookup to one call per chunk
        instead of one per key. A *guard* is conjoined into its ``WHERE``.
        """
        if not key_docs or not match_keys:
            return {}

        keys = distinct_keys(key_docs, match_keys)
        if not keys:
            return {}

        graph_name = self._conn._require_configured_graph_name()
        buckets: dict[tuple[Any, ...], list[dict[str, Any]]] = {}

        for chunk in batched(keys, chunk_size):
            match_filter = build_match_filter(match_keys, chunk)
            if match_filter is None:
                continue
            predicate = conjoin(FilterExpression.from_dict(match_filter), guard)
            assert predicate is not None
            gsql_query, params = interpreted_select(
                graph_name, class_name, predicate, "PRINT MATCHED;"
            )
            for entry in self._conn._run_interpreted_query(gsql_query, params):
                for item in entry.get("MATCHED", []) or []:
                    doc = self._vertex_payload_to_doc(item)
                    key = key_tuple(doc, match_keys)
                    if key is not None:
                        buckets.setdefault(key, []).append(doc)

        return index_matches_by_doc(key_docs, match_keys, buckets)

    @staticmethod
    def _vertex_payload_to_doc(item: dict[str, Any]) -> dict[str, Any]:
        """Flatten a REST++/GSQL vertex payload into a plain attribute dict."""
        doc = dict(item.get("attributes", {}) or {})
        vertex_id = item.get("v_id")
        if vertex_id is not None:
            doc.setdefault("id", vertex_id)
        return doc

    def fetch_present_documents(
        self,
        batch: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...],
        keep_keys: list[str] | tuple[str, ...] | None = None,
        flatten: bool = False,
        filters: list[Any] | dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """
        Check which documents from batch are present in the database.
        """
        try:
            present_docs: list[dict[str, Any]] = []
            keep_keys_list: list[str] | tuple[str, ...] = (
                list(keep_keys) if keep_keys is not None else []
            )
            if isinstance(keep_keys_list, tuple):
                keep_keys_list = list(keep_keys_list)

            for doc in batch:
                vertex_id = extract_id(doc, match_keys)
                if not vertex_id:
                    continue

                try:
                    vertex_data = self._conn._get_vertices_by_id(class_name, vertex_id)
                    if vertex_data and vertex_id in vertex_data:
                        # Extract requested keys
                        vertex_attrs = vertex_data[vertex_id].get("attributes", {})
                        filtered_doc: dict[str, Any] = {}

                        if keep_keys_list:
                            for key in keep_keys_list:
                                if key == "id":
                                    filtered_doc[key] = vertex_id
                                elif key in vertex_attrs:
                                    filtered_doc[key] = vertex_attrs[key]
                        else:
                            # If no keep_keys specified, return all attributes
                            filtered_doc = vertex_attrs.copy()
                            filtered_doc["id"] = vertex_id

                        present_docs.append(filtered_doc)

                except Exception:
                    # Vertex doesn't exist or error occurred
                    continue

            return present_docs

        except Exception as e:
            logger.error(f"Error fetching present documents: {e}")
            return []

    def aggregate(
        self,
        class_name: str,
        aggregation_function: AggregationType,
        discriminant: str | None = None,
        aggregated_field: str | None = None,
        filters: FilterExpression | list | dict | None = None,
    ) -> int:
        """Count the vertices of *class_name*, the one aggregation TigerGraph serves.

        An unfiltered count reads REST++; a filtered one (a guard included) runs
        as an interpreted GSQL ``SELECT ... WHERE``.

        Raises:
            ValueError: If *aggregated_field* is missing where it is required.
            NotImplementedError: For anything but an ungrouped COUNT, which would
                need an installed GSQL query.
        """
        function = check_aggregation(aggregation_function, aggregated_field)
        if function != AggregationType.COUNT or discriminant:
            raise NotImplementedError("TigerGraph aggregates only an ungrouped COUNT")
        if filters is None:
            return int(self._conn._get_vertex_count(class_name))
        graph_name = self._conn._require_configured_graph_name()
        gsql_query, params = interpreted_select(
            graph_name,
            class_name,
            parse_filter_expression(filters),
            "PRINT MATCHED.size() AS n;",
        )
        rows = self._conn._run_interpreted_query(gsql_query, params)
        return sum(int(entry.get("n", 0)) for entry in rows)

    def keep_absent_documents(
        self,
        batch: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...],
        keep_keys: list[str] | tuple[str, ...] | None = None,
        filters: list[Any] | dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """
        Return documents from batch that are NOT present in database.
        """
        present_docs = self.fetch_present_documents(
            batch=batch,
            class_name=class_name,
            match_keys=match_keys,
            keep_keys=keep_keys,
            flatten=False,
            filters=filters,
        )

        # Create a set of IDs from present documents for efficient lookup
        present_ids = set()
        for present_doc in present_docs:
            # Extract ID from present document (it should have 'id' key)
            if "id" in present_doc:
                present_ids.add(present_doc["id"])

        # Find documents that are not present
        absent_docs: list[dict[str, Any]] = []
        keep_keys_list: list[str] | tuple[str, ...] = (
            list(keep_keys) if keep_keys is not None else []
        )
        if isinstance(keep_keys_list, tuple):
            keep_keys_list = list(keep_keys_list)

        for doc in batch:
            vertex_id = extract_id(doc, match_keys)
            if not vertex_id or vertex_id not in present_ids:
                if keep_keys_list:
                    # Filter to keep only requested keys
                    filtered_doc = {k: doc.get(k) for k in keep_keys_list if k in doc}
                    absent_docs.append(filtered_doc)
                else:
                    absent_docs.append(doc)

        return absent_docs
