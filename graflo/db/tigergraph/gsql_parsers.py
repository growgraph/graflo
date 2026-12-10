"""Pure parsers for TigerGraph GSQL and REST catalog output."""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass
from typing import Any

LS_INSTALLED_QUERY_PATTERN = re.compile(
    r"^\s*-\s*([A-Za-z_][A-Za-z0-9_]*)\s*\([^)]*\)\s*\(installed",
    re.IGNORECASE,
)
SHOW_QUERY_CREATE_PATTERN = re.compile(
    r"CREATE\s+QUERY\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(",
    re.IGNORECASE,
)
SHOW_QUERY_INSTALLED_MARKER = re.compile(r"#\s*installed", re.IGNORECASE)


def rest_response_is_error(result: dict[str, Any] | list[dict]) -> bool:
    return isinstance(result, dict) and result.get("error") is True


def rest_error_suggests_auth_or_gateway(result: dict[str, Any]) -> bool:
    message = str(result.get("message", "")).lower()
    return any(
        token in message
        for token in (
            "403",
            "401",
            "502",
            "forbidden",
            "bad gateway",
            "unauthorized",
        )
    )


def gsql_result_has_error(result: str) -> bool:
    """Return True when a GSQL response text signals a semantic/runtime failure."""
    lowered = result.lower()
    return (
        "semantic check fails" in lowered
        or "failed to" in lowered
        or "parse error" in lowered
        or "syntax error" in lowered
        or "could not be" in lowered
        or "error:" in lowered
        or "error :" in lowered
        or "does not exist" in lowered
        or "doesn't exist" in lowered
        or "currently not using any graphs" in lowered
    )


def is_missing_query_endpoint_error(result: dict[str, Any]) -> bool:
    """Return True when REST++ reports an installed query endpoint is missing."""
    message = str(result.get("message", "")).lower()
    details = str(result.get("details", "")).lower()
    return (
        "endpoint is not found" in message
        or "endpoint is not found" in details
        or "no such endpoint" in message
        or "no such endpoint" in details
    )


def is_not_found_error(error: Exception | str) -> bool:
    """Return True if the error indicates that an object doesn't exist."""
    err_str = str(error).lower()
    return "does not exist" in err_str or "not found" in err_str


def parse_show_output(result_str: str, prefix: str) -> list[str]:
    """Parse SHOW * output to extract type names."""
    names: list[str] = []
    pattern = rf"(?:^|\s)-?\s*{re.escape(prefix)}\s+(\w+)\s*\("

    for line in result_str.split("\n"):
        line = line.strip()
        if not line:
            continue
        match = re.search(pattern, line, re.IGNORECASE)
        if match:
            name = match.group(1)
            if name and name not in names:
                names.append(name)

    return names


def parse_show_vertex_output(result_str: str) -> list[str]:
    """Parse SHOW VERTEX * output to extract vertex type names."""
    return parse_show_output(result_str, "VERTEX")


_JOB_PATTERN = re.compile(
    r"^\s*-?\s*(?:CREATE\s+)?(?:\w+\s+)?JOB\s+(\w+)", re.IGNORECASE
)


def parse_show_job_output(result_str: str) -> list[str]:
    """Job names in ``SHOW JOB *`` output, loading jobs included.

    A loading job is listed as its statement, ``- CREATE LOADING JOB j FOR GRAPH
    g {``; other jobs as ``- JOB j (…)``.
    """
    names: list[str] = []
    for line in result_str.splitlines():
        match = _JOB_PATTERN.match(line)
        if match and match.group(1) not in names:
            names.append(match.group(1))
    return names


def parse_show_graph_output(result_str: str) -> list[str]:
    """Parse SHOW GRAPH * output to extract graph names."""
    names: list[str] = []
    graph_pattern = re.compile(
        r"(?:^|\s)-?\s*GRAPH\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?:\(|$)",
        re.IGNORECASE,
    )
    for line in result_str.split("\n"):
        line = line.strip()
        if not line:
            continue
        match = graph_pattern.search(line)
        if not match:
            continue
        graph_name = match.group(1)
        if graph_name not in names:
            names.append(graph_name)
    return names


def parse_show_edge_output(result_str: str) -> list[tuple[str, bool]]:
    """Parse SHOW EDGE * output to extract edge type names and direction."""
    edge_types: list[tuple[str, bool]] = []
    directed_pattern = r"(?:^|\s)-?\s*DIRECTED\s+EDGE\s+(\w+)\s*\("
    undirected_pattern = r"(?:^|\s)-?\s*UNDIRECTED\s+EDGE\s+(\w+)\s*\("

    for line in result_str.split("\n"):
        line = line.strip()
        if not line:
            continue

        match = re.search(directed_pattern, line, re.IGNORECASE)
        if match:
            edge_name = match.group(1)
            if edge_name:
                edge_types.append((edge_name, True))
            continue

        match = re.search(undirected_pattern, line, re.IGNORECASE)
        if match:
            edge_name = match.group(1)
            if edge_name:
                edge_types.append((edge_name, False))

    return edge_types


def parse_show_edge_output_with_vertices(
    output: str,
) -> dict[str, list[tuple[str, str]]]:
    """Parse SHOW EDGE * output (compact TigerGraph format)."""
    edge_map: dict[str, list[tuple[str, str]]] = defaultdict(list)

    edge_line_pattern = re.compile(
        r"-\s+(?:DIRECTED|UNDIRECTED)\s+EDGE\s+(\w+)\(([^)]+)\)"
    )
    from_to_pattern = re.compile(r"FROM\s+(\w+)\s*,\s*TO\s+(\w+)")

    for line in output.splitlines():
        line = line.strip()
        if not line.startswith("-"):
            continue

        edge_match = edge_line_pattern.search(line)
        if not edge_match:
            continue

        edge_name = edge_match.group(1)
        endpoints_blob = edge_match.group(2)

        for endpoint in endpoints_blob.split("|"):
            ft_match = from_to_pattern.search(endpoint)
            if ft_match:
                source, target = ft_match.groups()
                edge_map[edge_name].append((source, target))

    return dict(edge_map)


# ---------------------------------------------------------------------------
# Full DDL recovery
#
# The parsers above answer "which types exist"; these answer "what do they look
# like". TigerGraph is the one backend with a real DDL catalogue, so its schema
# can be recovered exactly -- attribute names, declared types, endpoint pairs and
# the DIRECTED/UNDIRECTED keyword -- with no sampling and no guessing.
# ---------------------------------------------------------------------------

#: `- VERTEX person(PRIMARY_ID id STRING, name STRING) WITH STATS="..."`
#: MULTILINE matters: a declaration without a trailing `WITH` clause -- which is
#: every edge and some vertices -- ends at the end of its *line*, and without the
#: flag `$` only matches the end of the whole `SHOW` output, so exactly one
#: declaration per response would parse.
VERTEX_DDL_PATTERN = re.compile(
    r"-\s*VERTEX\s+(\w+)\s*\((.*?)\)\s*(?:WITH\b|$)",
    re.IGNORECASE | re.MULTILINE,
)

#: `- DIRECTED EDGE knows(FROM person, TO person, since STRING)`, optionally
#: followed by `WITH REVERSE_EDGE="known_by"` -- the one trailing clause that is
#: part of the model rather than storage detail, so it is captured.
EDGE_DDL_PATTERN = re.compile(
    r"-\s*(DIRECTED|UNDIRECTED)\s+EDGE\s+(\w+)\s*\((.*?)\)\s*"
    r"(?:WITH\s+REVERSE_EDGE\s*=\s*\"(\w+)\"|WITH\b|$)",
    re.IGNORECASE | re.MULTILINE,
)


@dataclass(frozen=True)
class GsqlAttribute:
    """One attribute of a GSQL vertex or edge type."""

    name: str
    #: Raw GSQL type token, uppercased -- e.g. ``STRING``, ``INT``, ``LIST<INT>``.
    #: Left raw so mapping to a ``PropertyType`` stays out of this pure parser.
    declared_type: str


@dataclass(frozen=True)
class GsqlVertexDdl:
    """A recovered ``CREATE VERTEX`` declaration."""

    name: str
    primary_id: str | None
    attributes: list[GsqlAttribute]


@dataclass(frozen=True)
class GsqlEdgeDdl:
    """A recovered ``CREATE ... EDGE`` declaration.

    ``endpoints`` holds every ``FROM x, TO y`` pair, since a single GSQL edge
    type may declare several separated by ``|``.
    """

    name: str
    directed: bool
    endpoints: list[tuple[str, str]]
    attributes: list[GsqlAttribute]
    #: The paired type the database maintains (``WITH REVERSE_EDGE="..."``), if
    #: any. The reverse type is itself listed as an edge type naming this one
    #: back, so a pair appears as two declarations pointing at each other.
    reverse_edge: str | None = None


def split_ddl_terms(body: str) -> list[str]:
    """Split a DDL parameter list on top-level commas and pipes.

    Depth-aware because a compound type spells its arguments with commas of its
    own -- ``MAP<INT, STRING>`` is one term, not two. ``|`` separates the endpoint
    clauses of a multi-endpoint edge (``FROM a, TO b | FROM c, TO d``) and is
    treated the same way, so every pair is recovered rather than just the first.
    """
    terms: list[str] = []
    depth = 0
    current: list[str] = []
    for char in body:
        if char in "<([":
            depth += 1
        elif char in ">)]":
            depth -= 1
        if char in ",|" and depth == 0:
            terms.append("".join(current).strip())
            current = []
            continue
        current.append(char)
    tail = "".join(current).strip()
    if tail:
        terms.append(tail)
    return [t for t in terms if t]


def _parse_ddl_body(
    body: str,
) -> tuple[str | None, list[tuple[str, str]], list[GsqlAttribute]]:
    """Split a DDL body into its primary id, endpoint pairs and attributes."""
    primary_id: str | None = None
    froms: list[str] = []
    tos: list[str] = []
    attributes: list[GsqlAttribute] = []
    for term in split_ddl_terms(body):
        tokens = term.split()
        if not tokens:
            continue
        head = tokens[0].upper()
        if head == "PRIMARY_ID" and len(tokens) >= 3:
            primary_id = tokens[1]
            attributes.append(GsqlAttribute(tokens[1], tokens[2].upper()))
        elif head == "FROM" and len(tokens) >= 2:
            froms.append(tokens[1])
        elif head == "TO" and len(tokens) >= 2:
            tos.append(tokens[1])
        elif len(tokens) >= 2:
            # `name STRING COMPRESS` / `name STRING DEFAULT "x"` -- the type is
            # the second token; the rest is storage or default detail graflo
            # does not model.
            attributes.append(GsqlAttribute(tokens[0], tokens[1].upper()))
    return primary_id, list(zip(froms, tos)), attributes


def parse_show_vertex_ddl(result_str: str) -> list[GsqlVertexDdl]:
    """Recover full ``VERTEX`` declarations from ``SHOW VERTEX *`` output."""
    vertices: list[GsqlVertexDdl] = []
    for match in VERTEX_DDL_PATTERN.finditer(result_str):
        name, body = match.group(1), match.group(2)
        primary_id, _, attributes = _parse_ddl_body(body)
        vertices.append(GsqlVertexDdl(name, primary_id, attributes))
    return vertices


def parse_show_edge_ddl(result_str: str) -> list[GsqlEdgeDdl]:
    """Recover full ``EDGE`` declarations from ``SHOW EDGE *`` output.

    The ``UNDIRECTED`` keyword is the point: it is the only place any backend
    *states* an edge is undirected, so it is the only place ``Edge.directed``
    can be recovered rather than assumed.
    """
    edges: list[GsqlEdgeDdl] = []
    for match in EDGE_DDL_PATTERN.finditer(result_str):
        keyword, name, body = match.group(1), match.group(2), match.group(3)
        _, endpoints, attributes = _parse_ddl_body(body)
        edges.append(
            GsqlEdgeDdl(
                name=name,
                directed=keyword.upper() == "DIRECTED",
                endpoints=endpoints,
                attributes=attributes,
                reverse_edge=match.group(4),
            )
        )
    return edges


def forward_edge_ddl(edges: list[GsqlEdgeDdl]) -> list[GsqlEdgeDdl]:
    """*edges* without the reverse types the database maintains for others.

    A ``WITH REVERSE_EDGE`` pair is listed as two edge types naming each other,
    and nothing in the listing says which one was authored. The one listed first
    is taken as the forward type, and the type it names as its reverse is
    dropped: it is derived, stores nothing of its own, and recovering it as a
    second logical edge would describe one fact twice.
    """
    maintained: set[str] = set()
    forward: list[GsqlEdgeDdl] = []
    for ddl in edges:
        if ddl.name in maintained:
            continue
        if ddl.reverse_edge is not None:
            maintained.add(ddl.reverse_edge)
        forward.append(ddl)
    return forward


def parse_installed_queries_from_ls(result_str: str) -> list[str]:
    """Parse ``ls`` output lines like ``- my_query() (installed v2)``."""
    queries: list[str] = []
    for line in result_str.split("\n"):
        match = LS_INSTALLED_QUERY_PATTERN.search(line.strip())
        if not match:
            continue
        query_name = match.group(1)
        if query_name not in queries:
            queries.append(query_name)
    return queries


def parse_installed_queries_from_show_query(result_str: str) -> list[str]:
    """Parse ``SHOW QUERY *`` output, keeping only blocks marked ``# installed``."""
    queries: list[str] = []
    pending_installed = False
    for line in result_str.split("\n"):
        stripped = line.strip()
        if not stripped:
            continue
        if SHOW_QUERY_INSTALLED_MARKER.search(stripped):
            pending_installed = True
            continue
        create_match = SHOW_QUERY_CREATE_PATTERN.search(stripped)
        if create_match:
            if pending_installed:
                query_name = create_match.group(1)
                if query_name not in queries:
                    queries.append(query_name)
            pending_installed = False
    return queries


def parse_installed_queries_from_rest_endpoints(
    result: dict[str, Any] | list[dict],
    graph_name: str,
) -> list[str]:
    """Extract installed query names from ``GET /endpoints/{graph}?dynamic=true``."""
    if not isinstance(result, dict) or rest_response_is_error(result):
        return []

    queries: list[str] = []
    query_prefix = f"/query/{graph_name}/"
    for endpoint_path in result:
        if query_prefix not in endpoint_path:
            continue
        idx = endpoint_path.find(query_prefix)
        if idx < 0:
            continue
        query_part = endpoint_path[idx + len(query_prefix) :]
        query_name = query_part.split()[0] if query_part else ""
        query_name = query_name.rstrip("/").strip()
        if query_name and query_name not in queries:
            queries.append(query_name)
    return queries


def parse_restpp_response(response: dict | list, is_edge: bool = False) -> list[dict]:
    """Parse REST++ API response into list of documents."""
    result: list[dict] = []
    if isinstance(response, dict):
        if "results" in response:
            for data in response["results"]:
                if is_edge:
                    edge_type = data.get("e_type", "")
                    from_id = data.get("from_id", data.get("from", ""))
                    to_id = data.get("to_id", data.get("to", ""))
                    attributes = data.get("attributes", {})
                    doc = {
                        **attributes,
                        "edge_type": edge_type,
                        "from_id": from_id,
                        "to_id": to_id,
                    }
                else:
                    vertex_id = data.get("v_id", data.get("id"))
                    attributes = data.get("attributes", {})
                    doc = {**attributes, "id": vertex_id}
                result.append(doc)
    elif isinstance(response, list):
        for data in response:
            if isinstance(data, dict):
                if is_edge:
                    edge_type = data.get("e_type", "")
                    from_id = data.get("from_id", data.get("from", ""))
                    to_id = data.get("to_id", data.get("to", ""))
                    attributes = data.get("attributes", data)
                    doc = {
                        **attributes,
                        "edge_type": edge_type,
                        "from_id": from_id,
                        "to_id": to_id,
                    }
                else:
                    vertex_id = data.get("v_id", data.get("id"))
                    attributes = data.get("attributes", data)
                    doc = {**attributes, "id": vertex_id}
                result.append(doc)
    return result
