"""Read every node of a label, or every relationship between two labels, whatever their keys."""

from __future__ import annotations

import re
from collections.abc import Iterable

from graflo.db.cypher.escape import cypher_name

#: A ``RETURN``, or a quoted name or string, which may contain one.
_RETURN_OR_QUOTED = re.compile(
    r"""`[^`]*`|'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|\bRETURN\b"""
)


def one_row_query(query: str, columns: Iterable[str]) -> str:
    """*query* with its rows gathered, in order, in the list ``rows`` of a single row.

    For a server that cuts a result to a number of rows. *columns* are the
    names the query returns, as Cypher; each row becomes a list of them.
    """
    start, end = [
        m.span() for m in _RETURN_OR_QUOTED.finditer(query) if m[0] == "RETURN"
    ][-1]
    return (
        f"{query[:start]}WITH{query[end:].rstrip()} "
        f"RETURN collect([{', '.join(columns)}]) AS rows"
    )


def all_relationships_query(
    source_label: str,
    target_label: str,
    relation: str | None,
    *,
    limit: int | None = None,
) -> str:
    """Every ``relation`` relationship from a ``source_label`` to a ``target_label`` node.

    Returns the source node, the target node and the relationship, in that
    order, as entities; with no *relation*, relationships of every type.
    """
    rel = f":{cypher_name(relation)}" if relation else ""
    query = (
        f"MATCH (source:{cypher_name(source_label)})-[r{rel}]->"
        f"(target:{cypher_name(target_label)}) RETURN source, target, r"
    )
    return query if limit is None else f"{query} LIMIT {int(limit)}"


def relation_types_query(source_label: str, target_label: str) -> str:
    """The relationship types from a ``source_label`` to a ``target_label`` node, as ``relation``."""
    return (
        f"MATCH (:{cypher_name(source_label)})-[r]->(:{cypher_name(target_label)}) "
        "RETURN DISTINCT type(r) AS relation"
    )


def nodes_page_query(label: str, *, properties: bool = False) -> str:
    """One page of ``label`` nodes from ``$from`` on, by internal id.

    Parameters ``$from`` (the first id to read: ``0`` to start, then the last
    ``gid`` read plus one) and ``$page``. Returns ``gid`` and the node ``n``
    (its property map with *properties*). For backends whose internal ids are
    non-negative integers; the bound is never negative because FalkorDB
    compares ids as unsigned.
    """
    node = "properties(n)" if properties else "n"
    return (
        f"MATCH (n:{cypher_name(label)}) WHERE id(n) >= $from "
        f"RETURN id(n) AS gid, {node} AS n ORDER BY gid LIMIT $page"
    )


def relationships_page_query(
    source_label: str,
    target_label: str,
    relation: str | None,
    *,
    properties: bool = False,
) -> str:
    """One page of relationships from ``$from`` on, by internal id.

    As :func:`all_relationships_query`, with ``gid`` first: ``gid``,
    ``source``, ``target``, ``r`` (property maps with *properties*).
    """
    rel = f":{cypher_name(relation)}" if relation else ""
    if properties:
        out = "properties(source) AS source, properties(target) AS target, properties(r) AS r"
    else:
        out = "source, target, r"
    return (
        f"MATCH (source:{cypher_name(source_label)})-[r{rel}]->"
        f"(target:{cypher_name(target_label)}) WHERE id(r) >= $from "
        f"RETURN id(r) AS gid, {out} ORDER BY gid LIMIT $page"
    )
