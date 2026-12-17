"""Cypher for record sync: ensure vertices, then replace what changed owners wrote.

:func:`owner_statements` turns an owner chunk into the statements one unit of
work runs, in order: replace the changed owners' properties (their hash left
unset), delete their children with every edge of theirs, delete the edges they
own, create their children, create their edges, store their hashes.
A backend runs them in one transaction, or, without one, in one batch with the
hash last, so that an owner whose batch failed half-way keeps no hash and is
rewritten by the next sync. :func:`delete_statements` does the same for owners
a tombstone deleted.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from graflo.db.cypher.bulk import create_relationships_query
from graflo.db.cypher.escape import cypher_map_key, cypher_name
from graflo.db.sync import (
    SyncChildType,
    SyncDeleteChunk,
    SyncEdgeType,
    SyncOwnerChunk,
    SyncOwnerType,
)

#: A statement and its parameters.
Statement = tuple[str, dict[str, Any]]


def _match(keys: Sequence[str], row: str) -> str:
    return (
        "{"
        + ", ".join(f"{cypher_map_key(k)}: {row}.{cypher_name(k)}" for k in keys)
        + "}"
    )


def ensure_nodes_query(label: str, match_keys: Sequence[str]) -> str:
    """Create each row's node unless its key exists; an existing node is left as is."""
    return (
        f"UNWIND $rows AS row MERGE (n:{cypher_name(label)} {_match(match_keys, 'row')}) "
        "ON CREATE SET n = row"
    )


def stored_hashes_query(label: str, match_keys: Sequence[str], hash_field: str) -> str:
    """The stored hash of each row's node, by the row's ``i``; absent nodes return nothing."""
    return (
        f"UNWIND $rows AS row MATCH (n:{cypher_name(label)} "
        f"{_match(match_keys, 'row.key')}) "
        f"RETURN row.i AS i, n.{cypher_name(hash_field)} AS h"
    )


def replace_nodes_query(label: str, match_keys: Sequence[str]) -> str:
    """Replace every property of each row's node, creating it when absent."""
    return (
        f"UNWIND $rows AS row MERGE (n:{cypher_name(label)} {_match(match_keys, 'row')}) "
        "SET n = row"
    )


def set_hash_query(label: str, match_keys: Sequence[str], hash_field: str) -> str:
    """Store each row's hash ``h`` on its node."""
    return (
        f"UNWIND $rows AS row MATCH (n:{cypher_name(label)} "
        f"{_match(match_keys, 'row.key')}) SET n.{cypher_name(hash_field)} = row.h"
    )


def strip_nodes_query(label: str, match_keys: Sequence[str]) -> str:
    """Replace every property of each row's node by the row; absent nodes stay absent."""
    return (
        f"UNWIND $rows AS row MATCH (n:{cypher_name(label)} {_match(match_keys, 'row')}) "
        "SET n = row"
    )


def delete_untouched_query(label: str, match_keys: Sequence[str]) -> str:
    """Delete each row's node unless an edge still touches it."""
    return (
        f"UNWIND $rows AS row MATCH (n:{cypher_name(label)} {_match(match_keys, 'row')}) "
        "OPTIONAL MATCH (n)-[r]-() WITH n, count(r) AS touching "
        "WHERE touching = 0 DELETE n"
    )


def delete_owned_query(edge: SyncEdgeType, owner_keys: Sequence[str]) -> str:
    """Delete the ``edge`` relationships of the owners in ``$rows``.

    A row is the owner's key map, or for an edge owned by a property, the
    owner's identity value.
    """
    source = cypher_name(edge.source_class)
    target = cypher_name(edge.target_class)
    rel = cypher_name(edge.relation_name)
    if edge.side == "source":
        pattern = f"(n:{source} {_match(owner_keys, 'row')})-[r:{rel}]->(:{target})"
    elif edge.side == "target":
        pattern = f"(:{source})-[r:{rel}]->(n:{target} {_match(owner_keys, 'row')})"
    else:
        assert edge.owner_property is not None
        prop = cypher_name(edge.owner_property)
        return (
            f"UNWIND $rows AS row MATCH (:{source})-[r:{rel}]->(:{target}) "
            f"WHERE r.{prop} = row DELETE r"
        )
    return f"UNWIND $rows AS row MATCH {pattern} DELETE r"


def delete_children_query(
    child: SyncChildType, via: SyncEdgeType, owner_keys: Sequence[str]
) -> str:
    """Delete, with all their edges, the *child* vertices linked by *via* to the owners in ``$rows``."""
    rel = cypher_name(via.relation_name)
    kid = f"(c:{cypher_name(child.class_name)})"
    if via.side == "source":
        owner = f"(n:{cypher_name(via.source_class)} {_match(owner_keys, 'row')})"
        pattern = f"{owner}-[:{rel}]->{kid}"
    else:
        owner = f"(n:{cypher_name(via.target_class)} {_match(owner_keys, 'row')})"
        pattern = f"{kid}-[:{rel}]->{owner}"
    return f"UNWIND $rows AS row MATCH {pattern} DETACH DELETE c"


def changed_owners(chunk: SyncOwnerChunk, stored: dict[int, Any]) -> list[int]:
    """Indexes of the owners whose hash differs from the stored one (*stored*: by index)."""
    return [
        i
        for i, owner in enumerate(chunk.owners)
        if stored.get(i) is None or stored[i] != owner.doc.get(chunk.hash_field)
    ]


def hash_rows(chunk: SyncOwnerChunk) -> list[dict[str, Any]]:
    """The rows :func:`stored_hashes_query` takes for every owner of *chunk*."""
    return [
        {"i": i, "key": {k: owner.doc[k] for k in chunk.match_keys}}
        for i, owner in enumerate(chunk.owners)
    ]


def owner_statements(chunk: SyncOwnerChunk, changed: Sequence[int]) -> list[Statement]:
    """The statements that rewrite the *changed* owners of *chunk*, hash last."""
    owners = [chunk.owners[i] for i in changed]
    if not owners:
        return []
    keys = chunk.match_keys
    label = chunk.class_name
    statements: list[Statement] = [
        (
            replace_nodes_query(label, keys),
            {
                "rows": [
                    {k: v for k, v in o.doc.items() if k != chunk.hash_field}
                    for o in owners
                ]
            },
        )
    ]
    key_rows = [{k: o.doc[k] for k in keys} for o in owners]
    statements += _delete_children(chunk, key_rows)
    for index, child in enumerate(chunk.child_types):
        docs = [doc for o in owners for doc in o.children[index]]
        if docs:
            statements.append(
                (
                    replace_nodes_query(child.class_name, child.match_keys),
                    {"rows": docs},
                )
            )
    for index, edge in enumerate(chunk.edge_types):
        statements += _delete_owned(chunk, edge, key_rows)
        created = [list(row) for o in owners for row in o.edges[index]]
        if created:
            statements.append(
                (
                    create_relationships_query(
                        edge.source_class,
                        edge.target_class,
                        edge.relation_name,
                        edge.match_keys_source,
                        edge.match_keys_target,
                    ),
                    {"rows": created},
                )
            )
    statements.append(
        (
            set_hash_query(label, keys, chunk.hash_field),
            {
                "rows": [
                    {"key": row, "h": o.doc[chunk.hash_field]}
                    for row, o in zip(key_rows, owners)
                ]
            },
        )
    )
    return statements


def delete_statements(chunk: SyncDeleteChunk) -> list[Statement]:
    """The statements that delete the owners of *chunk* and what they own.

    Children and owned edges go first; then each owner keeps only its key and
    the hash of a key-only owner, and those no edge touches any more are
    deleted.
    """
    if not chunk.owners:
        return []
    keys = chunk.match_keys
    rows = [{k: owner[k] for k in keys} for owner in chunk.owners]
    statements = _delete_children(chunk, rows)
    for edge in chunk.edge_types:
        statements += _delete_owned(chunk, edge, rows)
    statements.append(
        (strip_nodes_query(chunk.class_name, keys), {"rows": chunk.owners})
    )
    statements.append((delete_untouched_query(chunk.class_name, keys), {"rows": rows}))
    return statements


def _delete_children(
    chunk: SyncOwnerType, key_rows: list[dict[str, Any]]
) -> list[Statement]:
    return [
        (
            delete_children_query(child, chunk.edge_types[child.via], chunk.match_keys),
            {"rows": key_rows},
        )
        for child in chunk.child_types
    ]


def _delete_owned(
    chunk: SyncOwnerType, edge: SyncEdgeType, key_rows: list[dict[str, Any]]
) -> list[Statement]:
    """Delete the *edge* relationships of the owners; edges through a child went with it."""
    if edge.with_children:
        return []
    keys = chunk.match_keys
    rows: list[Any] = (
        [row[keys[0]] for row in key_rows] if edge.side == "property" else key_rows
    )
    return [(delete_owned_query(edge, keys), {"rows": rows})]
