"""Shared Cypher query fragments (no drivers; safe string builders only)."""

from graflo.db.cypher.direction import cypher_rel_pattern
from graflo.db.cypher.endpoints import (
    cypher_key_equals,
    cypher_key_value,
    cypher_keyed_node,
)
from graflo.db.cypher.escape import (
    cypher_map_key,
    cypher_name,
    cypher_names,
    cypher_string_literal,
)
from graflo.db.cypher.rel_merge import (
    ROW_INDEX,
    indexed_rows,
    partition_by_absent_merge_props,
    rel_absent_upsert_clause,
    rel_merge_props_map_from_row_index,
    rel_merge_props_map_from_row_props,
    rel_union_rows,
    rel_upsert_clause,
)
from graflo.db.cypher.traversal import cypher_neighbors_query

__all__ = [
    "ROW_INDEX",
    "cypher_key_equals",
    "cypher_key_value",
    "cypher_keyed_node",
    "cypher_map_key",
    "cypher_name",
    "cypher_names",
    "cypher_neighbors_query",
    "cypher_rel_pattern",
    "cypher_string_literal",
    "indexed_rows",
    "partition_by_absent_merge_props",
    "rel_absent_upsert_clause",
    "rel_merge_props_map_from_row_index",
    "rel_merge_props_map_from_row_props",
    "rel_union_rows",
    "rel_upsert_clause",
]
