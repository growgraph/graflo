"""Neo4j index and constraint statements, built without a connection."""

from __future__ import annotations

from graflo.architecture.graph_types import Index
from graflo.db.cypher import cypher_name


def schema_rule_statements(
    obj_name: str, index: Index, *, is_vertex_index: bool = True
) -> tuple[str, str | None]:
    """The statements that create *index* on a label or relationship type.

    Returns:
        ``(index, constraint)``: a range index, and for a unique index with
        fields the uniqueness constraint that Neo4j backs with its own index
        (``None`` otherwise). Both are idempotent (``IF NOT EXISTS``).
    """
    fields_str = ", ".join(f"x.{cypher_name(f)}" for f in index.properties)
    index_name = cypher_name(f"{obj_name}_{'_'.join(index.properties)}")
    label = cypher_name(obj_name)
    formula = f"(x:{label})" if is_vertex_index else f"()-[x:{label}]-()"
    plain = f"CREATE INDEX {index_name} IF NOT EXISTS FOR {formula} ON ({fields_str});"
    if not (index.unique and index.properties):
        return plain, None
    req = fields_str if len(index.properties) == 1 else f"({fields_str})"
    constraint = (
        f"CREATE CONSTRAINT {index_name} IF NOT EXISTS "
        f"FOR {formula} REQUIRE {req} IS UNIQUE;"
    )
    return plain, constraint


__all__ = ["schema_rule_statements"]
