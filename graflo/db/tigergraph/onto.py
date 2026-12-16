"""TigerGraph-specific type mappings and constants.

This module provides TigerGraph-specific type mappings and constants,
separating database-specific concerns from universal types defined at
the root GraFlo level.

Universal types (PropertyType enum) are defined in graflo.architecture.vertex.
This module provides TigerGraph-specific mappings and aliases.
"""

from graflo.architecture.schema.vertex import SCALAR_PROPERTY_TYPE_VALUES, PropertyType

# Type aliases for TigerGraph
# Maps common type name variants to standard PropertyType values
# These are TigerGraph-specific mappings (e.g., "INTEGER" -> "INT" for TigerGraph)
TIGERGRAPH_TYPE_ALIASES: dict[str, str] = {
    "INTEGER": PropertyType.INT.value,
    "STR": PropertyType.STRING.value,
    "BOOLEAN": PropertyType.BOOL.value,
    "DATE": PropertyType.DATETIME.value,
    "TIME": PropertyType.DATETIME.value,
}

# Bare scalar TigerGraph types (LIST is compositional: LIST<item>, not a bare type)
VALID_TIGERGRAPH_TYPES: set[str] = set(SCALAR_PROPERTY_TYPE_VALUES)


def property_type_from_gsql(declared: str | None) -> PropertyType | None:
    """Map a GSQL DDL type token back to a ``PropertyType``.

    Returns ``None`` for anything outside the mapping -- ``MAP<..>``, ``SET<..>``
    and user-defined tuples have no graflo equivalent, and a recovered schema is
    more useful with an untyped field than with a wrong one.
    """
    if not declared:
        return None
    token = declared.strip().upper()
    if token.startswith("LIST<"):
        return PropertyType.LIST
    token = TIGERGRAPH_TYPE_ALIASES.get(token, token)
    if token in VALID_TIGERGRAPH_TYPES:
        return PropertyType(token)
    return None
