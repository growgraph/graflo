"""Core ontology and base classes for graph database operations.

This module provides the fundamental data structures and base classes used throughout
the graph database system. It includes base classes for enums and
database-specific configurations.

Key Components:
    - BaseEnum: Base class for string-based enumerations with flexible membership testing
    - ExpressionFlavor: Enum for expression language types
    - AggregationType: Enum for supported aggregation operations

Example:
    >>> class MyEnum(BaseEnum):
    ...     VALUE1 = "value1"
    ...     VALUE2 = "value2"
    >>> "value1" in MyEnum  # True
    >>> "invalid" in MyEnum  # False
"""

from enum import EnumMeta, StrEnum
from typing import Literal, TypeAlias


class MetaEnum(EnumMeta):
    """Metaclass for flexible enumeration membership testing.

    This metaclass allows checking if a value is a valid member of an enum
    using the `in` operator, even if the value hasn't been instantiated as
    an enum member.

    Example:
        >>> class MyEnum(BaseEnum):
        ...     VALUE = "value"
        >>> "value" in MyEnum  # True
        >>> "invalid" in MyEnum  # False
    """

    def __contains__(self, value: object) -> bool:
        """Check if an item is a valid member of the enum.

        Args:
            value: Value to check for membership

        Returns:
            bool: True if the item is a valid enum member, False otherwise
        """
        if isinstance(value, self):
            return True
        try:
            self(value)
            return True
        except ValueError:
            return False


class BaseEnum(StrEnum, metaclass=MetaEnum):
    """Base class for string-based enumerations.

    This class provides a foundation for string-based enums with flexible
    membership testing through the MetaEnum metaclass.
    """

    def __str__(self) -> str:
        """Return the enum value as string for proper serialization."""
        return self.value

    def __repr__(self) -> str:
        """Return the enum value as string for proper serialization."""
        return self.value


# Register custom YAML representer for BaseEnum to serialize as string values
def _register_yaml_representer():
    """Register YAML representer for BaseEnum and all its subclasses to serialize as string values."""
    try:
        import yaml

        def base_enum_representer(dumper, data):
            """Custom YAML representer for BaseEnum - serializes as string value."""
            return dumper.represent_scalar("tag:yaml.org,2002:str", str(data.value))

        # Register for BaseEnum and use multi_representer for all subclasses
        yaml.add_representer(BaseEnum, base_enum_representer)
        yaml.add_multi_representer(BaseEnum, base_enum_representer)
    except ImportError:
        # yaml not available, skip registration
        pass


# Register the representer at module import time (after BaseEnum is defined)
_register_yaml_representer()


class ExpressionFlavor(BaseEnum):
    """Supported expression language types for filter/query rendering.

    Uses the actual query language names: AQL (ArangoDB), CYPHER (Neo4j,
    FalkorDB, Memgraph), NGQL (NebulaGraph 3.x), GSQL (TigerGraph),
    SQL for WHERE clauses, PYTHON for in-memory evaluation.

    Attributes:
        AQL: ArangoDB AQL expressions
        CYPHER: OpenCypher expressions (Neo4j, FalkorDB, Memgraph, NebulaGraph 5.x)
        NGQL: NebulaGraph nGQL expressions (v3.x: dot-access, == equality)
        GSQL: TigerGraph GSQL expressions (including REST++ filter format)
        SQL: SQL WHERE clause fragments (column names, single-quoted values)
        PYTHON: Python expression evaluation
    """

    AQL = "aql"
    CYPHER = "cypher"
    NGQL = "ngql"
    GSQL = "gsql"
    SQL = "sql"
    PYTHON = "python"


class AggregationType(BaseEnum):
    """Supported aggregation operations.

    This enum defines the supported aggregation operations for data analysis.

    Attributes:
        COUNT: Count operation
        MAX: Maximum value
        MIN: Minimum value
        AVERAGE: Average value
        SORTED_UNIQUE: Sorted unique values
    """

    COUNT = "COUNT"
    MAX = "MAX"
    MIN = "MIN"
    AVERAGE = "AVERAGE"
    SORTED_UNIQUE = "SORTED_UNIQUE"


class DBType(StrEnum, metaclass=MetaEnum):
    """The target database.

    Includes both graph databases and source databases (SQL, NoSQL, etc.).
    """

    # Graph databases
    ARANGO = "arango"
    NEO4J = "neo4j"
    TIGERGRAPH = "tigergraph"
    FALKORDB = "falkordb"
    MEMGRAPH = "memgraph"
    NEBULA = "nebula"
    GRAFEO = "grafeo"
    HYDRADB = "hydradb"
    GRAPH_TABLES = "graph_tables"

    # Source databases (SQL, NoSQL, RDF)
    POSTGRES = "postgres"
    MYSQL = "mysql"
    MONGODB = "mongodb"
    SQLITE = "sqlite"
    SPARQL = "sparql"
    GRAPHDB = "graphdb"


# Mapping from graph DB type to expression flavor for filter rendering.
# Used by Connection subclasses so filters are rendered in the correct language.
DB_TYPE_TO_EXPRESSION_FLAVOR: dict[DBType, ExpressionFlavor] = {
    DBType.ARANGO: ExpressionFlavor.AQL,
    DBType.NEO4J: ExpressionFlavor.CYPHER,
    DBType.FALKORDB: ExpressionFlavor.CYPHER,
    DBType.MEMGRAPH: ExpressionFlavor.CYPHER,
    DBType.NEBULA: ExpressionFlavor.NGQL,
    DBType.TIGERGRAPH: ExpressionFlavor.GSQL,
    DBType.GRAFEO: ExpressionFlavor.CYPHER,
    DBType.HYDRADB: ExpressionFlavor.CYPHER,
    DBType.GRAPH_TABLES: ExpressionFlavor.AQL,
}


#: How endpoint resolution reacts when a secondary identity matches more than
#: one vertex. Secondary identities are only *softly* unique — no database
#: constraint enforces them — so ambiguity is a data property, not an error, and
#: the ingestion model decides what it means.
#:
#: * ``all``   — attach the edge to every match (default; never discards data)
#: * ``first`` — attach to one match only
#: * ``skip``  — write no edge for that row and count it
#: * ``error`` — raise, aborting the batch
EndpointAmbiguityPolicy: TypeAlias = Literal["all", "first", "skip", "error"]

#: Applied when an edge step leaves ``on_ambiguous`` unset.
DEFAULT_ENDPOINT_AMBIGUITY: EndpointAmbiguityPolicy = "all"

#: Selector for the primary identity; the default for every edge endpoint.
PRIMARY_IDENTITY_SELECTOR = "identity"

#: Selector shorthand for "the one declared secondary identity".
SECONDARY_IDENTITY_SUGAR = "secondary"
