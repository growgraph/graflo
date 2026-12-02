"""Graph tables: a graph kept as versioned, typed Parquet tables plus a manifest.

This package holds the driver-free contract: the store layout, the
``store.yaml`` and ``snapshot.yaml`` models, the column contract and its keys,
and the column types. Writing and reading the tables lives in ``graflo.hq``.
"""

from graflo.architecture.tables.contract import (
    NEUTRAL_FLAVOR,
    Column,
    EdgeTableContract,
    ReservedFieldError,
    TablesContract,
    VertexTableContract,
    pin_types,
    row_hash,
    tables_contract,
)
from graflo.architecture.tables.layout import TablesLayout, new_snapshot_id
from graflo.architecture.tables.manifest import (
    FORMAT,
    EdgeTable,
    SnapshotManifest,
    StoreManifest,
    TableFile,
    VertexTable,
)
from graflo.architecture.tables.types import (
    ColumnTypeConflict,
    ScalarType,
    column_type,
    infer_column_type,
)

__all__ = [
    "FORMAT",
    "NEUTRAL_FLAVOR",
    "Column",
    "ColumnTypeConflict",
    "EdgeTable",
    "EdgeTableContract",
    "ReservedFieldError",
    "ScalarType",
    "SnapshotManifest",
    "StoreManifest",
    "TableFile",
    "TablesContract",
    "TablesLayout",
    "VertexTable",
    "VertexTableContract",
    "column_type",
    "infer_column_type",
    "new_snapshot_id",
    "pin_types",
    "row_hash",
    "tables_contract",
]
