"""Graph tables: a graph kept as versioned, typed Parquet tables plus a manifest.

This package holds the driver-free contract: the store layout, the
``store.yaml``, ``snapshot.yaml``, watermark and diff models, the column contract and its keys,
and the column types. Writing and reading the tables lives in ``graflo.hq``.
"""

from graflo.architecture.tables.contract import (
    NEUTRAL_FLAVOR,
    Column,
    EdgeTableContract,
    ReservedPropertyError,
    TableDifference,
    TablesContract,
    VertexTableContract,
    contract_differences,
    pin_types,
    row_hash,
    tables_contract,
)
from graflo.architecture.tables.layout import TablesLayout, new_snapshot_id
from graflo.architecture.tables.manifest import (
    FORMAT,
    CatalogEntry,
    EdgeTable,
    SnapshotManifest,
    StoreManifest,
    TableChanges,
    TableFile,
    TargetIdentity,
    TargetWatermark,
    VersionDiff,
    VertexTable,
)
from graflo.architecture.tables.types import (
    ColumnTypeConflict,
    ScalarType,
    column_type,
    infer_column_type,
)
from graflo.architecture.tables.version import OtherTablesError, VersionSchema

__all__ = [
    "FORMAT",
    "NEUTRAL_FLAVOR",
    "CatalogEntry",
    "Column",
    "ColumnTypeConflict",
    "EdgeTable",
    "EdgeTableContract",
    "OtherTablesError",
    "ReservedPropertyError",
    "ScalarType",
    "SnapshotManifest",
    "StoreManifest",
    "TableChanges",
    "TableDifference",
    "TableFile",
    "TablesContract",
    "TablesLayout",
    "TargetIdentity",
    "TargetWatermark",
    "VersionDiff",
    "VersionSchema",
    "VertexTable",
    "VertexTableContract",
    "column_type",
    "contract_differences",
    "infer_column_type",
    "new_snapshot_id",
    "pin_types",
    "row_hash",
    "tables_contract",
]
