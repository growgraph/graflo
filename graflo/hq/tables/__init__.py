"""Graph tables: a graph kept as versioned Parquet tables (run-time half).

The driver-free contract (layout, ``snapshot.yaml`` models, column types) is
:mod:`graflo.architecture.tables`; this package writes and reads stores with
DuckDB, from the ``bulk`` extra.
"""
