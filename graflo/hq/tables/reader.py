"""Read a version's tables as columns: :class:`VersionReader`.

A table comes back as a DuckDB relation, which reads only the columns asked for
and only when its rows are: join it, aggregate it, or fetch it as arrays,
without a Python object per row.
"""

from __future__ import annotations

from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Self

from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.tables.contract import (
    EdgeTableContract,
    TablesContract,
    VertexTableContract,
)
from graflo.architecture.tables.layout import edge_table_name, vertex_table_name
from graflo.architecture.tables.manifest import TableEntry, TableFile
from graflo.architecture.tables.types import ScalarType
from graflo.hq.tables.read import parquet_source, project_columns
from graflo.hq.tables.store import TablesStore

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection, DuckDBPyRelation


class VersionReader:
    """The tables of version *snapshot_id* of *store*, each a DuckDB relation.

    Use it in a ``with`` block: its relations share :attr:`connection`, so they
    join each other, and end with the block. A table is named by its vertex
    type or by its edge, ``(source, target, relation)``.

    Raises:
        FileNotFoundError: No such version is live.
    """

    def __init__(self, store: TablesStore, snapshot_id: str) -> None:
        self.snapshot = store.snapshot(snapshot_id)
        self._store = store
        self._connection: DuckDBPyConnection | None = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    @property
    def connection(self) -> DuckDBPyConnection:
        """The reader's own DuckDB database, opened when first used."""
        if self._connection is None:
            self._connection = self._store.database()
        return self._connection

    @cached_property
    def _contract(self) -> TablesContract:
        return self._store.version_schema(self.snapshot.id).contract

    def files(self, of: str | EdgeId) -> list[TableFile]:
        """The Parquet parts that hold the rows of *of*; none when it has no rows.

        A table whose parts have the same ``sha256`` in two versions holds the
        same rows in both; a run that writes the same rows again gives them
        another ``path``.

        Raises:
            ValueError: The version's schema declares no *of*.
        """
        entry = self._entry(of)
        if entry is None:
            self._declared(of)
            return []
        return list(entry.files)

    def table(
        self, of: str | EdgeId, columns: Sequence[str] | None = None
    ) -> DuckDBPyRelation:
        """The table of *of*: *columns*, in that order, or every column.

        A declared type no run wrote is an empty table, and a declared property
        no row holds is null. An edge whose relation is read from the data has
        a table per relation.

        Raises:
            ValueError: The version's schema declares no *of*, or the table has
                no such column.
        """
        entry = self._entry(of)
        held = {} if entry is None else entry.columns
        # A column no row has typed holds only nulls.
        types = {
            c.name: c.type or held.get(c.name) or ScalarType.STRING.value
            for c in self._declared(of).columns
        }
        chosen = list(types) if columns is None else list(columns)
        if unknown := [c for c in chosen if c not in types]:
            raise ValueError(
                f"the table of {of!r} has no column {', '.join(map(repr, unknown))}; "
                f"it has {', '.join(types)}"
            )
        select = project_columns(held, {c: types[c] for c in chosen}, "t")
        if entry is None or not entry.files:
            return self.connection.sql(f"SELECT {select} FROM (SELECT 1) t WHERE false")
        source = parquet_source(self._store, entry.files)
        return self.connection.sql(f"SELECT {select} FROM {source} t")

    def _entry(self, of: str | EdgeId) -> TableEntry | None:
        if isinstance(of, str):
            return self.snapshot.vertices.get(vertex_table_name(of))
        return self.snapshot.edges.get(edge_table_name(of))

    def _declared(self, of: str | EdgeId) -> VertexTableContract | EdgeTableContract:
        try:
            if isinstance(of, str):
                return self._contract.vertices[vertex_table_name(of)]
            return self._contract.edge(of)
        except KeyError:
            raise ValueError(f"version {self.snapshot.id} declares no {of!r}") from None


__all__ = ["VersionReader"]
