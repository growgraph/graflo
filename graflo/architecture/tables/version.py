"""The schema of one graph-tables version, from its two records.

A version's ``schema.yaml`` holds the schema it was written under as authored:
nothing pinned, the neutral flavor. Its ``snapshot.yaml`` holds every column's
type. A column is *inferred* when the authored schema leaves its field
untyped. Pinning the column types onto the authored schema gives the schema
the version's rows are typed by: the one that stages a run on the version,
loads it and applies it.
"""

from __future__ import annotations

from functools import cached_property
from typing import Any

from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.contract import (
    SOURCE_PREFIX,
    TARGET_PREFIX,
    TableDifference,
    TablesContract,
    contract_differences,
    pin_types,
    tables_contract,
)
from graflo.architecture.tables.manifest import SnapshotManifest
from graflo.onto import DBType


class OtherTablesError(ValueError):
    """A schema that gives other tables than the version it was to read."""

    def __init__(self, differences: list[TableDifference]) -> None:
        super().__init__("; ".join(map(str, differences)))
        self.differences = differences

    @property
    def only_adds(self) -> bool:
        """Whether the version can be extended to the schema."""
        return all(d.adds for d in self.differences)


class VersionSchema:
    """A schema as it reads a version: authored, and typed by the version's columns.

    With no *snapshot*, the schema of a version with no parent: nothing to pin.
    *authored* is not changed.
    """

    def __init__(
        self, authored: Schema, snapshot: SnapshotManifest | None = None
    ) -> None:
        self.authored = authored
        self.snapshot = snapshot

    def pinned(self, flavor: DBType | None = None) -> Schema:
        """A copy of the authored schema with the version's column types pinned.

        Fields the authored schema types keep their types. With *flavor*, the
        copy is set to that flavor (a load's target). The copy is initialized.
        """
        vertices, edges = self._column_types()
        out = pin_types(self.authored, vertices, edges, strict=False)
        if flavor is not None:
            out.db_profile.db_flavor = flavor
        out.finish_init()
        return out

    @property
    def maintained(self) -> bool | None:
        """Whether a maintained manifest wrote the graph; ``None`` when it holds nothing.

        A maintained manifest's rows come with parts or supports, except what
        only ``derived`` edges and the vertices they join bring.
        """
        if self.snapshot is None:
            return None
        books = (*self.snapshot.aggregates.values(), *self.snapshot.supports.values())
        if any(book.rows for book in books):
            return True
        edges = [table for table in self.snapshot.edges.values() if table.rows]
        if not edges:
            held = any(table.rows for table in self.snapshot.vertices.values())
            return False if held else None
        declared = self.authored.core_schema.edge_config
        return all(
            (edge := declared.declared((t.source, t.target, t.relation))) is not None
            and edge.derived
            for t in edges
        )

    @cached_property
    def contract(self) -> TablesContract:
        """The tables the pinned schema gives."""
        return tables_contract(self.pinned())

    @cached_property
    def _authored_contract(self) -> TablesContract:
        # On a copy: resolving a schema for its own flavor changes its profile.
        return tables_contract(self.authored.model_copy(deep=True))

    def inferred(self) -> dict[str, list[str]]:
        """Per table, the columns whose type the version inferred, in table order.

        A column is inferred when the version types it and the authored
        schema leaves its field untyped.
        """
        if self.snapshot is None:
            return {}
        untyped = self._authored_contract
        out: dict[str, list[str]] = {}
        for kind in ("vertices", "edges"):
            declared = getattr(untyped, kind)
            for name, table in getattr(self.snapshot, kind).items():
                contract = declared.get(name)
                if contract is None:
                    continue
                open_ = {c.name for c in contract.columns if c.type is None}
                found = [c for c in table.columns if c in open_]
                if found:
                    out[name] = found
        return out

    def read_with(self, schema: Schema, *, extend: bool = False) -> VersionSchema:
        """*schema* reading this version, once its tables are checked equal to the version's.

        How a database stores the tables (the ``db_profile``) does not count.
        With *extend*, *schema* may also add tables and properties: the
        version holds no row or value of them.

        Raises:
            OtherTablesError: *schema* gives other tables, listing how.
        """
        other = VersionSchema(schema, self.snapshot)
        differences = other.differences(self)
        if not all(extend and d.adds for d in differences):
            raise OtherTablesError(differences)
        return other

    def differences(self, other: VersionSchema) -> list[TableDifference]:
        """How the tables of this schema differ from *other*'s; empty when they agree.

        A column one side leaves untyped takes the other's type for it: a
        version that never held a value in a column has no type for it, and
        that is no difference.
        """
        mine, theirs = self.contract, other.contract
        return contract_differences(
            _typed_like(mine, theirs), _typed_like(theirs, mine)
        )

    def _column_types(
        self,
    ) -> tuple[dict[str, dict[str, str]], dict[EdgeId, dict[str, str]]]:
        """The snapshot's column types, as fields of the authored schema to pin."""
        if self.snapshot is None:
            return {}, {}
        contract = self._authored_contract
        vertices: dict[str, dict[str, str]] = {}
        for name, table in self.snapshot.vertices.items():
            found = contract.vertices.get(name)
            if found is not None and table.columns:
                vertices[found.vertex] = dict(table.columns)
        edges: dict[EdgeId, dict[str, str]] = {}
        ec = self.authored.core_schema.edge_config
        for table in self.snapshot.edges.values():
            declared = ec.declared((table.source, table.target, table.relation))
            if declared is None:
                continue
            edges.setdefault(declared.edge_id, {}).update(
                {
                    c: t
                    for c, t in table.columns.items()
                    if not c.startswith((SOURCE_PREFIX, TARGET_PREFIX))
                }
            )
        return vertices, edges


def _typed_like(untyped: TablesContract, typed: TablesContract) -> TablesContract:
    """*untyped* with each column it leaves untyped given *typed*'s type for it."""

    def fill(table: Any, other: Any) -> Any:
        if other is None:
            return table
        types = {c.name: c.type for c in other.columns}
        columns = [
            c.model_copy(update={"type": types.get(c.name)})
            if c.type is None and types.get(c.name) is not None
            else c
            for c in table.columns
        ]
        return table.model_copy(update={"columns": columns})

    return untyped.model_copy(
        update={
            "vertices": {
                n: fill(t, typed.vertices.get(n)) for n, t in untyped.vertices.items()
            },
            "edges": {n: fill(t, typed.edges.get(n)) for n, t in untyped.edges.items()},
        }
    )


__all__ = ["OtherTablesError", "VersionSchema"]
