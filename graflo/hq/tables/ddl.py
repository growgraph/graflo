"""SQL/PGQ ``CREATE PROPERTY GRAPH`` statements that mount a graph-tables version.

The statements let an engine query a version as a graph with no GraFlo
installed (ISO/IEC 9075-16:2023, as DuckPGQ and BigQuery implement it):

- **duckpgq**: one DuckDB table per table, read from its Parquet files
  (``read_parquet``), then the graph. DuckPGQ builds a graph over tables
  only, not views, so the rows are copied into the DuckDB database. The
  DuckPGQ extension must be loaded first.
- **bigquery**: one external table per table over its Parquet files in Cloud
  Storage, then the graph, in one dataset.

Each vertex type is a vertex table keyed by its identity columns, labelled by
its name. Each edge is an edge table whose ``_src_<f>`` and ``_dst_<f>``
columns reference its endpoints' identity columns. In BigQuery an edge table
is labelled by its relation, or by its table name when it has none, and tables
sharing a label expose the same properties: a property one of them lacks is a
typed null there. DuckPGQ requires every label to be unique, so there an edge
table is labelled by its table name (``Person__knows__Person``). Properties
are the declared properties; ``_key``, ``_hash`` and the endpoint columns stay
columns of the tables. File paths are the store's relative paths under
*location*, so a copied store mounts where it now lives.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from graflo.architecture.tables.contract import (
    SOURCE_PREFIX,
    TARGET_PREFIX,
    Column,
    EdgeTableContract,
    TablesContract,
    tables_contract,
)
from graflo.architecture.tables.manifest import (
    EdgeTable,
    SnapshotManifest,
    TableEntry,
    VertexTable,
)
from graflo.architecture.tables.types import bigquery_type, duckdb_type
from graflo.hq.tables.store import TablesStore

Dialect = Literal["duckpgq", "bigquery"]
DIALECTS: tuple[Dialect, ...] = ("duckpgq", "bigquery")

#: Column-name prefixes BigQuery reserves, compared without case.
_BIGQUERY_RESERVED = (
    "_TABLE_",
    "_FILE_",
    "_PARTITION",
    "_ROW_TIMESTAMP",
    "__ROOT__",
    "_COLIDENTIFIER",
    "_CHANGE_SEQUENCE_NUMBER",
    "_CHANGE_TYPE",
    "_CHANGE_TIMESTAMP",
)


@dataclass
class _Endpoint:
    table: str
    columns: list[str]
    keys: list[str]


@dataclass
class _Element:
    table: str
    entry: TableEntry
    label: str
    key: list[str]
    properties: list[str]
    source: _Endpoint | None = None
    target: _Endpoint | None = None
    padded: dict[str, str] = field(default_factory=dict)
    #: For a shared label, the label's properties in one order.
    order: list[str] = field(default_factory=list)

    @property
    def is_edge(self) -> bool:
        return self.source is not None


def version_ddl(
    store: TablesStore,
    snapshot_id: str,
    dialect: Dialect,
    *,
    location: str | None = None,
    graph: str | None = None,
    dataset: str | None = None,
) -> str:
    """The statements that mount version *snapshot_id* as a property graph in *dialect*.

    Args:
        store: The graph-tables store.
        snapshot_id: The version.
        dialect: ``duckpgq`` or ``bigquery``.
        location: Where the store's root is read from: its local directory
            by default; for BigQuery a ``gs://`` prefix the store was copied to.
        graph: The graph's name; the schema's name by default.
        dataset: BigQuery only: the dataset the tables and the graph go in.

    Raises:
        ValueError: An unknown dialect; for DuckPGQ, two tables whose names
            differ only in case; for BigQuery, no dataset or no ``gs://``
            location, a column name it reserves, or tables sharing a label
            that give one property two types.
    """
    if dialect not in DIALECTS:
        raise ValueError(f"unknown dialect {dialect!r}; one of {', '.join(DIALECTS)}")
    snapshot = store.snapshot(snapshot_id)
    schema = store.version_schema(snapshot_id).pinned()
    root = (location or str(store.root)).rstrip("/")
    name = graph or schema.metadata.name
    elements = _elements(snapshot, tables_contract(schema))
    if dialect == "duckpgq":
        _label_by_table(elements)
        return _duckpgq(elements, root, name)
    _pad_shared_labels(elements)
    if dataset is None:
        raise ValueError("BigQuery needs the dataset its tables and graph go in")
    if not root.startswith("gs://"):
        raise ValueError(
            "BigQuery reads Parquet from Cloud Storage: copy the store there and "
            "give its gs:// location"
        )
    return _bigquery(elements, root, name, dataset)


def _elements(snapshot: SnapshotManifest, contract: TablesContract) -> list[_Element]:
    """The version's tables, then the tables *contract* declares and it lacks, empty.

    A declared table no run wrote is still a type of the graph, so a query
    naming its label finds nothing rather than an unknown label. Its untyped
    columns, which no row has typed, are left out.
    """
    vertex_entries: dict[str, TableEntry] = dict(snapshot.vertices)
    for name, table in contract.vertices.items():
        vertex_entries.setdefault(name, _empty(table.columns))
    elements: list[_Element] = []
    for name, entry in vertex_entries.items():
        table = contract.vertices[name]
        elements.append(
            _Element(
                table=name,
                entry=entry,
                label=table.vertex,
                key=entry.key if isinstance(entry, VertexTable) else table.identity,
                properties=_properties(table.columns, entry),
            )
        )
    edge_tables: list[tuple[str, TableEntry, EdgeTableContract]] = [
        (name, entry, contract.edge((entry.source, entry.target, entry.relation)))
        for name, entry in snapshot.edges.items()
    ]
    edge_tables += [
        (name, _empty(table.columns), table)
        for name, table in contract.edges.items()
        if name not in snapshot.edges
    ]
    for name, entry, table in edge_tables:
        # A written table names its keys; a declared one no run wrote takes
        # them from the contract.
        if isinstance(entry, EdgeTable):
            source, target, key = entry.source_key, entry.target_key, entry.key
        else:
            source = [SOURCE_PREFIX + f for f in table.source_identity]
            target = [TARGET_PREFIX + f for f in table.target_identity]
            key = [*source, *target, *table.identity]
        elements.append(
            _Element(
                table=name,
                entry=entry,
                label=table.relation or name,
                key=list(key),
                properties=_properties(table.columns, entry),
                source=_Endpoint(
                    table.source,
                    list(source),
                    _referenced(vertex_entries, contract, table.source),
                ),
                target=_Endpoint(
                    table.target,
                    list(target),
                    _referenced(vertex_entries, contract, table.target),
                ),
            )
        )
    return elements


def _referenced(
    vertex_entries: dict[str, TableEntry], contract: TablesContract, vertex: str
) -> list[str]:
    """The key columns of the vertex table an edge's endpoint references."""
    entry = vertex_entries.get(vertex)
    if isinstance(entry, VertexTable):
        return list(entry.key)
    return list(contract.vertices[vertex].identity)


def _properties(columns: list[Column], entry: TableEntry) -> list[str]:
    """The declared properties of a table that are columns of *entry*."""
    return [
        c.name
        for c in columns
        if c.role in ("identity", "property") and c.name in entry.columns
    ]


def _empty(columns: list[Column]) -> TableEntry:
    return TableEntry(
        rows=0, columns={c.name: c.type for c in columns if c.type is not None}
    )


def _label_by_table(elements: list[_Element]) -> None:
    """Label every element by its table name, unique as DuckPGQ requires.

    DuckPGQ compares labels, like DuckDB names, without case.

    Raises:
        ValueError: Two table names differ only in case.
    """
    seen: dict[str, str] = {}
    for element in elements:
        other = seen.setdefault(element.table.casefold(), element.table)
        if other != element.table:
            raise ValueError(
                f"tables {other!r} and {element.table!r} differ only in case; "
                "DuckDB names and DuckPGQ labels ignore case"
            )
        element.label = element.table


def _pad_shared_labels(elements: list[_Element]) -> None:
    """Give every element of a shared label the label's properties, as typed nulls.

    Raises:
        ValueError: Two elements of a label give one property two types.
    """
    by_label: dict[str, list[_Element]] = {}
    for element in elements:
        by_label.setdefault(element.label, []).append(element)
    for label, group in by_label.items():
        if len(group) < 2:
            continue
        types: dict[str, str] = {}
        for element in group:
            for prop in element.properties:
                found = element.entry.columns[prop]
                known = types.setdefault(prop, found)
                if known != found:
                    raise ValueError(
                        f"label {label!r}: property {prop!r} is {known} in one "
                        f"table and {found} in {element.table!r}; a label's "
                        "properties have one type"
                    )
        for element in group:
            element.padded = {
                p: t for p, t in types.items() if p not in element.properties
            }
            element.properties = [p for p in types if p in element.properties]
            element.order = list(types)


def _duckpgq(elements: list[_Element], root: str, graph: str) -> str:
    q = _quote('"')
    lines = [
        "-- Load DuckPGQ first: INSTALL duckpgq FROM community; LOAD duckpgq;",
        "-- (DuckDB 2: SET active_grammar_extensions = ['duckpgq'];)",
    ]
    for element in elements:
        lines.append(
            f"CREATE OR REPLACE TABLE {q(element.table)} AS "
            + _duckdb_source(element.entry, root, q)
            + ";"
        )

    def spec(element: _Element) -> str:
        text = q(element.table)
        if element.source is not None and element.target is not None:
            text += (
                f"\n        SOURCE KEY ({_list(element.source.columns, q)}) "
                f"REFERENCES {q(element.source.table)} ({_list(element.source.keys, q)})"
                f"\n        DESTINATION KEY ({_list(element.target.columns, q)}) "
                f"REFERENCES {q(element.target.table)} ({_list(element.target.keys, q)})"
                "\n       "
            )
        props = (
            f"PROPERTIES ({_list(element.properties, q)})"
            if element.properties
            else "NO PROPERTIES"
        )
        return f"{text} {props} LABEL {q(element.label)}"

    lines.append(f"CREATE OR REPLACE PROPERTY GRAPH {q(graph)}")
    lines.append(_block("VERTEX TABLES", [e for e in elements if not e.is_edge], spec))
    edges = [e for e in elements if e.is_edge]
    if edges:
        lines.append(_block("EDGE TABLES", edges, spec))
    lines[-1] += ";"
    return "\n".join(lines) + "\n"


def _duckdb_source(entry: TableEntry, root: str, q: Callable[[str], str]) -> str:
    if entry.files:
        paths = ", ".join(_literal(f"{root}/{f.path}") for f in entry.files)
        return f"SELECT * FROM read_parquet([{paths}])"
    nulls = ", ".join(
        f"NULL::{duckdb_type(t)} AS {q(c)}" for c, t in entry.columns.items()
    )
    return f"SELECT {nulls} WHERE false"


def _bigquery(elements: list[_Element], root: str, graph: str, dataset: str) -> str:
    q = _quote("`")
    for element in elements:
        for column in element.entry.columns:
            if column.upper().startswith(_BIGQUERY_RESERVED):
                raise ValueError(
                    f"table {element.table!r}: BigQuery reserves the column name "
                    f"{column!r}"
                )
    lines: list[str] = []
    for element in elements:
        target = q(f"{dataset}.{element.table}")
        entry = element.entry
        if entry.files:
            uris = ", ".join(_literal(f"{root}/{f.path}") for f in entry.files)
            lines.append(
                f"CREATE OR REPLACE EXTERNAL TABLE {target}\n"
                f"  OPTIONS (format = 'PARQUET', uris = [{uris}], "
                "enable_list_inference = TRUE);"
            )
        else:
            columns = ", ".join(
                f"{q(c)} {bigquery_type(t)}" for c, t in entry.columns.items()
            )
            lines.append(f"CREATE OR REPLACE TABLE {target} ({columns});")

    def spec(element: _Element) -> str:
        text = (
            f"{q(f'{dataset}.{element.table}')} AS {q(element.table)}"
            f" KEY ({_list(element.key, q)})"
        )
        if element.source is not None and element.target is not None:
            text += (
                f"\n        SOURCE KEY ({_list(element.source.columns, q)}) "
                f"REFERENCES {q(element.source.table)} ({_list(element.source.keys, q)})"
                f"\n        DESTINATION KEY ({_list(element.target.columns, q)}) "
                f"REFERENCES {q(element.target.table)} ({_list(element.target.keys, q)})"
                "\n       "
            )
        props = [
            f"CAST(NULL AS {bigquery_type(element.padded[p])}) AS {q(p)}"
            if p in element.padded
            else q(p)
            for p in element.order or element.properties
        ]
        listed = f"PROPERTIES ({', '.join(props)})" if props else "NO PROPERTIES"
        return f"{text} LABEL {q(element.label)} {listed}"

    lines.append(f"CREATE OR REPLACE PROPERTY GRAPH {q(f'{dataset}.{graph}')}")
    lines.append(_block("NODE TABLES", [e for e in elements if not e.is_edge], spec))
    edges = [e for e in elements if e.is_edge]
    if edges:
        lines.append(_block("EDGE TABLES", edges, spec))
    lines[-1] += ";"
    return "\n".join(lines) + "\n"


def _block(head: str, elements: list[_Element], spec: Callable[[_Element], str]) -> str:
    body = ",\n".join(f"    {spec(e)}" for e in elements)
    return f"{head} (\n{body}\n)"


def _quote(mark: str) -> Callable[[str], str]:
    """Quote a name with *mark*: doubled inside for DuckDB; refused for BigQuery."""

    def quote(name: str) -> str:
        if mark in name and mark == "`":
            raise ValueError(f"name {name!r} holds a backtick, which BigQuery refuses")
        return mark + name.replace(mark, mark + mark) + mark

    return quote


def _list(names: list[str], q: Callable[[str], str]) -> str:
    return ", ".join(q(n) for n in names)


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


__all__ = ["DIALECTS", "Dialect", "version_ddl"]
