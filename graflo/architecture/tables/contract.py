"""The column contract of graph tables: which columns each table has, and its keys.

Tables hold neutral rows: logical names and values, staged under
:data:`NEUTRAL_FLAVOR`, the flavor with no database conventions. A loader
derives every database-specific value from them.

A vertex table holds the vertex's identity fields, then its other declared
properties, then ``_key`` and ``_hash``. An edge table holds ``_src_<f>`` for
each identity field of its source, ``_dst_<f>`` for each of its target, the
edge's identity fields and other declared properties, then ``_key`` and
``_hash``. Field names a schema declares may not take a reserved name.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any, Literal

import suthing
from pydantic import Field as PydanticField

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.schema.db_aware import relationship_merge_properties
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import Field, IdentityMode
from graflo.architecture.tables.layout import edge_table_name, vertex_table_name
from graflo.architecture.tables.types import canonical_value, column_type, field_type
from graflo.onto import DBType
from graflo.util.typed_values import edge_key, encode, typed_key

#: The flavor tables are staged under: logical names, no database conventions.
NEUTRAL_FLAVOR = DBType.GRAPH_TABLES

KEY = "_key"
HASH = "_hash"
SOURCE_PREFIX = "_src_"
TARGET_PREFIX = "_dst_"

ColumnRole = Literal["identity", "property", "source", "target", "key", "hash"]


def version_schema_hash(schema: Schema) -> str:
    """The hash ``snapshot.yaml`` records for a version's schema (graph and profile)."""
    return suthing.stable_hash(
        {
            "core_schema": schema.core_schema.to_minimal_canonical_dict(),
            "db_profile": schema.db_profile.to_minimal_canonical_dict(),
        }
    )


def edge_identity_fields(edge: Edge) -> list[str]:
    """The fields that, with its endpoints, key a row of *edge*'s table.

    The edge's first ``identities`` key less ``relation``: a table holds the
    edges of one relation, so the relation keys nothing more.
    """
    return [
        f
        for f in relationship_merge_properties(edge, NEUTRAL_FLAVOR)
        if f != "relation"
    ]


class ReservedFieldError(ValueError):
    """A schema field whose name graph tables reserve."""


def is_reserved(name: str) -> bool:
    """Whether a column *name* is GraFlo's: ``_key``, ``_hash``, ``_src_*``, ``_dst_*``."""
    return name in (KEY, HASH) or name.startswith((SOURCE_PREFIX, TARGET_PREFIX))


class Column(ConfigBaseModel):
    """One column of a table: its name, its declared type, what it holds."""

    name: str
    type: str | None = PydanticField(
        ..., description="The column type, or None for an untyped field (inferred)."
    )
    role: ColumnRole
    field: str | None = PydanticField(
        default=None,
        description="For an endpoint column, the endpoint vertex's identity field.",
    )


class VertexTableContract(ConfigBaseModel):
    """The columns of one vertex type's table."""

    vertex: str
    identity_mode: IdentityMode
    identity: list[str]
    columns: list[Column]

    @property
    def name(self) -> str:
        return vertex_table_name(self.vertex)

    def key(self, row: Mapping[str, Any]) -> str:
        """``_key`` of a row: the typed key of its identity values.

        Raises:
            IdentityKeyError: The row's identity is empty or not a scalar.
        """
        return typed_key(row.get(f) for f in self.identity)


class EdgeTableContract(ConfigBaseModel):
    """The columns of one edge's table."""

    source: str
    target: str
    relation: str | None
    source_identity: list[str]
    target_identity: list[str]
    identity: list[str] = PydanticField(
        ..., description="The edge's own identity fields, keying parallel edges."
    )
    columns: list[Column]

    @property
    def edge_id(self) -> EdgeId:
        return self.source, self.target, self.relation

    @property
    def name(self) -> str:
        return edge_table_name(self.edge_id)

    def key(self, row: Mapping[str, Any]) -> str:
        """``_key`` of a row: the fold's edge key, from its endpoint columns.

        Raises:
            IdentityKeyError: An endpoint's identity is empty or not a scalar.
        """
        source = typed_key(row.get(SOURCE_PREFIX + f) for f in self.source_identity)
        target = typed_key(row.get(TARGET_PREFIX + f) for f in self.target_identity)
        return edge_key(source, target, (row.get(f) for f in self.identity))


class TablesContract(ConfigBaseModel):
    """Every table a schema gives a version, by table name."""

    vertices: dict[str, VertexTableContract]
    edges: dict[str, EdgeTableContract]

    def edge(self, edge_id: EdgeId) -> EdgeTableContract:
        """The table of the concrete edge *edge_id*.

        A relation read from the data has its own table, with the columns of
        the relation-less edge that declares it, as the schema resolves it.

        Raises:
            KeyError: No edge declares *edge_id*.
        """
        found = self.edges.get(edge_table_name(edge_id))
        if found is not None:
            return found
        template = self.edges.get(edge_table_name((edge_id[0], edge_id[1], None)))
        if template is None:
            raise KeyError(f"no edge declares {edge_id}")
        return template.model_copy(update={"relation": edge_id[2]})


def row_hash(row: Mapping[str, Any], columns: Mapping[str, str]) -> str:
    """``_hash`` of a row: SHA-256 of its non-null, non-reserved fields as stored.

    Each value is first put in the canonical form of its column type
    (:func:`~graflo.architecture.tables.types.canonical_value`), so a row
    hashes alike before writing and after reading back from Parquet or from a
    database. Values are then encoded losslessly
    (:func:`~graflo.util.typed_values.encode`) and hashed as canonical JSON
    (:func:`suthing.stable_hash`): field order does not matter, and a null field
    hashes as an absent one.

    Args:
        row: Field name to value.
        columns: The table's column types, ``snapshot.yaml``'s ``columns``.

    Raises:
        ValueError: A non-null field is not a column, or does not fit its type.
    """
    payload: dict[str, Any] = {}
    for name, value in row.items():
        if value is None or is_reserved(name):
            continue
        if name not in columns:
            raise ValueError(f"field {name!r} is not a column of the table")
        canonical = canonical_value(value, columns[name])
        if canonical is not None:
            payload[name] = encode(canonical)
    return suthing.stable_hash(payload)


def tables_contract(schema: Schema) -> TablesContract:
    """The tables a version written under *schema* holds. *schema* is not changed.

    Raises:
        ReservedFieldError: A vertex or edge declares a field with a reserved name.
    """
    db_aware = schema.resolve_db_aware(NEUTRAL_FLAVOR)
    vc = db_aware.vertex_config
    ec = db_aware.edge_config
    vertices: dict[str, VertexTableContract] = {}
    for vertex in vc.vertices:
        identity = list(vc.identity_fields(vertex.name))
        declared = {f.name: f for f in vertex.properties}
        _refuse_reserved(f"vertex {vertex.name!r}", [*declared, *identity])
        generated = vertex.identity_mode != "natural"
        columns = [
            Column(
                name=f,
                type=_identity_type(declared.get(f), generated),
                role="identity",
            )
            for f in identity
        ]
        columns += [
            Column(name=f.name, type=column_type(f), role="property")
            for f in vertex.properties
            if f.name not in identity
        ]
        columns += _reserved_columns()
        contract = VertexTableContract(
            vertex=vertex.name,
            identity_mode=vertex.identity_mode,
            identity=identity,
            columns=columns,
        )
        vertices[contract.name] = contract
    edges: dict[str, EdgeTableContract] = {}
    for edge in ec.edges:
        contract = _edge_contract(edge, vertices, edge_identity_fields(edge))
        edges[contract.name] = contract
    return TablesContract(vertices=vertices, edges=edges)


def pin_types(
    schema: Schema,
    vertices: Mapping[str, Mapping[str, str]],
    edges: Mapping[EdgeId, Mapping[str, str]],
    *,
    strict: bool = True,
) -> Schema:
    """A copy of *schema* whose untyped fields are declared with the given column types.

    Args:
        vertices: Per vertex type, field name to inferred column type.
        edges: Per declared edge id, field name to inferred column type.
        strict: Refuse a named type or field that is not declared, or a field
            that already has a type. Without it those are skipped, for a
            schema that :func:`contract_differences` then compares.

    Raises:
        ValueError: With *strict*: a named field is not declared, or already
            has a type.
    """
    pinned = schema.model_copy(deep=True)
    core = pinned.core_schema
    for vertex_name, types in vertices.items():
        if not strict and vertex_name not in core.vertex_config.vertex_set:
            continue
        vertex = core.vertex_config._get_vertex_by_name(vertex_name)
        _pin(f"vertex {vertex_name!r}", vertex.properties, types, strict=strict)
    for edge_id, types in edges.items():
        edge = core.edge_config.declared(edge_id)
        if edge is None:
            if not strict:
                continue
            raise ValueError(f"edge {edge_id} is not declared")
        _pin(f"edge {edge_id}", edge.properties, types, strict=strict)
    return pinned


def unpin_types(
    schema: Schema,
    vertices: Mapping[str, Iterable[str]],
    edges: Mapping[EdgeId, Iterable[str]],
) -> Schema:
    """A copy of *schema* with the named fields untyped again: :func:`pin_types` undone.

    Names that are not declared fields (endpoint columns) are skipped.
    """
    unpinned = schema.model_copy(deep=True)
    core = unpinned.core_schema
    for vertex_name, names in vertices.items():
        if vertex_name in core.vertex_config.vertex_set:
            vertex = core.vertex_config._get_vertex_by_name(vertex_name)
            _unpin(vertex.properties, set(names))
    for edge_id, names in edges.items():
        edge = core.edge_config.declared(edge_id)
        if edge is not None:
            _unpin(edge.properties, set(names))
    return unpinned


def _unpin(fields: list[Field], names: set[str]) -> None:
    for i, field in enumerate(fields):
        if field.name in names:
            fields[i] = Field.model_validate(
                {**field.model_dump(), "type": None, "item_type": None}
            )


def contract_differences(found: TablesContract, expected: TablesContract) -> list[str]:
    """How the tables *found* describes differ from *expected*; empty when the same.

    Two contracts agree when they hold the same tables with the same identity
    and the same columns, by name, type and role. Column order, and anything
    a schema says about how a database stores the tables, do not count.
    """
    out: list[str] = []
    for kind, mine, theirs in (
        ("vertex table", found.vertices, expected.vertices),
        ("edge table", found.edges, expected.edges),
    ):
        out += [f"{kind} {n!r} is missing" for n in sorted(theirs.keys() - mine.keys())]
        out += [f"{kind} {n!r} is new" for n in sorted(mine.keys() - theirs.keys())]
        for name in sorted(mine.keys() & theirs.keys()):
            out += [
                f"{kind} {name!r}: {d}"
                for d in _table_differences(mine[name], theirs[name])
            ]
    return out


def typed_like(untyped: TablesContract, typed: TablesContract) -> TablesContract:
    """*untyped* with each column it leaves untyped given *typed*'s type for it.

    A version's column has no type only when the version holds no value in
    it, so any type a later run gives the column agrees with it.
    """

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


# -- helpers -----------------------------------------------------------------


def _table_differences(
    found: VertexTableContract | EdgeTableContract,
    expected: VertexTableContract | EdgeTableContract,
) -> list[str]:
    out: list[str] = []
    mine = found.model_dump(exclude={"columns"})
    theirs = expected.model_dump(exclude={"columns"})
    for attr in sorted(theirs):
        if mine.get(attr) != theirs[attr]:
            out.append(f"{attr} is {mine.get(attr)!r}, expected {theirs[attr]!r}")
    columns = {c.name: c for c in found.columns}
    wanted = {c.name: c for c in expected.columns}
    out += [f"column {n!r} is missing" for n in sorted(wanted.keys() - columns.keys())]
    out += [f"column {n!r} is new" for n in sorted(columns.keys() - wanted.keys())]
    for name in sorted(columns.keys() & wanted.keys()):
        if columns[name] != wanted[name]:
            out.append(
                f"column {name!r} is {columns[name].type or 'untyped'} "
                f"({columns[name].role}), expected "
                f"{wanted[name].type or 'untyped'} ({wanted[name].role})"
            )
    return out


def _edge_contract(
    edge: Edge,
    vertices: Mapping[str, VertexTableContract],
    identity: list[str],
) -> EdgeTableContract:
    source = vertices[vertex_table_name(edge.source)]
    target = vertices[vertex_table_name(edge.target)]
    declared = {f.name: f for f in edge.properties}
    _refuse_reserved(f"edge {edge.edge_id}", [*declared, *identity])
    by_name = {c.name: c for c in source.columns}
    columns = [
        Column(name=SOURCE_PREFIX + f, type=by_name[f].type, role="source", field=f)
        for f in source.identity
    ]
    by_name = {c.name: c for c in target.columns}
    columns += [
        Column(name=TARGET_PREFIX + f, type=by_name[f].type, role="target", field=f)
        for f in target.identity
    ]
    columns += [
        Column(
            name=f,
            type=column_type(declared[f]) if f in declared else None,
            role="identity",
        )
        for f in identity
    ]
    # ``relation``, declared as a property when an identity names it, is the
    # table's own relation: never a column.
    columns += [
        Column(name=f.name, type=column_type(f), role="property")
        for f in edge.properties
        if f.name not in identity and f.name != "relation"
    ]
    columns += _reserved_columns()
    return EdgeTableContract(
        source=edge.source,
        target=edge.target,
        relation=edge.relation,
        source_identity=list(source.identity),
        target_identity=list(target.identity),
        identity=identity,
        columns=columns,
    )


def _identity_type(field: Field | None, generated: bool) -> str | None:
    """A declared identity field's type; a generated identity is text."""
    if field is not None and field.type is not None:
        return column_type(field)
    return "string" if generated else None


def _reserved_columns() -> list[Column]:
    return [
        Column(name=KEY, type="string", role="key"),
        Column(name=HASH, type="string", role="hash"),
    ]


def _refuse_reserved(owner: str, names: list[str]) -> None:
    reserved = sorted({n for n in names if is_reserved(n)})
    if reserved:
        raise ReservedFieldError(
            f"{owner} declares {reserved}; graph tables reserve `_key`, `_hash` "
            "and names beginning `_src_` or `_dst_`"
        )


def _pin(
    owner: str, fields: list[Field], types: Mapping[str, str], *, strict: bool
) -> None:
    """Replace each named field of *fields*, in place, by its typed copy."""
    index = {f.name: i for i, f in enumerate(fields)}
    for name, text in types.items():
        if name not in index:
            if not strict:
                continue
            raise ValueError(f"{owner} declares no field {name!r} to pin")
        field = fields[index[name]]
        if column_type(field) is not None:
            if not strict:
                continue
            raise ValueError(f"{owner} field {name!r} is already typed")
        type_, item_type = field_type(text)
        fields[index[name]] = Field.model_validate(
            {**field.model_dump(), "type": type_, "item_type": item_type}
        )
