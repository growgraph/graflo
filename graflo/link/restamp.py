"""Reserved values follow lineage when a record is written under another stamp.

A reserved property such as ``access_zones`` is set on what a record wrote from the
record's stamp. Lineage keeps it right when a record's stamp changes:

- an element derived from records (``<T> -wasDerivedFrom-> SourceRecord``, an
  ``Assertion`` included) holds the **union** of its sources' values;
- a relation ``Assertion``s state holds the union of its supporting assertions'
  values, as :func:`~graflo.link.reconcile.reconcile` writes it;
- a record's provenance edges (every edge into or out of the record, and its
  assertions' ``subject`` and ``object``) hold the record's value.

:func:`restamp_derived` applies these rules to what the records about to be
written with a new stamp reach, before they are written. A scalar field whose
sources disagree is left as stored and counted. Lineage must name only what a
record wrote: an entity a record merely names is linked by ``mentions``, never
``wasDerivedFrom``. Writes go through
:meth:`~graflo.hq.db_writer.DBWriter.relabel`, whatever the field's merge mode.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Iterable, Mapping
from typing import Any

from pydantic import Field

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.evolution.aspects.provenance import vocabulary as vocab
from graflo.architecture.evolution.sanitize import with_physical_names
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.physical_keys import PhysicalKeys
from graflo.architecture.schema.vertex import Property as SchemaProperty
from graflo.architecture.schema.vertex import PropertyType
from graflo.connections.onto import DBConfig
from graflo.db.conn import Connection
from graflo.db.manager import ConnectionManager
from graflo.filter.onto import ComparisonOperator, FilterExpression
from graflo.hq.db_writer import DBWriter
from graflo.link.assertions import read_statements
from graflo.link.statements import entity_key

Label = dict[str, Any]
"""Reserved property -> value, lists as frozensets."""
_Row = tuple[tuple, list[Any], set[str], list[SchemaProperty]]
"""``(element id, identity row, source records, reserved properties)``."""

_UNRESOLVED = object()


class RestampReport(ConfigBaseModel):
    """What :func:`restamp_derived` changed."""

    moved: list[str] = Field(
        default_factory=list,
        description="Records whose stored reserved values differ from the new stamp.",
    )
    vertices: dict[str, int] = Field(
        default_factory=dict, description="Vertices relabelled, by type."
    )
    edges: dict[str, int] = Field(
        default_factory=dict,
        description="Edges relabelled, by ``source-target-relation``.",
    )
    unresolved: dict[str, int] = Field(
        default_factory=dict,
        description="Elements left as stored: their sources disagree on a scalar field.",
    )


def _stamped(fields: Iterable[SchemaProperty]) -> list[SchemaProperty]:
    return [f for f in fields if f.reserved]


def _normal(field: SchemaProperty, value: Any) -> Any:
    if field.type == PropertyType.LIST:
        return frozenset(value or ())
    return value


def _union(field: SchemaProperty, values: list[Any]) -> Any:
    """The sources' *values* combined: a list's union, or the scalar they share."""
    if field.type == PropertyType.LIST:
        return frozenset(m for v in values for m in v)
    distinct = {repr(v) for v in values}
    return values[0] if len(distinct) == 1 else _UNRESOLVED


async def restamp_derived(
    schema: Schema,
    conn_conf: DBConfig,
    records: Mapping[str, Mapping[str, Any]],
) -> RestampReport:
    """Bring what *records* reach in line with their stamps, before they are written.

    A record not stored yet, or stored with the same values, changes nothing.

    Args:
        schema: The graph's logical schema, lifted with ``SourceRecord``.
        conn_conf: The graph's database.
        records: ``source_record_id`` -> the stamp the record is about to be
            written with.

    Raises:
        ValueError: A stamp that does not set a reserved property of
            ``SourceRecord``, or a relabel the target refuses
            (:meth:`~graflo.hq.db_writer.DBWriter.relabel`).
    """
    return await asyncio.to_thread(_restamp, schema, conn_conf, dict(records))


def _restamp(
    schema: Schema, conn_conf: DBConfig, records: dict[str, Mapping[str, Any]]
) -> RestampReport:
    vc = schema.core_schema.vertex_config
    if not records or vocab.SOURCE_RECORD not in vc.vertex_set:
        return RestampReport()
    fields = _stamped(vc.properties(vocab.SOURCE_RECORD))
    if not fields:
        return RestampReport()
    for rid, stamp in records.items():
        missing = sorted(f.name for f in fields if f.name not in stamp)
        if missing:
            raise ValueError(f"the stamp of record {rid!r} does not set {missing}")
    new = {
        rid: {f.name: _normal(f, stamp[f.name]) for f in fields}
        for rid, stamp in records.items()
    }
    with ConnectionManager(connection_config=conn_conf) as conn:
        read = _Reader(conn, schema)
        stored = read.records(list(records), fields)
        moved = {rid for rid, label in stored.items() if label != new[rid]}
        report = RestampReport(moved=sorted(moved))
        if not moved:
            return report
        rows = [
            *_derived_vertices(read, moved),
            *_provenance_edges(read, moved),
            *_stated_edges(read, conn, moved),
        ]
        others = {r for _, _, sources, _ in rows for r in sources} - set(new)
        after = {**read.records(sorted(others), fields), **stored, **new}
        names = {f.name for f in fields}
        changes = _changes(rows, after, names, report)
    _write(schema, conn_conf, changes, report)
    return report


class _Reader:
    """Reads in logical names, through one connection, with reserved properties."""

    def __init__(self, conn: Connection, schema: Schema) -> None:
        named = with_physical_names(schema, conn.flavor)
        self.conn = conn
        self.schema = schema
        self.keys = PhysicalKeys(named.db_profile)
        self.db_aware = named.resolve_db_aware(conn.flavor)

    def identity(self, vertex_type: str) -> list[str]:
        return list(
            self.schema.core_schema.vertex_config.identity_properties(vertex_type)
        )

    def records(
        self, rids: list[str], fields: list[SchemaProperty]
    ) -> dict[str, Label]:
        """The stored reserved values of the records *rids*, by record id."""
        if not rids:
            return {}
        storage = self.db_aware.vertex_config.vertex_dbname(vocab.SOURCE_RECORD)
        (stored_id,) = self.keys.vertex_properties(
            vocab.SOURCE_RECORD, [vocab.SOURCE_RECORD_ID]
        )
        rows = self.conn.fetch_docs(
            storage,
            filters=FilterExpression(
                kind="leaf",
                property=stored_id,
                cmp_operator=ComparisonOperator.IN,
                value=list(rids),
            ),
        )
        out: dict[str, Label] = {}
        for row in rows or []:
            doc = self.keys.logical_vertex_doc(vocab.SOURCE_RECORD, row)
            out[str(doc[vocab.SOURCE_RECORD_ID])] = {
                f.name: _normal(f, doc.get(f.name)) for f in fields
            }
        return out

    def vertices(self, vertex_type: str) -> dict[str, dict[str, Any]]:
        """Every stored vertex of *vertex_type*, by :func:`entity_key`."""
        storage = self.db_aware.vertex_config.vertex_dbname(vertex_type)
        identity = self.identity(vertex_type)
        docs = (
            self.keys.logical_vertex_doc(vertex_type, row)
            for row in self.conn.fetch_all_docs(storage) or []
        )
        return {entity_key(doc, identity): doc for doc in docs}

    def edge_rows(self, edge: Edge) -> list[list[Any]]:
        """``[source, target, properties]`` of every stored *edge*, logical names."""
        vc = self.db_aware.vertex_config
        ec = self.db_aware.edge_config
        rows = self.conn.fetch_all_edges(
            vc.vertex_dbname(edge.source),
            vc.vertex_dbname(edge.target),
            ec.relation_dbname(edge),
            match_keys_source=tuple(
                self.keys.vertex_properties(edge.source, self.identity(edge.source))
            ),
            match_keys_target=tuple(
                self.keys.vertex_properties(edge.target, self.identity(edge.target))
            ),
            collection_name=ec.runtime(edge).storage_name(),
        )
        return self.keys.logical_edge_triples(
            edge.edge_id, edge.source, edge.target, rows or []
        )

    def edge_row(self, edge: Edge, row: list[Any]) -> tuple[tuple, list[Any]]:
        """*row*'s element id, and its endpoints' keys with its properties."""
        s_id, t_id = self.identity(edge.source), self.identity(edge.target)
        pair = (entity_key(row[0], s_id), entity_key(row[1], t_id))
        props = row[2] if len(row) > 2 and isinstance(row[2], dict) else {}
        return (
            ("edge", edge.edge_id, *pair),
            [
                {f: row[0].get(f) for f in s_id},
                {f: row[1].get(f) for f in t_id},
                props,
            ],
        )


def _edges(schema: Schema) -> list[Edge]:
    return list(schema.core_schema.edge_config.values())


def _derived_vertices(read: _Reader, moved: set[str]) -> list[_Row]:
    """Each vertex derived from a moved record, with all the records it comes from."""
    vc = read.schema.core_schema.vertex_config
    sources: dict[tuple[str, str], set[str]] = defaultdict(set)
    for edge in _edges(read.schema):
        if edge.target != vocab.SOURCE_RECORD or edge.relation != vocab.DERIVED_FROM:
            continue
        identity = read.identity(edge.source)
        for row in read.edge_rows(edge):
            rid = row[1].get(vocab.SOURCE_RECORD_ID)
            if rid is not None:
                sources[edge.source, entity_key(row[0], identity)].add(str(rid))
    reached = {element for element, rids in sources.items() if rids & moved}
    rows: list[_Row] = []
    for vertex_type in sorted({t for t, _ in reached}):
        stored = read.vertices(vertex_type)
        fields = _stamped(vc.properties(vertex_type))
        for _, key in sorted(e for e in reached if e[0] == vertex_type):
            doc = stored.get(key)
            if doc is not None:
                rows.append(
                    (
                        ("vertex", vertex_type, key),
                        [doc],
                        sources[vertex_type, key],
                        fields,
                    )
                )
    return rows


def _provenance_edges(read: _Reader, moved: set[str]) -> list[_Row]:
    """A moved record's provenance edges, each from that record alone."""
    vc = read.schema.core_schema.vertex_config
    of_assertion: dict[str, str] = {}
    if vocab.ASSERTION in vc.vertex_set:
        identity = read.identity(vocab.ASSERTION)
        for edge in _edges(read.schema):
            if (edge.source, edge.target, edge.relation) == (
                vocab.ASSERTION,
                vocab.SOURCE_RECORD,
                vocab.DERIVED_FROM,
            ):
                for row in read.edge_rows(edge):
                    rid = row[1].get(vocab.SOURCE_RECORD_ID)
                    if rid is not None:
                        of_assertion[entity_key(row[0], identity)] = str(rid)
    rows: list[_Row] = []
    for edge in _edges(read.schema):
        if vocab.SOURCE_RECORD in (edge.source, edge.target):
            end: int | None = 1 if edge.target == vocab.SOURCE_RECORD else 0
        elif edge.source == vocab.ASSERTION and edge.relation in (
            vocab.SUBJECT,
            vocab.OBJECT,
            vocab.GENERATED_BY,
            vocab.ATTRIBUTED_TO,
        ):
            end = None
        else:
            continue
        fields = [f for f in edge.properties if f.reserved]
        if not fields:
            continue
        source_identity = read.identity(edge.source)
        for row in read.edge_rows(edge):
            if end is not None:
                rid = row[end].get(vocab.SOURCE_RECORD_ID)
            else:
                rid = of_assertion.get(entity_key(row[0], source_identity))
            if rid is not None and str(rid) in moved:
                element, identity_row = read.edge_row(edge, row)
                rows.append((element, identity_row, {str(rid)}, fields))
    return rows


def _stated_edges(read: _Reader, conn: Connection, moved: set[str]) -> list[_Row]:
    """Each relation a moved record's assertions state, with all its supports' records."""
    if vocab.ASSERTION not in read.schema.core_schema.vertex_config.vertex_set:
        return []
    supports: dict[tuple, set[str]] = defaultdict(set)
    for s in read_statements(conn, read.schema).statements:
        if s.kind == "relation" and s.record is not None and s.target_type:
            supports[s.vertex_type, s.slot, s.target_type, s.key, str(s.value)].add(
                s.record
            )
    reached = {k: rids for k, rids in supports.items() if rids & moved}
    rows: list[_Row] = []
    for edge in _edges(read.schema):
        if edge.relation is None:
            continue
        mine = {
            (k[3], k[4]): rids
            for k, rids in reached.items()
            if k[:3] == (edge.source, str(edge.relation), edge.target)
        }
        fields = [f for f in edge.properties if f.reserved]
        if not mine or not fields:
            continue
        for row in read.edge_rows(edge):
            element, identity_row = read.edge_row(edge, row)
            rids = mine.get(element[2:])
            if rids is not None:
                rows.append((element, identity_row, rids, fields))
    return rows


def _changes(
    rows: list[_Row],
    after: dict[str, Label],
    names: set[str],
    report: RestampReport,
) -> dict[tuple, tuple[list[Any], Label, list[SchemaProperty]]]:
    """``element -> (identity row, label, fields)`` where the rules change a label."""
    out: dict[tuple, tuple[list[Any], Label, list[SchemaProperty]]] = {}
    for element, identity_row, sources, fields in rows:
        stored = identity_row[0] if element[0] == "vertex" else identity_row[2]
        held = {f.name: _normal(f, stored.get(f.name)) for f in fields}
        labels = [after[r] for r in sorted(sources) if r in after]
        label = dict(held)
        for f in fields:
            if f.name not in names or not labels:
                continue
            value = _union(f, [lab[f.name] for lab in labels])
            if value is _UNRESOLVED:
                key = _key(element)
                report.unresolved[key] = report.unresolved.get(key, 0) + 1
                continue
            label[f.name] = value
        if label != held:
            out[element] = (identity_row, label, fields)
    return out


def _key(element: tuple) -> str:
    if element[0] == "vertex":
        return str(element[1])
    return "-".join(str(part) for part in element[1])


def _write(
    schema: Schema,
    conn_conf: DBConfig,
    changes: dict[tuple, tuple[list[Any], Label, list[SchemaProperty]]],
    report: RestampReport,
) -> None:
    """Relabel the changed elements, one write per distinct label."""
    if not changes:
        return
    vc = schema.core_schema.vertex_config
    groups: dict[str, tuple[Label, GraphContainer]] = {}
    for element, (identity_row, label, fields) in sorted(
        changes.items(), key=lambda item: repr(item[0])
    ):
        written = {
            f.name: sorted(label[f.name])
            if f.type == PropertyType.LIST
            else label[f.name]
            for f in fields
        }
        tag = repr(sorted((k, repr(v)) for k, v in written.items()))
        gc = groups.setdefault(tag, (written, GraphContainer()))[1]
        if element[0] == "vertex":
            vertex_type = element[1]
            doc = identity_row[0]
            gc.vertices.setdefault(vertex_type, []).append(
                {f: doc.get(f) for f in vc.identity_properties(vertex_type)}
            )
        else:
            gc.edges.setdefault(element[1], []).append(
                (identity_row[0], identity_row[1], {})
            )
        key = _key(element)
        counts = report.vertices if element[0] == "vertex" else report.edges
        counts[key] = counts.get(key, 0) + 1
    flavored = schema.model_copy(deep=True)
    flavored.db_profile.db_flavor = conn_conf.connection_type
    flavored.finish_init()
    ingestion = IngestionModel(resources=[])
    ingestion.finish_init(flavored.core_schema)
    writer = DBWriter(schema=flavored, ingestion_model=ingestion)
    try:
        for _, (stamp, gc) in sorted(groups.items()):
            writer.relabel(conn_conf, gc, stamp)
    finally:
        writer.close()


__all__ = ["RestampReport", "restamp_derived"]
