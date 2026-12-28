"""Keep what a graph's statements give in line with them.

Both functions read every statement
(:func:`~graflo.link.assertions.read_statements`) and resolve them under the
schema's slot rules (:func:`~graflo.link.statements.resolve`) ``as_of`` a time,
by default the graph's own (:func:`~graflo.link.assertions.graph_time`).

:func:`reconcile` keeps the stated relations of a plain manifest. A producer may
write each affirmed relation as an edge when it states it, or leave every stated
edge to reconcile; either way each resolved relation slot is materialised:

- a stored edge that statements back but that does not hold is deleted;
- a value that holds and is not stored is written, through the writer, so a
  ``merge: replace`` edge replaces its source's other target. A planned value
  deleted while pending comes back once it is due.

An edge no statement backs is never deleted here; writing a replace edge may
still displace it, as the edge declares. On a connection that cannot delete
edges the stale ones stay and are counted as ``kept``; a ``merge: replace``
edge cannot be kept single-valued there, so the writer refuses to write it.

An exclusive edge whose source already holds another target is refused by the
writer; the stored target stays and the refusal is reported, not raised.

A written edge carries the reserved properties its statements' assertions carry (a
list property takes the union), so it is visible where they are; a value whose
assertions do not all carry them is left unwritten and counted.

:func:`reconcile_derived` alone writes the ``derived`` types of a maintained
manifest: their entities, properties and edges are what the graph's statements and
its rows' supports give together (:func:`~graflo.link.facts.derive_facts`). It
writes what is missing or changed and deletes what nothing gives any more, in one
version (:func:`~graflo.hq.derived_write.write_derived_groups`). A statement about
a type that is not derived is evidence only: its writer keeps the fact.
"""

from __future__ import annotations

import asyncio
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from pydantic import Field

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.aspects.provenance.vocabulary import ASSERTION
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.pipeline.runtime.stored_values import StoredForms
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import PropertyType
from graflo.architecture.tables.aggregates import Support
from graflo.connections.onto import DBConfig
from graflo.db.conn import Connection, ConnectionCapability
from graflo.db.graph_tables.connection import GraphTablesConnection
from graflo.db.manager import ConnectionManager, write_run
from graflo.hq.bulk.stage import key_values
from graflo.hq.container_write import edge_label, write_container
from graflo.hq.db_writer import DBWriter
from graflo.hq.derived_write import write_derived_groups
from graflo.hq.tables.parts import derived_hash
from graflo.link.assertions import (
    Evidence,
    graph_time,
    read_statements,
    stored_edges,
)
from graflo.link.facts import Pair, derive_facts
from graflo.link.labels import Labels, Stamp, UnionLabels
from graflo.link.statements import entity_key, resolve, slot_rules
from graflo.util.typed_values import encode, typed_key


class ReconcileReport(ConfigBaseModel):
    """What one :func:`reconcile` weighed, removed and wrote; counts are per relation."""

    as_of: datetime | None = None
    statements: int = 0
    conflicts: int = 0
    removed: dict[str, int] = Field(default_factory=dict)
    kept: dict[str, int] = Field(
        default_factory=dict,
        description="Stale edges left in place: the connection cannot delete edges.",
    )
    written: dict[str, int] = Field(
        default_factory=dict,
        description="Values sent to the writer; those it refused are under ``refused``.",
    )
    unwritten: dict[str, int] = Field(
        default_factory=dict,
        description=(
            "Values that hold but whose statements carry no reserved properties "
            "to write them with."
        ),
    )
    refused: list[str] = Field(
        default_factory=list,
        description=(
            "Values of an exclusive relation the stored graph refused, one line "
            "each: the source holds another target, which stays."
        ),
    )


class DerivedReport(ConfigBaseModel):
    """What one :func:`reconcile_derived` weighed, removed and wrote.

    ``removed`` and ``written`` count per vertex type and relation; the others per
    slot, ``type.property`` or ``type.relation``. With ``check``, ``removed`` and
    ``written`` are what a run would remove and write.
    """

    as_of: datetime | None = None
    statements: int = 0
    rows: int = Field(
        default=0, description="Elements of derived types that records gave."
    )
    conflicts: int = 0
    contested: dict[str, int] = Field(
        default_factory=dict,
        description="Slots left empty because nothing orders their values.",
    )
    withheld: dict[str, int] = Field(
        default_factory=dict,
        description=(
            "Slots with a value left out because some reader of the element may "
            "not see its source."
        ),
    )
    evidence: dict[str, int] = Field(
        default_factory=dict,
        description="Statements about what a writer owns.",
    )
    unused: dict[str, int] = Field(
        default_factory=dict,
        description=(
            "Statements that give a derived type nothing: an undeclared property, "
            "a value of another type, or a property of an entity that is not "
            "written."
        ),
    )
    removed: dict[str, int] = Field(default_factory=dict)
    written: dict[str, int] = Field(default_factory=dict)
    unwritten: dict[str, int] = Field(
        default_factory=dict,
        description=(
            "Elements that hold but whose sources carry no reserved properties to "
            "write them with."
        ),
    )


def _count(into: dict[str, int], relation: str, n: int) -> None:
    if n:
        into[relation] = into.get(relation, 0) + n


def _identity(schema: Schema, vertex_type: str) -> list[str]:
    return list(schema.core_schema.vertex_config.identity_properties(vertex_type))


def _stamp(edge: Edge, supports: list[str], found: Evidence) -> dict[str, Any] | None:
    """The reserved properties to write *edge* with, from its supports; None if unknown."""
    stamp: dict[str, Any] = {}
    for field in (f for f in edge.properties if f.reserved):
        values = [
            v
            for v in (found.reserved.get(sid, {}).get(field.name) for sid in supports)
            if v is not None
        ]
        if not values or len(values) != len(supports):
            return None
        if field.type == PropertyType.LIST:
            stamp[field.name] = sorted({m for v in values for m in v})
        elif all(v == values[0] for v in values):
            stamp[field.name] = values[0]
        else:
            return None
    return stamp


class _Read(ConfigBaseModel):
    """What reconcile read in one connection: statements, stored edges, capability."""

    found: Evidence
    when: datetime | None
    stated: dict[str, set[Pair]]
    stored: dict[str, set[Pair]]
    deletes: bool


def _edge_key(edge: Edge) -> str:
    return edge_label(edge.edge_id)


def _read(
    schema: Schema,
    conn_conf: DBConfig,
    edges: dict[tuple[str, str, str], Edge],
    as_of: datetime | None,
    thread_field: str | None,
) -> _Read:
    """Read the statements, and every stored edge of the types they state."""
    with ConnectionManager(connection_config=conn_conf) as conn:
        found = read_statements(conn, schema, thread_field=thread_field)
        when = as_of or graph_time(conn, schema)
        stated: dict[str, set[Pair]] = defaultdict(set)
        for s in found.statements:
            edge = edges.get((s.vertex_type, s.slot, s.target_type or ""))
            if s.kind == "relation" and edge is not None:
                stated[_edge_key(edge)].add((s.key, str(s.value)))
        by_key = {_edge_key(edge): edge for edge in edges.values()}
        stored = {key: set(_stored(conn, schema, by_key[key])) for key in stated}
        deletes = bool(getattr(conn, ConnectionCapability.INSTANCE_DELETE.value, False))
    return _Read(
        found=found, when=when, stated=dict(stated), stored=stored, deletes=deletes
    )


def _stored(conn: Connection, schema: Schema, edge: Edge) -> dict[Pair, dict[str, Any]]:
    """The properties of every stored *edge*, by its ends."""
    return {
        (
            entity_key(source, _identity(schema, edge.source)),
            entity_key(target, _identity(schema, edge.target)),
        ): properties
        for source, target, properties in stored_edges(conn, schema, edge)
    }


async def reconcile(
    manifest: GraphManifest,
    conn_conf: DBConfig,
    *,
    as_of: datetime | None = None,
    thread_field: str | None = None,
) -> ReconcileReport:
    """Write the stated relations that hold and are missing, and delete those that do not.

    Args:
        manifest: The graph's plain manifest, lifted with ``Assertion``.
        conn_conf: The graph's database.
        as_of: When to resolve at; the graph's own time when left out.
        thread_field: As for :func:`~graflo.link.assertions.read_statements`.

    Raises:
        ValueError: *manifest* is maintained.
    """
    if manifest.maintained:
        raise ValueError(
            "the manifest is maintained: its derived types are kept by "
            "reconcile_derived"
        )
    schema = manifest.require_schema()
    if ASSERTION not in schema.core_schema.vertex_config.vertex_set:
        return ReconcileReport()
    edges = {
        (edge.source, str(edge.relation), edge.target): edge
        for edge in schema.core_schema.edge_config.values()
        if edge.relation is not None
    }
    by_key = {_edge_key(edge): edge for edge in edges.values()}
    rules = slot_rules(schema)
    read = await asyncio.to_thread(_read, schema, conn_conf, edges, as_of, thread_field)
    relations = [s for s in read.found.statements if s.kind == "relation"]
    result = resolve(relations, rules, as_of=read.when)
    report = ReconcileReport(
        as_of=read.when, statements=len(relations), conflicts=len(result.conflicts)
    )
    current: dict[str, dict[Pair, list[str]]] = defaultdict(dict)
    for fact in result.current:
        edge = edges.get((fact.vertex_type, fact.slot, fact.target_type or ""))
        if edge is not None:
            current[_edge_key(edge)][fact.key, str(fact.value)] = fact.supports

    deletes: list[tuple[Edge, list[Pair]]] = []
    to_write: dict[str, dict[Any, list[Any]]] = defaultdict(lambda: defaultdict(list))
    stamps: dict[str, dict[str, Any] | None] = {}
    for key in sorted(read.stated):
        edge = by_key[key]
        relation = str(edge.relation)
        holds = {
            pair: _stamp(edge, supports, read.found)
            for pair, supports in current.get(key, {}).items()
        }
        stored = read.stored.get(key, set())
        stale = sorted((stored & read.stated[key]) - holds.keys())
        if stale and read.deletes:
            deletes.append((edge, stale))
            _count(report.removed, relation, len(stale))
        else:
            _count(report.kept, relation, len(stale))
        rule = rules.get((edge.source, relation))
        # Where stale targets stay, the value that holds is written again, last.
        again = (
            {s for s, _ in stale}
            if not read.deletes and rule is not None and rule.single
            else set()
        )
        for source, target in sorted(holds):
            if (source, target) in stored and source not in again:
                continue
            stamp = holds[source, target]
            if stamp is None:
                _count(report.unwritten, relation, 1)
                continue
            label = json.dumps(stamp, sort_keys=True, default=str)
            stamps[label] = stamp or None
            to_write[label][edge.edge_id].append(
                (json.loads(source), json.loads(target), {})
            )
            _count(report.written, relation, 1)

    if deletes:
        await asyncio.to_thread(_delete, schema, conn_conf, deletes)
    for label, rows in sorted(to_write.items()):
        written = await write_container(
            manifest,
            GraphContainer(edges=dict(rows)),
            conn_conf,
            stamp=stamps[label],
        )
        report.refused.extend(written.refused)
    return report


class _Held:
    """What a maintained store holds: what gives its derived types, and those written."""

    __slots__ = ("edges", "found", "hashes", "rows", "when")

    def __init__(
        self,
        found: Evidence,
        when: datetime | None,
        rows: dict[str | EdgeId, list[Support]],
        hashes: dict[str, dict[str, str]],
        edges: dict[EdgeId, dict[Pair, dict[str, Any]]],
    ) -> None:
        self.found = found
        self.when = when
        self.rows = rows
        self.hashes = hashes
        self.edges = edges


def _read_held(
    schema: Schema,
    conn_conf: DBConfig,
    as_of: datetime | None,
    thread_field: str | None,
) -> _Held:
    core = schema.core_schema
    names = [v.name for v in core.vertex_config.vertices if v.derived]
    derived = [edge for edge in core.edge_config.values() if edge.derived]
    with ConnectionManager(connection_config=conn_conf) as conn:
        if not isinstance(conn, GraphTablesConnection):
            raise ValueError(
                "derived types are kept in graph tables only; the target is "
                f"{conn_conf.connection_type}"
            )
        rows: dict[str | EdgeId, list[Support]] = {n: conn.supports(n) for n in names}
        rows.update((edge.edge_id, conn.supports(edge.edge_id)) for edge in derived)
        return _Held(
            found=read_statements(conn, schema, thread_field=thread_field),
            when=as_of or graph_time(conn, schema),
            rows=rows,
            hashes={name: conn.derived_hashes(name) for name in names},
            edges={edge.edge_id: _stored(conn, schema, edge) for edge in derived},
        )


def _check_prefer(manifest: GraphManifest, prefer: Mapping[str, Sequence[str]]) -> None:
    types = manifest.require_schema().core_schema.vertex_config.vertex_set
    model = manifest.ingestion_model
    resources = {r.name for r in model.resources} if model is not None else set()
    unknown = sorted(set(prefer) - types)
    unknown += sorted({name for order in prefer.values() for name in order} - resources)
    if unknown:
        raise ValueError(f"prefer names no type or resource of the manifest: {unknown}")


async def reconcile_derived(
    manifest: GraphManifest,
    conn_conf: DBConfig,
    *,
    as_of: datetime | None = None,
    thread_field: str | None = None,
    labels: Labels | None = None,
    prefer: Mapping[str, Sequence[str]] | None = None,
    check: bool = False,
) -> DerivedReport:
    """Keep the ``derived`` types to what the graph's statements and rows give.

    Args:
        manifest: The graph's maintained manifest.
        conn_conf: The graph-tables store.
        as_of: When to resolve at; the graph's own time when left out.
        thread_field: As for :func:`~graflo.link.assertions.read_statements`.
        labels: Computes an element's reserved properties from those of what
            gives it; :class:`~graflo.link.labels.UnionLabels` when left out.
        prefer: Per vertex type, the resources to believe first where rows
            disagree, as for :func:`~graflo.link.facts.derive_facts`.
        check: Report what would change and write nothing.

    Raises:
        ValueError: *manifest* is plain, *prefer* names a type or resource it
            lacks, or the target is not graph tables.
    """
    if not manifest.maintained:
        raise ValueError(
            "a plain manifest has no derived types (maintained: false): its stated "
            "relations are kept by reconcile"
        )
    prefer = prefer or {}
    _check_prefer(manifest, prefer)
    schema = manifest.require_schema()
    held = await asyncio.to_thread(_read_held, schema, conn_conf, as_of, thread_field)
    facts = derive_facts(
        schema,
        held.found.statements,
        held.found.reserved,
        held.rows,
        labels=labels or UnionLabels(),
        prefer=prefer,
        as_of=held.when,
    )
    groups = _Groups()
    report = DerivedReport(
        as_of=held.when,
        statements=len(held.found.statements),
        rows=sum(len(supports) for supports in held.rows.values()),
        conflicts=facts.conflicts,
        contested=dict(facts.contested),
        withheld=dict(facts.withheld),
        evidence=dict(facts.evidence),
        unused=dict(facts.unused),
        unwritten=dict(facts.unlabelled),
    )
    removed = GraphContainer()
    forms = StoredForms(
        schema.core_schema.vertex_config, schema.core_schema.edge_config
    )
    for name, hashes in held.hashes.items():
        identity = _identity(schema, name)
        kept: set[str] = set()
        for key, element in facts.vertices.get(name, {}).items():
            doc = {**json.loads(key), **element.properties}
            forms.store_vertex(name, doc)
            stored_key = typed_key(doc.get(f) for f in identity)
            kept.add(stored_key)
            stamped = {**doc, **element.stamp}
            if hashes.get(stored_key) != derived_hash(schema, name, stamped):
                groups.at(element.stamp).vertices.setdefault(name, []).append(doc)
                _count(report.written, name, 1)
        if gone := sorted(hashes.keys() - kept):
            removed.vertices[name] = [
                dict(zip(identity, key_values(key), strict=True)) for key in gone
            ]
            _count(report.removed, name, len(gone))
    for edge_id, stored in held.edges.items():
        relation = str(edge_id[2] or edge_label(edge_id))
        given = facts.edges.get(edge_id, {})
        for pair, element in given.items():
            found = stored.get(pair)
            if found is None or _plain(found) != _plain(
                {**element.properties, **element.stamp}
            ):
                row = (*map(json.loads, pair), dict(element.properties))
                groups.at(element.stamp).edges.setdefault(edge_id, []).append(row)
                _count(report.written, relation, 1)
        if gone_pairs := sorted(stored.keys() - given.keys()):
            removed.edges[edge_id] = [
                (json.loads(s), json.loads(t)) for s, t in gone_pairs
            ]
            _count(report.removed, relation, len(gone_pairs))
    if not check and (groups.by_stamp or removed.vertices or removed.edges):
        # One version: a stop leaves the store as it was.
        await write_derived_groups(
            schema,
            [groups.by_stamp[label] for label in sorted(groups.by_stamp)],
            conn_conf,
            removed=removed,
        )
    return report


class _Groups:
    """What to write, one container per stamp."""

    __slots__ = ("by_stamp",)

    def __init__(self) -> None:
        self.by_stamp: dict[str, tuple[GraphContainer, dict[str, Any] | None]] = {}

    def at(self, stamp: Stamp) -> GraphContainer:
        label = json.dumps(stamp, sort_keys=True, default=str)
        held = self.by_stamp.get(label)
        if held is None:
            held = self.by_stamp[label] = (GraphContainer(), dict(stamp) or None)
        return held[0]


def _plain(properties: Mapping[str, Any]) -> dict[str, Any]:
    """*properties* as a comparable value, without those that have none."""
    return {name: encode(v) for name, v in properties.items() if v is not None}


def _delete(
    schema: Schema, conn_conf: DBConfig, deletes: list[tuple[Edge, list[Pair]]]
) -> None:
    """Delete the stale pairs through the writer, which stores names as the target does."""
    flavored = schema.model_copy(deep=True)
    flavored.db_profile.db_flavor = conn_conf.connection_type
    flavored.finish_init()
    ingestion = IngestionModel(resources=[])
    ingestion.finish_init(flavored.core_schema)
    writer = DBWriter(schema=flavored, ingestion_model=ingestion)
    try:
        with write_run(conn_conf, schema, maintained=False):
            for edge, stale in deletes:
                writer.delete_edges(
                    conn_conf,
                    edge.edge_id,
                    [(json.loads(s), json.loads(t)) for s, t in stale],
                )
    finally:
        writer.close()


__all__ = ["DerivedReport", "ReconcileReport", "reconcile", "reconcile_derived"]
