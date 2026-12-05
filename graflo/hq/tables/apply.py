"""Apply the diff between two graph-tables versions to a database that holds the first.

The target ends up holding version *b*, as a load of *b* would write it. In
order:

1. upsert *b*'s inserted and updated vertices, then edges, each as *b* holds
   it: a field *a* holds and *b* leaves null is written as null, which clears
   it, and a ``merge: union`` field is written whole rather than merged;
2. delete the edges *b* lacks, by endpoint pair, then write again *b*'s edges
   between those pairs, since a delete removes every edge of the type between
   them;
3. delete the vertices *b* lacks, with any edge still incident to them.

Every step is idempotent, so an interrupted apply is run again from the start.
Which version a target holds is recorded by the store's watermarks; an apply
starts from the version the watermark names, unless told otherwise.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Iterable, Iterator
from typing import TYPE_CHECKING, Any

from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.schema.document import Schema
from graflo.architecture.tables.manifest import TargetIdentity, VersionDiff
from graflo.hq.tables.diff import CLEARED, TableJoin, table_joins
from graflo.hq.tables.read import endpoints, row_fields
from graflo.hq.tables.store import TablesStore, profile_digest, target_identity
from graflo.onto import DBType

if TYPE_CHECKING:
    from graflo.connections.onto import DBConfig
    from graflo.hq.db_writer import DBWriter


def held_version(
    store: TablesStore,
    target: TargetIdentity,
    base: str | None = None,
    *,
    assume_holds: bool = False,
    schema: Schema | None = None,
) -> str:
    """The version *target* holds, which an apply starts from.

    The store's watermark for *target* names it. *base*, if given, must be
    that version; with *assume_holds*, *base* is taken as held whatever the
    watermark says, for a target written outside GraFlo's loads and applies.
    *schema*, the one the apply writes under, must have the profile the
    target was written under, or the apply would write other names.

    Raises:
        ValueError: No watermark names a version and *assume_holds* is not
            given; the watermark names another version than *base*; or the
            target was written under another profile than *schema*'s.
        FileNotFoundError: The store holds no such version.
    """
    if assume_holds:
        if base is None:
            raise ValueError("assume_holds needs the version the target holds")
        store.snapshot(base)
        return base
    mark = store.watermark(target)
    if mark is None:
        raise ValueError(
            f"the store {store.root} records no version for the "
            f"{target.db_type} target {target.target_id()}; load a version into "
            "it first, or name the version it holds as assumed"
        )
    if base is not None and base != mark.snapshot:
        raise ValueError(
            f"the target holds version {mark.snapshot} by the store's record, "
            f"not {base}; apply from {mark.snapshot}, or name {base} as assumed "
            "if the target was written outside the store's loads"
        )
    if schema is not None and mark.profile != profile_digest(
        schema, DBType(target.db_type)
    ):
        raise ValueError(
            f"the target was written under another database profile than this "
            f"apply's schema, so the apply would write other names; apply with "
            f"the schema version {mark.snapshot} was loaded with, or load the "
            "version again"
        )
    store.snapshot(mark.snapshot)
    return mark.snapshot


def apply_to_target(
    schema: Schema,
    store: TablesStore,
    b: str,
    conn_conf: DBConfig,
    *,
    base: str | None = None,
    assume_holds: bool = False,
    batch_size: int = 10_000,
) -> VersionDiff:
    """Bring *conn_conf* from the version it holds to version *b*; record it.

    *schema* is the schema to write under, initialized for the target's flavor
    (:func:`~graflo.hq.tables.load.load_schema`). The version held is found
    by :func:`held_version`. Once the apply completes, the store records that
    the target holds *b*.

    Raises:
        ValueError: As :func:`held_version` and :func:`apply_diff`.
    """
    target = target_identity(conn_conf)
    a = held_version(store, target, base, assume_holds=assume_holds, schema=schema)
    diff = apply_diff(schema, store, a, b, conn_conf, batch_size=batch_size)
    store.record_holds(target, b, "apply", schema)
    return diff


def apply_diff(
    schema: Schema,
    store: TablesStore,
    a: str,
    b: str,
    conn_conf: DBConfig,
    *,
    batch_size: int = 10_000,
) -> VersionDiff:
    """Write the diff from version *a* to version *b* into *conn_conf*, which holds *a*.

    Returns the diff that was applied.

    Raises:
        ValueError: The two versions give other tables, or the target cannot
            delete vertices and edges.
    """
    from graflo.db.conn import ConnectionCapability
    from graflo.db.manager import ConnectionManager, write_run

    differences = store.version_schema(b).differences(store.version_schema(a))
    if differences:
        raise ValueError(
            f"versions {a} and {b} give other tables, so a database defined "
            f"for one does not hold the other ({'; '.join(differences)}); "
            f"load {b} into a target defined for it instead"
        )
    ConnectionManager.require(conn_conf, ConnectionCapability.INSTANCE_DELETE)
    diff = VersionDiff(a=a, b=b)
    con = store.connect()
    writer = _copy_writer(schema)
    try:
        with write_run(conn_conf, schema):
            _apply(con, store, a, b, writer, conn_conf, schema, diff, batch_size)
    finally:
        writer.close()
        con.close()
    return diff


def _apply(
    con: Any,
    store: TablesStore,
    a: str,
    b: str,
    writer: DBWriter,
    conn_conf: DBConfig,
    schema: Schema,
    diff: VersionDiff,
    batch_size: int,
) -> None:
    """Upsert what changed from *a* to *b*, then delete stale edges, then vertices."""
    joins = table_joins(store, a, b)
    for join in joins:
        changes = join.counts(con)
        (diff.vertices if join.kind == "vertex" else diff.edges)[join.name] = changes
    changed = [
        join
        for join in joins
        if (diff.vertices if join.kind == "vertex" else diff.edges)[join.name].changed
    ]
    asyncio.run(_write(writer, conn_conf, _upserts(con, changed, "vertex", batch_size)))
    asyncio.run(_write(writer, conn_conf, _upserts(con, changed, "edge", batch_size)))
    _delete_edges(con, writer, conn_conf, schema, joins, diff, batch_size)
    _delete_vertices(con, writer, conn_conf, joins, diff, batch_size)


def _copy_writer(schema: Schema) -> DBWriter:
    """A writer of *schema*'s rows as a version holds them, ``merge: union`` fields whole."""
    from graflo.architecture.contract.ingestion.model import IngestionModel
    from graflo.hq.db_writer import DBWriter

    whole = schema.model_copy(deep=True)
    core = whole.core_schema
    for vertex in core.vertex_config.vertices:
        for field in vertex.properties:
            if field.merge == "union":
                field.merge = "replace"
    for edge in core.edge_config.edges:
        for field in edge.properties:
            if field.merge == "union":
                field.merge = "replace"
    whole.finish_init()
    ingestion_model = IngestionModel(resources=[])
    ingestion_model.finish_init(whole.core_schema)
    return DBWriter(schema=whole, ingestion_model=ingestion_model)


def _doc(row: dict[str, Any]) -> dict[str, Any]:
    """A row's fields as written: its non-null fields, and null for each it clears."""
    cleared = row.pop(CLEARED, None) or ()
    return {**row_fields(row), **dict.fromkeys(cleared)}


def _upserts(
    con: Any, joins: list[TableJoin], kind: str, batch_size: int
) -> Iterator[GraphContainer]:
    for join in joins:
        if join.kind != kind:
            continue
        rows = join.upserts(con)
        if kind == "vertex":
            for batch in _batched((_doc(r) for r in rows), batch_size):
                yield GraphContainer(vertices={join.name: batch})
        else:
            yield from _edge_batches(join.edge_id, rows, batch_size, _doc)


def _edge_batches(
    edge_id: EdgeId, rows: Iterable[dict[str, Any]], batch_size: int, doc: Any
) -> Iterator[GraphContainer]:
    def triples() -> Iterator[tuple[dict[str, Any], dict[str, Any], dict[str, Any]]]:
        for row in rows:
            source, target = endpoints(row)
            yield source, target, doc(row)

    for batch in _batched(triples(), batch_size):
        yield GraphContainer(edges={edge_id: batch})


async def _write(
    writer: DBWriter, conn_conf: DBConfig, batches: Iterable[GraphContainer]
) -> None:
    for gc in batches:
        await writer._write_trusted_copy(gc, conn_conf)


def _delete_edges(
    con: Any,
    writer: DBWriter,
    conn_conf: DBConfig,
    schema: Schema,
    joins: list[TableJoin],
    diff: VersionDiff,
    batch_size: int,
) -> None:
    """Delete the edges *b* lacks, then write again *b*'s edges between their pairs.

    Edges are grouped by the edge that declares them: where a relation read
    from the data is stored as an attribute, a delete removes every relation's
    edges between a pair, so the survivors of every relation are written again.
    """
    ec = schema.core_schema.edge_config
    groups: dict[EdgeId, list[TableJoin]] = defaultdict(list)
    for join in joins:
        if join.kind == "edge":
            declared = ec.declared(join.edge_id)
            groups[join.edge_id if declared is None else declared.edge_id].append(join)
    for group in groups.values():
        deleting = [j for j in group if diff.edges[j.name].deleted]
        if not deleting:
            continue
        for join in deleting:
            pairs = (endpoints(row) for row in join.deletes(con))
            for batch in _batched(pairs, batch_size):
                writer.delete_edges(conn_conf, join.edge_id, batch)
        survivors = (
            gc
            for join in group
            for gone in deleting
            for gc in _edge_batches(
                join.edge_id, join.survivors(con, gone), batch_size, row_fields
            )
        )
        asyncio.run(_write(writer, conn_conf, survivors))


def _delete_vertices(
    con: Any,
    writer: DBWriter,
    conn_conf: DBConfig,
    joins: list[TableJoin],
    diff: VersionDiff,
    batch_size: int,
) -> None:
    """Delete the vertices *b* lacks, each given as *a* holds it.

    The whole row goes, not only its identity, so a key the target derives
    from more than the identity (a blank vertex's) is derived as it was written.
    """
    for join in joins:
        if join.kind != "vertex" or not diff.vertices[join.name].deleted:
            continue
        docs = (row_fields(row) for row in join.deletes(con))
        for batch in _batched(docs, batch_size):
            writer.delete_vertices(conn_conf, join.name, batch)


def _batched(items: Iterable[Any], size: int) -> Iterator[list[Any]]:
    batch: list[Any] = []
    for item in items:
        batch.append(item)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


__all__ = ["apply_diff", "apply_to_target", "held_version"]
