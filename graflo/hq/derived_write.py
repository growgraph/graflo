"""Write the elements of derived types.

A type marked ``derived`` is written by reconcile
(:func:`~graflo.link.reconcile.reconcile_derived`) only; every other write path
refuses it. This write takes vertices and edges of derived types and nothing
else, writes each whole by its key, and removes the ones it names, in the
graph-tables store (:func:`~graflo.hq.tables.parts.apply_derived`). The records
that cast a derived type stage it as a support instead, which
:meth:`~graflo.db.graph_tables.connection.GraphTablesConnection.supports` reads.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Any

from pydantic import Field

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.pipeline.runtime.stored_values import StoredForms
from graflo.architecture.schema.document import Schema
from graflo.connections.onto import DBConfig
from graflo.db.manager import write_run
from graflo.hq.container_write import copy_container, define_schema, edge_label
from graflo.hq.db_writer import apply_stamp, check_stamp
from graflo.hq.tables.parts import check_derived
from graflo.onto import DBType


class DerivedWriteReport(ConfigBaseModel):
    """What :func:`write_derived` wrote and removed."""

    target: str = Field(description="Connection type written to.")
    schema_defined: bool = Field(
        description="False when an existing definition was reused."
    )
    vertices: dict[str, int] = Field(description="Documents written per vertex type.")
    edges: dict[str, int] = Field(
        description="Edges written per edge, keyed ``source-relation-target``."
    )
    removed_vertices: dict[str, int] = Field(
        description="Key documents removed per vertex type."
    )
    removed_edges: dict[str, int] = Field(
        description="Endpoint pairs removed per edge, keyed ``source-relation-target``."
    )


async def write_derived(
    schema: Schema,
    container: GraphContainer,
    conn_conf: DBConfig,
    *,
    removed: GraphContainer | None = None,
    stamp: Mapping[str, Any] | None = None,
    recreate_schema: bool = False,
) -> DerivedWriteReport:
    """Write *container*'s derived vertices and edges, and remove *removed*'s.

    Args:
        schema: The maintained schema. Never mutated.
        container: Vertices and edges of derived types, each written whole by
            its key. Never mutated.
        conn_conf: The graph-tables store.
        removed: Key documents of derived vertices, and ``(source, target)``
            key documents of derived edges, to remove.
        stamp: Values of the schema's reserved properties, set on everything
            written; required when a written type has a reserved property.
        recreate_schema: Drop and redefine the schema instead of reusing it.

    Raises:
        DerivedWriteError: A type not marked ``derived``, named in the error,
            or one vertex written and removed; refused before anything is
            written.
        ValueError: The target is not graph tables, or the stamp does not set
            a reserved property a written type needs.
    """
    return await write_derived_groups(
        schema,
        [(container, stamp)],
        conn_conf,
        removed=removed,
        recreate_schema=recreate_schema,
    )


async def write_derived_groups(
    schema: Schema,
    groups: Sequence[tuple[GraphContainer, Mapping[str, Any] | None]],
    conn_conf: DBConfig,
    *,
    removed: GraphContainer | None = None,
    recreate_schema: bool = False,
) -> DerivedWriteReport:
    """As :func:`write_derived`, for *groups* of ``(container, stamp)``, in one version.

    *removed* is removed first; then each group is written under its stamp.
    Nothing is committed unless every group is written.

    Raises:
        DerivedWriteError: As for :func:`write_derived`, for any group.
        ValueError: As for :func:`write_derived`, for any group.
    """
    removed = removed if removed is not None else GraphContainer()
    for container, _ in groups:
        check_derived(schema, container, removed)
    if conn_conf.connection_type != DBType.GRAPH_TABLES:
        raise ValueError(
            "derived types are written into graph tables, which keep their "
            f"supports; the target is {conn_conf.connection_type}"
        )
    schema = schema.model_copy(deep=True)
    forms = StoredForms(
        schema.core_schema.vertex_config, schema.core_schema.edge_config
    )
    to_remove = copy_container(removed)
    forms.store_entities({**to_remove.vertices, **to_remove.edges})
    to_write: list[GraphContainer] = []
    for container, stamp in groups:
        written = copy_container(container)
        forms.store_entities({**written.vertices, **written.edges})
        check_stamp(written, schema, stamp)
        apply_stamp(written, schema, stamp)
        to_write.append(written)
    defined = await asyncio.to_thread(define_schema, schema, conn_conf, recreate_schema)

    def write() -> None:
        with write_run(conn_conf, schema, maintained=True) as db:
            if to_remove.vertices or to_remove.edges or not to_write:
                db.write_derived(GraphContainer(), to_remove)
            for written in to_write:
                db.write_derived(written, GraphContainer())

    await asyncio.to_thread(write)
    vertices: Counter[str] = Counter()
    edges: Counter[str] = Counter()
    for written in to_write:
        vertices.update({name: len(docs) for name, docs in written.vertices.items()})
        edges.update({edge_label(e): len(rows) for e, rows in written.edges.items()})
    return DerivedWriteReport(
        target=str(conn_conf.connection_type),
        schema_defined=defined,
        vertices=dict(vertices),
        edges=dict(edges),
        removed_vertices={name: len(docs) for name, docs in to_remove.vertices.items()},
        removed_edges={edge_label(e): len(rows) for e, rows in to_remove.edges.items()},
    )


__all__ = ["DerivedWriteReport", "write_derived", "write_derived_groups"]
