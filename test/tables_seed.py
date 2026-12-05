"""Seed a graph-tables store with a graph, as one version."""

from __future__ import annotations

from pathlib import Path

from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.schema import Schema
from graflo.hq.tables.store import TablesStore
from graflo.hq.tables.writer import VersionWriter


def seed(root: Path, schema: Schema, gc: GraphContainer) -> str:
    """Write *gc* into the store at *root* under *schema*; the new version's id."""
    run = VersionWriter(TablesStore(root), schema)
    try:
        run.stage(gc)
    except BaseException:
        run.abort()
        raise
    return run.commit().id
