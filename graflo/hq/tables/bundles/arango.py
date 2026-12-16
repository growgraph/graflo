"""An ``arangoimport`` bundle: JSON Lines per collection, with arangosh scripts.

The documents are the ones the online bulk load posts to ``/_api/import``,
encoded the same way: vertices carry the ``_key`` their identity gives, edges
``_key``, ``_from`` and ``_to``. ``schema.js`` creates the database, the
collections and the named graphs as the online load defines them;
``indexes.js`` creates the indexes the online load builds once its data is in.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, TextIO, cast

from graflo.architecture.graph_types import Index, IndexType
from graflo.architecture.schema import Schema
from graflo.db.arango.bulk import import_line
from graflo.db.arango.keys import edge_documents, vertex_documents
from graflo.db.bulk import BulkEdgeChunk, BulkVertexChunk
from graflo.hq.tables.bundles.base import BundleWriter, sh_quote
from graflo.onto import DBType


class ArangoBundle(BundleWriter):
    """JSON Lines for ``arangoimport``, plus ``schema.js`` and ``indexes.js``."""

    target = "arango"
    flavor = DBType.ARANGO

    def __init__(self, out: Path, database: str) -> None:
        super().__init__(out, database)
        self._files: dict[str, tuple[str, TextIO]] = {}
        self._rows: dict[str, int] = {}

    def _append(self, collection: str, docs: list[dict[str, Any]]) -> None:
        entry = self._files.get(collection)
        if entry is None:
            relative = f"collections/{self.file_stem('collections', collection)}.jsonl"
            entry = (relative, self.path(relative).open("w"))
            self._files[collection] = entry
        handle = entry[1]
        for doc in docs:
            handle.write(import_line(doc) + "\n")
        self._rows[collection] = self._rows.get(collection, 0) + len(docs)

    def write_vertices(self, chunk: BulkVertexChunk) -> None:
        self._append(
            chunk.class_name,
            vertex_documents(chunk.rows, chunk.match_keys, strict=True),
        )

    def write_edges(self, chunk: BulkEdgeChunk) -> None:
        docs = edge_documents(
            chunk.rows,
            chunk.source_class,
            chunk.target_class,
            chunk.match_keys_source,
            chunk.match_keys_target,
            chunk.relation_name,
            chunk.merge_properties,
            strict=True,
            fuse=False,
        )
        collection = (
            chunk.collection_name or f"{chunk.source_class}_{chunk.target_class}_edges"
        )
        self._append(collection, docs)

    def finish(self, schema: Schema) -> None:
        for _, handle in self._files.values():
            handle.close()
        self.write_text("schema.js", schema_js(schema, self.database))
        self.write_text("indexes.js", indexes_js(schema, self.database))
        self.write_text("import.sh", self._script(), executable=True)

    def _imports(self) -> list[str]:
        db = sh_quote(self.database)
        return [
            f"arangoimport --server.database {db} --collection {sh_quote(collection)} "
            f'--file {sh_quote(relative)} --type jsonl --create-collection false "$@"'
            for collection, (relative, _) in self._files.items()
            if self._rows.get(collection)
        ]

    def steps(self) -> list[str]:
        return [
            "./import.sh  # extra options (endpoint, credentials) pass to every tool"
        ]

    def _script(self) -> str:
        return "\n".join(
            [
                "#!/bin/sh",
                f"# Import into ArangoDB database {self.database!r}: collections and",
                "# graphs, then the documents, then the indexes. Every option given",
                "# (--server.endpoint, --server.username, ...) goes to each tool.",
                "set -eu",
                'cd "$(dirname "$0")"',
                'arangosh --server.database _system --javascript.execute schema.js "$@"',
                *self._imports(),
                'arangosh --server.database _system --javascript.execute indexes.js "$@"',
                "",
            ]
        )


def _js(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False)


def schema_plan(
    schema: Schema,
) -> tuple[list[str], dict[str, tuple[list[str], dict[str, tuple[str, str]]]]]:
    """The collections and named graphs the online load creates.

    Returns:
        ``(collections outside any graph, {graph: (vertex collections it
        holds, {edge collection: (source collection, target collection)})})``.
        A vertex collection belongs to the first graph that names it; an edge
        collection keeps the endpoints of the first edge that declares it.
    """
    db = schema.resolve_db_aware(DBType.ARANGO)
    vc = db.vertex_config
    graphs: dict[str, tuple[list[str], dict[str, tuple[str, str]]]] = {}
    placed: set[str] = set()
    for item in db.edge_config.values():
        name = db.edge_config.runtime(item).graph_name()
        if not name:
            continue
        members, _ = graphs.setdefault(name, ([], {}))
        for vertex in (item.source, item.target):
            collection = vc.vertex_dbname(vertex)
            if collection not in placed:
                placed.add(collection)
                members.append(collection)
    connected = db.edge_config.vertices
    standalone = [
        vc.vertex_dbname(v.name)
        for v in schema.core_schema.vertex_config.vertices
        if v.name not in connected and vc.vertex_dbname(v.name) not in placed
    ]
    for item in schema.core_schema.edge_config.values():
        runtime = db.edge_config.runtime(item)
        for variant in runtime.physical_variants():
            name = cast(str | None, variant.get("graph_name"))
            collection = cast(str | None, variant.get("storage_name"))
            if not name or not collection:
                continue
            _, edges = graphs.setdefault(name, ([], {}))
            edges.setdefault(
                collection, (runtime.source_storage, runtime.target_storage)
            )
    return standalone, graphs


def schema_js(schema: Schema, database: str) -> str:
    """``schema.js``: the database, its collections and graphs; run against ``_system``."""
    standalone, graphs = schema_plan(schema)
    lines = [
        "// Collections and graphs, as the online load creates them.",
        'const gm = require("@arangodb/general-graph");',
        f"const name = {_js(database)};",
        "if (!db._databases().includes(name)) { db._createDatabase(name); }",
        "db._useDatabase(name);",
    ]
    for collection in standalone:
        lines.append(
            f"if (!db._collection({_js(collection)})) {{ db._create({_js(collection)}); }}"
        )
    for graph, (members, edges) in graphs.items():
        in_edges = {c for pair in edges.values() for c in pair}
        orphans = [c for c in members if c not in in_edges]
        relations = ", ".join(
            f"gm._relation({_js(edge)}, [{_js(source)}], [{_js(target)}])"
            for edge, (source, target) in edges.items()
        )
        lines.append(
            f"if (!gm._exists({_js(graph)})) {{ gm._create({_js(graph)}, "
            f"[{relations}], {_js(orphans)}); }}"
        )
    return "\n".join(lines) + "\n"


def index_data(index: Index) -> dict[str, Any] | None:
    """The definition ``ensureIndex`` takes for *index*, as the online load creates it."""
    if index.type in (IndexType.PERSISTENT, IndexType.HASH):
        return dict(index.db_form(DBType.ARANGO))
    if index.type == IndexType.SKIPLIST:
        return {"type": "skiplist", "fields": index.properties, "unique": index.unique}
    if index.type == IndexType.FULLTEXT:
        return {"type": "fulltext", "fields": index.properties}
    return None


def index_plan(schema: Schema) -> list[tuple[str, dict[str, Any]]]:
    """``(collection, definition)`` for every index the online load builds after its data.

    Each vertex identity first, then each vertex type's secondary indexes
    whose fields no index of the collection covers yet, then each edge
    collection's.
    """
    db = schema.resolve_db_aware(DBType.ARANGO)
    vc = db.vertex_config
    plan: list[tuple[str, dict[str, Any]]] = []
    covered: dict[str, set[tuple[str, ...]]] = {}
    names = [v.name for v in schema.core_schema.vertex_config.vertices]
    for vertex in names:
        collection = vc.vertex_dbname(vertex)
        covered[collection] = {("_key",)}
        identity = vc.index(vertex)
        if identity.properties and identity.properties != ["_key"]:
            data = index_data(identity)
            if data is not None:
                plan.append((collection, data))
                covered[collection].add(tuple(identity.properties))
    for vertex in names:
        collection = vc.vertex_dbname(vertex)
        for index in schema.db_profile.vertex_secondary_indexes(vertex):
            if tuple(index.properties) in covered[collection]:
                continue
            data = index_data(index)
            if data is not None:
                plan.append((collection, data))
    for edge in schema.core_schema.edge_config.values():
        for variant in db.edge_config.runtime(edge).physical_variants():
            collection = cast(str | None, variant.get("storage_name"))
            if not collection:
                continue
            for index in cast(list[Index], variant.get("indexes", [])):
                data = index_data(index)
                if data is not None:
                    plan.append((collection, data))
    return plan


def indexes_js(schema: Schema, database: str) -> str:
    """``indexes.js``: the indexes, created once the documents are in; run against ``_system``."""
    lines = [
        "// Indexes, as the online load creates them once its data is in.",
        f"db._useDatabase({_js(database)});",
    ]
    for collection, data in index_plan(schema):
        lines.append(f"db._collection({_js(collection)}).ensureIndex({_js(data)});")
    return "\n".join(lines) + "\n"


__all__ = ["ArangoBundle", "index_plan", "indexes_js", "schema_js", "schema_plan"]
