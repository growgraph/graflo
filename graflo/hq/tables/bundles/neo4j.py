"""A ``neo4j-admin database import full`` bundle: typed CSV, then indexes.

Each node file and relationship file gets a header file with Neo4j's
``name:type`` columns. Every node carries an ``:ID(<label>)`` column that is
not stored: the canonical text of its identity values, which relationships
name in ``:START_ID`` and ``:END_ID``. Identity properties stay ordinary
properties, as the online load stores them, so a composite identity needs
nothing more. Types come from the values the online load would send, so a
column holding two types is refused.

Rows are spooled while chunks arrive, since a CSV's columns are known only
once every row has been seen.
"""

from __future__ import annotations

import datetime as dt
import gzip
import io
import json
import math
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any, TextIO

from graflo.architecture.graph_types import Index
from graflo.architecture.schema import Schema
from graflo.db.bulk import BulkEdgeChunk, BulkVertexChunk, StoredEdgeId
from graflo.db.neo4j.schema_rules import schema_rule_statements
from graflo.hq.tables.bundles.base import BundleWriter, sh_quote
from graflo.onto import DBType
from graflo.util.typed_values import typed_key

#: Between the members of an array value; a value holding it is refused.
ARRAY_DELIMITER = "\x1f"
_INT64 = (-(2**63), 2**63 - 1)
#: Characters a label, relationship type or property name cannot hold in a
#: header or in the ``--nodes=<label>=<files>`` argument.
_HEADER_UNSAFE = set(":=,()'\"\n\r") | {ARRAY_DELIMITER}


class Neo4jBundleError(ValueError):
    """A value or a name the CSV import cannot carry as the online load stores it."""


def _scalar(value: Any) -> tuple[str, str]:
    """``(Neo4j type, cell text)`` of one non-null scalar."""
    if isinstance(value, bool):
        return "boolean", "true" if value else "false"
    if isinstance(value, int):
        if not _INT64[0] <= value <= _INT64[1]:
            raise Neo4jBundleError(f"integer out of 64-bit range: {value}")
        return "long", str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise Neo4jBundleError(f"a non-finite float cannot be imported: {value}")
        return "double", repr(value)
    if isinstance(value, str):
        return "string", value
    if isinstance(value, uuid.UUID):
        return "string", str(value)
    if isinstance(value, dt.datetime):
        kind = "localdatetime" if value.tzinfo is None else "datetime"
        return kind, value.isoformat()
    if isinstance(value, dt.date):
        return "date", value.isoformat()
    raise Neo4jBundleError(f"no Neo4j import type for a {type(value).__name__} value")


def cell(value: Any) -> tuple[str | None, str]:
    """``(Neo4j type, cell text)`` of a non-null value; the type is ``None`` for an empty list."""
    if not isinstance(value, list):
        return _scalar(value)
    kinds: set[str] = set()
    texts: list[str] = []
    for item in value:
        if item is None or isinstance(item, list):
            raise Neo4jBundleError(f"an array member cannot be {item!r}")
        kind, text = _scalar(item)
        if ARRAY_DELIMITER in text:
            raise Neo4jBundleError(f"an array member holds the delimiter: {text!r}")
        kinds.add(kind)
        texts.append(text)
    if len(kinds) > 1:
        raise Neo4jBundleError(f"an array mixes types {sorted(kinds)}: {value!r}")
    return (f"{kinds.pop()}[]" if kinds else None), ARRAY_DELIMITER.join(texts)


def check_name(name: str, what: str) -> str:
    """*name*, refused when a header or an import argument cannot hold it."""
    if not name or _HEADER_UNSAFE & set(name):
        raise Neo4jBundleError(
            f"{what} {name!r} cannot be imported: it is empty or holds one of "
            f"{sorted(_HEADER_UNSAFE)!r}"
        )
    return name


class _Table:
    """One node or relationship file: its spool and the types of its columns."""

    def __init__(self, spool: Path, id_columns: list[str]) -> None:
        self.spool = spool
        self.id_columns = id_columns
        self.types: dict[str, str | None] = {}
        self.rows = 0
        self._handle: TextIO | None = spool.open("w")

    def add(self, ids: list[str], props: dict[str, Any], where: str) -> None:
        cells: dict[str, str] = {}
        for name, value in props.items():
            if value is None:
                continue
            kind, text = cell(value)
            seen = self.types.get(name)
            if name not in self.types or seen is None:
                self.types[name] = kind if kind is not None else seen
            elif kind is not None and kind != seen:
                raise Neo4jBundleError(
                    f"{where}: property {name!r} holds both {seen} and {kind} values"
                )
            cells[name] = text
        assert self._handle is not None
        self._handle.write(json.dumps([ids, cells], ensure_ascii=False) + "\n")
        self.rows += 1

    def close(self) -> None:
        if self._handle is not None:
            self._handle.close()
            self._handle = None

    def write(self, header_path: Path, data_path: Path, where: str) -> None:
        """The header file and the gzipped data file, columns in first-seen order."""
        self.close()
        names = [check_name(n, f"{where}: property") for n in self.types]
        header = [
            *self.id_columns,
            *(f"{n}:{self.types[n] or 'string[]'}" for n in names),
        ]
        header_path.write_text(_csv_line(header))
        with (
            self.spool.open() as rows,
            data_path.open("wb") as raw,
            gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as gz,
            io.TextIOWrapper(gz, encoding="utf-8", newline="") as text,
        ):
            for line in rows:
                ids, cells = json.loads(line)
                text.write(_csv_line([*ids, *(cells.get(n) for n in names)]))
        self.spool.unlink()


def _csv_line(fields: Sequence[str | None]) -> str:
    """One CSV line: every value quoted, so an empty string differs from a null, left empty."""
    return (
        ",".join("" if f is None else '"' + f.replace('"', '""') + '"' for f in fields)
        + "\n"
    )


class Neo4jBundle(BundleWriter):
    """CSV files for ``neo4j-admin database import full``, plus ``indexes.cypher``."""

    target = "neo4j"
    flavor = DBType.NEO4J

    def __init__(self, out: Path, database: str) -> None:
        super().__init__(out, database)
        self._spool = out / ".spool"
        self._spool.mkdir(parents=True, exist_ok=True)
        self._nodes: dict[str, _Table] = {}
        self._rels: dict[StoredEdgeId, _Table] = {}
        self._schema: Schema | None = None

    def begin(self, schema: Schema) -> None:
        self._schema = schema

    def write_vertices(self, chunk: BulkVertexChunk) -> None:
        label = check_name(chunk.class_name, "label")
        table = self._nodes.get(label)
        if table is None:
            table = _Table(
                self._spool / f"n{len(self._nodes)}.jsonl", [f":ID({label})"]
            )
            self._nodes[label] = table
        for row in chunk.rows:
            key = typed_key(row.get(k) for k in chunk.match_keys)
            table.add([key], row, f"label {label}")

    def write_edges(self, chunk: BulkEdgeChunk) -> None:
        if chunk.relation_name is None:
            raise Neo4jBundleError(f"edge chunk {chunk.chunk_id} has no relation name")
        stored = chunk.stored_id
        table = self._rels.get(stored)
        if table is None:
            source = check_name(chunk.source_class, "label")
            target = check_name(chunk.target_class, "label")
            check_name(chunk.relation_name, "relationship type")
            table = _Table(
                self._spool / f"r{len(self._rels)}.jsonl",
                [f":START_ID({source})", f":END_ID({target})"],
            )
            self._rels[stored] = table
        where = f"relationship {chunk.relation_name}"
        for source_doc, target_doc, props in chunk.rows:
            ids = [
                typed_key(source_doc.get(k) for k in chunk.match_keys_source),
                typed_key(target_doc.get(k) for k in chunk.match_keys_target),
            ]
            table.add(ids, props or {}, where)

    def finish(self, schema: Schema) -> None:
        self._node_args: list[str] = []
        self._rel_args: list[str] = []
        for label, table in self._nodes.items():
            stem = self.file_stem("nodes", label)
            header, data = f"nodes/{stem}.header.csv", f"nodes/{stem}.csv.gz"
            table.write(self.path(header), self.path(data), f"label {label}")
            self._node_args.append(f"--nodes={sh_quote(f'{label}={header},{data}')}")
        for (source, relation, target), table in self._rels.items():
            assert relation is not None
            stem = self.file_stem("relationships", f"{source}__{relation}__{target}")
            header = f"relationships/{stem}.header.csv"
            data = f"relationships/{stem}.csv.gz"
            table.write(self.path(header), self.path(data), f"relationship {relation}")
            self._rel_args.append(
                f"--relationships={sh_quote(f'{relation}={header},{data}')}"
            )
        self._spool.rmdir()
        self.write_text("indexes.cypher", indexes_cypher(schema))
        self.write_text("import.sh", self._script(), executable=True)

    def _command(self) -> list[str]:
        return [
            "neo4j-admin database import full",
            "--id-type=string",
            "--multiline-fields=true",
            "--array-delimiter='\\31'",
            *self._node_args,
            *self._rel_args,
            '"$@"',
            sh_quote(self.database),
        ]

    def steps(self) -> list[str]:
        return [
            "./import.sh  # with the database stopped; extra neo4j-admin options pass through",
            (
                f"cypher-shell -d {sh_quote(self.database)} -f indexes.cypher  "
                "# once the database is started"
            ),
        ]

    def _script(self) -> str:
        command = " \\\n  ".join(self._command())
        return (
            "#!/bin/sh\n"
            f"# Full import of database {self.database!r} with neo4j-admin. Run it\n"
            "# where neo4j-admin runs, with the database stopped or new; then start\n"
            "# the database and create its indexes with indexes.cypher.\n"
            "set -eu\n"
            'cd "$(dirname "$0")"\n'
            f"{command}\n"
        )


def index_rules(schema: Schema) -> list[tuple[str, Index, bool, bool]]:
    """``(label or type, index, on nodes, is the identity)`` for every index the online load creates.

    Every vertex identity is unique, then each type's secondary indexes, then
    each edge's.
    """
    db = schema.resolve_db_aware(DBType.NEO4J)
    vc = db.vertex_config
    rules: list[tuple[str, Index, bool, bool]] = []
    for vertex in (v.name for v in schema.core_schema.vertex_config.vertices):
        indexes = list(schema.db_profile.vertex_secondary_indexes(vertex))
        identity = tuple(vc.identity_properties(vertex))
        if identity and identity not in {tuple(ix.properties) for ix in indexes}:
            indexes.insert(0, Index(properties=list(identity), unique=True))
        label = vc.vertex_dbname(vertex)
        for index in indexes:
            rules.append((label, index, True, tuple(index.properties) == identity))
    for edge in schema.core_schema.edge_config.values():
        relation = (
            schema.db_profile.edge_relation_name(
                edge.edge_id, default_relation=edge.relation
            )
            or edge.relation
        )
        if relation is None:
            continue
        for index in db.db_profile.edge_secondary_indexes(edge.edge_id):
            rules.append((relation, index, False, False))
    return rules


def indexes_cypher(schema: Schema) -> str:
    """``indexes.cypher``: the statements the online load runs once its data is in.

    A composite identity gets an index, with its uniqueness constraint left
    commented: Community edition refuses that constraint, and the online load
    falls back to the index there.
    """
    lines = ["// Indexes and constraints, as the online load creates them."]
    for name, index, on_nodes, is_identity in index_rules(schema):
        plain, constraint = schema_rule_statements(
            name, index, is_vertex_index=on_nodes
        )
        if constraint is None:
            lines.append(plain)
        elif is_identity and len(index.properties) > 1:
            lines.append(
                "// Enterprise edition: replace the next line with\n// " + constraint
            )
            lines.append(plain)
        else:
            lines.append(constraint)
    return "\n".join(lines) + "\n"


__all__ = ["Neo4jBundle", "Neo4jBundleError", "indexes_cypher"]
