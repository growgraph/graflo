"""A TigerGraph bundle: delimited files for loading jobs, with GSQL scripts.

The files hold the lines the online bulk load posts to its loading job,
encoded by the same functions. ``schema.gsql`` creates the graph, its types
and its indexes as the online load does; ``jobs.gsql`` defines two loading
jobs, vertices and then edges, so every edge finds its endpoints. A row the
loader cannot read (text holding a newline, a control character or the
separator) is written as a REST++ upsert payload instead, as the online load
upserts it.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, BinaryIO

from graflo.architecture.schema import Schema
from graflo.connections.onto import TigergraphConfig
from graflo.db.bulk import BulkEdgeChunk, BulkVertexChunk
from graflo.db.tigergraph.data_ops import edge_upsert_payloads, vertex_upsert_payload
from graflo.db.tigergraph.document_utils import json_serializer_alias
from graflo.db.tigergraph.loading_job import (
    LoadingJob,
    create_job_gsql,
    edge_line,
    loading_job,
    vertex_line,
)
from graflo.db.tigergraph.name_validation import validate_tigergraph_schema_name
from graflo.db.tigergraph.schema_ddl import SchemaDdlBuilder, vertex_index_job
from graflo.hq.tables.bundles.base import BundleWriter
from graflo.onto import DBType


class TigerGraphBundle(BundleWriter):
    """Loading-job files, ``schema.gsql``, ``jobs.gsql`` and ``load.sh``."""

    target = "tigergraph"
    flavor = DBType.TIGERGRAPH

    def __init__(self, out: Path, database: str) -> None:
        validate_tigergraph_schema_name(database, "graph")
        super().__init__(out, database)
        self._job: LoadingJob | None = None
        self._data: dict[str, BinaryIO] = {}
        self._upserts: dict[str, list[tuple[str, str]]] = {"vertices": [], "edges": []}

    @property
    def job(self) -> LoadingJob:
        assert self._job is not None, "begin() was not called"
        return self._job

    def begin(self, schema: Schema) -> None:
        self._job = loading_job(schema, self.database)
        for var in self._file_vars():
            self._data[var] = self.path(f"data/{var}.dat").open("wb")

    def _file_vars(self) -> list[str]:
        return [v.file_var for v in self.job.vertices] + [
            e.file_var for e in self.job.edges
        ]

    def _upsert(self, kind: str, payload: dict[str, Any], query: str) -> None:
        relative = f"upserts/{kind}-{len(self._upserts[kind]):05d}.json"
        self.write_text(relative, json.dumps(payload, default=json_serializer_alias))
        self._upserts[kind].append((relative, query))

    def write_vertices(self, chunk: BulkVertexChunk) -> None:
        load = self.job.vertex(chunk.class_name)
        handle = self._data[load.file_var]
        unreadable: list[dict[str, Any]] = []
        for doc in chunk.rows:
            line = vertex_line(load, doc)
            if line is None:
                unreadable.append(doc)
            else:
                handle.write(line)
        if unreadable:
            types = {c.name: c.gsql_type for c in load.columns}
            payload = vertex_upsert_payload(
                unreadable, load.vertex_type, tuple(chunk.match_keys), types
            )
            self._upsert("vertices", payload, "new_vertex_only=true")

    def write_edges(self, chunk: BulkEdgeChunk) -> None:
        load = self.job.edge(chunk.stored_id)
        handle = self._data[load.file_var]
        unreadable: list[tuple[dict, dict, dict]] = []
        for row in chunk.rows:
            line = edge_line(
                load, row, chunk.match_keys_source, chunk.match_keys_target
            )
            if line is None:
                unreadable.append(row)
            else:
                handle.write(line)
        if unreadable:
            types = {c.name: c.gsql_type for c in load.columns}
            for payload in edge_upsert_payloads(
                unreadable,
                load.source_type,
                load.target_type,
                load.edge_type,
                tuple(chunk.match_keys_source),
                tuple(chunk.match_keys_target),
                types,
            ):
                self._upsert("edges", payload, "vertex_must_exist=true")

    def finish(self, schema: Schema) -> None:
        for handle in self._data.values():
            handle.close()
        self.write_text("schema.gsql", self._schema_gsql(schema))
        self.write_text("jobs.gsql", self._jobs_gsql())
        self.write_text("load.sh", self._script(), executable=True)

    # -- scripts ----------------------------------------------------------------

    def _split(self) -> list[tuple[str, LoadingJob]]:
        """The vertex job and the edge job, each only when it has a file."""
        base = f"graflo_bundle_{self.database}"
        jobs = [
            (
                "vertices",
                self.job.model_copy(update={"name": f"{base}_vertices", "edges": ()}),
            ),
            (
                "edges",
                self.job.model_copy(update={"name": f"{base}_edges", "vertices": ()}),
            ),
        ]
        return [(kind, job) for kind, job in jobs if job.vertices or job.edges]

    def _schema_gsql(self, schema: Schema) -> str:
        graph = self.database
        builder = SchemaDdlBuilder()
        vertex_stmts, edge_stmts = builder.schema_statements(schema)
        max_job_size = TigergraphConfig.model_fields["max_job_size"].default
        parts = [f"CREATE GRAPH {graph}()"]
        parts += [
            gsql
            for _, gsql in builder.schema_change_jobs(
                graph, vertex_stmts, edge_stmts, max_job_size
            )
        ]
        vc = schema.resolve_db_aware(DBType.TIGERGRAPH).vertex_config
        for vertex in schema.core_schema.vertex_config.vertices:
            for index in schema.db_profile.vertex_secondary_indexes(vertex.name):
                job = vertex_index_job(graph, vc.vertex_dbname(vertex.name), index)
                if job is not None:
                    parts += [job[1], job[2]]
        return "\n".join(parts) + "\n"

    def _jobs_gsql(self) -> str:
        parts = [f"USE GRAPH {self.database}"]
        parts += [create_job_gsql(job) for _, job in self._split()]
        return "\n".join(parts) + "\n"

    def _run(self, job: LoadingJob) -> str:
        files = [v.file_var for v in job.vertices] + [e.file_var for e in job.edges]
        using = ", ".join(f'{var}=\\"$BUNDLE_DIR/data/{var}.dat\\"' for var in files)
        return f'$GSQL -g {self.database} "RUN LOADING JOB {job.name} USING {using}"'

    def steps(self) -> list[str]:
        return [
            (
                "./load.sh  # on a TigerGraph server, as a user who can run gsql; "
                "GSQL, RESTPP_URL and RESTPP_TOKEN may be set"
            )
        ]

    def _script(self) -> str:
        lines = [
            "#!/bin/sh",
            f"# Load graph {self.database!r} into TigerGraph: the schema, then the",
            "# vertices, then the edges. Run it on a server of the cluster: the",
            "# loading jobs read the files from this directory. GSQL is the gsql",
            "# command (with its options), RESTPP_URL the REST++ endpoint and",
            "# RESTPP_TOKEN a token, for rows the loader cannot read.",
            "set -eu",
            'BUNDLE_DIR=$(cd "$(dirname "$0")" && pwd)',
            'cd "$BUNDLE_DIR"',
            "GSQL=${GSQL:-gsql}",
            "RESTPP_URL=${RESTPP_URL:-http://localhost:14240/restpp}",
            "upsert() {",
            '  if [ -n "${RESTPP_TOKEN:-}" ]; then',
            (
                '    curl -sSf -X POST -H "Authorization: Bearer $RESTPP_TOKEN" '
                f'--data-binary "@$2" "$RESTPP_URL/graph/{self.database}?$1"'
            ),
            "  else",
            f'    curl -sSf -X POST --data-binary "@$2" "$RESTPP_URL/graph/{self.database}?$1"',
            "  fi",
            "  echo",
            "}",
            "$GSQL schema.gsql",
            "$GSQL jobs.gsql",
        ]
        for kind, job in self._split():
            lines.append(self._run(job))
            lines += [f"upsert {query} {path}" for path, query in self._upserts[kind]]
        return "\n".join(lines) + "\n"


__all__ = ["TigerGraphBundle"]
