"""An in-memory graph that implements the bulk writer protocol.

It applies the semantics the Cypher writers give their statements: a node is
its label and key, ``SET n = row`` drops nulls, and an edge is created between
existing endpoints. Registered in place of a backend, it lets a whole bulk run
be checked without a database.
"""

from __future__ import annotations

import json
from typing import Any, ClassVar

from graflo.connections.bulk import BulkConfig
from graflo.db.bulk import BulkCounts, BulkEdgeChunk, BulkPlan, BulkVertexChunk

Node = tuple[str, tuple]


def _props(row: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if v is not None}


class MemoryGraph:
    """One graph per config ``uri``, shared by every connection to it."""

    graphs: ClassVar[dict[str, dict[str, Any]]] = {}
    supports_bulk_load = True
    bulk_dense_ids = False
    bulk_partition_edges = False

    def __init__(self, config: Any) -> None:
        self.state = self.graphs.setdefault(str(config.uri), {"nodes": {}, "edges": []})

    def close(self) -> None:
        pass

    def abandon(self) -> None:
        """A database writes as it goes: a failed block leaves nothing pending."""

    # A database writes as it goes: a run of writes needs nothing.
    def begin_run(
        self,
        schema: Any,
        *,
        rebuild: bool = False,
        maintained: bool | None = None,
        scope: Any = None,
        resume_in: Any = None,
    ) -> None:
        pass

    def checkpoint_run(self) -> None:
        return None

    def end_run(self, *, commit: bool) -> None:
        return None

    # -- reading ------------------------------------------------------------

    @classmethod
    def export(cls, uri: str) -> dict[str, list[str]]:
        """Every node and edge of the graph at *uri*, as sorted canonical JSON."""
        state = cls.graphs[uri]
        nodes = sorted(
            json.dumps([label, props], sort_keys=True, default=str)
            for (label, _), props in state["nodes"].items()
        )
        edges = sorted(
            json.dumps(
                [
                    e["rel"],
                    e["s"][0],
                    list(e["s"][1]),
                    e["t"][0],
                    list(e["t"][1]),
                    e["props"],
                ],
                sort_keys=True,
                default=str,
            )
            for e in state["edges"]
        )
        return {"nodes": nodes, "edges": edges}

    def fetch_all_docs(self, class_name: str, **_: Any) -> list[dict[str, Any]]:
        return [
            dict(p)
            for (label, _k), p in self.state["nodes"].items()
            if label == class_name
        ]

    def fetch_all_edges(
        self, source_class: str, target_class: str, relation_name: str | None, **_: Any
    ) -> list[list[dict[str, Any]]]:
        nodes = self.state["nodes"]
        return [
            [dict(nodes[e["s"]]), dict(nodes[e["t"]]), dict(e["props"])]
            for e in self.state["edges"]
            if (e["s"][0], e["rel"], e["t"][0])
            == (source_class, relation_name, target_class)
        ]

    def _node(self, label: str, keys: list[str], row: dict[str, Any]) -> Node:
        return (label, tuple(row.get(k) for k in keys))

    # -- bulk -----------------------------------------------------------------

    def bulk_begin(self, schema, cfg: BulkConfig, *, recreate=False, resume=False):
        if not resume and self.state["nodes"] and not recreate:
            raise ValueError("graph is not empty")
        return BulkPlan()

    def bulk_write_vertices(self, schema, chunk: BulkVertexChunk) -> None:
        for row in chunk.rows:
            self.state["nodes"][self._node(chunk.class_name, chunk.match_keys, row)] = (
                _props(row)
            )

    def bulk_prepare_edges(self, schema) -> None:
        pass

    def bulk_write_edges(self, schema, chunk: BulkEdgeChunk) -> None:
        assert chunk.relation_name is not None
        for source, target, props in chunk.rows:
            self._create(
                chunk.relation_name,
                self._node(chunk.source_class, chunk.match_keys_source, source),
                self._node(chunk.target_class, chunk.match_keys_target, target),
                props,
            )

    def bulk_finish(self, schema) -> BulkCounts:
        vertices: dict[str, int] = {}
        for label, _ in self.state["nodes"]:
            vertices[label] = vertices.get(label, 0) + 1
        edges: dict[Any, int] = {}
        for e in self.state["edges"]:
            key = (e["s"][0], e["rel"], e["t"][0])
            edges[key] = edges.get(key, 0) + 1
        return BulkCounts(vertices=vertices, edges=edges)

    def _create(self, rel: str, s: Node, t: Node, props: dict[str, Any]) -> None:
        if s in self.state["nodes"] and t in self.state["nodes"]:
            self.state["edges"].append(
                {"rel": rel, "s": s, "t": t, "props": _props(props)}
            )
