import os
import subprocess
import sys
from pathlib import Path
from types import MethodType, SimpleNamespace
from typing import Any, cast

import pytest

from graflo.architecture.contract.ingestion.steps import EdgeActorConfig
from graflo.architecture.graph_types import EdgeId
from graflo.architecture.pipeline.runtime.actor import (
    EdgeActor,
    VertexRouterActor,
)
from graflo.architecture.pipeline.runtime.actor.wrapper import ActorWrapper
from graflo.architecture.schema.context.graph import SchemaGraph
from graflo.architecture.schema.edge import Edge
from graflo.plot import plotter as plotter_module
from graflo.plot.dot import DotGraph
from graflo.plot.plotter import (
    ACTOR_STYLE_BY_CLASS,
    NODE_STYLE_BY_TYPE,
    AuxNodeType,
    ManifestPlotter,
    assemble_tree,
    partition_color_palette,
)


class _EdgeConfigStub:
    def __init__(self, edges: dict):
        self._edges = edges

    def items(self):
        return self._edges.items()

    @property
    def edges(self):
        """As a real ``EdgeConfig`` exposes them, which is what SchemaGraph reads."""
        return list(self._edges.values())


class _VertexConfigStub:
    def __init__(
        self,
        vertex_set: set[str],
        identity_by_vertex: dict[str, list[str]] | None = None,
        property_names_by_vertex: dict[str, list[str]] | None = None,
    ):
        self.vertex_set = vertex_set
        self._identity_by_vertex = identity_by_vertex or {}
        self._property_names_by_vertex = property_names_by_vertex or {}

    def identity_properties(self, vertex_name: str) -> list[str]:
        return self._identity_by_vertex.get(vertex_name, [])

    def property_names(self, vertex_name: str) -> list[str]:
        return self._property_names_by_vertex.get(vertex_name, [])


class _Capture:
    """What a plot handed to the writer: the networkx graph, its DOT, the draws."""

    def __init__(self) -> None:
        self.graph: Any = None
        self.dot: DotGraph | None = None
        self.draws: list[dict[str, Any]] = []

    def subgraph_names(self) -> set[str]:
        assert self.dot is not None
        return {subgraph.name for subgraph in self.dot.subgraphs}


def _capture(monkeypatch) -> _Capture:
    """Record what the plotter draws instead of rendering it."""
    captured = _Capture()

    def _to_dot(graph):
        captured.graph = graph
        captured.dot = DotGraph.from_networkx(graph)
        return captured.dot

    def _draw(dot, path, **kwargs):
        captured.draws.append({"path": str(Path(path)), "dot": dot, **kwargs})
        return Path(path)

    monkeypatch.setattr(plotter_module, "to_dot", _to_dot)
    monkeypatch.setattr(plotter_module, "draw", _draw)
    return captured


class _ActorWrapperStub:
    def __init__(self, edges):
        self._edges = edges

    def fetch_actors(self, _depth, _acc):
        return (None, None, None, self._edges)


def _build_plotter(
    configured_edges: dict,
    vertex_set: set[str],
    identity_by_vertex: dict[str, list[str]] | None = None,
    property_names_by_vertex: dict[str, list[str]] | None = None,
) -> ManifestPlotter:
    plotter = ManifestPlotter.__new__(ManifestPlotter)
    plotter.output_format = "pdf"
    plotter.output_dpi = None
    plotter.fig_path = "."
    plotter.engine = "dot"
    plotter.unflatten = False
    plotter.name = "test_schema"
    cast(Any, plotter).schema = SimpleNamespace(
        metadata=SimpleNamespace(name="test_schema"),
        core_schema=SimpleNamespace(
            edge_config=_EdgeConfigStub(configured_edges),
            vertex_config=_VertexConfigStub(
                vertex_set=vertex_set,
                identity_by_vertex=identity_by_vertex,
                property_names_by_vertex=property_names_by_vertex,
            ),
        ),
    )
    cast(Any, plotter).ingestion_model = SimpleNamespace(resources=[])
    # `__init__` is bypassed here, so the adjacency index it builds is built
    # explicitly -- `plot_vertices` reads the schema through it rather than
    # walking `vertex_config` / `edge_config` a second time.
    cast(Any, plotter).schema_graph = SchemaGraph.from_schema(cast(Any, plotter).schema)
    return plotter


def test_vertex_figure_filters_unknown_endpoints_and_logs_error(monkeypatch, caplog):
    configured_edge = Edge.from_dict({"source": "a", "target": "b", "relation": "ab"})
    discovered_invalid_edge = Edge.from_dict({"source": "ghost", "target": "a"})

    plotter = _build_plotter(
        configured_edges={configured_edge.edge_id: configured_edge},
        vertex_set={"a", "b"},
    )
    monkeypatch.setattr(
        plotter,
        "_discover_edges_from_resources",
        lambda: (
            {discovered_invalid_edge.edge_id: discovered_invalid_edge},
            {},
            {},
        ),
    )

    captured = _capture(monkeypatch)

    with caplog.at_level("ERROR"):
        plotter.plot_vertices(include_all_vertices=False)

    graph = captured.graph
    assert "vertex:ghost" not in graph.nodes
    assert ("vertex:a", "vertex:b", 0) in graph.edges
    assert "ignored 1 edge(s) with unknown vertices" in caplog.text


def test_vertex_figure_preserves_labels_and_partition_grouping(monkeypatch):
    edge_ab_actor = EdgeActor(
        EdgeActorConfig.model_validate(
            {"from": "a", "to": "b", "relation_field": "edge_kind"}
        )
    )
    edge_bc_actor = EdgeActor(
        EdgeActorConfig.model_validate(
            {"from": "b", "to": "c", "relation_from_key": True}
        )
    )
    edge_ab = edge_ab_actor.edge
    edge_bc = edge_bc_actor.edge
    assert edge_ab is not None
    assert edge_bc is not None

    plotter = _build_plotter(
        configured_edges={},
        vertex_set={"a", "b", "c"},
    )
    plotter.ingestion_model = cast(
        Any,
        SimpleNamespace(resources=[SimpleNamespace(name="r1", pipeline=[])]),
    )

    def _discover_edges(
        self: ManifestPlotter,
    ) -> tuple[dict[EdgeId, Edge], dict[EdgeId, str], dict[EdgeId, bool]]:
        discovered = {
            edge_ab.edge_id: edge_ab,
            edge_bc.edge_id: edge_bc,
        }
        relation_source = {edge_ab.edge_id: "edge_kind"}
        relation_from_key = {edge_bc.edge_id: True}
        return discovered, relation_source, relation_from_key

    monkeypatch.setattr(
        plotter,
        "_discover_edges_from_resources",
        MethodType(_discover_edges, plotter),
    )

    captured = _capture(monkeypatch)

    plotter.plot_vertices(
        include_all_vertices=False,
        partition={"a": "left", "b": "left", "c": "right"},
        color_by_partition=True,
        group_by_partition=True,
    )

    graph = captured.graph
    assert graph.edges["vertex:a", "vertex:b", 0]["label"] == "[edge_kind]"
    assert graph.edges["vertex:b", "vertex:c", 0]["label"] == "[key]"
    assert graph.nodes["vertex:a"]["fillcolor"]
    assert graph.nodes["vertex:c"]["fillcolor"]

    subgraph_names = captured.subgraph_names()
    assert "cluster_partition_left" in subgraph_names
    assert "cluster_partition_right" in subgraph_names


def test_manifest_plotter_requires_manifest_or_config():
    with pytest.raises(ValueError, match="requires either `config_filename`"):
        ManifestPlotter(config_filename=None, graph_manifest=None)


def test_vertex_figure_file_carries_the_schema_version(monkeypatch):
    configured_edge = Edge.from_dict({"source": "a", "target": "b", "relation": "ab"})
    plotter = _build_plotter(
        configured_edges={configured_edge.edge_id: configured_edge},
        vertex_set={"a", "b"},
    )
    plotter.schema.metadata.version = "2.3.4"
    monkeypatch.setattr(
        plotter,
        "_discover_edges_from_resources",
        lambda: ({}, {}, {}),
    )
    captured = _capture(monkeypatch)
    plotter.plot_vertices(include_all_vertices=False)

    assert captured.draws[0]["path"] == "test_schema-v2.3.4.vertices.pdf"


def test_properties_figure_file_carries_the_schema_version(monkeypatch):
    plotter = _build_plotter(
        configured_edges={},
        vertex_set={"a"},
        identity_by_vertex={"a": ["id"]},
        property_names_by_vertex={"a": ["id", "name"]},
    )
    plotter.schema.metadata.version = "2.3.4"
    captured = _capture(monkeypatch)
    plotter.plot_properties()

    assert captured.draws[0]["path"] == "test_schema-v2.3.4.properties.pdf"


def test_assemble_tree_styles_router_actor_classes():
    router_edge = (
        "root",
        "dynamic_edge",
        {"class": VertexRouterActor, "level": 0, "label": "router"},
        {"class": EdgeActor, "level": 1, "label": "edge"},
    )
    actor_wrapper_stub = _ActorWrapperStub([router_edge])

    graph = assemble_tree(cast(ActorWrapper, actor_wrapper_stub))

    # Nodes are named by level, class and label, not by the actors' hashes,
    # which change from one process to the next.
    router = graph.nodes["0:VertexRouterActor:router"]
    edge = graph.nodes["1:EdgeActor:edge"]
    assert router["fillcolor"] == ACTOR_STYLE_BY_CLASS[VertexRouterActor]["fillcolor"]
    assert router["style"] == "filled,diagonals"
    assert edge["fillcolor"] == ACTOR_STYLE_BY_CLASS[EdgeActor]["fillcolor"]


# ── legends ─────────────────────────────────────────────────────────────────


def _legend(dot: DotGraph) -> list[tuple[str, dict[str, str]]]:
    """The legend's entries as ``(label, node attributes)``, top to bottom."""
    (legend,) = [sg for sg in dot.subgraphs if sg.name == "cluster_legend"]
    return [(dot.nodes[node]["label"], dot.nodes[node]) for node in legend.nodes]


def _chain_plotter(monkeypatch) -> ManifestPlotter:
    edges = [
        Edge.from_dict({"source": "a", "target": "b"}),
        Edge.from_dict({"source": "b", "target": "c"}),
    ]
    plotter = _build_plotter(
        configured_edges={edge.edge_id: edge for edge in edges},
        vertex_set={"a", "b", "c"},
    )
    monkeypatch.setattr(plotter, "_discover_edges_from_resources", lambda: ({}, {}, {}))
    return plotter


def test_plain_vertex_figure_has_no_one_entry_legend(monkeypatch):
    plotter = _chain_plotter(monkeypatch)
    captured = _capture(monkeypatch)

    plotter.plot_vertices()

    # Every node is a vertex type: a key with one entry would tell nothing.
    assert "cluster_legend" not in captured.subgraph_names()
    vertex_fill = NODE_STYLE_BY_TYPE[AuxNodeType.VERTEX]["fillcolor"]
    fills = {captured.graph.nodes[n]["fillcolor"] for n in captured.graph.nodes}
    assert fills == {vertex_fill}


def test_vertex_figure_coloured_by_level_has_a_legend_entry_per_level(monkeypatch):
    plotter = _chain_plotter(monkeypatch)
    captured = _capture(monkeypatch)

    plotter.plot_vertices(group_by_inferred_level=True, color_by_partition=True)

    entries = _legend(captured.draws[0]["dot"])
    assert [label for label, _ in entries] == [
        "level 0 (sources)",
        "level 1",
        "level 2",
    ]
    graph = captured.graph
    for vertex, (_, attrs) in zip(("a", "b", "c"), entries):
        assert graph.nodes[f"vertex:{vertex}"]["fillcolor"] == attrs["fillcolor"]


def test_group_colours_never_reuse_a_node_fill():
    fills = {style["fillcolor"] for style in NODE_STYLE_BY_TYPE.values()}
    fills |= {style["fillcolor"] for style in ACTOR_STYLE_BY_CLASS.values()}
    assert not set(partition_color_palette) & fills


def test_vertex_figure_partition_legend_lists_only_drawn_groups(monkeypatch):
    plotter = _chain_plotter(monkeypatch)
    captured = _capture(monkeypatch)

    plotter.plot_vertices(
        partition={"a": "left", "b": "left", "c": "right", "ghost": "unused"},
        color_by_partition=True,
    )

    labels = [label for label, _ in _legend(captured.draws[0]["dot"])]
    assert labels == ["left", "right"]


def test_properties_figure_legend_keys_identity_and_other_properties(monkeypatch):
    plotter = _build_plotter(
        configured_edges={},
        vertex_set={"a"},
        identity_by_vertex={"a": ["id"]},
        # More than PROPERTIES_IN_A_ROW, so the properties are staggered too.
        property_names_by_vertex={"a": ["id", *(f"f{i}" for i in range(9))]},
    )
    captured = _capture(monkeypatch)

    plotter.plot_properties()

    dot = captured.draws[0]["dot"]
    entries = dict(_legend(dot))
    assert list(entries) == ["vertex type", "identity property", "property"]
    # Told apart without colour: a square box against a rounded one.
    assert entries["identity property"]["style"] == "filled"
    assert entries["property"]["style"] == "filled,rounded"
    # unflatten ran before the legend was added, so no layout edge reaches it
    legend_nodes = {n for n in dot.nodes if n.startswith("legend__")}
    for tail, head, _ in dot.edges:
        assert (tail in legend_nodes) == (head in legend_nodes)


def test_resource_tree_legend_lists_the_actor_classes_present(monkeypatch, tmp_path):
    router_edge = (
        "root",
        "dynamic_edge",
        {"class": VertexRouterActor, "level": 0, "label": "router"},
        {"class": EdgeActor, "level": 1, "label": "edge"},
    )
    captured = _capture(monkeypatch)

    assemble_tree(
        cast(ActorWrapper, _ActorWrapperStub([router_edge])), tmp_path / "tree.pdf"
    )

    entries = dict(_legend(captured.draws[0]["dot"]))
    assert list(entries) == ["edge", "vertex router"]
    assert entries["edge"] == {
        **ACTOR_STYLE_BY_CLASS[EdgeActor],
        "label": "edge",
        "fontsize": "10",
        "style": "filled",
    }


def _parallel_plotter(relations: list[str]) -> ManifestPlotter:
    edges = {("a", "b", r): Edge(source="a", target="b", relation=r) for r in relations}
    edges[("b", "a", "back")] = Edge(source="b", target="a", relation="back")
    plotter = _build_plotter(configured_edges=edges, vertex_set={"a", "b"})
    plotter.ingestion_model = cast(Any, SimpleNamespace(resources=[]))
    plotter.schema_graph = SchemaGraph.from_schema(cast(Any, plotter.schema))
    return plotter


def test_vertex_figure_draws_one_edge_per_ordered_pair(monkeypatch):
    plotter = _parallel_plotter(["r1", "r2", "r3"])
    captured = _capture(monkeypatch)

    plotter.plot_vertices()

    graph = captured.graph
    forward = graph.get_edge_data("vertex:a", "vertex:b")
    assert len(forward) == 1
    assert forward[0]["label"] == "r1\\nr2\\nr3"
    assert forward[0]["penwidth"] == f"{1 + 1.584962500721156:.2f}"
    # The reverse direction stays its own edge.
    assert graph.get_edge_data("vertex:b", "vertex:a")[0]["label"] == "back"
    assert "penwidth" not in graph.get_edge_data("vertex:b", "vertex:a")[0]
    assert captured.dot is not None
    assert "forcelabel" not in captured.dot.graph_attr


def test_vertex_figure_lists_at_most_three_relations(monkeypatch):
    plotter = _parallel_plotter(["r5", "r1", "r4", "r2", "r3"])
    captured = _capture(monkeypatch)

    plotter.plot_vertices()

    edge = captured.graph.get_edge_data("vertex:a", "vertex:b")[0]
    assert edge["label"] == "r1\\nr2\\nr3\\n+2 more"
    # 1 + log2(5) would be 3.32; the width stops at MAX_PENWIDTH.
    assert edge["penwidth"] == "3.00"


def test_relations_figure_draws_one_edge_per_relation(monkeypatch):
    plotter = _parallel_plotter(["r1", "r2", "r3"])
    captured = _capture(monkeypatch)

    plotter.plot_relations()

    forward = captured.graph.get_edge_data("vertex:a", "vertex:b")
    assert sorted(attrs["label"] for attrs in forward.values()) == ["r1", "r2", "r3"]
    assert all("penwidth" not in attrs for attrs in forward.values())
    assert captured.draws[0]["path"].endswith("test_schema.relations.pdf")


_DETERMINISM_SCRIPT = """
import sys
from pathlib import Path
from graflo.plot.plotter import ManifestPlotter
plotter = ManifestPlotter(sys.argv[1], sys.argv[2], output_format="dot")
plotter.plot_vertices()
plotter.plot_properties()
plotter.plot_resources()
plotter.plot_sources()
plotter.plot_sources_detailed()
"""


def test_figures_are_the_same_bytes_under_any_hash_seed(tmp_path):
    """Set iteration and actor hashes must not reach the DOT a figure writes."""
    manifest = (
        Path(__file__).resolve().parents[2]
        / "examples"
        / "06-vertex-roles-edge-links"
        / "manifest.yaml"
    )
    outputs = {}
    for seed in ("1", "2"):
        out = tmp_path / seed
        subprocess.run(
            [sys.executable, "-c", _DETERMINISM_SCRIPT, str(manifest), str(out)],
            env={**os.environ, "PYTHONHASHSEED": seed},
            check=True,
            capture_output=True,
        )
        outputs[seed] = {path.name: path.read_bytes() for path in out.iterdir()}

    assert outputs["1"].keys() == outputs["2"].keys()
    assert len(outputs["1"]) >= 4
    for name, data in outputs["1"].items():
        assert data == outputs["2"][name], name


def test_many_edges_are_named_with_xlabels(monkeypatch):
    """Past XLABELS_FROM_EDGES a `label` would be a node to dot; names go in xlabels."""
    relations = [f"r{i:03d}" for i in range(plotter_module.XLABELS_FROM_EDGES)]
    plotter = _parallel_plotter(relations)
    captured = _capture(monkeypatch)

    plotter.plot_relations()

    attrs = [data for _, _, data in captured.graph.edges(data=True)]
    assert all("xlabel" in data and "label" not in data for data in attrs)
    assert captured.dot is not None
    assert captured.dot.graph_attr["forcelabel"] == "true"
    assert captured.dot.graph_attr["ranksep"] == "1.2"
