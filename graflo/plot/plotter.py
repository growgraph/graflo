"""Figures of a manifest: its vertex types, relations, properties and resources.

:class:`ManifestPlotter` draws each figure as a plain :mod:`networkx` graph and
hands it to :mod:`graflo.plot.render`. Every figure is written to
``<schema>-v<version>.<figure>[.<part>].<ext>`` (no ``-v<version>`` when the
schema has none); :data:`FIGURES` names them.

Example:
    >>> plotter = ManifestPlotter("manifest.yaml", "figures/")
    >>> plotter.plot_vertices()   # vertex types, one edge per pair of types
    >>> plotter.plot_hierarchy()  # vertex types in rings by subclass_of
    >>> plotter.plot_properties() # each vertex type and its properties
    >>> plotter.plot_resources()  # one actor tree per resource
"""

import logging
import math
import os
from itertools import pairwise, product
from pathlib import Path
from typing import Any, overload

import networkx as nx
from suthing import FileHandle

from graflo.architecture.contract.ingestion.model import IngestionModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import EdgeId
from graflo.architecture.pipeline.runtime.actor import (
    ActorWrapper,
    DescendActor,
    EdgeActor,
    TransformActor,
    VertexActor,
    VertexRouterActor,
)
from graflo.architecture.schema.context.graph import SchemaGraph
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge
from graflo.onto import BaseEnum
from graflo.plot.dot import DotGraph
from graflo.plot.render import ENGINES, draw, to_dot

logger = logging.getLogger(__name__)

# GrowGraph tokens: blue is structure, orange is emphasis, slate is neutral.
_INK = "#293241"
_SLATE_600 = "#475569"
_SLATE_500 = "#64748B"
_SLATE_400 = "#94A3B8"
_SLATE_100 = "#F1F5F9"
_BRAND = "#224777"
_BRAND_200 = "#C6D3E4"
_BRAND_50 = "#EDF2F8"
_ACCENT = "#E67E22"
_ACCENT_600 = "#C45F28"
_ACCENT_50 = "#FDF1E6"
_ACCENT_200 = "#F8D3AE"
_DATA = "#7B3F8C"
_DATA_200 = "#E8DAEC"
_ONTOLOGY = "#008F6B"
_ONTOLOGY_200 = "#CCE9E1"

#: Fills for vertex groups (``--color-by-level`` or an explicit partition).
#: None of them is a node fill below, so a grouped figure never reads as typed.
partition_color_palette = [
    "#FBE3A0",
    "#A8DADC",
    "#F4B6C2",
    "#C9E4A6",
    "#FFC8A2",
    "#E0C3A8",
    "#D6B4E8",
    "#B8E0D2",
]


class AuxNodeType(BaseEnum):
    """What a node in a manifest figure stands for.

    Attributes:
        EXTERNAL_CLASS: A superclass outside the schema, named by its IRI.
        PROPERTY: A property that is not part of the identity.
        IDENTITY_PROPERTY: An identity property.
        RESOURCE: A resource.
        TRANSFORM: A transform.
        VERTEX: A vertex type.
    """

    EXTERNAL_CLASS = "external_class"
    PROPERTY = "property"
    IDENTITY_PROPERTY = "identity_property"
    RESOURCE = "resource"
    TRANSFORM = "transform"
    VERTEX = "vertex"


#: Shape, fill and border of each node type; one meaning per colour in every
#: figure. Vertex types are brand blue, identity properties orange, resources the
#: data purple, other properties and transforms neutral. An identity property is a
#: square box and any other property a rounded one, so they differ without colour.
NODE_STYLE_BY_TYPE: dict[AuxNodeType, dict[str, str]] = {
    AuxNodeType.VERTEX: {"shape": "ellipse", "fillcolor": _BRAND_200, "color": _BRAND},
    AuxNodeType.IDENTITY_PROPERTY: {
        "shape": "box",
        "fillcolor": _ACCENT_200,
        "color": _ACCENT_600,
    },
    AuxNodeType.PROPERTY: {
        "shape": "box",
        "style": "filled,rounded",
        "fillcolor": _BRAND_50,
        "color": _SLATE_400,
    },
    AuxNodeType.RESOURCE: {
        "shape": "cylinder",
        "fillcolor": _DATA_200,
        "color": _DATA,
    },
    AuxNodeType.TRANSFORM: {
        "shape": "parallelogram",
        "fillcolor": _SLATE_100,
        "color": _SLATE_500,
    },
    AuxNodeType.EXTERNAL_CLASS: {
        "shape": "ellipse",
        "style": "filled,dashed",
        "fillcolor": "white",
        "color": _SLATE_500,
        "fontcolor": _SLATE_600,
    },
}

#: What each node type is called in a figure's legend.
NODE_LEGEND_BY_TYPE = {
    AuxNodeType.VERTEX: "vertex type",
    AuxNodeType.RESOURCE: "resource",
    AuxNodeType.IDENTITY_PROPERTY: "identity property",
    AuxNodeType.PROPERTY: "property",
    AuxNodeType.TRANSFORM: "transform",
    AuxNodeType.EXTERNAL_CLASS: "class outside the schema",
}

#: Shape, fill and border of each actor in a resource tree. A vertex actor
#: looks like the vertex type it makes.
ACTOR_STYLE_BY_CLASS: dict[type, dict[str, str]] = {
    DescendActor: {"shape": "box", "fillcolor": "white", "color": _SLATE_500},
    VertexActor: NODE_STYLE_BY_TYPE[AuxNodeType.VERTEX],
    EdgeActor: {"shape": "cds", "fillcolor": _ONTOLOGY_200, "color": _ONTOLOGY},
    TransformActor: NODE_STYLE_BY_TYPE[AuxNodeType.TRANSFORM],
    VertexRouterActor: {
        "shape": "box",
        "style": "filled,diagonals",
        "fillcolor": _ACCENT_50,
        "color": _ACCENT,
    },
}

#: What each actor class is called in a resource figure's legend.
ACTOR_LEGEND_BY_CLASS = {
    DescendActor: "descend",
    VertexActor: "vertex",
    EdgeActor: "edge",
    TransformActor: "transform",
    VertexRouterActor: "vertex router",
}

# Edge style mapping
EDGE_STYLE_BY_SOURCE_TYPE = {AuxNodeType.VERTEX: "solid"}

#: Properties a vertex type may have before the properties figure staggers them.
PROPERTIES_IN_A_ROW = 8

#: Vertex types and properties past which the properties figure is drawn one file per
#: vertex type.
PROPERTIES_SPLIT_FROM_NODES = 400

#: Node text size; edge names are set smaller and grey, so they read as
#: secondary to the nodes they connect.
NODE_FONTSIZE = "12"
EDGE_FONTSIZE = "9"


def house_style(dot: DotGraph, *, rankdir: str | None = None) -> None:
    """Apply the look every manifest figure shares, and *rankdir* if given.

    Helvetica is drawn with the shipped Liberation Sans, which has its metrics.
    """
    dot.graph_attr.setdefault("fontname", "Helvetica")
    if rankdir is not None:
        dot.graph_attr["rankdir"] = rankdir
    dot.node_attr.update(
        {"fontname": "Helvetica", "fontsize": NODE_FONTSIZE, "fontcolor": _INK}
    )
    dot.edge_attr.update(
        {
            "fontname": "Helvetica",
            "fontsize": EDGE_FONTSIZE,
            "fontcolor": _SLATE_500,
            "color": _SLATE_600,
            "arrowsize": "0.7",
        }
    )


def add_legend(dot: DotGraph, entries: list[tuple[str, dict[str, str]]]) -> None:
    """Draw a boxed key in *dot*: one sample node per ``(meaning, node attributes)``.

    Add it after any :meth:`~graflo.plot.dot.DotGraph.unflatten`, which would
    otherwise treat the samples as leaves of the figure.
    """
    if not entries:
        return
    ids = []
    for index, (meaning, attrs) in enumerate(entries):
        node = f"legend__{index}"
        dot.add_node(node, **{"style": "filled", **attrs}, label=meaning, fontsize="10")
        ids.append(node)
    # Invisible edges stack the samples instead of spreading them along a rank.
    for tail, head in pairwise(ids):
        dot.add_edge(tail, head, style="invis")
    dot.add_subgraph(
        ids,
        name="cluster_legend",
        label="legend",
        style="dashed",
        color=_SLATE_400,
        fontcolor=_SLATE_600,
        fontsize="10",
    )


def type_legend(graph: nx.Graph) -> list[tuple[str, dict[str, str]]]:
    """Legend entries for the node types present in *graph*, in a fixed order.

    None when only one type is present: a key with one entry tells nothing.
    """
    present = {props.get("type") for _, props in graph.nodes(data=True)}
    if len(present & NODE_LEGEND_BY_TYPE.keys()) < 2:
        return []
    return [
        (
            meaning,
            dict(NODE_STYLE_BY_TYPE[node_type]),
        )
        for node_type, meaning in NODE_LEGEND_BY_TYPE.items()
        if node_type in present
    ]


#: Figure names no longer drawn under that name, ``old -> current``.
RENAMED_FIGURES: dict[str, str] = {"fields": "properties"}

#: Every figure :class:`ManifestPlotter` draws, by the name its files carry.
#: ``relations`` is the vertex figure with one edge per relation.
FIGURES: tuple[str, ...] = (
    "vertices",
    "relations",
    "hierarchy",
    "properties",
    "resources",
    "sources",
    "sources_detailed",
)

#: Relation names an aggregated edge lists before ``+k more``.
RELATIONS_SHOWN = 3

#: Drawn edges from which the vertex figures name edges with ``xlabel``s
#: rather than ``label``s: dot lays out a ``label`` as a node, which grows the
#: layout steeply with the number of edges.
XLABELS_FROM_EDGES = 200

#: Widest an aggregated edge is drawn, in points.
MAX_PENWIDTH = 3.0

#: The invisible centre of the hierarchy figure when no one type is its root:
#: every top of the hierarchy hangs from it, so twopi grows one connected tree.
HIERARCHY_HUB = "hierarchy:hub"


def stagger(dot: DotGraph) -> DotGraph:
    """Make a wide layered figure taller: leaves in up to five rows, chains
    fanned out, isolated nodes tied three to a column (``unflatten -l 5 -f -c 3``).

    Call it before :func:`add_legend`, which would otherwise have its samples
    staggered as leaves.
    """
    return dot.unflatten(levels=5, fans=True, chain=3)


def _edge_id_order(edge_id: EdgeId) -> tuple[str, str, str]:
    """Sort key of an edge id; a relation of ``None`` sorts first."""
    source, target, relation = edge_id
    return (source, target, relation or "")


def _relation_edge_attrs(
    labels: list[str | None], *, label_key: str = "label"
) -> dict[str, str]:
    """Attributes of one drawn edge standing for the relations named *labels*.

    Names go in *label_key*; unnamed relations are counted, not listed. An
    edge for more than one relation is drawn wider, by ``1 + log2(count)`` up to
    :data:`MAX_PENWIDTH`, so a busy pair does not outweigh the figure.
    """
    names = [label for label in labels if label is not None]
    unnamed = len(labels) - len(names)
    shown = names[:RELATIONS_SHOWN]
    hidden = len(names) - len(shown) + unnamed
    if hidden and shown:
        shown.append(f"+{hidden} more")
    elif hidden and len(labels) > 1:
        shown.append(f"{hidden} relations")
    attrs: dict[str, str] = {}
    if shown:
        attrs[label_key] = "\\n".join(shown)
    if len(labels) > 1:
        attrs["penwidth"] = f"{min(MAX_PENWIDTH, 1 + math.log2(len(labels))):.2f}"
    return attrs


_LEVEL_PREFIX = "level_"


def _group_order(group: str) -> tuple[int, str]:
    """Inferred levels in numeric order, then any other group by name."""
    if group.startswith(_LEVEL_PREFIX):
        number = group.removeprefix(_LEVEL_PREFIX)
        if number.isdigit():
            return (int(number), "")
    return (1 << 30, group)


def get_auxnode_id(
    ntype: AuxNodeType, label: bool = False, vprop: bool = False, **kwargs: Any
) -> str:
    """Generate a unique identifier for an auxiliary node.

    Args:
        ntype: Type of the auxiliary node
        label: Whether to generate a label instead of an ID
        vprop: Whether this is a vertex property
        **kwargs: Additional parameters for node identification

    Returns:
        str: Node identifier or label

    Example:
        >>> get_auxnode_id(AuxNodeType.VERTEX, vertex="user", label=True)
        'user'
    """
    vertex = kwargs.pop("vertex", None)
    resource = kwargs.pop("resource", None)
    s = "***"
    if ntype == AuxNodeType.RESOURCE:
        resource_type = kwargs.pop("resource_type")
        if label:
            s = f"{resource}"
        else:
            s = f"{ntype}:{resource_type}:{resource}"
    elif ntype == AuxNodeType.VERTEX:
        if label:
            s = f"{vertex}"
        else:
            s = f"{ntype}:{vertex}"
    elif ntype == AuxNodeType.PROPERTY:
        prop = kwargs.pop("prop", None)
        if vprop:
            if label:
                s = f"{prop}"
            else:
                s = f"{ntype}:{vertex}:{prop}"
        else:
            if label:
                s = f"{prop}"
            else:
                s = f"{ntype}:{resource}:{prop}"
    elif ntype == AuxNodeType.TRANSFORM:
        inputs = kwargs.pop("inputs")
        outputs = kwargs.pop("outputs")
        t_spec = inputs + outputs
        t_key = "-".join(t_spec)
        t_label = "-".join([x[0] for x in t_spec])

        if label:
            s = f"[t]{t_label}"
        else:
            s = f"transform:{t_key}"
    return s


def _actor_node_id(props: dict[str, Any]) -> str:
    """A resource-tree node id from its level, actor class and label."""
    return f"{props['level']}:{props['class'].__name__}:{props['label']}"


@overload
def assemble_tree(
    aw: ActorWrapper,
    fig_path: None = None,
    output_format: str = "pdf",
    output_dpi: int | None = None,
    engine: str = "dot",
    unflatten: bool = False,
) -> nx.MultiDiGraph: ...


@overload
def assemble_tree(
    aw: ActorWrapper,
    fig_path: Path | str,
    output_format: str = "pdf",
    output_dpi: int | None = None,
    engine: str = "dot",
    unflatten: bool = False,
) -> None: ...


def assemble_tree(
    aw: ActorWrapper,
    fig_path: Path | str | None = None,
    output_format: str = "pdf",
    output_dpi: int | None = None,
    engine: str = "dot",
    unflatten: bool = False,
) -> nx.MultiDiGraph | None:
    """Assemble a tree visualization from an actor wrapper.

    Args:
        aw: Actor wrapper containing the tree structure
        fig_path: Optional path to save the visualization
        output_format: Format written to *fig_path*.
        output_dpi: Raster resolution, for ``png``.
        engine: Layout engine, one of :data:`~graflo.plot.render.ENGINES`.
        unflatten: :func:`stagger` the tree before drawing it.

    Returns:
        nx.MultiDiGraph | None: The assembled graph if fig_path is None

    Example:
        >>> graph = assemble_tree(actor_wrapper)
        >>> assemble_tree(actor_wrapper, "output/tree.pdf")
    """
    _, _, _, edges = aw.fetch_actors(0, [])
    nodes: dict[str, dict[str, Any]] = {}
    g = nx.MultiDiGraph()
    pairs = []
    for _, _, pa, pb in edges:
        # The actors' own ids hash classes and strings, so they change from one
        # process to the next; these name the same node the same way every run.
        a, b = _actor_node_id(pa), _actor_node_id(pb)
        nodes[a] = dict(pa)
        nodes[b] = dict(pb)
        pairs.append((a, b))

    for props in nodes.values():
        props.update({"style": "filled", **ACTOR_STYLE_BY_CLASS[props["class"]]})

    g.add_edges_from(pairs)
    g.add_nodes_from(nodes.items())

    if fig_path is not None:
        ag = to_dot(g)
        house_style(ag)
        if unflatten:
            ag = stagger(ag)
        present = {props["class"] for props in nodes.values()}
        add_legend(
            ag,
            [
                (meaning, dict(ACTOR_STYLE_BY_CLASS[cls]))
                for cls, meaning in ACTOR_LEGEND_BY_CLASS.items()
                if cls in present
            ],
        )
        draw(ag, fig_path, output_format=output_format, prog=engine, dpi=output_dpi)
        return None
    else:
        return g


def _iri_local_name(iri: str) -> str:
    """The part of *iri* after its last ``#`` or ``/``, or *iri* when none is left."""
    local = iri.rstrip("/#").rsplit("#", 1)[-1].rsplit("/", 1)[-1]
    return local or iri


def _hierarchy_anchor(tree: nx.DiGraph, root: str | None) -> tuple[str, list[str]]:
    """The centre of the hierarchy figure, and the tops tied to it invisibly.

    *tree* has an edge from each subclass to each of its superclasses. A part
    of it (a weakly connected component) that the centre does not reach gets
    one tie, to its top with the most subclasses, so the tree twopi grows
    from the centre spans every node. With no *root*, a single part is centred
    on that top and several hang from :data:`HIERARCHY_HUB`.
    """

    def main_top(part: set[str]) -> str:
        tops = [node for node in part if tree.out_degree(node) == 0] or list(part)
        return min(tops, key=lambda node: (-len(nx.ancestors(tree, node)), node))

    parts = sorted(
        (set(part) for part in nx.weakly_connected_components(tree)),
        key=lambda part: min(part),
    )
    if root is None:
        if len(parts) == 1:
            return main_top(parts[0]), []
        return HIERARCHY_HUB, [main_top(part) for part in parts]
    return root, [main_top(part) for part in parts if root not in part]


class ManifestPlotter:
    """Draws the figures of one manifest into a directory.

    Attributes:
        fig_path: Directory the figures are written to.
        config: The manifest document, when it was loaded from a file.
        schema: The manifest's schema.
        name: The schema name as a file-name token.
        engine: Layout engine for every figure but ``hierarchy``, which is
            always centre-out (``twopi``).
        unflatten: Whether the layered figures are staggered (:func:`stagger`).
    """

    def __init__(
        self,
        config_filename: str | os.PathLike[str] | None = None,
        fig_path: str | os.PathLike[str] = ".",
        output_format: str = "pdf",
        output_dpi: int | None = None,
        graph_manifest: GraphManifest | None = None,
        engine: str = "dot",
        unflatten: bool = False,
    ):
        """Initialize the schema plotter.

        Args:
            config_filename: Optional path to schema configuration file
            fig_path: Path to save visualizations
            graph_manifest: Optional pre-built graph manifest
            engine: Layout engine for every figure but ``hierarchy``, one of
                :data:`~graflo.plot.render.ENGINES`.
            unflatten: Stagger the leaves of the layered figures (vertices,
                relations, resources, sources) into rows, so a wide one comes
                out taller; only ``dot`` ranks, so only with that engine.

        Raises:
            ValueError: An unknown *engine*, or *unflatten* with an engine
                other than ``dot``.
        """
        if engine not in ENGINES:
            raise ValueError(
                f"unsupported layout engine {engine!r}; expected one of "
                f"{', '.join(ENGINES)}"
            )
        if unflatten and engine != "dot":
            raise ValueError(
                f"unflatten staggers ranks, which only the dot engine draws, "
                f"not {engine}"
            )
        self.fig_path = fig_path
        self.engine = engine
        self.unflatten = unflatten
        self.output_format = output_format.lower()
        self.output_dpi = output_dpi

        manifest: GraphManifest
        if graph_manifest is not None:
            manifest = graph_manifest
            self.config = None
        elif config_filename is not None:
            self.config = FileHandle.load(config_filename)
            manifest = GraphManifest.from_config(self.config)
        else:
            raise ValueError(
                "ManifestPlotter requires either `config_filename` or `graph_manifest`."
            )

        manifest.finish_init()
        self.schema = manifest.require_schema()
        # No ingestion block holds no resources: the schema figures still draw.
        self.ingestion_model = manifest.ingestion_model or IngestionModel()

        # A label, not a filename: merged names carry "+" and may carry spaces.
        self.name = Schema._slug_filename_token(self.schema.metadata.name)
        # The one index over the schema's declared adjacency. Built here so
        # every plot reads the same traversal rather than each deriving its
        # own from `vertex_config` / `edge_config`.
        self.schema_graph = SchemaGraph.from_schema(self.schema)

    def _figure_path(self, figure: str, part: str | None = None) -> str:
        """``<schema>-v<version>.<figure>[.<part>].<ext>`` in :attr:`fig_path`."""
        metadata = getattr(self.schema, "metadata", None)
        version = getattr(metadata, "version", None)
        stem = self.name if version is None else f"{self.name}-v{version}"
        stem = f"{stem}.{figure}" if part is None else f"{stem}.{figure}.{part}"
        return os.path.join(self.fig_path, f"{stem}.{self.output_format}")

    def _draw(
        self, ag, figure: str, part: str | None = None, *, prog: str | None = None
    ) -> None:
        draw(
            ag,
            self._figure_path(figure, part),
            output_format=self.output_format,
            prog=prog or self.engine,
            dpi=self.output_dpi,
        )

    def _layered(self, ag: DotGraph) -> DotGraph:
        """*ag*, staggered when this plotter unflattens."""
        return stagger(ag) if self.unflatten else ag

    def _discover_edges_from_resources(
        self,
    ) -> tuple[dict[EdgeId, Edge], dict[EdgeId, str], dict[EdgeId, bool]]:
        """Discover edges from resources by walking through ActorWrappers.

        This method finds all EdgeActors in resources and extracts their edges,
        which may include edges with dynamic relations (EdgeActor derivation) that
        aren't fully represented in edge_config.

        Returns:
            discovered_edges: map edge_id → Edge
            relation_source_by_edge_id: document field for per-row relation (plot hint).
            relation_from_key_by_edge_id: True when an edge step derives relation from keys.
        """
        discovered_edges: dict[EdgeId, Edge] = {}
        relation_source_by_edge_id: dict[EdgeId, str] = {}
        relation_from_key_by_edge_id: dict[EdgeId, bool] = {}

        for resource_config in self.ingestion_model.resources:
            actors = ActorWrapper(*resource_config.pipeline).collect_actors()

            for actor in actors:
                if isinstance(actor, EdgeActor):
                    edge = actor.edge
                    # Dynamic EdgeActors resolve types at row time; skip for plot discovery.
                    if edge is None:
                        continue
                    edge_id = edge.edge_id
                    # Store the edge, preferring already discovered edges from edge_config
                    # but allowing resource edges to supplement
                    if edge_id not in discovered_edges:
                        discovered_edges[edge_id] = edge
                    if actor.relation_field is not None:
                        relation_source_by_edge_id[edge_id] = actor.relation_field
                    if actor.derivation.relation_from_key:
                        relation_from_key_by_edge_id[edge_id] = True

        return (
            discovered_edges,
            relation_source_by_edge_id,
            relation_from_key_by_edge_id,
        )

    @staticmethod
    def _edge_label(
        edge: Edge,
        *,
        relation_source_field: str | None = None,
        relation_from_key: bool = False,
    ) -> str | None:
        """Build the human-readable edge label for plotting."""
        if edge.relation is not None:
            return edge.relation
        if relation_source_field is not None:
            return f"[{relation_source_field}]"
        if relation_from_key:
            return "[key]"
        return None

    @staticmethod
    def _merge_edges(primary_edges: dict, supplemental_edges: dict) -> dict:
        """Merge edge dictionaries without replacing existing primary edges."""
        merged = dict(primary_edges)
        for edge_id, edge in supplemental_edges.items():
            merged.setdefault(edge_id, edge)
        return merged

    @staticmethod
    def _filter_edges_with_known_vertices(
        edges: dict,
        known_vertices: set[str],
    ) -> tuple[dict, dict]:
        """Split edges by whether both endpoints are known vertices."""
        valid_edges = {}
        invalid_edges = {}
        for edge_id, edge in edges.items():
            source, target, _ = edge_id
            if source in known_vertices and target in known_vertices:
                valid_edges[edge_id] = edge
            else:
                invalid_edges[edge_id] = edge
        return valid_edges, invalid_edges

    @staticmethod
    def _style_nodes(
        graph: nx.MultiDiGraph | nx.DiGraph,
        *,
        partition_by_vertex: dict[str, str] | None = None,
        partition_color_map: dict[str, str] | None = None,
    ) -> None:
        """Apply common visual styles to graph nodes."""
        for node_id in graph.nodes():
            props = graph.nodes()[node_id]
            node_type = props.get("type")
            if node_type is None:
                logger.warning(
                    "Skipping node style; missing 'type' for node %s", node_id
                )
                continue

            style = NODE_STYLE_BY_TYPE.get(node_type)
            if style is None:
                logger.warning(
                    "Skipping node style; unsupported node type %s for node %s",
                    node_type,
                    node_id,
                )
                continue

            updates: dict[str, object] = {"style": "filled", **style}

            if (
                partition_by_vertex
                and partition_color_map
                and isinstance(node_id, str)
                and node_id.startswith(f"{AuxNodeType.VERTEX}:")
            ):
                vertex_name = node_id.split(":", maxsplit=1)[1]
                group = partition_by_vertex.get(vertex_name)
                if group is not None and group in partition_color_map:
                    updates["fillcolor"] = partition_color_map[group]

            for key, value in updates.items():
                graph.nodes[node_id][key] = value

    @staticmethod
    def _style_edges(
        graph: nx.MultiDiGraph | nx.DiGraph,
        *,
        default_style: str = "solid",
        source_type_style_map: dict[AuxNodeType, str] | None = None,
    ) -> None:
        """Apply common visual styles to graph edges."""
        if graph.is_multigraph():
            edge_iterator = graph.edges(keys=True)
        else:
            edge_iterator = ((source, target, None) for source, target in graph.edges())

        for source, target, key in edge_iterator:
            if graph.is_multigraph():
                edge_data = graph.edges[source, target, key]
            else:
                edge_data = graph.edges[source, target]
            updates: dict[str, object] = {
                "arrowhead": "vee",
                "style": default_style,
            }
            if source_type_style_map is not None:
                source_props = graph.nodes[source]
                source_type = source_props.get("type")
                if source_type in source_type_style_map:
                    updates["style"] = source_type_style_map[source_type]
            if "label" in edge_data:
                updates["label"] = edge_data["label"]
            for key_name, value in updates.items():
                if graph.is_multigraph():
                    graph.edges[source, target, key][key_name] = value
                else:
                    graph.edges[source, target][key_name] = value

    @staticmethod
    def _add_partition_subgraphs(
        ag,
        graph: nx.MultiDiGraph | nx.DiGraph,
        partition_by_vertex: dict[str, str],
    ) -> None:
        """Add Graphviz subgraphs grouping vertices by partition labels."""
        partition_to_nodes: dict[str, list[str]] = {}
        for node_id in graph.nodes():
            if not isinstance(node_id, str) or not node_id.startswith(
                f"{AuxNodeType.VERTEX}:"
            ):
                continue
            vertex_name = node_id.split(":", maxsplit=1)[1]
            group = partition_by_vertex.get(vertex_name)
            if group is None:
                continue
            partition_to_nodes.setdefault(group, []).append(node_id)

        for group in sorted(partition_to_nodes):
            ag.add_subgraph(
                partition_to_nodes[group],
                name=f"cluster_partition_{group}",
                rank="same",
                label=str(group),
            )

    def _add_resource_vertex_links(
        self,
        graph: nx.MultiDiGraph,
        resource,
    ) -> None:
        """Add a resource node and its vertex links to a graph."""
        resource_id = get_auxnode_id(
            AuxNodeType.RESOURCE,
            resource=resource.name,
            resource_type="resource",
        )
        graph.add_node(
            resource_id,
            type=AuxNodeType.RESOURCE,
            label=resource.name,
        )

        vertex_reasons = self._extract_resource_vertex_reasons(resource)
        for vertex_name, reasons in sorted(vertex_reasons.items()):
            vertex_id = get_auxnode_id(AuxNodeType.VERTEX, vertex=vertex_name)
            graph.add_node(
                vertex_id,
                type=AuxNodeType.VERTEX,
                label=vertex_name,
            )
            graph.add_edge(resource_id, vertex_id, label=", ".join(sorted(reasons)))

    @staticmethod
    def _node_id_to_vertex(node_id: str) -> str:
        """Extract vertex name from an AuxNodeType.VERTEX node ID."""
        return node_id.split(":", maxsplit=1)[1]

    def _build_partition_color_map(
        self,
        partition_values: set[str],
        partition_colors: dict[str, str] | None,
    ) -> dict[str, str]:
        """Build a deterministic color map for partition labels."""
        color_map = {}
        if partition_colors is not None:
            color_map.update(partition_colors)

        auto_keys = sorted(partition_values - set(color_map.keys()))
        for idx, key in enumerate(auto_keys):
            color_map[key] = partition_color_palette[idx % len(partition_color_palette)]
        return color_map

    @staticmethod
    def _partition_legend(
        graph: nx.MultiDiGraph | nx.DiGraph,
        partition_by_vertex: dict[str, str],
        partition_color_map: dict[str, str],
    ) -> list[tuple[str, dict[str, str]]]:
        """Legend entries for the vertex groups drawn in *graph*, by group name."""
        groups = {
            partition_by_vertex[vertex]
            for node_id in graph.nodes()
            if isinstance(node_id, str)
            and node_id.startswith(f"{AuxNodeType.VERTEX}:")
            and (vertex := node_id.split(":", maxsplit=1)[1]) in partition_by_vertex
        }
        entries = []
        for group in sorted(groups, key=_group_order):
            if group not in partition_color_map:
                continue
            meaning = group
            if group == f"{_LEVEL_PREFIX}0":
                meaning = "level 0 (sources)"
            elif group.startswith(_LEVEL_PREFIX):
                meaning = f"level {group.removeprefix(_LEVEL_PREFIX)}"
            entries.append(
                (
                    meaning,
                    {
                        **NODE_STYLE_BY_TYPE[AuxNodeType.VERTEX],
                        "fillcolor": partition_color_map[group],
                    },
                )
            )
        return entries

    def _infer_vertex_levels(self, edges: list[tuple[str, str]]) -> dict[str, int]:
        """Infer robust DAG-like levels by collapsing SCCs then layering the DAG."""
        graph = nx.DiGraph()
        graph.add_nodes_from(self.schema_graph.vertex_types)
        graph.add_edges_from(edges)

        condensation = nx.condensation(graph)
        component_level: dict[int, int] = {}
        for component in nx.topological_sort(condensation):
            predecessors = list(condensation.predecessors(component))
            if not predecessors:
                component_level[component] = 0
                continue
            component_level[component] = (
                max(component_level[pred] for pred in predecessors) + 1
            )

        levels = {}
        member_map = condensation.graph["mapping"]
        for vertex in graph.nodes:
            levels[vertex] = component_level[member_map[vertex]]
        return levels

    def plot_properties(self) -> None:
        """Draw each vertex type with its properties, its identity properties boxed.

        One figure, or one file per vertex type (``properties.<vertex>``) when the
        schema has more than :data:`PROPERTIES_SPLIT_FROM_NODES` vertex types and
        properties together: one such graph is unreadable, and deep enough to
        exhaust the layout's stack.
        """
        vconf = self.schema.core_schema.vertex_config
        vertex_types = sorted(vconf.vertex_set)
        size = sum(1 + len(vconf.property_names(k)) for k in vertex_types)
        if size <= PROPERTIES_SPLIT_FROM_NODES:
            self._draw(self._properties_dot(vertex_types), "properties")
            return
        logger.info(
            "properties: %d vertex types and properties, drawn as one file per vertex type",
            size,
        )
        for vertex_type in vertex_types:
            self._draw(self._properties_dot([vertex_type]), "properties", vertex_type)

    def _properties_dot(self, vertex_types: list[str]) -> DotGraph:
        """The properties figure of *vertex_types*, ready to draw."""
        g = nx.DiGraph()
        nodes = []
        edges = []
        vconf = self.schema.core_schema.vertex_config

        kwargs: dict[str, Any] = {"vprop": True}
        for k in vertex_types:
            identity_props = vconf.identity_properties(k)
            props = vconf.property_names(k)
            kwargs["vertex"] = k
            nodes_collection = [
                (
                    get_auxnode_id(AuxNodeType.VERTEX, **kwargs),
                    {
                        "type": AuxNodeType.VERTEX,
                        "label": get_auxnode_id(
                            AuxNodeType.VERTEX, label=True, **kwargs
                        ),
                    },
                )
            ]
            nodes_props = [
                (
                    get_auxnode_id(AuxNodeType.PROPERTY, prop=item, **kwargs),
                    {
                        "type": (
                            AuxNodeType.IDENTITY_PROPERTY
                            if item in identity_props
                            else AuxNodeType.PROPERTY
                        ),
                        "label": get_auxnode_id(
                            AuxNodeType.PROPERTY, prop=item, label=True, **kwargs
                        ),
                    },
                )
                for item in props
            ]
            nodes += nodes_collection
            nodes += nodes_props
            edges += [(x[0], y[0]) for x, y in product(nodes_collection, nodes_props)]

        g.add_nodes_from(nodes)
        g.add_edges_from(edges)

        self._style_nodes(g)
        self._style_edges(g)

        ag = to_dot(g)
        house_style(ag)

        for k in vertex_types:
            level_index = [
                get_auxnode_id(
                    AuxNodeType.PROPERTY,
                    vertex=k,
                    prop=item,
                    vprop=True,
                )
                for item in vconf.identity_properties(k)
            ]
            ag.add_subgraph(
                level_index,
                name=f"cluster_{k}:def",
                label="identity",
                style="filled",
                color=_SLATE_100,
                fontcolor=_SLATE_600,
                fontsize="10",
            )

        # Stagger the properties of a wide vertex type into rows; a few
        # read best side by side.
        if (
            max(len(vconf.property_names(k)) for k in vertex_types)
            > PROPERTIES_IN_A_ROW
        ):
            ag = stagger(ag)
        add_legend(ag, type_legend(g))
        return ag

    def plot_resources(self) -> None:
        """Draw each resource's actor tree, one file per resource."""
        for resource_config in self.ingestion_model.resources:
            assemble_tree(
                ActorWrapper(*resource_config.pipeline),
                self._figure_path("resources", resource_config.name),
                output_format=self.output_format,
                output_dpi=self.output_dpi,
                engine=self.engine,
                unflatten=self.unflatten,
            )

    def plot_sources(self) -> None:
        """Draw every resource linked to the vertex types it writes or reads."""
        g = nx.MultiDiGraph()
        for resource in self.ingestion_model.resources:
            self._add_resource_vertex_links(g, resource)

        self._style_nodes(g)
        self._style_edges(g)

        ag = to_dot(g)
        house_style(ag, rankdir="LR")
        ag.graph_attr["splines"] = "spline"

        resource_nodes = [
            get_auxnode_id(
                AuxNodeType.RESOURCE,
                resource=resource.name,
                resource_type="resource",
            )
            for resource in self.ingestion_model.resources
        ]
        vertex_nodes = [
            get_auxnode_id(AuxNodeType.VERTEX, vertex=v)
            for v in sorted(self.schema.core_schema.vertex_config.vertex_set)
            if get_auxnode_id(AuxNodeType.VERTEX, vertex=v) in g.nodes
        ]
        if resource_nodes:
            ag.add_subgraph(
                resource_nodes, name="cluster_resources", rank="same", peripheries="0"
            )
        if vertex_nodes:
            ag.add_subgraph(
                vertex_nodes, name="cluster_vertices", rank="same", peripheries="0"
            )
        ag = self._layered(ag)
        add_legend(ag, type_legend(g))

        self._draw(ag, "sources")

    def _extract_resource_vertex_reasons(self, resource) -> dict[str, set[str]]:
        """Collect vertex references for a resource with lightweight reason labels."""
        vertex_reasons: dict[str, set[str]] = {}
        known_vertices = set(self.schema.core_schema.vertex_config.vertex_set)
        actors = ActorWrapper(*resource.pipeline).collect_actors()

        def _add(vertex_name: str, reason: str) -> None:
            if vertex_name not in known_vertices:
                return
            if vertex_name not in vertex_reasons:
                vertex_reasons[vertex_name] = set()
            vertex_reasons[vertex_name].add(reason)

        for actor in actors:
            for vertex_name in actor.references_vertices():
                _add(
                    vertex_name,
                    ACTOR_LEGEND_BY_CLASS.get(type(actor), type(actor).__name__),
                )

            if isinstance(actor, VertexRouterActor):
                for vertex_name in actor.type_map.values():
                    _add(vertex_name, "vertex router (type_map)")
                for vertex_name in actor.vertex_from_map:
                    _add(vertex_name, "vertex router (vertex_from_map)")
                for vertex_name in actor.config.vertex_types or []:
                    _add(vertex_name, "vertex router (vertex_types)")

        return vertex_reasons

    def plot_sources_detailed(self) -> None:
        """Draw each resource and the vertex types it touches, one file per resource."""
        for resource in self.ingestion_model.resources:
            g = nx.MultiDiGraph()
            self._add_resource_vertex_links(g, resource)

            self._style_nodes(g)
            self._style_edges(g)

            ag = self._layered(to_dot(g))
            house_style(ag, rankdir="LR")
            add_legend(ag, type_legend(g))
            self._draw(ag, "sources_detailed", resource.name)

    def _relation_labels_by_pair(
        self, figure: str
    ) -> dict[tuple[str, str], list[str | None]]:
        """Each ordered pair of vertex types and the names of its relations.

        Declared edges come from the schema index; a resource pipeline's edge
        steps supplement them, since an edge that only exists there is not in
        the schema. Edges naming an unknown vertex type are logged and left out.
        """
        (
            discovered_edges,
            relation_source_by_edge_id,
            relation_from_key_by_edge_id,
        ) = self._discover_edges_from_resources()
        configured_edges = {
            edge_id: self.schema_graph.edge(edge_id)
            for edge_id in self.schema_graph.edge_ids
        }
        all_edges = self._merge_edges(configured_edges, discovered_edges)

        known_vertices = set(self.schema_graph.vertex_types)
        valid_edges, invalid_edges = self._filter_edges_with_known_vertices(
            all_edges,
            known_vertices,
        )
        if invalid_edges:
            sampled_invalid = sorted(invalid_edges)[:5]
            logger.error(
                "%s figure ignored %s edge(s) with unknown vertices not in vertex_config; sample=%s",
                figure,
                len(invalid_edges),
                sampled_invalid,
            )

        labels_by_pair: dict[tuple[str, str], list[str | None]] = {}
        for edge_id in sorted(valid_edges, key=_edge_id_order):
            label = self._edge_label(
                valid_edges[edge_id],
                relation_source_field=relation_source_by_edge_id.get(edge_id),
                relation_from_key=relation_from_key_by_edge_id.get(edge_id, False),
            )
            labels_by_pair.setdefault((edge_id[0], edge_id[1]), []).append(label)
        return labels_by_pair

    @property
    def has_hierarchy(self) -> bool:
        """Whether any vertex type declares a ``subclass_of``."""
        return any(
            vertex.subclass_of
            for vertex in self.schema.core_schema.vertex_config.vertices
        )

    def plot_hierarchy(self, *, root: str | None = None) -> None:
        """Draw vertex types in rings around a centre, by ``subclass_of``.

        Laid out with ``twopi`` whatever the plotter's engine. Each direct
        ``subclass_of`` is an edge from the subclass to its superclass with an
        open arrow; a superclass outside the schema is a dashed node named by
        its IRI's local name. Relations are drawn in grey across the rings,
        one edge per ordered pair of types as in :meth:`plot_vertices`, with
        ``weight=0`` so they do not move a type off its ring.

        The centre is *root*, or, when the hierarchy is one tree, its top with
        the most subclasses. Otherwise, or for every part of the hierarchy
        *root* does not reach, the tops hang from an invisible hub
        (:data:`HIERARCHY_HUB`), so twopi always grows one connected tree;
        without it a forest lays out as an empty drawing.

        Args:
            root: The vertex type to put at the centre.

        Raises:
            ValueError: The schema declares no ``subclass_of``, or *root* is
                not one of its vertex types.
        """
        self._draw(self.hierarchy_dot(root=root), "hierarchy", prog="twopi")

    def hierarchy_dot(self, *, root: str | None = None) -> DotGraph:
        """The :meth:`plot_hierarchy` figure, ready to lay out with ``twopi``.

        Raises:
            ValueError: As :meth:`plot_hierarchy`.
        """
        if not self.has_hierarchy:
            raise ValueError(
                "the schema declares no subclass_of, so there is no hierarchy "
                "to draw; the vertices figure with engine twopi draws vertex "
                "types in rings"
            )
        vertices = sorted(
            self.schema.core_schema.vertex_config.vertices, key=lambda v: v.name
        )
        names = {vertex.name for vertex in vertices}
        if root is not None and root not in names:
            raise ValueError(
                f"root {root!r} is not a vertex type of this schema; expected "
                f"one of {', '.join(sorted(names))}"
            )

        def vertex_id(name: str) -> str:
            return get_auxnode_id(AuxNodeType.VERTEX, vertex=name)

        def external_id(iri: str) -> str:
            return f"{AuxNodeType.EXTERNAL_CLASS}:{iri}"

        g = nx.MultiDiGraph()
        for vertex in vertices:
            g.add_node(
                vertex_id(vertex.name), type=AuxNodeType.VERTEX, label=vertex.name
            )
        # Subclass to superclass: the tree twopi grows its rings from.
        tree = nx.DiGraph()
        tree.add_nodes_from(vertex_id(vertex.name) for vertex in vertices)
        for vertex in vertices:
            for parent in vertex.subclass_of:
                if parent.vertex is not None:
                    parent_id = vertex_id(parent.vertex)
                else:
                    iri = parent.iri or ""
                    parent_id = external_id(iri)
                    g.add_node(
                        parent_id,
                        type=AuxNodeType.EXTERNAL_CLASS,
                        label=_iri_local_name(iri),
                        tooltip=iri,
                    )
                tree.add_edge(vertex_id(vertex.name), parent_id)
                g.add_edge(
                    vertex_id(vertex.name),
                    parent_id,
                    arrowhead="onormal",
                    arrowsize="1.0",
                    color=_INK,
                    penwidth="1.2",
                )
        # Relations cross the rings: weight 0 keeps them out of the tree.
        for (source, target), labels in self._relation_labels_by_pair(
            "hierarchy"
        ).items():
            g.add_edge(
                vertex_id(source),
                vertex_id(target),
                **_relation_edge_attrs(labels),
                arrowhead="vee",
                color=_SLATE_400,
                weight="0",
            )
        self._style_nodes(g)

        anchor, ties = _hierarchy_anchor(
            tree, None if root is None else vertex_id(root)
        )
        ag = to_dot(g)
        house_style(ag)
        if anchor == HIERARCHY_HUB:
            ag.add_node(
                HIERARCHY_HUB, style="invis", label="", width="0.1", height="0.1"
            )
        for top in ties:
            ag.add_edge(anchor, top, style="invis", dir="none")
        ag.graph_attr["root"] = anchor
        ag.graph_attr["ranksep"] = "1.2"
        ag.graph_attr.update(
            {
                "label": "open arrow: subclass of; grey: relations",
                "labelloc": "b",
                "fontsize": "10",
                "fontcolor": _SLATE_600,
            }
        )
        add_legend(ag, type_legend(g))
        return ag

    def plot_vertices(self, **options: Any) -> None:
        """Draw vertex types with one edge per ordered pair of types.

        The edge is named by the relations it stands for, at most
        :data:`RELATIONS_SHOWN` of them and then ``+k more``, and drawn wider the
        more relations it stands for. Edges are read from the schema and from
        the resources' edge steps, so relations a pipeline derives are drawn
        too. *options* are those of :meth:`_plot_vertex_graph`.
        """
        self._plot_vertex_graph(aggregate=True, figure="vertices", **options)

    def plot_relations(self, **options: Any) -> None:
        """Draw vertex types with one edge per relation.

        The figure :meth:`plot_vertices` aggregates; on a schema with many
        relations per pair of types it is large and slow to lay out.
        *options* are those of :meth:`_plot_vertex_graph`.
        """
        self._plot_vertex_graph(aggregate=False, figure="relations", **options)

    def _plot_vertex_graph(
        self,
        *,
        aggregate: bool,
        figure: str,
        prune_leaves: bool = False,
        partition: dict[str, str] | None = None,
        partition_colors: dict[str, str] | None = None,
        color_by_partition: bool = False,
        group_by_partition: bool = False,
        include_all_vertices: bool = True,
        group_by_inferred_level: bool = False,
    ) -> None:
        """Draw vertex types and the edges between them.

        Args:
            aggregate: One edge per ordered pair of types instead of per relation.
            figure: Figure name in the output file name.
            prune_leaves: Remove types with no outgoing and at most one incoming edge.
            partition: Vertex type to group, for colouring or clustering.
            partition_colors: Group to colour; groups without one get a palette colour.
            color_by_partition: Colour vertex types by group.
            group_by_partition: Draw each group as a cluster.
            include_all_vertices: Also draw types that no edge reaches.
            group_by_inferred_level: Group by inferred level: strongly connected
                types share one, sources are level 0.
        """
        g = nx.MultiDiGraph()
        nodes: list[tuple[str, dict[str, object]]] = []
        rendered_edges: list[tuple] = []

        labels_by_pair = self._relation_labels_by_pair(figure)
        edge_pairs = list(labels_by_pair)
        groups_by_pair = {
            pair: [labels] if aggregate else [[label] for label in labels]
            for pair, labels in labels_by_pair.items()
        }
        # A `label` is a node to `dot`, so a figure with many edges names them
        # with `xlabel`s, placed after layout; a smaller one keeps `label`s,
        # which dot makes room for.
        drawn = sum(len(groups) for groups in groups_by_pair.values())
        label_key = "xlabel" if drawn >= XLABELS_FROM_EDGES else "label"
        for (source, target), groups in groups_by_pair.items():
            source_id = get_auxnode_id(AuxNodeType.VERTEX, vertex=source)
            target_id = get_auxnode_id(AuxNodeType.VERTEX, vertex=target)
            for group in groups:
                rendered_edges.append(
                    (
                        source_id,
                        target_id,
                        _relation_edge_attrs(group, label_key=label_key),
                    )
                )

        # Create nodes for vertices involved in edges, optionally including all schema vertices
        vertices_in_edges = {vertex for pair in labels_by_pair for vertex in pair}
        all_vertices = (
            set(self.schema_graph.vertex_types)
            if include_all_vertices
            else vertices_in_edges
        )

        effective_partition = partition.copy() if partition is not None else {}
        if group_by_inferred_level:
            inferred_levels = self._infer_vertex_levels(edge_pairs)
            effective_partition.update(
                {
                    vertex: f"{_LEVEL_PREFIX}{level}"
                    for vertex, level in inferred_levels.items()
                }
            )

        for v in sorted(all_vertices):
            nodes += [
                (
                    get_auxnode_id(AuxNodeType.VERTEX, vertex=v),
                    {
                        "type": AuxNodeType.VERTEX,
                        "label": get_auxnode_id(
                            AuxNodeType.VERTEX, vertex=v, label=True
                        ),
                    },
                )
            ]

        g.add_nodes_from(nodes)
        g.add_edges_from(rendered_edges)

        if prune_leaves:
            out_deg = g.out_degree()
            in_deg = g.in_degree()

            nodes_to_remove = {k for k, v in out_deg if v == 0} & {
                k for k, v in in_deg if v < 2
            }
            g.remove_nodes_from(nodes_to_remove)

        partition_color_map = (
            self._build_partition_color_map(
                partition_values=set(effective_partition.values()),
                partition_colors=partition_colors,
            )
            if effective_partition and color_by_partition
            else {}
        )

        self._style_nodes(
            g,
            partition_by_vertex=effective_partition if partition_color_map else None,
            partition_color_map=partition_color_map if partition_color_map else None,
        )
        self._style_edges(g, source_type_style_map=EDGE_STYLE_BY_SOURCE_TYPE)

        ag = to_dot(g)
        house_style(ag, rankdir="LR")
        if label_key == "xlabel":
            # Ranks far enough apart for an edge's names to sit beside it, as
            # dot makes no room for xlabels; forced, so no name is dropped for
            # overlapping another.
            ag.graph_attr.setdefault("ranksep", "1.2")
            ag.graph_attr["forcelabel"] = "true"
        if group_by_partition and effective_partition:
            self._add_partition_subgraphs(ag, g, effective_partition)
        ag = self._layered(ag)
        if partition_color_map:
            legend = self._partition_legend(g, effective_partition, partition_color_map)
        else:
            legend = type_legend(g)
        add_legend(ag, legend)

        self._draw(ag, figure)
