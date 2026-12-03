"""The hierarchy figure: rings by ``subclass_of``, one connected tree, a chosen centre."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.plot.dot import DotGraph
from graflo.plot.plotter import HIERARCHY_HUB, ManifestPlotter
from graflo.plot.render import render_svg, svg_aspect

FOAF_AGENT = "http://xmlns.com/foaf/0.1/Agent"
PLACE = "http://schema.org/Place"


def _vertex(name: str, *parents: dict[str, str]) -> dict[str, Any]:
    return {"name": name, "properties": ["id"], "subclass_of": list(parents)}


def _payload(
    vertices: list[dict[str, Any]], edges: Sequence[dict[str, str]] = ()
) -> dict:
    return {
        "schema": {
            "metadata": {"name": "zoo", "version": "1.0.0"},
            "graph": {
                "vertex_config": {"vertices": vertices},
                "edge_config": {"edges": list(edges)},
            },
        },
        "ingestion_model": {"resources": []},
    }


#: Two trees, one under an external class, a type under another external class,
#: and a type outside the hierarchy.
FOREST = _payload(
    [
        _vertex("agent", {"iri": FOAF_AGENT}),
        _vertex("person", {"vertex": "agent"}),
        _vertex("keeper", {"vertex": "person"}),
        _vertex("animal"),
        _vertex("bird", {"vertex": "animal"}),
        _vertex("mammal", {"vertex": "animal"}),
        _vertex("enclosure", {"iri": PLACE}),
        _vertex("ticket"),
    ],
    [
        {"source": "keeper", "target": "animal", "relation": "feeds"},
        {"source": "keeper", "target": "animal", "relation": "names"},
        {"source": "animal", "target": "enclosure", "relation": "lives_in"},
    ],
)

TREE = _payload(
    [
        _vertex("animal"),
        _vertex("bird", {"vertex": "animal"}),
        _vertex("mammal", {"vertex": "animal"}),
        _vertex("bat", {"vertex": "mammal"}),
    ]
)


def _plotter(payload: dict, tmp_path) -> ManifestPlotter:
    manifest = GraphManifest.from_config(payload)
    return ManifestPlotter(graph_manifest=manifest, fig_path=tmp_path)


def _ties(dot: DotGraph) -> set[tuple[str, str]]:
    """Invisible edges that hold the tree together; the legend's are not."""
    return {
        (t, h)
        for t, h, a in dot.edges
        if a.get("style") == "invis" and not t.startswith("legend__")
    }


def test_a_forest_hangs_from_an_invisible_hub(tmp_path):
    dot = _plotter(FOREST, tmp_path).hierarchy_dot()

    assert dot.graph_attr["root"] == HIERARCHY_HUB
    # One tie per part: each to its top with the most subclasses.
    assert _ties(dot) == {
        (HIERARCHY_HUB, f"external_class:{FOAF_AGENT}"),
        (HIERARCHY_HUB, "vertex:animal"),
        (HIERARCHY_HUB, f"external_class:{PLACE}"),
        (HIERARCHY_HUB, "vertex:ticket"),
    }


def test_subclass_edges_point_to_the_superclass_and_relations_carry_no_weight(
    tmp_path,
):
    dot = _plotter(FOREST, tmp_path).hierarchy_dot()

    subclass = {(t, h) for t, h, a in dot.edges if a.get("arrowhead") == "onormal"}
    assert ("vertex:keeper", "vertex:person") in subclass
    assert ("vertex:agent", f"external_class:{FOAF_AGENT}") in subclass
    [relation] = [
        a for t, h, a in dot.edges if (t, h) == ("vertex:keeper", "vertex:animal")
    ]
    assert relation["weight"] == "0"
    assert relation["label"] == "feeds\\nnames"


def test_an_external_class_is_named_by_its_local_name(tmp_path):
    dot = _plotter(FOREST, tmp_path).hierarchy_dot()

    attrs = dot.nodes[f"external_class:{FOAF_AGENT}"]
    assert attrs["label"] == "Agent"
    assert attrs["tooltip"] == FOAF_AGENT
    assert "dashed" in attrs["style"]


def test_a_single_tree_is_centred_on_its_top(tmp_path):
    dot = _plotter(TREE, tmp_path).hierarchy_dot()

    assert dot.graph_attr["root"] == "vertex:animal"
    assert HIERARCHY_HUB not in dot.nodes
    assert not _ties(dot)


def test_a_chosen_root_is_the_centre_and_ties_the_parts_it_does_not_reach(tmp_path):
    dot = _plotter(FOREST, tmp_path).hierarchy_dot(root="person")

    assert dot.graph_attr["root"] == "vertex:person"
    assert HIERARCHY_HUB not in dot.nodes
    # person reaches agent and FOAF Agent through subclass edges.
    assert _ties(dot) == {
        ("vertex:person", "vertex:animal"),
        ("vertex:person", f"external_class:{PLACE}"),
        ("vertex:person", "vertex:ticket"),
    }


def test_an_unknown_root_is_refused(tmp_path):
    with pytest.raises(ValueError, match="'nobody' is not a vertex type"):
        _plotter(FOREST, tmp_path).hierarchy_dot(root="nobody")


def test_a_schema_without_subclass_of_has_no_hierarchy_figure(tmp_path):
    plotter = _plotter(_payload([_vertex("a"), _vertex("b")]), tmp_path)

    assert not plotter.has_hierarchy
    with pytest.raises(ValueError, match="engine twopi"):
        plotter.hierarchy_dot()


def test_a_forest_lays_out_as_a_drawing_not_an_empty_page(tmp_path):
    """Left to twopi, a forest with weight-0 relations lays out as 0x0 points."""
    pytest.importorskip("wasi_graphviz")
    dot = _plotter(FOREST, tmp_path).hierarchy_dot()
    dot.graph_attr.update({"overlap": "scale", "splines": "true"})

    svg = render_svg(dot.to_string(), prog="twopi")

    assert svg_aspect(svg) is not None
    assert b"keeper" in svg


def test_plot_hierarchy_is_laid_out_with_twopi_whatever_the_engine(
    tmp_path, monkeypatch
):
    from graflo.plot import plotter as plotter_module

    progs: list[str] = []
    monkeypatch.setattr(
        plotter_module, "draw", lambda dot, path, *, prog, **kw: progs.append(prog)
    )
    manifest = GraphManifest.from_config(FOREST)
    plotter = ManifestPlotter(graph_manifest=manifest, fig_path=tmp_path, engine="sfdp")

    plotter.plot_hierarchy()

    assert progs == ["twopi"]
