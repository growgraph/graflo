"""Layout engines: which ones draw accepts, the defaults each adds, the slow-layout warning."""

import logging

import pytest

from graflo.plot import render
from graflo.plot.dot import DotGraph
from graflo.plot.render import ENGINES, LAYOUT_DEFAULTS, draw


def _graph(edges: int, *, labelled: bool) -> DotGraph:
    dot = DotGraph()
    for i in range(edges):
        attrs = {"label": f"r{i}"} if labelled else {"xlabel": f"r{i}"}
        dot.add_edge("a", "b", **attrs)
    return dot


def _no_layout(monkeypatch) -> list[str]:
    """Record the engine each render asks for instead of running Graphviz."""
    engines: list[str] = []

    def fake_render(source: str, *, prog: str = "dot") -> bytes:
        engines.append(prog)
        return b"<svg/>"

    monkeypatch.setattr(render, "render_svg", fake_render)
    return engines


@pytest.mark.parametrize("engine", ENGINES)
def test_each_engine_adds_its_defaults_to_the_source(tmp_path, engine):
    dot = _graph(1, labelled=False)

    written = draw(dot, tmp_path / "g.dot", prog=engine)

    source = written.read_text()
    for key, value in LAYOUT_DEFAULTS[engine].items():
        assert f'"{key}"="{value}"' in source


def test_dot_bounds_its_passes_only_on_a_large_graph(tmp_path):
    small = draw(
        _graph(render.DOT_BOUNDED_FROM_EDGES - 1, labelled=False), tmp_path / "s.dot"
    ).read_text()
    large = draw(
        _graph(render.DOT_BOUNDED_FROM_EDGES, labelled=False), tmp_path / "l.dot"
    ).read_text()

    for key, value in render.DOT_BOUNDS.items():
        assert f'"{key}"="{value}"' not in small
        assert f'"{key}"="{value}"' in large


def test_a_figure_attribute_wins_over_the_engine_default(tmp_path):
    dot = _graph(render.DOT_BOUNDED_FROM_EDGES, labelled=False)
    dot.graph_attr["mclimit"] = "1"

    source = draw(dot, tmp_path / "g.dot").read_text()

    assert '"mclimit"="1"' in source
    assert '"mclimit"="0.2"' not in source


def test_an_unknown_engine_is_refused(tmp_path):
    with pytest.raises(ValueError, match="unsupported layout engine 'circo'"):
        draw(_graph(1, labelled=False), tmp_path / "g.svg", prog="circo")


def test_draw_runs_the_chosen_engine(tmp_path, monkeypatch):
    engines = _no_layout(monkeypatch)

    draw(_graph(1, labelled=False), tmp_path / "g.svg", prog="sfdp")

    assert engines == ["sfdp"]


def test_many_labelled_edges_under_dot_are_warned_about(tmp_path, monkeypatch, caplog):
    _no_layout(monkeypatch)
    many = render.SLOW_DOT_LABELLED_EDGES

    with caplog.at_level(logging.WARNING, logger="graflo.plot.render"):
        draw(_graph(many, labelled=True), tmp_path / "g.svg")

    assert "engine sfdp" in caplog.text
    assert f"({many} labelled)" in caplog.text


@pytest.mark.parametrize(
    ("labelled", "prog", "output"),
    [
        (False, "dot", "g.svg"),  # xlabels do not slow dot down
        (True, "sfdp", "g.svg"),  # only dot is slow on labels
        (True, "dot", "g.dot"),  # the source needs no layout
    ],
)
def test_no_warning_when_the_layout_is_not_slow(
    tmp_path, monkeypatch, caplog, labelled, prog, output
):
    _no_layout(monkeypatch)

    with caplog.at_level(logging.WARNING, logger="graflo.plot.render"):
        draw(
            _graph(render.SLOW_DOT_LABELLED_EDGES, labelled=labelled),
            tmp_path / output,
            prog=prog,
        )

    assert "may take minutes" not in caplog.text


@pytest.mark.parametrize("engine", ["sfdp", "neato", "twopi"])
def test_a_large_force_layout_draws_straight_edges(tmp_path, engine):
    dot = DotGraph()
    for i in range(render.SPLINES_UP_TO_NODES + 1):
        dot.add_node(f"n{i}")
    small = _graph(1, labelled=False)

    large_source = draw(dot, tmp_path / "l.dot", prog=engine).read_text()
    small_source = draw(small, tmp_path / "s.dot", prog=engine).read_text()

    assert '"splines"="false"' in large_source
    assert '"splines"="true"' in small_source
