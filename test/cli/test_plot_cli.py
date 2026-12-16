"""``graflo plot`` draws every figure it can and exits 1 naming the rest."""

from __future__ import annotations

import pathlib

import click
import yaml
from click.testing import CliRunner

from graflo.cli.main import graflo
from graflo.cli.plot import DEFAULT_FIGURES, plot
from graflo.plot import plotter as plotter_module

MANIFEST = (
    pathlib.Path(__file__).resolve().parents[2]
    / "examples"
    / "01-csv-two-resources"
    / "manifest.yaml"
)


def _record_drawn(monkeypatch) -> list[str]:
    drawn: list[str] = []

    def _draw(dot, path, **kwargs):
        drawn.append(pathlib.Path(path).name)
        return pathlib.Path(path)

    monkeypatch.setattr(plotter_module, "draw", _draw)
    return drawn


def test_a_figure_that_cannot_be_drawn_does_not_stop_the_others(monkeypatch, tmp_path):
    drawn = _record_drawn(monkeypatch)

    def _too_large(self):
        raise RuntimeError("Graphviz ran out of stack laying out a graph")

    monkeypatch.setattr(plotter_module.ManifestPlotter, "plot_properties", _too_large)

    result = CliRunner().invoke(
        plot,
        [str(MANIFEST), "-o", str(tmp_path), "--output-format", "svg"],
        standalone_mode=False,
    )

    assert isinstance(result.exception, click.ClickException)
    assert result.exception.exit_code == 1
    assert "not drawn: properties" in result.exception.message
    assert "--only" in result.exception.message
    assert "hr.vertices.svg" in drawn
    assert "hr.sources.svg" in drawn
    assert not any(".properties" in name for name in drawn)


def test_default_figures_leave_out_relations(monkeypatch, tmp_path):
    drawn = _record_drawn(monkeypatch)

    result = CliRunner().invoke(plot, [str(MANIFEST), "-o", str(tmp_path)])

    assert result.exit_code == 0, result.output
    # The example declares no subclass_of, so there is no hierarchy to draw.
    assert {name.split(".")[1] for name in drawn} == set(DEFAULT_FIGURES) - {
        "hierarchy"
    }
    assert "relations" not in DEFAULT_FIGURES
    # One file per resource, the resource named as the last part.
    assert "hr.resources.people.pdf" in drawn
    assert "hr.sources_detailed.departments.pdf" in drawn


def test_only_draws_the_named_figures(monkeypatch, tmp_path):
    drawn = _record_drawn(monkeypatch)

    result = CliRunner().invoke(
        plot, [str(MANIFEST), "-o", str(tmp_path), "--only", "relations"]
    )

    assert result.exit_code == 0, result.output
    assert drawn == ["hr.relations.pdf"]


def test_engine_reaches_the_renderer(monkeypatch, tmp_path):
    engines: list[str] = []

    def _draw(dot, path, *, prog="dot", **kwargs):
        engines.append(prog)
        return pathlib.Path(path)

    monkeypatch.setattr(plotter_module, "draw", _draw)

    result = CliRunner().invoke(
        plot,
        [str(MANIFEST), "-o", str(tmp_path), "--only", "vertices", "--engine", "sfdp"],
    )

    assert result.exit_code == 0, result.output
    assert engines == ["sfdp"]


def test_plot_is_a_graflo_subcommand():
    result = CliRunner().invoke(graflo, ["plot", "--help"])

    assert result.exit_code == 0, result.output
    assert "--prune-leaves" in result.output
    assert "--group-by-level" in result.output


HIERARCHY = {
    "schema": {
        "metadata": {"name": "zoo"},
        "graph": {
            "vertex_config": {
                "vertices": [
                    {"name": "animal", "properties": ["id"]},
                    {
                        "name": "bird",
                        "properties": ["id"],
                        "subclass_of": [{"vertex": "animal"}],
                    },
                ]
            },
            "edge_config": {"edges": []},
        },
    },
    "ingestion_model": {"resources": []},
}


def _hierarchy_manifest(tmp_path: pathlib.Path) -> pathlib.Path:
    path = tmp_path / "zoo.yaml"
    path.write_text(yaml.safe_dump(HIERARCHY), encoding="utf-8")
    return path


def test_hierarchy_is_drawn_by_default_with_twopi_around_the_root(
    monkeypatch, tmp_path
):
    calls: list[tuple[str, str, str]] = []

    def _draw(dot, path, *, prog="dot", **kwargs):
        calls.append((pathlib.Path(path).name, prog, dot.graph_attr.get("root", "")))
        return pathlib.Path(path)

    monkeypatch.setattr(plotter_module, "draw", _draw)

    result = CliRunner().invoke(
        plot,
        [str(_hierarchy_manifest(tmp_path)), "-o", str(tmp_path), "--root", "bird"],
    )

    assert result.exit_code == 0, result.output
    assert ("zoo.hierarchy.pdf", "twopi", "vertex:bird") in calls


def test_only_hierarchy_on_a_schema_without_one_is_refused(monkeypatch, tmp_path):
    drawn = _record_drawn(monkeypatch)

    result = CliRunner().invoke(
        plot, [str(MANIFEST), "-o", str(tmp_path), "--only", "hierarchy"]
    )

    assert result.exit_code == 2
    assert "declares no subclass_of" in result.output
    assert "--engine twopi" in result.output
    assert drawn == []


def test_an_unknown_root_is_refused(monkeypatch, tmp_path):
    _record_drawn(monkeypatch)

    result = CliRunner().invoke(
        plot,
        [str(_hierarchy_manifest(tmp_path)), "-o", str(tmp_path), "--root", "fish"],
    )

    assert result.exit_code == 2
    assert "'fish' is not a vertex type" in result.output


def test_unflatten_needs_the_dot_engine(monkeypatch, tmp_path):
    _record_drawn(monkeypatch)

    result = CliRunner().invoke(
        plot,
        [str(MANIFEST), "-o", str(tmp_path), "--unflatten", "--engine", "sfdp"],
    )

    assert result.exit_code == 2
    assert "--unflatten" in result.output


def test_a_retired_figure_name_is_refused_with_its_current_one(tmp_path):
    result = CliRunner().invoke(
        plot, [str(MANIFEST), "-o", str(tmp_path), "--only", "fields"]
    )
    assert result.exit_code == 2
    assert "`fields` is written `properties`" in result.output
