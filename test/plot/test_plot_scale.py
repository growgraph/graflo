"""Time budgets for drawing a large, relation-heavy schema.

Opt-in (``--run-performance``): each case renders a synthetic schema of 100
vertex types and 1000 relations through the whole chain, layout to PDF. A
budget is several times what the figure takes, so it catches a layout that
has gone back to minutes rather than a few seconds of drift.
"""

import time

import pytest

from graflo.plot.plotter import ManifestPlotter
from test.plot.synthetic import synthetic_manifest

pytestmark = pytest.mark.performance


@pytest.fixture(scope="module")
def large_manifest():
    return synthetic_manifest(vertices=100, relations=1000)


@pytest.mark.parametrize(
    ("figure", "engine", "budget_s"),
    [
        ("vertices", "dot", 20),
        ("relations", "dot", 30),
        ("relations", "sfdp", 40),
        (("properties", "dot", 15)),
        ("sources", "dot", 10),
    ],
)
def test_large_schema_figure_draws_within_budget(
    tmp_path, large_manifest, figure, engine, budget_s
):
    plotter = ManifestPlotter(
        graph_manifest=large_manifest,
        fig_path=tmp_path,
        output_format="pdf",
        engine=engine,
    )

    started = time.perf_counter()
    getattr(plotter, f"plot_{figure}")()
    elapsed = time.perf_counter() - started

    assert list(tmp_path.glob("*.pdf")), "no figure written"
    assert elapsed < budget_s, f"{figure} with {engine}: {elapsed:.1f}s"
