"""``graflo plot``: draw the figures of a manifest into a directory.

Every figure carries a legend of its colours and shapes. A figure that cannot
be drawn is reported and the others are still drawn; the command then exits 1.
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import click

from graflo.plot.plotter import FIGURES, RENAMED_FIGURES, ManifestPlotter
from graflo.plot.render import DEFAULT_DPI, ENGINES, OUTPUT_FORMATS

logger = logging.getLogger(__name__)


class _FigureChoice(click.Choice):
    """A figure name; a retired one is refused with its current name."""

    def convert(
        self, value: Any, param: click.Parameter | None, ctx: click.Context | None
    ) -> Any:
        current = RENAMED_FIGURES.get(value.lower()) if isinstance(value, str) else None
        if current is not None:
            self.fail(f"`{value}` is written `{current}`", param, ctx)
        return super().convert(value, param, ctx)


#: Figures drawn when ``--only`` is not given. ``relations`` draws one edge per
#: relation, which a relation-heavy schema makes large, so it is drawn on
#: request; ``hierarchy`` is drawn only for a schema that declares one.
DEFAULT_FIGURES: tuple[str, ...] = tuple(f for f in FIGURES if f != "relations")


@click.command("plot")
@click.argument(
    "manifest",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
)
@click.option(
    "-o",
    "--output",
    "output_dir",
    type=click.Path(file_okay=False, path_type=Path),
    required=True,
    help="Directory the figures are written to.",
)
@click.option(
    "--only",
    multiple=True,
    type=_FigureChoice(FIGURES, case_sensitive=False),
    help=(
        "Draw only these figures; repeatable. Omitted draws "
        + ", ".join(DEFAULT_FIGURES)
        + "."
    ),
)
@click.option(
    "--engine",
    type=click.Choice(ENGINES, case_sensitive=False),
    default="dot",
    show_default=True,
    help=(
        "Layout engine. dot draws a hierarchy; sfdp places nodes by force and "
        "suits a dense schema; neato is the slower force layout; twopi draws "
        "rings around a centre. The hierarchy figure is always twopi."
    ),
)
@click.option(
    "--output-format",
    type=click.Choice(OUTPUT_FORMATS, case_sensitive=False),
    default="pdf",
    show_default=True,
    help=(
        "Figure format. svg and html zoom (html is one self-contained page with "
        "pan and zoom); dot writes the Graphviz source without laying it out."
    ),
)
@click.option(
    "--output-dpi",
    type=click.IntRange(min=72),
    default=DEFAULT_DPI,
    show_default=True,
    help="Resolution of png figures.",
)
@click.option(
    "--prune-leaves",
    is_flag=True,
    help=(
        "vertices and relations: leave out vertex types with no outgoing and at "
        "most one incoming edge."
    ),
)
@click.option(
    "--group-by-level",
    is_flag=True,
    help=(
        "vertices and relations: box vertex types by inferred level. Strongly "
        "connected types share a level, level 0 has no incoming edge from "
        "another level, and each other level is one past its deepest predecessor."
    ),
)
@click.option(
    "--color-by-level",
    is_flag=True,
    help="vertices and relations: colour vertex types by inferred level.",
)
@click.option(
    "--unflatten",
    is_flag=True,
    help=(
        "vertices, relations, resources, sources and sources_detailed: stagger "
        "leaves into rows so a wide figure comes out taller. dot engine only."
    ),
)
@click.option(
    "--root",
    metavar="VERTEX",
    help=(
        "hierarchy: the vertex type at the centre. Omitted: the top of a "
        "single tree, or an empty centre the tops of a forest hang from."
    ),
)
@click.option(
    "--include-isolated/--edges-only",
    default=True,
    show_default=True,
    help="vertices and relations: also draw vertex types no edge reaches.",
)
def plot(
    manifest: Path,
    output_dir: Path,
    only: tuple[str, ...],
    engine: str,
    output_format: str,
    output_dpi: int,
    prune_leaves: bool,
    group_by_level: bool,
    color_by_level: bool,
    include_isolated: bool,
    unflatten: bool,
    root: str | None,
) -> None:
    """Draw the figures of MANIFEST into a directory.

    Files are named ``<schema>-v<version>.<figure>[.<part>].<ext>``: vertices
    (one edge per pair of vertex types), relations (one edge per relation),
    hierarchy (vertex types in rings by subclass_of, relations across them),
    properties, resources and sources_detailed (one file per resource), sources.

    Example:
        $ graflo plot manifest.yaml -o figures --only vertices --output-format svg
    """
    logging.basicConfig(level=logging.INFO, stream=sys.stdout)
    output_format = output_format.lower()
    engine = engine.lower()
    if unflatten and engine != "dot":
        raise click.UsageError(
            f"--unflatten staggers ranks, which only --engine dot draws, not {engine}"
        )
    plotter = ManifestPlotter(
        manifest,
        output_dir,
        output_format=output_format,
        output_dpi=output_dpi if output_format == "png" else None,
        engine=engine,
        unflatten=unflatten,
    )
    requested = {name.lower() for name in only}
    if "hierarchy" in requested and not plotter.has_hierarchy:
        raise click.UsageError(
            "--only hierarchy: the schema declares no subclass_of. To draw vertex "
            "types in rings anyway: --only vertices --engine twopi"
        )
    if root is not None and root not in plotter.schema_graph.vertex_types:
        raise click.BadParameter(
            f"{root!r} is not a vertex type of this schema", param_hint="--root"
        )
    vertex_options = {
        "prune_leaves": prune_leaves,
        "group_by_inferred_level": group_by_level or color_by_level,
        "color_by_partition": color_by_level,
        "group_by_partition": group_by_level,
        "include_all_vertices": include_isolated,
    }
    figures: dict[str, Callable[[], None]] = {
        "vertices": lambda: plotter.plot_vertices(**vertex_options),
        "relations": lambda: plotter.plot_relations(**vertex_options),
        "hierarchy": lambda: plotter.plot_hierarchy(root=root),
        "properties": plotter.plot_properties,
        "resources": plotter.plot_resources,
        "sources": plotter.plot_sources,
        "sources_detailed": plotter.plot_sources_detailed,
    }
    wanted = requested or set(DEFAULT_FIGURES)
    failed: list[str] = []
    for name in FIGURES:
        if name not in wanted:
            continue
        if name == "hierarchy" and not plotter.has_hierarchy:
            logger.info(
                "figure hierarchy not drawn: the schema declares no subclass_of"
            )
            continue
        try:
            figures[name]()
        except RuntimeError as exc:
            # One figure that cannot be drawn does not cost the others.
            logger.error("figure %s not drawn: %s", name, exc)
            failed.append(name)
    if failed:
        raise click.ClickException(
            f"not drawn: {', '.join(failed)}. Leave a figure out with --only, "
            "lay it out with --engine sfdp, or write its DOT source with "
            "--output-format dot and lay it out with a native Graphviz"
        )
