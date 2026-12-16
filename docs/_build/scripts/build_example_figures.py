"""Redraw every figure the examples and the drawing guide show.

Run it from the repository root after a change to how figures look;
``test/plot/test_example_figures.py`` fails while a committed figure differs
from what this draws.

Three kinds of figure:

* manifest figures (``graflo plot``) of the examples, listed in
  :data:`MANIFEST_FIGURES`, each saved in the example's ``figs/`` under the
  name its README links to;
* manifest figures for the guide on reading a drawing, listed in
  :data:`GUIDE_FIGURES`, saved in :data:`GUIDE_ASSETS`; drawn from the
  examples, and from :data:`GUIDE_MANIFESTS` where no example has what a
  figure shows;
* the merge figures of the union and version-control examples, drawn by the
  commands their READMEs show (:data:`MERGE_COMMANDS`).
"""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
EXAMPLES = REPO_ROOT / "examples"
#: Where the guide's figures go, relative to the repository root.
GUIDE_ASSETS = Path("docs") / "assets" / "plot"
#: Manifests drawn only for the guide, relative to the repository root.
GUIDE_MANIFESTS = Path("docs") / "_build" / "manifests"


@dataclass(frozen=True)
class ManifestFigure:
    """One ``graflo plot`` figure of an example, saved as ``figs/<out>``.

    *example* is a directory under *source*, the examples by default.
    """

    example: str
    manifest: str
    figure: str
    out: str
    part: str | None = None
    options: dict[str, object] = field(default_factory=dict)
    source: Path = Path("examples")


MANIFEST_FIGURES: tuple[ManifestFigure, ...] = (
    ManifestFigure("01-csv-two-resources", "manifest.yaml", "vertices", "schema.svg"),
    ManifestFigure("01-csv-two-resources", "manifest.yaml", "sources", "sources.svg"),
    ManifestFigure("02-json-self-edges", "manifest.yaml", "vertices", "schema.svg"),
    ManifestFigure("03-csv-relation-field", "manifest.yaml", "vertices", "schema.svg"),
    ManifestFigure(
        "04-json-relation-from-key", "manifest.yaml", "vertices", "schema.svg"
    ),
    ManifestFigure(
        "05-vertex-filters-and-weights", "manifest.yaml", "vertices", "schema.svg"
    ),
    ManifestFigure(
        "06-vertex-roles-edge-links", "manifest.yaml", "vertices", "schema.svg"
    ),
    ManifestFigure(
        "07-vertex-router-type-map", "manifest.yaml", "vertices", "schema.svg"
    ),
    ManifestFigure(
        "07-vertex-router-type-map",
        "manifest.yaml",
        "resources",
        "pipeline-relations.svg",
        part="relations",
    ),
    ManifestFigure(
        "08-vertex-router-flat-rows", "manifest.yaml", "vertices", "schema.svg"
    ),
    ManifestFigure(
        "16-secondary-identities", "manifest.yaml", "properties", "properties.svg"
    ),
    ManifestFigure(
        "17-identity-funnel", "manifest.yaml", "properties", "properties.svg"
    ),
    ManifestFigure("19-edge-inverses", "manifest.yaml", "vertices", "schema.svg"),
)

#: The figures of ``docs/guides/drawing_a_manifest.md``, drawn from examples.
GUIDE_FIGURES: tuple[ManifestFigure, ...] = (
    ManifestFigure("19-edge-inverses", "manifest.yaml", "vertices", "vertices.svg"),
    ManifestFigure("19-edge-inverses", "manifest.yaml", "relations", "relations.svg"),
    ManifestFigure(
        "07-vertex-router-type-map",
        "manifest.yaml",
        "vertices",
        "levels.svg",
        options={"group_by_inferred_level": True, "color_by_partition": True},
    ),
    ManifestFigure(
        "16-secondary-identities", "manifest.yaml", "properties", "properties.svg"
    ),
    ManifestFigure(
        "16-secondary-identities", "manifest.yaml", "sources", "sources.svg"
    ),
    ManifestFigure(
        "07-vertex-router-type-map",
        "manifest.yaml",
        "resources",
        "resources.svg",
        part="relations",
    ),
    ManifestFigure(
        ".", "zoo.yaml", "hierarchy", "hierarchy.svg", source=GUIDE_MANIFESTS
    ),
)

#: ``(example, command)``: the merge figures, drawn as the README shows,
#: from the example's directory into ``figs/`` (``{out}`` in the command).
MERGE_COMMANDS: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        "20-manifest-union",
        (
            "-m",
            "graflo.cli.main",
            "merge",
            "manifest_maintenance.yaml",
            "manifest_sensors.yaml",
            "--op",
            "merge.yaml",
            "--plot-dir",
            "{out}",
            "--dry-run",
        ),
    ),
    (
        "21-router-union-alignment",
        (
            "-m",
            "graflo.cli.main",
            "merge",
            "manifest_maintenance.yaml",
            "manifest_sensors.yaml",
            "--op",
            "merge_vocabulary.yaml",
            "--plot-dir",
            "{out}",
            "--dry-run",
        ),
    ),
    ("22-version-control", ("merge_branches.py", "--plot-dir", "{out}")),
)


def draw_manifest_figure(spec: ManifestFigure, figs: Path) -> Path:
    """Draw *spec* and save it as ``figs/<spec.out>``; the path written."""
    from graflo.plot.plotter import ManifestPlotter

    with tempfile.TemporaryDirectory() as scratch:
        plotter = ManifestPlotter(
            REPO_ROOT / spec.source / spec.example / spec.manifest,
            scratch,
            output_format="svg",
        )
        getattr(plotter, f"plot_{spec.figure}")(**spec.options)
        suffix = spec.figure if spec.part is None else f"{spec.figure}.{spec.part}"
        (drawn,) = Path(scratch).glob(f"*.{suffix}.svg")
        figs.mkdir(parents=True, exist_ok=True)
        target = figs / spec.out
        shutil.copyfile(drawn, target)
    return target


def draw_merge_figures(
    example: str, command: tuple[str, ...], figs: Path
) -> list[Path]:
    """Run *command* from *example*'s directory, drawing into *figs*."""
    figs.mkdir(parents=True, exist_ok=True)
    args = [arg.replace("{out}", str(figs)) for arg in command]
    subprocess.run(
        [sys.executable, *args],
        cwd=EXAMPLES / example,
        check=True,
        capture_output=True,
    )
    return sorted(path for path in figs.iterdir() if path.is_file())


def build(root: Path = REPO_ROOT) -> list[Path]:
    """Draw every figure under *root*, laid out as in the repository; the paths written."""
    written = [
        draw_manifest_figure(spec, root / "examples" / spec.example / "figs")
        for spec in MANIFEST_FIGURES
    ]
    written += [
        draw_manifest_figure(spec, root / GUIDE_ASSETS) for spec in GUIDE_FIGURES
    ]
    for example, command in MERGE_COMMANDS:
        figs = root / "examples" / example / "figs"
        written += draw_merge_figures(example, command, figs)
    return written


if __name__ == "__main__":
    for path in build():
        print(path.relative_to(REPO_ROOT))
