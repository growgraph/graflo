"""``graflo diff`` -- the change between two manifests, as evolution ops.

Order does not count: two manifests with the same content hash have no
difference, however their lists are ordered. Exit codes follow ``diff(1)``:
0 no difference, 1 different (ops on stdout, warnings on stderr), 2 trouble.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import click

from graflo.architecture.evolution.autogenerate import diff_manifests_verified
from graflo.architecture.evolution.codec import ops_to_dicts, ops_to_yaml_str
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.cli.io import exits_2_on_error, load_hints, load_manifest

#: The manifests differ.
EXIT_DIFFERENT = 1


@click.command("diff")
@click.argument("base", type=click.Path(exists=True, dir_okay=False, path_type=Path))
@click.argument("target", type=click.Path(exists=True, dir_okay=False, path_type=Path))
@click.option(
    "--hints",
    "hints_path",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="YAML RenameHints; a drop plus an add is otherwise not a rename.",
)
@click.option(
    "--format",
    "output_format",
    type=click.Choice(["yaml", "json"]),
    default="yaml",
    show_default=True,
    help="How the ops are printed.",
)
@exits_2_on_error
def diff(base: Path, target: Path, hints_path: Path | None, output_format: str) -> None:
    """Print the ops turning BASE into TARGET; exit 1 when they differ."""
    left, right = load_manifest(base), load_manifest(target)
    hints = load_hints(hints_path)

    if manifest_hash(left) == manifest_hash(right):
        return

    ops, warnings = diff_manifests_verified(left, right, hints=hints)
    for warning in warnings:
        click.echo(f"warning: {warning}", err=True)
    if ops:
        if output_format == "json":
            click.echo(json.dumps(ops_to_dicts(ops), indent=2))
        else:
            click.echo(ops_to_yaml_str(ops), nl=False)
    sys.exit(EXIT_DIFFERENT)


__all__ = ["EXIT_DIFFERENT", "diff"]
