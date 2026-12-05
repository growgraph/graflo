"""``graflo fmt`` -- write manifests in the order every graflo dump uses.

Sets (vertices, edges, properties, connectors, ...) are sorted by their
identifying keys and each element leads with them; ordered lists (identity,
pipelines, resources) keep their order. Only order changes: the keys that were
written, explicit defaults included, are kept, and nothing is derived.

YAML ``#`` comments do not survive: they are not part of the manifest. Put
text that grounds the schema in ``description`` and ``semantics``.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import click
import yaml
from suthing import atomic_write, yaml_dumper, yaml_loader

from graflo.architecture.evolution.layout import format_manifest
from graflo.cli.io import SetupError, duplicate_key, exits_2_on_error

#: ``--check`` found a file not in written order.
EXIT_UNFORMATTED = 1

_COMMENT = re.compile(r"(?:^|\s)#")


def format_text(text: str) -> str:
    """*text*, a manifest YAML document, in written order.

    Raises:
        ValueError: the document is not a manifest.
    """
    raw = yaml.load(text, Loader=yaml_loader)
    if not isinstance(raw, dict):
        raise ValueError(
            f"expected a mapping at the top level, got {type(raw).__name__}"
        )
    return yaml.dump(
        format_manifest(raw),
        Dumper=yaml_dumper,
        default_flow_style=False,
        sort_keys=False,
        allow_unicode=True,
    )


def _comment_lines(text: str) -> int:
    """Lines carrying a ``#`` comment, outside quoted scalars (approximate)."""
    count = 0
    for line in text.splitlines():
        match = _COMMENT.search(line)
        if match is None:
            continue
        before = line[: match.start()]
        if before.count('"') % 2 == 0 and before.count("'") % 2 == 0:
            count += 1
    return count


@click.command("fmt")
@click.argument(
    "paths",
    nargs=-1,
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
)
@click.option(
    "--check",
    is_flag=True,
    default=False,
    help="Write nothing; list files not in written order and exit 1 if any.",
)
@click.option(
    "--stdout",
    "to_stdout",
    is_flag=True,
    default=False,
    help="Print the one formatted FILE instead of writing it (a git textconv).",
)
@exits_2_on_error
def fmt(paths: tuple[Path, ...], check: bool, to_stdout: bool) -> None:
    """Write manifest FILEs in written order: sets sorted, identifying keys first."""
    if to_stdout and (check or len(paths) != 1):
        raise SetupError("--stdout takes exactly one FILE and no --check")

    unformatted: list[Path] = []
    for path in paths:
        text = path.read_text(encoding="utf-8")
        try:
            formatted = format_text(text)
        except Exception as exc:
            if to_stdout:
                # As a git textconv: an old revision that no longer validates
                # is shown as written rather than stopping the diff.
                click.echo(f"warning: {path}: printed unchanged: {exc}", err=True)
                click.echo(text, nl=False)
                return
            problem = duplicate_key(exc) or exc
            raise SetupError(f"{path}: not a manifest: {problem}") from exc

        if to_stdout:
            click.echo(formatted, nl=False)
            return
        if formatted == text:
            continue
        if check:
            unformatted.append(path)
            continue
        comments = _comment_lines(text)
        if comments:
            click.echo(
                f"warning: {path}: {comments} comment line(s) dropped; "
                "grounding belongs in `description` / `semantics`",
                err=True,
            )
        atomic_write(path, formatted)
        click.echo(f"formatted: {path}")

    for path in unformatted:
        click.echo(f"would format: {path}")
    if unformatted:
        sys.exit(EXIT_UNFORMATTED)


__all__ = ["EXIT_UNFORMATTED", "fmt", "format_text"]
