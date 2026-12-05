"""``graflo vocabulary`` -- bring a manifest into a relation vocabulary in one plan.

A thin shell over
:func:`~graflo.architecture.evolution.vocabulary.plan_relation_vocabulary`. Like
``graflo inverses``, it shows the planned primitive ops, writes them with
``--emit-ops`` (the reviewable artifact, replayable without this command), and
writes the changed manifest with ``-o``.
"""

from __future__ import annotations

from pathlib import Path
from typing import cast

import click

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.apply import apply_evolution
from graflo.architecture.evolution.codec import ops_to_yaml_str
from graflo.architecture.evolution.ops import CanonicalMap
from graflo.architecture.evolution.ops.accept import AcceptEntry
from graflo.architecture.evolution.vocabulary import (
    VocabularyRealize,
    plan_relation_vocabulary,
)
from graflo.architecture.refusal import Refusal
from graflo.cli.inverses import read_reviewed
from graflo.cli.io import DECLARED_KEYS, dump_manifest, load_manifest, load_mapping

#: The plan was refused: a conflict, a dangling entry, an op that does not apply.
EXIT_REFUSED = 1


class _SetupError(click.ClickException):
    """The command could not be attempted at all. Exits 2, never 1."""

    exit_code = 2


@click.group("vocabulary")
def vocabulary() -> None:
    """Relation vocabularies: canonical names and relation semantics, as one plan.

    A vocabulary is a canonical map: `vertices`, `relations` and `properties`
    rename, and `inverses` / `symmetric` declare, in the canonical names, which
    relations read one fact from both ends and which are their own inverse.
    """


@vocabulary.command("apply")
@click.argument(
    "manifest_path", type=click.Path(exists=True, dir_okay=False, path_type=Path)
)
@click.argument(
    "vocabulary_path", type=click.Path(exists=True, dir_okay=False, path_type=Path)
)
@click.option(
    "--side",
    type=click.Choice(["left", "right"]),
    default="left",
    show_default=True,
    help="The side the vocabulary is scoped to; names entries in reports.",
)
@click.option(
    "--trim", is_flag=True, help="Drop entries that match nothing instead of refusing."
)
@click.option(
    "--realize",
    type=click.Choice(["auto", "native", "materialized", "declared"]),
    default=None,
    help=(
        "After declaring, realize each vocabulary pair (its key in `inverses` is "
        "the stored side), or `declared` to stop storing the inverse and keep the "
        "declaration. Omitted, realizations are left as they are."
    ),
)
@click.option(
    "--override",
    "override",
    multiple=True,
    help="Force the conflict on this relation in the vocabulary's favour. Repeatable.",
)
@click.option(
    "--reviewed",
    "reviewed_path",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="File of reviewed finding ids, one per line; those are not reported.",
)
@click.option("--dry-run", is_flag=True, help="Plan and report, but write nothing.")
@click.option(
    "--emit-ops",
    "ops_path",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Write the planned ops as YAML. The reviewable artifact.",
)
@click.option(
    "-o",
    "--output",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Where to write the changed manifest. Omitted prints the plan only.",
)
def apply(
    manifest_path: Path,
    vocabulary_path: Path,
    side: str,
    trim: bool,
    realize: str | None,
    override: tuple[str, ...],
    reviewed_path: Path | None,
    dry_run: bool,
    ops_path: Path | None,
    output: Path | None,
) -> None:
    """Plan the ops that bring MANIFEST into the vocabulary at VOCABULARY.

    Exits 1 when the plan is refused (a conflict, a dangling entry), 2 when a
    file cannot be read.
    """
    manifest = _load_manifest(manifest_path)
    vocab = _load_vocabulary(vocabulary_path)
    reviewed = read_reviewed(reviewed_path)
    try:
        plan = plan_relation_vocabulary(
            manifest,
            vocab,
            side="right" if side == "right" else "left",
            trim=trim,
            realize=cast(VocabularyRealize | None, realize),
            accept=(
                [AcceptEntry(kind="semantics-conflict", subjects=list(override))]
                if override
                else []
            ),
            reviewed=reviewed,
        )
    except Refusal as exc:
        click.echo(f"refused: {exc}", err=True)
        raise SystemExit(EXIT_REFUSED) from None

    for line in plan.to_lines():
        click.echo(line)
    if dry_run:
        click.echo("dry run: nothing written")
        return
    if plan.ops and ops_path is not None:
        ops_path.parent.mkdir(parents=True, exist_ok=True)
        ops_path.write_text(ops_to_yaml_str(plan.ops), encoding="utf-8")
        click.echo(f"written: {ops_path}")
    if plan.ops and output is not None:
        dump_manifest(
            apply_evolution(manifest, plan.ops), output, declare=DECLARED_KEYS
        )
        click.echo(f"written: {output}")


def _load_manifest(path: Path) -> GraphManifest:
    try:
        return load_manifest(path)
    except (ValueError, TypeError, KeyError) as exc:
        raise _SetupError(
            f"{path}: not a valid manifest -- {type(exc).__name__}: {exc}"
        ) from exc


def _load_vocabulary(path: Path) -> CanonicalMap:
    try:
        return CanonicalMap.model_validate(load_mapping(path))
    except ValueError as exc:
        raise _SetupError(
            f"{path}: not a valid vocabulary -- {type(exc).__name__}: {exc}"
        ) from exc
