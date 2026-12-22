"""``graflo merge`` -- the binary merge of two manifests, from the shell.

This verb is ``examples/20-manifest-union/merge.yaml`` applied from the
shell: the merge op and its canonical maps are one recipe, resolved together
in one pass over the two manifests' own names. A refusal names every problem
at once and prints the naming table -- each merged name, the classes that
arrive at it, and how -- so the picture is there when it is needed;
``--dry-run`` prints it too, then the routing table: each resource producing a
merged class, whether it owns the key, is attached or only references, and
the key it uses. ``--suggest`` writes an op that settles what can be settled
without guessing, for review.

Either side may carry no ``schema`` block: a manifest with only an
``ingestion_model`` and/or ``bindings`` is a new source wired onto an existing
type vocabulary, and merging it is the point of the overlay shape.

``--plot`` and ``--preview-json`` write the *preview*: the declaration graph
and every conflict in it, rather than only the one merge raised. Both are
written even when merge refuses -- which is the case they are for.
``--plot-dir`` draws each equivalence as four small figures -- members,
properties, identity, lookups -- with their text in ``summary.md`` and
``index.json``; with ``--declared`` it draws the op alone, without the
manifests.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import click
import yaml
from suthing import yaml_dumper

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.alignment import AlignmentConflictError
from graflo.architecture.evolution.canonical import (
    CanonicalMap,
    MergeCanonicalConflictError,
    MergeIncompleteError,
    Scope,
    compose_canonical_maps,
)
from graflo.architecture.evolution.merge import (
    MergeIdentityError,
    MergeNameConflictError,
    merge_manifests_with_report,
)
from graflo.architecture.evolution.naming_graph import (
    build_naming,
    naming_table,
    suggest_merge_op,
)
from graflo.architecture.evolution.ops import MergeManifestsOp
from graflo.architecture.evolution.preview import (
    MergeOutcome,
    MergePreview,
    outcome_from_exception,
    preview_merge,
    routing_rows,
    routing_table,
    with_merge_result,
)
from graflo.architecture.profile import check_manifest
from graflo.cli._store import append_entry, store_option
from graflo.cli.io import dump_manifest, load_manifest, load_mapping

#: Merge refused the inputs -- a name collision, a cluster conflict, a
#: canonical map disagreeing with an equivalence. Distinct from 2 (bad
#: invocation, unreadable file): the former is a statement about the
#: manifests, the latter about the command.
EXIT_REFUSED = 1

_SCOPES: tuple[Scope, ...] = ("left", "right", "both")


class _MergeSetupError(click.ClickException):
    """The merge could not be attempted at all. Exits 2, never 1."""

    exit_code = 2


def _parse_canonical_map_option(values: tuple[str, ...]) -> list[tuple[Scope, Path]]:
    """``--canonical-map SIDE=PATH`` pairs, validated on the side token."""
    parsed: list[tuple[Scope, Path]] = []
    for value in values:
        side, sep, raw_path = value.partition("=")
        if not sep or side not in _SCOPES:
            raise click.UsageError(
                f"--canonical-map expects SIDE=PATH with SIDE in "
                f"{{left, right, both}}, got {value!r}"
            )
        path = Path(raw_path)
        if not path.is_file():
            raise click.UsageError(f"--canonical-map {side}: no such file: {raw_path}")
        parsed.append((side, path))  # type: ignore[arg-type]
    return parsed


def _fold_canonical_maps(
    payload: dict[str, Any], canonical_map_paths: list[tuple[Scope, Path]]
) -> None:
    """Carry every ``--canonical-map`` into the op document, so the recipe is one file."""
    if not canonical_map_paths:
        return
    folded: dict[str, CanonicalMap] = {
        scope: CanonicalMap.model_validate(cm)
        for scope, cm in (payload.get("canonical_maps") or {}).items()
    }
    for scope, path in canonical_map_paths:
        loaded = CanonicalMap.model_validate(load_mapping(path))
        folded[scope] = (
            compose_canonical_maps(folded[scope], loaded) if scope in folded else loaded
        )
    payload["canonical_maps"] = {
        scope: cm.to_dict(skip_defaults=True) for scope, cm in folded.items()
    }


@click.command("merge")
@click.argument(
    "left",
    required=False,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
)
@click.argument(
    "right",
    required=False,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
)
@click.option(
    "--op",
    "op_path",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help=(
        "MergeManifestsOp document: vertex/property/relation equivalences "
        "(with the merged key as `identity`) and canonical maps. Omitted "
        "merges a disjoint union."
    ),
)
@click.option(
    "-o",
    "--output",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Where to write the merged manifest. Omitted prints a summary only.",
)
@click.option(
    "--canonical-map",
    "canonical_map_options",
    multiple=True,
    metavar="SIDE=PATH",
    help=(
        "Canonical map for one side (or `both`), repeatable. Names the "
        "merged classes and is checked for disagreement with the op; an "
        "equivalence may then name a class by its own or its canonical name."
    ),
)
@click.option(
    "--name-conflict",
    type=click.Choice(["error", "prefix_right", "union_right"]),
    default=None,
    help=(
        "Override the op's name_conflict policy: error refuses a name both "
        "sides carry and prints the equivalences to declare; union_right "
        "unions classes of exactly the same name (each pair becomes a 1-1 "
        "equivalence); prefix_right keeps them apart under r_ names."
    ),
)
@click.option(
    "--bump-version",
    type=click.Choice(["minor", "none"]),
    default="minor",
    show_default=True,
    help="Bump the merged schema version. 'none' leaves the left's.",
)
@click.option(
    "--strict-references/--loose-references",
    default=True,
    show_default=True,
    help="Fail on ingestion/bindings references the merged schema lacks.",
)
@click.option(
    "--dry-run",
    is_flag=True,
    help="Merge and report, but write nothing.",
)
@click.option(
    "--plot",
    "plot_path",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help=(
        "Draw the declaration graph and its conflicts here; the suffix picks "
        "the format (svg, pdf, png, dot). Written even when merge refuses."
    ),
)
@click.option(
    "--preview-json",
    "preview_json_path",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help=(
        "Write the same preview as JSON: nodes, edges, clusters, findings and "
        "the outcome. Written even when merge refuses."
    ),
)
@click.option(
    "--plot-dir",
    type=click.Path(file_okay=False, path_type=Path),
    default=None,
    help=(
        "Draw each equivalence here as four small figures (members, properties, "
        "identity, lookups), plus index.json and summary.md. Written even when "
        "merge refuses."
    ),
)
@click.option(
    "--plot-format",
    type=click.Choice(["svg", "png", "pdf", "dot"]),
    default=None,
    help="Format of the --plot-dir figures. [default: svg]",
)
@click.option(
    "--plot-dpi",
    type=click.IntRange(min=1),
    default=None,
    help="Resolution of --plot-dir figures in png.",
)
@click.option(
    "--unit",
    "unit_patterns",
    multiple=True,
    metavar="NAME",
    help=(
        "Draw only these equivalences, repeatable: a merged name, a position in "
        "vertex_equivalences, or a pattern on the cluster id."
    ),
)
@click.option(
    "--view",
    "view_names",
    multiple=True,
    type=click.Choice(["members", "properties", "identity", "lookups"]),
    help="Draw only these views, repeatable. [default: all four]",
)
@click.option(
    "--declared",
    is_flag=True,
    help=(
        "Draw the --op declarations alone, without LEFT and RIGHT: no checks, "
        "no merge. Takes --plot-dir and --preview-json."
    ),
)
@click.option(
    "--suggest",
    "suggest_path",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help=(
        "Write a merge op that settles every problem a rename or an `into` "
        "can settle, without guessing, and exit; without --op, a scaffold "
        "declaring every name both sides share. Review it before use."
    ),
)
@click.option(
    "--max-rows",
    type=click.IntRange(min=0),
    default=12,
    show_default=True,
    help="Property rows to draw per class before the rest are summarised.",
)
@click.option(
    "--check-profile",
    "profile_name",
    default=None,
    help=(
        "Also check the merged manifest against this conformance profile "
        "and print the report. Findings do not change the exit code."
    ),
)
@store_option
@click.option(
    "-m",
    "--label",
    "record_label",
    default=None,
    help=(
        "Record the merge in the store as a two-parent commit under this "
        "label. Both inputs must already be in the history; without this the "
        "verb writes only the manifest, as before."
    ),
)
def merge(
    left: Path | None,
    right: Path | None,
    op_path: Path | None,
    output: Path | None,
    canonical_map_options: tuple[str, ...],
    name_conflict: str | None,
    bump_version: str,
    strict_references: bool,
    dry_run: bool,
    plot_path: Path | None,
    preview_json_path: Path | None,
    plot_dir: Path | None,
    plot_format: str | None,
    plot_dpi: int | None,
    unit_patterns: tuple[str, ...],
    view_names: tuple[str, ...],
    declared: bool,
    suggest_path: Path | None,
    max_rows: int,
    profile_name: str | None,
    store: Path,
    record_label: str | None,
) -> None:
    """Merge LEFT and RIGHT into one manifest."""
    canonical_map_paths = _parse_canonical_map_option(canonical_map_options)
    if plot_dir is None:
        given = [
            name
            for name, value in (
                ("--plot-format", plot_format),
                ("--plot-dpi", plot_dpi),
                ("--unit", unit_patterns),
                ("--view", view_names),
            )
            if value
        ]
        if given:
            raise click.UsageError(f"{', '.join(given)} needs --plot-dir")
    units = _Units(
        directory=plot_dir,
        output_format=plot_format or "svg",
        dpi=plot_dpi,
        select=unit_patterns,
        views=view_names,
    )
    if declared:
        _declared(
            left=left,
            right=right,
            op_path=op_path,
            canonical_map_paths=canonical_map_paths,
            name_conflict=name_conflict,
            units=units,
            json_path=preview_json_path,
            refused={
                "-o": output,
                "--plot": plot_path,
                "--suggest": suggest_path,
                "--dry-run": dry_run,
                "--check-profile": profile_name,
                "-m": record_label,
            },
        )
        return
    if left is None or right is None:
        raise click.UsageError("missing LEFT and RIGHT (or pass --declared)")

    try:
        left_manifest = load_manifest(left)
        right_manifest = load_manifest(right)
    except (ValueError, TypeError) as exc:
        raise _MergeSetupError(
            f"not a valid manifest -- {type(exc).__name__}: {exc}"
        ) from exc

    op = _load_op(op_path, name_conflict, canonical_map_paths)

    if suggest_path is not None:
        _write_suggestion(
            suggest_path,
            left_manifest,
            right_manifest,
            op if op_path is not None else None,
        )
        return

    wants_preview = (
        plot_path is not None
        or preview_json_path is not None
        or plot_dir is not None
        or dry_run
    )
    if plot_path is not None:
        _check_plot_suffix(plot_path)
    # Built before merging and without merging again: `attempt=False`
    # keeps this to one merge per invocation, and the outcome is folded in
    # below whichever way that one goes.
    preview = (
        preview_merge(left_manifest, right_manifest, op, attempt=False)
        if wants_preview
        else None
    )
    if preview is not None:
        units.check(preview)

    def emit(outcome: MergeOutcome, subjects: tuple[str, ...] = ()) -> None:
        if preview is not None:
            write(preview.with_outcome(outcome, subjects=subjects))

    def write(attempted: MergePreview) -> None:
        _write_preview(
            attempted,
            plot_path=plot_path,
            json_path=preview_json_path,
            max_rows=max_rows,
            units=units,
        )

    try:
        merged, report = merge_manifests_with_report(
            left_manifest,
            right_manifest,
            op,
            bump_version="minor" if bump_version == "minor" else False,
            strict_references=strict_references,
        )
    except MergeIncompleteError as exc:
        # Consistent but not covering every name: the completion is the
        # declaration to paste into the op, so print it as one.
        emit(*outcome_from_exception(exc))
        click.echo(f"merge refused: {type(exc).__name__}: {exc}", err=True)
        if exc.completion is not None:
            click.echo("completion:", err=True)
            click.echo(
                yaml.dump(
                    exc.completion.to_dict(), Dumper=yaml_dumper, sort_keys=False
                ).rstrip(),
                err=True,
            )
        _echo_naming(left_manifest, right_manifest, op, err=True)
        raise SystemExit(EXIT_REFUSED)
    except (
        AlignmentConflictError,
        MergeCanonicalConflictError,
        MergeIdentityError,
        MergeNameConflictError,
        ValueError,
    ) as exc:
        # Every one of these carries what to declare next; a traceback would
        # bury it.
        emit(*outcome_from_exception(exc))
        click.echo(f"merge refused: {type(exc).__name__}: {exc}", err=True)
        if isinstance(exc, MergeCanonicalConflictError):
            _echo_naming(left_manifest, right_manifest, op, err=True)
        raise SystemExit(EXIT_REFUSED)

    routing = routing_rows(merged, report)
    if preview is not None:
        write(with_merge_result(preview, merged, report))
    for line in _summary(merged):
        click.echo(line)

    if profile_name is not None:
        # The model, not a re-serialization of it. A merged manifest has no
        # authored document -- and neither serialization is a substitute:
        # `skip_defaults=True` drops a `directed: true` the author *did* write
        # (it equals the default), while `skip_defaults=False` writes one they
        # did not. Both would answer the two declaration assertions with
        # confident nonsense. `check_manifest` degrades them to a warning that
        # says exactly this, which is the accurate report for a merged result.
        report = check_manifest(
            merged, profile=profile_name, subject=f"{left} + {right}"
        )
        for line in report.to_lines():
            click.echo(line)

    if dry_run:
        _echo_naming(left_manifest, right_manifest, op, err=False)
        lines = routing_table(routing)
        if lines:
            click.echo("routing:")
        for line in lines:
            click.echo(f"  {line}")
        click.echo("dry run: nothing written")
        return

    entry = None
    if record_label is not None:
        # Before `dump_manifest`, so the file on disk carries its own lineage --
        # the whole point of provenance travelling with the artifact.
        entry = _record(left_manifest, right_manifest, merged, op, store, record_label)

    if output is not None:
        dump_manifest(merged, output)

    if entry is not None:
        click.echo(f"commit: {entry.id}")
        click.echo(f"stored: {append_entry(store, entry)}")


def _record(
    left_manifest: GraphManifest,
    right_manifest: GraphManifest,
    merged: GraphManifest,
    op: MergeManifestsOp,
    store: Path,
    label: str,
):
    """Build the merge commit, stamping the result with its own lineage.

    Both inputs are resolved to commits by content address rather than by a flag:
    a manifest *is* its hash, and a commit records the tree it produced. A side
    that is in no history cannot be named as a parent, and saying so is more
    use than recording half a lineage.
    """
    from datetime import UTC, datetime

    from graflo.architecture.contract.provenance import stamp_provenance
    from graflo.architecture.evolution.canonicalize import CANON_VERSION
    from graflo.architecture.evolution.commit import CommitError
    from graflo.architecture.evolution.hashing import manifest_hash
    from graflo.architecture.evolution.history import FileCommitStore
    from graflo.architecture.evolution.merge3 import build_merge_recipe
    from graflo.architecture.evolution.merge_commit import (
        build_merge_commit,
        find_commit_by_tree,
    )

    history = FileCommitStore(store).load()
    resolved = {}
    for side, manifest in (("left", left_manifest), ("right", right_manifest)):
        found = find_commit_by_tree(history, manifest)
        if found is None:
            raise _MergeSetupError(
                f"the {side} manifest is not in {store}, so it cannot be named as "
                "a parent. Record that lineage first, or drop -m to write the "
                "merged manifest without recording it."
            )
        resolved[side] = found

    recipe = build_merge_recipe(left_manifest, right_manifest, op)
    parents = [resolved["left"].id, resolved["right"].id]
    try:
        entry = build_merge_commit(
            left_manifest,
            merged,
            parents=parents,
            recipe=recipe,
            right=right_manifest,
            label=label,
            created_at=datetime.now(UTC).isoformat(),
        )
    except CommitError as exc:
        # The merged result differs from the left somewhere no op reaches, so
        # the commit could not be materialized as a first-parent diff.
        raise _MergeSetupError(str(exc)) from exc

    # Stamped *after* the commit is built, so the artifact can name the commit
    # that produced it -- the id is derived from the ops and the parents, so it
    # does not exist until then. Provenance is outside the content hash, so
    # writing it cannot move the tree the commit just recorded.
    stamp_provenance(
        merged,
        content_hash=manifest_hash(merged),
        canon=CANON_VERSION,
        commit=entry.id,
        parents=parents,
        recipe=recipe.content_hash(),
    )
    return entry


def _check_plot_suffix(path: Path) -> None:
    """Refuse a plot path this cannot write, before doing any work."""
    from graflo.plot.render import OUTPUT_FORMATS

    if path.suffix.lstrip(".").lower() not in OUTPUT_FORMATS:
        raise click.UsageError(
            f"--plot: unsupported format {path.suffix or '(none)'!r}; expected "
            f"one of {', '.join(OUTPUT_FORMATS)}"
        )


def _load_op(
    op_path: Path | None,
    name_conflict: str | None,
    canonical_map_paths: list[tuple[Scope, Path]],
) -> MergeManifestsOp:
    """The op document, with the policy override and every ``--canonical-map`` folded in."""
    payload: dict[str, Any] = load_mapping(op_path) if op_path is not None else {}
    if name_conflict is not None:
        payload["name_conflict"] = name_conflict
    try:
        _fold_canonical_maps(payload, canonical_map_paths)
        # `op` is a Literal with a default, so a document carrying
        # `op: merge_manifests` validates as written -- no key to strip.
        return MergeManifestsOp.model_validate(payload)
    except ValueError as exc:
        raise _MergeSetupError(f"{op_path}: invalid merge op -- {exc}") from exc


@dataclass(frozen=True)
class _Units:
    """What ``--plot-dir`` and its options asked for."""

    directory: Path | None
    output_format: str
    dpi: int | None
    select: tuple[str, ...]
    views: tuple[str, ...]

    def check(self, preview: MergePreview) -> None:
        """Refuse a ``--unit`` that selects nothing, before any merge runs."""
        if self.directory is None or not self.select:
            return
        from graflo.plot.equivalence import select_targets

        names = [f"{c.id} ({c.into})" for c in preview.clusters]
        for pattern in self.select:
            if not select_targets(preview, [pattern]):
                raise click.UsageError(
                    f"--unit {pattern!r} selects nothing; equivalences: "
                    f"{', '.join(names)}"
                )

    def write(self, preview: MergePreview, *, err: bool) -> None:
        if self.directory is None:
            return
        from graflo.plot.equivalence import VIEWS, plot_equivalences

        try:
            index = plot_equivalences(
                preview,
                self.directory,
                output_format=self.output_format,
                select=self.select,
                views=[v for v in VIEWS if not self.views or v in self.views],
                dpi=self.dpi,
            )
        except RuntimeError as exc:
            raise _MergeSetupError(str(exc)) from exc
        entries = json.loads(index.read_text())["equivalences"]
        count = sum(len(e["views"]) for e in entries)
        noun = "figure" if count == 1 else "figures"
        click.echo(f"plots: {index} ({count} {noun})", err=err)


def _declared(
    *,
    left: Path | None,
    right: Path | None,
    op_path: Path | None,
    canonical_map_paths: list[tuple[Scope, Path]],
    name_conflict: str | None,
    units: _Units,
    json_path: Path | None,
    refused: dict[str, Any],
) -> None:
    """``--declared``: draw the op's declarations alone, without the manifests."""
    from graflo.architecture.evolution.preview_declared import declared_preview

    if left is not None or right is not None:
        raise click.UsageError("--declared draws the op alone; drop LEFT and RIGHT")
    if op_path is None:
        raise click.UsageError("--declared needs --op")
    clashing = [name for name, value in refused.items() if value]
    if clashing:
        raise click.UsageError(f"--declared does not take {', '.join(clashing)}")
    if units.directory is None and json_path is None:
        raise click.UsageError("--declared needs --plot-dir or --preview-json")
    preview = declared_preview(_load_op(op_path, name_conflict, canonical_map_paths))
    units.check(preview)
    click.echo("declared only: not checked against the manifests")
    if json_path is not None:
        json_path.parent.mkdir(parents=True, exist_ok=True)
        json_path.write_text(json.dumps(preview.to_dict(), indent=2) + "\n")
        click.echo(f"preview: {json_path}")
    units.write(preview, err=False)


def _write_preview(
    preview: MergePreview,
    *,
    plot_path: Path | None,
    json_path: Path | None,
    max_rows: int,
    units: _Units,
) -> None:
    """Report the findings, and write whichever artifacts were asked for.

    Reached on both paths -- merged and refused -- because a refusal is
    exactly when a reader wants the picture, and the refused run is the one
    that would otherwise leave nothing behind.
    """
    for line in _findings_table(preview):
        click.echo(line, err=preview.refused)
    if json_path is not None:
        json_path.parent.mkdir(parents=True, exist_ok=True)
        json_path.write_text(json.dumps(preview.to_dict(), indent=2) + "\n")
        click.echo(f"preview: {json_path}", err=preview.refused)
    units.write(preview, err=preview.refused)
    if plot_path is None:
        return
    from graflo.plot.merge import plot_merge_preview

    try:
        written = plot_merge_preview(preview, plot_path, max_rows=max_rows)
    except RuntimeError as exc:
        # A missing extra is a statement about the invocation, not about the
        # manifests, so it exits 2 rather than joining the refusal at 1.
        raise _MergeSetupError(str(exc)) from exc
    click.echo(f"plot: {written}", err=preview.refused)


def _findings_table(preview: MergePreview) -> list[str]:
    """The findings, most serious first, one per line."""
    findings = sorted(
        preview.findings,
        key=lambda f: ({"refusal": 0, "possible": 1, "note": 2}[f.severity], f.kind),
    )
    if not findings:
        return ["findings: none"]
    width = max(len(f.kind) for f in findings)
    lines = [f"findings: {len(preview.blocking)} blocking, {len(findings)} total"]
    for number, finding in enumerate(findings, start=1):
        where = f" [{', '.join(finding.nodes)}]" if finding.nodes else ""
        lines.append(
            f"  {number:>2}. {finding.severity:<8} {finding.kind:<{width}}"
            f"{where}\n      {finding.message}"
        )
    return lines


def _echo_naming(
    left: GraphManifest, right: GraphManifest, op: MergeManifestsOp, *, err: bool
) -> None:
    """The naming table: each merged name, the classes that arrive at it, and how."""
    result = build_naming(op, left=left, right=right)
    for kind in ("vertex", "relation"):
        lines = naming_table(
            result.graph, kind, findings=result.findings, quiet=kind == "relation"
        )
        if not lines:
            continue
        click.echo(f"naming ({kind}):", err=err)
        for line in lines:
            click.echo(f"  {line}", err=err)


def _write_suggestion(
    path: Path,
    left: GraphManifest,
    right: GraphManifest,
    op: MergeManifestsOp | None,
) -> None:
    """Write the suggested op, the two-spelling candidates as comments, and what is left."""
    suggested = suggest_merge_op(left, right, op)
    result = build_naming(suggested, left=left, right=right)
    text = "# Suggested by `graflo merge --suggest`: review before use.\n"
    text += yaml.dump(
        suggested.to_dict(skip_defaults=True), Dumper=yaml_dumper, sort_keys=False
    )
    near = [f for f in result.findings if f.kind == "near-collision"]
    if near:
        text += (
            "# Two spellings of one concept each, never unioned without you; "
            "declare the ones that are:\n"
        )
        for finding in near:
            for repair in finding.repairs:
                for payload in (
                    *repair.vertex_equivalences,
                    *repair.relation_equivalences,
                ):
                    text += f"#   - {json.dumps(payload)}\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    click.echo(f"suggestion: {path}")
    for kind in ("vertex", "relation"):
        lines = naming_table(
            result.graph, kind, findings=result.findings, quiet=kind == "relation"
        )
        if lines:
            click.echo(f"naming ({kind}):")
        for line in lines:
            click.echo(f"  {line}")
    remaining = [f for f in result.blocking if f.kind != "near-collision"]
    if remaining:
        click.echo(f"left for you: {len(remaining)}")
        for finding in remaining:
            click.echo(f"  - {finding.message}")


def _summary(manifest: GraphManifest) -> list[str]:
    lines: list[str] = []
    schema = manifest.graph_schema
    if schema is None:
        lines.append("schema: none (both sides schema-less)")
    else:
        core = schema.core_schema
        lines.append(
            f"schema: {len(core.vertex_config.vertices)} vertices, "
            f"{len(core.edge_config.edges)} edges, version {schema.metadata.version}"
        )
    if manifest.ingestion_model is not None:
        lines.append(f"resources: {len(manifest.ingestion_model.resources)}")
    if manifest.bindings is not None:
        lines.append(f"connectors: {len(manifest.bindings.connectors)}")
    return lines


__all__ = ["merge"]
