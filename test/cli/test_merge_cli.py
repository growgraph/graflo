"""``graflo merge`` end to end through Click.

The fixtures under ``test/data/merge_union`` are two manifests with
overlapping vertex types, a canonical map and an op document. The verb
applies the op and its canonical maps together, in one step, exactly as
``merge_manifests`` does when called from Python.

Exit codes carry the load: 1 means merge looked at the manifests and
refused, 2 means the command could not be run. A CI job that cannot tell those
apart cannot gate on either.
"""

from __future__ import annotations

import json
import pathlib

import yaml
from click.testing import CliRunner

from graflo.cli.main import graflo

FIXTURES = pathlib.Path(__file__).resolve().parents[1] / "data" / "merge_union"
MANIFEST_A = FIXTURES / "manifest_a.yaml"
MANIFEST_B = FIXTURES / "manifest_b.yaml"
CANONICAL_MAP = FIXTURES / "canonical_map.yaml"

#: The n-ary boundary cluster of ``boundary_op.yaml``, in canonical names.
#: The fixtures' schema names (``source-a``) are no identifiers, so the
#: demoted member keys are named by the declared ``origins``.
BOUNDARY_OP: dict = {
    "op": "merge_manifests",
    "vertex_equivalences": [
        {"left": ["Company", "Shop"], "right": ["Org", "Branch"], "into": "Company"}
    ],
    "origins": {"left": "source_a", "right": "source_b"},
}


#: Each member keyed on the key it carries, one funnel branch per member. No
#: field is common to all four members, so a single natural key would leave
#: three of them completing no key -- merge refuses it.
EACH_OWN_KEY: list = ["company_id", "shop_id", "org_id", "branch_id"]

#: The same cluster with its identity settled, so it merges. Without it the
#: four members disagree on their natural key -- which the preview reports and
#: merge refuses.
KEYED_OP: dict = {
    **BOUNDARY_OP,
    "vertex_equivalences": [
        {**BOUNDARY_OP["vertex_equivalences"][0], "identity": EACH_OWN_KEY}
    ],
}


def _write(tmp_path: pathlib.Path, name: str, payload: dict) -> pathlib.Path:
    path = tmp_path / name
    path.write_text(yaml.safe_dump(payload), encoding="utf-8")
    return path


def test_no_op_composes_a_disjoint_union(tmp_path: pathlib.Path) -> None:
    out = tmp_path / "union.yaml"
    result = CliRunner().invoke(
        graflo,
        ["merge", str(MANIFEST_A), str(MANIFEST_B), "-o", str(out)],
    )
    assert result.exit_code == 0, result.output
    merged = yaml.safe_load(out.read_text(encoding="utf-8"))
    vertices = merged["schema"]["core_schema"]["vertex_config"]["vertices"]
    assert {v["name"] for v in vertices} == {
        "Firm",
        "Shop",
        "Agreement",
        "Org",
        "Branch",
    }


def test_a_canonical_map_lets_the_op_name_canonical_classes(
    tmp_path: pathlib.Path,
) -> None:
    """The op names ``Company``; ``manifest_a`` declares ``Firm``.

    The map establishes ``Company`` as ``Firm``'s canonical name, so the
    equivalence binds to ``Firm`` and the merged class is ``Company``.
    Without the map the same op has no left member to bind to.
    """
    op = dict(BOUNDARY_OP)
    # The four members disagree on their natural key; settling it keeps this
    # test about the rename rather than about identity.
    op["vertex_equivalences"] = [
        {**BOUNDARY_OP["vertex_equivalences"][0], "identity": EACH_OWN_KEY}
    ]
    op_path = _write(tmp_path, "op.yaml", op)
    out = tmp_path / "union.yaml"
    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "--op",
            str(op_path),
            "--canonical-map",
            f"left={CANONICAL_MAP}",
            "-o",
            str(out),
        ],
    )
    assert result.exit_code == 0, result.output
    merged = yaml.safe_load(out.read_text(encoding="utf-8"))
    names = {
        v["name"] for v in merged["schema"]["core_schema"]["vertex_config"]["vertices"]
    }
    # `Agreement` is no member; the map renames it on its own.
    assert names == {"Company", "Contract"}


def test_the_example_op_document_composes_from_the_shell(
    tmp_path: pathlib.Path,
) -> None:
    """``boundary_op.yaml`` names members in ``manifest_a``'s own vocabulary and
    no ``into``; the map names the merged class."""
    out = tmp_path / "union.yaml"
    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "--op",
            str(FIXTURES / "boundary_op.yaml"),
            "--canonical-map",
            f"left={CANONICAL_MAP}",
            "-o",
            str(out),
        ],
    )
    assert result.exit_code == 0, result.output
    merged = yaml.safe_load(out.read_text(encoding="utf-8"))
    names = {
        v["name"] for v in merged["schema"]["core_schema"]["vertex_config"]["vertices"]
    }
    # `Agreement` is no member; the map renames it on its own.
    assert names == {"Company", "Contract"}


def test_without_a_map_an_unnamed_cluster_is_refused(tmp_path: pathlib.Path) -> None:
    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "--op",
            str(FIXTURES / "boundary_op.yaml"),
            "--dry-run",
        ],
    )
    assert result.exit_code == 1
    assert "unnamed" in result.output


def test_without_the_canonical_map_the_same_op_is_refused_on_membership(
    tmp_path: pathlib.Path,
) -> None:
    op_path = _write(tmp_path, "op.yaml", BOUNDARY_OP)
    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "--op",
            str(op_path),
            "--dry-run",
        ],
    )
    assert result.exit_code == 1
    assert "is not in the left manifest" in result.output


def test_dry_run_writes_nothing(tmp_path: pathlib.Path) -> None:
    out = tmp_path / "union.yaml"
    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "-o",
            str(out),
            "--dry-run",
        ],
    )
    assert result.exit_code == 0, result.output
    assert not out.exists()
    assert "dry run" in result.output


def test_bump_version_none_leaves_the_left_schema_version(
    tmp_path: pathlib.Path,
) -> None:
    out = tmp_path / "union.yaml"
    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "-o",
            str(out),
            "--bump-version",
            "none",
        ],
    )
    assert result.exit_code == 0, result.output
    left = yaml.safe_load(MANIFEST_A.read_text(encoding="utf-8"))
    merged = yaml.safe_load(out.read_text(encoding="utf-8"))
    assert (
        merged["schema"]["metadata"]["version"] == left["schema"]["metadata"]["version"]
    )


def test_name_collision_under_error_policy_exits_one(tmp_path: pathlib.Path) -> None:
    """Merge refused the manifests -- exit 1, and say what to declare."""
    result = CliRunner().invoke(
        graflo,
        ["merge", str(MANIFEST_A), str(MANIFEST_A), "--dry-run"],
    )
    assert result.exit_code == 1
    assert "name_conflict='prefix_right'" in result.output


def test_prefix_right_resolves_that_collision(tmp_path: pathlib.Path) -> None:
    out = tmp_path / "union.yaml"
    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_A),
            "-o",
            str(out),
            "--name-conflict",
            "prefix_right",
        ],
    )
    assert result.exit_code == 0, result.output
    merged = yaml.safe_load(out.read_text(encoding="utf-8"))
    names = {
        v["name"] for v in merged["schema"]["core_schema"]["vertex_config"]["vertices"]
    }
    assert names == {"Firm", "Shop", "Agreement", "r_Firm", "r_Shop", "r_Agreement"}


def test_a_malformed_canonical_map_option_is_a_usage_error(
    tmp_path: pathlib.Path,
) -> None:
    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "--canonical-map",
            str(CANONICAL_MAP),
        ],
    )
    assert result.exit_code == 2
    assert "SIDE=PATH" in result.output


def test_an_unknown_side_token_is_a_usage_error(tmp_path: pathlib.Path) -> None:
    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "--canonical-map",
            f"middle={CANONICAL_MAP}",
        ],
    )
    assert result.exit_code == 2


def test_an_unreadable_manifest_exits_two(tmp_path: pathlib.Path) -> None:
    broken = tmp_path / "broken.yaml"
    broken.write_text("schema: {metadata: {}}\n", encoding="utf-8")
    result = CliRunner().invoke(
        graflo, ["merge", str(broken), str(MANIFEST_B), "--dry-run"]
    )
    assert result.exit_code == 2


def test_check_profile_prints_a_report(tmp_path: pathlib.Path) -> None:
    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "--dry-run",
            "--check-profile",
            "world-model",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "profile world-model" in result.output


def test_a_schemaless_overlay_composes(tmp_path: pathlib.Path) -> None:
    """The shape the relaxed guard exists for: source wiring, no types."""
    overlay = _write(
        tmp_path,
        "overlay.yaml",
        {
            "ingestion_model": {
                "resources": [{"name": "r_feed", "pipeline": []}],
                "transforms": [],
            }
        },
    )
    out = tmp_path / "union.yaml"
    result = CliRunner().invoke(
        graflo,
        ["merge", str(MANIFEST_A), str(overlay), "-o", str(out)],
    )
    assert result.exit_code == 0, result.output
    merged = yaml.safe_load(out.read_text(encoding="utf-8"))
    assert merged["schema"]["core_schema"]["vertex_config"]["vertices"]
    assert {r["name"] for r in merged["ingestion_model"]["resources"]} >= {"r_feed"}


# ── the preview artifacts ───────────────────────────────────────────────────


def test_a_refused_run_still_writes_its_plot_and_its_preview(tmp_path):
    """The case the artifacts exist for.

    A refusal is exactly when an author wants the picture, and it is the run
    that would otherwise leave nothing behind -- so both are written before
    the non-zero exit, not instead of it.
    """
    op_path = _write(tmp_path, "op.yaml", BOUNDARY_OP)
    plot = tmp_path / "figs" / "preview.dot"
    payload = tmp_path / "preview.json"

    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "--op",
            str(op_path),
            "--plot",
            str(plot),
            "--preview-json",
            str(payload),
        ],
    )

    assert result.exit_code == 1, "a refusal is still a refusal"
    assert plot.is_file(), "written even though merge refused"
    assert payload.is_file()

    document = json.loads(payload.read_text())
    assert document["outcome"]["status"] == "refused"
    assert any(f["severity"] == "refusal" for f in document["findings"])
    assert document["nodes"], "the declaration graph is in there too"


def test_a_composing_run_writes_a_preview_with_no_findings(tmp_path):
    op_path = _write(tmp_path, "op.yaml", KEYED_OP)
    payload = tmp_path / "preview.json"

    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "--op",
            str(op_path),
            "--canonical-map",
            f"left={CANONICAL_MAP}",
            "--preview-json",
            str(payload),
            "--dry-run",
        ],
    )

    assert result.exit_code == 0
    document = json.loads(payload.read_text())
    assert document["outcome"]["status"] == "merged"
    assert not [f for f in document["findings"] if f["severity"] != "note"]


def test_a_composing_run_reports_what_the_merge_changed(tmp_path):
    """The written preview carries the merge's notes, as ``preview_merge`` does."""
    from graflo.architecture.evolution.ops import MergeManifestsOp
    from graflo.architecture.evolution.preview import preview_merge
    from graflo.cli.io import load_manifest

    example = (
        pathlib.Path(__file__).resolve().parents[2] / "examples" / "20-manifest-union"
    )
    left = example / "manifest_maintenance.yaml"
    right = example / "manifest_sensors.yaml"
    op = example / "merge.yaml"
    payload = tmp_path / "preview.json"

    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(left),
            str(right),
            "--op",
            str(op),
            "--preview-json",
            str(payload),
            "--dry-run",
        ],
    )

    assert result.exit_code == 0, result.output
    document = json.loads(payload.read_text())
    kinds = [f["kind"] for f in document["findings"]]
    assert kinds.count("lookup_demotion") == 2
    expected = preview_merge(
        load_manifest(left),
        load_manifest(right),
        MergeManifestsOp.model_validate(yaml.safe_load(op.read_text())),
    )
    assert document["findings"] == expected.to_dict()["findings"]
    assert document["routing"] == expected.to_dict()["routing"]


def test_the_findings_table_leads_with_the_refusal_and_names_its_nodes():
    """What `--dry-run` and every plotted run print.

    Asserted on the formatter because building the three severities by hand is
    the only way to pin their *order*; the test below covers the same table
    coming out of the CLI for real.
    """
    from graflo.architecture.evolution.preview import MergeFinding, MergePreview
    from graflo.cli.merge import _findings_table

    preview = MergePreview(
        findings=[
            MergeFinding(
                kind="satisfied",
                severity="note",
                message="already applied",
                source="structure",
            ),
            MergeFinding(
                kind="identity-disagreement",
                severity="possible",
                message="members disagree",
                source="structure",
                nodes=["merged:Company"],
            ),
            MergeFinding(
                kind="cluster-overlap",
                severity="refusal",
                message="claimed twice",
                source="merge",
                nodes=["right:Org"],
            ),
        ]
    )

    lines = _findings_table(preview)

    assert lines[0] == "findings: 2 blocking, 3 total"
    assert "refusal" in lines[1] and "cluster-overlap" in lines[1]
    assert "right:Org" in lines[1]
    assert "possible" in lines[2]
    assert "note" in lines[3], "a note sorts last; it blocks nothing"


def test_a_dry_run_prints_the_findings_table_on_stderr(tmp_path):
    """The table an author actually sees, through the command.

    On stderr, and only on stderr: ``_write_preview`` echoes with
    ``err=preview.refused``, so a refused run -- the only kind with a refusal to
    lead with -- writes there, and ``click>=8.2`` keeps the two streams apart.
    A ``result.stdout`` assertion here reads as an empty stream and looks like a
    capture problem, which is not what it is.
    """
    op_path = _write(tmp_path, "op.yaml", BOUNDARY_OP)

    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "--op",
            str(op_path),
            "--dry-run",
        ],
    )

    assert result.exit_code == 1, "a refusal is still a refusal"
    assert result.stdout == "", "nothing about a refusal belongs on stdout"
    lines = result.stderr.splitlines()
    assert lines[0].startswith("findings: "), result.stderr
    assert "refusal" in lines[1], "the refusal leads"
    assert "merge refused" in result.stderr


def test_no_findings_says_so():
    from graflo.architecture.evolution.preview import MergePreview
    from graflo.cli.merge import _findings_table

    assert _findings_table(MergePreview()) == ["findings: none"]


def test_a_plot_format_this_cannot_write_is_a_bad_invocation(tmp_path):
    """Exit 2, not 1: a statement about the command, not about the manifests."""
    op_path = _write(tmp_path, "op.yaml", BOUNDARY_OP)

    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(MANIFEST_A),
            str(MANIFEST_B),
            "--op",
            str(op_path),
            "--plot",
            str(tmp_path / "preview.jpeg"),
        ],
    )

    assert result.exit_code == 2
    assert "unsupported format" in result.output


class TestRecordingTheCompose:
    """``-m`` records the merge in the store as a two-parent commit.

    Without it a merged manifest is a lineage dead-end: nothing says which
    two manifests produced it, or under which equivalences. The commit itself
    is exercised in ``test_compose_commit.py``; these two pin the verb's
    contract around it.
    """

    def test_without_the_flag_no_store_is_written(self, tmp_path: pathlib.Path) -> None:
        """The default stays "two files in, one file out"."""
        out = tmp_path / "union.yaml"
        store = tmp_path / "cs"
        result = CliRunner().invoke(
            graflo,
            [
                "merge",
                str(MANIFEST_A),
                str(MANIFEST_B),
                "--op",
                str(_write(tmp_path, "op.yaml", KEYED_OP)),
                "--canonical-map",
                f"left={CANONICAL_MAP}",
                "-o",
                str(out),
                "--store",
                str(store),
            ],
        )

        assert result.exit_code == 0, result.output
        assert out.exists()
        assert not store.exists()

    def test_a_side_absent_from_the_store_is_refused_by_name(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Half a lineage is worse than none; say which side is missing."""
        result = CliRunner().invoke(
            graflo,
            [
                "merge",
                str(MANIFEST_A),
                str(MANIFEST_B),
                "--op",
                str(_write(tmp_path, "op.yaml", KEYED_OP)),
                "--canonical-map",
                f"left={CANONICAL_MAP}",
                "-o",
                str(tmp_path / "union.yaml"),
                "--store",
                str(tmp_path / "empty-store"),
                "-m",
                "join",
            ],
        )

        # Exit 2, not 1: the manifests merge fine, the store cannot name a
        # parent for them. The message is checked where it is emitted.
        assert result.exit_code == 2


#: The manifest-union example: one key owner per side, and a work-order
#: resource that only references the maintenance side's machines.
EXAMPLE_UNION = (
    pathlib.Path(__file__).resolve().parents[2] / "examples" / ("20-manifest-union")
)


def test_a_dry_run_prints_the_routing_table_after_the_naming_table() -> None:
    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            str(EXAMPLE_UNION / "manifest_maintenance.yaml"),
            str(EXAMPLE_UNION / "manifest_sensors.yaml"),
            "--op",
            str(EXAMPLE_UNION / "merge.yaml"),
            "--dry-run",
        ],
    )

    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    assert lines.index("routing:") > lines.index("naming (vertex):")
    rows = {
        cells[-5]: cells[-4:]
        for cells in (line.split() for line in lines[lines.index("routing:") + 1 :])
        if len(cells) >= 5
    }
    assert rows["assets"] == ["left", "Asset", "owner", "id"]
    assert rows["devices"] == ["right", "Device", "owner", "id"]
    assert rows["work_orders"] == ["left", "Asset", "reference", "maintenance"]


# ── one equivalence, four views ─────────────────────────────────────────────

UNION = pathlib.Path(__file__).resolve().parents[2] / "examples" / "20-manifest-union"


def _figures(tmp_path: pathlib.Path, *extra: str, op: str = "merge.yaml"):
    return CliRunner().invoke(
        graflo,
        [
            "merge",
            str(UNION / "manifest_maintenance.yaml"),
            str(UNION / "manifest_sensors.yaml"),
            "--op",
            str(UNION / op),
            "--plot-dir",
            str(tmp_path / "figs"),
            "--plot-format",
            "dot",
            "--dry-run",
            *extra,
        ],
    )


def test_plot_dir_writes_each_view_an_index_and_a_summary(tmp_path):
    result = _figures(tmp_path)

    assert result.exit_code == 0, result.output
    index = json.loads((tmp_path / "figs" / "index.json").read_text())
    (entry,) = index["equivalences"]
    assert set(entry["views"]) == {"members", "properties", "identity", "lookups"}
    assert entry["findings"], "the merge notes reach the index"
    assert index["outcome"]["status"] == "merged"
    assert (tmp_path / "figs" / "summary.md").is_file()
    assert "(4 figures)" in result.output


def test_a_view_option_draws_only_those_views(tmp_path):
    result = _figures(tmp_path, "--view", "identity", "--view", "lookups")

    assert result.exit_code == 0, result.output
    names = sorted(p.name for p in (tmp_path / "figs").glob("*.dot"))
    assert names == ["vertex-Machine.identity.dot", "vertex-Machine.lookups.dot"]


def test_a_unit_selects_by_merged_name_position_or_cluster_id(tmp_path):
    for pattern in ("Machine", "0", "vertex-cluster-0"):
        out = tmp_path / pattern
        result = _figures(out, "--unit", pattern)
        assert result.exit_code == 0, result.output
        index = json.loads((out / "figs" / "index.json").read_text())
        assert [e["target"] for e in index["equivalences"]] == ["vertex-cluster-0"]


def test_a_refused_run_still_writes_its_figures(tmp_path):
    result = _figures(tmp_path, op="merge_no_identity.yaml")

    assert result.exit_code == 1
    index = json.loads((tmp_path / "figs" / "index.json").read_text())
    assert index["outcome"]["status"] == "refused"
    (entry,) = index["equivalences"]
    assert any(f["severity"] == "refusal" for f in entry["findings"])


def test_a_unit_that_selects_nothing_is_a_bad_invocation(tmp_path):
    result = _figures(tmp_path, "--unit", "Nothing")

    assert result.exit_code == 2
    assert "vertex-cluster-0 (Machine)" in result.output, "the error lists them"
    assert not (tmp_path / "figs").exists(), "refused before any work"


def test_figure_options_need_a_plot_dir(tmp_path):
    for option, value in (("--plot-format", "png"), ("--view", "identity")):
        result = CliRunner().invoke(
            graflo,
            [
                "merge",
                str(UNION / "manifest_maintenance.yaml"),
                str(UNION / "manifest_sensors.yaml"),
                "--op",
                str(UNION / "merge.yaml"),
                option,
                value,
            ],
        )
        assert result.exit_code == 2
        assert f"{option} needs --plot-dir" in result.output


def test_declared_draws_the_op_without_the_manifests(tmp_path):
    result = CliRunner().invoke(
        graflo,
        [
            "merge",
            "--declared",
            "--op",
            str(UNION / "merge.yaml"),
            "--plot-dir",
            str(tmp_path),
            "--plot-format",
            "dot",
        ],
    )

    assert result.exit_code == 0, result.output
    assert "not checked against the manifests" in result.output
    index = json.loads((tmp_path / "index.json").read_text())
    assert index["outcome"]["status"] == "not_attempted"
    (entry,) = index["equivalences"]
    assert set(entry["views"]) == {"members", "identity"}


def test_declared_refuses_what_needs_the_manifests(tmp_path):
    base = ["merge", "--declared", "--op", str(UNION / "merge.yaml")]
    for extra in (
        [str(UNION / "manifest_maintenance.yaml"), "--plot-dir", str(tmp_path)],
        ["--plot-dir", str(tmp_path), "-o", str(tmp_path / "out.yaml")],
        [],
    ):
        result = CliRunner().invoke(graflo, [*base, *extra])
        assert result.exit_code == 2, extra


def test_without_declared_both_manifests_are_required():
    result = CliRunner().invoke(graflo, ["merge", "--op", str(UNION / "merge.yaml")])
    assert result.exit_code == 2
    assert "LEFT and RIGHT" in result.output
