"""``graflo fmt``: written order for existing files, content unchanged."""

from __future__ import annotations

import pathlib

import pytest
import yaml
from click.testing import CliRunner

from graflo.architecture.evolution.hashing import manifest_hash
from graflo.architecture.evolution.layout import format_manifest
from graflo.cli.io import load_manifest
from graflo.cli.main import graflo

EXAMPLES_DIR = pathlib.Path(__file__).resolve().parents[2] / "examples"
EXAMPLE_MANIFESTS = sorted(EXAMPLES_DIR.glob("*/manifest*.yaml"))

UNSORTED = """\
schema:
  metadata:
    name: fmt-demo
    version: 1.0.0
  graph:
    vertex_config:
      vertices:
      # the second type
      - name: zebra
        description: Striped.
        properties: [zid]
        identity: [zid]
      - name: aardvark
        properties: [aid]
        identity: [aid]
    edge_config:
      edges:
      - source: zebra
        target: aardvark
        directed: true
"""


@pytest.fixture
def runner() -> CliRunner:
    return CliRunner()


@pytest.fixture
def unsorted(tmp_path: pathlib.Path) -> pathlib.Path:
    path = tmp_path / "manifest.yaml"
    path.write_text(UNSORTED)
    return path


@pytest.mark.parametrize("path", EXAMPLE_MANIFESTS, ids=lambda p: p.parent.name)
def test_formatting_changes_no_content(
    path: pathlib.Path, tmp_path: pathlib.Path
) -> None:
    formatted = tmp_path / path.name
    formatted.write_text(
        yaml.safe_dump(
            format_manifest(yaml.safe_load(path.read_text())), sort_keys=False
        )
    )
    assert manifest_hash(load_manifest(formatted)) == manifest_hash(load_manifest(path))


def test_fmt_writes_written_order_and_keeps_explicit_keys(
    runner: CliRunner, unsorted: pathlib.Path
) -> None:
    result = runner.invoke(graflo, ["fmt", str(unsorted)])
    assert result.exit_code == 0, result.output

    written = yaml.safe_load(unsorted.read_text())
    core = written["schema"]["core_schema"]
    assert [v["name"] for v in core["vertex_config"]["vertices"]] == [
        "aardvark",
        "zebra",
    ]
    assert core["vertex_config"]["vertices"][1]["description"] == "Striped."
    assert core["edge_config"]["edges"][0]["directed"] is True
    assert "db_profile" not in written["schema"]


def test_fmt_warns_when_comments_are_dropped(
    runner: CliRunner, unsorted: pathlib.Path
) -> None:
    result = runner.invoke(graflo, ["fmt", str(unsorted)])
    assert "comment" in result.stderr
    assert str(unsorted) in result.stderr
    assert "#" not in unsorted.read_text()


def test_fmt_is_idempotent(runner: CliRunner, unsorted: pathlib.Path) -> None:
    runner.invoke(graflo, ["fmt", str(unsorted)])
    once = unsorted.read_text()
    result = runner.invoke(graflo, ["fmt", str(unsorted)])
    assert result.exit_code == 0
    assert unsorted.read_text() == once


def test_check_reports_without_writing(
    runner: CliRunner, unsorted: pathlib.Path
) -> None:
    before = unsorted.read_text()
    result = runner.invoke(graflo, ["fmt", "--check", str(unsorted)])
    assert result.exit_code == 1
    assert str(unsorted) in result.output
    assert unsorted.read_text() == before

    runner.invoke(graflo, ["fmt", str(unsorted)])
    assert runner.invoke(graflo, ["fmt", "--check", str(unsorted)]).exit_code == 0


def test_stdout_prints_without_writing(
    runner: CliRunner, unsorted: pathlib.Path
) -> None:
    before = unsorted.read_text()
    result = runner.invoke(graflo, ["fmt", "--stdout", str(unsorted)])
    assert result.exit_code == 0
    assert result.stdout.index("aardvark") < result.stdout.index("zebra")
    assert unsorted.read_text() == before


def test_a_file_that_is_not_a_manifest_exits_2(
    runner: CliRunner, tmp_path: pathlib.Path
) -> None:
    bad = tmp_path / "bad.yaml"
    bad.write_text("- just\n- a list\n")
    result = runner.invoke(graflo, ["fmt", str(bad)])
    assert result.exit_code == 2
    assert bad.read_text() == "- just\n- a list\n"


def test_an_unexpected_failure_exits_2_not_1(
    runner: CliRunner, unsorted: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(_raw: object) -> object:
        raise KeyError("person")

    monkeypatch.setattr("graflo.cli.fmt.format_manifest", broken)
    result = runner.invoke(graflo, ["fmt", "--check", str(unsorted)])
    assert result.exit_code == 2


def test_stdout_passes_an_unreadable_file_through(
    runner: CliRunner, tmp_path: pathlib.Path
) -> None:
    """As a git textconv it must not stop ``git log -p`` at an old revision."""
    old = tmp_path / "old.yaml"
    old.write_text("schema:\n  retired_key: true\n")
    result = runner.invoke(graflo, ["fmt", "--stdout", str(old)])
    assert result.exit_code == 0
    assert result.stdout == "schema:\n  retired_key: true\n"
    assert "printed unchanged" in result.stderr


def test_graflo_dumps_are_already_formatted_with_non_ascii_text(
    tmp_path: pathlib.Path,
) -> None:
    from graflo.architecture.contract.manifest import GraphManifest
    from graflo.cli.fmt import format_text
    from graflo.rdf.cli import _manifest_yaml

    payload = yaml.safe_load(UNSORTED)
    payload["schema"]["graph"]["vertex_config"]["vertices"][0]["description"] = (
        "Rayée, café"
    )
    manifest = GraphManifest.from_config(payload)
    manifest.finish_init()
    for text in (manifest.to_yaml_str(), _manifest_yaml(manifest)):
        assert "Rayée, café" in text
        assert format_text(text) == text
    dumped = manifest.require_schema().dump(tmp_path / "schema.yaml")
    assert "Rayée, café" in dumped.read_text(encoding="utf-8")
