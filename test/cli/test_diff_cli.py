"""``graflo diff``: the change between two manifests as ops, order ignored."""

from __future__ import annotations

import copy
import json
import pathlib
from typing import Any

import pytest
import yaml
from click.testing import CliRunner

from graflo.cli.main import graflo

BASE: dict[str, Any] = {
    "schema": {
        "metadata": {"name": "diff-demo", "version": "1.0.0"},
        "graph": {
            "vertex_config": {
                "vertices": [
                    {
                        "name": "person",
                        "properties": ["pid", "name"],
                        "identity": ["pid"],
                    },
                    {"name": "city", "properties": ["cid"], "identity": ["cid"]},
                ]
            },
            "edge_config": {"edges": [{"source": "person", "target": "city"}]},
        },
    }
}


def _write(tmp_path: pathlib.Path, name: str, payload: dict[str, Any]) -> pathlib.Path:
    path = tmp_path / name
    path.write_text(yaml.safe_dump(payload, sort_keys=False))
    return path


@pytest.fixture
def runner() -> CliRunner:
    return CliRunner()


def test_a_reordered_manifest_has_no_difference(
    runner: CliRunner, tmp_path: pathlib.Path
) -> None:
    reordered = copy.deepcopy(BASE)
    reordered["schema"]["graph"]["vertex_config"]["vertices"].reverse()
    result = runner.invoke(
        graflo,
        [
            "diff",
            str(_write(tmp_path, "a.yaml", BASE)),
            str(_write(tmp_path, "b.yaml", reordered)),
        ],
    )
    assert result.exit_code == 0, result.output
    assert result.stdout == ""


def test_an_added_property_is_one_op(runner: CliRunner, tmp_path: pathlib.Path) -> None:
    changed = copy.deepcopy(BASE)
    changed["schema"]["graph"]["vertex_config"]["vertices"][1]["properties"].append(
        "zip"
    )
    result = runner.invoke(
        graflo,
        [
            "diff",
            str(_write(tmp_path, "a.yaml", BASE)),
            str(_write(tmp_path, "b.yaml", changed)),
        ],
    )
    assert result.exit_code == 1, result.output
    ops = yaml.safe_load(result.stdout)
    assert [op["op"] for op in ops] == ["add_vertex_properties"]
    assert ops[0]["additions"] == {"city": [{"name": "zip"}]}


def test_json_format(runner: CliRunner, tmp_path: pathlib.Path) -> None:
    changed = copy.deepcopy(BASE)
    changed["schema"]["graph"]["vertex_config"]["vertices"][1]["properties"].append(
        "zip"
    )
    result = runner.invoke(
        graflo,
        [
            "diff",
            "--format",
            "json",
            str(_write(tmp_path, "a.yaml", BASE)),
            str(_write(tmp_path, "b.yaml", changed)),
        ],
    )
    assert result.exit_code == 1
    assert json.loads(result.stdout)[0]["op"] == "add_vertex_properties"


def test_an_unreadable_manifest_exits_2(
    runner: CliRunner, tmp_path: pathlib.Path
) -> None:
    bad = tmp_path / "bad.yaml"
    bad.write_text("schema: [not, a, schema]\n")
    result = runner.invoke(
        graflo, ["diff", str(_write(tmp_path, "a.yaml", BASE)), str(bad)]
    )
    assert result.exit_code == 2


def test_an_unexpected_failure_exits_2_not_1(
    runner: CliRunner, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*_args: Any, **_kwargs: Any) -> Any:
        raise LookupError("unclassified list field")

    monkeypatch.setattr("graflo.cli.diff.diff_manifests_verified", broken)
    changed = copy.deepcopy(BASE)
    changed["schema"]["graph"]["vertex_config"]["vertices"][1]["properties"].append(
        "zip"
    )
    result = runner.invoke(
        graflo,
        [
            "diff",
            str(_write(tmp_path, "a.yaml", BASE)),
            str(_write(tmp_path, "b.yaml", changed)),
        ],
    )
    assert result.exit_code == 2
    assert "unclassified list field" in result.output
