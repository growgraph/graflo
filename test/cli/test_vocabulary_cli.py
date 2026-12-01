"""``graflo vocabulary apply`` end to end through Click."""

from __future__ import annotations

import pathlib

import yaml
from click.testing import CliRunner

from graflo.architecture.contract import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.codec import ops_from_yaml
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.cli.main import graflo

MANIFEST = {
    "schema": {
        "metadata": {"name": "cli", "version": "1.0.0"},
        "graph": {
            "vertex_config": {
                "vertices": [
                    {"name": "person", "identity": ["pid"], "properties": ["pid"]},
                    {"name": "company", "identity": ["cid"], "properties": ["cid"]},
                ]
            },
            "edge_config": {
                "edges": [
                    {"source": "person", "target": "company", "relation": "works_at"}
                ]
            },
        },
    }
}
VOCABULARY = {
    "relations": {"works_at": "employed_by"},
    "inverses": {"employed_by": "employs", "owns": "owned_by"},
}


def _write(tmp_path: pathlib.Path, name: str, payload: dict) -> pathlib.Path:
    path = tmp_path / name
    path.write_text(yaml.safe_dump(payload), encoding="utf-8")
    return path


def _load(path: pathlib.Path) -> GraphManifest:
    manifest = GraphManifest.from_config(yaml.safe_load(path.read_text()))
    manifest.finish_init()
    return manifest


def test_apply_writes_the_manifest_and_ops_that_replay(tmp_path: pathlib.Path) -> None:
    manifest = _write(tmp_path, "m.yaml", MANIFEST)
    vocab = _write(tmp_path, "v.yaml", VOCABULARY)
    out, ops = tmp_path / "out.yaml", tmp_path / "ops.yaml"
    result = CliRunner().invoke(
        graflo,
        ["vocabulary", "apply", str(manifest), str(vocab), "--trim"]
        + ["--emit-ops", str(ops), "-o", str(out)],
    )
    assert result.exit_code == 0, result.output
    assert "trimmed (1):" in result.output
    replayed = apply_evolution(_load(manifest), ops_from_yaml(ops.read_text()))
    assert manifest_hash(replayed) == manifest_hash(_load(out))


def test_a_dangling_entry_exits_1(tmp_path: pathlib.Path) -> None:
    result = CliRunner().invoke(
        graflo,
        [
            "vocabulary",
            "apply",
            str(_write(tmp_path, "m.yaml", MANIFEST)),
            str(_write(tmp_path, "v.yaml", VOCABULARY)),
        ],
    )
    assert result.exit_code == 1
    assert "dangling entry" in result.output


def test_an_unreadable_vocabulary_exits_2(tmp_path: pathlib.Path) -> None:
    result = CliRunner().invoke(
        graflo,
        [
            "vocabulary",
            "apply",
            str(_write(tmp_path, "m.yaml", MANIFEST)),
            str(_write(tmp_path, "v.yaml", {"relations": {"a": "b"}, "nonsense": 1})),
        ],
    )
    assert result.exit_code == 2
