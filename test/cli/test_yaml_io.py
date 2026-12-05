"""YAML goes through suthing's loader and dumper; a repeated key is a one-line refusal."""

from __future__ import annotations

import pathlib
import re

import pytest
import yaml
from click.testing import CliRunner

from graflo.cli.export import _NoAliasDumper as ExportDumper
from graflo.cli.io import SetupError, load_manifest, load_mapping
from graflo.cli.main import graflo
from graflo.interop.ossie import _NoAliasDumper as OssieDumper

PACKAGE = pathlib.Path(__file__).resolve().parents[2] / "graflo"

#: PyYAML entry points that bypass the shared classes (and libyaml).
_DIRECT = re.compile(
    r"\byaml\.(safe_load|safe_load_all|safe_dump|safe_dump_all|SafeLoader|SafeDumper)\b"
)

REPEATED = """\
schema:
  metadata:
    name: twice
    version: 1.0.0
  metadata:
    name: again
"""


def test_no_direct_pure_python_yaml_calls():
    offenders = [
        f"{path.relative_to(PACKAGE.parent)}:{number}"
        for path in sorted(PACKAGE.rglob("*.py"))
        for number, line in enumerate(path.read_text().splitlines(), start=1)
        if _DIRECT.search(line)
    ]
    assert offenders == []


@pytest.mark.parametrize("dumper", [ExportDumper, OssieDumper])
def test_no_alias_dumpers_write_shared_values_in_full(dumper):
    shared = {"x": [1, 2]}
    text = yaml.dump({"a": shared, "b": shared}, Dumper=dumper, sort_keys=False)
    assert "&" not in text and "*" not in text
    assert yaml.safe_load(text) == {"a": shared, "b": shared}


@pytest.mark.parametrize("load", [load_mapping, load_manifest])
def test_repeated_key_is_a_setup_error_with_the_line(tmp_path, load):
    path = tmp_path / "m.yaml"
    path.write_text(REPEATED)
    with pytest.raises(SetupError) as info:
        load(path)
    assert info.value.message == (
        f"{path}: duplicate key 'metadata' at line 5, column 3"
    )


def test_fmt_check_exits_2_on_a_repeated_key(tmp_path):
    path = tmp_path / "m.yaml"
    path.write_text(REPEATED)
    result = CliRunner().invoke(graflo, ["fmt", "--check", str(path)])
    assert result.exit_code == 2
    assert "duplicate key 'metadata' at line 5, column 3" in result.output
    assert "Traceback" not in result.output
