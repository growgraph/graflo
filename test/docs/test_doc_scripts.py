"""Every docs script runs and prints what its page shows.

A page that walks through code keeps each step as a script ``NN_<name>.py`` in
a directory of its own under ``docs/``, with the step's printed output beside
it as ``NN_<name>.out``. The page includes an excerpt of the script, the whole
script and its output with ``--8<--``, so a step whose output changed fails
here. After an intended change, rewrite the file from the repository root:

    uv run python docs/<dir>/<step>.py > docs/<dir>/<step>.out

A script runs in a temporary copy of its directory, as the working directory
and first on ``sys.path``: it reads its data files and helper modules by bare
name, and the files it writes stay out of the docs tree.
"""

from __future__ import annotations

import re
import runpy
import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
STEPS = sorted(
    path
    for path in DOCS.rglob("[0-9][0-9]_*.py")
    if "_build" not in path.relative_to(DOCS).parts
)
INCLUDE = re.compile(r'^\s*--8<-- "([^":]+)(?::[\w-]+)?"$', re.MULTILINE)


def _step_id(script: Path) -> str:
    return str(script.relative_to(DOCS).with_suffix(""))


@pytest.mark.parametrize("script", STEPS, ids=[_step_id(s) for s in STEPS])
def test_a_step_prints_its_recorded_output(
    script: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workdir = tmp_path / script.parent.name
    shutil.copytree(
        script.parent, workdir, ignore=shutil.ignore_patterns("__pycache__", "*.out")
    )
    monkeypatch.chdir(workdir)
    monkeypatch.syspath_prepend(str(workdir))
    loaded = set(sys.modules)
    try:
        runpy.run_path(str(workdir / script.name), run_name="__main__")
    finally:
        # Helper modules of one docs directory must not serve another's steps.
        for name in set(sys.modules) - loaded:
            if str(workdir) in str(getattr(sys.modules[name], "__file__", "") or ""):
                del sys.modules[name]
    # Compared as recorded: the end-of-file hook leaves a file one final newline.
    printed = capsys.readouterr().out.rstrip("\n") + "\n"
    assert printed == script.with_suffix(".out").read_text()


def test_the_pages_include_every_step_and_its_output() -> None:
    included = {
        path
        for page in DOCS.rglob("*.md")
        for path in INCLUDE.findall(page.read_text())
    }
    expected = {
        str(path.relative_to(ROOT))
        for script in STEPS
        for path in (script, script.with_suffix(".out"))
    }
    assert sorted(expected - included) == []
    assert sorted(path for path in included if not (ROOT / path).is_file()) == []
