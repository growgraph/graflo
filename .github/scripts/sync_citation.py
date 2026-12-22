"""Keep ``pyproject.toml`` and ``CITATION.cff`` on the newest release in ``CHANGELOG.md``.

Run from the repository root (the pre-commit hook ``sync-citation`` does):

    uv run --frozen python .github/scripts/sync_citation.py [--check]

Fails when the ``pyproject.toml`` version is not the newest dated release header,
so a version bump and its changelog header land in one commit. Otherwise rewrites
the ``version`` and ``date-released`` lines of ``CITATION.cff`` in place, keeping
the rest of the file byte for byte, and exits 1 when it changed the file, so the
commit is retried with the update, as with a formatter. With ``--check`` it
writes nothing and fails on a stale ``CITATION.cff``.
"""

import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RELEASE_HEADER = re.compile(
    r"^## \[(\d+\.\d+\.\d+)\] - (\d{4}-\d{2}-\d{2})$", re.MULTILINE
)
VERSION_LINE = re.compile(r"^version: .*$", re.MULTILINE)
DATE_LINE = re.compile(r"^date-released: .*$", re.MULTILINE)


def _replace_line(pattern: re.Pattern[str], line: str, text: str) -> str:
    text, count = pattern.subn(line, text)
    if count != 1:
        sys.exit(f"CITATION.cff: expected one line matching {pattern.pattern!r}")
    return text


def main() -> int:
    changelog = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    match = RELEASE_HEADER.search(changelog)
    if match is None:
        sys.exit("CHANGELOG.md has no '## [X.Y.Z] - YYYY-MM-DD' header")
    version, date = match.groups()

    with (ROOT / "pyproject.toml").open("rb") as f:
        project_version = tomllib.load(f)["project"]["version"]
    if project_version != version:
        sys.exit(
            f"pyproject.toml version {project_version} is not the newest release "
            f"in CHANGELOG.md ({version}): add its '## [{project_version}] - "
            "YYYY-MM-DD' header, or set the version back"
        )

    path = ROOT / "CITATION.cff"
    before = path.read_text(encoding="utf-8")
    after = _replace_line(VERSION_LINE, f"version: {version}", before)
    after = _replace_line(DATE_LINE, f"date-released: '{date}'", after)
    if after == before:
        return 0
    if "--check" in sys.argv[1:]:
        print(f"CITATION.cff does not cite {version} ({date})")
        return 1
    path.write_text(after, encoding="utf-8")
    print(f"CITATION.cff: now cites {version} ({date})")
    return 1


if __name__ == "__main__":
    sys.exit(main())
