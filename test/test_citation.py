"""``CITATION.cff`` and ``pyproject.toml`` carry the newest release in ``CHANGELOG.md``."""

from __future__ import annotations

import datetime
import re
import tomllib
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
RELEASE_HEADER = re.compile(
    r"^## \[(\d+\.\d+\.\d+)\] - (\d{4}-\d{2}-\d{2})$", re.MULTILINE
)


def _newest_release() -> tuple[str, str]:
    """Version and date of the first dated release header in the changelog."""
    match = RELEASE_HEADER.search((ROOT / "CHANGELOG.md").read_text(encoding="utf-8"))
    assert match is not None, "CHANGELOG.md has no '## [X.Y.Z] - YYYY-MM-DD' header"
    return match.group(1), match.group(2)


def _citation() -> dict:
    return yaml.safe_load((ROOT / "CITATION.cff").read_text(encoding="utf-8"))


def test_citation_cites_the_newest_release() -> None:
    version, date = _newest_release()
    citation = _citation()
    assert str(citation["version"]) == version
    released = citation["date-released"]
    if isinstance(released, datetime.date):
        released = released.isoformat()
    assert released == date


def test_pyproject_version_is_the_newest_release() -> None:
    version, _ = _newest_release()
    with (ROOT / "pyproject.toml").open("rb") as f:
        assert tomllib.load(f)["project"]["version"] == version


def test_citation_doi_is_the_one_identifier() -> None:
    citation = _citation()
    dois = [i["value"] for i in citation["identifiers"] if i["type"] == "doi"]
    assert dois == [citation["doi"]]
