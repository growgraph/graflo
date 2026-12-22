"""Staging in the cast workers holds the run staging in this process holds.

A bulk run whose batches are cast in worker processes stages each chunk there,
as one part of its batch. Folded, that must be the run an inline cast stages:
the same folded rows and rejects, row for row, and the same graph written. The
input repeats vertices across batches and has edges whose endpoint cannot be
keyed (rejected).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from graflo.hq.bulk.encode import read_rows
from graflo.hq.ingestion_parameters import IngestionParams
from test.bulk.works import RELEASE as RELEASE_A
from test.bulk.works import memory  # noqa: F401 - fixture
from test.bulk.works import run as _run
from test.bulk.works import work as _work

pytestmark = pytest.mark.heavy

#: Release A, twice over in later batches with changed fields, plus an
#: authorship whose place has no key: its ``at`` edge is rejected.
RELEASE: dict[str, list[dict[str, Any]]] = {
    "works": [
        *RELEASE_A["works"],
        _work("w1", "One again", ["t2"], [("a2", "p2")]),
        _work("w4", "Four", ["t1", "t3"], [("a1", "p1"), ("a3", "p3")]),
        {**_work("w5", "Five", [], []), "authorships": [{"aid": "a1", "work": "w5"}]},
        *RELEASE_A["works"][::-1],
    ],
    "authors": RELEASE_A["authors"] * 2,
}


def _folded(staging: Path) -> dict[str, list[dict[str, Any]]]:
    """Every folded and rejected file of a run, decoded, by its path."""
    out = {}
    for sub in ("folded", "rejects"):
        for path in sorted((staging / sub).rglob("*.jsonl.zst")):
            out[str(path.relative_to(staging))] = list(read_rows(path))
    return out


def _bulk(uri: str, staging: Path, **params: Any):
    graph = _run(
        uri,
        RELEASE,
        IngestionParams(mode="bulk", staging_dir=staging, batch_size=4, **params),
    )
    return graph, _folded(staging)


@pytest.mark.usefixtures("memory")
def test_staging_in_the_cast_workers_folds_to_the_inline_run(tmp_path):
    inline_graph, inline_rows = _bulk(
        "bolt://inline:7687", tmp_path / "inline", n_cores=1
    )
    workers_graph, workers_rows = _bulk(
        "bolt://workers:7687",
        tmp_path / "workers",
        n_cores=4,
        cast_executor="process",
    )

    assert any(path.startswith("rejects/") for path in inline_rows)
    assert workers_rows == inline_rows
    assert workers_graph == inline_graph
    # The workers staged: a batch spread over chunks lands as several parts.
    parts = {
        p.name.rsplit("-", 1)[-1]
        for p in (tmp_path / "workers").rglob("*-p*.jsonl.zst")
    }
    assert len(parts) > 1
