"""What a cast returns per record, pinned whole on a corpus of manifests.

A change to the cast runtime that is meant to save work, not to change output,
must leave every file here unchanged. The corpus is the test manifests that
ship with data, plus one manifest written for the shapes the assembly treats
specially: an edge step inside a descend over a list, a self-typed edge, an
endpoint matched by a secondary identity, and a class both written and only
referenced in one record.

Regenerate after an intended change with
``GRAFLO_WRITE_CAST_GOLDENS=1 uv run pytest test/architecture/test_cast_goldens.py``
and review the diff.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest
from suthing import FileHandle

from graflo.architecture.contract.manifest import GraphManifest
from graflo.hq.caster import Caster
from test.conftest import fetch_manifest_obj

GOLDENS = Path(__file__).parent / "goldens" / "cast"
WRITE_GOLDENS = os.environ.get("GRAFLO_WRITE_CAST_GOLDENS") == "1"
RECORDS = 25

#: (test manifest, resource, data file under ``test/data/<manifest>/``).
CORPUS = [
    ("kg", "kg", "kg.json.gz"),
    ("ibes", "ibes", "ibes.csv.gz"),
    ("oa-institution", "institutions", "oa.institutions.json"),
    ("objects-relations", "objects", "objects.csv"),
    ("objects-relations", "relations", "relations.csv"),
    ("review", "authors", "authors.csv.gz"),
    ("csv-edge-weights", "relations", "relations.csv"),
]

WORK = {
    "name": "Work",
    "properties": ["id", "doi", "title"],
    "identity": ["id"],
    "secondary_identities": [{"name": "by_doi", "properties": ["doi"]}],
}
AUTHOR = {"name": "Author", "properties": ["id", "name"], "identity": ["id"]}
INSTITUTION = {"name": "Institution", "properties": ["ror"], "identity": ["ror"]}
VENUE = {"name": "Venue", "properties": ["issn", "name"], "identity": ["issn"]}

#: A work and its venue; its authorships, each an author with institutions
#: joined by an edge step inside the authorship (one edge intent per list
#: item); the works it cites by DOI only (a self-typed edge onto a secondary
#: identity) and the works it relates to by id, itself among them (a class
#: written and only referenced in one record).
SHAPES: dict[str, Any] = {
    "schema": {
        "metadata": {"name": "shapes", "version": "1.0.0"},
        "graph": {
            "vertex_config": {"vertices": [WORK, AUTHOR, INSTITUTION, VENUE]},
            "edge_config": {
                "edges": [
                    {"source": "Work", "target": "Venue", "relation": "published_in"},
                    {"source": "Author", "target": "Work", "relation": "authored"},
                    {
                        "source": "Author",
                        "target": "Institution",
                        "relation": "affiliated",
                    },
                    {"source": "Work", "target": "Work", "relation": "cites"},
                    {"source": "Work", "target": "Work", "relation": "related"},
                ]
            },
        },
    },
    "ingestion_model": {
        "resources": [
            {
                "name": "works",
                "infer_edges": False,
                "pipeline": [
                    {"vertex": "Work"},
                    {"key": "venue", "pipeline": [{"vertex": "Venue"}]},
                    {"edge": {"from": "Work", "to": "Venue"}},
                    {
                        "key": "authorships",
                        "pipeline": [
                            {
                                "vertex": "Author",
                                "from": {"id": "author", "name": "name"},
                            },
                            {
                                "key": "institutions",
                                "pipeline": [{"vertex": "Institution"}],
                            },
                            {"edge": {"from": "Author", "to": "Institution"}},
                        ],
                    },
                    {"edge": {"from": "Author", "to": "Work"}},
                    {
                        "key": "references",
                        "pipeline": [{"vertex": "Work", "lookup_only": True}],
                    },
                    {
                        "edge": {
                            "from": "Work",
                            "to": "Work",
                            "relation": "cites",
                            "exclude_source": "references",
                            "match_target": "references",
                            "target_match": "by_doi",
                        }
                    },
                    {
                        "key": "related",
                        "pipeline": [{"vertex": "Work", "lookup_only": True}],
                    },
                    {
                        "edge": {
                            "from": "Work",
                            "to": "Work",
                            "relation": "related",
                            "exclude_source": "related",
                            "match_target": "related",
                        }
                    },
                ],
            }
        ]
    },
}


def _shape_records() -> list[dict[str, Any]]:
    records = []
    for n in range(1, 6):
        records.append(
            {
                "id": f"W{n}",
                "doi": f"10.1/{n}",
                "title": f"Work {n}",
                "venue": {"issn": f"I{n % 2}", "name": f"Venue {n % 2}"},
                "authorships": [
                    {
                        "author": f"A{(n + k) % 4}",
                        "name": f"Author {(n + k) % 4}",
                        "institutions": [
                            {"ror": f"R{(n + k + j) % 3}"} for j in range(k % 3)
                        ],
                    }
                    for k in range(n % 4 + 1)
                ],
                "references": [{"doi": f"10.1/{n + k}"} for k in range(1, n % 3 + 2)],
                "related": [{"id": f"W{n}"}, {"id": f"W{n + 1}"}]
                + ([{"id": f"W{n + 1}"}] if n % 2 else []),
            }
        )
    # A work with every list empty, and one with no venue.
    records.append(
        {
            "id": "W9",
            "doi": "10.1/9",
            "authorships": [],
            "references": [],
            "related": [],
        }
    )
    records.append(
        {"id": "W10", "authorships": [{"author": "A1"}], "related": [{"id": "W1"}]}
    )
    return records


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return repr(value)


def _cast_all(manifest: GraphManifest, resource: str, records: list) -> list[Any]:
    runtime = manifest.require_ingestion_model().fetch_resource(resource)
    out = []
    for record in records:
        result = runtime.cast_document(record)
        entities = {
            "|".join(str(p) for p in key) if isinstance(key, tuple) else key: value
            for key, value in result.entities.items()
        }
        out.append(
            _jsonable(
                {
                    "entities": dict(sorted(entities.items())),
                    "attached": dict(sorted(dict(result.attached).items())),
                }
            )
        )
    return out


def _check(name: str, cast: list[Any]) -> None:
    path = GOLDENS / f"{name}.json"
    # Keys sorted: the key order of a document follows set iteration, which
    # varies with the hash seed, and nothing downstream reads it. List order
    # is kept.
    text = json.dumps(cast, indent=4, sort_keys=True) + "\n"
    if WRITE_GOLDENS:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    assert path.exists(), (
        f"no golden for {name}; write it with GRAFLO_WRITE_CAST_GOLDENS=1"
    )
    # As text: a NaN in the data never equals itself once parsed.
    assert path.read_text() == text


@pytest.mark.parametrize(("mode", "resource", "data"), CORPUS)
def test_the_cast_of_a_test_manifest_matches_its_golden(
    mode: str, resource: str, data: str
) -> None:
    manifest = fetch_manifest_obj(mode)
    caster = Caster(manifest.require_schema(), manifest.require_ingestion_model())
    records = list(
        caster.normalize_resource(FileHandle.load_resource(f"test.data.{mode}", data))
    )[:RECORDS]
    _check(f"{mode}.{resource}", _cast_all(manifest, resource, records))


def test_the_cast_of_the_assembly_shapes_matches_its_golden() -> None:
    manifest = GraphManifest.from_config(SHAPES)
    manifest.finish_init()
    _check("shapes.works", _cast_all(manifest, "works", _shape_records()))


def _one_work(n: int) -> dict[str, Any]:
    """A work with *n* authorships, each with two institutions."""
    return {
        "id": "W1",
        "doi": "10.1/1",
        "authorships": [
            {"author": f"A{k}", "institutions": [{"ror": f"R{k}"}, {"ror": f"S{k}"}]}
            for k in range(n)
        ],
    }


def test_endpoints_are_fused_once_per_class_and_match_fields(monkeypatch) -> None:
    """An edge step inside a list emits one intent per item; the classes it
    joins are fused again only when the match properties change, so the fuses of
    one record grow with its items, not with their square."""
    from graflo.architecture.pipeline.runtime import assemble

    calls = 0
    real = assemble.fuse_doc_basis

    def counting(*args: Any, **kwargs: Any):
        nonlocal calls
        calls += 1
        return real(*args, **kwargs)

    monkeypatch.setattr(assemble, "fuse_doc_basis", counting)
    manifest = GraphManifest.from_config(SHAPES)
    manifest.finish_init()
    runtime = manifest.require_ingestion_model().fetch_resource("works")

    counts = {}
    for n in (10, 40):
        calls = 0
        runtime.cast_document(_one_work(n))
        counts[n] = calls
    assert counts[40] <= 4 * counts[10] + 8, counts


def test_an_edge_intent_reads_only_its_own_subtree(monkeypatch) -> None:
    """The locations of a class are walked once per record, not once per edge
    intent: with an edge step inside a list of N items, walking them per intent
    made one record cost N squared."""
    from graflo.architecture.pipeline.runtime.actor.edge_render import (
        EndpointLocations,
    )

    visited = 0
    real_iter = dict.__iter__

    def counting_iter(self):
        nonlocal visited
        for loc in real_iter(self):
            visited += 1
            yield loc

    monkeypatch.setattr(EndpointLocations, "__iter__", counting_iter)
    manifest = GraphManifest.from_config(SHAPES)
    manifest.finish_init()
    runtime = manifest.require_ingestion_model().fetch_resource("works")

    counts = {}
    for n in (100, 400):
        visited = 0
        runtime.cast_document(_one_work(n))
        counts[n] = visited
    assert counts[400] <= 4 * counts[100] + 16, counts
