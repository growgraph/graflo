"""Facts a docs page states that the code also states: the two must agree."""

from __future__ import annotations

import re
from pathlib import Path

from rdflib.namespace import OWL, RDF

from graflo.architecture.evolution.canonicalize import CANON_VERSION
from graflo.rdf.namespace import GF_BASE
from graflo.rdf.utils import load_ontology_graph
from test.architecture.test_layering import LAYERS

DOCS = Path(__file__).resolve().parents[2] / "docs"
NUMBERS = {
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
    "ten": 10,
}


def test_the_ontology_page_names_every_class() -> None:
    graph = load_ontology_graph()
    classes = {
        str(node)[len(GF_BASE) :].lstrip("#/")
        for node in graph.subjects(RDF.type, OWL.Class)
        if str(node).startswith(GF_BASE)
    }
    page = (DOCS / "concepts/schema/ontology.md").read_text()
    assert sorted(name for name in classes if f"gf:{name}" not in page) == []


def test_the_versioning_page_shows_the_current_canon_version() -> None:
    page = (DOCS / "concepts/schema/versioning.md").read_text()
    assert set(re.findall(r"graflo/canon@\d+", page)) == {CANON_VERSION}


def test_the_concepts_overview_links_every_concept_page() -> None:
    concepts = DOCS / "concepts"
    pages = {
        str(path.relative_to(concepts))
        for section in ("schema", "ingestion", "connectors", "operations")
        for path in (concepts / section).glob("*.md")
    }
    # Generated at build time (docs/_build/gen_refusals.py), so not on disk.
    pages.add("schema/refusal_kinds.md")
    overview = (concepts / "index.md").read_text()
    assert sorted(page for page in pages if f"]({page})" not in overview) == []


def test_the_importing_guide_counts_the_layers() -> None:
    page = (DOCS / "guides/importing.md").read_text()
    stated = re.search(r"split into (\w+) layers", page)
    assert stated is not None
    assert NUMBERS[stated.group(1)] == max(LAYERS.values()) + 1
    rows = set(re.findall(r"^\| L(\d+) \|", page, flags=re.MULTILINE))
    assert rows == {str(layer) for layer in set(LAYERS.values())}
