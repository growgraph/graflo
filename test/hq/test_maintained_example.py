"""Example 24: its lifted manifest is the lift's, and its four writes end as its README says."""

from __future__ import annotations

from pathlib import Path

import yaml

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.aspects import LiftSpec, plan_lift
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.data_source.factory import DataSourceFactory
from graflo.data_source.registry import DataSourceRegistry
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.ingestion_parameters import IngestionParams
from graflo.hq.tables.read import iter_version
from graflo.hq.tables.store import TablesStore

EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "24-maintained-graph"


def _load(path: Path) -> GraphManifest:
    manifest = GraphManifest.from_config(yaml.safe_load(path.read_text()))
    manifest.finish_init()
    return manifest


def _articles(store: TablesStore) -> dict[str, tuple[str | None, list[str]]]:
    """Each article of the head with its title and the urls it links to."""
    head = store.latest()
    assert head is not None
    titles: dict[str, str | None] = {}
    urls: dict[str, str] = {}
    links: list[tuple[str, str]] = []
    for gc in iter_version(store, head, 100):
        titles.update(
            {d["article_id"]: d.get("title") for d in gc.vertices.get("Article", [])}
        )
        urls.update({d["id"]: d["url"] for d in gc.vertices.get("Attachment", [])})
        for row in gc.edges.get(("Article", "Attachment", "has_attachment"), []):
            links.append((row[0]["article_id"], row[1]["id"]))
    return {
        a: (title, sorted(urls[t] for s, t in links if s == a))
        for a, title in titles.items()
    }


def test_the_lifted_manifest_is_what_the_lift_writes() -> None:
    plain = _load(EXAMPLE / "manifest_in.yaml")
    spec = LiftSpec.model_validate(yaml.safe_load((EXAMPLE / "lift.yaml").read_text()))
    lifted = apply_evolution(plain, plan_lift(plain, spec, aspects=["aggregate"]))
    lifted.finish_init()

    shipped = _load(EXAMPLE / "artifacts" / "manifest.yaml")
    assert manifest_hash(lifted) == manifest_hash(shipped)


def test_the_four_writes_end_as_the_readme_says(tmp_path: Path) -> None:
    manifest = _load(EXAMPLE / "artifacts" / "manifest.yaml")
    conf = GraphTablesConfig(root=tmp_path / "graph")
    engine = GraphEngine()
    engine.define_schema(manifest, conf)
    store = TablesStore(conf.root)

    seen = []
    for records in sorted((EXAMPLE / "data").glob("*.json")):
        registry = DataSourceRegistry()
        registry.register(
            DataSourceFactory.create_file_data_source(path=records),
            resource_name="articles",
        )
        engine.ingest(manifest, conf, IngestionParams(), data_source_registry=registry)
        seen.append(_articles(store))

    revised = ("Graphs at scale, revised", ["a1-figures.zip", "a1-final.pdf"])
    assert seen == [
        {
            "a1": ("Graphs at scale", ["a1-draft.pdf", "a1-figures.zip"]),
            "a2": ("Schema drift", ["a2.pdf"]),
        },
        {"a1": revised, "a2": ("Schema drift", ["a2.pdf"])},
        {"a1": revised},
        {"a1": revised},
    ]
