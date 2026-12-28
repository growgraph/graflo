"""Extending a graph-tables store: a version under a schema that adds to the head's."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from click.testing import CliRunner

from graflo.architecture.schema.document import Schema
from graflo.cli.main import graflo as graflo_cli
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.db.manager import write_run
from graflo.hq.tables.api import GraphTables
from graflo.hq.tables.store import TablesStore
from test.bulk.contract import (
    GROWN_MANIFEST,
    MANIFEST,
    ROWS_GROWN,
    emit_version,
    export,
    manifest,
)


def _schema(config: dict[str, Any]) -> Schema:
    return manifest(config).require_schema()


def _with_person(properties: list[Any]) -> Schema:
    """:data:`MANIFEST`'s schema with other ``Person`` properties."""
    config = copy.deepcopy(MANIFEST)
    vertices = config["schema"]["core_schema"]["vertex_config"]["vertices"]
    vertices[0]["properties"] = properties
    config.pop("ingestion_model")
    return _schema(config)


def _person_properties() -> list[Any]:
    vertices = MANIFEST["schema"]["core_schema"]["vertex_config"]["vertices"]
    return copy.deepcopy(vertices[0]["properties"])


@pytest.fixture
def store(tmp_path: Path) -> Path:
    emit_version(tmp_path / "store", tmp_path / "emit")
    return tmp_path / "store"


def test_an_extended_version_keeps_the_heads_files_and_rows(store: Path) -> None:
    tables = GraphTables(store)
    head = tables.snapshot()
    before = export(GraphTablesConfig(root=store))

    version = tables.extend(_schema(GROWN_MANIFEST))

    extended = tables.snapshot()
    assert (extended.id, extended.parent) == (version, head.id)
    assert (extended.vertices, extended.edges) == (head.vertices, head.edges)
    assert tables.verify() == []
    after = export(GraphTablesConfig(root=store), GROWN_MANIFEST)
    assert after.pop("Team") == [] == after.pop(str(("Person", "Team", "plays_for")))
    assert after == before


def test_a_run_under_the_new_schema_writes_on_the_extended_version(
    store: Path, tmp_path: Path
) -> None:
    with pytest.raises(ValueError, match="graflo tables extend"):
        emit_version(store, tmp_path / "early", rows=ROWS_GROWN, config=GROWN_MANIFEST)
    GraphTables(store).extend(_schema(GROWN_MANIFEST))

    emit_version(store, tmp_path / "grown", rows=ROWS_GROWN, config=GROWN_MANIFEST)

    graph = export(GraphTablesConfig(root=store), GROWN_MANIFEST)
    people = {(p := json.loads(line))["pid"]: p for line in graph["Person"]}
    assert (sorted(people["p1"]["tags"]), people["p1"]["seen"]) == (["x", "z"], 3)
    assert people["p2"].get("seen") is None and set(people) == {"p1", "p2", "p3", "p5"}


def test_extending_to_the_heads_own_schema_writes_no_version(store: Path) -> None:
    tables = GraphTables(store)
    head = tables.head()
    assert tables.extend(_schema(MANIFEST)) == head
    extended = tables.extend(_schema(GROWN_MANIFEST))
    assert tables.extend(_schema(GROWN_MANIFEST)) == extended == tables.head()


@pytest.mark.parametrize(
    ("properties", "named"),
    [
        (["pid", "name"], "missing"),
        (
            [
                {"name": "name", "type": "INT"} if p == "name" else p
                for p in _person_properties()
            ],
            "'name' is int64",
        ),
        (
            [*_person_properties(), {"name": "stamp", "reserved": True}],
            "Person.stamp",
        ),
    ],
    ids=["removed", "retyped", "reserved"],
)
def test_a_schema_that_does_more_than_add_is_refused(
    store: Path, properties: list[Any], named: str
) -> None:
    tables = GraphTables(store)
    head = tables.head()
    with pytest.raises(ValueError, match=named):
        tables.extend(_with_person(properties))
    assert tables.head() == head
    assert not list(TablesStore(store).files.list_files("runs"))


def test_a_store_is_not_extended_in_the_middle_of_a_run(store: Path) -> None:
    conf = GraphTablesConfig(root=store)
    with (
        write_run(conf, _schema(MANIFEST)),
        pytest.raises(ValueError, match="a run is open"),
    ):
        GraphTables(store).extend(_schema(GROWN_MANIFEST))


def test_a_store_with_no_version_is_not_extended(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        GraphTables(tmp_path / "none").extend(_schema(MANIFEST))


def test_the_cli_extends_a_store(store: Path, tmp_path: Path) -> None:
    path = tmp_path / "manifest.yaml"
    path.write_text(yaml.safe_dump(GROWN_MANIFEST))
    args = ["tables", "extend", str(store), "--schema-path", str(path)]
    done = CliRunner().invoke(graflo_cli, args)
    assert done.exit_code == 0, done.output
    assert done.output.strip() == GraphTables(store).head()

    path.write_text(yaml.safe_dump(MANIFEST))
    refused = CliRunner().invoke(graflo_cli, args)
    assert refused.exit_code != 0 and "missing" in refused.output
