"""Declared property types are enforced on every write path, in one stored form.

Upsert, bulk and a graph-tables version of the same dirty input give the same
graph; a record whose value fits no declared type is refused whole, into the
document-error sink; a container written without a cast is refused before
anything is written.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import gzip
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types.container import GraphContainer
from graflo.architecture.pipeline.runtime.stored_values import (
    PropertyValueError,
    StoredForms,
)
from graflo.connections.grafeo import GrafeoConfig
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.hq.container_write import write_container
from graflo.hq.ingestion_parameters import IngestionParams
from test.bulk.contract import (
    ROWS_DIRTY,
    TYPED_MANIFEST,
    assert_typed_paths_agree,
    ingest,
    manifest,
)


@pytest.mark.parametrize(
    "target",
    [
        pytest.param(
            lambda tmp, label: GrafeoConfig(database=f"{label}_{uuid4().hex[:8]}"),
            id="grafeo",
        ),
        pytest.param(
            lambda tmp, label: GraphTablesConfig(root=tmp / label),
            id="file-backend",
        ),
    ],
)
def test_upsert_bulk_and_a_version_store_typed_values_alike(
    tmp_path: Path, target: Any
) -> None:
    graph = assert_typed_paths_agree(
        lambda label: target(tmp_path, label), tmp_path / "work"
    )

    persons = {doc["pid"]: doc for doc in map(json.loads, graph["Person"])}
    assert sorted(persons) == ["p1", "p2", "p3"]
    assert persons["p2"]["score"] == 2.0
    assert persons["p2"]["born"] == "2021-06-01 00:00:00+00:00"
    assert (persons["p3"]["score"], persons["p3"].get("name")) == (1.5, None)
    edges = [json.loads(row) for row in graph["('Person', 'City', 'lives_in')"]]
    assert sorted((e[0][0], e[1][0], e[2].get("since")) for e in edges) == [
        ("p1", "c1", 2010),
        ("p2", "c2", 2015),
        ("p3", "c2", None),
    ]


def test_a_refused_record_reaches_the_document_error_sink(tmp_path: Path) -> None:
    conf = GrafeoConfig(database=f"sink_{uuid4().hex[:8]}")
    sink = tmp_path / "errors.jsonl.gz"

    ingest(
        conf,
        IngestionParams(batch_size=10, doc_error_sink_path=sink),
        rows=ROWS_DIRTY,
        config=TYPED_MANIFEST,
    )

    with gzip.open(sink, "rt") as lines:
        failures = [json.loads(line) for line in lines]
    messages = " ".join(json.dumps(f) for f in failures)
    assert len(failures) == 2
    assert "property 'since'" in messages and "'soon'" in messages
    assert "property 'born'" in messages and "'2020'" in messages


def test_a_container_with_a_value_that_does_not_fit_is_refused_before_writing(
    tmp_path: Path,
) -> None:
    schema = manifest(TYPED_MANIFEST).require_schema()
    conf = GraphTablesConfig(root=tmp_path / "db")
    container = GraphContainer(
        vertices={"Person": [{"pid": "p1", "born": "yesterday"}]}, edges={}
    )

    with pytest.raises(PropertyValueError, match="vertex 'Person', property 'born'"):
        asyncio.run(
            write_container(GraphManifest(graph_schema=schema), container, conf)
        )
    assert not (tmp_path / "db").exists()
    assert container.vertices["Person"] == [{"pid": "p1", "born": "yesterday"}]


def test_typed_values_take_their_stored_form() -> None:
    schema = manifest(TYPED_MANIFEST).require_schema()
    forms = StoredForms(
        schema.core_schema.vertex_config, schema.core_schema.edge_config
    )
    doc = {
        "pid": " p1 ",
        "name": " ",
        "nick": " a ",
        "born": "2020-01-02 03:04:05+02:00",
        "score": "0.1",
        "tags": ["x", None, " "],
    }
    row = ({"pid": " p1 "}, {"cid": "c1 "}, {"since": " 12 ", "role": " home "})

    forms.store_vertex("Person", doc)
    forms.store_edge(("Person", "City", "lives_in"), row)

    assert doc == {
        "pid": "p1",
        "name": None,
        "nick": " a ",
        "born": dt.datetime(2020, 1, 2, 1, 4, 5, tzinfo=dt.UTC),
        "score": 0.1,
        "tags": ["x"],
    }
    assert row == ({"pid": "p1"}, {"cid": "c1"}, {"since": 12, "role": " home "})


def test_a_strict_list_with_a_blank_member_fails_its_record():
    from graflo.architecture.pipeline.runtime.stored_values import (
        PropertyValueError,
        store_doc,
    )
    from graflo.architecture.schema.vertex import Property

    strict = Property(name="tags", type="LIST", item_type="STRING", strict=True)
    with pytest.raises(PropertyValueError, match="tags"):
        store_doc({"tags": ["x", ""]}, {"tags": strict}, "Person")
