"""A retired spelling is refused, and the message names the spelling to write."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import BaseModel

from graflo.architecture.contract.bindings import Bindings
from graflo.architecture.contract.bindings.connectors import (
    KafkaConnector,
    TableConnector,
)
from graflo.architecture.contract.ingestion.resource import ResourceConfig
from graflo.architecture.contract.ingestion.steps.models import (
    TransformActorConfig,
)
from graflo.architecture.contract.ingestion.transform import ProtoTransform
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import Vertex

VERTEX: dict[str, Any] = {"name": "a", "properties": ["id"], "identity": ["id"]}

CASES: list[Any] = [
    pytest.param(
        ResourceConfig,
        {"name": "r", "apply": [{"vertex": "a"}]},
        "`apply` is written `pipeline`",
        id="resource apply",
    ),
    pytest.param(
        TableConnector,
        {"table": "t"},
        "`table` is written `table_name`",
        id="connector table",
    ),
    pytest.param(
        TableConnector,
        {"table_name": "t", "schema": "s"},
        "`schema` is written `schema_name`",
        id="connector schema",
    ),
    pytest.param(
        ResourceConfig,
        {
            "name": "r",
            "pipeline": [{"vertex": "a"}],
            "extra_weights": [{"source": "a", "target": "b"}],
        },
        "extra_weights entry is written",
        id="extra_weights bare edge",
    ),
    pytest.param(
        ResourceConfig,
        {
            "name": "r",
            "pipeline": [{"vertex": "a"}],
            "extra_weights": [
                {"edge": {"source": "a", "target": "b"}, "vertex_weights": None}
            ],
        },
        "vertex_weights is an array",
        id="vertex_weights null",
    ),
    pytest.param(
        TransformActorConfig,
        {"type": "transform", "call": {"use": "t", "keys": "a"}},
        "keys is written",
        id="keys as a string",
    ),
    pytest.param(
        ProtoTransform,
        {"name": "t", "keys": ["a"]},
        "keys is written",
        id="keys as an array",
    ),
    pytest.param(
        ProtoTransform,
        {"name": "t", "input": None},
        "input is an array",
        id="transform input null",
    ),
    pytest.param(
        ProtoTransform,
        {"name": "t", "keys": {"mode": "include", "names": None}},
        "names is an array",
        id="key names null",
    ),
    pytest.param(
        Vertex,
        {**VERTEX, "identity": None},
        "identity is an array",
        id="identity null",
    ),
    pytest.param(
        Vertex,
        {**VERTEX, "hash_identity_properties": None},
        "hash_identity_properties is an array",
        id="hash_identity_properties null",
    ),
    pytest.param(
        Vertex,
        {**VERTEX, "properties": [{"name": "id", "type": "int"}]},
        "types are written in upper case: 'INT'",
        id="lower-case type",
    ),
    pytest.param(
        Edge,
        {"source": "a", "target": "b", "identities": ["source", "target"]},
        "identities is an array of keys",
        id="flat identities",
    ),
    pytest.param(
        Edge,
        {"source": "a", "target": "b", "identities": None},
        "identities is an array",
        id="identities null",
    ),
    pytest.param(
        TableConnector,
        {"table_name": "t", "filters": None},
        "filters is an array",
        id="connector filters null",
    ),
    pytest.param(
        Bindings,
        {"connector_templates": None},
        "connector_templates is an array",
        id="connector_templates null",
    ),
    pytest.param(
        Bindings,
        {"resource_connector": None},
        "resource_connector is an array",
        id="resource_connector null",
    ),
    pytest.param(
        Bindings,
        {"connector_connection": None},
        "connector_connection is an array",
        id="connector_connection null",
    ),
    pytest.param(
        KafkaConnector,
        {"topics": [" orders "], "group_id": "g"},
        "a topic name is written non-empty",
        id="kafka topic with white space",
    ),
    pytest.param(
        KafkaConnector,
        {"topics": [""], "group_id": "g"},
        "a topic name is written non-empty",
        id="kafka empty topic",
    ),
]


@pytest.mark.parametrize(("model", "document", "message"), CASES)
def test_a_retired_spelling_is_refused_with_the_written_one(
    model: type[BaseModel], document: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message.replace("(", r"\(")):
        model.model_validate(document)


@pytest.mark.parametrize(
    ("document", "message"),
    [
        ({"vertex": "a", "from_doc": {"id": "x"}}, "`from_doc` is written `from`"),
        (
            {"type_field": "kind", "from_doc": {"id": "x"}},
            "`from_doc` is written `from`",
        ),
        (
            {"rename": {"a": "b"}, "when": {"field": "k", "values": ["v"]}},
            "`values` is written `in`",
        ),
    ],
    ids=["vertex step", "vertex_router step", "transform guard"],
)
def test_a_python_field_name_is_refused_in_a_document(
    document: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        ResourceConfig.model_validate({"name": "r", "pipeline": [document]})
