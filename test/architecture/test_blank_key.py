"""A blank key reads typed values, and its neighbours' identity values, as text."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from graflo.architecture.graph_types.location import LocationIndex
from graflo.architecture.graph_types.transform import VertexRep
from graflo.architecture.schema.identity_blank import (
    BlankKeyError,
    blank_key,
    record_neighbours,
)
from graflo.architecture.schema.vertex import Vertex, VertexConfig


def _config(person_key: dict[str, Any]) -> VertexConfig:
    return VertexConfig.model_validate(
        {
            "vertices": [
                {"name": "Person", "properties": [person_key], "identity": ["pid"]},
                {
                    "name": "Note",
                    "properties": [{"name": "text", "type": "STRING"}],
                    "blank": True,
                },
            ]
        }
    )


def _neighbours(config: VertexConfig, pid: Any) -> list[list[Any]]:
    at = LocationIndex()
    acc = {
        "Person": {at: [VertexRep(vertex={"pid": pid})]},
        "Note": {at: [VertexRep(vertex={"text": "a"})]},
    }
    return record_neighbours(acc, config)


def test_a_typed_neighbour_key_is_its_text() -> None:
    config = _config({"name": "pid", "type": "INT"})
    assert _neighbours(config, 7) == _neighbours(config, "7") == [["Person", ["7"]]]


def test_an_untyped_neighbour_key_is_its_json_value() -> None:
    config = _config({"name": "pid"})
    assert _neighbours(config, 7.0) == [["Person", [7.0]]]
    assert _neighbours(config, "7") != _neighbours(config, 7)


def test_an_untyped_neighbour_key_without_a_json_form_is_refused() -> None:
    with pytest.raises(BlankKeyError):
        _neighbours(_config({"name": "pid"}), datetime(2024, 1, 1, tzinfo=UTC))


def test_a_stored_value_keys_as_its_text() -> None:
    vertex = Vertex.model_validate(
        {
            "name": "Note",
            "properties": [{"name": "at", "type": "DATETIME"}],
            "blank": True,
        }
    )
    stored = datetime(2024, 3, 5, 10, tzinfo=UTC)
    assert blank_key(vertex, {"at": stored}) == blank_key(
        vertex, {"at": "2024-03-05T12:00:00+02:00"}
    )
