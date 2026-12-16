"""The GSTL JSON Schema describes every manifest graflo writes."""

from __future__ import annotations

import copy
import pathlib
from collections.abc import Callable

import jsonschema
import pytest
import yaml
from jsonschema.protocols import Validator

from graflo.architecture.contract.json_schema import (
    GSTL_SCHEMA_ID,
    SUGAR,
    manifest_json_schema,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.contract.provenance import GSTL_VERSION
from graflo.architecture.evolution.normal_form import RULES

EXAMPLES = pathlib.Path(__file__).resolve().parents[2] / "examples"
MANIFESTS = sorted(EXAMPLES.glob("**/manifest*.yaml"))


@pytest.fixture(scope="module")
def validator() -> Validator:
    schema = manifest_json_schema()
    jsonschema.Draft202012Validator.check_schema(schema)
    return jsonschema.Draft202012Validator(schema)


def _canonical(path: pathlib.Path) -> dict:
    manifest = GraphManifest.from_dict(yaml.safe_load(path.read_text()))
    return manifest.to_minimal_canonical_dict()


def test_schema_declares_its_identity() -> None:
    schema = manifest_json_schema()
    assert schema["$id"] == GSTL_SCHEMA_ID
    assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    assert schema["x-gstl-version"] == GSTL_VERSION


def test_schema_is_stable() -> None:
    assert manifest_json_schema() == manifest_json_schema()


def test_examples_exist() -> None:
    assert len(MANIFESTS) > 10


@pytest.mark.parametrize("path", MANIFESTS, ids=lambda p: str(p.relative_to(EXAMPLES)))
def test_every_written_manifest_validates(
    path: pathlib.Path, validator: Validator
) -> None:
    errors = [e.message for e in validator.iter_errors(_canonical(path))]
    assert errors == []


@pytest.mark.parametrize("path", MANIFESTS, ids=lambda p: str(p.relative_to(EXAMPLES)))
def test_every_manifest_file_validates_as_written(
    path: pathlib.Path, validator: Validator
) -> None:
    errors = [
        e.message for e in validator.iter_errors(yaml.safe_load(path.read_text()))
    ]
    assert errors == []


def test_the_schema_describes_every_sugar_rule() -> None:
    assert set(SUGAR) == {rule for rule in RULES if rule.startswith("S")}


def _first_vertex(document: dict) -> dict:
    return document["schema"]["core_schema"]["vertex_config"]["vertices"][0]


def _pipeline(document: dict) -> list:
    return document["ingestion_model"]["resources"][0]["pipeline"]


@pytest.mark.parametrize(
    "mutate",
    [
        pytest.param(lambda d: d.update(unknown_block={}), id="unknown top-level key"),
        pytest.param(
            lambda d: _first_vertex(d).update(colour="red"), id="unknown vertex key"
        ),
        pytest.param(
            lambda d: _first_vertex(d)["properties"].append(
                {"name": "x", "type": "TEXT"}
            ),
            id="unknown property type",
        ),
        pytest.param(
            lambda d: _pipeline(d).append(
                {"edge": {"from": "person", "to": "department", "flavour": 1}}
            ),
            id="unknown edge step key",
        ),
        pytest.param(
            lambda d: _pipeline(d).append({"type": "edge", "vertex": "person"}),
            id="typed step of the wrong type",
        ),
    ],
)
def test_malformed_manifests_fail(
    mutate: Callable[[dict], None], validator: Validator
) -> None:
    document = copy.deepcopy(
        _canonical(EXAMPLES / "01-csv-two-resources" / "manifest.yaml")
    )
    mutate(document)
    assert list(validator.iter_errors(document))


@pytest.mark.parametrize(
    "mutate",
    [
        pytest.param(
            lambda d: d["ingestion_model"]["resources"][0].update(
                apply=d["ingestion_model"]["resources"][0].pop("pipeline")
            ),
            id="resource apply",
        ),
        pytest.param(
            lambda d: _first_vertex(d).update(secondary_identities=[["name"]]),
            id="secondary identity as an array",
        ),
        pytest.param(
            lambda d: _first_vertex(d)["properties"].append(
                {"name": "x", "type": "int"}
            ),
            id="lower-case type",
        ),
        pytest.param(
            lambda d: _first_vertex(d).update(
                filters=[{"property": "x", "operator": "__gt__", "value": 1}]
            ),
            id="leaf operator",
        ),
        pytest.param(
            lambda d: _pipeline(d).append(
                {"transform": {"call": {"use": "t", "keys": ["a"]}}}
            ),
            id="keys as an array",
        ),
        pytest.param(
            lambda d: _pipeline(d).append(
                {"edge": {"source_type_field": "s", "target_role": "t"}}
            ),
            id="source_type_field",
        ),
    ],
)
def test_a_retired_spelling_fails(
    mutate: Callable[[dict], None], validator: Validator
) -> None:
    document = copy.deepcopy(
        _canonical(EXAMPLES / "01-csv-two-resources" / "manifest.yaml")
    )
    mutate(document)
    assert list(validator.iter_errors(document))


@pytest.mark.parametrize(
    ("source", "target", "pipeline"),
    [("from", "to", "apply"), ("source", "target", "pipeline")],
    ids=["input-names", "written-names"],
)
def test_a_renamed_member_validates_under_either_name(
    validator: Validator, source: str, target: str, pipeline: str
) -> None:
    document = {
        "schema": {
            "metadata": {"name": "m"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [{"name": "a", "properties": [{"name": "id"}]}]
                },
                "edge_config": {"edges": [{"source": "a", "target": "a"}]},
            },
        },
        "ingestion_model": {
            "resources": [
                {
                    "name": "r",
                    "pipeline": [
                        {"vertex": "a"},
                        {"edge": {source: "a", target: "a"}},
                        {"descend": {"key": "k", pipeline: [{"vertex": "a"}]}},
                    ],
                }
            ]
        },
    }
    assert [e.message for e in validator.iter_errors(document)] == []


def test_a_typed_step_validates(validator: Validator) -> None:
    """The normal form a stored operation holds is a valid step too."""
    document = _canonical(EXAMPLES / "02-json-self-edges" / "manifest.yaml")
    _pipeline(document).append({"type": "edge", "source": "work", "target": "work"})
    assert [e.message for e in validator.iter_errors(document)] == []
