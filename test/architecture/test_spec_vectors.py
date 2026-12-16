"""graflo reproduces the GSTL specification's conformance vectors.

``spec_vectors/`` is a copy of the specification's ``conformance/vectors/``.
Each vector is an input document with the canonical rendering (spec §6.4) of
its payload and that payload's content hash (§6.5): the operation payload
(§8.1) of an operation, the payload a manifest hash digests (§6.6) of a
manifest. A failure here means a canonical form changed: change the
specification with it, regenerate the vectors there, then copy them here.
"""

from __future__ import annotations

import json
import pathlib
from typing import Any

import jsonschema
import pytest
from jsonschema.protocols import Validator
from pydantic import TypeAdapter

from graflo.architecture.contract.json_schema import manifest_json_schema
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.canonicalize import (
    CANON_VERSION,
    canonical_bytes,
    canonical_op_payload,
)
from graflo.architecture.evolution.hashing import manifest_hash_payload, stable_hash
from graflo.architecture.evolution.laws import op_laws
from graflo.architecture.evolution.ops import ManifestOp

FILES = {
    path.stem: json.loads(path.read_text())
    for path in sorted((pathlib.Path(__file__).parent / "spec_vectors").glob("*.json"))
}
VECTORS = [
    pytest.param(document["subject"], vector, id=vector["id"])
    for document in FILES.values()
    for vector in document["vectors"]
]
OPERATIONS = [
    vector
    for document in FILES.values()
    if document["subject"] == "operation"
    for vector in document["vectors"]
]
_OPERATION: TypeAdapter[Any] = TypeAdapter(ManifestOp)


def _payload(subject: str, document: Any) -> Any:
    if subject == "operation":
        return canonical_op_payload(_OPERATION.validate_python(document))
    return manifest_hash_payload(GraphManifest.model_validate(document))


@pytest.fixture(scope="module")
def validators() -> dict[str, Validator]:
    schema = manifest_json_schema()
    operation = {
        "$schema": schema["$schema"],
        "$defs": schema["$defs"],
        "$ref": "#/$defs/Operation",
    }
    return {
        "manifest": jsonschema.Draft202012Validator(schema),
        "operation": jsonschema.Draft202012Validator(operation),
    }


def test_vectors_are_for_this_canonical_version() -> None:
    assert {document["canon"] for document in FILES.values()} == {CANON_VERSION}
    assert {document["subject"] for document in FILES.values()} == {
        "manifest",
        "operation",
    }


def test_every_operation_kind_has_a_vector() -> None:
    covered = {vector["input"]["op"] for vector in OPERATIONS}
    assert covered == {law.kind for law in op_laws().values()}


@pytest.mark.parametrize(("subject", "vector"), VECTORS)
def test_graflo_reproduces_the_vector(subject: str, vector: dict[str, Any]) -> None:
    payload = _payload(subject, vector["input"])
    assert canonical_bytes(payload).decode("utf-8") == vector["canonical"]
    assert stable_hash(payload) == vector["hash"]


def test_the_schema_describes_every_operation_kind() -> None:
    mapping = manifest_json_schema()["$defs"]["Operation"]["discriminator"]["mapping"]
    assert set(mapping) == {law.kind for law in op_laws().values()}


@pytest.mark.parametrize(("subject", "vector"), VECTORS)
def test_the_schema_accepts_the_input(
    subject: str, vector: dict[str, Any], validators: dict[str, Validator]
) -> None:
    errors = [e.message for e in validators[subject].iter_errors(vector["input"])]
    assert errors == []


@pytest.mark.parametrize("vector", [pytest.param(v, id=v["id"]) for v in OPERATIONS])
def test_the_schema_accepts_the_operation_payload(
    vector: dict[str, Any], validators: dict[str, Validator]
) -> None:
    document = json.loads(vector["canonical"])
    errors = [e.message for e in validators["operation"].iter_errors(document)]
    assert errors == []


def test_the_schema_refuses_an_undeclared_member(
    validators: dict[str, Validator],
) -> None:
    operation = validators["operation"]
    assert not operation.is_valid({"op": "remove_vertices", "names": ["a"], "x": 1})
    assert not operation.is_valid({"op": "no_such_kind"})
