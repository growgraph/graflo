"""graflo reproduces the GSTL specification's conformance vectors.

``spec_vectors/`` is a copy of the specification's ``conformance/vectors/``.
Each vector is an input document with the canonical rendering (spec §6.4) of
its payload and that payload's content hash (§6.5): the operation payload
(§8.1) of an operation, the payload a manifest hash digests (§6.6) of a
manifest. A function vector is a call of a built-in (§11) and its result; an
identity vector, a record keyed under a vertex type and its digest (§6.8). A
failure here means a canonical form changed: change the specification with it,
regenerate the vectors there, then copy them here.
"""

from __future__ import annotations

import json
import pathlib
from typing import Any

import jsonschema
import pytest
from jsonschema.protocols import Validator
from pydantic import TypeAdapter, ValidationError

from graflo.architecture.contract.ingestion.functions import BUILTINS
from graflo.architecture.contract.json_schema import (
    manifest_json_schema,
    normal_json_schema,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.canonicalize import (
    CANON_VERSION,
    canonical_bytes,
    canonical_op_payload,
)
from graflo.architecture.evolution.hashing import manifest_hash_payload, stable_hash
from graflo.architecture.evolution.laws import op_laws
from graflo.architecture.evolution.ops import ManifestOp
from graflo.architecture.schema.coerce import CoercionError
from graflo.architecture.schema.identity_blank import blank_key, blank_payload
from graflo.architecture.schema.identity_digest import (
    compute_vertex_identity,
    digest_payload,
)
from graflo.architecture.schema.vertex import Vertex

FILES = {
    path.stem: json.loads(path.read_text())
    for path in sorted((pathlib.Path(__file__).parent / "spec_vectors").glob("*.json"))
}


def _documents(*, refused: bool) -> list[Any]:
    """The manifest and operation vectors that load, or those that do not."""
    return [
        pytest.param(document["subject"], vector, id=vector["id"])
        for document in FILES.values()
        if document["subject"] not in ("function", "identity", "blank")
        for vector in document["vectors"]
        if bool(vector.get("refused")) == refused
    ]


VECTORS = _documents(refused=False)
REFUSED = _documents(refused=True)
FUNCTION_VECTORS = [
    vector
    for document in FILES.values()
    if document["subject"] == "function"
    for vector in document["vectors"]
]
CALLS = [pytest.param(vector, id=vector["id"]) for vector in FUNCTION_VECTORS]
IDENTITIES = [
    pytest.param(vector, id=vector["id"])
    for document in FILES.values()
    if document["subject"] == "identity"
    for vector in document["vectors"]
]
BLANKS = [
    pytest.param(vector, id=vector["id"])
    for document in FILES.values()
    if document["subject"] == "blank"
    for vector in document["vectors"]
]
OPERATIONS = [
    vector
    for document in FILES.values()
    if document["subject"] == "operation"
    for vector in document["vectors"]
    if not vector.get("refused")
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


@pytest.fixture(scope="module")
def normal_validators() -> dict[str, Validator]:
    schema = normal_json_schema()
    operation = {
        "$schema": schema["$schema"],
        "$defs": schema["$defs"],
        "$ref": "#/$defs/Operation",
    }
    return {
        "manifest": jsonschema.Draft202012Validator(schema),
        "operation": jsonschema.Draft202012Validator(operation),
    }


def _with_metadata(subject: str, document: dict[str, Any]) -> dict[str, Any]:
    """A manifest hash payload leaves the metadata out; the schema requires it."""
    if subject == "manifest":
        document.setdefault("metadata", {"name": "m"})
        if "schema" in document:
            document["schema"].setdefault("metadata", {"name": "m"})
    return document


def test_vectors_are_for_this_canonical_version() -> None:
    assert {document["canon"] for document in FILES.values()} == {CANON_VERSION}
    assert {document["subject"] for document in FILES.values()} == {
        "blank",
        "function",
        "identity",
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


@pytest.mark.parametrize(("subject", "vector"), REFUSED)
def test_graflo_refuses_the_document(subject: str, vector: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        _payload(subject, vector["input"])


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


@pytest.mark.parametrize(("subject", "vector"), VECTORS)
def test_the_normal_schema_accepts_the_canonical_form(
    subject: str, vector: dict[str, Any], normal_validators: dict[str, Validator]
) -> None:
    document = _with_metadata(subject, json.loads(vector["canonical"]))
    errors = [e.message for e in normal_validators[subject].iter_errors(document)]
    assert errors == []


@pytest.mark.parametrize(
    ("subject", "vector"),
    [p for p in VECTORS if str(p.id).startswith("rule/S")],
)
def test_the_normal_schema_refuses_a_sugar_spelling(
    subject: str, vector: dict[str, Any], normal_validators: dict[str, Validator]
) -> None:
    assert not normal_validators[subject].is_valid(vector["input"])


def test_every_built_in_has_a_vector() -> None:
    assert {v["input"]["function"] for v in FUNCTION_VECTORS} == set(BUILTINS)


@pytest.mark.parametrize("vector", CALLS)
def test_graflo_reproduces_the_call(vector: dict[str, Any]) -> None:
    call = vector["input"]
    function = BUILTINS[call["function"]]
    if vector.get("fails"):
        with pytest.raises(Exception):  # any failure fails the call (§11.2)
            function(*call["args"], **call.get("params", {}))
    else:
        assert function(*call["args"], **call.get("params", {})) == vector["result"]


@pytest.mark.parametrize("vector", IDENTITIES)
def test_graflo_reproduces_the_identity(vector: dict[str, Any]) -> None:
    document = vector["input"]
    if vector.get("refused"):
        with pytest.raises(ValidationError):
            Vertex.model_validate(document["vertex"])
        return
    vertex = Vertex.model_validate(document["vertex"])
    root = document.get("root")
    if vector.get("fails"):
        with pytest.raises(CoercionError):
            compute_vertex_identity(document["record"], vertex, root=root)
        return
    identity = compute_vertex_identity(document["record"], vertex, root=root)
    assert identity == vector["identity"]
    if vector["identity"] is not None:
        payload = digest_payload(document["record"], vertex, root=root)
        assert canonical_bytes(payload).decode("utf-8") == vector["payload"]


@pytest.mark.parametrize("vector", BLANKS)
def test_graflo_reproduces_the_blank_key(vector: dict[str, Any]) -> None:
    document = vector["input"]
    if vector.get("refused"):
        with pytest.raises(ValidationError):
            Vertex.model_validate(document["vertex"])
        return
    vertex = Vertex.model_validate(document["vertex"])
    inputs = {"path": document["path"], "neighbours": document["neighbours"]}
    if vector.get("fails"):
        with pytest.raises(CoercionError):
            blank_key(vertex, document["document"], **inputs)
        return
    payload = blank_payload(vertex, document["document"], **inputs)
    assert canonical_bytes(payload).decode("utf-8") == vector["payload"]
    assert blank_key(vertex, document["document"], **inputs) == vector["key"]
