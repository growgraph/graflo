"""The canonical form and its audit table.

The audit table in ``evolution/canonicalize.py`` is the one decision in the
version-control work that has to be right the first time: it decides which
manifests are the *same* world model, and every content hash and commit id is
downstream of it. These tests pin it three ways --

1. **Exhaustiveness.** Every sequence field reachable from ``GraphManifest`` is
   classified, and nothing classified is stale. A new list field cannot ship
   without a decision.
2. **Effect.** Reordering a ``SORTED`` field does not change the hash;
   reordering a ``PRESERVED`` one does.
3. **Stability.** Canonicalization is idempotent, order-independent, and does
   not disturb the manifest it reads.
"""

from __future__ import annotations

import copy
import glob
import json
import pathlib
import typing

import pytest

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.canonicalize import (
    CANON_VERSION,
    CLASSIFIED_MAPPINGS,
    LIST_ORDER,
    ListOrder,
    UnclassifiedListField,
    canonical_payload,
)
from graflo.architecture.evolution.hashing import (
    manifest_hash,
    manifest_hash_payload,
    schema_hash,
)

EXAMPLES = sorted(
    glob.glob(
        str(pathlib.Path(__file__).parents[2] / "examples" / "*" / "manifest.yaml")
    )
)


# ── the model walk the exhaustiveness tests are built on ────────────────────


def _unwrap(annotation: typing.Any) -> typing.Iterator[typing.Any]:
    """Yield the concrete types inside an annotation, unions and all."""
    if typing.get_origin(annotation) is None:
        yield annotation
        return
    for argument in typing.get_args(annotation):
        yield from _unwrap(argument)


def _is_sequence(annotation: typing.Any) -> bool:
    """True for list- or tuple-typed properties, including inside a union.

    Tuples count: ``ProtoTransform.input`` is ``tuple[str, ...]`` and renders as
    a JSON array like any list, so it needs a classification exactly as much.
    """
    if typing.get_origin(annotation) in (list, tuple):
        return True
    return any(
        typing.get_origin(argument) in (list, tuple)
        for argument in typing.get_args(annotation)
    )


def _contract_models() -> list[type[ConfigBaseModel]]:
    """Every config model reachable from GraphManifest, in discovery order."""
    seen: list[type[ConfigBaseModel]] = []

    def visit(model: typing.Any) -> None:
        if not (isinstance(model, type) and issubclass(model, ConfigBaseModel)):
            return
        if model in seen:
            return
        seen.append(model)
        for info in model.model_fields.values():
            for concrete in _unwrap(info.annotation):
                visit(concrete)

    visit(GraphManifest)
    return seen


def _walk_contract() -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
    """Sequence fields and typed-mapping fields reachable from GraphManifest."""
    sequences: set[tuple[str, str]] = set()
    typed_mappings: set[tuple[str, str]] = set()
    for model in _contract_models():
        for name, info in model.model_fields.items():
            annotation = info.annotation
            if _is_sequence(annotation):
                sequences.add((model.__name__, name))
            if typing.get_origin(annotation) is dict:
                arguments = typing.get_args(annotation)
                value_type = arguments[1] if len(arguments) == 2 else None
                if value_type is not None and any(
                    isinstance(t, type) and issubclass(t, ConfigBaseModel)
                    for t in _unwrap(value_type)
                ):
                    typed_mappings.add((model.__name__, name))
    return sequences, typed_mappings


# ── 1. exhaustiveness ───────────────────────────────────────────────────────


def test_every_sequence_field_is_classified() -> None:
    sequences, _ = _walk_contract()
    unclassified = sorted(sequences - set(LIST_ORDER))
    assert not unclassified, (
        "these sequence fields have no entry in LIST_ORDER: "
        f"{unclassified}. Classify each as SORTED (order carries no meaning -- "
        "state why in a comment) or PRESERVED (order is meaning, or is not "
        "settled), and bump CANON_VERSION if an existing entry moved."
    )


def test_no_stale_entries_in_the_audit_table() -> None:
    sequences, _ = _walk_contract()
    stale = sorted(set(LIST_ORDER) - sequences)
    assert not stale, (
        f"LIST_ORDER classifies fields that no longer exist: {stale}. "
        "Remove them so the table stays a description of the contract."
    )


def test_every_typed_mapping_is_accounted_for() -> None:
    """A mapping whose values are models needs a deliberate decision.

    Classification stops at a mapping by default, because nearly every dict in
    the contract is free-form user payload. A *typed* one is the exception, and
    a newly added one silently keeping its inner lists unsorted is a missed
    dedup that nothing else would surface.
    """
    _, typed_mappings = _walk_contract()
    undeclared = sorted(typed_mappings - CLASSIFIED_MAPPINGS)
    assert not undeclared, (
        f"typed mapping fields not listed in CLASSIFIED_MAPPINGS: {undeclared}. "
        "Add each one if its values are contract structure whose lists should "
        "be canonicalized, or leave it out deliberately and note why."
    )


def test_an_unclassified_field_raises_rather_than_guessing() -> None:
    manifest = GraphManifest.from_yaml(EXAMPLES[0])
    saved = LIST_ORDER.pop(("VertexConfig", "vertices"))
    try:
        with pytest.raises(UnclassifiedListField) as excinfo:
            canonical_payload(manifest)
        assert excinfo.value.model_name == "VertexConfig"
        assert excinfo.value.field_name == "vertices"
    finally:
        LIST_ORDER[("VertexConfig", "vertices")] = saved


# ── 2. effect ───────────────────────────────────────────────────────────────


def _minimal_manifest() -> GraphManifest:
    return GraphManifest.from_dict(
        {
            "schema": {
                "metadata": {"name": "audit", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "a",
                                "properties": [{"name": "x"}, {"name": "y"}],
                                "identity": ["x", "y"],
                            },
                            {
                                "name": "b",
                                "properties": [{"name": "k"}],
                                "identity": ["k"],
                            },
                        ]
                    },
                    "edge_config": {"edges": [{"source": "a", "target": "b"}]},
                },
            }
        }
    )


def _schema(manifest: GraphManifest):
    """The schema block, with the Optional narrowed for the type checker."""
    schema = manifest.graph_schema
    assert schema is not None
    return schema


def _core(manifest: GraphManifest):
    """The core schema, with the Optional narrowed for the type checker."""
    schema = manifest.graph_schema
    assert schema is not None
    return schema.core_schema


def _metadata(manifest: GraphManifest):
    schema = manifest.graph_schema
    assert schema is not None
    return schema.metadata


def test_reordering_vertices_does_not_change_the_hash() -> None:
    manifest = _minimal_manifest()
    before = manifest_hash(manifest)
    reordered = copy.deepcopy(manifest)
    config = _core(reordered).vertex_config
    config.vertices = list(reversed(config.vertices))
    assert manifest_hash(reordered) == before


def test_reordering_properties_does_not_change_the_hash() -> None:
    manifest = _minimal_manifest()
    before = manifest_hash(manifest)
    reordered = copy.deepcopy(manifest)
    vertex = _core(reordered).vertex_config.vertices[0]
    vertex.properties = list(reversed(vertex.properties))
    assert manifest_hash(reordered) == before


def test_reordering_identity_fields_does_change_the_hash() -> None:
    """The PRESERVED half of the table, asserted rather than assumed.

    A backend resolves an edge endpoint through the *first* identity property
    present, so `["x", "y"]` and `["y", "x"]` are different contracts and must
    not share a content address.
    """
    manifest = _minimal_manifest()
    before = manifest_hash(manifest)
    reordered = copy.deepcopy(manifest)
    _core(reordered).vertex_config.vertices[0].identity = ["y", "x"]
    assert manifest_hash(reordered) != before


def _digest_manifest(vertex: dict) -> GraphManifest:
    return GraphManifest.from_dict(
        {
            "schema": {
                "metadata": {"name": "digest", "version": "1.0.0"},
                "graph": {
                    "vertex_config": {"vertices": [vertex]},
                    "edge_config": {"edges": []},
                },
            }
        }
    )


_FLAT: dict[str, typing.Any] = {
    "name": "party",
    "properties": [
        {"name": "email", "type": "STRING"},
        {"name": "phone", "type": "STRING"},
        {"name": "name", "type": "STRING"},
    ],
    "hash_identity_properties": ["email", "phone"],
}
_FUNNEL: dict[str, typing.Any] = {
    "name": "party",
    "properties": [
        {"name": "email", "type": "STRING"},
        {"name": "phone", "type": "STRING"},
        {"name": "name", "type": "STRING"},
    ],
    "identity_funnel": {
        "branches": [
            {"id": "contact", "properties": ["email", "phone"]},
            {
                "id": "named",
                "properties": ["name", "phone"],
                "when_all_present": ["phone", "name"],
            },
        ]
    },
}


def _reversed_digest_inputs(vertex: dict) -> dict:
    vertex = copy.deepcopy(vertex)
    if "hash_identity_properties" in vertex:
        vertex["hash_identity_properties"].reverse()
    for branch in vertex.get("identity_funnel", {}).get("branches", []):
        branch["properties"].reverse()
        if "when_all_present" in branch:
            branch["when_all_present"].reverse()
    return vertex


@pytest.mark.parametrize("vertex", [_FLAT, _FUNNEL], ids=["flat", "funnel"])
def test_reordering_digest_inputs_changes_neither_the_hash_nor_the_key(
    vertex: dict,
) -> None:
    """Digest inputs are a set: the digest hashes a JSON object with sorted keys."""
    from graflo.architecture.schema.identity_digest import compute_vertex_identity

    reordered = _reversed_digest_inputs(vertex)
    before, after = _digest_manifest(vertex), _digest_manifest(reordered)
    doc = {"email": "a@x", "phone": "1", "name": "A"}

    assert manifest_hash(after) == manifest_hash(before)
    assert compute_vertex_identity(
        doc, _core(after).vertex_config.vertices[0]
    ) == compute_vertex_identity(doc, _core(before).vertex_config.vertices[0])


@pytest.mark.parametrize("vertex", [_FLAT, _FUNNEL], ids=["flat", "funnel"])
def test_reordering_digest_inputs_diffs_to_no_op(vertex: dict) -> None:
    from graflo.architecture.evolution.autogenerate import diff_manifests

    ops, _ = diff_manifests(
        _digest_manifest(vertex), _digest_manifest(_reversed_digest_inputs(vertex))
    )

    assert ops == []


def test_reordering_funnel_branches_does_change_the_hash() -> None:
    """Branch order is precedence: the first branch that completes keys the record."""
    reordered = copy.deepcopy(_FUNNEL)
    reordered["identity_funnel"]["branches"].reverse()

    assert manifest_hash(_digest_manifest(reordered)) != manifest_hash(
        _digest_manifest(_FUNNEL)
    )


def test_metadata_is_not_part_of_the_content_hash() -> None:
    """Content identity is content-based: a label change is not a new model.

    A hash that moved with the semver could never recognise that two registry
    versions carry identical content, which is the whole basis of dedup and of
    a lineage that can say "these two paths reached the same place".
    """
    manifest = _minimal_manifest()
    before = manifest_hash(manifest)
    schema_before = schema_hash(_schema(manifest))

    relabelled = copy.deepcopy(manifest)
    _metadata(relabelled).version = "9.9.9"
    _metadata(relabelled).description = "a different label entirely"

    assert manifest_hash(relabelled) == before
    assert schema_hash(_schema(relabelled)) == schema_before


def test_the_maintained_flag_is_part_of_the_manifest_hash() -> None:
    """A maintained manifest loads and writes differently, so it is another
    manifest; a plain one hashes as it did before the flag existed."""
    manifest = _minimal_manifest()
    plain = manifest_hash(manifest)
    maintained = manifest.model_copy(update={"maintained": True})

    assert manifest_hash(maintained) != plain
    assert "maintained" not in manifest_hash_payload(manifest)
    assert manifest_hash_payload(maintained)["maintained"] is True


def test_the_canon_version_is_part_of_the_hashed_bytes() -> None:
    """Changing the rules must change the hashes, not reinterpret them."""
    import graflo.architecture.evolution.hashing as hashing_module

    manifest = _minimal_manifest()
    before = manifest_hash(manifest)
    original = hashing_module.CANON_VERSION
    try:
        hashing_module.CANON_VERSION = "graflo/canon@test"
        assert manifest_hash(manifest) != before
    finally:
        hashing_module.CANON_VERSION = original
    assert manifest_hash(manifest) == before
    assert CANON_VERSION.startswith("gstl/canon@")


def test_resource_order_is_part_of_the_hash() -> None:
    """Resources run in declaration order, so reordering them is a change."""

    def resource_count(p: str) -> int:
        model = GraphManifest.from_yaml(p).ingestion_model
        return 0 if model is None else len(model.resources)

    path = next(p for p in EXAMPLES if resource_count(p) > 1)
    original = GraphManifest.from_yaml(path)
    reordered = GraphManifest.from_yaml(path)
    model = reordered.require_ingestion_model()
    model.resources = list(reversed(model.resources))

    assert manifest_hash(reordered) != manifest_hash(original)


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda p: pathlib.Path(p).parent.name)
def test_finish_init_does_not_move_the_hash(path: str) -> None:
    """An authored manifest and a finished one are the same world model.

    Replay produces finished manifests while a YAML load produces unfinished
    ones, so a hash that moved across `finish_init` would make every replayed
    chain fail verification against its own recorded hash.
    """
    authored = GraphManifest.from_yaml(path)
    before = manifest_hash(authored)
    finished = GraphManifest.from_yaml(path)
    finished.finish_init()
    assert manifest_hash(finished) == before


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda p: pathlib.Path(p).parent.name)
def test_canonicalization_is_idempotent_and_non_mutating(path: str) -> None:
    manifest = GraphManifest.from_yaml(path)
    plain_before = manifest.to_minimal_canonical_dict()

    first = canonical_payload(manifest)
    second = canonical_payload(manifest)
    assert json.dumps(first, sort_keys=True) == json.dumps(second, sort_keys=True)

    # Canonicalization is a read: the model it walked is untouched, and so is
    # the ordinary dump, because YAML stays declaration-ordered for humans.
    assert manifest.to_minimal_canonical_dict() == plain_before


def test_the_table_only_holds_known_policies() -> None:
    assert set(LIST_ORDER.values()) <= {ListOrder.SORTED, ListOrder.PRESERVED}
