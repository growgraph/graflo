"""Metadata folding across :func:`merge_manifests`.

A merged manifest contains both sides' types, so describing it with only the
left side's prose, anchors and naming convention is wrong in the same way
carrying only the left side's vertices would be. These tests pin the fold, and
pin the two fields that deliberately do *not* fold.
"""

from __future__ import annotations

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.contract.provenance import ManifestMetadata
from graflo.architecture.evolution import MergeManifestsOp, merge_manifests
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import EdgeConfig
from graflo.architecture.schema.metadata import GraphMetadata
from graflo.architecture.schema.naming import NameCase, NamingConvention
from graflo.architecture.schema.provenance import Provenance
from graflo.architecture.schema.semantics import Semantics
from graflo.architecture.schema.vertex import Property, Vertex, VertexConfig
from graflo.migrate.io import manifest_hash


def _manifest(
    *,
    vertex: str,
    schema_metadata: GraphMetadata,
    manifest_metadata: ManifestMetadata | None = None,
) -> GraphManifest:
    schema = Schema(
        metadata=schema_metadata,
        core_schema=CoreSchema(
            vertex_config=VertexConfig(
                vertices=[
                    Vertex(
                        name=vertex, properties=[Property(name="id")], identity=["id"]
                    )
                ],
                force_types={},
            ),
            edge_config=EdgeConfig(edges=[]),
        ),
    )
    m = GraphManifest(
        graph_schema=schema,
        metadata=manifest_metadata,
    )
    m.finish_init()
    return m


def _compose(left: GraphManifest, right: GraphManifest) -> GraphManifest:
    return merge_manifests(
        left, right, MergeManifestsOp(), bump_version=False, finish_init=False
    )


def test_manifest_metadata_is_excluded_from_the_content_hash() -> None:
    """Naming a manifest cannot move its content address."""
    unnamed = _manifest(vertex="A", schema_metadata=GraphMetadata(name="s"))
    named = _manifest(
        vertex="A",
        schema_metadata=GraphMetadata(name="s"),
        manifest_metadata=ManifestMetadata(name="plant", description="the whole plant"),
    )
    assert manifest_hash(unnamed) == manifest_hash(named)


def test_a_bindings_only_manifest_can_be_named() -> None:
    """The case the field exists for: no schema to borrow a name from."""
    m = GraphManifest.from_config(
        {
            "bindings": {"connectors": [], "resource_connector": []},
            "metadata": {"name": "sensor-feed", "description": "plant REST API"},
        }
    )
    assert m.graph_schema is None
    assert m.metadata is not None
    assert m.metadata.name == "sensor-feed"
    assert m.metadata.description == "plant REST API"


def test_compose_folds_manifest_name_and_description() -> None:
    left = _manifest(
        vertex="A",
        schema_metadata=GraphMetadata(name="l"),
        manifest_metadata=ManifestMetadata(
            name="maintenance", description="the maintenance system"
        ),
    )
    right = _manifest(
        vertex="B",
        schema_metadata=GraphMetadata(name="r"),
        manifest_metadata=ManifestMetadata(
            name="sensors", description="the sensor feed"
        ),
    )
    merged = _compose(left, right)
    assert merged.metadata is not None
    assert merged.metadata.name == "maintenance+sensors"
    assert merged.metadata.description == "the maintenance system\n\nthe sensor feed"


def test_compose_keeps_a_one_sided_manifest_name() -> None:
    left = _manifest(vertex="A", schema_metadata=GraphMetadata(name="l"))
    right = _manifest(
        vertex="B",
        schema_metadata=GraphMetadata(name="r"),
        manifest_metadata=ManifestMetadata(name="sensors"),
    )
    merged = _compose(left, right)
    assert merged.metadata is not None
    assert merged.metadata.name == "sensors"


def test_compose_yields_no_manifest_metadata_when_neither_side_has_any() -> None:
    left = _manifest(vertex="A", schema_metadata=GraphMetadata(name="l"))
    right = _manifest(vertex="B", schema_metadata=GraphMetadata(name="r"))
    assert _compose(left, right).metadata is None


def test_compose_keeps_the_right_schema_description() -> None:
    """The regression: the right side's prose used to be dropped on the floor."""
    left = _manifest(
        vertex="A",
        schema_metadata=GraphMetadata(name="l", description="left says this"),
    )
    right = _manifest(
        vertex="B",
        schema_metadata=GraphMetadata(name="r", description="right says that"),
    )
    meta = _compose(left, right).require_schema().metadata
    assert meta.description == "left says this\n\nright says that"


def test_compose_unions_schema_semantics() -> None:
    left = _manifest(
        vertex="A",
        schema_metadata=GraphMetadata(
            name="l",
            semantics=Semantics(
                iri="https://example.org/Plant",
                exact_match=["https://example.org/E"],
                synonyms=["plant"],
            ),
        ),
    )
    right = _manifest(
        vertex="B",
        schema_metadata=GraphMetadata(
            name="r",
            semantics=Semantics(
                iri="https://example.org/Plant",
                exact_match=["https://example.org/E2"],
                synonyms=["plant", "factory"],
            ),
        ),
    )
    semantics = _compose(left, right).require_schema().metadata.semantics
    assert semantics is not None
    assert semantics.iri == "https://example.org/Plant"
    assert semantics.exact_match == ["https://example.org/E", "https://example.org/E2"]
    assert semantics.synonyms == ["plant", "factory"]


def test_disagreeing_semantic_iris_clear_rather_than_electing_the_left() -> None:
    left = _manifest(
        vertex="A",
        schema_metadata=GraphMetadata(
            name="l", semantics=Semantics(iri="https://example.org/Plant")
        ),
    )
    right = _manifest(
        vertex="B",
        schema_metadata=GraphMetadata(
            name="r", semantics=Semantics(iri="https://example.org/Factory")
        ),
    )
    semantics = _compose(left, right).require_schema().metadata.semantics
    assert semantics is not None
    assert semantics.iri is None


def test_a_one_sided_semantics_block_survives_the_fold() -> None:
    left = _manifest(vertex="A", schema_metadata=GraphMetadata(name="l"))
    right = _manifest(
        vertex="B",
        schema_metadata=GraphMetadata(
            name="r", semantics=Semantics(iri="https://example.org/Factory")
        ),
    )
    semantics = _compose(left, right).require_schema().metadata.semantics
    assert semantics is not None
    assert semantics.iri == "https://example.org/Factory"


def test_an_agreed_naming_convention_survives_and_a_disagreement_does_not() -> None:
    pascal = NamingConvention(vertex_case=NameCase.PASCAL)
    snake = NamingConvention(vertex_case=NameCase.SNAKE)

    agreed = _compose(
        _manifest(vertex="A", schema_metadata=GraphMetadata(name="l", naming=pascal)),
        _manifest(vertex="B", schema_metadata=GraphMetadata(name="r", naming=pascal)),
    )
    assert agreed.require_schema().metadata.naming == pascal

    mixed = _compose(
        _manifest(vertex="A", schema_metadata=GraphMetadata(name="l", naming=pascal)),
        _manifest(vertex="B", schema_metadata=GraphMetadata(name="r", naming=snake)),
    )
    assert mixed.require_schema().metadata.naming is None


def test_compose_does_not_inherit_the_left_provenance() -> None:
    """The merged artifact has a new content address; it may not claim the left's."""
    left = _manifest(
        vertex="A",
        schema_metadata=GraphMetadata(
            name="l", provenance=Provenance(content_hash="deadbeef", canon="1")
        ),
        manifest_metadata=ManifestMetadata(
            name="maintenance",
            provenance=Provenance(content_hash="deadbeef", canon="1"),
        ),
    )
    right = _manifest(vertex="B", schema_metadata=GraphMetadata(name="r"))
    merged = _compose(left, right)
    assert merged.require_schema().metadata.provenance is None
    assert merged.metadata is not None
    assert merged.metadata.provenance is None


def test_a_folded_name_does_not_grow_when_a_source_is_merged_again() -> None:
    """Re-merging a side into its union keeps the union's label, not ``a+b+a``."""
    a = _manifest(vertex="A", schema_metadata=GraphMetadata(name="a"))
    b = _manifest(vertex="B", schema_metadata=GraphMetadata(name="b"))
    c = _manifest(vertex="C", schema_metadata=GraphMetadata(name="c"))
    union = _compose(a, b)
    assert union.require_schema().metadata.name == "a+b"
    again = _compose(
        union, _manifest(vertex="A2", schema_metadata=GraphMetadata(name="a"))
    )
    assert again.require_schema().metadata.name == "a+b"
    assert _compose(union, c).require_schema().metadata.name == "a+b+c"


def test_the_merged_version_bumps_from_the_higher_side() -> None:
    """A merge with a further-along right side may not be versioned below it."""
    left = _manifest(
        vertex="A", schema_metadata=GraphMetadata(name="l", version="1.0.0")
    )
    right = _manifest(
        vertex="B", schema_metadata=GraphMetadata(name="r", version="3.0.0")
    )
    assert _compose(left, right).require_schema().metadata.version == "3.0.0"
    bumped = merge_manifests(left, right, MergeManifestsOp())
    assert bumped.require_schema().metadata.version == "3.1.0"
    tie = _manifest(
        vertex="B", schema_metadata=GraphMetadata(name="r", version="1.0.0")
    )
    assert _compose(left, tie).require_schema().metadata.version == "1.0.0"


def test_the_op_name_replaces_the_fold_without_moving_the_hash() -> None:
    left = _manifest(
        vertex="A",
        schema_metadata=GraphMetadata(name="l"),
        manifest_metadata=ManifestMetadata(name="maintenance"),
    )
    right = _manifest(vertex="B", schema_metadata=GraphMetadata(name="r"))
    folded = _compose(left, right)
    named = merge_manifests(
        left,
        right,
        MergeManifestsOp(name="plant"),
        bump_version=False,
        finish_init=False,
    )
    assert named.require_schema().metadata.name == "plant"
    assert named.metadata is not None
    assert named.metadata.name == "plant"
    assert manifest_hash(named) == manifest_hash(folded)
