"""Tests for :func:`~graflo.architecture.evolution.merge_manifests`."""

from __future__ import annotations

import pytest

from graflo.architecture.contract.bindings import FileConnector
from graflo.architecture.contract.ingestion.steps import VertexActorConfig
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    MergeIdentityError,
    MergeIncompleteError,
    MergeManifestsOp,
    MergeNameConflictError,
    PropertyEquivalence,
    RelationEquivalence,
    VertexEquivalence,
    apply_evolution,
    merge_manifests,
    resolve_clusters,
)
from graflo.architecture.evolution.naming_graph import MergeNamingError
from graflo.architecture.evolution.ops.accept import accept_of
from graflo.architecture.graph_types import Index
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.database_features import (
    DatabaseProfile,
    DefaultPropertyValues,
)
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.metadata import GraphMetadata
from graflo.architecture.schema.semantics import PropertySemantics, Semantics
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    Vertex,
    VertexConfig,
)
from graflo.migrate.io import manifest_hash
from test.architecture.identity_decl import split_identity


def _manifest(
    *,
    name: str,
    vertices: list[Vertex],
    edges: list[Edge],
    resources: list[dict],
    bindings: dict | None = None,
) -> GraphManifest:
    schema = Schema(
        metadata=GraphMetadata(name=name, version="1.0.0"),
        core_schema=CoreSchema(
            vertex_config=VertexConfig(vertices=vertices, force_types={}),
            edge_config=EdgeConfig(edges=edges),
        ),
    )
    payload: dict = {
        "schema": schema.to_dict(skip_defaults=False),
        "ingestion_model": {"resources": resources, "transforms": []},
    }
    if bindings is not None:
        payload["bindings"] = bindings
    m = GraphManifest.from_config(payload)
    m.finish_init()
    return m


def _left_client_manifest() -> GraphManifest:
    return _manifest(
        name="left",
        vertices=[
            Vertex(
                name="Client",
                properties=[
                    Property(name="client_id", type=PropertyType.STRING),
                    Property(name="email", type=PropertyType.STRING),
                ],
                identity=["client_id"],
            ),
            Vertex(
                name="Order",
                properties=[Property(name="id", type=PropertyType.STRING)],
                identity=["id"],
            ),
        ],
        edges=[Edge(source="Client", target="Order", relation="places")],
        resources=[{"name": "r_clients", "pipeline": [{"vertex": "Client"}]}],
        bindings={
            "connectors": [
                FileConnector(
                    name="c_clients", regex="clients.*", resource_name="r_clients"
                ).to_dict(skip_defaults=False)
            ],
            "resource_connector": [{"resource": "r_clients", "connector": "c_clients"}],
        },
    )


def _right_customer_manifest() -> GraphManifest:
    return _manifest(
        name="right",
        vertices=[
            Vertex(
                name="Customer",
                properties=[
                    Property(name="customer_id", type=PropertyType.STRING),
                    Property(name="email_addr", type=PropertyType.STRING),
                ],
                identity=["customer_id"],
            ),
            Vertex(
                name="Invoice",
                properties=[Property(name="id", type=PropertyType.STRING)],
                identity=["id"],
            ),
        ],
        edges=[Edge(source="Customer", target="Invoice", relation="billed")],
        resources=[{"name": "r_customers", "pipeline": [{"vertex": "Customer"}]}],
        bindings={
            "connectors": [
                FileConnector(
                    name="c_customers", regex="customers.*", resource_name="r_customers"
                ).to_dict(skip_defaults=False)
            ],
            "resource_connector": [
                {"resource": "r_customers", "connector": "c_customers"}
            ],
        },
    )


def test_disjoint_union_keeps_resources_and_bindings() -> None:
    left = _manifest(
        name="a",
        vertices=[
            Vertex(name="A", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[],
        resources=[{"name": "r_a", "pipeline": [{"vertex": "A"}]}],
        bindings={
            "connectors": [
                FileConnector(name="c_a", regex="a.*", resource_name="r_a").to_dict(
                    skip_defaults=False
                )
            ],
            "resource_connector": [{"resource": "r_a", "connector": "c_a"}],
        },
    )
    right = _manifest(
        name="b",
        vertices=[
            Vertex(name="B", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[],
        resources=[{"name": "r_b", "pipeline": [{"vertex": "B"}]}],
        bindings={
            "connectors": [
                FileConnector(name="c_b", regex="b.*", resource_name="r_b").to_dict(
                    skip_defaults=False
                )
            ],
            "resource_connector": [{"resource": "r_b", "connector": "c_b"}],
        },
    )
    h_left = manifest_hash(left)
    out = merge_manifests(left, right, MergeManifestsOp(), bump_version=False)
    assert out.graph_schema is not None
    assert out.graph_schema.core_schema.vertex_config.vertex_set == {"A", "B"}
    assert out.ingestion_model is not None
    assert {r.name for r in out.ingestion_model.resources} == {"r_a", "r_b"}
    assert out.bindings is not None
    assert {c.name for c in out.bindings.connectors} == {"c_a", "c_b"}
    assert len(out.bindings.resource_connector) == 2
    assert manifest_hash(out) != h_left


def test_boundary_client_customer_with_explicit_identity() -> None:
    left = _left_client_manifest()
    right = _right_customer_manifest()
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left="Client",
                right="Customer",
                into="Person",
                properties=[
                    PropertyEquivalence(left="email", right="email_addr", into="email"),
                ],
                identity=["email"],
            )
        ],
        relation_equivalences=[
            RelationEquivalence(left="places", right="billed", into="activity"),
        ],
    )
    out = merge_manifests(left, right, op, bump_version=False)
    assert out.graph_schema is not None
    vc = out.graph_schema.core_schema.vertex_config
    assert vc.vertex_set == {"Person", "Order", "Invoice"}
    person = next(v for v in vc.vertices if v.name == "Person")
    assert person.identity == ["email"]
    prop_names = {f.name for f in person.properties}
    # Each demoted key is named by its origin, the side's schema name.
    assert {"email", "left__client_id", "right__customer_id"} <= prop_names
    assert "client_id" not in prop_names
    assert "customer_id" not in prop_names

    relations = {e.relation for e in out.graph_schema.core_schema.edge_config.edges}
    assert "activity" in relations
    assert out.ingestion_model is not None
    assert {r.name for r in out.ingestion_model.resources} == {
        "r_clients",
        "r_customers",
    }


def test_a_composite_property_branch_is_one_natural_key() -> None:
    left = _left_client_manifest()
    right = _right_customer_manifest()
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left="Client",
                right="Customer",
                into="Person",
                properties=[
                    PropertyEquivalence(left="email", right="email_addr", into="email"),
                    PropertyEquivalence(
                        left="client_id", right="customer_id", into="id"
                    ),
                ],
                identity=[["id", "email"]],
            )
        ],
    )
    out = merge_manifests(left, right, op, bump_version=False)
    person = next(
        v
        for v in out.graph_schema.core_schema.vertex_config.vertices  # type: ignore[union-attr]
        if v.name == "Person"
    )
    # One composite branch: a natural key over both fields, not a funnel.
    assert person.identity == ["id", "email"]
    assert person.identity_funnel is None


def test_incompatible_property_types_raise() -> None:
    left = _manifest(
        name="l",
        vertices=[
            Vertex(
                name="A",
                properties=[Property(name="x", type=PropertyType.STRING)],
                identity=["x"],
            )
        ],
        edges=[],
        resources=[{"name": "r_l", "pipeline": [{"vertex": "A"}]}],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(
                name="B",
                properties=[Property(name="y", type=PropertyType.INT)],
                identity=["y"],
            )
        ],
        edges=[],
        resources=[{"name": "r_r", "pipeline": [{"vertex": "B"}]}],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left="A",
                right="B",
                into="C",
                properties=[
                    PropertyEquivalence(left="x", right="y", into="z"),
                ],
            )
        ]
    )
    # The message names the *merged* vertex and property, not the source
    # spellings: by the time the merge runs, both sides have been renamed onto
    # the cluster's `into`, and pointing at 'A.x' would name something the
    # merged manifest does not contain.
    with pytest.raises(ValueError, match="Conflicting property types") as excinfo:
        merge_manifests(left, right, op, bump_version=False)
    message = str(excinfo.value)
    assert "vertex 'C'" in message
    assert "property 'z'" in message
    assert "'STRING' vs 'INT'" in message
    # The source spellings are listed as origins, and the remedy is keyed by
    # the merged names the heading carries.
    assert "left A.x" in message and "right B.y" in message
    assert "property_types: {vertices: {C: {z:" in message


def test_resource_name_collision_error_and_rename() -> None:
    left = _manifest(
        name="l",
        vertices=[
            Vertex(name="A", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[],
        resources=[{"name": "shared", "pipeline": [{"vertex": "A"}]}],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(name="B", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[],
        resources=[{"name": "shared", "pipeline": [{"vertex": "B"}]}],
    )
    with pytest.raises(ValueError, match="resource name collision"):
        merge_manifests(left, right, MergeManifestsOp(), bump_version=False)

    out = merge_manifests(
        left,
        right,
        MergeManifestsOp(renames={"right": {"resources": {"shared": "shared_right"}}}),
        bump_version=False,
    )
    assert {r.name for r in out.ingestion_model.resources} == {  # type: ignore[union-attr]
        "shared",
        "shared_right",
    }

    out_prefix = merge_manifests(
        left,
        right,
        MergeManifestsOp(name_conflict="prefix_right"),
        bump_version=False,
    )
    assert {r.name for r in out_prefix.ingestion_model.resources} == {  # type: ignore[union-attr]
        "shared",
        "r_shared",
    }


def test_relation_equivalence_and_self_loop_after_boundary() -> None:
    left = _manifest(
        name="l",
        vertices=[
            Vertex(name="A", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="B", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[Edge(source="A", target="B", relation="link")],
        resources=[
            {"name": "r_a", "pipeline": [{"vertex": "A"}]},
            {"name": "r_b", "pipeline": [{"vertex": "B"}]},
        ],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(name="X", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="Y", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[Edge(source="X", target="Y", relation="link")],
        resources=[
            {"name": "r_x", "pipeline": [{"vertex": "X"}]},
            {"name": "r_y", "pipeline": [{"vertex": "Y"}]},
        ],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left=["A", "B"],
                right=["X", "Y"],
                into="AB",
                accept=accept_of("self-relation"),
            )
        ],
        relation_equivalences=[
            RelationEquivalence(left="link", right="link", into="link")
        ],
    )
    out = merge_manifests(left, right, op, bump_version=False)
    assert out.graph_schema is not None
    assert out.graph_schema.core_schema.vertex_config.vertex_set == {"AB"}
    edges = out.graph_schema.core_schema.edge_config.edges
    assert len(edges) == 1
    assert edges[0].source == "AB"
    assert edges[0].target == "AB"
    assert edges[0].relation == "link"


def test_apply_evolution_rejects_compose_op() -> None:
    m = _manifest(
        name="only",
        vertices=[
            Vertex(name="A", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[],
        resources=[{"name": "r", "pipeline": [{"vertex": "A"}]}],
    )
    with pytest.raises(ValueError, match="merge_manifests is binary"):
        apply_evolution(m, [MergeManifestsOp()], bump_version=False)


# ── canonical near-collisions ───────────────────────────────────────────────
#
# Merge matched vertices and edges by raw name, so an overlay authored as
# `order_line` beside a core `OrderLine` merged into two unrelated types with
# the source data split between them and nothing raising. Names now collide
# both exactly and when they key alike under `canonical_key`.


def _named(
    name: str, *, relation: str | None = None, resource: str | None = None
) -> GraphManifest:
    """A one-vertex manifest, optionally with a self-edge under *relation*."""
    vertex = Vertex(
        name=name,
        properties=[Property(name="id", type=PropertyType.STRING)],
        identity=["id"],
    )
    edges = (
        [Edge(source=name, target=name, relation=relation)]
        if relation is not None
        else []
    )
    return _manifest(
        name=f"m-{name}",
        vertices=[vertex],
        edges=edges,
        resources=[
            {
                "name": resource or f"r_{name.lower()}",
                "pipeline": [{"vertex": name}],
            }
        ],
    )


def _vertex_names(manifest: GraphManifest) -> set[str]:
    schema = manifest.graph_schema
    assert schema is not None
    return {v.name for v in schema.core_schema.vertex_config.vertices}


def test_a_canonical_near_collision_raises_by_default() -> None:
    """The defect itself: two spellings, no equivalence, previously silent."""
    with pytest.raises(MergeNamingError, match="same concept"):
        merge_manifests(_named("OrderLine"), _named("order_line"), MergeManifestsOp())


def test_a_trailing_plural_is_a_collision_too() -> None:
    """`canonical_key` folds the plural, and so must the check."""
    with pytest.raises(MergeNamingError, match="same concept"):
        merge_manifests(_named("Customer"), _named("Customers"), MergeManifestsOp())


def test_the_message_names_both_spellings_and_the_ways_out() -> None:
    with pytest.raises(MergeNamingError) as excinfo:
        merge_manifests(_named("OrderLine"), _named("order_line"), MergeManifestsOp())
    message = str(excinfo.value)
    assert "'OrderLine' / 'order_line'" in message
    assert "VertexEquivalence" in message
    assert "prefix_right" in message
    (finding,) = excinfo.value.findings
    (repair,) = finding.repairs
    assert repair.vertex_equivalences == (
        {"left": "OrderLine", "right": "order_line", "into": "OrderLine"},
    )


def test_a_declared_equivalence_exempts_a_near_collision() -> None:
    """Raising is a prompt, not a wall.

    This is the whole point: the author is told to say what they mean, and
    saying it merges cleanly under the unchanged default policy.
    """
    merged = merge_manifests(
        _named("OrderLine"),
        _named("order_line"),
        MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(
                    left="OrderLine", right="order_line", into="OrderLine"
                )
            ]
        ),
    )
    assert _vertex_names(merged) == {"OrderLine"}


def test_prefix_right_keeps_a_near_collision_apart() -> None:
    merged = merge_manifests(
        _named("OrderLine"),
        _named("order_line"),
        MergeManifestsOp(name_conflict="prefix_right"),
    )
    assert _vertex_names(merged) == {"OrderLine", "r_order_line"}


def test_union_right_never_unions_two_spellings() -> None:
    """Two spellings of one concept are a guess; only exact names are unioned."""
    with pytest.raises(MergeNamingError, match="same concept"):
        merge_manifests(
            _named("OrderLine"),
            _named("order_line"),
            MergeManifestsOp(name_conflict="union_right"),
        )


def test_union_right_unions_exactly_the_same_name() -> None:
    merged = merge_manifests(
        _named("OrderLine", resource="r_left"),
        _named("OrderLine", resource="r_right"),
        MergeManifestsOp(name_conflict="union_right"),
    )
    assert _vertex_names(merged) == {"OrderLine"}
    assert merged.ingestion_model is not None
    targets = {
        step.vertex if isinstance(step, VertexActorConfig) else None
        for resource in merged.ingestion_model.resources
        for step in resource.pipeline
    }
    assert targets == {"OrderLine"}


def test_relations_that_key_alike_collide() -> None:
    with pytest.raises(MergeNamingError, match="relation"):
        merge_manifests(
            _named("A", relation="placedBy"),
            _named("B", relation="placed_by"),
            MergeManifestsOp(),
        )


def test_an_exact_collision_still_reports_the_old_way() -> None:
    """Exact equality was already refused; that message must not change."""
    with pytest.raises(ValueError, match="vertex name collision") as excinfo:
        # Distinct resource names, so the vertex check is what fires: resources
        # are checked first and would otherwise mask it.
        merge_manifests(
            _named("Order", resource="r_left"),
            _named("Order", resource="r_right"),
            MergeManifestsOp(),
        )
    assert not isinstance(excinfo.value, MergeNameConflictError)


def test_resources_that_key_alike_still_compose() -> None:
    """Deliberately exempt: a resource is an address, not a concept.

    Two resources whose names key alike split nothing -- each keeps its name,
    each is looked up by it, each targets its own vertex.
    """
    left = _manifest(
        name="l",
        vertices=[Vertex(name="A", properties=[Property(name="id")], identity=["id"])],
        edges=[],
        resources=[{"name": "orders", "pipeline": [{"vertex": "A"}]}],
    )
    right = _manifest(
        name="r",
        vertices=[Vertex(name="B", properties=[Property(name="id")], identity=["id"])],
        edges=[],
        resources=[{"name": "order", "pipeline": [{"vertex": "B"}]}],
    )
    merged = merge_manifests(left, right, MergeManifestsOp())
    assert merged.ingestion_model is not None
    assert {r.name for r in merged.ingestion_model.resources} == {"orders", "order"}


def test_properties_that_key_alike_are_not_fused() -> None:
    """A field name binds to a key in the source document.

    Fusing `customer_email` with `customerEmail` would fuse two columns fed by
    two different document keys, so property matching stays exact.
    """
    left = _manifest(
        name="l",
        vertices=[
            Vertex(
                name="Party",
                properties=[Property(name="id"), Property(name="customer_email")],
                identity=["id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_l", "pipeline": [{"vertex": "Party"}]}],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(
                name="Party",
                properties=[Property(name="id"), Property(name="customerEmail")],
                identity=["id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_r", "pipeline": [{"vertex": "Party"}]}],
    )
    merged = merge_manifests(
        left,
        right,
        MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(left="Party", right="Party", into="Party")
            ]
        ),
    )
    schema = merged.graph_schema
    assert schema is not None
    names = {f.name for f in schema.core_schema.vertex_config.vertices[0].properties}
    assert {"customer_email", "customerEmail"} <= names


def test_exact_name_properties_fuse_without_equivalence() -> None:
    """Same spelling on both sides merges for free — no PropertyEquivalence."""
    left = _manifest(
        name="l",
        vertices=[
            Vertex(
                name="A",
                properties=[
                    Property(name="id", type=PropertyType.STRING),
                    Property(name="email", type=PropertyType.STRING),
                ],
                identity=["id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_l", "pipeline": [{"vertex": "A"}]}],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(
                name="B",
                properties=[
                    Property(name="id", type=PropertyType.STRING),
                    Property(name="email", type=PropertyType.STRING),
                ],
                identity=["id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_r", "pipeline": [{"vertex": "B"}]}],
    )
    merged = merge_manifests(
        left,
        right,
        MergeManifestsOp(
            vertex_equivalences=[VertexEquivalence(left="A", right="B", into="Person")]
        ),
        bump_version=False,
    )
    schema = merged.graph_schema
    assert schema is not None
    person = next(
        v for v in schema.core_schema.vertex_config.vertices if v.name == "Person"
    )
    names = [f.name for f in person.properties]
    assert names.count("email") == 1
    assert names.count("id") == 1


def test_disagreeing_into_on_shared_node_raises() -> None:
    """Overlapping equivalences with different into must not last-write-wins."""
    left = _manifest(
        name="l",
        vertices=[
            Vertex(name="CA1", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="CA2", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[],
        resources=[
            {"name": "r_a1", "pipeline": [{"vertex": "CA1"}]},
            {"name": "r_a2", "pipeline": [{"vertex": "CA2"}]},
        ],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(name="CB1", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="CB2", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[],
        resources=[
            {"name": "r_b1", "pipeline": [{"vertex": "CB1"}]},
            {"name": "r_b2", "pipeline": [{"vertex": "CB2"}]},
        ],
    )
    with pytest.raises(MergeNamingError) as excinfo:
        merge_manifests(
            left,
            right,
            MergeManifestsOp(
                vertex_equivalences=[
                    VertexEquivalence(left="CA1", right="CB1", into="X"),
                    VertexEquivalence(left="CA1", right="CB2", into="X"),
                    VertexEquivalence(left="CA2", right="CB1", into="Y"),
                ]
            ),
        )
    kinds = {f.kind for f in excinfo.value.findings}
    assert "cluster-overlap" in kinds
    assert "disagreement" in kinds  # the linked group is named both X and Y


def test_a_derived_identity_applies_inside_compose() -> None:
    from graflo.architecture.evolution import DerivationSpec, DerivedKey

    left = _manifest(
        name="l",
        vertices=[
            Vertex(
                name="Company",
                properties=[
                    Property(name="company_id", type=PropertyType.STRING),
                    Property(name="shared_raw", type=PropertyType.STRING),
                ],
                identity=["company_id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_a", "pipeline": [{"vertex": "Company"}]}],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(
                name="Org",
                properties=[
                    Property(name="org_id", type=PropertyType.STRING),
                    Property(name="shared_raw", type=PropertyType.STRING),
                ],
                identity=["org_id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_b", "pipeline": [{"vertex": "Org"}]}],
    )
    identity = [
        DerivedKey(
            name="match_key",
            sources={
                "r_a": DerivationSpec(input=["shared_raw"]),
                "r_b": DerivationSpec(input=["shared_raw"]),
            },
        ),
    ]
    merged = merge_manifests(
        left,
        right,
        MergeManifestsOp(
            vertex_equivalences=[
                VertexEquivalence(
                    left="Company",
                    right="Org",
                    into="Company",
                    **split_identity(identity),
                    fallback="own_key",
                    key_spaces={"left": {"Company": "a"}, "right": {"Org": "b"}},
                )
            ],
        ),
        bump_version=False,
    )
    assert merged.graph_schema is not None
    vc = merged.graph_schema.core_schema.vertex_config
    props = set(vc.property_names("Company"))
    assert {"match_key", "a__company_id", "b__org_id"} <= props
    assert "local_key" not in props
    assert vc.identity_properties("Company") == ["id"]
    # Each member's own key, demoted beside the funnel, named by its key
    # space: the `key_spaces` name (``a``, ``b``), not the origin (``l``, ``r``).
    assert {s.name for s in vc.secondary_identities("Company")} == {"a", "b"}


def test_an_equivalence_in_the_wrong_convention_says_what_to_use() -> None:
    """The likeliest authoring mistake gets a way out, not a dead end."""
    with pytest.raises(ValueError, match="denotes the same concept"):
        merge_manifests(
            _named("OrderLine"),
            _named("order_line"),
            MergeManifestsOp(
                vertex_equivalences=[
                    VertexEquivalence(
                        left="order_line", right="order_line", into="order_line"
                    )
                ]
            ),
        )


def test_nary_cluster_composes_schema_and_ingestion() -> None:
    """The example-19 shape: {Company, Shop} ~ {Org, Branch} -> Company."""
    left = _manifest(
        name="l",
        vertices=[
            Vertex(
                name="Company",
                properties=[
                    Property(name="company_id", type=PropertyType.STRING),
                    Property(name="shared"),
                ],
                identity=["company_id"],
            ),
            Vertex(
                name="Shop",
                properties=[
                    Property(name="shop_id", type=PropertyType.STRING),
                    Property(name="shared"),
                ],
                identity=["shop_id"],
            ),
        ],
        edges=[],
        resources=[
            {"name": "r_company", "pipeline": [{"vertex": "Company"}]},
            {"name": "r_shop", "pipeline": [{"vertex": "Shop"}]},
        ],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(
                name="Org",
                properties=[
                    Property(name="org_id", type=PropertyType.STRING),
                    Property(name="shared"),
                ],
                identity=["org_id"],
            ),
            Vertex(
                name="Branch",
                properties=[
                    Property(name="branch_id", type=PropertyType.STRING),
                    Property(name="shared"),
                ],
                identity=["branch_id"],
            ),
        ],
        edges=[],
        resources=[
            {"name": "r_org", "pipeline": [{"vertex": "Org"}]},
            {"name": "r_branch", "pipeline": [{"vertex": "Branch"}]},
        ],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left=["Company", "Shop"],
                right=["Org", "Branch"],
                into="Company",
                # Each member keys on the key it carries: no field is common to
                # all four, so a single natural key would drop three of them.
                identity=["company_id", "shop_id", "org_id", "branch_id"],
            )
        ],
    )
    out = merge_manifests(left, right, op, bump_version=False)
    schema = out.graph_schema
    assert schema is not None
    assert schema.core_schema.vertex_config.vertex_set == {"Company"}
    company = next(
        v for v in schema.core_schema.vertex_config.vertices if v.name == "Company"
    )
    assert company.identity == ["id"]
    assert company.identity_funnel is not None
    assert [b.properties for b in company.identity_funnel.branches] == [
        ["company_id"],
        ["shop_id"],
        ["org_id"],
        ["branch_id"],
    ]
    assert {f.name for f in company.properties} == {
        "company_id",
        "shop_id",
        "org_id",
        "branch_id",
        "shared",
        "id",
    }
    # Every member's own key stays addressable beside the synthetic primary,
    # unprefixed (each is a branch), named by its origin and its fields since
    # each origin contributes two.
    assert {(s.name, tuple(s.properties)) for s in company.secondary_identities} == {
        ("l__company_id", ("company_id",)),
        ("l__shop_id", ("shop_id",)),
        ("r__org_id", ("org_id",)),
        ("r__branch_id", ("branch_id",)),
    }
    assert out.ingestion_model is not None
    assert {r.name for r in out.ingestion_model.resources} == {
        "r_company",
        "r_shop",
        "r_org",
        "r_branch",
    }


def test_per_member_property_equivalence_maps() -> None:
    """E1 regression: two members on one side need different old-field maps."""
    left = _manifest(
        name="l",
        vertices=[
            Vertex(
                name="Company",
                properties=[Property(name="company_key")],
                identity=["company_key"],
            ),
            Vertex(
                name="Shop",
                properties=[Property(name="shop_key")],
                identity=["shop_key"],
            ),
        ],
        edges=[],
        resources=[
            {"name": "r_company", "pipeline": [{"vertex": "Company"}]},
            {"name": "r_shop", "pipeline": [{"vertex": "Shop"}]},
        ],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(
                name="Org", properties=[Property(name="org_key")], identity=["org_key"]
            )
        ],
        edges=[],
        resources=[{"name": "r_org", "pipeline": [{"vertex": "Org"}]}],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left=["Company", "Shop"],
                right="Org",
                into="Company",
                properties=[
                    PropertyEquivalence(
                        left={"Company": "company_key", "Shop": "shop_key"},
                        right="org_key",
                        into="uid",
                    )
                ],
                identity=["uid"],
            )
        ],
    )
    out = merge_manifests(left, right, op, bump_version=False)
    company = next(
        v
        for v in out.graph_schema.core_schema.vertex_config.vertices  # type: ignore[union-attr]
        if v.name == "Company"
    )
    prop_names = {f.name for f in company.properties}
    assert "uid" in prop_names
    assert not {"company_key", "shop_key", "org_key"} & prop_names
    assert company.identity == ["uid"]


def test_relation_nary_collapse() -> None:
    left = _manifest(
        name="l",
        vertices=[
            Vertex(name="P", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="Q", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[
            Edge(source="P", target="Q", relation="signs"),
            Edge(source="P", target="Q", relation="owns"),
        ],
        resources=[
            {"name": "r_p", "pipeline": [{"vertex": "P"}]},
            {"name": "r_q", "pipeline": [{"vertex": "Q"}]},
        ],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(name="X", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="Y", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[Edge(source="X", target="Y", relation="has")],
        resources=[
            {"name": "r_x", "pipeline": [{"vertex": "X"}]},
            {"name": "r_y", "pipeline": [{"vertex": "Y"}]},
        ],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(left="P", right="X", into="P"),
            VertexEquivalence(left="Q", right="Y", into="Q"),
        ],
        relation_equivalences=[
            RelationEquivalence(left=["signs", "owns"], right="has", into="signs")
        ],
    )
    out = merge_manifests(left, right, op, bump_version=False)
    relations = {
        e.relation
        for e in out.graph_schema.core_schema.edge_config.edges  # type: ignore[union-attr]
        if e.relation is not None
    }
    assert relations == {"signs"}


def test_union_right_unions_relations_of_the_same_name() -> None:
    left = _manifest(
        name="l",
        vertices=[
            Vertex(name="A", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="B", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[Edge(source="A", target="B", relation="placedBy")],
        resources=[
            {"name": "r_a", "pipeline": [{"vertex": "A"}]},
            {"name": "r_b", "pipeline": [{"vertex": "B"}]},
        ],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(name="AR", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="BR", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[Edge(source="AR", target="BR", relation="placedBy")],
        resources=[
            {"name": "r_ar", "pipeline": [{"vertex": "AR"}]},
            {"name": "r_br", "pipeline": [{"vertex": "BR"}]},
        ],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(left="A", right="AR", into="A"),
            VertexEquivalence(left="B", right="BR", into="B"),
        ],
        name_conflict="union_right",
    )
    out = merge_manifests(left, right, op, bump_version=False)
    relations = {
        e.relation
        for e in out.graph_schema.core_schema.edge_config.edges  # type: ignore[union-attr]
        if e.relation is not None
    }
    assert relations == {"placedBy"}


def test_undeclared_identity_disagreement_raises() -> None:
    left = _manifest(
        name="l",
        vertices=[
            Vertex(
                name="Company",
                properties=[Property(name="company_id", type=PropertyType.STRING)],
                identity=["company_id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_l", "pipeline": [{"vertex": "Company"}]}],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(
                name="Org",
                properties=[Property(name="org_id", type=PropertyType.STRING)],
                identity=["org_id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_r", "pipeline": [{"vertex": "Org"}]}],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(left="Company", right="Org", into="Company")
        ]
    )
    with pytest.raises(MergeIdentityError, match="disagree"):
        merge_manifests(left, right, op, bump_version=False)


def test_property_branches_lower_to_one_funnel_in_declared_order() -> None:
    left = _manifest(
        name="l",
        vertices=[
            Vertex(
                name="Company",
                properties=[
                    Property(name="tax_id", type=PropertyType.STRING),
                    Property(name="company_id", type=PropertyType.STRING),
                ],
                identity=["company_id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_l", "pipeline": [{"vertex": "Company"}]}],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(
                name="Org",
                properties=[
                    Property(name="tax_id", type=PropertyType.STRING),
                    Property(name="org_id", type=PropertyType.STRING),
                ],
                identity=["org_id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_r", "pipeline": [{"vertex": "Org"}]}],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left="Company",
                right="Org",
                into="Company",
                identity=["tax_id", "company_id", "org_id"],
            )
        ]
    )
    out = merge_manifests(left, right, op, bump_version=False)
    company = next(
        v
        for v in out.graph_schema.core_schema.vertex_config.vertices  # type: ignore[union-attr]
        if v.name == "Company"
    )
    assert company.identity == ["id"]
    assert company.identity_funnel is not None
    assert [b.properties for b in company.identity_funnel.branches] == [
        ["tax_id"],
        ["company_id"],
        ["org_id"],
    ]
    # Each member's own key is demoted beside the funnel, unprefixed: a
    # property branch names it.
    assert {(s.name, tuple(s.properties)) for s in company.secondary_identities} == {
        ("l", ("company_id",)),
        ("r", ("org_id",)),
    }


def test_a_property_branch_no_member_declares_is_refused() -> None:
    """A branch no record can complete is a typo, not a fallback."""
    left = _manifest(
        name="l",
        vertices=[
            Vertex(
                name="Company",
                properties=[Property(name="company_id", type=PropertyType.STRING)],
                identity=["company_id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_l", "pipeline": [{"vertex": "Company"}]}],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(
                name="Org",
                properties=[Property(name="org_id", type=PropertyType.STRING)],
                identity=["org_id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_r", "pipeline": [{"vertex": "Org"}]}],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left="Company",
                right="Org",
                into="Company",
                identity=["tax_id", "company_id", "org_id"],
            )
        ]
    )
    with pytest.raises(MergeIdentityError, match="no member declares") as info:
        merge_manifests(left, right, op, bump_version=False)
    assert info.value.check == "identity-coverage"


def test_occupied_into_raises_through_compose() -> None:
    """E6 regression: a single source renaming onto an unrelated existing name."""
    left = _manifest(
        name="l",
        vertices=[
            Vertex(name="A", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="Person", properties=[Property(name="id")], identity=["id"]),
        ],
        edges=[],
        resources=[
            {"name": "r_a", "pipeline": [{"vertex": "A"}]},
            {"name": "r_person", "pipeline": [{"vertex": "Person"}]},
        ],
    )
    right = _manifest(
        name="r",
        vertices=[Vertex(name="B", properties=[Property(name="id")], identity=["id"])],
        edges=[],
        resources=[{"name": "r_b", "pipeline": [{"vertex": "B"}]}],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[VertexEquivalence(left="A", right="B", into="Person")]
    )
    with pytest.raises(MergeNamingError, match="nothing links") as excinfo:
        merge_manifests(left, right, op, bump_version=False)
    (finding,) = excinfo.value.findings
    assert finding.kind == "occupied-into"
    assert finding.repairs[0].renames == {
        "left": {"vertices": {"Person": "Person_left"}}
    }


def test_a_demoted_key_keeps_its_declared_field_order() -> None:
    """A demoted composite key is a compound index; its column order is the author's."""
    left = _manifest(
        name="l",
        vertices=[
            Vertex(
                name="Company",
                properties=[
                    Property(name="company_id", type=PropertyType.STRING),
                    Property(name="b"),
                    Property(name="a"),
                ],
                identity=["b", "a"],
            )
        ],
        edges=[],
        resources=[{"name": "r_company", "pipeline": [{"vertex": "Company"}]}],
    )
    right = _manifest(
        name="r",
        vertices=[
            Vertex(
                name="Org",
                properties=[
                    Property(name="company_id", type=PropertyType.STRING),
                    Property(name="org_id", type=PropertyType.STRING),
                ],
                identity=["org_id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_org", "pipeline": [{"vertex": "Org"}]}],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left="Company", right="Org", into="Company", identity=["company_id"]
            )
        ]
    )
    out = merge_manifests(left, right, op, bump_version=False)
    assert out.graph_schema is not None
    company = out.graph_schema.core_schema.vertex_config["Company"]
    assert {(s.name, tuple(s.properties)) for s in company.secondary_identities} == {
        ("l", ("l__b", "l__a")),
        ("r", ("r__org_id",)),
    }


def test_compose_deduplicates_a_vertex_index_declared_on_both_sides() -> None:
    from graflo.architecture.schema.database_features import DatabaseProfile

    def _side(name: str, vertex: str) -> GraphManifest:
        manifest = _manifest(
            name=name,
            vertices=[
                Vertex(
                    name=vertex,
                    properties=[Property(name="id"), Property(name="label")],
                    identity=["id"],
                )
            ],
            edges=[],
            resources=[{"name": f"r_{name}", "pipeline": [{"vertex": vertex}]}],
        )
        assert manifest.graph_schema is not None
        manifest.graph_schema.db_profile = DatabaseProfile(
            vertex_indexes={vertex: [{"properties": ["label"]}]}
        )
        return manifest

    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(left="Company", right="Org", into="Company")
        ]
    )
    out = merge_manifests(
        _side("l", "Company"), _side("r", "Org"), op, bump_version=False
    )
    assert out.graph_schema is not None
    assert [
        list(ix.properties)
        for ix in out.graph_schema.db_profile.vertex_indexes["Company"]
    ] == [["label"]]


def test_a_merge_chain_through_an_occupied_into_composes() -> None:
    """{X, X2}~{Y} -> Z and {Z}~{W} -> Q: Q is the old Z alone, Z is the merge alone."""

    def _v(name: str, key: str) -> Vertex:
        return Vertex(
            name=name,
            properties=[Property(name=key, type=PropertyType.STRING)],
            identity=[key],
        )

    left = _manifest(
        name="left",
        vertices=[_v("X", "x_id"), _v("X2", "x2_id"), _v("Z", "z_id")],
        edges=[],
        resources=[
            {
                "name": "r_left",
                "pipeline": [{"vertex": "X"}, {"vertex": "X2"}, {"vertex": "Z"}],
            }
        ],
    )
    right = _manifest(
        name="right",
        vertices=[_v("Y", "y_id"), _v("W", "w_id")],
        edges=[],
        resources=[{"name": "r_right", "pipeline": [{"vertex": "Y"}, {"vertex": "W"}]}],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left=["X", "X2"],
                right="Y",
                into="Z",
                identity=["x_id", "x2_id", "y_id"],
                accept=accept_of("observation-fusion"),
            ),
            VertexEquivalence(
                left="Z",
                right="W",
                into="Q",
                identity=["z_id", "w_id"],
                accept=accept_of("observation-fusion"),
            ),
        ],
    )
    out = merge_manifests(left, right, op, bump_version=False)
    assert out.graph_schema is not None
    vc = out.graph_schema.core_schema.vertex_config
    assert vc.vertex_set == {"Z", "Q"}
    # `id` is the funnel's synthetic key.
    assert set(vc.property_names("Q")) == {"z_id", "w_id", "id"}
    assert set(vc.property_names("Z")) == {"x_id", "x2_id", "y_id", "id"}


def test_role_separated_members_compose_without_the_fusion_flag() -> None:
    """{X, X2}~{Y} -> Z with X and X2 at one level under distinct roles.

    The two steps store in distinct accumulator slots, so nothing fuses and the
    merge needs only ``accept: [map-merge]``.
    """

    def _v(name: str, key: str) -> Vertex:
        return Vertex(
            name=name,
            properties=[Property(name=key, type=PropertyType.STRING)],
            identity=[key],
        )

    left = _manifest(
        name="left",
        vertices=[_v("X", "x_id"), _v("X2", "x2_id")],
        edges=[],
        resources=[
            {
                "name": "r_left",
                "pipeline": [
                    {"vertex": "X", "role": "x"},
                    {"vertex": "X2", "role": "x2"},
                ],
            }
        ],
    )
    right = _manifest(
        name="right",
        vertices=[_v("Y", "y_id")],
        edges=[],
        resources=[{"name": "r_right", "pipeline": [{"vertex": "Y"}]}],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(
                left=["X", "X2"],
                right="Y",
                into="Z",
                identity=["x_id", "x2_id", "y_id"],
            )
        ],
    )
    out = merge_manifests(left, right, op, bump_version=False)
    assert out.graph_schema is not None
    assert out.graph_schema.core_schema.vertex_config.vertex_set == {"Z"}
    steps = out.require_ingestion_model().resources[0].pipeline
    assert all(isinstance(s, VertexActorConfig) for s in steps)
    assert [(s.vertex, s.role) for s in steps if isinstance(s, VertexActorConfig)] == [
        ("Z", "x"),
        ("Z", "x2"),
    ]


def test_a_rename_chain_through_an_occupied_into_composes() -> None:
    """{X}~{Y} -> Z and {Z}~{W} -> Q, end to end: the map applies in one step."""

    def _v(name: str) -> Vertex:
        return Vertex(
            name=name,
            properties=[Property(name="id", type=PropertyType.STRING)],
            identity=["id"],
        )

    left = _manifest(
        name="left",
        vertices=[_v("X"), _v("Z")],
        edges=[Edge(source="X", target="Z", relation="knows")],
        resources=[{"name": "r_left", "pipeline": [{"vertex": "X"}, {"vertex": "Z"}]}],
    )
    right = _manifest(
        name="right",
        vertices=[_v("Y"), _v("W")],
        edges=[Edge(source="Y", target="W", relation="likes")],
        resources=[{"name": "r_right", "pipeline": [{"vertex": "Y"}, {"vertex": "W"}]}],
    )
    op = MergeManifestsOp(
        vertex_equivalences=[
            VertexEquivalence(left="X", right="Y", into="Z"),
            VertexEquivalence(left="Z", right="W", into="Q"),
        ],
        relation_equivalences=[
            RelationEquivalence(left="knows", right="likes", into="knows")
        ],
    )
    out = merge_manifests(left, right, op, bump_version=False)
    assert out.graph_schema is not None
    assert out.graph_schema.core_schema.vertex_config.vertex_set == {"Z", "Q"}
    assert {e.edge_id for e in out.graph_schema.core_schema.edge_config.edges} == {
        ("Z", "Q", "knows")
    }


def test_prefix_right_terminates_when_the_right_name_is_already_prefixed() -> None:
    """``_prefixed`` is idempotent, so re-prefixing cannot break a tie.

    Merging a manifest with itself is the ordinary way to hit this: every
    right-hand name collides, and any name already starting with ``r_``
    prefixes to itself. The pre-fix loop spun forever on it.
    """
    left = _manifest(
        name="a",
        vertices=[
            Vertex(name="r_A", properties=[Property(name="id")], identity=["id"])
        ],
        edges=[],
        resources=[{"name": "r_a", "pipeline": [{"vertex": "r_A"}]}],
    )
    out = merge_manifests(
        left,
        left,
        MergeManifestsOp(name_conflict="prefix_right"),
        bump_version=False,
    )
    assert out.graph_schema is not None
    assert out.graph_schema.core_schema.vertex_config.vertex_set == {"r_A", "r_A_2"}
    assert out.ingestion_model is not None
    assert {r.name for r in out.ingestion_model.resources} == {"r_a", "r_a_2"}


def _with_connector(connector: str, *, side: str) -> GraphManifest:
    """A side whose only collision with its twin is the connector *name*.

    Connectors are content-hashed with the name left out, so the two sides
    must differ in regex and resource for the registry to hold both.
    """
    vertex = f"A_{side}"
    resource = f"r_{side}"
    return _manifest(
        name=side,
        vertices=[
            Vertex(name=vertex, properties=[Property(name="id")], identity=["id"])
        ],
        edges=[],
        resources=[{"name": resource, "pipeline": [{"vertex": vertex}]}],
        bindings={
            "connectors": [
                FileConnector(
                    name=connector, regex=f"{side}.*", resource_name=resource
                ).to_dict(skip_defaults=False)
            ],
            "resource_connector": [{"resource": resource, "connector": connector}],
        },
    )


def test_prefix_right_terminates_on_a_connector_already_prefixed() -> None:
    """Connectors take the same ordinal disambiguation as resources.

    The connector path re-prefixed until free, and ``_prefixed`` is idempotent,
    so a right-hand connector already named ``r_…`` never became free.
    """
    out = merge_manifests(
        _with_connector("r_c", side="left"),
        _with_connector("r_c", side="right"),
        MergeManifestsOp(name_conflict="prefix_right"),
        bump_version=False,
    )
    assert out.bindings is not None
    assert {c.name for c in out.bindings.connectors} == {"r_c", "r_c_2"}
    assert {(rc.resource, rc.connector) for rc in out.bindings.resource_connector} == {
        ("r_left", "r_c"),
        ("r_right", "r_c_2"),
    }


def test_union_right_rejects_a_connector_collision() -> None:
    """A connector is an address, so ``union_right`` behaves as ``error`` for it."""
    with pytest.raises(ValueError, match="connector name collision"):
        merge_manifests(
            _with_connector("c", side="left"),
            _with_connector("c", side="right"),
            MergeManifestsOp(name_conflict="union_right"),
            bump_version=False,
        )


def _kit(side: str, connectors: list[dict]) -> GraphManifest:
    """A kit pushing source records, plus whatever *connectors* it fetches by."""
    vertex = f"A_{side}"
    return _manifest(
        name=side,
        vertices=[
            Vertex(name=vertex, properties=[Property(name="id")], identity=["id"])
        ],
        edges=[],
        resources=[{"name": f"{side}_records", "pipeline": [{"vertex": vertex}]}],
        bindings={
            "connectors": [{"name": "source_records", "kind": "push"}, *connectors],
            "resource_connector": [
                {"resource": f"{side}_records", "connector": "source_records"}
            ],
        },
    )


def test_two_kits_compose_their_push_connectors_by_declared_renames() -> None:
    op = MergeManifestsOp.model_validate(
        {
            "renames": {
                "left": {"connectors": {"source_records": "slack_source_records"}},
                "right": {"connectors": {"source_records": "jira_source_records"}},
            }
        }
    )

    out = merge_manifests(_kit("slack", []), _kit("jira", []), op, bump_version=False)

    assert out.bindings is not None
    assert {c.name for c in out.bindings.connectors} == {
        "slack_source_records",
        "jira_source_records",
    }
    assert {(rc.resource, rc.connector) for rc in out.bindings.resource_connector} == {
        ("slack_records", "slack_source_records"),
        ("jira_records", "jira_source_records"),
    }


def test_a_renamed_connector_takes_its_children_with_it() -> None:
    channels = {"name": "channels", "path": "/channels"}
    history = {
        "name": "history",
        "path": "/history",
        "params": {"channel": "{channel}"},
        "parent": {"connector": "channels", "fields": {"channel": "id"}},
    }
    op = MergeManifestsOp.model_validate(
        {
            "renames": {
                "left": {"connectors": {"source_records": "slack_source_records"}},
                "right": {
                    "connectors": {
                        "source_records": "jira_source_records",
                        "channels": "jira_channels",
                    }
                },
            }
        }
    )

    out = merge_manifests(
        _kit("slack", []), _kit("jira", [channels, history]), op, bump_version=False
    )

    assert out.bindings is not None
    (child,) = [c for c in out.bindings.connectors if c.name == "history"]
    parent = out.bindings.get_parent_connector(child)
    assert parent is not None and parent.name == "jira_channels"


def test_a_connector_prefixed_on_collision_takes_its_children_with_it() -> None:
    channels = {"name": "channels", "path": "/channels"}
    history = {
        "name": "history",
        "path": "/history",
        "params": {"channel": "{channel}"},
        "parent": {"connector": "channels", "fields": {"channel": "id"}},
    }
    op = MergeManifestsOp.model_validate(
        {
            "name_conflict": "prefix_right",
            "renames": {
                "left": {"connectors": {"source_records": "slack_source_records"}},
                "right": {"connectors": {"source_records": "jira_source_records"}},
            },
        }
    )

    out = merge_manifests(
        _kit("slack", [{**channels, "path": "/slack/channels"}]),
        _kit("jira", [channels, history]),
        op,
        bump_version=False,
    )

    assert out.bindings is not None
    (child,) = [c for c in out.bindings.connectors if c.name == "history"]
    parent = out.bindings.get_parent_connector(child)
    assert parent is not None and parent.name == "r_channels"


def test_a_rename_of_a_missing_connector_is_refused() -> None:
    op = MergeManifestsOp.model_validate(
        {"renames": {"right": {"connectors": {"nothing": "something"}}}}
    )

    with pytest.raises(ValueError, match="names no right connector"):
        merge_manifests(_kit("slack", []), _kit("jira", []), op, bump_version=False)


class TestComposedPropertyAttributes:
    """Attributes of a property that two sides both declare.

    Equivalence unions properties by exact name after alignment; these pin what
    that union does to the parts of a property that are not its name.
    """

    @staticmethod
    def _side(name: str, vertex: str, field: Property) -> GraphManifest:
        return _manifest(
            name=name,
            vertices=[
                Vertex(
                    name=vertex,
                    properties=[Property(name="id"), field],
                    identity=["id"],
                )
            ],
            edges=[],
            resources=[{"name": f"r_{name}", "pipeline": [{"vertex": vertex}]}],
        )

    @staticmethod
    def _op() -> MergeManifestsOp:
        return MergeManifestsOp(
            vertex_equivalences=[VertexEquivalence(left="A", right="B", into="C")]
        )

    def test_a_list_property_declared_on_both_sides_composes(self) -> None:
        tags = Property(
            name="tags", type=PropertyType.LIST, item_type=PropertyType.STRING
        )
        merged = merge_manifests(
            self._side("l", "A", tags),
            self._side("r", "B", tags.model_copy(deep=True)),
            self._op(),
            bump_version=False,
        )
        vertex = next(
            v
            for v in merged.graph_schema.core_schema.vertex_config.vertices
            if v.name == "C"
        )
        merged = next(f for f in vertex.properties if f.name == "tags")
        assert (merged.type, merged.item_type) == (
            PropertyType.LIST,
            PropertyType.STRING,
        )

    @pytest.mark.parametrize("grounded_side", ["left", "right"])
    def test_a_composed_property_keeps_its_grounding(self, grounded_side: str) -> None:
        grounded = Property(
            name="email",
            type=PropertyType.STRING,
            semantics=PropertySemantics(iri="https://schema.org/email", unit=None),
        )
        plain = Property(name="email", type=PropertyType.STRING)
        left_field, right_field = (
            (grounded, plain) if grounded_side == "left" else (plain, grounded)
        )
        merged = merge_manifests(
            self._side("l", "A", left_field),
            self._side("r", "B", right_field),
            self._op(),
            bump_version=False,
        )
        vertex = next(
            v
            for v in merged.graph_schema.core_schema.vertex_config.vertices
            if v.name == "C"
        )
        email = next(f for f in vertex.properties if f.name == "email")
        assert email.semantics is not None
        assert email.semantics.iri == "https://schema.org/email"

    def test_a_composed_vertex_keeps_its_class_grounding(self) -> None:
        def _side(name: str, vertex: str, synonym: str) -> GraphManifest:
            return _manifest(
                name=name,
                vertices=[
                    Vertex(
                        name=vertex,
                        properties=[Property(name="id")],
                        identity=["id"],
                        semantics=Semantics(
                            iri="https://schema.org/Person", synonyms=[synonym]
                        ),
                    )
                ],
                edges=[],
                resources=[{"name": f"r_{name}", "pipeline": [{"vertex": vertex}]}],
            )

        merged = merge_manifests(
            _side("l", "A", "person"),
            _side("r", "B", "human"),
            self._op(),
            bump_version=False,
        )
        vertex = next(
            v
            for v in merged.graph_schema.core_schema.vertex_config.vertices
            if v.name == "C"
        )
        assert vertex.semantics is not None
        assert vertex.semantics.iri == "https://schema.org/Person"
        assert vertex.semantics.synonyms == ["person", "human"]


class TestComposedProfileFold:
    """Physical-profile keys the fold used to take from the left without asking."""

    @staticmethod
    def _side(name: str, vertex: str, profile: DatabaseProfile) -> GraphManifest:
        schema = Schema(
            metadata=GraphMetadata(name=name, version="1.0.0"),
            core_schema=CoreSchema(
                vertex_config=VertexConfig(
                    vertices=[
                        Vertex(
                            name=vertex,
                            properties=[Property(name="id"), Property(name="email")],
                            identity=["id"],
                        )
                    ],
                    force_types={},
                ),
                edge_config=EdgeConfig(edges=[]),
            ),
            db_profile=profile,
        )
        m = GraphManifest.from_config(
            {
                "schema": schema.to_dict(skip_defaults=False),
                "ingestion_model": {
                    "resources": [
                        {"name": f"r_{name}", "pipeline": [{"vertex": vertex}]}
                    ],
                    "transforms": [],
                },
            }
        )
        m.finish_init()
        return m

    @staticmethod
    def _op() -> MergeManifestsOp:
        return MergeManifestsOp(
            vertex_equivalences=[VertexEquivalence(left="A", right="B", into="C")]
        )

    def test_a_declared_flavor_on_the_right_survives_an_undeclared_left(self) -> None:
        # An undeclared side defaults to Arango, and inheriting that default
        # would retarget every DDL emission at the backend nobody named.
        merged = merge_manifests(
            self._side("l", "A", DatabaseProfile()),
            self._side("r", "B", DatabaseProfile(db_flavor="neo4j")),
            self._op(),
            bump_version=False,
        )
        assert str(merged.graph_schema.db_profile.db_flavor) == "neo4j"

    def test_two_declared_flavors_refuse_to_compose(self) -> None:
        with pytest.raises(ValueError, match="conflicting db_flavor"):
            merge_manifests(
                self._side("l", "A", DatabaseProfile(db_flavor="neo4j")),
                self._side("r", "B", DatabaseProfile(db_flavor="tigergraph")),
                self._op(),
                bump_version=False,
            )

    def test_conflicting_target_namespaces_refuse_to_compose(self) -> None:
        with pytest.raises(ValueError, match="conflicting target_namespace"):
            merge_manifests(
                self._side("l", "A", DatabaseProfile(target_namespace="one")),
                self._side("r", "B", DatabaseProfile(target_namespace="two")),
                self._op(),
                bump_version=False,
            )

    def test_right_side_default_property_values_survive(self) -> None:
        merged = merge_manifests(
            self._side("l", "A", DatabaseProfile()),
            self._side(
                "r",
                "B",
                DatabaseProfile(
                    default_property_values=DefaultPropertyValues(
                        vertices={"B": {"email": "unknown"}}
                    )
                ),
            ),
            self._op(),
            bump_version=False,
        )
        defaults = merged.graph_schema.db_profile.default_property_values
        assert defaults is not None
        assert defaults.vertices.get("C", {}).get("email") == "unknown"

    def test_two_defaults_for_one_property_refuse_to_compose(self) -> None:
        with pytest.raises(ValueError, match="default_property_values"):
            merge_manifests(
                self._side(
                    "l",
                    "A",
                    DatabaseProfile(
                        default_property_values=DefaultPropertyValues(
                            vertices={"A": {"email": "unknown"}}
                        )
                    ),
                ),
                self._side(
                    "r",
                    "B",
                    DatabaseProfile(
                        default_property_values=DefaultPropertyValues(
                            vertices={"B": {"email": "n/a"}}
                        )
                    ),
                ),
                self._op(),
                bump_version=False,
            )

    def test_two_indexes_over_one_field_set_disagreeing_on_unique_refuse(self) -> None:
        # Keeping both is not an option: `add_vertex_index` collapses them on
        # the next resolution, so which survived would depend on ordering.
        with pytest.raises(ValueError, match="[Cc]onflicting index"):
            merge_manifests(
                self._side(
                    "l",
                    "A",
                    DatabaseProfile(
                        vertex_indexes={"A": [Index(properties=["email"], unique=True)]}
                    ),
                ),
                self._side(
                    "r",
                    "B",
                    DatabaseProfile(
                        vertex_indexes={
                            "B": [Index(properties=["email"], unique=False)]
                        }
                    ),
                ),
                self._op(),
                bump_version=False,
            )


def test_union_right_unions_the_right_model_rather_than_dropping_it() -> None:
    """A union by name merges the right model, so its properties survive."""
    right = _manifest(
        name="r",
        vertices=[
            Vertex(
                name="OrderLine",
                properties=[
                    Property(name="id", type=PropertyType.STRING),
                    Property(name="qty", type=PropertyType.INT),
                ],
                identity=["id"],
            )
        ],
        edges=[],
        resources=[{"name": "r_right", "pipeline": [{"vertex": "OrderLine"}]}],
    )
    merged = merge_manifests(
        _named("OrderLine"), right, MergeManifestsOp(name_conflict="union_right")
    )
    assert merged.graph_schema is not None
    vc = merged.graph_schema.core_schema.vertex_config
    assert vc.vertex_set == {"OrderLine"}
    assert "qty" in vc.property_names("OrderLine")


def test_union_right_synthesizes_a_cluster_for_a_shared_name() -> None:
    resolution = resolve_clusters(
        MergeManifestsOp(name_conflict="union_right"),
        left=_named("OrderLine"),
        right=_named("OrderLine"),
    )
    (cluster,) = resolution.index.vertices
    assert cluster.synthesized
    assert (cluster.left, cluster.right, cluster.into) == (
        ("OrderLine",),
        ("OrderLine",),
        "OrderLine",
    )


def test_an_exact_collision_under_error_carries_its_completion() -> None:
    with pytest.raises(MergeIncompleteError, match="vertex name collision") as excinfo:
        merge_manifests(
            _named("OrderLine"),
            _named("OrderLine", resource="r_other"),
            MergeManifestsOp(),
        )
    assert excinfo.value.completion.kind == "declare_equivalences"
    assert excinfo.value.completion.vertex_equivalences == (
        {"left": "OrderLine", "right": "OrderLine", "into": "OrderLine"},
    )
