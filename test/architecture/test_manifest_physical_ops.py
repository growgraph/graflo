"""Tests for the typing and physical-profile ops."""

import pytest

from graflo.architecture.contract import GraphManifest
from graflo.architecture.evolution import (
    AddEdgeIndexesOp,
    AddEdgePropertiesOp,
    AddVertexIndexesOp,
    AddVertexPropertiesOp,
    ChangePropertyTypesOp,
    RemoveEdgeIndexesOp,
    RemoveVertexIndexesOp,
    SetEdgeDirectedOp,
    apply_evolution,
    invert_op,
    invert_ops,
)
from graflo.architecture.evolution.hashing import manifest_hash


def _manifest(
    *,
    vertices: list[dict] | None = None,
    edges: list[dict] | None = None,
    db_profile: dict | None = None,
) -> GraphManifest:
    payload: dict = {
        "schema": {
            "metadata": {"name": "physical-demo", "version": "1.0.0"},
            "graph": {
                "vertex_config": {
                    "vertices": vertices
                    or [
                        {
                            "name": "party",
                            "properties": ["id", "name", "as_of"],
                            "identity": ["id"],
                        },
                        {"name": "asset", "properties": ["id"], "identity": ["id"]},
                    ]
                },
                "edge_config": {
                    "edges": edges
                    or [
                        {
                            "source": "party",
                            "target": "asset",
                            "relation": "holds",
                            "properties": ["qty", "since"],
                        }
                    ]
                },
            },
        }
    }
    if db_profile is not None:
        payload["schema"]["db_profile"] = db_profile
    return GraphManifest.model_validate(payload)


def _property(manifest: GraphManifest, vertex_name: str, field_name: str):
    assert manifest.graph_schema is not None
    for vertex in manifest.graph_schema.core_schema.vertex_config.vertices:
        if vertex.name == vertex_name:
            for field in vertex.properties:
                if field.name == field_name:
                    return field
    raise AssertionError(f"no field {vertex_name}.{field_name}")


class TestChangePropertyTypes:
    def test_sets_a_vertex_field_type(self):
        out = apply_evolution(
            _manifest(),
            [
                ChangePropertyTypesOp(
                    vertices={"party": {"as_of": {"type": "DATETIME"}}}
                )
            ],
        )

        assert _property(out, "party", "as_of").type == "DATETIME"

    def test_sets_a_list_type_with_item_type(self):
        out = apply_evolution(
            _manifest(),
            [
                ChangePropertyTypesOp(
                    vertices={
                        "party": {"name": {"type": "LIST", "item_type": "STRING"}}
                    }
                )
            ],
        )

        field = _property(out, "party", "name")
        assert field.type == "LIST"
        assert field.item_type == "STRING"

    def test_sets_an_edge_field_type(self):
        out = apply_evolution(
            _manifest(),
            [ChangePropertyTypesOp(edges={"holds": {"qty": {"type": "FLOAT"}}})],
        )

        assert out.graph_schema is not None
        edge = out.graph_schema.core_schema.edge_config.edges[0]
        qty = next(field for field in edge.properties if field.name == "qty")
        assert qty.type == "FLOAT"

    def test_list_without_item_type_is_rejected(self):
        with pytest.raises(ValueError, match="requires item_type"):
            ChangePropertyTypesOp(vertices={"party": {"name": {"type": "LIST"}}})

    def test_item_type_without_list_is_rejected(self):
        with pytest.raises(ValueError, match="only meaningful for a LIST"):
            ChangePropertyTypesOp(
                vertices={"party": {"name": {"type": "STRING", "item_type": "STRING"}}}
            )

    def test_identity_field_cannot_become_a_list(self):
        with pytest.raises(ValueError, match="participates in the identity"):
            apply_evolution(
                _manifest(),
                [
                    ChangePropertyTypesOp(
                        vertices={
                            "party": {"id": {"type": "LIST", "item_type": "STRING"}}
                        }
                    )
                ],
            )

    def test_undeclared_field_is_rejected(self):
        with pytest.raises(ValueError, match="does not declare"):
            apply_evolution(
                _manifest(),
                [
                    ChangePropertyTypesOp(
                        vertices={"party": {"ghost": {"type": "STRING"}}}
                    )
                ],
            )

    def test_a_relation_is_retyped_on_the_edges_that_carry_the_field(self):
        """One relation joining two endpoint pairs, only one carrying ``qty``."""
        edges = [
            {
                "source": "party",
                "target": "asset",
                "relation": "holds",
                "properties": ["qty"],
            },
            {"source": "party", "target": "party", "relation": "holds"},
        ]
        out = apply_evolution(
            _manifest(edges=edges),
            [ChangePropertyTypesOp(edges={"holds": {"qty": {"type": "FLOAT"}}})],
        )

        assert out.graph_schema is not None
        carrier, other = out.graph_schema.core_schema.edge_config.edges
        assert [(f.name, f.type) for f in carrier.properties] == [("qty", "FLOAT")]
        assert other.properties == []

    def test_a_field_no_edge_of_the_relation_declares_is_rejected(self):
        with pytest.raises(ValueError, match="does not declare"):
            apply_evolution(
                _manifest(),
                [ChangePropertyTypesOp(edges={"holds": {"ghost": {"type": "FLOAT"}}})],
            )

    def test_unknown_relation_is_rejected(self):
        with pytest.raises(ValueError, match="unknown relations"):
            apply_evolution(
                _manifest(),
                [ChangePropertyTypesOp(edges={"nope": {"qty": {"type": "FLOAT"}}})],
            )

    def test_backend_without_list_support_is_rejected(self):
        """NebulaGraph has no native list storage, so the op must fail here."""
        manifest = _manifest(db_profile={"db_flavor": "nebula"})

        with pytest.raises(ValueError):
            apply_evolution(
                manifest,
                [
                    ChangePropertyTypesOp(
                        vertices={
                            "party": {"name": {"type": "LIST", "item_type": "STRING"}}
                        }
                    )
                ],
            )

    def test_at_least_one_target_is_required(self):
        with pytest.raises(
            ValueError, match="at least one of vertices, edges or per_edge"
        ):
            ChangePropertyTypesOp()


class TestVertexIndexes:
    def test_adds_an_index(self):
        out = apply_evolution(
            _manifest(),
            [AddVertexIndexesOp(indexes={"party": [{"properties": ["name"]}]})],
        )

        assert out.graph_schema is not None
        indexes = out.graph_schema.db_profile.vertex_indexes.get("party", [])
        assert any(index.properties == ["name"] for index in indexes)

    def test_undeclared_field_is_rejected(self):
        with pytest.raises(ValueError, match="does not declare"):
            apply_evolution(
                _manifest(),
                [AddVertexIndexesOp(indexes={"party": [{"properties": ["ghost"]}]})],
            )

    def test_removes_an_authored_index(self):
        manifest = _manifest(
            db_profile={"vertex_indexes": {"party": [{"properties": ["name"]}]}}
        )

        out = apply_evolution(
            manifest, [RemoveVertexIndexesOp(indexes={"party": [["name"]]})]
        )

        assert out.graph_schema is not None
        indexes = out.graph_schema.db_profile.vertex_indexes.get("party", [])
        assert all(index.properties != ["name"] for index in indexes)

    def test_removing_the_last_index_drops_the_key_entirely(self):
        """An empty list and a missing key mean the same thing but hash differently.

        Leaving `{"party": []}` behind makes a replayed manifest compare unequal
        to an identically-authored one, which breaks revision verification.
        """
        manifest = _manifest(
            db_profile={"vertex_indexes": {"party": [{"properties": ["name"]}]}}
        )

        out = apply_evolution(
            manifest, [RemoveVertexIndexesOp(indexes={"party": [["name"]]})]
        )

        assert out.graph_schema is not None
        assert "party" not in out.graph_schema.db_profile.vertex_indexes

    def test_removing_a_missing_index_is_rejected(self):
        with pytest.raises(ValueError, match="has no index on"):
            apply_evolution(
                _manifest(), [RemoveVertexIndexesOp(indexes={"party": [["name"]]})]
            )

    def test_derived_secondary_identity_index_cannot_be_removed(self):
        """It would be re-registered by the next finish_init, so refuse up front."""
        manifest = _manifest(
            vertices=[
                {
                    "name": "party",
                    "properties": ["id", "name"],
                    "identity": ["id"],
                    "secondary_identities": [
                        {"name": "by_name", "properties": ["name"]}
                    ],
                },
                {"name": "asset", "properties": ["id"], "identity": ["id"]},
            ]
        )

        with pytest.raises(ValueError, match="derived from secondary_identities"):
            apply_evolution(
                manifest, [RemoveVertexIndexesOp(indexes={"party": [["name"]]})]
            )


HOLDS = {"source": "party", "target": "asset", "relation": "holds"}
SINCE = {"properties": ["since"]}


class TestEdgeIndexes:
    @staticmethod
    def _with_spec(indexes: list[dict] | None = None) -> GraphManifest:
        return _manifest(
            db_profile={
                "edge_specs": [
                    {
                        "source": "party",
                        "target": "asset",
                        "relation": "holds",
                        "indexes": indexes or [],
                    }
                ]
            }
        )

    def test_adds_an_index(self):
        out = apply_evolution(
            self._with_spec(),
            [
                AddEdgeIndexesOp(
                    edges=[
                        {
                            "source": "party",
                            "target": "asset",
                            "relation": "holds",
                            "indexes": [{"properties": ["since"]}],
                        }
                    ]
                )
            ],
        )

        assert out.graph_schema is not None
        spec = out.graph_schema.db_profile.edge_specs[0]
        assert any(index.properties == ["since"] for index in spec.indexes)

    def test_duplicate_index_is_rejected(self):
        with pytest.raises(ValueError, match="already indexes"):
            apply_evolution(
                self._with_spec([{"properties": ["since"]}]),
                [
                    AddEdgeIndexesOp(
                        edges=[
                            {
                                "source": "party",
                                "target": "asset",
                                "relation": "holds",
                                "indexes": [{"properties": ["since"]}],
                            }
                        ]
                    )
                ],
            )

    def test_removes_an_index(self):
        out = apply_evolution(
            self._with_spec([{"properties": ["since"]}, {"properties": ["qty"]}]),
            [
                RemoveEdgeIndexesOp(
                    edges=[
                        {
                            "source": "party",
                            "target": "asset",
                            "relation": "holds",
                            "properties": [["since"]],
                        }
                    ]
                )
            ],
        )

        assert out.graph_schema is not None
        spec = out.graph_schema.db_profile.edge_specs[0]
        assert all(index.properties != ["since"] for index in spec.indexes)
        assert [index.properties for index in spec.indexes] == [["qty"]]

    def test_the_first_index_creates_the_spec(self):
        out = apply_evolution(
            _manifest(), [AddEdgeIndexesOp(edges=[{**HOLDS, "indexes": [SINCE]}])]
        )

        assert out.graph_schema is not None
        (spec,) = out.graph_schema.db_profile.edge_specs
        assert spec.physical_key == ("party", "asset", "holds", None)
        assert [index.properties for index in spec.indexes] == [["since"]]

    def test_removing_the_last_index_drops_the_spec(self):
        out = apply_evolution(
            self._with_spec([SINCE]),
            [RemoveEdgeIndexesOp(edges=[{**HOLDS, "properties": [["since"]]}])],
        )

        assert out.graph_schema is not None
        assert out.graph_schema.db_profile.edge_specs == []
        assert manifest_hash(out) == manifest_hash(_manifest())

    def test_a_spec_that_carries_more_than_indexes_is_kept(self):
        manifest = _manifest(
            db_profile={
                "edge_specs": [{**HOLDS, "relation_name": "HOLDS", "indexes": [SINCE]}]
            }
        )
        out = apply_evolution(
            manifest,
            [RemoveEdgeIndexesOp(edges=[{**HOLDS, "properties": [["since"]]}])],
        )

        assert out.graph_schema is not None
        (spec,) = out.graph_schema.db_profile.edge_specs
        assert spec.relation_name == "HOLDS"
        assert spec.indexes == []

    def test_the_inverse_of_a_created_spec_removes_it_again(self):
        manifest = _manifest()
        op = AddEdgeIndexesOp(edges=[{**HOLDS, "indexes": [SINCE]}])
        (undo,), blockers = invert_ops([op], manifest=manifest)
        assert blockers == []

        out = apply_evolution(manifest, [op, undo], bump_version=False)

        assert manifest_hash(out) == manifest_hash(manifest)

    def test_no_inverse_is_offered_over_a_spec_with_nothing_in_it(self):
        """Removing the index would drop the spec the pre-state declared."""
        manifest = self._with_spec()
        op = AddEdgeIndexesOp(edges=[{**HOLDS, "indexes": [SINCE]}])

        assert invert_op(op, manifest=manifest) is None

    def test_unknown_edge_is_rejected(self):
        with pytest.raises(ValueError, match="unknown edge"):
            apply_evolution(
                self._with_spec(),
                [
                    AddEdgeIndexesOp(
                        edges=[
                            {
                                "source": "party",
                                "target": "asset",
                                "relation": "nope",
                                "indexes": [{"properties": ["since"]}],
                            }
                        ]
                    )
                ],
            )

    def test_removing_a_missing_index_is_rejected(self):
        with pytest.raises(ValueError, match="has no index on"):
            apply_evolution(
                self._with_spec(),
                [
                    RemoveEdgeIndexesOp(
                        edges=[
                            {
                                "source": "party",
                                "target": "asset",
                                "relation": "holds",
                                "properties": [["since"]],
                            }
                        ]
                    )
                ],
            )


class TestSetEdgeDirected:
    def test_flips_the_flag(self):
        out = apply_evolution(
            _manifest(),
            [
                SetEdgeDirectedOp(
                    edges=[{"source": "party", "target": "asset", "relation": "holds"}],
                    directed=False,
                )
            ],
        )

        assert out.graph_schema is not None
        assert out.graph_schema.core_schema.edge_config.edges[0].directed is False

    def test_unknown_edge_is_rejected(self):
        with pytest.raises(ValueError, match="unknown edges"):
            apply_evolution(
                _manifest(),
                [
                    SetEdgeDirectedOp(
                        edges=[
                            {"source": "party", "target": "asset", "relation": "nope"}
                        ],
                        directed=False,
                    )
                ],
            )


class TestAddPropertiesRedeclaration:
    """An addition naming a property the type already declares.

    Silently skipping it made a contradictory op a no-op with no diagnostic.
    Applying it instead is not an option: the inverse of ``add_*_properties`` is
    one op computed against the pre-state, so a retyping addition would leave
    revert unable to restore the old type -- corrupting revert rather than one
    apply.
    """

    @staticmethod
    def _typed_manifest() -> GraphManifest:
        return _manifest(
            vertices=[
                {
                    "name": "party",
                    "properties": ["id", {"name": "email", "type": "STRING"}],
                    "identity": ["id"],
                },
                {"name": "asset", "properties": ["id"], "identity": ["id"]},
            ]
        )

    def test_restating_an_existing_property_is_a_no_op(self):
        out = apply_evolution(
            self._typed_manifest(),
            [
                AddVertexPropertiesOp(
                    additions={"party": [{"name": "email", "type": "STRING"}]}
                )
            ],
            bump_version=False,
        )
        names = [f.name for f in _vertex(out, "party").properties]
        assert names.count("email") == 1

    def test_a_bare_name_over_a_typed_property_is_a_no_op(self):
        out = apply_evolution(
            self._typed_manifest(),
            [AddVertexPropertiesOp(additions={"party": ["email"]})],
            bump_version=False,
        )
        assert str(_property(out, "party", "email").type) == "STRING"

    def test_redeclaring_with_another_type_raises_and_names_the_remedy(self):
        with pytest.raises(ValueError) as excinfo:
            apply_evolution(
                self._typed_manifest(),
                [
                    AddVertexPropertiesOp(
                        additions={"party": [{"name": "email", "type": "INT"}]}
                    )
                ],
                bump_version=False,
            )
        message = str(excinfo.value)
        assert "already declares property 'email'" in message
        assert "change_property_types" in message

    def test_redeclaring_an_edge_property_with_another_type_raises(self):
        manifest = _manifest(
            edges=[
                {
                    "source": "party",
                    "target": "asset",
                    "relation": "holds",
                    "properties": [{"name": "qty", "type": "INT"}],
                }
            ]
        )
        with pytest.raises(ValueError, match="already declares property 'qty'"):
            apply_evolution(
                manifest,
                [
                    AddEdgePropertiesOp(
                        additions={"holds": [{"name": "qty", "type": "STRING"}]}
                    )
                ],
                bump_version=False,
            )


def _vertex(manifest: GraphManifest, name: str):
    assert manifest.graph_schema is not None
    for vertex in manifest.graph_schema.core_schema.vertex_config.vertices:
        if vertex.name == name:
            return vertex
    raise AssertionError(f"no vertex {name}")
