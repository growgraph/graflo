"""Schema-level tests for secondary identities on vertices."""

from __future__ import annotations

import pytest

from graflo.architecture.schema.database_features import DatabaseProfile
from graflo.architecture.schema.db_aware import VertexConfigDBAware
from graflo.architecture.schema.vertex import (
    SecondaryIdentity,
    Vertex,
    VertexConfig,
)
from graflo.onto import DBType


def _vertex(**overrides) -> Vertex:
    payload: dict = {
        "name": "VertexA",
        "properties": ["IdA", "isin", "org", "code"],
        "identity": ["IdA"],
    }
    payload.update(overrides)
    return Vertex.model_validate(payload)


class TestAuthoredShape:
    def test_mapping_form_keeps_name(self) -> None:
        vertex = _vertex(
            secondary_identities=[{"name": "by_isin", "properties": ["isin"]}]
        )
        assert vertex.secondary_identities[0].name == "by_isin"
        assert vertex.secondary_identities[0].properties == ["isin"]

    def test_an_unnamed_identity_is_auto_named(self) -> None:
        vertex = _vertex(
            secondary_identities=[
                {"properties": ["isin"]},
                {"properties": ["org", "code"]},
            ]
        )
        assert [e.properties for e in vertex.secondary_identities] == [
            ["isin"],
            ["org", "code"],
        ]
        assert vertex.secondary_identity_names == ["secondary_0", "secondary_1"]

    def test_named_and_unnamed_coexist(self) -> None:
        vertex = _vertex(
            secondary_identities=[
                {"name": "by_isin", "properties": ["isin"]},
                {"properties": ["org", "code"]},
            ]
        )
        assert vertex.secondary_identity_names == ["by_isin", "secondary_1"]

    @pytest.mark.parametrize("written", ["isin", ["org", "code"]])
    def test_a_bare_list_or_string_is_refused(self, written: object) -> None:
        with pytest.raises(ValueError, match=r"written \{properties: \[\.\.\.\]\}"):
            SecondaryIdentity.model_validate(written)

    def test_fields_are_deduped(self) -> None:
        vertex = _vertex(secondary_identities=[{"properties": ["org", "org", "code"]}])
        assert vertex.secondary_identities[0].properties == ["org", "code"]

    def test_empty_field_set_is_rejected(self) -> None:
        with pytest.raises(ValueError):
            _vertex(secondary_identities=[{"properties": []}])

    def test_default_is_empty(self) -> None:
        assert _vertex().secondary_identities == []


class TestValidation:
    def test_unknown_field_is_added_to_properties(self) -> None:
        """Mirrors identity: a declared key implies the property exists."""
        vertex = _vertex(
            properties=["IdA"], secondary_identities=[{"properties": ["isin"]}]
        )
        assert "isin" in vertex.property_names

    def test_list_typed_field_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="LIST-typed"):
            _vertex(
                properties=[
                    "IdA",
                    {"name": "tags", "type": "LIST", "item_type": "STRING"},
                ],
                secondary_identities=[{"properties": ["tags"]}],
            )

    def test_blank_vertex_is_rejected(self) -> None:
        """A blank vertex has no source-visible key to match on."""
        with pytest.raises(ValueError, match="blank"):
            Vertex.model_validate(
                {
                    "name": "B",
                    "properties": ["x"],
                    "blank": True,
                    "secondary_identities": [{"properties": ["x"]}],
                }
            )

    def test_duplicate_of_primary_identity_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="duplicates the primary identity"):
            _vertex(secondary_identities=[{"properties": ["IdA"]}])

    def test_duplicate_field_sets_are_rejected(self) -> None:
        with pytest.raises(ValueError, match="duplicate secondary identity"):
            _vertex(
                secondary_identities=[
                    {"properties": ["isin"]},
                    {"properties": ["isin"]},
                ]
            )

    def test_field_set_equality_ignores_order(self) -> None:
        with pytest.raises(ValueError, match="duplicate secondary identity"):
            _vertex(
                secondary_identities=[
                    {"properties": ["org", "code"]},
                    {"properties": ["code", "org"]},
                ]
            )

    def test_duplicate_names_are_rejected(self) -> None:
        with pytest.raises(ValueError, match="duplicate secondary identity name"):
            _vertex(
                secondary_identities=[
                    {"name": "dup", "properties": ["isin"]},
                    {"name": "dup", "properties": ["org"]},
                ]
            )

    @pytest.mark.parametrize("mode", ["assigned", "hash"])
    def test_allowed_for_assigned_and_hash_identity(self, mode: str) -> None:
        """UUID/digest primary key plus a business key is the canonical case."""
        payload: dict = {
            "name": "V",
            "properties": ["isin", {"name": "src", "type": "STRING"}],
            "secondary_identities": [{"properties": ["isin"]}],
        }
        if mode == "assigned":
            payload["assigned"] = True
        else:
            payload["hash_identity_properties"] = ["src"]
        vertex = Vertex.model_validate(payload)
        assert vertex.identity_mode == mode
        assert vertex.secondary_identities[0].properties == ["isin"]


class TestSelectorResolution:
    def test_resolve_by_name(self) -> None:
        config = VertexConfig(
            vertices=[
                _vertex(
                    secondary_identities=[{"name": "by_isin", "properties": ["isin"]}]
                )
            ]
        )
        assert config.match_properties("VertexA", "by_isin") == ["isin"]

    def test_resolve_by_explicit_field_list_any_order(self) -> None:
        config = VertexConfig(
            vertices=[_vertex(secondary_identities=[{"properties": ["org", "code"]}])]
        )
        assert config.match_properties("VertexA", ["code", "org"]) == ["org", "code"]

    def test_sugar_resolves_when_exactly_one_declared(self) -> None:
        config = VertexConfig(
            vertices=[_vertex(secondary_identities=[{"properties": ["isin"]}])]
        )
        assert config.match_properties("VertexA", "secondary") == ["isin"]

    def test_sugar_is_ambiguous_with_several_declared(self) -> None:
        config = VertexConfig(
            vertices=[
                _vertex(
                    secondary_identities=[
                        {"properties": ["isin"]},
                        {"properties": ["org", "code"]},
                    ]
                )
            ]
        )
        with pytest.raises(ValueError, match="no secondary identity matches"):
            config.match_properties("VertexA", "secondary")

    def test_unknown_selector_lists_what_is_declared(self) -> None:
        config = VertexConfig(
            vertices=[
                _vertex(
                    secondary_identities=[{"name": "by_isin", "properties": ["isin"]}]
                )
            ]
        )
        with pytest.raises(ValueError, match="by_isin"):
            config.match_properties("VertexA", "nope")

    @pytest.mark.parametrize("selector", [None, "identity"])
    def test_primary_is_the_default(self, selector) -> None:
        """Every existing edge step keeps matching on the primary identity."""
        config = VertexConfig(
            vertices=[_vertex(secondary_identities=[{"properties": ["isin"]}])]
        )
        assert config.match_properties("VertexA", selector) == ["IdA"]

    def test_db_aware_wrapper_resolves_the_same(self) -> None:
        config = VertexConfig(
            vertices=[
                _vertex(
                    secondary_identities=[{"name": "by_isin", "properties": ["isin"]}]
                )
            ]
        )
        db_aware = VertexConfigDBAware(config, DatabaseProfile(db_flavor=DBType.NEO4J))
        assert db_aware.match_properties("VertexA", "by_isin") == ["isin"]
        assert db_aware.match_properties("VertexA", None) == ["IdA"]
        assert db_aware.secondary_identities("VertexA")[0].properties == ["isin"]


class TestRoundTrip:
    def test_survives_model_dump_and_reload(self) -> None:
        vertex = _vertex(
            secondary_identities=[
                {"name": "by_isin", "properties": ["isin"]},
                {"properties": ["org", "code"]},
            ]
        )
        reloaded = Vertex.model_validate(vertex.model_dump())
        assert [e.properties for e in reloaded.secondary_identities] == [
            ["isin"],
            ["org", "code"],
        ]
        assert reloaded.secondary_identity_names == ["by_isin", "secondary_1"]
