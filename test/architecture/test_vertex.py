"""Tests for Vertex and Field classes with typed properties."""

import logging

import pytest

from graflo.architecture.schema import VertexConfigDBAware
from graflo.architecture.schema.database_features import DatabaseProfile
from graflo.architecture.schema.semantics import PropertySemantics
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    Vertex,
    VertexConfig,
)
from graflo.onto import DBType

logger = logging.getLogger(__name__)


def test_field_with_none_type():
    """Test Field creation with None type (default, for ArangoDB etc)."""
    field = Property(name="name")
    assert field.name == "name"
    assert field.type is None


def test_field_with_explicit_type():
    """Test Field creation with explicit scalar types."""
    for field_type in PropertyType:
        if field_type == PropertyType.LIST:
            field = Property(
                name="test", type=field_type, item_type=PropertyType.STRING
            )
            assert field.type == field_type.value
            assert field.item_type == PropertyType.STRING.value
            continue
        field = Property(name="test", type=field_type)
        assert field.name == "test"
        assert field.type == field_type.value

    # Test case insensitive
    field = Property(name="test", type=PropertyType.INT)
    assert field.type == "INT"

    field = Property(name="test", type=PropertyType.STRING)
    assert field.type == "STRING"


def test_field_type_validation():
    """Test that invalid property types raise errors."""
    with pytest.raises(ValueError, match="not allowed"):
        Property.from_dict({"name": "test", "type": "INVALID_TYPE"})

    with pytest.raises(ValueError, match="not allowed"):
        Property.from_dict({"name": "test", "type": "invalid"})


def test_field_string_behavior():
    """Test that Field objects behave like strings."""
    field = Property(name="test_field", type=PropertyType.INT)

    # String conversion
    assert str(field) == "test_field"

    # Equality with strings (Field compares to string)
    assert field == "test_field"
    # Note: reverse comparison ("string" == Field) doesn't work because
    # strings don't know about Field objects, but Field.__eq__ handles the comparison

    # Hashable for sets and dict keys
    field_set = {field, Property(name="other")}
    assert len(field_set) == 2

    # Can work as dict key (by hash)
    field_dict = {field: "value"}
    assert field_dict[field] == "value"

    # Note: reverse comparison doesn't work because strings don't implement
    # reverse comparison for Field objects


def test_vertex_with_string_fields_backward_compatible():
    """Test Vertex creation with list of strings (backward compatible)."""
    vertex = Vertex.model_validate(
        {"name": "user", "properties": ["id", "name", "email"]}
    )

    assert len(vertex.properties) == 3
    assert all(isinstance(f, Property) for f in vertex.properties)
    assert vertex.properties[0].name == "id"
    assert vertex.properties[0].type is None  # Defaults to None
    assert vertex.properties[1].name == "name"
    assert vertex.properties[2].name == "email"

    assert vertex.property_names == ["id", "name", "email"]

    # Fields work in sets
    fields_set = set(vertex.properties)
    assert len(fields_set) == 3


def test_vertex_with_field_objects():
    """Test Vertex creation with list of Field objects."""
    fields = [
        Property(name="id", type=PropertyType.INT),
        Property(name="name", type=PropertyType.STRING),
        Property(name="age", type=PropertyType.INT),
        Property(name="active", type=PropertyType.BOOL),
    ]
    vertex = Vertex(name="user", properties=fields)

    assert len(vertex.properties) == 4
    assert vertex.properties[0].name == "id"
    assert vertex.properties[0].type == PropertyType.INT
    assert vertex.properties[1].type == PropertyType.STRING
    assert vertex.properties[3].type == PropertyType.BOOL


def test_vertex_with_dict_fields():
    """Test Vertex creation with list of dicts (from YAML/JSON)."""
    fields = [
        {"name": "id", "type": "INT"},
        {"name": "name", "type": "STRING"},
        {"name": "email"},  # No type specified, defaults to None
    ]
    vertex = Vertex.model_validate({"name": "user", "properties": fields})

    assert len(vertex.properties) == 3
    assert vertex.properties[0].name == "id"
    assert vertex.properties[0].type == PropertyType.INT
    assert vertex.properties[1].type == PropertyType.STRING
    assert vertex.properties[2].name == "email"
    assert vertex.properties[2].type is None


def test_vertex_mixed_field_inputs():
    """Test Vertex creation with mixed property types."""
    fields = [
        "id",  # string
        Property(name="name", type=PropertyType.STRING),  # Field object
        {"name": "email", "type": "STRING"},  # dict
    ]
    vertex = Vertex.model_validate({"name": "user", "properties": fields})

    assert len(vertex.properties) == 3
    assert all(isinstance(f, Property) for f in vertex.properties)
    assert vertex.properties[0].name == "id"
    assert vertex.properties[0].type is None
    assert vertex.properties[1].name == "name"
    assert vertex.properties[1].type == PropertyType.STRING
    assert vertex.properties[2].name == "email"
    assert vertex.properties[2].type == PropertyType.STRING


def test_vertex_config_property_names():
    """Test VertexConfig.property_names() returns string names."""
    vertex = Vertex.model_validate(
        {"name": "user", "properties": ["id", "name", "email"]}
    )
    config = VertexConfig(vertices=[vertex], identity_from_all_properties=True)

    names = config.property_names("user")
    assert len(names) == 3
    assert all(isinstance(f, str) for f in names)
    assert set(names) == {"id", "name", "email"}
    assert names == ["id", "name", "email"]


def test_vertex_config_properties_with_objects():
    """Test VertexConfig.properties() returns Field objects; property_names() returns strings."""
    vertex = Vertex(
        name="user",
        properties=[
            Property(name="id", type=PropertyType.INT),
            Property(name="name", type=PropertyType.STRING),
        ],
    )
    config = VertexConfig(vertices=[vertex], identity_from_all_properties=True)

    props = config.properties("user")
    assert len(props) == 2
    assert all(isinstance(f, Property) for f in props)
    assert props[0].type == PropertyType.INT
    assert props[1].type == PropertyType.STRING

    assert config.property_names("user") == ["id", "name"]


def test_vertex_identity_defaults_to_fields():
    """Test that identity remains empty on Vertex when not specified."""
    vertex = Vertex(
        name="user",
        properties=[
            Property(name="id", type=PropertyType.INT),
            Property(name="email", type=PropertyType.STRING),
        ],
    )

    assert vertex.identity == []

    # Field objects should still be accessible
    assert len(vertex.properties) == 2
    assert vertex.properties[0].type == PropertyType.INT


def test_vertex_with_explicit_identity():
    """Test vertex with explicit identity properties."""
    vertex = Vertex.model_validate(
        {
            "name": "user",
            "properties": ["id", "name", "email"],
            "identity": ["id", "email"],
        }
    )

    assert vertex.identity == ["id", "email"]
    names = vertex.property_names
    assert "id" in names
    assert "name" in names
    assert "email" in names


def test_list_field_requires_item_type():
    with pytest.raises(ValueError, match="requires item_type"):
        Property(name="tags", type=PropertyType.LIST)


def test_list_field_rejects_non_scalar_item_type():
    with pytest.raises(ValueError, match="must be a scalar"):
        Property(name="tags", type=PropertyType.LIST, item_type=PropertyType.LIST)


def test_item_type_forbidden_on_non_list():
    with pytest.raises(ValueError, match="only allowed when type is LIST"):
        Property(name="name", type=PropertyType.STRING, item_type=PropertyType.STRING)


def test_list_field_round_trip():
    field = Property(name="tags", type=PropertyType.LIST, item_type=PropertyType.STRING)
    dumped = field.to_dict()
    assert dumped == {"name": "tags", "type": "LIST", "item_type": "STRING"}
    restored = Property.model_validate(dumped)
    assert restored.type == "LIST"
    assert restored.item_type == "STRING"


def test_vertex_list_property_round_trip():
    vertex = Vertex.model_validate(
        {
            "name": "user",
            "properties": [
                {"name": "id", "type": "STRING"},
                {"name": "tags", "type": "LIST", "item_type": "STRING"},
            ],
            "identity": ["id"],
        }
    )
    tags = next(f for f in vertex.properties if f.name == "tags")
    assert tags.type == "LIST"
    assert tags.item_type == "STRING"
    dumped = vertex.to_dict()
    restored = Vertex.model_validate(dumped)
    tags2 = next(f for f in restored.properties if f.name == "tags")
    assert tags2.type == "LIST"
    assert tags2.item_type == "STRING"


def test_list_field_cannot_be_identity():
    with pytest.raises(ValueError, match="cannot be used as identity"):
        Vertex.model_validate(
            {
                "name": "user",
                "properties": [
                    {"name": "tags", "type": "LIST", "item_type": "STRING"},
                ],
                "identity": ["tags"],
            }
        )


def test_invalid_field_type_in_dict():
    """Test that invalid property types in dict raise error."""
    with pytest.raises(ValueError, match="not allowed"):
        Vertex.model_validate(
            {
                "name": "user",
                "properties": [{"name": "test", "type": "INVALID"}],
            }
        )


def test_init(vertex_pub):
    """Original test: Test Vertex.from_dict() with existing fixture."""
    vc = Vertex.from_dict(vertex_pub)
    assert vc.identity == []
    # Fields are now Field objects, so check count
    assert len(vc.properties) == 4
    # Verify they're Field objects
    assert all(isinstance(f, Property) for f in vc.properties)


def test_get_properties_with_defaults_tigergraph():
    """DB-aware vertex properties default None types to STRING for TigerGraph."""
    # Create vertex with some fields that have None type
    vertex = Vertex.model_validate(
        {
            "name": "user",
            "properties": [
                Property(name="id", type=PropertyType.INT),
                Property(name="name"),
                Property(name="email", type=PropertyType.STRING),
                "address",
            ],
        }
    )

    config = VertexConfig(vertices=[vertex], identity_from_all_properties=True)
    db_cfg = VertexConfigDBAware(
        logical=config,
        database_features=DatabaseProfile(db_flavor=DBType.TIGERGRAPH),
    )
    props = db_cfg.properties("user")
    assert len(props) == 4
    assert props[0].name == "id"
    assert props[0].type == "INT"
    assert props[1].name == "name"
    assert props[1].type == "STRING"  # Default applied
    assert props[2].name == "email"
    assert props[2].type == "STRING"
    assert props[3].name == "address"
    assert props[3].type == "STRING"  # Default applied


def test_get_properties_with_defaults_other_db():
    """DB-aware vertex properties preserve None types for non-TigerGraph DBs."""
    vertex = Vertex(
        name="user",
        properties=[
            Property(name="id", type=PropertyType.INT),
            Property(name="name"),  # None type
        ],
    )

    config = VertexConfig(vertices=[vertex], identity_from_all_properties=True)
    db_cfg = VertexConfigDBAware(
        logical=config,
        database_features=DatabaseProfile(db_flavor=DBType.ARANGO),
    )
    props = db_cfg.properties("user")
    assert len(props) == 2
    assert props[0].type == "INT"
    assert props[1].name == "name"
    assert props[1].type is None  # Preserved

    db_cfg = VertexConfigDBAware(
        logical=config,
        database_features=DatabaseProfile(db_flavor=DBType.NEO4J),
    )
    props = db_cfg.properties("user")
    assert props[1].type is None  # Preserved


def test_get_properties_with_defaults_none():
    """Logical vertex properties are preserved by default."""
    vertex = Vertex(
        name="user",
        properties=[
            Property(name="id", type=PropertyType.INT),
            Property(name="name"),  # None type
        ],
    )

    props = vertex.get_properties()
    assert len(props) == 2
    assert props[0].type == "INT"
    assert props[1].type is None  # Preserved


def test_without_vertices_is_a_new_config_without_them():
    v1 = Vertex.from_dict({"name": "a", "properties": ["id"]})
    v2 = Vertex.from_dict({"name": "b", "properties": ["id"], "blank": True})
    v3 = Vertex.from_dict({"name": "c", "properties": ["id"]})
    config = VertexConfig(
        vertices=[v1, v2, v3],
        identity_from_all_properties=True,
    )
    kept = config.without_vertices({"b", "c"})
    assert kept.vertex_set == {"a"}
    assert kept.vertices[0].name == "a"
    assert kept.blank_vertices == []
    assert config.vertex_set == {"a", "b", "c"}


def test_vertex_config_identity_fallback_when_flag_enabled():
    """Compatibility flag enables identity fallback to all property names."""
    vertex = Vertex.model_validate({"name": "user", "properties": ["id", "name"]})
    config = VertexConfig(vertices=[vertex], identity_from_all_properties=True)
    assert config.identity_properties("user") == ["id", "name"]


def test_blank_vertex_defaults_to_id_identity():
    """Blank vertices still default to id identity when omitted."""
    blank = Vertex(name="placeholder", properties=[], blank=True)
    cfg = VertexConfig(vertices=[blank])
    assert cfg.identity_properties("placeholder") == ["id"]
    assert cfg.property_names("placeholder") == ["id"]


def test_vertex_properties_merge_duplicate_typed_and_untyped():
    """Duplicate fields merge by name and keep typed variant."""
    vertex = Vertex.model_validate(
        {
            "name": "user",
            "properties": [
                {"name": "id"},
                {"name": "id", "type": "INT"},
                {"name": "name"},
                {"name": "name"},
            ],
            "identity": ["id", "id"],
        }
    )
    assert vertex.property_names == ["id", "name"]
    assert vertex.identity == ["id"]
    assert vertex.properties[0].type == PropertyType.INT


def test_vertex_properties_conflicting_duplicate_types_raise():
    """Duplicate field names with different non-null types must fail."""
    with pytest.raises(ValueError, match="Conflicting property types"):
        Vertex.model_validate(
            {
                "name": "user",
                "properties": [
                    {"name": "id", "type": "INT"},
                    {"name": "id", "type": "STRING"},
                ],
                "identity": ["id"],
            }
        )


def test_resource_runtime_vertex_config_excludes_unreferenced_blank_vertices():
    """Blank vertices outside the resource pipeline are not in runtime config."""
    from graflo.architecture.contract.ingestion.resource import Resource
    from graflo.architecture.pipeline.runtime.resource import build_resource_runtime
    from graflo.architecture.schema.edge import EdgeConfig

    schema_vc = VertexConfig(
        vertices=[
            Vertex.model_validate(
                {"name": "ticker", "properties": ["cusip"], "identity": ["cusip"]}
            ),
            Vertex(name="publication", properties=[], blank=True),
        ]
    )
    config = Resource(
        name="ibes",
        pipeline=[{"vertex": "ticker"}],
    )
    resource = build_resource_runtime(
        config,
        vertex_config=schema_vc,
        edge_config=EdgeConfig(),
        transforms={},
    )
    assert resource.vertex_config.vertex_set == {"ticker"}
    assert resource.vertex_config.blank_vertices == []


class TestDuplicatePropertyMerge:
    """One property declared twice on one vertex: what fuses and what refuses.

    ``union_property_lists`` is the single policy behind both this validator and
    the merge kernel, so these cases pin the behavior every merge inherits.
    """

    def test_identical_list_properties_fuse_and_keep_item_type(self) -> None:
        vertex = Vertex(
            name="user",
            properties=[
                Property(name="id"),
                Property(name="tags", type="LIST", item_type="STRING"),
                Property(name="tags", type="LIST", item_type="STRING"),
            ],
            identity=["id"],
        )
        tags = [f for f in vertex.properties if f.name == "tags"]
        assert len(tags) == 1
        assert tags[0].item_type == PropertyType.STRING

    def test_conflicting_list_item_types_raise_naming_both(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            Vertex(
                name="user",
                properties=[
                    Property(name="id"),
                    Property(name="tags", type="LIST", item_type="STRING"),
                    Property(name="tags", type="LIST", item_type="INT"),
                ],
                identity=["id"],
            )
        message = str(excinfo.value)
        assert "LIST<STRING>" in message
        assert "LIST<INT>" in message
        assert "user" in message

    def test_untyped_duplicate_yields_the_whole_typed_pair(self) -> None:
        # The bug this guards: carrying `type` without the `item_type` that came
        # with it yields a LIST that cannot be constructed.
        vertex = Vertex(
            name="user",
            properties=[
                Property(name="id"),
                Property(name="tags"),
                Property(name="tags", type="LIST", item_type="STRING"),
            ],
            identity=["id"],
        )
        tags = next(f for f in vertex.properties if f.name == "tags")
        assert (tags.type, tags.item_type) == (PropertyType.LIST, PropertyType.STRING)

    @pytest.mark.parametrize("grounded_first", [True, False])
    @pytest.mark.parametrize("typed", [True, False])
    def test_grounding_survives_a_duplicate_declaration(
        self, grounded_first: bool, typed: bool
    ) -> None:
        # Parametrised over both axes because the loss was order-dependent
        # *within* a branch, and which branch ran depended on typedness.
        field_type = "STRING" if typed else None
        grounded = Property(
            name="email",
            type=field_type,
            semantics=PropertySemantics(iri="https://schema.org/email", unit=None),
        )
        plain = Property(name="email", type=field_type)
        pair = [grounded, plain] if grounded_first else [plain, grounded]
        vertex = Vertex(
            name="user", properties=[Property(name="id"), *pair], identity=["id"]
        )
        email = next(f for f in vertex.properties if f.name == "email")
        assert email.semantics is not None
        assert email.semantics.iri == "https://schema.org/email"

    def test_conflicting_units_refuse_the_declaration(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            Vertex(
                name="reading",
                properties=[
                    Property(name="id"),
                    Property(name="speed", semantics=PropertySemantics(unit="m/s")),
                    Property(name="speed", semantics=PropertySemantics(unit="km/h")),
                ],
                identity=["id"],
            )
        message = str(excinfo.value)
        assert "units" in message
        assert "'m/s'" in message and "'km/h'" in message

    def test_every_conflicting_property_is_named_in_one_error(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            Vertex(
                name="user",
                properties=[
                    Property(name="id"),
                    Property(name="age", type="INT"),
                    Property(name="age", type="STRING"),
                    Property(name="tags", type="LIST", item_type="STRING"),
                    Property(name="tags", type="LIST", item_type="INT"),
                ],
                identity=["id"],
            )
        message = str(excinfo.value)
        assert "property 'age'" in message
        assert "property 'tags'" in message

    def test_both_descriptions_survive(self) -> None:
        vertex = Vertex(
            name="user",
            properties=[
                Property(name="id"),
                Property(name="email", description="Work address."),
                Property(name="email", description="Login handle."),
            ],
            identity=["id"],
        )
        email = next(f for f in vertex.properties if f.name == "email")
        assert email.description == "Work address.\n\nLogin handle."
