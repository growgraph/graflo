import logging

from graflo.architecture.graph_types import ActionContext
from graflo.architecture.pipeline.runtime.actor import ActorInitContext, ActorWrapper
from graflo.architecture.schema.db_aware import WeightConfig
from graflo.architecture.schema.edge import EdgeConfig
from graflo.architecture.schema.vertex import Property, PropertyType
from graflo.plot.plotter import assemble_tree

logger = logging.getLogger(__name__)


def test_act_openalex(resource_openalex_authors, vc_openalex, sample_openalex_authors):
    ctx = ActionContext()
    anw = ActorWrapper(*resource_openalex_authors)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc_openalex,
            edge_config=EdgeConfig.from_dict(
                {"edges": [{"source": "author", "target": "institution"}]}
            ),
            transforms={},
        )
    )
    ctx = anw(ctx, doc=sample_openalex_authors)
    assert assemble_tree(anw).number_of_nodes() > 0
    acc = anw.assemble(ctx)
    edge = acc[("author", "institution", None)][0]
    assert edge[-1] == {
        "updated_date": "2023-06-08",
        "created_date": "2023-06-08",
    }


def test_kg_mention(resource_kg_menton_triple, vertex_config_kg_mention, mention_data):
    ctx = ActionContext()
    anw = ActorWrapper(*resource_kg_menton_triple)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vertex_config_kg_mention,
            edge_config=EdgeConfig.from_dict(
                {"edges": [{"source": "mention", "target": "mention"}]}
            ),
            transforms={},
        )
    )
    ctx = anw(ctx, doc=[mention_data])
    acc = anw.assemble(ctx)
    roles = {item[-1]["_role"] for item in acc[("mention", "mention", None)]}
    assert roles == {"relation", "target", "source"}


def test_weight_config_direct_strings():
    """Test WeightConfig.direct with string inputs (backward compatibility)."""
    wc = WeightConfig.model_validate({"direct": ["date", "weight", "confidence"]})
    assert len(wc.direct) == 3
    assert all(isinstance(f, Property) for f in wc.direct)
    assert wc.direct[0].name == "date"
    assert wc.direct[0].type is None
    assert wc.direct[1].name == "weight"
    assert wc.direct[2].name == "confidence"
    # Field objects behave like strings
    assert "date" in wc.direct
    assert wc.direct[0] == "date"
    assert wc.direct[0] != "weight"


def test_weight_config_direct_field_objects():
    """Test WeightConfig.direct with Field objects."""
    wc = WeightConfig(
        direct=[
            Property(name="date", type=PropertyType.DATETIME),
            Property(name="weight", type=PropertyType.FLOAT),
            Property(name="confidence", type=None),
        ]
    )
    assert len(wc.direct) == 3
    assert wc.direct[0].name == "date"
    assert wc.direct[0].type == PropertyType.DATETIME
    assert wc.direct[1].name == "weight"
    assert wc.direct[1].type == PropertyType.FLOAT
    assert wc.direct[2].name == "confidence"
    assert wc.direct[2].type is None
    # Field objects behave like strings
    assert "date" in wc.direct
    assert wc.direct[0] == "date"


def test_weight_config_direct_dicts():
    """Test WeightConfig.direct with dict inputs (from YAML/JSON)."""
    wc = WeightConfig.model_validate(
        {
            "direct": [
                {"name": "date", "type": "DATETIME"},
                {"name": "weight", "type": "FLOAT"},
                {"name": "confidence"},
            ]
        }
    )
    assert len(wc.direct) == 3
    assert wc.direct[0].name == "date"
    assert wc.direct[0].type == PropertyType.DATETIME
    assert wc.direct[1].name == "weight"
    assert wc.direct[1].type == PropertyType.FLOAT
    assert wc.direct[2].name == "confidence"
    assert wc.direct[2].type is None


def test_weight_config_direct_mixed():
    """Test WeightConfig.direct with mixed input types."""
    wc = WeightConfig.model_validate(
        {
            "direct": [
                "date",
                Property(name="weight", type=PropertyType.FLOAT),
                {"name": "confidence", "type": "FLOAT"},
            ]
        }
    )
    assert len(wc.direct) == 3
    assert all(isinstance(f, Property) for f in wc.direct)
    assert wc.direct[0].name == "date"
    assert wc.direct[0].type is None
    assert wc.direct[1].name == "weight"
    assert wc.direct[1].type == PropertyType.FLOAT
    assert wc.direct[2].name == "confidence"
    assert wc.direct[2].type == PropertyType.FLOAT


def test_weight_config_direct_names_property():
    """Test WeightConfig.direct_names property."""
    wc = WeightConfig.model_validate({"direct": ["date", "weight", "confidence"]})
    names = wc.direct_names
    assert names == ["date", "weight", "confidence"]
    assert isinstance(names, list)
    assert all(isinstance(n, str) for n in names)


def test_weight_config_direct_field_string_like_behavior():
    """Field objects in WeightConfig.direct support iteration and str-like use."""
    wc = WeightConfig.model_validate({"direct": ["date", "weight"]})

    # Test iteration (used in actor_util.py)
    field_names = [field for field in wc.direct]
    assert len(field_names) == 2
    assert all(isinstance(f, Property) for f in field_names)

    # Test membership (used in actor_util.py: `if field in u_.ctx`)
    ctx = {"date": "2023-01-01", "weight": 1.5}
    for field in wc.direct:
        assert field in ctx, f"Field {field} should be in ctx"
        assert ctx[str(field)] is not None

    # Test dict key usage (used in transform.py)
    result_dict = {}
    for field in wc.direct:
        result_dict[field] = f"value_{field.name}"
    assert wc.direct[0] in result_dict
    assert result_dict[wc.direct[0]] == "value_date"


def test_weight_config_direct_empty():
    """Test WeightConfig.direct with empty list."""
    wc = WeightConfig(direct=[])
    assert len(wc.direct) == 0
    assert wc.direct_names == []


def test_weight_config_direct_invalid_dict():
    """Test WeightConfig.direct with invalid dict (missing 'name' key)."""
    import pytest

    with pytest.raises(ValueError, match="Property dict must have 'name' key"):
        WeightConfig.model_validate({"direct": [{"type": "STRING"}]})


def test_weight_config_direct_invalid_type():
    """Test WeightConfig.direct with invalid type."""
    import pytest

    with pytest.raises(TypeError, match="Property must be str, Property, or dict"):
        WeightConfig(direct=[123])
