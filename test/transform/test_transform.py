import logging
from typing import Any

import pytest

from graflo.architecture.contract.ingestion.transform import (
    DressConfig,
    KeySelectionConfig,
    ProtoTransform,
    Transform,
)
from graflo.util.transform import (
    affix_gated_key,
    camel_to_snake,
    gated_normalized_key,
    normalized_key,
    parse_multi_item,
    remove_prefix,
    remove_suffix,
    snake_to_camel,
    tagged_key,
)

logger = logging.getLogger(__name__)


def _transform_from_config(config: dict[str, Any]) -> Transform:
    """Build ``Transform`` from manifest-style dict (coerces str/list ``input``/``output``)."""
    return Transform.model_validate(config)


@pytest.fixture
def quoted_multi_item():
    return """['id:206158957580, name:Author A'
 'id:360777873683, name:Author B'
 "id:489626818966, name:Author C"]"""


def test_to_int():
    kwargs = {
        "module": "builtins",
        "foo": "int",
        "input": "x",
        "output": "y",
    }
    t = _transform_from_config(kwargs)
    assert t("12345") == {"y": 12345}


def test_round():
    kwargs = {
        "module": "builtins",
        "foo": "round",
        "input": "x",
        "output": "y",
        "params": {"ndigits": 3},
    }
    t = _transform_from_config(kwargs)
    r = t(0.1234)
    assert r == {"y": 0.123}


def test_map():
    kwargs = {"rename": {"x": "y"}}
    t = _transform_from_config(kwargs)
    r = t(0.1234)
    assert r["y"] == 0.1234


def test_map_doc():
    kwargs = {"rename": {"x": "y"}}
    t = _transform_from_config(kwargs)
    r = t({"x": 0.1234})
    assert r["y"] == 0.1234


def test_map_doc_partial_missing_key():
    t = Transform(rename={"x": "y", "z": "w"})
    r = t({"x": 1})
    assert r == {"y": 1}
    assert "w" not in r


def test_input_output():
    kwargs = {"input": ["x"], "output": ["y"]}
    t = _transform_from_config(kwargs)
    assert t(0.1)["y"] == 0.1


def test_functional_output_defaults_to_input_single():
    kwargs = {"module": "builtins", "foo": "int", "input": "value"}
    t = _transform_from_config(kwargs)
    assert t({"value": "7"}) == {"value": 7}


def test_mapping_output_defaults_to_input_list():
    kwargs = {"input": ["x", "z"]}
    t = _transform_from_config(kwargs)
    assert t({"x": 1, "z": 2}) == {"x": 1, "z": 2}


def test_parse_multi_item(quoted_multi_item):
    r = parse_multi_item(quoted_multi_item, mapper={"name": "full_name"}, direct=["id"])
    assert r["full_name"][0] == "Author C"
    assert r["id"][-1] == "360777873683"


def test_dress():
    kwargs = {
        "module": "builtins",
        "foo": "round",
        "input": ["Open"],
        "dress": {"key": "name", "value": "value"},
        "params": {"ndigits": 3},
    }
    t = _transform_from_config(kwargs)
    r = t({"Open": 0.1234})
    assert r == {"name": "Open", "value": 0.123}


def test_dress_complete():
    doc = {
        "Date": "2014-04-15",
        "Open": "17.899999618530273",
        "High": "17.920000076293945",
        "Low": "15.149999618530273",
        "Close": "15.350000381469727",
        "Volume": "3531700",
        "Dividends": "0",
        "Stock Splits": "0",
        "__ticker": "AAPL",
    }

    kwargs = {
        "module": "graflo.util.transform",
        "foo": "round_str",
        "input": ["Open"],
        "dress": {"key": "name", "value": "value"},
        "params": {"ndigits": 3},
    }
    t = _transform_from_config(kwargs)
    r = t(doc)
    assert r == {"name": "Open", "value": 17.9}


def test_dress_without_function_uses_input_value():
    kwargs = {
        "input": ["vol"],
        "dress": {"key": "type", "value": "value"},
    }
    t = _transform_from_config(kwargs)
    r = t({"vol": 0.123})
    assert r == {"type": "vol", "value": 0.123}


def test_dress_derives_output():
    """dress auto-derives output=(key, value) field names."""
    kwargs = {
        "module": "builtins",
        "foo": "int",
        "input": ["Volume"],
        "dress": {"key": "name", "value": "value"},
    }
    t = _transform_from_config(kwargs)
    assert t.output == ("name", "value")
    assert t.dress is not None
    assert t.dress.key == "name"
    assert t.dress.value == "value"


def test_proto_transform_dress_derives_output() -> None:
    pt = ProtoTransform(
        name="int_metric",
        module="builtins",
        foo="int",
        dress=DressConfig(key="name", value="value"),
    )
    assert pt.output == ("name", "value")
    assert pt.dress is not None


def test_proto_transform_vocabulary_may_define_target_keys() -> None:
    pt = ProtoTransform(
        name="snake_keys",
        module="graflo.util.transform",
        foo="camel_to_snake",
        target="keys",
    )
    assert pt.target == "keys"
    t = Transform(
        module=pt.module,
        foo=pt.foo,
        target=pt.target,
        keys=pt.keys,
    )
    assert t({"homeAddress": "London"}) == {"home_address": "London"}


def test_proto_transform_target_keys_rejects_dress() -> None:
    with pytest.raises(ValueError, match="not compatible with dress"):
        ProtoTransform(
            name="bad",
            module="builtins",
            foo="int",
            target="keys",
            dress=DressConfig(key="name", value="value"),
        )


def test_switch_legacy_rejected():
    kwargs = {
        "module": "builtins",
        "foo": "round",
        "switch": {"Open": ["name", "value"]},
        "params": {"ndigits": 3},
    }
    with pytest.raises(ValueError, match="Legacy `switch` is no longer supported"):
        _transform_from_config(kwargs)


def test_dress_list_legacy_rejected():
    kwargs = {
        "module": "builtins",
        "foo": "round",
        "input": ["Open"],
        "dress": ["name", "value"],
        "params": {"ndigits": 3},
    }
    with pytest.raises(ValueError, match="List-style `dress` is no longer supported"):
        _transform_from_config(kwargs)


def test_split_keep_part():
    doc = {"id": "https://openalex.org/A123"}

    kwargs = {
        "module": "graflo.util.transform",
        "foo": "split_keep_part",
        "fields": "id",
        "params": {"sep": "/", "keep": -1},
    }
    t = _transform_from_config(kwargs)
    r = t(doc)
    assert r == {"id": "A123"}


def test_split_keep_part_longer():
    doc = {"doi": "https://doi.org/10.1007/978-3-123"}

    kwargs = {
        "module": "graflo.util.transform",
        "foo": "split_keep_part",
        "fields": "doi",
        "params": {"sep": "/", "keep": [-2, -1]},
    }
    t = _transform_from_config(kwargs)
    r = t(doc)
    assert r["doi"] == "10.1007/978-3-123"


def test_strategy_each_applies_function_per_input_field():
    t = Transform(
        module="builtins",
        foo="int",
        input=("x", "y"),
        strategy="each",
    )
    r = t({"x": "1", "y": "2"})
    assert r == {"x": 1, "y": 2}


def test_strategy_all_passes_full_document():
    t = Transform(module="builtins", foo="dict", strategy="all")
    doc = {"first_name": "Ada", "home_address": "London"}
    r = t(doc)
    assert r == doc


def test_map_and_function_conflict():
    with pytest.raises(
        ValueError, match="map and functional transform cannot be used together"
    ):
        Transform(rename={"x": "y"}, module="builtins", foo="int", input=("x",))


def test_remove_prefix_and_suffix_helpers():
    assert remove_prefix("raw_id", "raw_") == "id"
    assert remove_prefix("id", "raw_") == "id"
    assert remove_suffix("name_raw", "_raw") == "name"
    assert remove_suffix("name", "_raw") == "name"


def test_camel_snake_helpers():
    assert camel_to_snake("homeAddress") == "home_address"
    assert camel_to_snake("HTTPServerID") == "http_server_id"
    assert snake_to_camel("home_address") == "homeAddress"
    assert snake_to_camel("home_address", upper_first=True) == "HomeAddress"


@pytest.mark.parametrize(
    ("raw", "camel", "pascal"),
    [
        ("home_address", "homeAddress", "HomeAddress"),
        ("homeAddress", "homeAddress", "HomeAddress"),
        ("HomeAddress", "homeAddress", "HomeAddress"),
        ("customerID", "customerID", "CustomerID"),
        ("already_camelCase", "alreadyCamelCase", "AlreadyCamelCase"),
        ("UPPER_SNAKE", "upperSnake", "UpperSnake"),
        ("user_ID", "userId", "UserId"),
        ("HTTPServer", "httpServer", "HTTPServer"),
        ("HTTP2Server", "http2Server", "HTTP2Server"),
        ("ID", "id", "ID"),
        ("IDs", "ids", "IDs"),
        ("URLs", "urls", "URLs"),
        ("userIDs", "userIDs", "UserIDs"),
        ("APIsByName", "apisByName", "APIsByName"),
        ("line_2_total", "line2Total", "Line2Total"),
        ("_private_key", "_privateKey", "_PrivateKey"),
        ("user__name", "userName", "UserName"),
        ("a_b", "aB", "AB"),
        ("id", "id", "Id"),
    ],
)
def test_snake_to_camel_keeps_existing_camel_case(raw, camel, pascal):
    assert snake_to_camel(raw) == camel
    assert snake_to_camel(raw, upper_first=True) == pascal


@pytest.mark.parametrize(
    "raw",
    [
        "home_address",
        "already_camelCase",
        "UPPER_SNAKE",
        "line_2_total",
        "_private_key",
        "user__name",
        "a_b_c",
        "a_b",
        "HTTP_server_ID",
        "URLs",
        "IDs_by_name",
        "2fa_code",
    ],
)
@pytest.mark.parametrize("upper_first", [False, True])
def test_snake_to_camel_is_idempotent(raw, upper_first):
    once = snake_to_camel(raw, upper_first=upper_first)
    assert snake_to_camel(once, upper_first=upper_first) == once


def test_target_keys_all_transforms_every_key():
    t = Transform(
        module="graflo.util.transform",
        foo="camel_to_snake",
        target="keys",
    )
    r = t({"homeAddress": "London", "zipCode": "NW1"})
    assert r == {"home_address": "London", "zip_code": "NW1"}


def test_target_keys_include_exclude_modes():
    include_t = Transform(
        module="graflo.util.transform",
        foo="remove_prefix",
        params={"prefix": "raw_"},
        target="keys",
        keys=KeySelectionConfig(mode="include", names=("raw_id",)),
    )
    assert include_t({"raw_id": "1", "raw_label": "A"}) == {"id": "1", "raw_label": "A"}

    exclude_t = Transform(
        module="graflo.util.transform",
        foo="remove_prefix",
        params={"prefix": "raw_"},
        target="keys",
        keys=KeySelectionConfig(mode="exclude", names=("raw_id",)),
    )
    assert exclude_t({"raw_id": "1", "raw_label": "A"}) == {"raw_id": "1", "label": "A"}


def test_target_keys_collision_raises():
    t = Transform(
        module="graflo.util.transform",
        foo="remove_prefix",
        params={"prefix": "raw_"},
        target="keys",
    )
    with pytest.raises(BaseException, match="collision"):
        t({"raw_id": "1", "id": "2"})


def test_target_keys_refuses_a_key_renamed_onto_another_input_key():
    # 'raw_raw_id' becomes 'raw_id', a key of the record that is itself renamed:
    # no two outputs collide, but the record's own 'raw_id' would be replaced.
    t = Transform(
        module="graflo.util.transform",
        foo="remove_prefix",
        params={"prefix": "raw_"},
        target="keys",
    )
    with pytest.raises(BaseException, match="collision"):
        t({"raw_id": "1", "raw_raw_id": "2"})


def test_target_keys_rejects_explicit_strategy():
    with pytest.raises(ValueError, match="implicit per-key execution"):
        Transform(
            module="graflo.util.transform",
            foo="camel_to_snake",
            target="keys",
            strategy="each",
        )


def test_input_groups_scalar_outputs():
    t = Transform(
        module="operator",
        foo="add",
        input_groups=(("x1", "y1"), ("x2", "y2")),
        output=("s1", "s2"),
    )
    r = t({"x1": "Ada ", "y1": "Lovelace", "x2": "Alan ", "y2": "Turing"})
    assert r == {"s1": "Ada Lovelace", "s2": "Alan Turing"}


def test_input_groups_output_groups():
    t = Transform(
        module="builtins",
        foo="divmod",
        input_groups=(("a", "b"), ("c", "d")),
        output_groups=(("q1", "r1"), ("q2", "r2")),
    )
    r = t({"a": 10, "b": 3, "c": 20, "d": 6})
    assert r == {"q1": 3, "r1": 1, "q2": 3, "r2": 2}


def test_input_groups_passthrough_when_output_omitted():
    t = Transform(
        module="builtins",
        foo="int",
        input_groups=(("age_parent",), ("age_child",)),
    )
    r = t({"age_parent": "40", "age_child": "10"})
    assert r == {"age_parent": 40, "age_child": 10}


def test_input_groups_rejects_strategy_each():
    with pytest.raises(ValueError, match="does not accept strategy"):
        Transform(
            module="builtins",
            foo="int",
            input_groups=(("value",),),
            strategy="each",
        )


def test_input_groups_rejects_output_and_output_groups_together():
    with pytest.raises(ValueError, match="Provide either output or output_groups"):
        Transform(
            module="builtins",
            foo="divmod",
            input_groups=(("a", "b"),),
            output=("scalar",),
            output_groups=(("q", "r"),),
        )


def test_input_groups_rejects_dress():
    with pytest.raises(
        ValueError,
        match="dress requires exactly one input field|not compatible with dress",
    ):
        Transform(
            module="builtins",
            foo="int",
            input_groups=(("value",),),
            dress=DressConfig(key="name", value="value"),
        )


def test_tagged_key_namespaces_and_strips():
    assert tagged_key(" f2 ", tag="a") == "a:f2"
    assert tagged_key(" f2 ", tag="a", sep="/") == "a/f2"


def test_tagged_key_empty_tag_is_the_neutral_element():
    assert tagged_key("f2", tag="") == "f2"
    assert tagged_key("f2", tag=None) == "f2"


def test_tagged_key_declines_on_missing_or_blank_value():
    assert tagged_key(None, tag="a") is None
    assert tagged_key("  ", tag="a") is None
    assert tagged_key("  ", tag=None) is None


def test_gated_normalized_key_gate_hit_normalizes():
    assert (
        gated_normalized_key(
            "abc_42", " ABC-Alpha ", prefix="abc_", strip_prefix="ABC-"
        )
        == "alpha"
    )


def test_gated_normalized_key_gate_miss_returns_none():
    assert gated_normalized_key("xx42", "ABC-Alpha", prefix="abc_") is None


def test_gated_normalized_key_none_inputs_return_none():
    assert gated_normalized_key(None, "ABC-Alpha", prefix="abc_") is None
    assert gated_normalized_key("abc_42", None, prefix="abc_") is None


def test_gated_normalized_key_empty_prefix_always_passes():
    assert gated_normalized_key("anything", "Alpha", prefix="") == "alpha"


def test_gated_normalized_key_prefix_defaults_to_always_passing():
    assert gated_normalized_key("anything", "Alpha") == "alpha"


def test_normalized_key_is_the_ungated_normal_form():
    assert normalized_key(" ABC-Alpha ", strip_prefix="ABC-") == "alpha"
    assert normalized_key(" ACME ") == gated_normalized_key("any", "Acme")
    assert normalized_key("Alpha", casefold=False) == "Alpha"


def test_normalized_key_declines_on_missing_or_blank_value():
    assert normalized_key(None) is None
    assert normalized_key("   ") is None


def test_gated_normalized_key_idempotent():
    once = gated_normalized_key(
        "abc_1", "ABC-Alpha", prefix="abc_", strip_prefix="ABC-"
    )
    assert once is not None
    twice = gated_normalized_key("abc_1", once, prefix="abc_", strip_prefix="ABC-")
    assert twice == once


def test_gated_normalized_key_no_casefold_keeps_case():
    assert (
        gated_normalized_key("abc_1", "Alpha", prefix="abc_", casefold=False) == "Alpha"
    )


def test_gated_normalized_key_empty_result_is_none():
    assert gated_normalized_key("abc_1", "  ", prefix="abc_") is None
    assert (
        gated_normalized_key("abc_1", "ABC-", prefix="abc_", strip_prefix="ABC-")
        is None
    )


def test_affix_gated_key_marked_value_is_stripped():
    assert affix_gated_key(" ABC-Alpha ", prefix="ABC-") == "alpha"


def test_affix_gated_key_suffix_marker_is_symmetric():
    assert affix_gated_key("Alpha-LEGACY", suffix="-LEGACY") == "alpha"
    assert affix_gated_key("Alpha", suffix="-LEGACY") is None


def test_affix_gated_key_both_affixes_bracket_the_key():
    assert affix_gated_key("ABC-Alpha-X", prefix="ABC-", suffix="-X") == "alpha"


def test_affix_gated_key_requires_both_affixes_when_given():
    """Half a marker is not a marker."""
    assert affix_gated_key("ABC-Alpha", prefix="ABC-", suffix="-X") is None
    assert affix_gated_key("Alpha-X", prefix="ABC-", suffix="-X") is None


def test_affix_gated_key_unmarked_value_returns_none():
    """The marker is the admission test, not a best-effort cleanup."""
    assert affix_gated_key("Alpha", prefix="ABC-") is None
    assert affix_gated_key("XYZ-Alpha", prefix="ABC-") is None


def test_affix_gated_key_marker_test_is_case_sensitive():
    """Casefolding applies to the surviving key, not to the marker test."""
    assert affix_gated_key("abc-Alpha", prefix="ABC-") is None


def test_affix_gated_key_none_and_empty_return_none():
    assert affix_gated_key(None, prefix="ABC-") is None
    assert affix_gated_key("", prefix="ABC-") is None
    assert affix_gated_key("   ", prefix="ABC-") is None


def test_affix_gated_key_bare_marker_is_none():
    assert affix_gated_key("ABC-", prefix="ABC-") is None
    assert affix_gated_key("ABC--X", prefix="ABC-", suffix="-X") is None


def test_affix_gated_key_overlapping_affixes_are_rejected():
    """Both ends "match" without bracketing: removing them would double-count."""
    assert affix_gated_key("ABCX", prefix="ABC", suffix="BCX") is None


def test_affix_gated_key_no_affixes_admit_everything():
    assert affix_gated_key("Alpha") == "alpha"
    assert affix_gated_key("Alpha", prefix="", suffix="") == "alpha"


def test_affix_gated_key_no_casefold_keeps_case():
    assert affix_gated_key("ABC-Alpha", prefix="ABC-", casefold=False) == "Alpha"


def test_affix_gated_key_custom_strip_chars():
    assert affix_gated_key("**ABC-Alpha**", prefix="ABC-", strip_chars="*") == "alpha"


def test_affix_gated_key_as_manifest_transform():
    """Registry-style usage: one input, the marker both selects and is removed."""
    t = Transform(
        module="graflo.util.transform",
        foo="affix_gated_key",
        input=("shared_raw",),
        output=("match_key",),
        params={"prefix": "ABC-"},
    )
    assert t({"shared_raw": "ABC-Alpha"}) == {"match_key": "alpha"}
    assert t({"shared_raw": "Alpha"}) == {"match_key": None}


def test_gated_normalized_key_as_manifest_transform():
    """Registry-style usage: two inputs -> one output, params carry the gate."""
    t = Transform(
        module="graflo.util.transform",
        foo="gated_normalized_key",
        input=("secondary_key", "shared_raw"),
        output=("match_key",),
        params={"prefix": "abc_", "strip_prefix": "ABC-"},
    )
    assert t({"secondary_key": "abc_7", "shared_raw": "ABC-Alpha"}) == {
        "match_key": "alpha"
    }
    assert t({"secondary_key": "zz7", "shared_raw": "ABC-Alpha"}) == {"match_key": None}


def test_tagged_key_namespaces_value():
    assert tagged_key("f2", tag="a") == "a:f2"
    assert tagged_key(" o1 ", tag="b") == "b:o1"


def test_tagged_key_none_and_empty_return_none():
    assert tagged_key(None, tag="a") is None
    assert tagged_key("", tag="a") is None
    assert tagged_key("   ", tag="a") is None


def test_tagged_key_custom_sep():
    assert tagged_key("f2", tag="a", sep="/") == "a/f2"


def test_tagged_key_non_string_value():
    assert tagged_key(42, tag="a") == "a:42"


def test_target_keys_rejects_input_groups():
    with pytest.raises(ValueError, match="does not accept input_groups"):
        Transform(
            module="graflo.util.transform",
            foo="camel_to_snake",
            target="keys",
            input_groups=(("raw_id",),),
        )
