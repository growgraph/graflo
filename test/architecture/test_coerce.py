"""coerce_value: a raw value made to conform to its field's declared type."""

from __future__ import annotations

import uuid
from datetime import date, datetime

import pytest

from graflo.architecture.schema.coerce import CoercionError, coerce_value
from graflo.architecture.schema.semantics import PropertySemantics
from graflo.architecture.schema.vertex import Property


def _property(
    type_: str | None, *, item_type: str | None = None, unit: str | None = None
):
    return Property(
        name="f",
        type=type_,
        item_type=item_type,
        semantics=PropertySemantics(unit=unit) if unit else None,
    )


@pytest.mark.parametrize(
    ("type_", "raw", "expected"),
    [
        ("INT", 3, 3),
        ("INT", "42", 42),
        ("INT", " -7 ", -7),
        ("INT", 3.0, 3),
        ("INT", "1e3", 1000),
        ("UINT", "5", 5),
        ("FLOAT", "2.5", 2.5),
        ("DOUBLE", 4, 4.0),
        ("FLOAT", "-1.5e-3", -0.0015),
        ("BOOL", True, True),
        ("BOOL", "Yes", True),
        ("BOOL", "FALSE", False),
        ("BOOL", 0, False),
        ("STRING", "  Ann Lee ", "Ann Lee"),
        ("STRING", 12, "12"),
        ("DATETIME", "2024-03-01", "2024-03-01"),
        ("DATETIME", "2024-03-01 10:00", "2024-03-01T10:00"),
        ("DATETIME", "2024-03-01T10:00:05.5z", "2024-03-01T10:00:05.5Z"),
        ("DATETIME", "2024-03-01T10:00:05+02:00", "2024-03-01T10:00:05+02:00"),
        ("DATETIME", date(2024, 3, 1), "2024-03-01"),
        ("DATETIME", datetime(2024, 3, 1, 9, 30), "2024-03-01T09:30:00"),
    ],
)
def test_accepts(type_, raw, expected):
    assert coerce_value(raw, _property(type_)) == expected


@pytest.mark.parametrize("raw", ["2024", "2024-03"])
def test_a_partial_date_is_refused(raw):
    with pytest.raises(CoercionError):
        coerce_value(raw, _property("DATETIME"))


@pytest.mark.parametrize("raw", ["2010", "2010-03", "2010-03-15", " 2010-03 "])
def test_a_date_keeps_its_precision(raw):
    assert coerce_value(raw, _property("DATE")) == raw.strip()


def test_a_date_object_gives_its_day():
    assert coerce_value(date(2010, 3, 15), _property("DATE")) == "2010-03-15"


@pytest.mark.parametrize(
    "raw",
    [
        "March 2010",
        "2010-3",
        "2010-13",
        "2010-02-30",
        "2010-03-15T10:00",
        datetime(2010, 3, 15, 10, 0),
        2010,
    ],
)
def test_a_date_refuses_anything_else(raw):
    with pytest.raises(CoercionError):
        coerce_value(raw, _property("DATE"))


@pytest.mark.parametrize(
    ("type_", "raw"),
    [
        ("INT", True),
        ("INT", "1,000"),
        ("INT", 2.5),
        ("INT", "abc"),
        ("UINT", -1),
        ("UINT", "-3"),
        ("FLOAT", "nan"),
        ("FLOAT", float("inf")),
        ("FLOAT", False),
        ("FLOAT", "1_000"),
        ("BOOL", "maybe"),
        ("BOOL", 2),
        ("STRING", True),
        ("DATETIME", "March 2024"),
        ("DATETIME", "2024-13"),
        ("DATETIME", "2024-02-30"),
        ("DATETIME", 2024),
        ("UUID", "not-a-uuid"),
        ("INT", {"a": 1}),
        ("STRING", ["a"]),
    ],
)
def test_refuses_with_kind_type(type_, raw):
    with pytest.raises(CoercionError) as info:
        coerce_value(raw, _property(type_))
    assert info.value.kind == "type"
    assert info.value.field == "f"
    assert info.value.value == raw


@pytest.mark.parametrize("raw", [None, "", "   ", []])
def test_empty_values_are_refused(raw):
    with pytest.raises(CoercionError) as info:
        coerce_value(raw, _property("STRING"))
    assert info.value.kind == "empty"


def test_uuid_is_lower_cased():
    value = str(uuid.uuid4())
    assert coerce_value(value.upper(), _property("UUID")) == value


def test_untyped_field_passes_the_value_through():
    payload = {"nested": [1, 2]}
    assert coerce_value(payload, _property(None)) is payload


def test_list_coerces_each_item_and_wraps_a_scalar():
    field = _property("LIST", item_type="INT")
    assert coerce_value(["1", 2, 3.0], field) == [1, 2, 3]
    assert coerce_value("7", field) == [7]


def test_list_reports_the_failing_item_index():
    with pytest.raises(CoercionError) as info:
        coerce_value(["1", "x", "3"], _property("LIST", item_type="INT"))
    assert info.value.kind == "list_item"
    assert info.value.index == 1


@pytest.mark.parametrize(
    ("raw", "expected"), [("200 kV", 200.0), ("200kV", 200.0), ("-1.5 kV", -1.5)]
)
def test_declared_unit_is_stripped(raw, expected):
    assert coerce_value(raw, _property("FLOAT", unit="kV")) == expected


def test_declared_unit_is_stripped_from_list_items():
    field = _property("LIST", item_type="INT", unit="m")
    assert coerce_value(["3 m", "4"], field) == [3, 4]


@pytest.mark.parametrize(
    ("raw", "unit"), [("0.2 MV", "kV"), ("200 kv", "kV"), ("5 kg", None)]
)
def test_other_units_are_a_unit_mismatch(raw, unit):
    with pytest.raises(CoercionError) as info:
        coerce_value(raw, _property("FLOAT", unit=unit))
    assert info.value.kind == "unit_mismatch"


def test_unit_is_not_stripped_from_strings():
    assert coerce_value("200 kV", _property("STRING", unit="kV")) == "200 kV"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(["A2", "", None, " ", "A1"], ["A2", "A1"]), (["", None], [])],
)
def test_a_list_drops_a_null_or_blank_member(raw, expected):
    assert coerce_value(raw, _property("LIST", item_type="STRING")) == expected


def test_a_strict_list_refuses_a_null_or_blank_member():
    strict = Property(name="f", type="LIST", item_type="STRING", strict=True)
    assert coerce_value(["A2", "A1"], strict) == ["A2", "A1"]
    for raw in (["A2", "", "A1"], ["A2", None]):
        with pytest.raises(CoercionError) as caught:
            coerce_value(raw, strict)
        assert caught.value.kind == "list_item"


def test_strict_needs_a_list():
    with pytest.raises(ValueError, match="strict needs type LIST"):
        Property(name="f", type="STRING", strict=True)


@pytest.mark.parametrize(
    ("type_", "raw", "expected"),
    [
        ("INT", "9223372036854775807", 2**63 - 1),
        ("INT", "-9223372036854775808.0", -(2**63)),
        ("INT", "9.007199254740993e15", 2**53 + 1),
        ("UINT", "18446744073709551615", 2**64 - 1),
        ("UINT", "00000000000000000000007", 7),
    ],
)
def test_integer_text_is_read_exactly(type_, raw, expected):
    assert coerce_value(raw, _property(type_)) == expected


@pytest.mark.parametrize("type_", ["INT", "FLOAT", "DATE", "DATETIME"])
def test_only_ascii_digits_are_digits(type_):
    with pytest.raises(CoercionError):
        coerce_value("٣", _property(type_))


@pytest.mark.parametrize(
    ("type_", "raw"),
    [
        ("INT", 2**63),
        ("INT", "9223372036854775808"),
        ("INT", -(2**63) - 1),
        ("INT", 1e30),
        ("INT", "1e999999999"),
        ("UINT", 2**64),
        ("UINT", 10**5000),
        ("STRING", 10**5000),
    ],
    ids=range(8),
)
def test_an_integer_beyond_its_type_is_refused(type_, raw):
    with pytest.raises(CoercionError) as caught:
        coerce_value(raw, _property(type_))
    assert caught.value.kind == "type"


def test_an_integer_beyond_64_bits_is_a_string():
    assert coerce_value(2**70, _property("STRING")) == str(2**70)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(7, "7"), (7.0, "7"), (0.1, "0.1"), (1e16, "10000000000000000"), (1e21, "1e+21")],
)
def test_a_number_becomes_its_canonical_text(raw, expected):
    assert coerce_value(raw, _property("STRING")) == expected
