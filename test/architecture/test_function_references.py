"""A transform names its function by a built-in or a Python reference (GSTL §11.1)."""

from __future__ import annotations

from typing import Any

import pytest

from graflo.architecture.base import LIFT_RENAMED
from graflo.architecture.contract.ingestion.functions import (
    BUILTINS,
    resolve_function,
)
from graflo.architecture.contract.ingestion.steps.models import TransformCallConfig
from graflo.architecture.contract.ingestion.transform import ProtoTransform, Transform
from graflo.architecture.evolution.codec import ops_from_dicts, ops_to_dicts
from graflo.architecture.evolution.ops.branches import DerivationSpec
from graflo.util import transform as library


class TestResolve:
    def test_a_built_in_resolves_by_its_bare_name(self) -> None:
        assert resolve_function("split_keep_part") is BUILTINS["split_keep_part"]

    def test_a_python_reference_imports(self) -> None:
        assert resolve_function("python:builtins.int") is int

    @pytest.mark.parametrize(
        ("reference", "refusal"),
        [
            ("parse_date_yahoo", "is no built-in"),
            ("python:graflo.util.transform.normalized_key", "is the built-in"),
            ("python:int", "is written `python:<module>.<name>`"),
            ("python:no_such_module.f", "does not import"),
            ("python:graflo.util.transform.no_such_name", "does not import"),
            ("python:graflo.util.transform.NORMALIZERS", "is not callable"),
        ],
    )
    def test_a_reference_that_names_no_function_is_refused(
        self, reference: str, refusal: str
    ) -> None:
        with pytest.raises(ValueError, match=refusal):
            resolve_function(reference)

    def test_every_built_in_lives_in_the_library(self) -> None:
        assert all(
            getattr(library, name) is getattr(f, "__wrapped__", f)
            for name, f in BUILTINS.items()
        )

    @pytest.mark.parametrize(
        ("argument", "read"),
        [(7, "7"), (7.0, "7"), (1e16, "10000000000000000"), (True, "true")],
    )
    def test_a_built_in_reads_a_scalar_as_text(self, argument: Any, read: str) -> None:
        assert BUILTINS["camel_to_snake"](argument) == read

    @pytest.mark.parametrize("argument", [["a"], {"a": 1}, float("nan")])
    def test_a_built_in_fails_on_a_value_with_no_text(self, argument: Any) -> None:
        with pytest.raises((TypeError, ValueError)):
            BUILTINS["normalized_key"](argument)

    def test_coalesce_fields_takes_the_record_as_it_is(self) -> None:
        assert BUILTINS["coalesce_fields"]({"a": 7}, fields=["a"]) == 7


RETIRED: list[tuple[dict[str, Any], str]] = [
    ({"module": "graflo.util.transform", "foo": "split_keep_part"}, "split_keep_part"),
    (
        {"module": "graflo.util.transform", "foo": "parse_date_yahoo"},
        "python:graflo.util.transform.parse_date_yahoo",
    ),
    ({"module": "builtins", "foo": "int"}, "python:builtins.int"),
]


class TestRetiredSpelling:
    @pytest.mark.parametrize(("retired", "function"), RETIRED)
    def test_a_transform_names_the_function_to_write(
        self, retired: dict[str, Any], function: str
    ) -> None:
        with pytest.raises(ValueError, match=f"written `function: {function}`"):
            ProtoTransform.model_validate({"name": "t", **retired})

    @pytest.mark.parametrize(("retired", "function"), RETIRED)
    def test_a_call_names_the_function_to_write(
        self, retired: dict[str, Any], function: str
    ) -> None:
        with pytest.raises(ValueError, match=f"written `function: {function}`"):
            TransformCallConfig.model_validate({"input": ["x"], **retired})

    def test_a_derivation_names_the_function_to_write(self) -> None:
        with pytest.raises(ValueError, match="written `function: affix_gated_key`"):
            DerivationSpec.model_validate({"input": ["x"], "foo": "affix_gated_key"})

    @pytest.mark.parametrize(("retired", "function"), RETIRED)
    def test_a_rehash_reads_it_as_the_function(
        self, retired: dict[str, Any], function: str
    ) -> None:
        lifted = Transform.model_validate(
            {"input": ["x"], **retired}, context={LIFT_RENAMED: True}
        )
        assert lifted.function == function

    def test_a_rehash_reads_a_derivation_against_its_old_defaults(self) -> None:
        context = {LIFT_RENAMED: True}
        assert (
            DerivationSpec.model_validate(
                {"input": ["x"], "foo": "tagged_key"}, context=context
            ).function
            == "tagged_key"
        )
        assert (
            DerivationSpec.model_validate(
                {"input": ["x"], "module": "graflo.util.transform"}, context=context
            ).function
            == "normalized_key"
        )

    def test_a_rehash_refuses_both_spellings_at_once(self) -> None:
        with pytest.raises(ValueError, match="both written"):
            Transform.model_validate(
                {
                    "input": ["x"],
                    "module": "builtins",
                    "foo": "int",
                    "function": "python:builtins.int",
                },
                context={LIFT_RENAMED: True},
            )

    def test_a_recorded_op_is_lifted(self) -> None:
        recorded = {
            "op": "add_resource_transforms",
            "additions": {
                "intake": [
                    {
                        "call": {
                            "module": "graflo.util.transform",
                            "foo": "tagged_key",
                            "input": ["id"],
                            "params": {"tag": "a"},
                        }
                    }
                ]
            },
        }
        current = {
            "op": "add_resource_transforms",
            "additions": {
                "intake": [
                    {
                        "call": {
                            "function": "tagged_key",
                            "input": ["id"],
                            "params": {"tag": "a"},
                        }
                    }
                ]
            },
        }
        with pytest.raises(ValueError, match="written `function: tagged_key`"):
            ops_from_dicts([recorded])
        lifted = ops_from_dicts([recorded], {LIFT_RENAMED: True})
        assert ops_to_dicts(lifted) == ops_to_dicts(ops_from_dicts([current]))


def test_a_derivation_defaults_to_normalized_key() -> None:
    spec = DerivationSpec(input=["x"])
    assert spec.function == "normalized_key"
    assert "function" not in spec.to_dict(skip_defaults=True)


def test_a_transform_runs_the_function_it_names() -> None:
    t = Transform(
        function="split_keep_part", params={"keep": -1}, input=("id",), output=("k",)
    )
    assert t({"id": "a/b/c"}) == {"k": "c"}


def test_a_rehash_reaches_a_step_inside_a_recorded_resource() -> None:
    def resource(call: dict[str, Any]) -> dict[str, Any]:
        return {
            "op": "add_resources",
            "resources": [
                {
                    "name": "intake",
                    "pipeline": [
                        {"descend": {"key": "items", "pipeline": [{"call": call}]}}
                    ],
                }
            ],
        }

    recorded = resource({"module": "builtins", "foo": "str", "input": ["id"]})
    current = resource({"function": "python:builtins.str", "input": ["id"]})
    lifted = ops_from_dicts([recorded], {LIFT_RENAMED: True})
    assert ops_to_dicts(lifted) == ops_to_dicts(ops_from_dicts([current]))
