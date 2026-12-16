"""Base model for Graflo configuration classes with YAML support."""

from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from types import MappingProxyType
from typing import Any, ClassVar, Self

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    SerializationInfo,
    ValidationInfo,
    model_validator,
)
from suthing import yaml_dumper, yaml_loader

#: Serialization context key: a model dumped with ``context={NORMAL_FORM: True}``
#: writes its normal form (spec §5.4), every authoring shorthand expanded.
#: Content hashing dumps under it; written documents keep the shorthand.
NORMAL_FORM = "normal_form"


#: Validation context key: under ``context={LIFT_RENAMED: True}`` a retired name
#: (:attr:`ConfigBaseModel.RENAMED`, a retired op kind) is read as its current
#: one instead of refused. Only a rehash of a stored history validates so.
LIFT_RENAMED = "lift_renamed"


def dumps_normal_form(info: SerializationInfo) -> bool:
    """Whether a serializer runs under the :data:`NORMAL_FORM` context."""
    context = info.context
    return isinstance(context, dict) and bool(context.get(NORMAL_FORM))


def lifts_renamed(info: ValidationInfo) -> bool:
    """Whether a validator runs under the :data:`LIFT_RENAMED` context."""
    context = info.context
    return isinstance(context, dict) and bool(context.get(LIFT_RENAMED))


def read_renamed(
    data: Mapping[str, Any], renamed: Mapping[str, str], *, lift: bool
) -> Mapping[str, Any]:
    """*data* with no retired key: refused, or under *lift* read as the current one.

    Raises:
        ValueError: naming each retired key and its current name; when lifting,
            only for a key written under both names.
    """
    present = sorted(key for key in renamed if key in data)
    if not present:
        return data
    if not lift:
        raise ValueError(
            "; ".join(f"`{key}` is written `{renamed[key]}`" for key in present)
        )
    both = [key for key in present if renamed[key] in data]
    if both:
        raise ValueError(
            "; ".join(f"`{key}` and `{renamed[key]}` are both written" for key in both)
        )
    return {renamed.get(key, key): value for key, value in data.items()}


class ConfigBaseModel(BaseModel):
    """Base model for all Graflo configuration classes.

    Provides YAML serialization/deserialization and standard configuration
    for all Pydantic models in the system.

    Contract models define ``normalize()`` (the only mutator, idempotent) and
    ``validate()`` (a pure check of normal form). That ``validate`` shadows
    pydantic's deprecated ``BaseModel.validate`` classmethod; parse with
    :meth:`from_dict` or ``model_validate``.
    """

    model_config = ConfigDict(
        populate_by_name=True,
        extra="forbid",
        # GSTL documents are I-JSON (spec §3.1): no NaN or infinities.
        allow_inf_nan=False,
        use_enum_values=True,
        validate_assignment=True,
    )

    #: Member names a document no longer uses, ``old -> current``: reading one is
    #: refused with the current name; only a rehash (:data:`LIFT_RENAMED`) reads
    #: it as the current one.
    RENAMED: ClassVar[Mapping[str, str]] = MappingProxyType({})

    @model_validator(mode="before")
    @classmethod
    def _refuse_renamed(cls, data: Any, info: ValidationInfo) -> Any:
        if cls.RENAMED and isinstance(data, Mapping):
            return read_renamed(data, cls.RENAMED, lift=lifts_renamed(info))
        return data

    @classmethod
    def from_yaml(cls, path: str) -> Self:
        """Load a single instance from a YAML file."""
        with open(path) as f:
            data = yaml.load(f, Loader=yaml_loader)
        return cls.model_validate(data)

    @classmethod
    def from_yaml_list(cls, path: str) -> list[Self]:
        """Load a list of instances from a YAML file."""
        with open(path) as f:
            data = yaml.load(f, Loader=yaml_loader)
        if not isinstance(data, list):
            raise ValueError(f"Expected list in YAML file, got {type(data)}")
        return [cls.model_validate(item) for item in data]

    @classmethod
    def from_dict(cls, data: dict[str, Any] | list[Any]) -> Self:
        """Load from a dictionary (or list for root model)."""
        return cls.model_validate(data)

    def to_yaml(self, path: str, **kwargs: Any) -> None:
        """Save instance to a YAML file; a value that can't be written leaves the file as it was."""
        text = self.to_yaml_str(**kwargs)
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)

    def to_yaml_str(self, **kwargs: Any) -> str:
        """Convert instance to a YAML string; text outside ASCII is written as is."""
        options: dict[str, Any] = {
            "default_flow_style": False,
            "sort_keys": False,
            "allow_unicode": True,
            **kwargs,
        }
        return yaml.dump(self._yaml_payload(), Dumper=yaml_dumper, **options)

    def _yaml_payload(self) -> Any:
        """The mapping :meth:`to_yaml_str` writes."""
        return self.model_dump(mode="json", by_alias=True, exclude_none=True)

    def to_dict(self, **kwargs: Any) -> dict[str, Any]:
        """Convert instance to a dictionary.

        Supports skip_defaults=True (mapped to exclude_defaults) for backward
        compatibility with dataclass-wizard style APIs.
        """
        if "skip_defaults" in kwargs:
            kwargs = dict(kwargs)
            skip_defaults = bool(kwargs.pop("skip_defaults"))
            if skip_defaults:
                kwargs["exclude_defaults"] = True
        return self.model_dump(mode="json", by_alias=True, exclude_none=True, **kwargs)

    def to_minimal_canonical_dict(self, **kwargs: Any) -> dict[str, Any]:
        """Convert instance to minimal canonical dictionary form.

        Minimal canonical form is intentionally compact:
        - excludes values equal to defaults
        - excludes ``None`` values
        - uses aliases for stable external contract
        """
        kwargs = dict(kwargs)
        kwargs.setdefault("exclude_defaults", True)
        kwargs.setdefault("exclude_none", True)
        kwargs.setdefault("by_alias", True)
        kwargs.setdefault("mode", "json")
        return self.model_dump(**kwargs)

    def update(self, other: Self) -> None:
        """Update this instance with values from another instance of the same type.

        Performs in-place merge: lists are concatenated, dicts/sets are merged,
        nested ConfigBaseModel instances are updated recursively. None values
        in other do not overwrite existing values.

        Args:
            other: Another instance of the same type to copy from

        Raises:
            TypeError: If other is not an instance of the same type
        """
        if type(other) is not type(self):
            raise TypeError(
                f"Expected {type(self).__name__} instance, got {type(other).__name__}"
            )
        for name in type(self).model_fields:
            current = getattr(self, name)
            other_val = getattr(other, name)
            if other_val is None:
                continue
            if isinstance(other_val, list | tuple):
                setattr(self, name, current + deepcopy(other_val))
            elif isinstance(other_val, set):
                setattr(self, name, current | deepcopy(other_val))
            elif isinstance(other_val, dict):
                setattr(self, name, {**current, **deepcopy(other_val)})
            elif isinstance(other_val, ConfigBaseModel):
                if current is not None:
                    current.update(other_val)
                else:
                    setattr(self, name, deepcopy(other_val))
            else:
                if current is None:
                    setattr(self, name, other_val)
