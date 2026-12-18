"""Vertex configuration and management for graph databases.

This module provides classes and utilities for managing vertices in graph databases.
It handles vertex configuration, property management, identity, and filtering operations.
The module supports both ArangoDB and Neo4j through the DBType enum.

Key Components:
    - Vertex: Represents a vertex with its properties and identity
    - VertexConfig: Manages vertices and their configurations

Example:
    >>> vertex = Vertex(name="user", properties=["id", "name"])
    >>> config = VertexConfig(vertices=[vertex])
    >>> props = config.properties("user")  # Returns list[Property]
    >>> prop_names = config.property_names("user")  # Returns list[str]
"""

from __future__ import annotations

import ast
import json
import logging
from collections import Counter
from collections.abc import Collection, Iterable, Mapping, Sequence
from typing import Any, Literal, TypeAlias

from pydantic import (
    ConfigDict,
    PrivateAttr,
    SerializerFunctionWrapHandler,
    ValidationInfo,
    field_serializer,
    field_validator,
    model_validator,
)
from pydantic import (
    Field as PydanticField,
)

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.refusal import Refusal, RefusalKind
from graflo.architecture.schema.edge_ref import EdgeRef
from graflo.architecture.schema.identity_funnel import IdentityFunnel
from graflo.architecture.schema.semantics import (
    PropertySemantics,
    Semantics,
    check_iri,
    merge_property_semantics,
    union_descriptions,
)
from graflo.filter.onto import FilterExpression
from graflo.onto import (
    PRIMARY_IDENTITY_SELECTOR,
    SECONDARY_IDENTITY_SUGAR,
    BaseEnum,
)
from graflo.util.transform import NORMALIZERS

logger = logging.getLogger(__name__)

# Type accepted for vertex properties before normalization (for use by Edge/WeightConfig)
PropertiesInputType = list[str] | list["Property"] | list[dict[str, Any]]
VertexName: TypeAlias = str
IdentityMode: TypeAlias = Literal["natural", "hash", "blank", "assigned"]
PropertyMerge: TypeAlias = Literal["replace", "union"]
#: Who writes a reserved property: the caller's stamp, or record sync.
PropertySetBy: TypeAlias = Literal["stamp", "sync"]
PartsOrder: TypeAlias = Literal["general_first", "specific_first", "unordered"]
DerivedForm: TypeAlias = Literal["normal", "keys"]


class PropertyType(BaseEnum):
    """Supported property types for graph databases.

    These types are primarily used for TigerGraph, which requires explicit property types.
    Other databases (ArangoDB, Neo4j) may use different type systems or not require types.

    Attributes:
        INT: Integer type
        UINT: Unsigned integer type
        FLOAT: Floating point type
        DOUBLE: Double precision floating point type
        BOOL: Boolean type
        STRING: String type
        DATETIME: DateTime type
        DATE: Calendar date at year, month or day precision (ISO 8601
            ``2010``, ``2010-03``, ``2010-03-15``); backends store it as STRING/TEXT
        UUID: Logical UUID scalar (backends store as STRING/TEXT)
        LIST: Homogeneous list of scalars (requires ``Property.item_type``)
    """

    INT = "INT"
    UINT = "UINT"
    FLOAT = "FLOAT"
    DOUBLE = "DOUBLE"
    BOOL = "BOOL"
    STRING = "STRING"
    DATETIME = "DATETIME"
    DATE = "DATE"
    UUID = "UUID"
    LIST = "LIST"


#: The least and greatest value of each integer type (GSTL §6.9): 64 bits.
INT_RANGE: dict[PropertyType, tuple[int, int]] = {
    PropertyType.INT: (-(2**63), 2**63 - 1),
    PropertyType.UINT: (0, 2**64 - 1),
}


# Scalar types allowed as ``LIST.item_type`` (and as bare property types).
SCALAR_FIELD_TYPES: frozenset[PropertyType] = frozenset(
    {
        PropertyType.INT,
        PropertyType.UINT,
        PropertyType.FLOAT,
        PropertyType.DOUBLE,
        PropertyType.BOOL,
        PropertyType.STRING,
        PropertyType.DATETIME,
        PropertyType.DATE,
        PropertyType.UUID,
    }
)
SCALAR_PROPERTY_TYPE_VALUES: frozenset[str] = frozenset(
    ft.value for ft in SCALAR_FIELD_TYPES
)

#: The key field of a vertex whose identity is generated (blank, assigned, digest).
SYNTHETIC_ID_FIELD = "id"


def property_type_value(ft: PropertyType | str | None) -> str | None:
    """Normalize a PropertyType / string / None to an uppercase type string."""
    if ft is None:
        return None
    if isinstance(ft, PropertyType):
        return ft.value
    return str(ft).upper()


def is_list_property_type(ft: PropertyType | str | None) -> bool:
    return property_type_value(ft) == PropertyType.LIST.value


def format_property_type_label(field: Property) -> str:
    """Human-readable type label, e.g. ``LIST<STRING>``, ``INT`` or ``untyped``."""
    type_val = property_type_value(field.type)
    if type_val is None:
        return "untyped"
    if type_val == PropertyType.LIST.value:
        item_val = property_type_value(field.item_type) or "?"
        return f"LIST<{item_val}>"
    return type_val


def _normalize_property_type_input(v: Any, *, label: str) -> PropertyType | None:
    if v is None:
        return None
    if isinstance(v, PropertyType):
        return v
    if isinstance(v, str):
        if v not in PropertyType:
            allowed_types = sorted(ft.value for ft in PropertyType)
            hint = (
                f" (types are written in upper case: '{v.upper()}')"
                if v.upper() in PropertyType
                else ""
            )
            raise ValueError(
                f"Property {label} '{v}' is not allowed{hint}. "
                f"Allowed types are: {', '.join(allowed_types)}"
            )
        return PropertyType(v)
    allowed_types = sorted(ft.value for ft in PropertyType)
    raise ValueError(
        f"Property {label} must be PropertyType enum, str, or None, got {type(v)}. "
        f"Allowed types are: {', '.join(allowed_types)}"
    )


class PropertyParts(ConfigBaseModel):
    """How a value splits into parts, and which end of it is the general one.

    A less specific form of a value is a run of its parts that keeps the general
    end: "Berlin" of "Berlin, pump hall 2" (``general_first``), "example.com" of
    "eu.example.com" (``specific_first``). ``unordered`` parts have no such run:
    one value is less specific when its parts are a subset of the other's.

    With ``elide``, a less specific form may also keep any of the parts, in
    order, and may cut each but the last to its first word: "East bay 3"
    of "Northfield, East depot, bay 3". A value of n parts has at most 3**n - 1
    such forms, so declare it on short hierarchical values only.
    """

    split: Literal["words"] | list[str] = PydanticField(
        ...,
        description=(
            "``words`` (whitespace, after the normalizer) or the separators "
            "between parts. Required: no separator is assumed."
        ),
    )
    order: PartsOrder = PydanticField(
        ...,
        description=(
            "Which end is the general one: ``general_first``, ``specific_first`` "
            "or ``unordered``. Required: no order is assumed."
        ),
    )
    elide: bool = PydanticField(
        default=False,
        description=(
            "Whether a less specific form may keep any of the parts, in order, "
            "each but the last kept one whole or cut to its first word "
            "(``general_first`` or ``specific_first`` only)."
        ),
    )

    @model_validator(mode="after")
    def _elide_needs_an_order(self) -> PropertyParts:
        if self.elide and self.order == "unordered":
            raise ValueError(
                "elide needs ordered parts: unordered parts already match by subset"
            )
        return self

    @field_validator("split")
    @classmethod
    def _separators(
        cls, v: Literal["words"] | list[str]
    ) -> Literal["words"] | list[str]:
        if isinstance(v, list):
            if not v or any(not separator for separator in v):
                raise ValueError("split needs one or more non-empty separators")
            return _dedupe_ordered(v)
        return v


class PropertyMatch(ConfigBaseModel):
    """How a stated value of the property is compared with a stored one.

    It declares the value's structure, never its meaning. See
    :mod:`graflo.architecture.schema.compare` for the levels it yields.
    """

    normalizer: str | None = PydanticField(
        default=None,
        exclude_if=lambda value: value is None,
        description=(
            "A registered scalar normalizer (``graflo.util.transform.NORMALIZERS``), "
            "applied to the whole value and to each part. Without one, values "
            "compare after ``coerce_value`` alone."
        ),
    )
    parts: PropertyParts | None = PydanticField(
        default=None,
        exclude_if=lambda value: value is None,
        description="How the value splits into parts; makes ``compatible`` possible.",
    )
    exclusive: bool | None = PydanticField(
        default=None,
        exclude_if=lambda value: value is None,
        description=(
            "Whether two different values are evidence against a match "
            "(``conflict``) rather than ``differs``. Unset: true on a key or "
            "alternate-key property, false otherwise."
        ),
    )

    @field_validator("normalizer")
    @classmethod
    def _registered(cls, v: str | None) -> str | None:
        if v is not None and v not in NORMALIZERS:
            raise ValueError(
                f"unknown normalizer {v!r}; registered: {', '.join(sorted(NORMALIZERS))}"
            )
        return v


class PropertyDerived(ConfigBaseModel):
    """A property core computes from another property of the same vertex.

    Stored, never supplied: core overwrites a stated value, and a type sheet
    never shows the field.
    """

    source: str = PydanticField(..., description="The property it is computed from.")
    form: DerivedForm = PydanticField(
        ...,
        description=(
            "``normal``: the source's normal form under its ``match.normalizer``. "
            "``keys``: every less specific form of the source under its "
            "``match.parts`` (a LIST of strings)."
        ),
    )


#: Vertex keys that moved elsewhere. Kept as a lookup so the error names the
#: destination instead of just refusing an unknown key.
RELOCATED_VERTEX_KEYS: dict[str, str] = {
    "dbname": "db_profile.vertex_storage_names",
    "indexes": "db_profile.vertex_indexes",
    "transforms": "the ingestion model, as resource pipeline steps",
}


class Property(ConfigBaseModel):
    """Represents a typed property in a vertex.

    Property objects behave like strings for backward compatibility. They can be used
    in sets, as dictionary keys, and in string comparisons. The type information
    is preserved for databases that need it (like TigerGraph).

    Attributes:
        name: Name of the field
        type: Optional type of the field. Can be PropertyType enum, str, or None at construction.
              Strings are converted to PropertyType enum by the validator.
              None is allowed (most databases like ArangoDB don't require types).
              Defaults to None.
        item_type: Required when ``type`` is ``LIST``; must be a scalar PropertyType.
    """

    model_config = ConfigDict(extra="forbid")

    name: VertexName = PydanticField(
        ...,
        description="Name of the property.",
    )
    type: PropertyType | None = PydanticField(
        default=None,
        description="Optional property type for databases that require it (e.g. TigerGraph: INT, STRING). None for schema-agnostic backends.",
    )
    item_type: PropertyType | None = PydanticField(
        default=None,
        description=(
            "Element type when ``type`` is LIST. Must be a scalar "
            "(INT, UINT, FLOAT, DOUBLE, BOOL, STRING, DATETIME, DATE, UUID)."
        ),
    )
    description: str | None = PydanticField(
        default=None,
        description="Optional semantic description of the property for schema inference and downstream reasoning.",
    )
    semantics: PropertySemantics | None = PydanticField(
        default=None,
        description="Optional external-vocabulary anchors and unit for this property.",
    )
    # Both flags are left out of a dump at their defaults, so a manifest that
    # uses neither dumps exactly as before they existed.
    reserved: bool = PydanticField(
        default=False,
        exclude_if=lambda value: value is False,
        description=(
            "Set only by the writer, from the caller's stamp. A reserved property is "
            "left out of type sheets, element text and instance schemas, and a "
            "query that names it in a projection, filter or aggregate is refused."
        ),
    )
    set_by: PropertySetBy = PydanticField(
        default="stamp",
        exclude_if=lambda value: value == "stamp",
        description=(
            "Who writes a reserved property: ``stamp``, the writer from the caller's "
            "stamp; or ``sync``, the bulk and sync writers from the record's sync "
            "hash, which an upsert sets to null."
        ),
    )
    merge: PropertyMerge = PydanticField(
        default="replace",
        exclude_if=lambda value: value == "replace",
        description=(
            "How an upsert combines a value with the stored one: ``replace`` "
            "overwrites it; ``union`` keeps every member of both lists "
            "(LIST properties only)."
        ),
    )
    strict: bool = PydanticField(
        default=False,
        exclude_if=lambda value: value is False,
        description=(
            "LIST only: refuse a list with a null or blank member. Without it such "
            "members are dropped, because not every backend stores a null in a list."
        ),
    )
    # Left out of a dump when absent, as the flags above.
    match: PropertyMatch | None = PydanticField(
        default=None,
        exclude_if=lambda value: value is None,
        description="How a stated value is compared with a stored one.",
    )
    derived: PropertyDerived | None = PydanticField(
        default=None,
        exclude_if=lambda value: value is None,
        description=(
            "Computed by core from another property of the vertex, before every write "
            "and digest; never supplied by a document."
        ),
    )

    @field_validator("type", mode="before")
    @classmethod
    def normalize_type(cls, v: Any) -> PropertyType | None:
        return _normalize_property_type_input(v, label="type")

    @field_validator("item_type", mode="before")
    @classmethod
    def normalize_item_type(cls, v: Any) -> PropertyType | None:
        return _normalize_property_type_input(v, label="item_type")

    @model_validator(mode="after")
    def validate_list_item_type(self) -> Property:
        type_val = property_type_value(self.type)
        item_val = property_type_value(self.item_type)

        if type_val == PropertyType.LIST.value:
            if item_val is None:
                raise ValueError(
                    f"Property '{self.name}': type LIST requires item_type "
                    f"(one of {', '.join(sorted(SCALAR_PROPERTY_TYPE_VALUES))})"
                )
            if item_val not in SCALAR_PROPERTY_TYPE_VALUES:
                raise ValueError(
                    f"Property '{self.name}': LIST item_type must be a scalar "
                    f"({', '.join(sorted(SCALAR_PROPERTY_TYPE_VALUES))}), "
                    f"got '{item_val}'"
                )
        elif item_val is not None:
            raise ValueError(
                f"Property '{self.name}': item_type is only allowed when type is LIST, "
                f"got type '{type_val}'"
            )
        if self.strict and type_val != PropertyType.LIST.value:
            raise ValueError(
                f"Property '{self.name}': strict needs type LIST, got "
                f"{type_val or 'untyped'}"
            )
        if self.merge == "union" and type_val != PropertyType.LIST.value:
            raise ValueError(
                f"Property '{self.name}': merge 'union' needs type LIST, got "
                f"{type_val or 'untyped'}"
            )
        if self.set_by == "sync" and (not self.reserved or self.merge == "union"):
            raise ValueError(
                f"Property '{self.name}': set_by 'sync' needs a reserved property that "
                "merges by replace"
            )
        if self.derived is not None:
            self._check_derived(self.derived, type_val, item_val)
        return self

    def _check_derived(
        self, derived: PropertyDerived, type_val: str | None, item_val: str | None
    ) -> None:
        clashes = [
            what
            for what, present in (
                ("match", self.match is not None),
                ("reserved", self.reserved),
                ("merge 'union'", self.merge == "union"),
            )
            if present
        ]
        if clashes:
            # A derived property is computed, never compared or stamped: its source is.
            raise ValueError(
                f"Property '{self.name}': a derived property cannot also declare "
                f"{', '.join(clashes)}"
            )
        if derived.source == self.name:
            raise ValueError(f"Property '{self.name}': derived from itself")
        if derived.form == "keys" and (type_val, item_val) != ("LIST", "STRING"):
            raise ValueError(
                f"Property '{self.name}': derived keys need type LIST, item_type STRING"
            )
        if derived.form == "normal" and type_val not in (None, "STRING"):
            raise ValueError(
                f"Property '{self.name}': a derived normal form is a STRING, got {type_val}"
            )

    def __str__(self) -> str:
        """Return field name as string for backward compatibility."""
        return self.name

    def __repr__(self) -> str:
        """Return representation including type information."""
        if is_list_property_type(self.type):
            return (
                f"Property(name='{self.name}', type='LIST', "
                f"item_type='{property_type_value(self.item_type)}')"
            )
        if self.type:
            return f"Property(name='{self.name}', type='{self.type}')"
        return f"Property(name='{self.name}')"

    def __hash__(self) -> int:
        """Hash by name only, allowing Property objects to work in sets and as dict keys."""
        return hash(self.name)

    def __eq__(self, other: object) -> bool:
        """Compare equal to strings with same name, or other Property objects with same name."""
        if isinstance(other, Property):
            return self.name == other.name
        if isinstance(other, str):
            return self.name == other
        return False

    def __ne__(self, other: object) -> bool:
        """Compare not equal."""
        return not self.__eq__(other)


def _parse_string_to_dict(field_str: str) -> dict | None:
    """Parse a string that might be a JSON or Python dict representation."""
    try:
        parsed = json.loads(field_str)
        return parsed if isinstance(parsed, dict) else None
    except json.JSONDecodeError:
        pass
    try:
        parsed = ast.literal_eval(field_str)
        return parsed if isinstance(parsed, dict) else None
    except (ValueError, SyntaxError):
        return None


def _dict_to_property(field_dict: dict[str, Any]) -> Property:
    """Convert a dict to a Property object.

    Delegates to the model rather than copying keys across by hand: an
    enumerated constructor silently drops any field it was not updated for, and
    ``extra="forbid"`` only helps if the dict actually reaches validation.
    """
    if field_dict.get("name") is None:
        raise ValueError(f"Property dict must have 'name' key: {field_dict}")
    return Property.model_validate(field_dict)


def _normalize_property_item(item: str | Property | dict[str, Any]) -> Property:
    """Convert a single field item (str, Property, or dict) to Property."""
    if isinstance(item, Property):
        return item
    if isinstance(item, dict):
        return _dict_to_property(item)
    if isinstance(item, str):
        parsed_dict = _parse_string_to_dict(item)
        if parsed_dict:
            return _dict_to_property(parsed_dict)
        return Property(name=item, type=None)
    raise TypeError(f"Property must be str, Property, or dict, got {type(item)}")


class SecondaryIdentity(ConfigBaseModel):
    """An alternative set of properties that finds a vertex without upserting it.

    Vertices upsert on their primary ``identity``. Edge-only sources often
    reference endpoints by another property set — a business key, an ISIN, a
    source-local code — which is what a secondary identity names.

    Uniqueness is *soft*: it is not enforced by a database constraint, so a
    lookup may match several vertices and the ingestion-level ambiguity policy
    decides what happens.

    Examples:
        >>> SecondaryIdentity(name="by_isin", properties=["isin"])
        >>> SecondaryIdentity.model_validate(["org", "local_code"])  # auto-named
    """

    name: str | None = PydanticField(
        default=None,
        description=(
            "Optional handle used by an edge step to select this property set "
            "(e.g. source_match: by_isin)."
        ),
    )
    properties: list[str] = PydanticField(
        ...,
        min_length=1,
        description="Properties forming this alternate key.",
    )

    @model_validator(mode="before")
    @classmethod
    def normalize_authored_shape(cls, data: Any) -> Any:
        """Refuse a bare array or name: a secondary identity is an object."""
        if isinstance(data, (list, tuple, str)):
            raise ValueError(
                f"a secondary identity is written {{properties: [...]}}, not {data!r}"
            )
        return data

    @field_validator("properties", mode="after")
    @classmethod
    def dedupe_properties(cls, v: list[str]) -> list[str]:
        return _dedupe_ordered(v)

    @property
    def field_set(self) -> frozenset[str]:
        return frozenset(self.properties)


class SuperClass(ConfigBaseModel):
    """A class a vertex type is a subclass of (``rdfs:subClassOf``).

    Either a vertex of the same schema, by name, or a class outside it, by IRI.
    A logical assertion: every instance of the subclass is an instance of the
    parent. Core checks the hierarchy and computes what it entails
    (:mod:`graflo.architecture.schema.hierarchy`); a subclass inherits no
    property, identity or storage from its parent.

    Examples:
        >>> SuperClass(vertex="Person")
        >>> SuperClass(iri="http://xmlns.com/foaf/0.1/Agent")
    """

    vertex: str | None = PydanticField(
        default=None, description="Name of a vertex in the same schema."
    )
    iri: str | None = PydanticField(
        default=None, description="Absolute IRI of a class outside the schema."
    )

    @model_validator(mode="after")
    def _one_parent(self) -> SuperClass:
        if (self.vertex is None) == (self.iri is None):
            raise ValueError("a superclass names exactly one of `vertex` or `iri`")
        if self.iri is not None:
            check_iri(self.iri, "superclass iri")
        return self


class MemberOf(ConfigBaseModel):
    """The root type a member type belongs to, and the edge that links them.

    A member is a weak entity (Chen 1976): it exists only inside one vertex of
    its root type, is written and deleted with it, and is reached from it
    through the via edge. Read only on a maintained manifest.
    """

    type: str = PydanticField(..., description="The root vertex type.")
    via: EdgeRef = PydanticField(
        ...,
        description=(
            "The edge between the root type and this member type; a member "
            "belongs to the root it links."
        ),
    )


class PropertyMergeConflict(Refusal):
    """One property that two declarations describe incompatibly.

    The per-property clause and the remedy are kept apart from the rendered
    message so :func:`union_property_lists` can report every conflicting property
    under one owner heading instead of one error per run.

    ``field`` and ``conflict`` are the same two facts in structured form: which
    property, and whether the disagreement is about types or about units. A
    caller classifying the refusal reads those rather than the prose.
    ``origins`` maps each type label to the declarations that carry it, when
    the caller knows them (a merge does; a single model validator does not).
    """

    def __init__(
        self,
        owner: str,
        reason: str,
        remedy: str,
        *,
        field: str,
        origins: Mapping[str, Sequence[str]] | None = None,
    ) -> None:
        self.reason = reason
        self.remedy = remedy
        self.owner = owner
        self.field = field
        self.origins = {label: tuple(o) for label, o in (origins or {}).items()}
        self.conflict = _conflict_kind([reason])
        super().__init__(
            f"{_conflict_heading([reason], owner)}, {reason}. {remedy}",
            check=_FIELD_CHECK[self.conflict],
        )


class PropertyMergeError(Refusal):
    """Every property two declarations describe incompatibly, in one refusal.

    :func:`union_property_lists` collects rather than raising on the first clash,
    so an author fixing a large merge sees all of them at once. The
    individual :class:`PropertyMergeConflict` objects stay on ``conflicts`` and
    their property names on ``fields``, so a caller can point at what is
    wrong without parsing the rendered message.

    ``check`` follows :func:`_conflict_kind` over the whole set, which is what
    the heading already says -- so a reader of the message and a caller keying
    on ``check`` are told the same thing, and a mixed set reports as a type
    conflict on both.
    """

    def __init__(
        self,
        message: str,
        *,
        owner: str,
        conflicts: tuple[PropertyMergeConflict, ...],
    ) -> None:
        self.owner = owner
        self.conflicts = conflicts
        self.fields = tuple(dict.fromkeys(c.field for c in conflicts))
        self.conflict = _conflict_kind([c.reason for c in conflicts])
        super().__init__(message, check=_FIELD_CHECK[self.conflict])


_RETYPE_REMEDY = "Retype one side with change_property_types before merging."
_UNIT_REMEDY = (
    "The merged property would hold numerically incomparable values -- "
    "convert one side or drop the unit."
)


def _conflict_kind(reasons: list[str]) -> Literal["types", "units"]:
    """``types`` unless every conflict is about units, which are not types.

    One predicate behind both the rendered heading and the refusal's ``check``,
    so the sentence an author reads and the rule a caller keys on cannot drift
    apart.
    """
    return "units" if all("units " in reason for reason in reasons) else "types"


def _conflict_heading(reasons: list[str], owner: str) -> str:
    return f"Conflicting property {_conflict_kind(reasons)} for {owner}"


#: The refusal kind a field conflict of each kind refuses under.
_FIELD_CHECK: dict[str, RefusalKind] = {
    "types": "property-type-conflict",
    "units": "property-units-conflict",
}


#: The members :func:`merge_properties` combines by a rule of its own; every
#: other member must be equal on both sides.
_UNION_MEMBERS = frozenset(
    {
        "name",
        "type",
        "item_type",
        "reserved",
        "merge",
        "set_by",
        "match",
        "derived",
        "description",
        "semantics",
    }
)


def merge_properties(
    a: Property, b: Property, *, owner: str, retype_remedy: str | None = None
) -> Property:
    """Merge two same-named fields, refusing a genuine disagreement.

    ``type`` and ``item_type`` are compared **and carried as a unit**: ``LIST``
    is only half a type, so electing a ``type`` without the ``item_type`` that
    came with it yields a field that cannot be constructed. One untyped side
    gives way to the other's pair whole; two typed sides that disagree raise,
    because widening (``INT`` + ``FLOAT`` -> ``DOUBLE``) would elect a type
    neither author wrote.

    Descriptions from both sides survive (:func:`union_descriptions`) and
    grounding folds through
    :func:`~graflo.architecture.schema.semantics.merge_property_semantics`. Every
    other member must be equal on both sides. The union is commutative (spec
    §5.6): nothing here is decided by which side was seen first.

    ``owner`` is a rendered label -- ``vertex 'party'``, ``edge ('order',
    'invoice', 'places')`` -- so a merge kernel keyed by ``into`` name and a
    model validator keyed by ``self.name`` raise the same sentence.
    ``retype_remedy`` is the fix a type clash suggests; a merge passes its own.
    """
    if (a.type, a.item_type) != (b.type, b.item_type):
        if a.type is not None and b.type is not None:
            raise PropertyMergeConflict(
                owner,
                f"property {a.name!r}: {format_property_type_label(a)!r} vs "
                f"{format_property_type_label(b)!r}",
                retype_remedy or _RETYPE_REMEDY,
                field=a.name,
            )
        # Exactly one side is typed: its (type, item_type) pair carries whole.
        base, other = (a, b) if a.type is not None else (b, a)
    else:
        base, other = a, b

    if (a.reserved, a.merge, a.set_by) != (b.reserved, b.merge, b.set_by):
        # A writer-only field must not turn into a readable one by a merge.
        raise PropertyMergeConflict(
            owner,
            f"property {a.name!r}: reserved={a.reserved}, merge={a.merge!r}, "
            f"set_by={a.set_by!r} vs reserved={b.reserved}, merge={b.merge!r}, "
            f"set_by={b.set_by!r}",
            "Declare the property the same way on both sides before merging.",
            field=a.name,
        )
    # One side declaring how the field matches, or that it is derived, carries;
    # two different declarations would change identity or comparison silently.
    declared: dict[str, Any] = {}
    for attribute in ("match", "derived"):
        left, right = getattr(a, attribute), getattr(b, attribute)
        if left is not None and right is not None and left != right:
            raise PropertyMergeConflict(
                owner,
                f"property {a.name!r}: {attribute} {left.to_dict()} vs "
                f"{right.to_dict()}",
                "Declare the property the same way on both sides before merging.",
                field=a.name,
            )
        declared[attribute] = left if left is not None else right

    differing = [
        name
        for name in Property.model_fields
        if name not in _UNION_MEMBERS and getattr(a, name) != getattr(b, name)
    ]
    if differing:
        raise PropertyMergeConflict(
            owner,
            f"property {a.name!r}: "
            + ", ".join(
                f"{name} {getattr(a, name)!r} vs {getattr(b, name)!r}"
                for name in differing
            ),
            "Declare the property the same way on both sides before merging.",
            field=a.name,
        )

    try:
        semantics = merge_property_semantics(
            base.semantics, other.semantics, owner=owner, field=a.name
        )
    except ValueError:
        left_unit = a.semantics.unit if a.semantics else None
        right_unit = b.semantics.unit if b.semantics else None
        raise PropertyMergeConflict(
            owner,
            f"property {a.name!r}: units {left_unit!r} vs {right_unit!r}",
            _UNIT_REMEDY,
            field=a.name,
        ) from None

    # Rebuilt from the whole authored field rather than an enumerated
    # constructor: every key Property grows is carried by construction, and
    # ``validate_list_item_type`` re-runs here rather than three frames later.
    return Property.model_validate(
        {
            **base.to_dict(skip_defaults=False),
            "description": union_descriptions(a.description, b.description),
            "semantics": semantics,
            **declared,
        }
    )


def union_property_lists(
    fields: Iterable[Property], *, owner: str, retype_remedy: str | None = None
) -> list[Property]:
    """Fold same-named fields into one, preserving first-declaration order.

    Every conflicting property is reported together: merging two large schemas
    one error per run makes the author re-run the merge to discover the next
    disagreement, when the merge already knows all of them.
    """
    merged: dict[str, Property] = {}
    order: list[str] = []
    conflicts: list[PropertyMergeConflict] = []

    for field in fields:
        existing = merged.get(field.name)
        if existing is None:
            merged[field.name] = field
            order.append(field.name)
            continue
        try:
            merged[field.name] = merge_properties(
                existing, field, owner=owner, retype_remedy=retype_remedy
            )
        except PropertyMergeConflict as conflict:
            # Collected, not raised: a clash on one property must not hide the
            # next one from an author who has to fix them all anyway.
            conflicts.append(conflict)

    if conflicts:
        reasons = [conflict.reason for conflict in conflicts]
        heading = _conflict_heading(reasons, owner)
        remedies = list(dict.fromkeys(conflict.remedy for conflict in conflicts))
        if len(conflicts) == 1:
            message = f"{heading}, {reasons[0]}. {remedies[0]}"
        else:
            listed = "\n".join(f"  {reason}" for reason in reasons)
            message = f"{heading}:\n{listed}\n" + " ".join(remedies)
        raise PropertyMergeError(message, owner=owner, conflicts=tuple(conflicts))

    return [merged[name] for name in order]


def _dedupe_ordered(values: list[str]) -> list[str]:
    """Deduplicate string list while preserving order."""
    out: list[str] = []
    seen: set[str] = set()
    for value in values:
        if value in seen:
            continue
        seen.add(value)
        out.append(value)
    return out


def _blank_key_properties(
    properties: list[Property], identity: list[str]
) -> list[Property]:
    keys = set(identity or [SYNTHETIC_ID_FIELD])
    return [
        p
        for p in properties
        if p.name not in keys and not p.reserved and p.derived is None
    ]


class Vertex(ConfigBaseModel):
    """Represents a vertex in the graph database.

    A vertex is a fundamental unit in the graph that can have properties, identity,
    and filters. Properties can be specified as strings, Property objects, or dicts.
    Internally, properties are stored as Property objects but behave like strings
    where a string-like Property is needed.

    Attributes:
        name: Name of the vertex
        properties: List of field names (str), Property objects, or dicts.
               Will be normalized to Property objects by the validator.
        identity: List of property names forming logical primary identity
        filters: List of filter expressions

    Examples:
        >>> # List of strings
        >>> v1 = Vertex(name="user", properties=["id", "name"])

        >>> # Typed properties: list of Property objects
        >>> v2 = Vertex(name="user", properties=[
        ...     Property(name="id", type="INT"),
        ...     Property(name="name", type="STRING")
        ... ])

        >>> # From dicts (e.g., from YAML/JSON)
        >>> v3 = Vertex(name="user", properties=[
        ...     {"name": "id", "type": "INT"},
        ...     {"name": "name"}  # defaults to None type
        ... ])
    """

    # Unknown keys are an error, like every other config model. They used to be
    # dropped silently, which meant an authored block a given graflo did not know
    # about vanished on the next round-trip with no diagnostic at all.
    model_config = ConfigDict(extra="forbid")

    # Frozen: `VertexConfig` indexes vertices by name, so a rename is a new vertex.
    name: str = PydanticField(
        ...,
        frozen=True,
        description="Name of the vertex type (e.g. user, post, company).",
    )
    properties: list[Property] = PydanticField(
        default_factory=list,
        description="List of properties (names, Property objects, or dicts). Normalized to Property objects.",
    )
    identity: list[str] = PydanticField(
        default_factory=list,
        description="Logical identity property names (primary key semantics for matching/upserts).",
    )
    filters: list[FilterExpression] = PydanticField(
        default_factory=list,
        description="Filter expressions (logical formulae) applied when querying this vertex.",
    )
    description: str | None = PydanticField(
        default=None,
        description="Optional semantic description of the vertex meaning, role, and intended interpretation.",
    )
    semantics: Semantics | None = PydanticField(
        default=None,
        description="Optional external-vocabulary anchors for this vertex type.",
    )
    subclass_of: list[SuperClass] = PydanticField(
        default_factory=list,
        description=(
            "Classes this vertex type is a subclass of (``rdfs:subClassOf``): a "
            "vertex of this schema by name, or an external class by IRI. A "
            "logical assertion, checked and entailed; nothing is inherited."
        ),
    )
    blank: bool = PydanticField(
        default=False,
        description=(
            "True when this vertex has no natural identity: its key is derived from "
            "the record it is cast from (its fields, its location in the record and "
            "the keys of the record's other vertices), the same on every cast."
        ),
    )
    assigned: bool = PydanticField(
        default=False,
        description=(
            "True when this vertex uses an intentional UUID primary key: empty identity "
            "is filled with uuid4 at assemble time; not a blank-node placeholder."
        ),
    )
    hash_identity_properties: list[str] = PydanticField(
        default_factory=list,
        description=(
            "Property names whose combined values are SHA256-hashed to produce "
            "a deterministic synthetic 'id'. Non-empty only when no natural key is "
            "narrow enough to store directly. Distinct from blank, whose key also covers "
            "the record around the vertex."
        ),
    )
    identity_funnel: IdentityFunnel | None = PydanticField(
        default=None,
        description=(
            "Ordered fallback branches deriving a deterministic synthetic 'id'. "
            "The first branch whose properties are all present wins. Generalizes "
            "hash_identity_properties (the single-branch case); the two are "
            "mutually exclusive."
        ),
    )
    secondary_identities: list[SecondaryIdentity] = PydanticField(
        default_factory=list,
        description=(
            "Alternate property sets that identify this vertex for lookup only. Edge "
            "endpoints may be matched on one of these instead of the primary "
            "identity; upserts always use identity. Soft uniqueness."
        ),
    )
    member_of: MemberOf | None = PydanticField(
        default=None,
        description=(
            "On a maintained manifest: the root type this type is a member of, "
            "with the edge that links them. Its vertices are written and deleted "
            "with their root, and keyed under it."
        ),
    )
    derived: bool = PydanticField(
        default=False,
        description=(
            "On a maintained manifest: vertices of this type are written by "
            "reconcile only, from supports."
        ),
    )
    writer: Literal["container"] | None = PydanticField(
        default=None,
        description=(
            "On a maintained manifest: ``container`` when a container writer "
            "(``write_container``), not a resource, defines this root type."
        ),
    )

    @field_validator("properties", mode="before")
    @classmethod
    def convert_to_properties(cls, v: Any) -> Any:
        if not isinstance(v, list):
            raise ValueError("properties must be a list")
        return [_normalize_property_item(item) for item in v]

    @field_validator("filters", mode="before")
    @classmethod
    def convert_to_expressions(cls, v: Any, info: ValidationInfo) -> Any:
        if not isinstance(v, list):
            return v
        result: list[FilterExpression] = []
        for item in v:
            if isinstance(item, FilterExpression):
                result.append(item)
            elif isinstance(item, (dict, list)):
                from graflo.filter.onto import parse_filter_expression

                result.append(parse_filter_expression(item, info.context))
            else:
                raise ValueError(
                    "each filter must be a FilterExpression instance or a dict/list (parsed as FilterExpression)"
                )
        return result

    @field_validator("identity", mode="before")
    @classmethod
    def convert_identity(cls, v: Any) -> Any:
        if v is None:
            raise ValueError("identity is an array: write [] or leave it out, not null")
        if isinstance(v, tuple):
            return list(v)
        if isinstance(v, list):
            return v
        raise ValueError("identity must be a list[str]")

    @field_validator("hash_identity_properties", mode="before")
    @classmethod
    def convert_hash_identity_properties(cls, v: Any) -> Any:
        if v is None:
            raise ValueError(
                "hash_identity_properties is an array: write [] or leave it out, not null"
            )
        if isinstance(v, tuple):
            return list(v)
        if isinstance(v, list):
            return v
        raise ValueError("hash_identity_properties must be a list[str]")

    @model_validator(mode="before")
    @classmethod
    def _reject_relocated_keys(cls, data: Any) -> Any:
        """Point at the new home for keys that used to live on a vertex.

        These were silently dropped while this model ignored extra keys, so an
        author moving an old manifest forward got no signal that a physical name
        or an index had gone missing. Naming the destination is the whole value
        of forbidding them.
        """
        if not isinstance(data, dict):
            return data
        relocated = [key for key in RELOCATED_VERTEX_KEYS if key in data]
        if relocated:
            name = data.get("name", "<unnamed>")
            moves = "; ".join(
                f"'{key}' now belongs in {RELOCATED_VERTEX_KEYS[key]}"
                for key in relocated
            )
            raise ValueError(f"Vertex '{name}': {moves}")
        return data

    @model_validator(mode="after")
    def _one_aggregate_role(self) -> Vertex:
        roles = [
            name
            for name, held in (
                ("member_of", self.member_of is not None),
                ("derived", self.derived),
                ("writer", self.writer is not None),
            )
            if held
        ]
        if len(roles) > 1:
            raise ValueError(
                f"Vertex '{self.name}': {' and '.join(roles)} are mutually "
                "exclusive — a type is a member, derived, or defined by one writer"
            )
        return self

    @model_validator(mode="after")
    def set_identity(self) -> Vertex:
        if self.blank and self.assigned:
            raise ValueError(
                f"Vertex '{self.name}': blank and assigned are mutually exclusive"
            )
        if self.assigned and self.hash_identity_properties:
            raise ValueError(
                f"Vertex '{self.name}': assigned and hash_identity_properties "
                "are mutually exclusive"
            )
        if self.blank and self.hash_identity_properties:
            raise ValueError(
                f"Vertex '{self.name}': blank and hash_identity_properties are "
                "mutually exclusive — identity_mode reads blank first, so the "
                "vertex would key on a generated id and never consult the digest"
            )
        if self.identity_funnel is not None:
            if self.hash_identity_properties:
                raise ValueError(
                    f"Vertex '{self.name}': hash_identity_properties and "
                    "identity_funnel are mutually exclusive — a funnel with one "
                    "branch is the general form of a flat hash key"
                )
            if self.blank:
                raise ValueError(
                    f"Vertex '{self.name}': blank and identity_funnel are "
                    "mutually exclusive — a blank vertex has no source fields "
                    "to digest"
                )
            if self.assigned:
                raise ValueError(
                    f"Vertex '{self.name}': assigned and identity_funnel are "
                    "mutually exclusive"
                )
            overlap = sorted(set(self.identity) & set(self.identity_funnel.field_names))
            if overlap:
                # The cast drops a digest vertex's identity properties from each
                # record, so a branch reading one could never complete.
                raise ValueError(
                    f"Vertex '{self.name}': identity property(s) {overlap} are also "
                    "identity_funnel branch fields; the field the digest is "
                    "stored in must be one no branch reads"
                )
        merged_properties = union_property_lists(
            self.properties, owner=f"vertex {self.name!r}"
        )
        identity_names = _dedupe_ordered(list(self.identity))
        hash_identity_names = _dedupe_ordered(list(self.hash_identity_properties))
        funnel_field_names = (
            self.identity_funnel.field_names if self.identity_funnel else []
        )
        list_prop_names = {
            f.name for f in merged_properties if is_list_property_type(f.type)
        }
        for name in identity_names:
            if name in list_prop_names:
                raise ValueError(
                    f"Vertex '{self.name}': LIST-typed property '{name}' "
                    "cannot be used as identity"
                )
        for name in hash_identity_names:
            if name in list_prop_names:
                raise ValueError(
                    f"Vertex '{self.name}': LIST-typed property '{name}' "
                    "cannot be used in hash_identity_properties"
                )
        for name in funnel_field_names:
            if name in list_prop_names:
                raise ValueError(
                    f"Vertex '{self.name}': LIST-typed property '{name}' "
                    "cannot be used in identity_funnel"
                )
        digested = list(hash_identity_names)
        if self.identity_funnel is not None:
            for branch in self.identity_funnel.branches:
                digested.extend(branch.properties)
        typed = {f.name for f in merged_properties if f.type is not None}
        untyped = sorted(set(digested) - typed)
        if untyped:
            # A digest renders each value by its declared type, so one entity
            # keys alike from text and from a number (GSTL §6.8).
            raise ValueError(
                f"Vertex '{self.name}': the identity digest reads "
                f"{', '.join(repr(n) for n in untyped)} with no declared type; "
                "declare each in `properties` with its `type`"
            )
        if self.blank:
            untyped = [
                p.name
                for p in _blank_key_properties(merged_properties, identity_names)
                if p.type is None
            ]
            if untyped:
                # A blank key renders each value by its declared type (GSTL §6.10).
                raise ValueError(
                    f"Vertex '{self.name}': the blank key reads "
                    f"{', '.join(repr(n) for n in untyped)} with no declared type; "
                    "declare each in `properties` with its `type`"
                )
        reserved_names = {f.name for f in merged_properties if f.reserved}
        keyed = sorted(
            reserved_names
            & {*identity_names, *hash_identity_names, *funnel_field_names}
        )
        if keyed:
            # The writer stamps a reserved property, so as a key it would fold
            # every vertex of one stamp into one.
            raise ValueError(
                f"Vertex '{self.name}': reserved property(ies) {keyed} cannot "
                "be part of its identity"
            )
        seen_names = {f.name for f in merged_properties}
        augmented = list(merged_properties)
        # A digest property was refused above unless declared.
        for name in identity_names:
            if name not in seen_names:
                synth_type = (
                    PropertyType.UUID
                    if self.assigned and name == SYNTHETIC_ID_FIELD
                    else None
                )
                augmented.append(Property(name=name, type=synth_type))
                seen_names.add(name)

        generated = bool(
            self.blank
            or self.assigned
            or hash_identity_names
            or self.identity_funnel is not None
        )
        # An empty identity is implicit: the synthetic key of a generated one,
        # else the declared properties, which VertexConfig fills in.
        implied = identity_names or (
            [SYNTHETIC_ID_FIELD] if generated else [f.name for f in merged_properties]
        )
        secondary = self._validated_secondary_identities(
            primary=implied,
            list_prop_names=list_prop_names,
        )
        if identity_names or generated:
            # Deferred while the identity is still to be drawn from the declared
            # properties: a secondary field materialized now would join it.
            for entry in secondary:
                for name in entry.properties:
                    if name not in seen_names:
                        augmented.append(Property(name=name, type=None))
                        seen_names.add(name)
        self._check_derived_properties(
            merged_properties, funnel=set(funnel_field_names)
        )

        object.__setattr__(self, "identity", identity_names)
        object.__setattr__(self, "hash_identity_properties", hash_identity_names)
        object.__setattr__(self, "secondary_identities", secondary)
        object.__setattr__(self, "properties", augmented)
        return self

    def _check_derived_properties(
        self, properties: list[Property], *, funnel: set[str]
    ) -> None:
        """Each derived property reads a plain field of this vertex that says how.

        The normalizer and the split are read from the source's ``match``, never
        defaulted, so a derived property, its lookup and its comparison use one rule.
        """
        by_name = {f.name: f for f in properties}
        for field in properties:
            derived = field.derived
            if derived is None:
                continue
            at = f"Vertex '{self.name}': derived property '{field.name}'"
            source = by_name.get(derived.source)
            if source is None:
                raise ValueError(f"{at} reads '{derived.source}', not a property")
            if source.derived is not None or source.reserved:
                raise ValueError(
                    f"{at} reads '{source.name}', which is derived or reserved"
                )
            match = source.match
            if match is None or match.normalizer is None:
                raise ValueError(
                    f"{at}: its source '{source.name}' declares no match.normalizer"
                )
            if derived.form == "keys" and (
                match.parts is None or match.parts.order == "unordered"
            ):
                raise ValueError(
                    f"{at}: keys need ordered match.parts on '{source.name}'"
                )
            if field.name in funnel:
                raise ValueError(f"{at}: an identity_funnel branch cannot read it")

    def _validated_secondary_identities(
        self, *, primary: list[str], list_prop_names: set[str]
    ) -> list[SecondaryIdentity]:
        """Validate secondary identities and assign default names.

        A secondary identity must be usable as a lookup key: LIST-typed properties
        cannot be matched, a blank vertex has no source-visible key to match on,
        and repeating the primary identity (*primary*, explicit or implied)
        would be a no-op.
        """
        if not self.secondary_identities:
            return []
        if self.blank:
            raise ValueError(
                f"Vertex '{self.name}': blank vertices cannot declare "
                "secondary_identities — their identity is generated, not sourced"
            )

        if not primary:
            raise ValueError(
                f"Vertex '{self.name}': secondary_identities need a primary "
                "identity; declare identity or properties"
            )
        primary_set = frozenset(primary)
        seen_names: set[str] = set()
        seen_field_sets: set[frozenset[str]] = set()
        validated: list[SecondaryIdentity] = []

        for position, entry in enumerate(self.secondary_identities):
            for field_name in entry.properties:
                if field_name in list_prop_names:
                    raise ValueError(
                        f"Vertex '{self.name}': LIST-typed property '{field_name}' "
                        "cannot be used in a secondary identity"
                    )
            if entry.field_set == primary_set:
                raise ValueError(
                    f"Vertex '{self.name}': secondary identity {entry.properties} "
                    "duplicates the primary identity"
                )
            if entry.field_set in seen_field_sets:
                raise ValueError(
                    f"Vertex '{self.name}': duplicate secondary identity {entry.properties}"
                )
            seen_field_sets.add(entry.field_set)

            name = entry.name or f"secondary_{position}"
            if name in seen_names:
                raise ValueError(
                    f"Vertex '{self.name}': duplicate secondary identity name '{name}'"
                )
            seen_names.add(name)
            validated.append(entry.model_copy(update={"name": name}))

        return validated

    @property
    def secondary_identity_names(self) -> list[str]:
        """Names of declared secondary identities, in declaration order."""
        return [entry.name for entry in self.secondary_identities if entry.name]

    def secondary_identity(self, selector: str | list[str]) -> SecondaryIdentity | None:
        """Resolve *selector* to a declared secondary identity.

        Accepts a declared name, an explicit property list equal to a declared
        field-set, or the literal ``"secondary"`` when exactly one is declared.
        """
        if not self.secondary_identities:
            return None
        if isinstance(selector, str):
            if selector == SECONDARY_IDENTITY_SUGAR:
                if len(self.secondary_identities) == 1:
                    return self.secondary_identities[0]
                return None
            for entry in self.secondary_identities:
                if entry.name == selector:
                    return entry
            return None
        wanted = frozenset(selector)
        for entry in self.secondary_identities:
            if entry.field_set == wanted:
                return entry
        return None

    @property
    def property_names(self) -> list[str]:
        """Property names as strings (Property.name for each entry)."""
        return [field.name for field in self.properties]

    @property
    def has_identity_funnel(self) -> bool:
        """True when identity is derived from ordered funnel branches."""
        return self.identity_funnel is not None

    @property
    def digest_source_properties(self) -> list[str]:
        """Properties feeding the synthetic digest, flat or funnel; empty otherwise."""
        if self.identity_funnel is not None:
            return self.identity_funnel.field_names
        return list(self.hash_identity_properties)

    @property
    def blank_key_properties(self) -> list[Property]:
        """The properties a blank key reads: neither identity, reserved nor derived."""
        return _blank_key_properties(self.properties, self.identity)

    @property
    def derived_properties(self) -> list[Property]:
        """Properties core computes from another property, in declared order."""
        return [field for field in self.properties if field.derived is not None]

    @property
    def identity_mode(self) -> IdentityMode:
        """Runtime identity mode: natural, hash, blank, or assigned UUID PK.

        A funnel resolves to ``hash``: both derive a deterministic synthetic key
        from source fields and share one writer family. Use
        :attr:`has_identity_funnel` to tell them apart.
        """
        if self.blank:
            return "blank"
        if self.assigned:
            return "assigned"
        if self.hash_identity_properties or self.identity_funnel is not None:
            return "hash"
        return "natural"

    def get_properties(self) -> list[Property]:
        return self.properties

    def finish_init(self):
        """Complete logical initialization for vertex."""
        return


class VertexConfig(ConfigBaseModel):
    """Configuration for managing vertices.

    This class manages vertices, providing methods for accessing
    and manipulating vertex configurations.

    Attributes:
        vertices: List of vertex configurations
        force_types: Dictionary mapping vertex names to type lists
    """

    # See Vertex: silently dropping unknown keys hides authoring mistakes.
    model_config = ConfigDict(extra="forbid")

    # A tuple, so the name index below cannot fall behind it: a change of
    # membership is a new config (`with_vertices`, `without_vertices`) or a
    # reassignment, both of which rebuild the index.
    vertices: tuple[Vertex, ...] = PydanticField(
        ...,
        description="List of vertex type definitions (name, properties, identity, filters).",
    )
    force_types: dict[str, list] = PydanticField(
        default_factory=dict,
        description="Override mapping: vertex name -> list of property type names for type inference.",
    )
    identity_from_all_properties: bool = PydanticField(
        default=True,
        description=(
            "When true, vertices without explicit identity fall back to all property names. "
            "When false, explicit identity is required except for blank or assigned vertices."
        ),
    )
    _vertices_map: dict[VertexName, Vertex] | None = PrivateAttr(default=None)

    @field_serializer("vertices", mode="wrap")
    def _dump_vertices_as_list(
        self, value: tuple[Vertex, ...], handler: SerializerFunctionWrapHandler
    ) -> list[Any]:
        # The tuple guards the index; a dump stays the list it always was.
        return list(handler(value))

    @model_validator(mode="after")
    def build_vertices_map(self) -> VertexConfig:
        # `vertices` is the serialized truth and `_vertices_map` the lookup truth.
        # Without this check a duplicate name lets the two disagree silently: the map
        # keeps the last definition, the shadowed one still round-trips through YAML,
        # and `vertex_set` reports a count that the list does not match.
        duplicates = sorted(
            name
            for name, count in Counter(v.name for v in self.vertices).items()
            if count > 1
        )
        if duplicates:
            raise ValueError(f"duplicate vertex names: {duplicates}")
        object.__setattr__(
            self,
            "_vertices_map",
            {item.name: item for item in self.vertices},
        )
        self.normalize()
        self.validate()
        return self

    @property
    def blank_vertices(self) -> list[str]:
        """Vertex names marked blank (no natural identity; key derived from the record)."""
        return [v.name for v in self.vertices if v.blank]

    @property
    def assigned_vertices(self) -> list[str]:
        """Vertex names with intentional UUID primary keys (``assigned: true``)."""
        return [v.name for v in self.vertices if v.assigned]

    @property
    def hash_identity_vertices(self) -> list[str]:
        """Vertex names using digest-derived synthetic identity (flat or funnel)."""
        return [
            v.name
            for v in self.vertices
            if v.hash_identity_properties or v.identity_funnel is not None
        ]

    def has_vertex(self, name: str) -> bool:
        """Whether *name* is a declared vertex type; O(1), unlike ``vertex_set``."""
        return name in self._get_vertices_map()

    def is_blank(self, name: str) -> bool:
        """Whether *name* is in :attr:`blank_vertices`, without building the list."""
        vertex = self._get_vertices_map().get(name)
        return vertex is not None and vertex.blank

    def is_assigned(self, name: str) -> bool:
        """Whether *name* is in :attr:`assigned_vertices`, without building the list."""
        vertex = self._get_vertices_map().get(name)
        return vertex is not None and vertex.assigned

    def is_hash_identity(self, name: str) -> bool:
        """Whether *name* is in :attr:`hash_identity_vertices`, without building it."""
        vertex = self._get_vertices_map().get(name)
        return vertex is not None and bool(
            vertex.hash_identity_properties or vertex.identity_funnel is not None
        )

    @property
    def identity_funnel_vertices(self) -> list[str]:
        """Vertex names whose synthetic identity comes from a funnel."""
        return [v.name for v in self.vertices if v.identity_funnel is not None]

    def vertices_by_identity_mode(self, mode: IdentityMode) -> list[str]:
        """Vertex names whose resolved identity mode matches *mode*."""
        return [v.name for v in self.vertices if v.identity_mode == mode]

    def _implicit_identity(self, vertex: Vertex) -> list[str] | None:
        """The identity an identity-less *vertex* takes, or ``None`` if it has none.

        A generated identity (blank, assigned, digest) keys on the synthetic
        field; a natural one on every declared property, when
        ``identity_from_all_properties`` allows it.
        """
        digest = bool(vertex.hash_identity_properties or vertex.identity_funnel)
        if digest and SYNTHETIC_ID_FIELD in vertex.property_names:
            # Before normalization assigns it, `id` here is the author's, and
            # the cast discards a record's own `id` for the digest.
            return None
        if digest or vertex.blank or vertex.assigned:
            return [SYNTHETIC_ID_FIELD]
        if self.identity_from_all_properties:
            return list(vertex.property_names)
        return None

    def normalize(self) -> None:
        """Fill implicit identities and declare every key field as a property.

        Idempotent. A vertex whose identity cannot be filled is left as it is,
        for :meth:`validate` to refuse.
        """
        for vertex in self.vertices:
            identity = vertex.identity or self._implicit_identity(vertex)
            if identity is None:
                continue
            # Assigned even when unchanged: the vertex's own validators re-run
            # and declare the identity and secondary-identity properties.
            vertex.identity = _dedupe_ordered(list(identity))
            vertex.hash_identity_properties = _dedupe_ordered(
                list(vertex.hash_identity_properties)
            )
            missing = _dedupe_ordered(
                [
                    field_name
                    for field_name in vertex.identity
                    + vertex.hash_identity_properties
                    + vertex.digest_source_properties
                    if field_name not in vertex.property_names
                ]
            )
            for field_name in missing:
                synth_type = (
                    PropertyType.UUID
                    if vertex.assigned and field_name == SYNTHETIC_ID_FIELD
                    else None
                )
                vertex.properties.append(Property(name=field_name, type=synth_type))

    def validate(self) -> None:  # ty: ignore[incompatible-method-override]
        """Refuse a vertex left without an identity by :meth:`normalize`.

        Pure: reads a normalized config and never changes it.

        Raises:
            ValueError: A digest vertex that declares its synthetic key field
                itself, or an identity-less vertex where
                ``identity_from_all_properties`` is off.
        """
        for vertex in self.vertices:
            if vertex.identity or self._implicit_identity(vertex) is not None:
                continue
            if vertex.hash_identity_properties or vertex.identity_funnel:
                raise ValueError(
                    f"Vertex '{vertex.name}' declares a property "
                    f"`{SYNTHETIC_ID_FIELD}`, which its digest identity uses for "
                    "its synthetic key: a record's own "
                    f"`{SYNTHETIC_ID_FIELD}` is replaced by the digest, never "
                    f"stored. Leave `{SYNTHETIC_ID_FIELD}` out of `properties` "
                    "(the key is added for you), or rename it if records "
                    "carry one you want to keep"
                )
            raise ValueError(f"Vertex '{vertex.name}' must define identity properties")

    def _get_vertices_map(self) -> dict[VertexName, Vertex]:
        """Return the vertices map (set by model validator)."""
        if self._vertices_map is None:
            raise RuntimeError("VertexConfig not fully initialized")
        return self._vertices_map

    @property
    def vertex_set(self) -> set[VertexName]:
        """Get set of vertex names.

        Returns:
            set[str]: Set of vertex names
        """
        return set(self._get_vertices_map().keys())

    @property
    def vertex_list(self) -> list[Vertex]:
        """Get list of vertex configurations.

        Returns:
            list[Vertex]: List of vertex configurations
        """
        return list(self._get_vertices_map().values())

    def _get_vertex_by_name(self, identifier: VertexName) -> Vertex:
        """Get vertex by logical vertex name."""
        m = self._get_vertices_map()
        if identifier in m:
            return m[identifier]
        available_names = list(m.keys())
        raise KeyError(
            f"Vertex '{identifier}' not found by logical name. "
            f"Available names: {available_names}"
        )

    def identity_properties(self, vertex_name: VertexName) -> list[str]:
        """Get identity properties for a vertex."""
        return list(self._get_vertices_map()[vertex_name].identity)

    def secondary_identities(self, vertex_name: VertexName) -> list[SecondaryIdentity]:
        """Declared secondary identities for a vertex."""
        return list(self._get_vertex_by_name(vertex_name).secondary_identities)

    def secondary_identity_properties(
        self, vertex_name: VertexName, selector: str | list[str]
    ) -> list[str] | None:
        """Resolve an edge-step selector to a secondary identity property-set.

        Returns ``None`` when *selector* names no declared secondary identity,
        letting callers raise with their own context.
        """
        entry = self._get_vertex_by_name(vertex_name).secondary_identity(selector)
        return list(entry.properties) if entry is not None else None

    def match_properties(
        self, vertex_name: VertexName, selector: str | list[str] | None
    ) -> list[str]:
        """Fields an edge endpoint is matched on for *selector*.

        ``None`` or ``"identity"`` selects the primary identity, which keeps
        every existing edge step on exactly the path it uses today.

        Raises:
            ValueError: if *selector* names no declared secondary identity.
        """
        if selector is None or selector == PRIMARY_IDENTITY_SELECTOR:
            return self.identity_properties(vertex_name)
        fields = self.secondary_identity_properties(vertex_name, selector)
        if fields is None:
            declared = self._get_vertex_by_name(vertex_name).secondary_identity_names
            raise ValueError(
                f"Vertex '{vertex_name}': no secondary identity matches selector "
                f"{selector!r}. Declared: {declared or '(none)'}"
            )
        return fields

    def properties(self, vertex_name: VertexName) -> list[Property]:
        """Vertex properties as Property objects."""

        vertex = self._get_vertex_by_name(vertex_name)

        return vertex.properties

    def property_names(
        self,
        vertex_name: VertexName,
    ) -> list[str]:
        """Vertex property names as strings."""

        vertex = self._get_vertex_by_name(vertex_name)
        return vertex.property_names

    def filters(self, vertex_name: VertexName) -> list[FilterExpression]:
        """Get filter clauses for a vertex.

        Args:
            vertex_name: Name of the vertex

        Returns:
            list[FilterExpression]: List of filter expressions
        """
        m = self._get_vertices_map()
        if vertex_name in m:
            return m[vertex_name].filters
        else:
            return []

    def with_vertices(self, vertices: Sequence[Vertex]) -> VertexConfig:
        """A config over *vertices* that keeps this one's other settings."""
        return VertexConfig(
            vertices=tuple(vertices),
            force_types=dict(self.force_types),
            identity_from_all_properties=self.identity_from_all_properties,
        )

    def without_vertices(self, names: Collection[str]) -> VertexConfig:
        """A config without the vertices named in *names*."""
        return self.with_vertices([v for v in self.vertices if v.name not in names])

    def __getitem__(self, key: str) -> Vertex:
        """Get vertex configuration by name.

        Args:
            key: Vertex name

        Returns:
            Vertex: Vertex configuration

        Raises:
            KeyError: If vertex is not found
        """
        m = self._get_vertices_map()
        if key in m:
            return m[key]
        else:
            raise KeyError(f"Vertex {key} absent")

    def finish_init(self) -> None:
        """Normalize, then validate."""
        self.normalize()
        self.validate()
