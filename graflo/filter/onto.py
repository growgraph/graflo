"""Filter expression system for database queries.

This module provides a flexible system for creating and evaluating filter expressions
that can be translated into different database query languages (AQL, Cypher, Python).
It includes classes for logical operators, comparison operators, and filter clauses.

Key Components:
    - LogicalOperator: Enum for logical operations (AND, OR, NOT, IMPLICATION)
    - ComparisonOperator: Enum for comparison operations (==, !=, >, <, etc.)
    - FilterExpression: Unified filter expression (discriminated: kind="leaf" or kind="composite")

Example:
    >>> expr = FilterExpression.from_dict({
    ...     "AND": [
    ...         {"field": "age", "cmp_operator": ">=", "value": 18},
    ...         {"field": "status", "cmp_operator": "==", "value": "active"}
    ...     ]
    ... })
    >>> # Converts to: "age >= 18 AND status == 'active'"
"""

from __future__ import annotations

import logging
import math
import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time
from types import MappingProxyType
from typing import Any, ClassVar, Literal, Self, cast

from pydantic import Field, field_validator, model_validator

from graflo.architecture.base import LIFT_RENAMED, ConfigBaseModel, read_renamed
from graflo.onto import BaseEnum, ExpressionFlavor

logger = logging.getLogger(__name__)


class LogicalOperator(BaseEnum):
    """Logical operators for combining filter conditions.

    Attributes:
        AND: Logical AND operation
        OR: Logical OR operation
        NOT: Logical NOT operation
        IMPLICATION: Logical IF-THEN operation
    """

    AND = "AND"
    OR = "OR"
    NOT = "NOT"
    IMPLICATION = "IF_THEN"


def implication(ops: Sequence[bool]) -> bool:
    """Evaluate logical implication (IF-THEN).

    Args:
        ops: Tuple of (antecedent, consequent)

    Returns:
        bool: True if antecedent is False or consequent is True
    """
    a, b = ops
    return b if a else True


OperatorMapping = MappingProxyType(
    {
        LogicalOperator.AND: all,
        LogicalOperator.OR: any,
        LogicalOperator.IMPLICATION: implication,
    }
)

_LOGICAL_OPERATOR_JSON_VALUES: frozenset[str] = frozenset(
    m.value for m in LogicalOperator
)


class ComparisonOperator(BaseEnum):
    """Comparison operators of a filter leaf.

    Attributes:
        NEQ: Not equal (!=)
        EQ: Equal (==)
        GE: Greater than or equal (>=)
        LE: Less than or equal (<=)
        GT: Greater than (>)
        LT: Less than (<)
        IN: Membership test (IN)
        ANY_IN: A list property shares at least one member with the value list.
            Rendered for Cypher and evaluated in Python; other flavors refuse it.
        IS_NULL: Null check (IS NULL)
        IS_NOT_NULL: Non-null check (IS NOT NULL)
    """

    NEQ = "!="
    EQ = "=="
    GE = ">="
    LE = "<="
    GT = ">"
    LT = "<"
    IN = "IN"
    ANY_IN = "ANY_IN"
    IS_NULL = "IS_NULL"
    IS_NOT_NULL = "IS_NOT_NULL"


#: Flavors that render :attr:`ComparisonOperator.ANY_IN`.
_ANY_IN_FLAVORS: frozenset[ExpressionFlavor] = frozenset(
    {
        ExpressionFlavor.AQL,
        ExpressionFlavor.CYPHER,
        ExpressionFlavor.GSQL,
        ExpressionFlavor.PYTHON,
        ExpressionFlavor.SQL,
    }
)


DUNDER_TO_CMP: MappingProxyType[str, ComparisonOperator] = MappingProxyType(
    {
        "__eq__": ComparisonOperator.EQ,
        "__ne__": ComparisonOperator.NEQ,
        "__gt__": ComparisonOperator.GT,
        "__lt__": ComparisonOperator.LT,
        "__ge__": ComparisonOperator.GE,
        "__le__": ComparisonOperator.LE,
    }
)

#: Keys a leaf entry may carry.
_LEAF_KEYS: frozenset[str] = frozenset(
    {"kind", "property", "value", "cmp_operator", "unary_op"}
)

_FOO_REMOVED = (
    "filter key `foo` was removed: name the comparison with `cmp_operator` "
    "(for example `cmp_operator: GT`)"
)


def _leaf_operator_refused(operator: Any) -> ValueError:
    """A leaf names its comparison with ``cmp_operator``; ``operator`` is logical."""
    cmp = DUNDER_TO_CMP.get(operator) if isinstance(operator, str) else None
    hint = f"`cmp_operator: '{cmp.value}'`" if cmp is not None else "`cmp_operator`"
    return ValueError(
        f"a filter leaf names its comparison with {hint}, not `operator: "
        f"{operator}`; `operator` is the logical operator of a composite filter"
    )


#: Inverse of :data:`DUNDER_TO_CMP`, so expressions authored in list form
#: (``["==", value, field]``) — which carry no ``unary_op`` — can still be
#: evaluated in Python, like every other flavor renders them.
CMP_TO_DUNDER: MappingProxyType[ComparisonOperator, str] = MappingProxyType(
    {cmp: dunder for dunder, cmp in DUNDER_TO_CMP.items()}
)


#: A field name every query language reads as a bare property name.
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

#: Characters a string literal writes as an escape, in every graph query language.
_LITERAL_ESCAPES = {"\\": "\\\\", '"': '\\"', "\n": "\\n", "\r": "\\r", "\t": "\\t"}
_LITERAL_ESCAPED = re.compile(r'[\\"\n\r\t]')
#: Control characters with no escape common to those languages.
_UNWRITABLE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


class BoundParams:
    """Values a rendered filter names by placeholder, for the driver to bind.

    Pass one instance per query as ``params=`` to every filter rendered into
    it, and the query's :attr:`values` to the driver: placeholder names run on
    across filters. nGQL and GSQL bind only the values their drivers take (a
    string, a finite number, a boolean, a list of those; GSQL a non-empty list
    of strings or of integers) and write any other as an escaped literal; a
    REST++ filter binds nothing. *placeholder* overrides the flavor's form, as
    a format string taking the name: ``":{}"`` for a SQLAlchemy ``text()``
    statement.
    """

    _PLACEHOLDERS: Mapping[ExpressionFlavor, str] = MappingProxyType(
        {
            ExpressionFlavor.AQL: "@{}",
            ExpressionFlavor.CYPHER: "${}",
            ExpressionFlavor.NGQL: "${}",
            # A GSQL query parameter is named bare.
            ExpressionFlavor.GSQL: "{}",
            ExpressionFlavor.SQL: "%({})s",
        }
    )

    def __init__(
        self,
        kind: ExpressionFlavor,
        prefix: str = "f",
        *,
        placeholder: str | None = None,
    ) -> None:
        if kind not in self._PLACEHOLDERS:
            raise ValueError(f"{kind} filters take no bound parameters")
        self.kind = kind
        self._prefix = prefix
        self._placeholder = placeholder or self._PLACEHOLDERS[kind]
        self.values: dict[str, Any] = {}

    def bind(self, value: Any) -> str:
        """Record *value* and return the placeholder that names it."""
        name = f"{self._prefix}{len(self.values)}"
        self.values[name] = value
        return self._placeholder.format(name)


_INT64 = range(-(2**63), 2**63)


def _graph_bindable(value: Any, kind: ExpressionFlavor) -> bool:
    """Whether the nGQL or GSQL driver binds *value* as it is."""
    if isinstance(value, (bool, str)):
        return True
    if isinstance(value, int):
        return value in _INT64
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, (list, tuple)):
        if kind == ExpressionFlavor.NGQL:
            return all(_graph_bindable(v, kind) for v in value)
        # A GSQL SET parameter has one element type and is declared from it.
        return bool(value) and (
            all(isinstance(v, str) for v in value)
            or all(
                isinstance(v, int) and not isinstance(v, bool) and v in _INT64
                for v in value
            )
        )
    return False


def _iso(value: Any) -> Any:
    """A date or time as its ISO text, as a literal writes it; lists element-wise."""
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [_iso(v) for v in value]
    return value


class FilterExpression(ConfigBaseModel):
    """Unified filter expression (discriminated: leaf or composite).

    - kind="leaf": one property compared (property, cmp_operator, value, optional unary_op).
    - kind="composite": logical combination (operator AND/OR/NOT/IF_THEN, deps).
    """

    RENAMED: ClassVar[Mapping[str, str]] = MappingProxyType({"field": "property"})

    kind: Literal["leaf", "composite"]

    # Leaf members (used when kind="leaf")
    cmp_operator: ComparisonOperator | None = None
    value: list[Any] = Field(default_factory=list)
    property: str | None = None
    unary_op: str | None = (
        None  # the comparison as a Python method name (`__gt__`), for evaluation
    )

    # Composite members (used when kind="composite")
    operator: LogicalOperator | None = None  # AND, OR, NOT, IF_THEN
    deps: list[FilterExpression] = Field(default_factory=list)

    @field_validator("value", mode="before")
    @classmethod
    def value_to_list(cls, v: list[Any] | Any) -> list[Any]:
        """Convert single value to list if necessary. Explicit None becomes [None] for null comparison."""
        if v is None:
            return [None]
        if isinstance(v, list):
            return v
        return [v]

    @model_validator(mode="before")
    @classmethod
    def infer_kind(cls, data: Any) -> Any:
        """Fill a missing ``kind`` from the members; refuse ``operator`` on a leaf."""
        if not isinstance(data, dict):
            return data
        data = dict(data)
        if data.get("kind") == "composite":
            return data

        if data.get("kind") is None:
            op = data.get("operator")
            if isinstance(op, LogicalOperator):
                data["kind"] = "composite"
                return data
            if isinstance(op, str) and op in _LOGICAL_OPERATOR_JSON_VALUES:
                data["kind"] = "composite"
                return data
            deps = data.get("deps")
            if isinstance(deps, list) and len(deps) > 0:
                data["kind"] = "composite"
                return data
            if data.get("cmp_operator") is not None or data.get("property") is not None:
                data["kind"] = "leaf"

        if "foo" in data:
            raise ValueError(_FOO_REMOVED)
        if data.get("kind") == "leaf" and data.get("operator") is not None:
            raise _leaf_operator_refused(data["operator"])
        return data

    @model_validator(mode="after")
    def check_discriminated_shape(self) -> FilterExpression:
        """Enforce exactly one shape per kind and normalise null-check operators."""
        if self.kind == "leaf":
            if self.operator is not None or self.deps:
                raise ValueError("leaf expression must not have operator or deps")
            if self.cmp_operator is None and self.unary_op is None:
                raise ValueError(
                    "leaf expression requires cmp_operator or unary_op"
                    + (f" (property {self.property!r})" if self.property else "")
                )
            # IS_NULL / IS_NOT_NULL are unary; clear any spurious value list
            if self.cmp_operator in (
                ComparisonOperator.IS_NULL,
                ComparisonOperator.IS_NOT_NULL,
            ):
                object.__setattr__(self, "value", [])
        else:
            if self.operator is None:
                raise ValueError("composite expression must have operator")
        return self

    @field_validator("deps", mode="before")
    @classmethod
    def parse_deps(cls, v: list[Any]) -> list[Any]:
        """Parse dict/list items into FilterExpression instances."""
        if not isinstance(v, list):
            return v
        result = []
        for item in v:
            if isinstance(item, (dict, list)):
                # Not `from_dict`: a serialized expression (`kind` / `operator`
                # + `deps`) has to come back as the expression it was.
                result.append(parse_filter_expression(item))
            else:
                result.append(item)
        return result

    @classmethod
    def from_list(cls, current: list[Any]) -> FilterExpression:
        """Build a leaf expression from list form [cmp_operator, value, field?, unary_op?]."""
        cmp_operator = current[0]
        value = current[1]
        field = current[2] if len(current) > 2 else None
        unary_op = current[3] if len(current) > 3 else None
        return cls(
            kind="leaf",
            cmp_operator=cmp_operator,
            value=value,
            property=field,
            unary_op=unary_op,
        )

    @classmethod
    def from_dict(
        cls, data: dict[str, Any] | list[Any], context: Mapping[str, Any] | None = None
    ) -> Self:
        """Create a filter expression from a dictionary or list.

        Returns FilterExpression (leaf or composite). LSP-compliant: return type is Self.
        *context* is the validation context of the document being read.
        """
        if isinstance(data, list):
            if data[0] in ComparisonOperator:
                return cast(Self, cls.from_list(data))
            elif data[0] in LogicalOperator:
                return cls(kind="composite", operator=data[0], deps=data[1])
            raise ValueError(
                f"filter list must start with a comparison or logical operator, "
                f"got {data[0]!r}"
            )
        elif isinstance(data, dict):
            if data.get("kind") is not None:
                return cls.model_validate(data, context=context)
            k = next(iter(data.keys()))
            norm_k = k.upper() if isinstance(k, str) else k
            if norm_k in LogicalOperator:
                if len(data) > 1:
                    raise ValueError(
                        "a logical filter entry takes one logical operator key, "
                        f"got {sorted(str(key) for key in data)}"
                    )
                deps: list[FilterExpression] = [
                    cls.from_dict(v, context) for v in data[k]
                ]
                return cls(
                    kind="composite", operator=LogicalOperator(norm_k), deps=deps
                )
            else:
                # The model is built by hand below, so `extra="forbid"` never
                # sees these keys: an unknown one would be dropped silently.
                data = dict(
                    read_renamed(
                        data,
                        cls.RENAMED,
                        lift=isinstance(context, Mapping)
                        and bool(context.get(LIFT_RENAMED)),
                    )
                )
                if "foo" in data:
                    raise ValueError(_FOO_REMOVED)
                if data.get("operator") is not None:
                    raise _leaf_operator_refused(data["operator"])
                unknown = sorted(str(key) for key in data if key not in _LEAF_KEYS)
                if unknown:
                    raise ValueError(
                        f"unknown filter key(s) {unknown}; a leaf takes "
                        f"{sorted(_LEAF_KEYS - {'kind', 'unary_op'})}, a "
                        f"logical entry one of {sorted(_LOGICAL_OPERATOR_JSON_VALUES)}"
                    )
                return cls(
                    kind="leaf",
                    cmp_operator=data.get("cmp_operator"),
                    value=data.get("value", []),
                    property=data.get("property"),
                    unary_op=data.get("unary_op"),
                )
        raise ValueError(f"expected dict or list, got {type(data)}")

    def rename_properties(self, renames: Mapping[str, str]) -> FilterExpression:
        """This expression with every leaf ``property`` rewritten by *renames*.

        Pure: returns a new expression and leaves this one untouched. Properties
        absent from *renames* keep their name.
        """
        if not renames:
            return self
        if self.kind == "leaf":
            if self.property is None or self.property not in renames:
                return self
            return self.model_copy(update={"property": renames[self.property]})
        return self.model_copy(
            update={"deps": [dep.rename_properties(renames) for dep in self.deps]}
        )

    def uses(self, operator: ComparisonOperator) -> bool:
        """Whether a leaf of this expression compares with *operator*."""
        if self.kind == "leaf":
            return self.cmp_operator == operator
        return any(dep.uses(operator) for dep in self.deps)

    def property_names(self) -> set[str]:
        """Every property a leaf of this expression names."""
        if self.kind == "leaf":
            return {self.property} if self.property is not None else set()
        return set().union(*(dep.property_names() for dep in self.deps))

    def matches(self, doc: Mapping[str, Any]) -> bool:
        """Whether *doc* satisfies the expression, evaluated in Python.

        Prefer this to ``expr(kind=ExpressionFlavor.PYTHON, **doc)``, which
        cannot evaluate a document with a field named ``kind`` or ``doc_name``.
        """
        if self.kind == "leaf":
            return self._cast_python(doc)
        return self._cast_python_composite(doc)

    def __call__(
        self,
        doc_name="doc",
        kind: ExpressionFlavor = ExpressionFlavor.AQL,
        **kwargs,
    ) -> str | bool:
        """Render or evaluate the expression in the target language.

        With ``params=`` a :class:`BoundParams`, values are written as its
        placeholders; without it, as literals. For SQL, ``columns=`` the
        columns of the one table read: a field outside it reads as NULL, as a
        missing property does on a graph backend, so a comparison on it is
        unknown, ``IS NULL`` true and ``IS NOT NULL`` false.
        """
        if self.kind == "leaf":
            return self._call_leaf(doc_name=doc_name, kind=kind, **kwargs)
        return self._call_composite(doc_name=doc_name, kind=kind, **kwargs)

    def _is_null_operator(self) -> bool:
        """Check if this is a null-checking operator (IS_NULL or IS_NOT_NULL)."""
        return self.cmp_operator in (
            ComparisonOperator.IS_NULL,
            ComparisonOperator.IS_NOT_NULL,
        )

    def _call_leaf(
        self,
        doc_name="doc",
        kind: ExpressionFlavor = ExpressionFlavor.AQL,
        **kwargs,
    ) -> str | bool:
        if not self._is_null_operator() and not self.value:
            logger.warning(f"for {self} value is not set : {self.value}")
        if self.cmp_operator is None and kind != ExpressionFlavor.PYTHON:
            raise ValueError(
                "leaf expression requires cmp_operator for non-PYTHON flavor"
            )
        if (
            self.cmp_operator == ComparisonOperator.ANY_IN
            and kind not in _ANY_IN_FLAVORS
        ):
            # Rendered as a scalar comparison it would test something else.
            raise ValueError(f"ANY_IN on {self.property!r} is not supported for {kind}")
        params = _params_for(kind, kwargs)
        if kind == ExpressionFlavor.AQL:
            return self._cast_arango(doc_name, params)
        elif kind == ExpressionFlavor.CYPHER:
            return self._cast_cypher(doc_name, params)
        elif kind == ExpressionFlavor.NGQL:
            return self._cast_ngql(doc_name, params)
        elif kind == ExpressionFlavor.GSQL:
            if doc_name == "":
                if params is not None:
                    raise ValueError("a REST++ filter takes no bound parameters")
                property_types = kwargs.get("property_types")
                return self._cast_restpp(property_types=property_types)
            return self._cast_tigergraph(doc_name, params)
        elif kind == ExpressionFlavor.SQL:
            return self._cast_sql(params, kwargs.get("columns"))
        elif kind == ExpressionFlavor.PYTHON:
            return self._cast_python(kwargs)
        raise ValueError(f"kind {kind} not implemented")

    def _call_composite(
        self,
        doc_name="doc",
        kind: ExpressionFlavor = ExpressionFlavor.AQL,
        **kwargs,
    ) -> str | bool:
        if kind in (
            ExpressionFlavor.AQL,
            ExpressionFlavor.CYPHER,
            ExpressionFlavor.NGQL,
            ExpressionFlavor.GSQL,
            ExpressionFlavor.SQL,
        ):
            return self._cast_generic(
                doc_name=doc_name,
                kind=kind,
                params=_params_for(kind, kwargs),
                columns=kwargs.get("columns"),
            )
        elif kind == ExpressionFlavor.PYTHON:
            return self._cast_python_composite(kwargs)
        raise ValueError(f"kind {kind} not implemented")

    def _in_members(self) -> list[Any]:
        """The members an ``IN`` tests against.

        ``value: [[a, b]]`` names the same set as ``value: [a, b]``.
        """
        if len(self.value) == 1 and isinstance(self.value[0], list):
            return list(self.value[0])
        return list(self.value)

    @staticmethod
    def _graph_literal(value: Any) -> str:
        """One value as a literal of the graph query languages (AQL, Cypher, nGQL, GSQL).

        Raises:
            ValueError: For a value with no literal all of them read the same
                way: a control character other than newline, carriage return
                and tab, a non-finite number, or an object of another type.
        """
        if value is None:
            return "null"
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, int):
            return str(value)
        if isinstance(value, float):
            if not math.isfinite(value):
                raise ValueError(f"{value!r} has no literal in a query")
            return repr(value)
        if isinstance(value, (datetime, date, time)):
            value = value.isoformat()
        if isinstance(value, str):
            if _UNWRITABLE.search(value):
                raise ValueError(
                    f"{value!r} holds a control character with no literal in a query"
                )
            escaped = _LITERAL_ESCAPED.sub(lambda m: _LITERAL_ESCAPES[m.group()], value)
            return f'"{escaped}"'
        if isinstance(value, (list, tuple)):
            return (
                "[" + ", ".join(FilterExpression._graph_literal(v) for v in value) + "]"
            )
        raise ValueError(
            f"a {type(value).__name__} value has no literal in a query: {value!r}"
        )

    @staticmethod
    def _sql_literal(value: Any) -> str:
        """One value as a SQL literal: strings and ISO datetimes single-quoted."""
        if value is None:
            return "null"
        if isinstance(value, (int, float)):
            return str(value)
        escaped = str(value).replace("'", "''")
        return f"'{escaped}'"

    def _cast_value(self, params: BoundParams | None = None) -> str:
        """The compared value: a placeholder of *params*, or a literal without it."""
        if self.cmp_operator in (ComparisonOperator.IN, ComparisonOperator.ANY_IN):
            # Always a list, whatever its length: `x IN "a"` is not membership.
            if params is not None:
                return params.bind(self._in_members())
            members = ", ".join(self._graph_literal(v) for v in self._in_members())
            return f"[{members}]"
        operand: Any = self.value[0] if len(self.value) == 1 else list(self.value)
        if params is not None:
            return params.bind(operand)
        return self._graph_literal(operand)

    def _cast_graph_value(self, params: BoundParams | None) -> str:
        """The compared value in nGQL or GSQL: bound when the driver takes it, else a literal."""
        if self.cmp_operator in (ComparisonOperator.IN, ComparisonOperator.ANY_IN):
            operand: Any = self._in_members()
        else:
            operand = self.value[0] if len(self.value) == 1 else list(self.value)
        operand = _iso(operand)
        if params is not None and _graph_bindable(operand, params.kind):
            return params.bind(operand)
        return self._cast_value()

    def _query_unary_op(self) -> str | None:
        """``unary_op`` as query text, or ``None`` when it only spells ``cmp_operator``.

        A dunder (``__eq__``) is the Python spelling of the comparison; the
        query languages write the comparison itself.
        """
        if self.unary_op is None or self.unary_op in DUNDER_TO_CMP:
            return None
        return self.unary_op

    def _dotted(self, doc_name: str, flavor: str) -> str:
        """``doc.field`` for the dot-access languages, the field never as query text.

        An identifier is written as is; any other name is backtick-quoted
        (Cypher, nGQL) or refused (GSQL, which has no quoting; nGQL for a name
        holding a backtick, which it cannot escape), so a field name can never
        close the property access and add a condition of its own.
        """
        field = self.property or ""
        if _IDENTIFIER.fullmatch(field):
            return f"{doc_name}.{field}"
        if flavor == "gsql":
            raise ValueError(f"field {field!r} cannot be written in GSQL")
        if flavor == "ngql" and "`" in field:
            raise ValueError(
                f"field {field!r} holds a backtick, which nGQL cannot quote"
            )
        return f"{doc_name}.`{field.replace('`', '``')}`"

    def _cast_arango(self, doc_name: str, params: BoundParams | None = None) -> str:
        if self.cmp_operator == ComparisonOperator.IS_NULL:
            return f"{doc_name}[{self._graph_literal(self.property)}] == null"
        if self.cmp_operator == ComparisonOperator.IS_NOT_NULL:
            return f"{doc_name}[{self._graph_literal(self.property)}] != null"
        const = self._cast_value(params)
        if self.cmp_operator == ComparisonOperator.ANY_IN:
            if self.property is None:
                raise ValueError("ANY_IN needs a `property`")
            # A missing list holds no member, so it never matches.
            stored = f"{doc_name}[{self._graph_literal(self.property)}]"
            return f"({stored} || []) ANY IN {const}"
        lemma = f"{self.cmp_operator} {const}"
        if self._query_unary_op() is not None:
            lemma = f"{self._query_unary_op()} {lemma}"
        if self.property is not None:
            lemma = f"{doc_name}[{self._graph_literal(self.property)}] {lemma}"
        return lemma

    def _cast_cypher(self, doc_name: str, params: BoundParams | None = None) -> str:
        if self.cmp_operator == ComparisonOperator.IS_NULL:
            return f"{self._dotted(doc_name, 'cypher')} IS NULL"
        if self.cmp_operator == ComparisonOperator.IS_NOT_NULL:
            return f"{self._dotted(doc_name, 'cypher')} IS NOT NULL"
        const = self._cast_value(params)
        if self.cmp_operator == ComparisonOperator.ANY_IN:
            if self.property is None:
                raise ValueError("ANY_IN needs a `property`")
            # A missing list holds no member, so it never matches.
            return (
                f"any(_any_in IN coalesce({self._dotted(doc_name, 'cypher')}, []) "
                f"WHERE _any_in IN {const})"
            )
        cmp_op = (
            "=" if self.cmp_operator == ComparisonOperator.EQ else self.cmp_operator
        )
        lemma = f"{cmp_op} {const}"
        if self._query_unary_op() is not None:
            lemma = f"{self._query_unary_op()} {lemma}"
        if self.property is not None:
            lemma = f"{self._dotted(doc_name, 'cypher')} {lemma}"
        return lemma

    def _cast_ngql(self, doc_name: str, params: BoundParams | None = None) -> str:
        """Render leaf as nGQL expression (NebulaGraph 3.x).

        Uses dot-access like Cypher but keeps ``==`` for equality (nGQL standard).
        The caller passes *doc_name* as ``"v.TagName"`` so property access becomes
        ``v.TagName.field``.
        """
        if self.cmp_operator == ComparisonOperator.IS_NULL:
            return f"{self._dotted(doc_name, 'ngql')} IS EMPTY"
        if self.cmp_operator == ComparisonOperator.IS_NOT_NULL:
            return f"{self._dotted(doc_name, 'ngql')} IS NOT EMPTY"
        const = self._cast_graph_value(params)
        lemma = f"{self.cmp_operator} {const}"
        if self._query_unary_op() is not None:
            lemma = f"{self._query_unary_op()} {lemma}"
        if self.property is not None:
            lemma = f"{self._dotted(doc_name, 'ngql')} {lemma}"
        return lemma

    def _cast_tigergraph(self, doc_name: str, params: BoundParams | None = None) -> str:
        if self.cmp_operator == ComparisonOperator.ANY_IN:
            # Written as integer literals, which need no escaping.
            members = self._in_members()
            if not all(isinstance(v, int) and not isinstance(v, bool) for v in members):
                raise ValueError(
                    f"ANY_IN on {self.property!r} takes integers in GSQL, not {members!r}"
                )
            stored = self._dotted(doc_name, "gsql")
            if not members:
                return "false"
            # ``member IN list``, not ``list.contains(member)``: interpreted
            # queries, which every guarded read runs as, refuse ``contains``.
            tests = " OR ".join(f"{int(v)} IN {stored}" for v in members)
            return f"({tests})"
        if self.cmp_operator == ComparisonOperator.IS_NULL:
            return f"{self._dotted(doc_name, 'gsql')} IS NULL"
        if self.cmp_operator == ComparisonOperator.IS_NOT_NULL:
            return f"{self._dotted(doc_name, 'gsql')} IS NOT NULL"
        const = self._cast_graph_value(params)
        cmp_op = (
            "==" if self.cmp_operator == ComparisonOperator.EQ else self.cmp_operator
        )
        lemma = f"{cmp_op} {const}"
        if self._query_unary_op() is not None:
            lemma = f"{self._query_unary_op()} {lemma}"
        if self.property is not None:
            lemma = f"{self._dotted(doc_name, 'gsql')} {lemma}"
        return lemma

    @staticmethod
    def _quote_sql_field(field: str) -> str:
        """Quote a SQL field name, handling dotted alias.column references.

        ``record_id``   -> ``"record_id"``
        ``s.record_id`` -> ``s."record_id"``
        """
        if "." in field:
            alias, col = field.split(".", 1)
            return f'{alias}."{col}"'
        return f'"{field}"'

    def _cast_sql(
        self,
        params: BoundParams | None = None,
        columns: frozenset[str] | None = None,
    ) -> str:
        """Render leaf as SQL WHERE fragment: \"column\" op value.

        Values are placeholders of *params*, or without it literals with
        strings and dates single-quoted. A field outside *columns* reads as
        NULL.
        """
        if not self.property:
            # An empty fragment would be dropped from the WHERE clause, and the
            # query would run without the condition.
            raise ValueError(
                f"a SQL condition needs a column: {self.cmp_operator} {self.value}"
            )
        if columns is not None and self.property not in columns:
            if self.cmp_operator == ComparisonOperator.IS_NULL:
                return "TRUE"
            if self.cmp_operator == ComparisonOperator.IS_NOT_NULL:
                return "FALSE"
            return "NULL"
        quoted = self._quote_sql_field(self.property)
        if self.cmp_operator == ComparisonOperator.IS_NULL:
            return f"{quoted} IS NULL"
        if self.cmp_operator == ComparisonOperator.IS_NOT_NULL:
            return f"{quoted} IS NOT NULL"
        if self.cmp_operator == ComparisonOperator.ANY_IN:
            return f"{quoted} && {self._sql_array(params)}"
        if self.cmp_operator == ComparisonOperator.IN:
            members = self._in_members()
            if not members:
                raise ValueError(f"IN on {self.property!r} needs at least one value")
            if params is not None:
                rendered = ", ".join(params.bind(v) for v in members)
            else:
                rendered = ", ".join(self._sql_literal(v) for v in members)
            return f"{quoted} IN ({rendered})"
        if self.cmp_operator == ComparisonOperator.EQ:
            op_str = "="
        elif self.cmp_operator == ComparisonOperator.NEQ:
            op_str = "!="
        elif self.cmp_operator in (
            ComparisonOperator.GT,
            ComparisonOperator.LT,
            ComparisonOperator.GE,
            ComparisonOperator.LE,
        ):
            op_str = str(self.cmp_operator)
        else:
            op_str = str(self.cmp_operator)
        value = self.value[0] if self.value else None
        if params is not None:
            return f"{quoted} {op_str} {params.bind(value)}"
        return f"{quoted} {op_str} {self._sql_literal(value)}"

    def _sql_array(self, params: BoundParams | None) -> str:
        """The ``ANY_IN`` members as a typed PostgreSQL array.

        ``&&`` compares arrays of one element type, so the array is cast to the
        column's: ``bigint[]`` for integers, ``text[]`` for strings.
        """
        members = self._in_members()
        if all(isinstance(v, int) and not isinstance(v, bool) for v in members):
            cast = "bigint[]"
        elif all(isinstance(v, str) for v in members):
            cast = "text[]"
        else:
            raise ValueError(
                f"ANY_IN on {self.property!r} takes integers or strings in SQL, "
                f"not {members!r}"
            )
        if params is not None:
            # CAST, not ``::``: a ``:name`` placeholder followed by ``::`` is
            # not read as a parameter.
            return f"CAST({params.bind(list(members))} AS {cast})"
        rendered = ", ".join(self._sql_literal(v) for v in members)
        return f"ARRAY[{rendered}]::{cast}"

    def _cast_restpp(self, property_types: dict[str, Any] | None = None) -> str:
        if not self.property:
            return ""
        if self.cmp_operator == ComparisonOperator.IS_NULL:
            return f'{self.property}=""'
        if self.cmp_operator == ComparisonOperator.IS_NOT_NULL:
            return f'{self.property}!=""'
        if self.cmp_operator in (ComparisonOperator.IN, ComparisonOperator.ANY_IN):
            # The REST filter syntax compares one attribute with one value.
            raise ValueError(
                f"{self.cmp_operator} on {self.property!r} is not expressible as a "
                "TigerGraph REST filter"
            )
        if self.cmp_operator == ComparisonOperator.EQ:
            op_str = "="
        elif self.cmp_operator == ComparisonOperator.NEQ:
            op_str = "!="
        elif self.cmp_operator == ComparisonOperator.GT:
            op_str = ">"
        elif self.cmp_operator == ComparisonOperator.LT:
            op_str = "<"
        elif self.cmp_operator == ComparisonOperator.GE:
            op_str = ">="
        elif self.cmp_operator == ComparisonOperator.LE:
            op_str = "<="
        else:
            op_str = str(self.cmp_operator)
        value = self.value[0] if self.value else None
        if value is None:
            value_str = "null"
        elif isinstance(value, (int, float)):
            value_str = str(value)
        elif isinstance(value, str):
            if '"' in value or "," in value:
                # A comma separates REST filter conditions and a quote ends the
                # value; there is no escape for either.
                raise ValueError(
                    f"{value!r} cannot be written in a TigerGraph REST filter"
                )
            is_string_field = True
            if property_types and self.property in property_types:
                field_type = property_types[self.property]
                field_type_str = (
                    field_type.value
                    if hasattr(field_type, "value")
                    else str(field_type).upper()
                )
                if field_type_str in ("INT", "UINT", "FLOAT", "DOUBLE"):
                    is_string_field = False
            value_str = f'"{value}"' if is_string_field else str(value)
        else:
            value_str = str(value)
        return f"{self.property}{op_str}{value_str}"

    def _cast_python(self, doc: Mapping[str, Any]) -> bool:
        if self.property is None:
            return False
        field_val = doc.get(self.property)
        if self.cmp_operator == ComparisonOperator.IS_NULL:
            return field_val is None
        if self.cmp_operator == ComparisonOperator.IS_NOT_NULL:
            return field_val is not None
        if field_val is None:
            return False
        if self.cmp_operator == ComparisonOperator.IN:
            return field_val in self._in_members()
        if self.cmp_operator == ComparisonOperator.ANY_IN:
            if not isinstance(field_val, (list, tuple, set, frozenset)):
                return False
            members = self._in_members()
            return any(item in members for item in field_val)
        # List-form expressions (["==", value, field]) carry no unary_op; fall
        # back to the dunder implied by cmp_operator so they evaluate the same
        # way they render.
        dunder = self.unary_op
        if dunder is None and self.cmp_operator is not None:
            dunder = CMP_TO_DUNDER.get(self.cmp_operator)
        if dunder is None or not self.value:
            return False
        comparison = getattr(field_val, dunder, None)
        if comparison is None:
            return False
        result = comparison(self.value[0])
        return result is True

    @staticmethod
    def _wrap_composite_operand(
        dep: FilterExpression, rendered: str, kind: ExpressionFlavor
    ) -> str:
        """Parenthesize nested composite operands so precedence is explicit.

        Every target language binds AND tighter than OR, so an unparenthesized
        ``AND[OR[a, b], c]`` silently means ``a OR (b AND c)``. Wrapping nested
        composites keeps the rendered predicate faithful to the expression tree
        on all flavors.
        """
        if (
            kind
            in (
                ExpressionFlavor.SQL,
                ExpressionFlavor.CYPHER,
                ExpressionFlavor.AQL,
                ExpressionFlavor.NGQL,
                ExpressionFlavor.GSQL,
            )
            and dep.kind == "composite"
        ):
            return f"({rendered})"
        return rendered

    def _render_dep(
        self,
        dep: FilterExpression,
        doc_name: str,
        kind: ExpressionFlavor,
        params: BoundParams | None = None,
        columns: frozenset[str] | None = None,
    ) -> str:
        extra = {} if columns is None else {"columns": columns}
        rendered = str(dep(kind=kind, doc_name=doc_name, params=params, **extra))
        return self._wrap_composite_operand(dep, rendered, kind)

    def _cast_generic(
        self,
        doc_name: str,
        kind: ExpressionFlavor,
        params: BoundParams | None = None,
        columns: frozenset[str] | None = None,
    ) -> str:
        if self.operator is None:
            raise ValueError("composite expression requires operator")
        if (
            kind == ExpressionFlavor.SQL
            and self.operator == LogicalOperator.IMPLICATION
        ):
            if len(self.deps) != 2:
                raise ValueError("IF_THEN composite requires exactly 2 deps")
            antecedent = self._render_dep(self.deps[0], doc_name, kind, params, columns)
            consequent = self._render_dep(self.deps[1], doc_name, kind, params, columns)
            return f"(NOT ({antecedent}) OR ({consequent}))"
        if len(self.deps) == 1:
            if self.operator == LogicalOperator.NOT:
                result = self._render_dep(self.deps[0], doc_name, kind, params, columns)
                if doc_name == "" and kind == ExpressionFlavor.GSQL:
                    return f"!{result}"
                return f"NOT {result}"
            raise ValueError(
                f" length of deps = {len(self.deps)} but operator is not {LogicalOperator.NOT}"
            )
        deps_str_cast = [
            self._render_dep(dep, doc_name, kind, params, columns) for dep in self.deps
        ]
        if doc_name == "" and kind == ExpressionFlavor.GSQL:
            if self.operator == LogicalOperator.AND:
                return " && ".join(deps_str_cast)
            if self.operator == LogicalOperator.OR:
                return " || ".join(deps_str_cast)
        return f" {self.operator} ".join(deps_str_cast)

    def _cast_python_composite(self, doc: Mapping[str, Any]) -> bool:
        if self.operator is None:
            raise ValueError("composite expression requires operator")
        if len(self.deps) == 1:
            if self.operator == LogicalOperator.NOT:
                return not self.deps[0].matches(doc)
            raise ValueError(
                f" length of deps = {len(self.deps)} but operator is not {LogicalOperator.NOT}"
            )
        return OperatorMapping[self.operator]([dep.matches(doc) for dep in self.deps])


def _params_for(
    kind: ExpressionFlavor, kwargs: Mapping[str, Any]
) -> BoundParams | None:
    """The ``params=`` of a render call, checked against the flavor rendered."""
    params = kwargs.get("params")
    if params is None:
        return None
    if not isinstance(params, BoundParams) or params.kind != kind:
        raise ValueError(f"params= must be a BoundParams for {kind}")
    return params


def render_conjunct(
    expr: FilterExpression,
    *,
    kind: ExpressionFlavor,
    doc_name: str = "doc",
    **kwargs: Any,
) -> str:
    """Render *expr* as one operand of an ``AND`` of conditions.

    Callers that collect several conditions and join them with ``AND`` must
    render each through this function. Every target language binds ``AND``
    tighter than ``OR``, so a bare ``a OR b`` beside ``c`` would mean
    ``a OR (b AND c)``; an ``OR`` condition is therefore parenthesised. ``AND``
    and ``NOT`` conditions and single comparisons keep their meaning unwrapped,
    and ``IF_THEN`` renders its own parentheses.
    """
    rendered = str(expr(doc_name=doc_name, kind=kind, **kwargs))
    if expr.kind == "composite" and expr.operator == LogicalOperator.OR:
        return f"({rendered})"
    return rendered


def conjoin(*filters: Any) -> FilterExpression | None:
    """The ``AND`` of every filter given, skipping ``None``.

    Each operand may be a :class:`FilterExpression` or any form
    :func:`parse_filter_expression` reads. Use it to add a trusted read guard to
    a caller's filter before a vertex read.

    Returns:
        None when every operand is None, the single operand when there is one.
    """
    parsed = [parse_filter_expression(f) for f in filters if f is not None]
    if not parsed:
        return None
    if len(parsed) == 1:
        return parsed[0]
    return FilterExpression(kind="composite", operator=LogicalOperator.AND, deps=parsed)


#: The operand key of a leaf in a filter over source records -- a table
#: connector's ``filters``, a view's ``where``: it names a field of the record,
#: where a vertex filter's leaf names a ``property``.
RECORD_OPERAND = "field"


def _with_operand(raw: Any, old: str, new: str) -> Any:
    """*raw*, a filter payload, with each leaf's operand key *old* written *new*."""
    if isinstance(raw, Mapping):
        return {
            (new if key == old else key): (
                value if key == "value" else _with_operand(value, old, new)
            )
            for key, value in raw.items()
        }
    if isinstance(raw, list):
        return [_with_operand(item, old, new) for item in raw]
    return raw


def _refuse_operand(raw: Any, refused: str, written: str) -> None:
    if isinstance(raw, Mapping):
        if refused in raw:
            raise ValueError(
                f"a filter over source records names a field: `{refused}` is "
                f"written `{written}`"
            )
        for key, value in raw.items():
            if key != "value":
                _refuse_operand(value, refused, written)
    elif isinstance(raw, list):
        for item in raw:
            _refuse_operand(item, refused, written)


def parse_record_filter(raw: Any) -> FilterExpression:
    """A filter over source records, its leaves naming a ``field``."""
    if isinstance(raw, FilterExpression):
        return raw
    _refuse_operand(raw, "property", RECORD_OPERAND)
    return parse_filter_expression(_with_operand(raw, RECORD_OPERAND, "property"))


def record_filter_payload(payload: Any) -> Any:
    """A dumped filter over source records, its leaves naming a ``field``."""
    return _with_operand(payload, "property", RECORD_OPERAND)


def parse_filter_expression(
    raw: Any, context: Mapping[str, Any] | None = None
) -> FilterExpression:
    """Parse YAML/JSON/dict/list/filter model into a :class:`FilterExpression`.

    Uses :meth:`FilterExpression.from_dict` for logical shorthand (``OR``, ``AND``,
    ``NOT``, ``IF_THEN`` keys) and leaf shorthand; uses ``model_validate`` for
    discriminated ``kind`` / ``operator`` + ``deps`` payloads. *context* is the
    validation context of the document being read.
    """
    if isinstance(raw, FilterExpression):
        return raw
    if isinstance(raw, dict):
        if raw.get("kind") is not None:
            return FilterExpression.model_validate(raw, context=context)
        keys = list(raw.keys())
        if len(keys) == 1:
            norm_k = keys[0].upper() if isinstance(keys[0], str) else keys[0]
            if norm_k in _LOGICAL_OPERATOR_JSON_VALUES:
                return FilterExpression.from_dict(raw, context)
        if "operator" in raw or "deps" in raw:
            return FilterExpression.model_validate(raw, context=context)
        return FilterExpression.from_dict(raw, context)
    if isinstance(raw, list):
        return FilterExpression.from_dict(raw, context)
    raise ValueError(
        f"expected FilterExpression, dict, or list, got {type(raw).__name__}"
    )
