"""Pydantic models for actor configuration."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import Annotated, Any, Literal, cast

from pydantic import Field as PydanticField
from pydantic import TypeAdapter, field_validator, model_validator

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.contract.ingestion.transform import (
    DressConfig,
    KeySelectionConfig,
    ProtoTransform,
    effective_io,
)
from graflo.architecture.graph_types.edge_derivation import (
    EdgeDerivation,
    EndpointSelector,
)
from graflo.architecture.graph_types.index_config import Weight
from graflo.architecture.schema.edge import _normalize_direct_item
from graflo.architecture.schema.vertex import Property, VertexName
from graflo.onto import EndpointAmbiguityPolicy

from .normalize import normalize_actor_step


def _minimal(
    model: ConfigBaseModel, mode: str, exclude: set[str] | None = None
) -> dict[str, Any]:
    """*model*'s non-default fields by alias, without its ``type`` discriminator."""
    return model.model_dump(
        mode=mode,
        by_alias=True,
        exclude_defaults=True,
        exclude_none=True,
        exclude={"type", *(exclude or ())},
    )


class VertexExtractionOptionsConfig(ConfigBaseModel):
    """Shared field-extraction options for vertex-like actors."""

    from_doc: dict[str, str] | None = PydanticField(
        default=None,
        alias="from",
        description=(
            "Projection: {vertex_field: doc_field}. A doc_field that is not a key "
            "of the document is read as a dot path (fields.status.name); a "
            "missing segment yields None."
        ),
    )
    keep_fields: list[str] | None = PydanticField(
        default=None, description="Optional list of fields to keep"
    )
    extraction_scope: Literal["full", "mapped_only"] | None = PydanticField(
        default=None,
        description=(
            "Field extraction policy. full includes passthrough for remaining "
            "schema properties from the merged observation "
            "(doc + same-location transform buffer); mapped_only limits extraction "
            "to explicit field mappings declared in from. Unset: mapped_only for a "
            "step whose from names an identity or lookup-key field and that is not "
            "the first non-lookup vertex step of its level, full otherwise."
        ),
    )
    role: str | None = PydanticField(
        default=None,
        description=(
            "Optional accumulator slot segment used for storage/addressing. "
            "Vertex-like actors store observations at lindex.extend((role, 0)) when set. "
            "When omitted, actor-specific defaults may apply."
        ),
    )


class VertexActorConfig(VertexExtractionOptionsConfig):
    """Configuration for a VertexActor."""

    type: Literal["vertex"] = PydanticField(
        default="vertex", description="Actor type discriminator"
    )
    vertex: VertexName = PydanticField(
        ..., description="Name of the vertex type to create"
    )
    lookup_only: bool = PydanticField(
        default=False,
        description=(
            "When true the extracted documents are used to locate existing vertices "
            "for edge endpoints but are never written. Set this on edge-only "
            "resources, which reference a vertex without owning it — their documents "
            "typically carry a secondary identity and no primary key, so upserting "
            "them would create keyless duplicates."
        ),
    )
    find: str | None = PydanticField(
        default=None,
        description=(
            "Name of a secondary identity of the vertex class. The record's "
            "properties are written onto the existing vertex found by that "
            "identity; a vertex is never created. With lookup_only: true the "
            "step is a reference by that identity instead and writes nothing."
        ),
    )
    identity_optional: bool = PydanticField(
        default=False,
        description=(
            "When true a record with no value for the fields this step is keyed "
            "by (the identity, or the find fields) has no such vertex: the step "
            "emits nothing for it, so neither the vertex nor its edges are "
            "written, and no keyless document is reported. For a source that "
            "omits the key by contract, such as an account whose email is "
            "hidden. Not allowed on a digest, blank or assigned identity, whose "
            "key the record never carries."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def set_type(cls, data: Any) -> Any:
        if isinstance(data, dict) and "vertex" in data and "type" not in data:
            data = dict(data)
            data["type"] = "vertex"
        return data

    def to_shorthand(self, mode: str = "python") -> dict[str, Any]:
        """``{vertex: name, ...}``, minimal."""
        return {"vertex": self.vertex, **_minimal(self, mode, {"vertex"})}


class TransformGuardConfig(ConfigBaseModel):
    """A guard deciding whether a transform step runs on an observation.

    The step runs only when ``field`` holds one of ``values`` (exact match —
    the same test a ``vertex_router`` applies to its ``type_map`` keys). When
    it does not, the step **writes nothing**: no output, no ``None``. That is
    what makes a guard different from a function returning ``None`` — behind a
    router, which merges the transform buffer into one observation dict, a
    later ``None`` overwrites an earlier real value, whereas a step that did
    not run leaves the value alone. A missing ``field`` fails the guard.
    """

    field: str = PydanticField(
        ...,
        description="Observation field the guard reads (raw document key).",
    )
    values: list[str] = PydanticField(
        ...,
        alias="in",
        min_length=1,
        description="Values of ``field`` that let the step run; exact match.",
    )

    def passes(self, observation: Any) -> bool:
        """Whether *observation* satisfies the guard."""
        if not isinstance(observation, dict):
            return False
        return observation.get(self.field) in self.values


class TransformActorConfig(ConfigBaseModel):
    """Configuration for a TransformActor."""

    type: Literal["transform"] = PydanticField(
        default="transform", description="Actor type discriminator"
    )
    when: TransformGuardConfig | None = PydanticField(
        default=None,
        description=(
            "Optional guard: the step runs only when the observation satisfies "
            "it, and writes nothing otherwise. See TransformGuardConfig."
        ),
    )
    rename: dict[str, str] | None = PydanticField(
        default=None,
        description="Rename mapping in explicit DSL form: transform.rename.",
    )
    call: TransformCallConfig | None = PydanticField(
        default=None,
        description="Function-call configuration in explicit DSL form: transform.call.",
    )

    @model_validator(mode="before")
    @classmethod
    def set_type_and_flatten(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        normalized = normalize_actor_step(cast(dict[str, Any], data))
        if normalized.get("type") != "transform":
            return data
        normalized = dict(normalized)
        call = normalized.get("call")
        if isinstance(call, dict):
            call = dict(call)
            for key in ("input", "output"):
                value = call.get(key)
                if isinstance(value, str):
                    call[key] = [value]
                elif isinstance(value, tuple):
                    call[key] = list(value)
            keys = call.get("keys")
            if isinstance(keys, str):
                call["keys"] = {"mode": "include", "names": [keys]}
            elif isinstance(keys, tuple):
                call["keys"] = {"mode": "include", "names": list(keys)}
            elif isinstance(keys, list):
                call["keys"] = {"mode": "include", "names": keys}
            elif isinstance(keys, dict):
                keys = dict(keys)
                names = keys.get("names")
                if isinstance(names, str):
                    keys["names"] = [names]
                elif isinstance(names, tuple):
                    keys["names"] = list(names)
                call["keys"] = keys
            normalized["call"] = call
        return normalized

    @model_validator(mode="after")
    def validate_mode(self) -> TransformActorConfig:
        enabled = sum([self.rename is not None, self.call is not None])
        if enabled != 1:
            raise ValueError(
                "Transform step must define exactly one of rename or call."
            )
        return self

    def fields_written(
        self, transforms: Mapping[str, ProtoTransform]
    ) -> frozenset[str] | None:
        """The record fields this step writes; ``None`` when they cannot be known.

        Resolved the way the runtime resolves the step: a ``use`` call against
        *transforms* (``ingestion_model.transforms`` by name), then
        :func:`effective_io` -- a ``dress`` writes its key and value, a call
        without ``output`` writes back into its input fields. The ``when``
        guard only reads. Unknown: a key-target call (it renames keys by a
        function), a ``use`` naming no entry, and a call that declares no
        field at all.
        """
        if self.rename is not None:
            return frozenset(self.rename.values())
        call = self.call
        if call is None:
            return None
        named = transforms.get(call.use) if call.use is not None else None
        if call.use is not None and named is None:
            return None
        kwargs = call.transform_kwargs(named)
        if kwargs["target"] == "keys":
            return None
        _, output, _ = effective_io(
            input=kwargs["input"],
            output=kwargs["output"],
            input_groups=kwargs["input_groups"],
            output_groups=kwargs["output_groups"],
            dress=kwargs["dress"],
        )
        written = set(output)
        for group in kwargs["output_groups"]:
            written.update(group)
        return frozenset(written) or None

    def fields_read(
        self, transforms: Mapping[str, ProtoTransform]
    ) -> frozenset[str] | None:
        """The record fields this step reads; ``None`` when it may read any.

        Resolved as :meth:`fields_written` is, plus the ``when`` guard's field.
        Any: a call reading the whole record (no declared input), a key-target
        call selecting all or excluded keys, and a ``use`` naming no entry.
        """
        guard = {self.when.field} if self.when is not None else set()
        if self.rename is not None:
            return frozenset(self.rename) | guard
        call = self.call
        if call is None:
            return None
        named = transforms.get(call.use) if call.use is not None else None
        if call.use is not None and named is None:
            return None
        kwargs = call.transform_kwargs(named)
        if kwargs["target"] == "keys":
            keys = kwargs.get("keys")
            if keys is None or keys.mode != "include":
                return None
            return frozenset(keys.names) | guard
        input_fields, _, _ = effective_io(
            input=kwargs["input"],
            output=kwargs["output"],
            input_groups=kwargs["input_groups"],
            output_groups=kwargs["output_groups"],
            dress=kwargs["dress"],
        )
        read = set(input_fields)
        for group in kwargs["input_groups"]:
            read.update(group)
        return frozenset(read | guard) if read else None

    def renames_keys(self, transforms: Mapping[str, ProtoTransform]) -> bool:
        """Whether this step is a key-target call: it renames keys, never values.

        A ``use`` call is resolved against *transforms*; one naming no entry
        is not known to be a key-target call.
        """
        call = self.call
        if call is None:
            return False
        named = transforms.get(call.use) if call.use is not None else None
        if call.use is not None and named is None:
            return False
        return call.transform_kwargs(named)["target"] == "keys"

    def to_shorthand(self, mode: str = "python") -> dict[str, Any]:
        """``{transform: {...}}``, minimal."""
        return {"transform": _minimal(self, mode)}


class TransformCallConfig(ConfigBaseModel):
    """Explicit function call transform DSL payload."""

    class KeySelectionConfig(ConfigBaseModel):
        """Selection of document keys for key-target transforms."""

        mode: Literal["all", "include", "exclude"] = PydanticField(
            default="all",
            description=(
                "How keys are selected when target='keys': "
                "all=all keys, include=only provided keys, "
                "exclude=all except provided keys."
            ),
        )
        names: list[str] = PydanticField(
            default_factory=list,
            description="Key names used by include/exclude selection modes.",
        )

        @model_validator(mode="after")
        def validate_mode_names(self) -> TransformCallConfig.KeySelectionConfig:
            if self.mode == "all" and self.names:
                raise ValueError(
                    "call.keys.names must be empty when call.keys.mode='all'."
                )
            if self.mode in {"include", "exclude"} and not self.names:
                raise ValueError(
                    "call.keys.names must be provided when call.keys.mode is include/exclude."
                )
            return self

    use: str | None = PydanticField(
        default=None,
        description=(
            "Named transform reference from ingestion_model.transforms. "
            "When provided, module/foo must be omitted."
        ),
    )
    module: str | None = PydanticField(
        default=None, description="Module containing transform function."
    )
    foo: str | None = PydanticField(
        default=None, description="Transform function name in module."
    )
    params: dict[str, Any] = PydanticField(
        default_factory=dict, description="Function call keyword arguments."
    )
    input: list[str] | None = PydanticField(
        default=None, description="Input field names for function execution."
    )
    output: list[str] | None = PydanticField(
        default=None, description="Optional output field names."
    )
    input_groups: list[list[str]] | None = PydanticField(
        default=None,
        description=(
            "Explicit groups of input fields for repeated tuple-style function calls."
        ),
    )
    output_groups: list[list[str]] | None = PydanticField(
        default=None,
        description="Optional output field groups aligned with input_groups.",
    )
    target: Literal["values", "keys"] | None = PydanticField(
        default=None,
        description=(
            "Transform target. Omit with call.use to inherit from ingestion_model.transforms "
            "entry. values=transform input values, keys=transform selected document keys. "
            "Inline calls (no use) default to values when omitted."
        ),
    )
    keys: KeySelectionConfig | None = PydanticField(
        default=None,
        description="Optional key selection for target='keys'.",
    )
    strategy: Literal["single", "each", "all"] | None = PydanticField(
        default=None, description="Execution strategy for function calls."
    )
    dress: DressConfig | None = PydanticField(
        default=None, description="Pivot dressing output for scalar call results."
    )

    @model_validator(mode="before")
    @classmethod
    def normalize_io(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        data = dict(data)
        for key in ("input", "output"):
            value = data.get(key)
            if isinstance(value, str):
                data[key] = [value]
            elif isinstance(value, tuple):
                data[key] = list(value)
        for key in ("input_groups", "output_groups"):
            value = data.get(key)
            if value is None:
                continue
            if isinstance(value, tuple):
                value = list(value)
            if isinstance(value, list):
                normalized_groups: list[Any] = []
                for group in value:
                    if isinstance(group, str):
                        normalized_groups.append([group])
                    elif isinstance(group, tuple):
                        normalized_groups.append(list(group))
                    else:
                        normalized_groups.append(group)
                data[key] = normalized_groups
        keys = data.get("keys")
        if isinstance(keys, str):
            data["keys"] = {"mode": "include", "names": [keys]}
        elif isinstance(keys, tuple):
            data["keys"] = {"mode": "include", "names": list(keys)}
        elif isinstance(keys, list):
            data["keys"] = {"mode": "include", "names": keys}
        elif isinstance(keys, dict):
            keys = dict(keys)
            names = keys.get("names")
            if isinstance(names, str):
                keys["names"] = [names]
            elif isinstance(names, tuple):
                keys["names"] = list(names)
            data["keys"] = keys
        return data

    @model_validator(mode="after")
    def validate_target(self) -> TransformCallConfig:
        if self.use is not None and (self.module is not None or self.foo is not None):
            raise ValueError("call.use cannot be combined with call.module/call.foo.")
        if self.use is None:
            has_inline_callable = self.module is not None or self.foo is not None
            if has_inline_callable and (self.module is None or self.foo is None):
                raise ValueError(
                    "Inline call functions require both call.module and call.foo."
                )
            if not has_inline_callable and self.dress is None:
                raise ValueError(
                    "call must provide either use, both module+foo, or dress shorthand."
                )
            if self.dress is not None and not self.input:
                raise ValueError("dress shorthand requires call.input.")
        if self.use is None:
            effective_target: Literal["values", "keys"] | None = (
                self.target if self.target is not None else "values"
            )
        else:
            effective_target = self.target

        if effective_target == "keys":
            if self.strategy is not None:
                raise ValueError(
                    "call.strategy is not allowed when call.target='keys'; key mode uses implicit per-key execution."
                )
            if self.input:
                raise ValueError(
                    "call.input is not allowed when call.target='keys'; use call.keys selection instead."
                )
            if self.output:
                raise ValueError("call.output is not allowed when call.target='keys'.")
            if self.input_groups:
                raise ValueError(
                    "call.input_groups is not allowed when call.target='keys'."
                )
            if self.output_groups:
                raise ValueError(
                    "call.output_groups is not allowed when call.target='keys'."
                )
            if self.dress is not None:
                raise ValueError("call.dress is not supported when call.target='keys'.")
        elif effective_target == "values" and self.keys is not None:
            raise ValueError("call.keys can only be used when call.target='keys'.")
        if self.input is not None and self.input_groups is not None:
            raise ValueError(
                "Provide either call.input or call.input_groups, not both."
            )
        if self.output_groups is not None and self.input_groups is None:
            raise ValueError("call.output_groups requires call.input_groups.")
        if self.input_groups is not None:
            if self.strategy not in {None, "single"}:
                raise ValueError(
                    "call.input_groups does not support call.strategy. "
                    "Grouped mode is an explicit repeated execution."
                )
            if self.dress is not None:
                raise ValueError("call.input_groups is not compatible with call.dress.")
            if self.output is not None and self.output_groups is not None:
                raise ValueError(
                    "Provide either call.output or call.output_groups for grouped calls, not both."
                )
            if self.output_groups is not None and len(self.output_groups) != len(
                self.input_groups
            ):
                raise ValueError(
                    "call.output_groups must have the same number of groups as call.input_groups."
                )
            if self.output is not None and len(self.output) != len(self.input_groups):
                raise ValueError(
                    "For grouped scalar outputs, call.output length must equal number of call.input_groups."
                )
        if self.strategy == "all" and self.input:
            raise ValueError("call.strategy='all' does not accept call.input.")
        if self.strategy == "all" and self.input_groups:
            raise ValueError("call.strategy='all' does not accept call.input_groups.")
        return self

    def transform_kwargs(self, named: ProtoTransform | None = None) -> dict[str, Any]:
        """The :class:`Transform` arguments this call runs with.

        An inline call (no ``use``) stands alone. A ``use`` call takes its
        function from *named*, the ``ingestion_model.transforms`` entry it
        names; the call's own params, dress, target, input, output and groups
        override the entry's.

        Raises:
            ValueError: ``use`` without *named*, or a call whose input, output,
                groups or dress conflict with an effective key target.
        """
        if self.use is None:
            kwargs: dict[str, Any] = {
                "name": None,
                "params": self.params,
                "module": self.module,
                "foo": self.foo,
                "input": tuple(self.input or ()),
                "output": tuple(self.output or ()),
                "input_groups": tuple(tuple(g) for g in self.input_groups or ()),
                "output_groups": tuple(tuple(g) for g in self.output_groups or ()),
                "dress": self.dress,
                "strategy": self.strategy or "single",
                "target": self.target if self.target is not None else "values",
            }
            if self.keys is not None:
                kwargs["keys"] = KeySelectionConfig.model_validate(
                    self.keys.model_dump()
                )
            return kwargs
        if named is None:
            raise ValueError(f"call.use {self.use!r} needs its named transform")
        return self._merged_with(named)

    def _merged_with(self, pt: ProtoTransform) -> dict[str, Any]:
        next_params = self.params if self.params else pt.params
        next_dress = self.dress if self.dress is not None else pt.dress
        next_target = self.target if self.target is not None else pt.target

        next_input: tuple[str, ...]
        next_output: tuple[str, ...]
        next_input_groups: tuple[tuple[str, ...], ...]
        next_output_groups: tuple[tuple[str, ...], ...]
        if next_target == "keys":
            if self.input or self.output or self.input_groups or self.output_groups:
                raise ValueError(
                    "call.input, call.output, call.input_groups, and call.output_groups "
                    "cannot be used when the effective transform target is keys "
                    "(from call.target or the named ingestion_model.transforms entry)."
                )
            if self.dress is not None:
                raise ValueError("call.dress is not supported when target='keys'.")
            if self.strategy is not None and self.strategy != "single":
                raise ValueError(
                    "call.strategy is not allowed when target='keys'; "
                    "key mode uses implicit per-key execution."
                )
            next_input, next_output = (), ()
            next_input_groups, next_output_groups = (), ()
        else:
            next_input_groups = (
                tuple(tuple(g) for g in self.input_groups)
                if self.input_groups
                else pt.input_groups
            )
            next_output_groups = (
                tuple(tuple(g) for g in self.output_groups)
                if self.output_groups
                else pt.output_groups
            )
            if next_input_groups:
                next_input = ()
                # An explicit grouped override does not inherit the entry's
                # output, which belongs to a different shape.
                if self.input_groups:
                    next_output_groups = (
                        tuple(tuple(g) for g in self.output_groups)
                        if self.output_groups
                        else ()
                    )
                    next_output = tuple(self.output) if self.output else ()
                elif next_dress is not None:
                    next_output = (next_dress.key, next_dress.value)
                else:
                    next_output = tuple(self.output) if self.output else pt.output
            else:
                next_input = tuple(self.input) if self.input else pt.input
                if next_dress is not None:
                    next_output = (next_dress.key, next_dress.value)
                else:
                    next_output = tuple(self.output) if self.output else pt.output

        return {
            "dress": next_dress,
            "name": self.use,
            "module": pt.module,
            "foo": pt.foo,
            "params": next_params,
            "input": next_input,
            "output": next_output,
            "input_groups": next_input_groups,
            "output_groups": next_output_groups,
            "strategy": self.strategy or "single",
            "target": next_target,
            "keys": (
                KeySelectionConfig.model_validate(self.keys.model_dump())
                if self.keys is not None
                else pt.keys.model_copy(deep=True)
            ),
        }


class EdgeEndpointMatchOptionsConfig(ConfigBaseModel):
    """How an edge step locates its endpoint vertices.

    By default both endpoints are matched on the vertex's primary ``identity``,
    which is what every edge step has always done. Selecting a secondary
    identity instead lets an edge-only source reference endpoints by a business
    key. The choice is per endpoint, so source and target may differ.

    An endpoint filled by a ``vertex_router`` role takes records of several
    classes, which need not share a secondary identity. The per-class form,
    ``{Class: selector}``, names one per class; a class it does not name is
    matched on its primary identity.
    """

    source_match: EndpointSelector | None = PydanticField(
        default=None,
        description=(
            "Which identity to match the source endpoint on: omitted or 'identity' "
            "for the primary identity (default), a declared secondary identity name, "
            "an explicit field list equal to a declared secondary identity, or "
            "'secondary' when the vertex declares exactly one. For an endpoint of "
            "several classes, a mapping {class: selector}; unnamed classes match "
            "on their primary identity."
        ),
    )
    target_match: EndpointSelector | None = PydanticField(
        default=None,
        description="Same as source_match, for the target endpoint.",
    )
    on_ambiguous: EndpointAmbiguityPolicy | None = PydanticField(
        default=None,
        description=(
            "Override for this step when a secondary identity matches several "
            "vertices. Inherits ingestion_model.endpoints_on_ambiguous when unset. "
            "Has no effect on endpoints matched by primary identity."
        ),
    )

    @model_validator(mode="after")
    def _per_class_selectors_name_a_class(self) -> EdgeEndpointMatchOptionsConfig:
        for name in ("source_match", "target_match"):
            if getattr(self, name) == {}:
                raise ValueError(
                    f"{name}: a per-class selector must name at least one class; "
                    "omit it to match on the primary identity"
                )
        return self


class EdgeLinkConfig(EdgeEndpointMatchOptionsConfig):
    """One intent in a multi-link edge step.

    Each item in an ``EdgeActorConfig.links`` list describes one source→target→relation
    binding to emit per document. Equivalent to a single-intent ``edge`` step without the
    ``links`` field itself.

    Slot resolution uses role-first semantics (``source_role`` / ``target_role``).
    Legacy aliases (``source_type_field`` / ``target_type_field``) are accepted and
    canonicalized to their role counterparts. The slot name is the accumulator segment
    populated by an upstream ``vertex`` step with a matching ``role``, or by
    ``vertex_router.role`` (which defaults to ``type_field`` when omitted).
    """

    model_config = {"extra": "forbid", "populate_by_name": True}

    source: str | None = PydanticField(
        default=None,
        alias="from",
        description="Static source vertex type name. Exclusive with source_type_field / source_role.",
    )
    target: str | None = PydanticField(
        default=None,
        alias="to",
        description="Static target vertex type name. Exclusive with target_type_field / target_role.",
    )
    source_type_field: str | None = PydanticField(
        default=None,
        description=(
            "Accumulator slot segment for the source vertex (same name as upstream "
            "vertex/vertex_router role). Exclusive with 'from' and source_role."
        ),
    )
    target_type_field: str | None = PydanticField(
        default=None,
        description=(
            "Accumulator slot segment for the target vertex (same name as upstream "
            "vertex/vertex_router role). Exclusive with 'to' and target_role."
        ),
    )
    source_role: str | None = PydanticField(
        default=None,
        description=(
            "Role-first alias for source_type_field (same accumulator segment name). "
            "When both are set, values must match."
        ),
    )
    target_role: str | None = PydanticField(
        default=None,
        description=(
            "Role-first alias for target_type_field (same accumulator segment name). "
            "When both are set, values must match."
        ),
    )
    relation: str | None = PydanticField(
        default=None,
        description="Fixed relation / edge type name for this link.",
    )
    relation_field: str | None = PydanticField(
        default=None,
        description=(
            "Document field holding the per-document relationship type; a dot "
            "path (type.outward) when it is not a key of the document."
        ),
    )
    match_source: str | None = PydanticField(
        default=None,
        description="Require this path segment in source vertex locations.",
    )
    match_target: str | None = PydanticField(
        default=None,
        description="Require this path segment in target vertex locations.",
    )
    emit_inverse: bool = PydanticField(
        default=False,
        description=(
            "Also write the declared inverse of every edge this link writes: for "
            "``(s, t, a)`` with ``a`` paired to ``b`` in ``edge_config.inverses``, "
            "``(t, s, b)`` with the same properties. The relation is mirrored after "
            "it is resolved, so ``relation_field``, ``relation_map`` and "
            "``relation_from_key`` are all covered. Only a *materialized* inverse is "
            "written -- one whose edge ``(t, s, b)`` is declared; a pair that is "
            "only declared, or that the database maintains, stores nothing here."
        ),
    )

    @staticmethod
    def _canonicalize_slot_key(
        role: str | None,
        legacy_type_field: str | None,
        *,
        role_name: str,
        type_field_name: str,
        context: str,
    ) -> str | None:
        """Canonicalize legacy slot-name fields to role-first semantics."""
        if (
            role is not None
            and legacy_type_field is not None
            and role != legacy_type_field
        ):
            raise ValueError(
                f"{role_name} and {type_field_name} must match when both are set in {context}."
            )
        return role if role is not None else legacy_type_field

    @model_validator(mode="after")
    def resolve_and_validate(self) -> EdgeLinkConfig:
        # Canonicalize to role-first slot names while preserving legacy key input.
        # Use object.__setattr__ to bypass validate_assignment re-triggering this validator.
        source_role = self._canonicalize_slot_key(
            self.source_role,
            self.source_type_field,
            role_name="source_role",
            type_field_name="source_type_field",
            context="an edge link",
        )
        target_role = self._canonicalize_slot_key(
            self.target_role,
            self.target_type_field,
            role_name="target_role",
            type_field_name="target_type_field",
            context="an edge link",
        )
        object.__setattr__(self, "source_role", source_role)
        object.__setattr__(self, "target_role", target_role)
        object.__setattr__(self, "source_type_field", None)
        object.__setattr__(self, "target_type_field", None)

        # Each side needs exactly one of: static type or slot reference.
        if self.source is None and self.source_role is None:
            raise ValueError(
                "edge link requires 'from' (source), source_role, or source_type_field."
            )
        if self.target is None and self.target_role is None:
            raise ValueError(
                "edge link requires 'to' (target), target_role, or target_type_field."
            )
        if self.source is not None and self.source_role is not None:
            raise ValueError(
                "'from' and source_type_field/source_role are mutually exclusive."
            )
        if self.target is not None and self.target_role is not None:
            raise ValueError(
                "'to' and target_type_field/target_role are mutually exclusive."
            )
        return self


class EdgeActorConfig(EdgeEndpointMatchOptionsConfig):
    """Configuration for an EdgeActor (logical edge + ingestion derivation; flat YAML).

    **Single-intent mode** (default): declare source/target via ``from``/``to`` (static
    vertex type names) or ``source_role``/``target_role`` (slot-based dynamic
    resolution; ``source_type_field``/``target_type_field`` remain accepted aliases).
    One edge intent is emitted per document.

    **Multi-link mode** (``links`` list): declare a list of :class:`EdgeLinkConfig` items.
    Each item emits one edge intent per document, allowing a single pipeline step to produce
    multiple relationship types from one flat record.  Mutually exclusive with all top-level
    source/target fields.
    """

    type: Literal["edge"] = PydanticField(
        default="edge", description="Actor type discriminator"
    )
    source: str | None = PydanticField(
        default=None,
        alias="from",
        description="Source vertex type name (optional if source_type_field/source_role is set).",
    )
    target: str | None = PydanticField(
        default=None,
        alias="to",
        description="Target vertex type name (optional if target_type_field/target_role is set).",
    )
    source_type_field: str | None = PydanticField(
        default=None,
        description=(
            "Accumulator slot segment for the source vertex (same name as the upstream "
            "VertexRouterActor role, inferred from type_field when role is omitted). EdgeActor scans "
            "acc_vertex for data at lindex.extend((source_type_field, 0)) to resolve the "
            "source type dynamically. Legacy alias for source_role."
        ),
    )
    target_type_field: str | None = PydanticField(
        default=None,
        description=(
            "Accumulator slot segment for the target vertex (same name as upstream "
            "VertexRouterActor role, inferred from type_field when role is omitted). "
            "Legacy alias for target_role."
        ),
    )
    source_role: str | None = PydanticField(
        default=None,
        description=(
            "Role slot name for the source vertex — role-first alias for source_type_field. "
            "When both are set, values must match."
        ),
    )
    target_role: str | None = PydanticField(
        default=None,
        description=(
            "Role slot name for the target vertex — role-first alias for target_type_field. "
            "When both are set, values must match."
        ),
    )
    links: list[EdgeLinkConfig] | None = PydanticField(
        default=None,
        description=(
            "Multi-intent list. When set, each item emits one edge intent per document. "
            "Mutually exclusive with all top-level source/target/role fields. "
            "Use when a single flat record encodes multiple relationships."
        ),
    )
    relation_map: dict[str, str] | None = PydanticField(
        default=None,
        description="Map raw relation values to canonical relation names.",
    )
    relation_map_only: bool = PydanticField(
        default=False,
        description=(
            "When True, a raw relation value absent from ``relation_map`` emits no "
            "edge. By default it passes through as the relation name, which is "
            "wrong for a step that must write only the mapped relations -- e.g. an "
            "inverse step, where a passed-through forward name would be written "
            "with swapped endpoints."
        ),
    )
    emit_inverse: bool = PydanticField(
        default=False,
        description=(
            "Also write the declared inverse of every edge this step writes: for "
            "``(s, t, a)`` with ``a`` paired to ``b`` in ``edge_config.inverses``, "
            "``(t, s, b)`` with the same properties. The relation is mirrored after "
            "it is resolved, so ``relation_field``, ``relation_map`` and "
            "``relation_from_key`` are all covered. Only a *materialized* inverse is "
            "written -- one whose edge ``(t, s, b)`` is declared; a pair that is "
            "only declared, or that the database maintains, stores nothing here."
        ),
    )
    strict_edge_types: bool = PydanticField(
        default=False,
        description=(
            "When True, skip documents whose resolved (source, target, relation) "
            "the edge config does not declare, as that edge or as a relation-less "
            "edge between the same endpoints. When False (default), dynamic pairs "
            "are registered at runtime. Implied by strict_references."
        ),
    )
    relation: str | None = PydanticField(
        default=None,
        description="Optional fixed logical relation / edge type name.",
    )
    relation_from_key: bool = PydanticField(
        default=False,
        description="Ingestion: derive per-document relation label from the location key during assembly.",
    )
    description: str | None = PydanticField(
        default=None,
        description="Optional semantic description (merged into schema Edge).",
    )
    relation_field: str | None = PydanticField(
        default=None,
        description=(
            "Ingestion: document field holding the per-document relationship "
            "type; a dot path (type.outward) when it is not a key of the document."
        ),
    )
    match_source: str | None = PydanticField(
        default=None,
        description="Ingestion: require this path segment in source locations.",
    )
    match_target: str | None = PydanticField(
        default=None,
        description="Ingestion: require this path segment in target locations.",
    )
    exclude_source: str | None = PydanticField(
        default=None,
        description="Ingestion: exclude source locations containing this segment.",
    )
    exclude_target: str | None = PydanticField(
        default=None,
        description="Ingestion: exclude target locations containing this segment.",
    )
    match: str | None = PydanticField(
        default=None,
        description="Ingestion: require this segment on both source and target locations.",
    )
    properties: list[Property] = PydanticField(
        default_factory=list,
        description="Edge properties merged into schema Edge (same forms as Edge.properties).",
    )
    vertex_weights: list[Weight] = PydanticField(
        default_factory=list,
        description="Vertex-derived weight rules registered in EdgeDerivationRegistry.",
    )

    @field_validator("properties", mode="before")
    @classmethod
    def _properties_as_fields(cls, v: Any) -> Any:
        if not isinstance(v, list):
            return v
        return [_normalize_direct_item(item) for item in v]

    @staticmethod
    def _canonicalize_slot_key(
        role: str | None,
        legacy_type_field: str | None,
        *,
        role_name: str,
        type_field_name: str,
        context: str,
    ) -> str | None:
        """Canonicalize legacy slot-name fields to role-first semantics."""
        if (
            role is not None
            and legacy_type_field is not None
            and role != legacy_type_field
        ):
            raise ValueError(
                f"{role_name} and {type_field_name} must match when both are set in {context}."
            )
        return role if role is not None else legacy_type_field

    @model_validator(mode="after")
    def validate_type_sources(self) -> EdgeActorConfig:
        if self.links is not None:
            # Multi-link mode: top-level source/target fields must all be absent.
            has_single = any(
                [
                    self.source,
                    self.target,
                    self.source_type_field,
                    self.target_type_field,
                    self.source_role,
                    self.target_role,
                ]
            )
            if has_single:
                raise ValueError(
                    "edge 'links' is mutually exclusive with top-level "
                    "from/to/source_type_field/target_type_field/source_role/target_role."
                )
            if self.emit_inverse:
                raise ValueError(
                    "emit_inverse on an edge step with 'links' is ambiguous: set it "
                    "on each link whose inverse should be written."
                )
            return self

        # Single-intent mode: canonicalize to role-first slot names.
        # Use object.__setattr__ to bypass validate_assignment re-triggering this validator.
        source_role = self._canonicalize_slot_key(
            self.source_role,
            self.source_type_field,
            role_name="source_role",
            type_field_name="source_type_field",
            context="an edge step",
        )
        target_role = self._canonicalize_slot_key(
            self.target_role,
            self.target_type_field,
            role_name="target_role",
            type_field_name="target_type_field",
            context="an edge step",
        )
        object.__setattr__(self, "source_role", source_role)
        object.__setattr__(self, "target_role", target_role)
        object.__setattr__(self, "source_type_field", None)
        object.__setattr__(self, "target_type_field", None)

        # Each side needs exactly one of: static type or dynamic slot.
        if self.source is None and self.source_role is None:
            raise ValueError(
                "edge step requires 'from' (source), source_role, or source_type_field."
            )
        if self.target is None and self.target_role is None:
            raise ValueError(
                "edge step requires 'to' (target), target_role, or target_type_field."
            )
        if self.source is not None and self.source_role is not None:
            raise ValueError(
                "'from' and source_type_field/source_role are mutually exclusive."
            )
        if self.target is not None and self.target_role is not None:
            raise ValueError(
                "'to' and target_type_field/target_role are mutually exclusive."
            )
        # Mixed mode (one static + one dynamic) is valid; both-static is pure static mode.
        if self.relation_map_only and (
            self.relation_field is None or not self.relation_map
        ):
            raise ValueError(
                "relation_map_only requires relation_field and a non-empty relation_map."
            )
        return self

    @property
    def derivation(self) -> EdgeDerivation:
        """Normalized ingestion-only fields for assembly/render."""
        return EdgeDerivation(
            match_source=self.match_source,
            match_target=self.match_target,
            exclude_source=self.exclude_source,
            exclude_target=self.exclude_target,
            match=self.match,
            relation_field=self.relation_field,
            relation_from_key=self.relation_from_key,
            relation_map=self.relation_map,
            relation_map_only=self.relation_map_only,
            source_match=self.source_match,
            target_match=self.target_match,
            on_ambiguous=self.on_ambiguous,
            emit_inverse=self.emit_inverse,
        )

    @model_validator(mode="before")
    @classmethod
    def set_type_and_flatten(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        normalized = normalize_actor_step(cast(dict[str, Any], data))
        return normalized if normalized.get("type") == "edge" else data

    def intents(self) -> list[EdgeActorConfig | EdgeLinkConfig]:
        """The source→target bindings this step emits: its links, else itself."""
        return list(self.links) if self.links is not None else [self]

    def to_shorthand(self, mode: str = "python") -> dict[str, Any]:
        """``{edge: {from, to, ...}}``, minimal."""
        return {"edge": _minimal(self, mode)}


class DescendActorConfig(ConfigBaseModel):
    """Configuration for a DescendActor."""

    type: Literal["descend"] = PydanticField(
        default="descend", description="Actor type discriminator"
    )
    key: str | None = PydanticField(default=None, description="Key to descend into")
    any_key: bool = PydanticField(default=False, description="Process all keys")
    pipeline: list[ActorConfig] = PydanticField(
        default_factory=list,
        alias="apply",
        description="Pipeline of actors to apply to nested data",
    )

    @model_validator(mode="before")
    @classmethod
    def set_type_and_normalize(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        normalized = normalize_actor_step(cast(dict[str, Any], data))
        return normalized if normalized.get("type") == "descend" else data

    @model_validator(mode="after")
    def validate_explicit_vertex_requirements(self) -> DescendActorConfig:
        return self

    def to_shorthand(self, mode: str = "python") -> dict[str, Any]:
        """``{descend: {key, pipeline: [...]}}``, minimal; children in shorthand too."""
        body = _minimal(self, mode, {"pipeline"})
        body["pipeline"] = [step.to_shorthand(mode) for step in self.pipeline]
        return {"descend": body}


class VertexRouterActorConfig(VertexExtractionOptionsConfig):
    """Configuration for a VertexRouterActor.

    Field handling matches :class:`VertexActorConfig`: optional router-level ``from`` /
    ``from_doc`` (and per-type ``vertex_from_map``), optional ``keep_fields``, and the
    same merged observation dict is passed to the lazily created :class:`VertexActor`
    (no separate slice / rename layer).
    """

    type: Literal["vertex_router"] = PydanticField(
        default="vertex_router", description="Actor type discriminator"
    )
    type_field: str = PydanticField(
        ...,
        description=(
            "Key on the merged observation (document + same-location transform buffer) "
            "whose value determines the target vertex type (after type_map). "
            "This is a discriminator field, not the internal slot key. Use the "
            "actual column name (e.g. ``s__class_name`` or ``p_kind``)."
        ),
    )
    type_map: dict[str, str] | None = PydanticField(
        default=None,
        description="Map raw document values to vertex type names.",
    )
    vertex_from_map: dict[str, dict[str, str]] | None = PydanticField(
        default=None,
        description="Per-vertex-type field projection.",
    )
    type_map_only: bool = PydanticField(
        default=False,
        description=(
            "When True, a discriminator value absent from type_map is skipped. By "
            "default it passes through as the class name, so the router can reach "
            "any class the schema declares -- including, after a merge, the other "
            "side's classes. Merge closes each side's routers this way, over the "
            "side's own classes."
        ),
    )
    vertex_types: list[VertexName] | None = PydanticField(
        default=None,
        description=(
            "The classes the router may produce: a value that resolves, after "
            "type_map, to any other class is skipped. Unset, the router may "
            "produce any class the schema declares. type_map_only restricts the "
            "raw values instead; with both set a record must pass both. A set, kept "
            "sorted."
        ),
    )
    lookup_only: bool | list[VertexName] = PydanticField(
        default=False,
        description=(
            "Routed documents used to locate existing vertices for edge endpoints "
            "but never written -- the router counterpart of a vertex step's "
            "lookup_only. True covers every class the router sends a record to; a "
            "list covers only those classes, and the rest are written as usual."
        ),
    )

    find: dict[VertexName, str] | None = PydanticField(
        default=None,
        description=(
            "Per class, the name of a secondary identity: records routed to that "
            "class are written onto the existing vertex found by that identity, "
            "never creating one -- the router counterpart of a vertex step's "
            "find. With lookup_only covering the class they are a reference by "
            "that identity instead."
        ),
    )

    def looks_up(self, vertex: VertexName) -> bool:
        """Whether records routed to *vertex* are only looked up, never written."""
        if isinstance(self.lookup_only, list):
            return vertex in self.lookup_only
        return self.lookup_only

    def find_for(self, vertex: VertexName) -> str | None:
        """The secondary identity records routed to *vertex* are found by, if any."""
        return (self.find or {}).get(vertex)

    def admits(self, vertex: VertexName) -> bool:
        """Whether *vertex* is among the classes the router may produce."""
        return self.vertex_types is None or vertex in self.vertex_types

    @property
    def slot(self) -> str:
        """The accumulator role its records are stored under (``role``, else ``type_field``)."""
        return self.role or self.type_field

    @property
    def passes_through(self) -> bool:
        """Whether a value its ``type_map`` lacks routes as the class of that name."""
        return not self.type_map_only

    @property
    def unbounded(self) -> bool:
        """Whether it can produce any declared class: passes through, no ``vertex_types``."""
        return self.passes_through and self.vertex_types is None

    @property
    def keeps_subset(self) -> bool:
        """Whether it routes a chosen subset only: closed, or bounded by ``vertex_types``."""
        return not self.unbounded

    def mapped_classes(self) -> frozenset[str]:
        """The classes its ``type_map`` names."""
        return frozenset((self.type_map or {}).values())

    def route(self, raw: Any, declared: Collection[str]) -> str | None:
        """The class a record whose ``type_field`` holds *raw* is sent to; ``None`` if skipped.

        The runtime's rule: a closed router skips a value its ``type_map``
        lacks; ``type_map`` translates, an unmapped value stands for the class
        of that name; a class *declared* lacks, or ``vertex_types`` excludes,
        is skipped.
        """
        table = self.type_map or {}
        if self.type_map_only and raw not in table:
            return None
        vertex = table.get(raw, raw)
        if not isinstance(vertex, str) or vertex not in declared:
            return None
        return vertex if self.admits(vertex) else None

    def reach(
        self, known_vertices: Collection[str] | None = None
    ) -> frozenset[str] | None:
        """The classes it can produce; ``None`` for any class.

        Closed: the classes its table names. Open: those plus every class in
        *known_vertices*, or any class without them. ``vertex_types`` bounds
        either; an open router with it reaches exactly the listed classes.
        """
        bound = frozenset(self.vertex_types) if self.vertex_types is not None else None
        if self.type_map_only:
            reach = self.mapped_classes()
            return reach if bound is None else reach & bound
        if bound is not None:
            return bound
        if known_vertices is None:
            return None
        return self.mapped_classes() | frozenset(known_vertices)

    def routed_values(self, declared: Collection[str]) -> frozenset[Any]:
        """Every ``type_field`` value it sends to some class.

        The candidates are the ``type_map`` keys and the *declared* class
        names (an unmapped value routes as itself); each counts when
        :meth:`route` sends it somewhere.
        """
        candidates = [*(self.type_map or {}), *declared]
        return frozenset(raw for raw in candidates if self.route(raw, declared))

    def to_shorthand(self, mode: str = "python") -> dict[str, Any]:
        """``{vertex_router: {...}}``, minimal; ``role`` only when it differs from ``type_field``."""
        body = _minimal(self, mode)
        if body.get("role") == self.type_field:
            del body["role"]
        return {"vertex_router": body}

    @field_validator("vertex_types")
    @classmethod
    def _vertex_types_as_set(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        if not value:
            raise ValueError(
                "vertex_types must name at least one class; omit it to route any class"
            )
        return sorted(set(value))

    @model_validator(mode="before")
    @classmethod
    def set_type(cls, data: Any) -> Any:
        if isinstance(data, dict) and "type_field" in data and "type" not in data:
            data = dict(data)
            data["type"] = "vertex_router"
        return data

    @model_validator(mode="after")
    def normalize_role(self) -> VertexRouterActorConfig:
        if self.role is None:
            object.__setattr__(self, "role", self.type_field)
        return self

    @model_validator(mode="after")
    def _settings_within_vertex_types(self) -> VertexRouterActorConfig:
        # A per-class setting for a class the router never produces is dead.
        if self.vertex_types is None:
            return self
        allowed = set(self.vertex_types)
        lookup = self.lookup_only if isinstance(self.lookup_only, list) else []
        for name, classes in (
            ("lookup_only", lookup),
            ("find", list(self.find or {})),
            ("vertex_from_map", list(self.vertex_from_map or {})),
        ):
            outside = sorted(set(classes) - allowed)
            if outside:
                raise ValueError(
                    f"vertex_router on {self.type_field!r}: {name} names "
                    f"{outside}, which vertex_types {self.vertex_types} excludes"
                )
        return self


ActorConfig = Annotated[
    VertexActorConfig
    | TransformActorConfig
    | EdgeActorConfig
    | DescendActorConfig
    | VertexRouterActorConfig,
    PydanticField(discriminator="type"),
]

DescendActorConfig.model_rebuild()
TransformActorConfig.model_rebuild()

#: Validates one normalized step. Discriminated on ``type``: a step without one
#: is refused rather than matched to whichever member happens to accept it (an
#: empty dict used to validate as an empty descend).
_actor_config_adapter: TypeAdapter[
    VertexActorConfig
    | TransformActorConfig
    | EdgeActorConfig
    | DescendActorConfig
    | VertexRouterActorConfig
] = TypeAdapter(ActorConfig)

#: The step classes, for ``isinstance`` checks.
ACTOR_CONFIG_TYPES = (
    VertexActorConfig,
    TransformActorConfig,
    EdgeActorConfig,
    DescendActorConfig,
    VertexRouterActorConfig,
)
