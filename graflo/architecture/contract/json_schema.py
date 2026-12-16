"""The GSTL JSON JsonNode: a manifest and its operations, checkable without graflo.

:func:`manifest_json_schema` describes a manifest in **authoring form**, and
the operations under ``$defs/Operation``, a union discriminated on ``op``. It
admits every spelling a sugar rule of the normal-form registry
(:mod:`graflo.architecture.evolution.normal_form`) accepts, and the normal form
itself: a pipeline step in its written shorthand (``{"vertex": ...}``,
``{"edge": {...}}``, ``{"transform": {...}}``, ...), without ``type``, or with
``type`` stated. :data:`SUGAR` holds how each rule widens the schema; a test
keeps it in step with the registry.

JSON Schema covers shape only: cross-references (an identity property that exists,
an edge whose endpoints are declared) are checked by
:meth:`GraphManifest.finish_init`.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Callable, Iterator
from typing import Any

from pydantic import TypeAdapter
from pydantic.json_schema import JsonSchemaMode

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.contract.provenance import GSTL_VERSION

#: The ``$id`` of the GSTL 1.x manifest schema.
GSTL_SCHEMA_ID = "https://ontology.growgraph.dev/gstl/1.0/schema.json"

_DRAFT = "https://json-schema.org/draft/2020-12/schema"

#: Step kind -> (definition of its body, written key, wrapped in that key?).
_STEP_DEFS: dict[str, tuple[str, bool]] = {
    "vertex": ("VertexActorConfig", False),
    "edge": ("EdgeActorConfig", True),
    "transform": ("TransformActorConfig", True),
    "descend": ("DescendActorConfig", True),
    "vertex_router": ("VertexRouterActorConfig", True),
}

JsonNode = dict[str, Any]


def _ref(def_name: str) -> JsonNode:
    return {"$ref": f"#/$defs/{def_name}"}


def _required_any(*names: str) -> JsonNode:
    return {"anyOf": [{"required": [name]} for name in names]}


def _step_def_name(kind: str) -> str:
    return "".join(part.capitalize() for part in kind.split("_")) + "Step"


def _is_step_union(node: JsonNode) -> bool:
    discriminator = node.get("discriminator")
    return (
        isinstance(discriminator, dict)
        and discriminator.get("propertyName") == "type"
        and set(discriminator.get("mapping", {})) == set(_STEP_DEFS)
    )


def _step_union() -> JsonNode:
    """A step: written shorthand, or the normal form with ``type`` stated."""
    shorthand = [_ref(_step_def_name(kind)) for kind in _STEP_DEFS]
    normal = [
        {**_ref(def_name), "required": ["type"]}
        for kind, (def_name, wrapped) in _STEP_DEFS.items()
        if wrapped
    ]
    return {"anyOf": [*shorthand, *normal]}


def _replace_step_unions(node: Any) -> Any:
    if isinstance(node, dict):
        if _is_step_union(node):
            return _step_union()
        return {key: _replace_step_unions(value) for key, value in node.items()}
    if isinstance(node, list):
        return [_replace_step_unions(item) for item in node]
    return node


def _rewrite_steps(schema: JsonNode) -> JsonNode:
    defs: JsonNode = schema["$defs"]
    for kind, (def_name, wrapped) in _STEP_DEFS.items():
        if wrapped:
            # The body of a shorthand step names no `type`: the key does.
            body = {**_ref(def_name), "not": {"required": ["type"]}}
            defs[_step_def_name(kind)] = {
                "type": "object",
                "title": _step_def_name(kind),
                "properties": {kind: body},
                "required": [kind],
                "additionalProperties": False,
            }
        else:
            defs[_step_def_name(kind)] = _ref(def_name)
    return _replace_step_unions(schema)


# ── sugar ────────────────────────────────────────────────────────────────────


def _bodies(schema: JsonNode, model: str) -> Iterator[JsonNode]:
    """The definitions of the contract model *model* (a qualname), or the root."""
    if model == "GraphManifest":
        yield schema
        return
    suffix = "__" + model.replace(".", "__")
    for name, body in schema["$defs"].items():
        if name == model or name.endswith(suffix):
            yield body


def _nodes(node: Any) -> Iterator[JsonNode]:
    if isinstance(node, dict):
        yield node
        for value in node.values():
            yield from _nodes(value)
    elif isinstance(node, list):
        for item in node:
            yield from _nodes(item)


def _items_of(schema: JsonNode, def_name: str, widened: JsonNode) -> None:
    """Every array of *def_name* objects also takes the *widened* item."""
    target = _ref(def_name)
    for node in list(_nodes(schema)):
        if node.get("items") == target:
            node["items"] = {"anyOf": [target, widened]}


def _aliases(rule: str) -> Callable[[JsonNode], None]:
    """A member the registry reads under another name is described under both."""

    def widen(schema: JsonNode) -> None:
        from graflo.architecture.evolution.normal_form import ALIASES

        for (model, written, other), alias_rule in ALIASES.items():
            if alias_rule != rule:
                continue
            for body in _bodies(schema, model):
                properties = body.get("properties", {})
                member = properties.get(written, properties.get(other))
                if member is None:
                    continue
                properties[written] = properties[other] = copy.deepcopy(member)
                required: list[str] = body.get("required", [])
                if written in required or other in required:
                    body["required"] = [
                        name for name in required if name not in (written, other)
                    ]
                    if not body["required"]:
                        del body["required"]
                    body.setdefault("allOf", []).append(_required_any(written, other))

    return widen


def _property_names(schema: JsonNode) -> None:
    """S3: a property written as its name."""
    _items_of(schema, "Property", {"type": "string"})


def _untyped_steps(schema: JsonNode) -> None:
    """S4: a step without ``type`` and without a wrapping member, by its rows."""
    unwrapped = [
        {
            **_ref("EdgeActorConfig"),
            "allOf": [
                _required_any("source", "from"),
                _required_any("target", "to"),
            ],
        },
        {
            **_ref("EdgeActorConfig"),
            **_required_any("links", "source_role", "target_role"),
        },
        {**_ref("VertexRouterActorConfig"), "required": ["type_field"]},
        {**_ref("DescendActorConfig"), **_required_any("apply", "pipeline")},
        {**_ref("TransformActorConfig"), **_required_any("rename", "call")},
    ]
    for node in list(_nodes(schema)):
        alternatives = node.get("anyOf")
        if isinstance(alternatives, list) and alternatives[:1] == [
            _ref(_step_def_name("vertex"))
        ]:
            alternatives.extend(copy.deepcopy(unwrapped))


def _single_descend_step(schema: JsonNode) -> None:
    """S6: a descend ``pipeline`` of one step written as the step."""
    for body in _bodies(schema, "DescendActorConfig"):
        properties = body["properties"]
        # Before S5 runs the member is under one of its two names.
        name = "pipeline" if "pipeline" in properties else "apply"
        properties[name] = _one_or_many(properties[name])


def _one_or_many(member: JsonNode) -> JsonNode:
    """*member*, an array or an array or null, also takes a single item."""
    branches = member.get("anyOf") or [{"type": "array", "items": member["items"]}]
    item = next(branch["items"] for branch in branches if branch.get("type") == "array")
    out = {k: v for k, v in member.items() if k not in ("anyOf", "type", "items")}
    out["anyOf"] = [item, *branches]
    return out


def _key_names(schema: JsonNode) -> None:
    """S7: ``KeySelection.names`` written as one name."""
    for name, body in schema["$defs"].items():
        if name.endswith("KeySelectionConfig"):
            body["properties"]["names"] = _one_or_many(body["properties"]["names"])


def _accept_kinds(schema: JsonNode) -> None:
    """S10: an ``accept`` entry written as its kind."""
    kinds = schema["$defs"]["AcceptEntry"]["properties"]["kind"]
    _items_of(schema, "AcceptEntry", copy.deepcopy(kinds))


def _one_element_arrays(schema: JsonNode) -> None:
    """S11: a transform's fields and a filter's ``value`` written as one item."""
    for model in ("ProtoTransform", "TransformCallConfig"):
        for body in _bodies(schema, model):
            properties = body["properties"]
            for key in ("input", "output"):
                properties[key] = _one_or_many(properties[key])
            for key in ("input_groups", "output_groups"):
                member = properties[key]
                for node in [member, *member.get("anyOf", [])]:
                    if node.get("type") == "array":
                        node["items"] = _one_or_many(node["items"])
    for body in _bodies(schema, "FilterExpression"):
        body["properties"]["value"] = {"title": "Value"}


def _connector_templates(schema: JsonNode) -> None:
    """S12: a connector written as a template name and its overrides."""
    expanded = {
        "type": "object",
        "properties": {"base": {"type": "string", "minLength": 1}},
        "required": ["base"],
    }
    for node in list(_nodes(schema)):
        items = node.get("items")
        if isinstance(items, dict) and _ref("FileConnector") in items.get("anyOf", []):
            items["anyOf"].append(expanded)


def _filter_shorthand(schema: JsonNode) -> None:
    """S13: a filter as a list, as a logical-operator object, or without ``kind``."""
    logical = (
        "^("
        + "|".join(
            "".join(f"[{c.upper()}{c.lower()}]" if c.isalpha() else c for c in name)
            for name in ("AND", "OR", "NOT", "IF_THEN")
        )
        + ")$"
    )
    for body in _bodies(schema, "FilterExpression"):
        body.pop("required", None)
    _items_of(
        schema,
        "FilterExpression",
        {
            "anyOf": [
                {"type": "array", "minItems": 2, "maxItems": 4},
                {
                    "type": "object",
                    "minProperties": 1,
                    "maxProperties": 1,
                    "patternProperties": {logical: {"type": "array"}},
                    "additionalProperties": False,
                },
            ]
        },
    )


def _empty_ingestion(schema: JsonNode) -> None:
    """S14: an empty ``ingestion_model`` is already a valid shape."""


#: How the schema admits the written spelling of each sugar rule, by rule id.
SUGAR: dict[str, Callable[[JsonNode], None]] = {
    "S1": _aliases("S1"),
    "S2": _aliases("S2"),
    "S3": _property_names,
    "S4": _untyped_steps,
    "S5": _aliases("S5"),
    "S6": _single_descend_step,
    "S7": _key_names,
    "S8": _aliases("S8"),
    "S9": _aliases("S9"),
    "S10": _accept_kinds,
    "S11": _one_element_arrays,
    "S12": _connector_templates,
    "S13": _filter_shorthand,
    "S14": _empty_ingestion,
}

#: Rules that describe a member under a second name; they run last, so the
#: second name gets the widened member.
_ALIAS_RULES = ("S1", "S2", "S5", "S8", "S9")


def manifest_json_schema() -> dict[str, Any]:
    """The JSON Schema (draft 2020-12) of a GSTL manifest, keys sorted.

    Returns:
        A fresh dict; callers may mutate it.
    """
    from graflo.architecture.evolution.ops import ManifestOp

    inputs: list[tuple[str, JsonSchemaMode, TypeAdapter[Any]]] = [
        ("manifest", "validation", TypeAdapter(GraphManifest)),
        ("operation", "validation", TypeAdapter(ManifestOp)),
    ]
    keys, shared = TypeAdapter.json_schemas(inputs, by_alias=True)
    defs: dict[str, Any] = copy.deepcopy(shared["$defs"])
    # The manifest is the document itself, as a single-model schema has it.
    root = keys[("manifest", "validation")]["$ref"].rsplit("/", 1)[-1]
    schema: dict[str, Any] = defs.pop(root)
    defs["Operation"] = copy.deepcopy(keys[("operation", "validation")])
    schema["$defs"] = defs
    schema = _rewrite_steps(schema)
    for rule in sorted(SUGAR, key=lambda rule: rule in _ALIAS_RULES):
        SUGAR[rule](schema)
    schema["$schema"] = _DRAFT
    schema["$id"] = GSTL_SCHEMA_ID
    schema["title"] = "GSTL manifest"
    schema["x-gstl-version"] = GSTL_VERSION
    return json.loads(json.dumps(schema, sort_keys=True))
