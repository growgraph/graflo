"""The GSTL JSON Schemas: a manifest and its operations, checkable without graflo.

Two schemas share one set of ``$defs`` names (the specification's Appendix G):

* :func:`manifest_json_schema` describes a manifest in **authoring form**. It
  admits every spelling a sugar rule of the normal-form registry
  (:mod:`graflo.architecture.evolution.normal_form`) accepts, and the normal
  form itself: a pipeline step in its written shorthand (``{"vertex": ...}``,
  ``{"edge": {...}}``, ...), without ``type``, or with ``type`` stated.
  :data:`SUGAR` holds how each rule widens the schema; a test keeps it in step
  with the registry.
* :func:`normal_json_schema` describes the **normal form** only: members under
  their normal names, every step with ``type``, no sugar.

Both carry the operations under ``$defs/Operation``, a union discriminated on
``op``. JSON Schema covers shape only: cross-references (an identity property
that exists, an edge whose endpoints are declared) are checked by
:meth:`GraphManifest.finish_init`.
"""

from __future__ import annotations

import copy
import json
import re
from collections.abc import Callable, Iterator
from typing import Any

from pydantic import BaseModel, TypeAdapter
from pydantic.json_schema import JsonSchemaMode

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.contract.provenance import GSTL_VERSION

#: The ``$id`` of the GSTL 1.x manifest schema, authoring form.
GSTL_SCHEMA_ID = "https://w3id.org/gstl/1.0/schema.json"

#: The ``$id`` of the GSTL 1.x manifest schema, normal form.
GSTL_NORMAL_SCHEMA_ID = "https://w3id.org/gstl/1.0/schema-normal.json"

_DRAFT = "https://json-schema.org/draft/2020-12/schema"

#: Step kind -> (generated definition of its body, wrapped in its kind key?).
_STEP_DEFS: dict[str, tuple[str, bool]] = {
    "vertex": ("VertexActorConfig", False),
    "edge": ("EdgeActorConfig", True),
    "transform": ("TransformActorConfig", True),
    "descend": ("DescendActorConfig", True),
    "vertex_router": ("VertexRouterActorConfig", True),
}

#: The connector kinds ``Bindings.connectors`` holds, by generated name.
_CONNECTOR_DEFS = frozenset(
    {
        "APIConnector",
        "FileConnector",
        "KafkaConnector",
        "PushConnector",
        "SparqlConnector",
        "TableConnector",
    }
)

#: Generated definition name -> the specification's name (Appendix G). An
#: operation is named by its kind instead (:func:`_operation_names`).
DEF_NAMES: dict[str, str] = {
    "APIConnector": "ApiConnector",
    "ApiResponseStructure": "PaginationResponse",
    "BindingsRegistry": "Bindings",
    "DBType": "DatabaseFlavor",
    "DescendActorConfig": "DescendStep",
    "DressConfig": "Dress",
    "EdgeActorConfig": "EdgeStep",
    "EdgeInferSpec": "EdgePattern",
    "EdgeLinkConfig": "EdgeLink",
    "EdgePhysicalSpec": "EdgeSpec",
    "EncodingType": "Encoding",
    "KeySelectionConfig": "KeySelection",
    "PaginationConfig": "Pagination",
    "PaginationRequestConfig": "PaginationRequest",
    "ProtoTransform": "Transform",
    "ResourceConfig": "Resource",
    "ResourceExtraWeightEntry": "ExtraWeight",
    "TransformActorConfig": "TransformStep",
    "TransformCallConfig": "TransformCall",
    "TransformGuardConfig": "TransformGuard",
    "VertexActorConfig": "VertexStep",
    "VertexRouterActorConfig": "VertexRouterStep",
    "WatermarkConfig": "Watermark",
    "Weight": "VertexWeight",
}

JsonNode = dict[str, Any]

#: The manifest itself in a table of object types: it has no ``$defs`` entry.
MANIFEST_NAME = "manifest"


def _kind_name(kind: str) -> str:
    return "".join(part.capitalize() for part in kind.split("_"))


def spec_name(model: type[BaseModel]) -> str:
    """The specification's name of *model*: its Appendix G name, an operation's
    kind in upper camel case, or :data:`MANIFEST_NAME`."""
    if model is GraphManifest:
        return MANIFEST_NAME
    op = model.model_fields.get("op")
    if op is not None and isinstance(op.default, str):
        return _kind_name(op.default)
    return DEF_NAMES.get(model.__name__, model.__name__)


def _ref(def_name: str) -> JsonNode:
    return {"$ref": f"#/$defs/{def_name}"}


def _required_any(*names: str) -> JsonNode:
    return {"anyOf": [{"required": [name]} for name in names]}


def _is_step_union(node: JsonNode) -> bool:
    discriminator = node.get("discriminator")
    return (
        isinstance(discriminator, dict)
        and discriminator.get("propertyName") == "type"
        and set(discriminator.get("mapping", {})) == set(_STEP_DEFS)
    )


def _is_connector_union(node: JsonNode) -> bool:
    alternatives = node.get("anyOf")
    return isinstance(alternatives, list) and {
        branch.get("$ref", "").rsplit("/", 1)[-1] for branch in alternatives
    } == set(_CONNECTOR_DEFS)


def _name_unions(node: Any, defs: JsonNode) -> Any:
    """*node* with each step and connector union replaced by ``Step`` / ``Connector``.

    The step union is stored in normal form: every step states ``type``.
    """
    if isinstance(node, dict):
        if _is_step_union(node):
            defs["Step"] = {
                "title": "Step",
                "oneOf": [{**branch, "required": ["type"]} for branch in node["oneOf"]],
                "discriminator": node["discriminator"],
            }
            return _ref("Step")
        if _is_connector_union(node):
            defs["Connector"] = {"title": "Connector", **node}
            return _ref("Connector")
        return {key: _name_unions(value, defs) for key, value in node.items()}
    if isinstance(node, list):
        return [_name_unions(item, defs) for item in node]
    return node


def _authoring_steps(schema: JsonNode) -> None:
    """A step: written shorthand, or the normal form with ``type`` stated."""
    shorthand: list[JsonNode] = []
    for kind, (def_name, wrapped) in _STEP_DEFS.items():
        if not wrapped:
            # `{vertex: <name>, ...}` is the step itself, `type` optional.
            shorthand.append(_ref(def_name))
            continue
        # The body of a wrapped step names no `type`: the key does.
        shorthand.append(
            {
                "type": "object",
                "properties": {kind: {**_ref(def_name), "not": {"required": ["type"]}}},
                "required": [kind],
                "additionalProperties": False,
            }
        )
    normal = [
        {**_ref(def_name), "required": ["type"]}
        for def_name, wrapped in _STEP_DEFS.values()
        if wrapped
    ]
    schema["$defs"]["Step"] = {"title": "Step", "anyOf": [*shorthand, *normal]}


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
    schema["$defs"]["Step"]["anyOf"].extend(unwrapped)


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
    properties = schema["$defs"]["KeySelectionConfig"]["properties"]
    properties["names"] = _one_or_many(properties["names"])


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
    schema["$defs"]["Connector"]["anyOf"].append(expanded)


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


def _operation_names(schema: JsonNode) -> dict[str, str]:
    """Each operation's generated name -> its kind in upper camel case."""
    mapping = schema["$defs"]["Operation"]["discriminator"]["mapping"]
    return {ref.rsplit("/", 1)[-1]: _kind_name(kind) for kind, ref in mapping.items()}


def _renamed(node: Any, names: dict[str, str]) -> Any:
    """*node* with every ``$ref``, discriminator target and title renamed."""
    if isinstance(node, dict):
        out: JsonNode = {}
        for key, value in node.items():
            if key == "$ref" and isinstance(value, str):
                prefix, _, name = value.rpartition("/")
                out[key] = f"{prefix}/{names.get(name, name)}"
            elif key == "mapping" and isinstance(value, dict):
                out[key] = {
                    k: _renamed({"$ref": v}, names)["$ref"] for k, v in value.items()
                }
            else:
                out[key] = _renamed(value, names)
        return out
    if isinstance(node, list):
        return [_renamed(item, names) for item in node]
    return node


def _spec_names(schema: JsonNode) -> JsonNode:
    """*schema* with its ``$defs`` under the specification's names."""
    names = {**DEF_NAMES, **_operation_names(schema)}
    defs = schema.pop("$defs")
    for old, body in defs.items():
        if body.get("title") == old:
            body["title"] = names.get(old, old)
    schema = _renamed(schema, names)
    schema["$defs"] = {
        names.get(old, old): _renamed(body, names) for old, body in defs.items()
    }
    return _described(schema, names)


#: A Sphinx cross-reference: ``:class:`~graflo.x.Vertex``` or ``:attr:`Vertex.name```.
_SPHINX_ROLE = re.compile(r":[a-z]+:`~?([^`]+)`")
#: An inline literal in reST: two backticks either side.
_RST_LITERAL = re.compile(r"``([^`]+)``")


def _language_text(text: str, names: dict[str, str]) -> str:
    """*text* as a schema description: its first paragraph, on one line, with
    code in Markdown spans and model names in the specification's names.

    A class docstring continues with implementation detail (attributes, examples),
    so only its summary paragraph describes the language.
    """
    summary = " ".join(text.strip().split("\n\n", 1)[0].split())

    def reference(match: re.Match[str]) -> str:
        target = match.group(1).rsplit(".", 1)[-1]
        return f"`{names.get(target, target)}`"

    summary = _SPHINX_ROLE.sub(reference, summary)
    summary = _RST_LITERAL.sub(r"`\1`", summary)
    for python_name, spec in names.items():
        if python_name != spec:
            summary = re.sub(rf"\b{re.escape(python_name)}\b", spec, summary)
    return summary


def _described(node: Any, names: dict[str, str]) -> Any:
    """*node* with every ``description`` in language terms (:func:`_language_text`)."""
    if isinstance(node, dict):
        out = {key: _described(value, names) for key, value in node.items()}
        if isinstance(node.get("description"), str):
            out["description"] = _language_text(node["description"], names)
        return out
    if isinstance(node, list):
        return [_described(item, names) for item in node]
    return node


def _base_schema() -> JsonNode:
    """The manifest schema with generated names, steps in normal form."""
    from graflo.architecture.evolution.ops import ManifestOp

    inputs: list[tuple[str, JsonSchemaMode, TypeAdapter[Any]]] = [
        ("manifest", "validation", TypeAdapter(GraphManifest)),
        ("operation", "validation", TypeAdapter(ManifestOp)),
    ]
    keys, shared = TypeAdapter.json_schemas(inputs, by_alias=True)
    defs: JsonNode = copy.deepcopy(shared["$defs"])
    # The manifest is the document itself, as a single-model schema has it.
    root = keys[("manifest", "validation")]["$ref"].rsplit("/", 1)[-1]
    schema: JsonNode = defs.pop(root)
    defs["Operation"] = copy.deepcopy(keys[("operation", "validation")])
    unions: JsonNode = {}
    defs = _name_unions(defs, unions)
    schema = _name_unions(schema, unions)
    schema["$defs"] = {**defs, **unions}
    return schema


def _finished(schema: JsonNode, schema_id: str, title: str) -> dict[str, Any]:
    schema = _spec_names(schema)
    schema["$schema"] = _DRAFT
    schema["$id"] = schema_id
    schema["title"] = title
    schema["x-gstl-version"] = GSTL_VERSION
    return json.loads(json.dumps(schema, sort_keys=True))


def manifest_json_schema() -> dict[str, Any]:
    """The JSON Schema (draft 2020-12) of a GSTL manifest in authoring form.

    Returns:
        A fresh dict, keys sorted; callers may mutate it.
    """
    schema = _base_schema()
    _authoring_steps(schema)
    for rule in sorted(SUGAR, key=lambda rule: rule in _ALIAS_RULES):
        SUGAR[rule](schema)
    return _finished(schema, GSTL_SCHEMA_ID, "GSTL manifest")


def _normal_names(schema: JsonNode) -> None:
    """Each aliased member under its normal name only (the registry's ``ALIASES``)."""
    from graflo.architecture.evolution.normal_form import ALIASES

    for model, written, other in ALIASES:
        for body in _bodies(schema, model):
            properties = body.get("properties", {})
            if other in properties and written not in properties:
                properties[written] = properties.pop(other)
                body["properties"] = dict(sorted(properties.items()))
                required = body.get("required")
                if required is not None:
                    body["required"] = [written if n == other else n for n in required]


def _properties_as_objects(schema: JsonNode) -> None:
    """S3 undone: where an operation takes a property by name, the normal form
    writes the object."""
    named = {"anyOf": [{"type": "string"}, _ref("Property")]}
    for node in list(_nodes(schema)):
        for key in ("items", "additionalProperties"):
            if node.get(key) == named:
                node[key] = _ref("Property")


def _no_default_ingestion(schema: JsonNode) -> None:
    """S14 undone: an ``ingestion_model`` with every member at its default is
    left out of the normal form."""
    from graflo.architecture.contract.ingestion.model import IngestionModel

    defaults = IngestionModel().model_dump(mode="json", by_alias=True)
    schema["$defs"]["IngestionModel"]["not"] = {
        "properties": {name: {"const": value} for name, value in defaults.items()}
    }


def normal_json_schema() -> dict[str, Any]:
    """The JSON Schema (draft 2020-12) of a GSTL manifest in normal form.

    The same ``$defs`` as :func:`manifest_json_schema`, admitting only what the
    normal form writes: no sugar spelling, every step with ``type``, members
    under their normal names, no ``ingestion_model`` left at its defaults.

    Returns:
        A fresh dict, keys sorted; callers may mutate it.
    """
    schema = _base_schema()
    _normal_names(schema)
    _properties_as_objects(schema)
    _no_default_ingestion(schema)
    return _finished(schema, GSTL_NORMAL_SCHEMA_ID, "GSTL manifest, normal form")
