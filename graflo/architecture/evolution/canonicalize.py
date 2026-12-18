"""Canonical form: the payload a content hash is taken over.

Two manifests that describe the same world model must hash equal. The minimal
canonical dict produced by
:meth:`~graflo.architecture.base.ConfigBaseModel.to_minimal_canonical_dict`
already normalizes defaults, ``None``, aliases and key order. What it does not
normalize is **list order** -- and most lists in the contract are declaration
order over a set, so two identical schemas authored in different order, or one
authored and one replayed (``apply_add_vertices`` appends), hash differently.

This module adds exactly that one normalization, driven by :data:`LIST_ORDER`
below: a total classification of every list-typed field reachable from
``GraphManifest`` as :attr:`ListOrder.SORTED` or :attr:`ListOrder.PRESERVED`.

The asymmetry that decides every doubtful case
----------------------------------------------

The two mistakes are not equally bad.

* Marking an order-**significant** list ``SORTED`` makes two *different* world
  models hash **equal**. A false positive: lineage merges two things that are
  not the same, and nothing downstream can detect it.
* Marking an order-**insignificant** list ``PRESERVED`` makes two *identical*
  world models hash **differently**. A false negative: a missed dedup, a
  redundant commit. Visible, harmless, and fixable later by moving the entry.

So **when in doubt, preserve**. Every ``SORTED`` entry is a positive claim that
order carries no meaning in that field, and needs a reason. ``PRESERVED`` is the
safe default and is used for anything whose ordering semantics are not settled.

Sorting is by the canonical JSON rendering of each element, not by a per-field
key. That is total over heterogeneous unions (``BindingsRegistry.connectors``
holds five connector types), needs no tie-break rule, and cannot be
input-order-dependent: elements that compare equal are byte-identical and
therefore interchangeable. Nothing reads this order -- it is hash-side only, and
authored YAML keeps its declaration order.

Nesting is independent. ``Edge.identities`` is ``list[list[str]]`` marked
``SORTED``: the outer list of alternative keys is sorted, while each inner
composite key keeps its order, because ``(a, b)`` and ``(b, a)`` are different
keys.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from typing import Any, Literal, get_args, get_origin

import rfc8785
from pydantic import BaseModel
from pydantic_core import to_jsonable_python

from graflo.architecture.base import NORMAL_FORM

#: The canonical version of GSTL (spec §6.7), mixed into the hashed bytes. It
#: changes only with the specification: its canonical-form rules, the defaults
#: of Appendix A, the list order of Appendix B or a derivation rule of
#: Appendix F. ``test_spec_appendices.py`` fails when the code drifts from them.
CANON_VERSION: str = "gstl/canon@1"


class ListOrder(str, Enum):
    """Whether a list field's order carries meaning."""

    #: Order is not meaning: the list is a set written down in some order.
    SORTED = "sorted"
    #: Order is meaning: a program, a precedence chain, a composite key, a
    #: projection, or anything not yet established to be otherwise.
    PRESERVED = "preserved"


SORTED = ListOrder.SORTED
PRESERVED = ListOrder.PRESERVED

#: The audit table. Keyed by ``(model class name, field name)`` -- names only,
#: so this module imports no contract model and adds no layering edge.
#:
#: Every list-typed field reachable from ``GraphManifest`` must appear here;
#: ``test_canonicalize.py`` walks the model tree and fails on any that does not,
#: so a new list field cannot ship silently classified.
LIST_ORDER: dict[tuple[str, str], ListOrder] = {
    # ── Schema: vertices, edges, fields ─────────────────────────────────────
    # Declaration sets, matched by name or endpoints everywhere they are read.
    ("VertexConfig", "vertices"): SORTED,
    ("EdgeConfig", "edges"): SORTED,
    # Declaration sets: each relation has at most one inverse, and pairs and
    # symmetric names are looked up by name, never by position.
    ("EdgeConfig", "inverses"): SORTED,
    ("EdgeConfig", "symmetric"): SORTED,
    ("Vertex", "properties"): SORTED,
    ("Edge", "properties"): SORTED,
    ("Vertex", "secondary_identities"): SORTED,
    # Alternative edge keys, already deduped by tuple in `normalize_identity_keys`
    # and read by iterating all of them -- no precedence. Each inner key keeps
    # its own order, which the sort does not touch.
    ("Edge", "identities"): SORTED,
    # A value is split on every separator, so their order changes no part.
    ("PropertyParts", "split"): SORTED,
    # ── Identity ────────────────────────────────────────────────────────────
    # `Vertex.identity` order is load-bearing: a backend's `vertex_address`
    # resolves an endpoint through the *first* identity field present, a
    # NebulaGraph VID joins the values in order, and composite primary-key and
    # edge-table endpoint columns follow it.
    ("Vertex", "identity"): PRESERVED,
    # The identity digest is order-free by contract: its payload is a JSON
    # object `{field: value}` hashed with sorted keys, so these name a set of
    # digest inputs. `when_all_present` is a presence test over a set.
    ("Vertex", "hash_identity_properties"): SORTED,
    ("IdentityBranch", "properties"): SORTED,
    ("IdentityBranch", "when_all_present"): SORTED,
    # First branch whose properties are all present wins: this is a precedence
    # chain, and the ontology records it with an explicit `gf:artifactIndex`.
    ("IdentityFunnel", "branches"): PRESERVED,
    # A composite lookup key: order decides the key tuple and the index column
    # order, exactly as for `Vertex.identity`.
    ("SecondaryIdentity", "properties"): PRESERVED,
    # ── Indexes and physical profile ────────────────────────────────────────
    # Compound-index column order is significant to every backend that has one.
    ("Index", "properties"): PRESERVED,
    # ...but the set of indexes on a vertex or edge is not ordered.
    ("DatabaseProfile", "vertex_indexes"): SORTED,
    ("DatabaseProfile", "edge_specs"): SORTED,
    # A set of relation names, looked up by name.
    ("DatabaseProfile", "native_inverses"): SORTED,
    ("EdgePhysicalSpec", "indexes"): SORTED,
    ("DefaultPropertyValues", "edges"): SORTED,
    # ── Semantics: sets of external terms ───────────────────────────────────
    ("Semantics", "exact_match"): SORTED,
    ("Semantics", "synonyms"): SORTED,
    ("Semantics", "close_match"): SORTED,
    ("Semantics", "broader"): SORTED,
    ("PropertySemantics", "exact_match"): SORTED,
    ("PropertySemantics", "synonyms"): SORTED,
    ("PropertySemantics", "close_match"): SORTED,
    ("PropertySemantics", "broader"): SORTED,
    # Sets of parents: rdfs:subClassOf and rdfs:subPropertyOf have no order.
    ("Vertex", "subclass_of"): SORTED,
    ("Edge", "subproperty_of"): SORTED,
    # ── Ingestion ───────────────────────────────────────────────────────────
    # Resources run in declaration order, with a barrier between them: a later
    # one may read what an earlier one wrote (edges over its vertices, a
    # secondary-identity endpoint, extra weights).
    ("IngestionModel", "resources"): PRESERVED,
    # A registry, resolved by name.
    ("IngestionModel", "transforms"): SORTED,
    # An ordered actor program. The single most order-significant field in the
    # contract, and the reason a pipeline is one indivisible slot to three-way
    # merge as well.
    ("ResourceConfig", "pipeline"): PRESERVED,
    # Inside a step. Whether any of these lists is a set has not been
    # established, and preserving is the safe direction.
    ("DescendActorConfig", "pipeline"): PRESERVED,
    ("EdgeActorConfig", "links"): PRESERVED,
    ("EdgeActorConfig", "properties"): PRESERVED,
    ("EdgeActorConfig", "source_match"): PRESERVED,
    ("EdgeActorConfig", "target_match"): PRESERVED,
    ("EdgeActorConfig", "vertex_weights"): PRESERVED,
    ("EdgeLinkConfig", "source_match"): PRESERVED,
    ("EdgeLinkConfig", "target_match"): PRESERVED,
    ("TransformCallConfig", "input"): PRESERVED,
    ("TransformCallConfig", "input_groups"): PRESERVED,
    ("TransformCallConfig", "output"): PRESERVED,
    ("TransformCallConfig", "output_groups"): PRESERVED,
    ("TransformGuardConfig", "values"): PRESERVED,
    ("VertexActorConfig", "keep_properties"): PRESERVED,
    ("VertexRouterActorConfig", "keep_properties"): PRESERVED,
    ("VertexRouterActorConfig", "lookup_only"): PRESERVED,
    ("VertexRouterActorConfig", "vertex_types"): PRESERVED,
    # Selector and membership sets.
    ("ResourceConfig", "merge_collections"): SORTED,
    ("ResourceConfig", "infer_edge_only"): SORTED,
    ("ResourceConfig", "infer_edge_except"): SORTED,
    ("ResourceConfig", "extra_weights"): SORTED,
    ("ResourceExtraWeightEntry", "vertex_weights"): SORTED,
    # Owned edges: a set; each names its edge and owner, so order says nothing.
    ("ResourceSync", "edges"): SORTED,
    # Owned child types: a set, each named by its type.
    ("ResourceSync", "vertices"): SORTED,
    # Aggregate declarations: sets, each element named by its type or edge id.
    ("ResourceAggregate", "defines"): SORTED,
    ("ResourceAggregate", "edges"): SORTED,
    ("AggregateRoot", "properties"): SORTED,
    # Vertex properties copied onto an edge under their own names: a set.
    ("Weight", "properties"): SORTED,
    # A transform's argument binding: these name the doc fields fed to a
    # function's positional parameters and the fields its results are written
    # back to. Order *is* the binding. Declared as `tuple[str, ...]` rather than
    # a list, which is why the classification has to cover sequences and not
    # just `list` -- the runtime guard is what caught these.
    ("ProtoTransform", "input"): PRESERVED,
    ("ProtoTransform", "output"): PRESERVED,
    ("ProtoTransform", "input_groups"): PRESERVED,
    ("ProtoTransform", "output_groups"): PRESERVED,
    # ── Provenance ──────────────────────────────────────────────────────────
    # Parent commit ids, position-significant: the *first* parent is the one a
    # merge's ops are materialized against. Excluded from every content hash
    # anyway (identity is path-independent), but it still needs a decision --
    # the classification is over the model tree, not over what gets hashed.
    ("Provenance", "parents"): PRESERVED,
    # Which document keys a key-selection step includes or excludes: membership,
    # not order. The mode (`all` / `include` / `exclude`) is a separate field.
    ("KeySelectionConfig", "names"): SORTED,
    # ── Bindings ────────────────────────────────────────────────────────────
    # Wiring entries and registries, all resolved by name.
    ("BindingsRegistry", "connectors"): SORTED,
    ("BindingsRegistry", "connector_templates"): SORTED,
    ("BindingsRegistry", "connector_connection"): SORTED,
    ("BindingsRegistry", "resource_connector"): SORTED,
    # Membership sets on a connector.
    ("KafkaConnector", "topics"): SORTED,
    ("APIConnector", "retry_status_forcelist"): SORTED,
    ("SparqlConnector", "typed_objects"): SORTED,
    # SQL shape: join order and projection order are both meaning.
    ("TableConnector", "joins"): PRESERVED,
    ("TableConnector", "select_columns"): PRESERVED,
    ("JoinClause", "select_fields"): PRESERVED,
    # ── Filters ─────────────────────────────────────────────────────────────
    # A filter is an expression tree. `deps` are operands (comparison and
    # range operators are not commutative) and `value` is an operand tuple.
    # Both preserved: they render to six dialects and the orderings that are
    # safe to sort have not been established per operator.
    ("FilterExpression", "deps"): PRESERVED,
    ("FilterExpression", "value"): PRESERVED,
    ("TableConnector", "filters"): PRESERVED,
    ("Vertex", "filters"): PRESERVED,
}


#: Mapping fields whose *values* are still contract structure, so classification
#: continues through them.
#:
#: Descending into a mapping otherwise stops classification. Almost every dict
#: in the contract is free-form user payload -- transform ``params``, connector
#: ``row_annotations`` and ``headers``, ``force_types``, weight ``map`` and
#: ``filter``, property defaults -- and a list inside one of those is arbitrary
#: user data with no ordering semantics GraFlo may assert. Preserving it is
#: right, and raising on it would be noise.
#:
#: ``DatabaseProfile.vertex_indexes`` (``dict[str, list[Index]]``) is currently
#: the only typed mapping in the tree. A new one added later is not classified
#: by default -- the safe direction -- and ``test_canonicalize.py`` flags it.
CLASSIFIED_MAPPINGS: frozenset[tuple[str, str]] = frozenset(
    {
        ("DatabaseProfile", "vertex_indexes"),
    }
)


class UnclassifiedListField(LookupError):
    """A list field reached during canonicalization is absent from LIST_ORDER.

    Raised rather than guessed: a default of either kind would silently decide
    a hash question that this module exists to make explicit.
    """

    def __init__(self, model_name: str, field_name: str) -> None:
        super().__init__(
            f"list field {model_name}.{field_name} is not classified in "
            f"LIST_ORDER ({__name__}). Add it as SORTED (order carries no "
            f"meaning -- state why) or PRESERVED (order is meaning, or is not "
            f"settled), and bump CANON_VERSION if any existing entry moved."
        )
        self.model_name = model_name
        self.field_name = field_name


def canonical_bytes(value: Any) -> bytes:
    """The canonical rendering of a JSON value: RFC 8785 (JCS), as UTF-8 bytes.

    Raises ``rfc8785.CanonicalizationError`` for a value outside I-JSON: NaN, an
    infinity, an integer beyond ±(2^53 - 1), an unpaired surrogate, or anything
    that is not a JSON value.
    """
    return rfc8785.dumps(value)


def json_equal(left: Any, right: Any) -> bool:
    """Whether two JSON values render to the same canonical bytes.

    Structural, without rendering: numbers compare by value (``1 == 1.0``, as
    RFC 8785 renders both ``1``), a boolean never equals a number, and a key's
    order does not matter.
    """
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left == right
    if isinstance(left, dict):
        return (
            isinstance(right, dict)
            and left.keys() == right.keys()
            and all(json_equal(value, right[key]) for key, value in left.items())
        )
    if isinstance(left, list):
        return (
            isinstance(right, list)
            and len(left) == len(right)
            and all(json_equal(a, b) for a, b in zip(left, right))
        )
    if isinstance(left, (int, float)):
        return isinstance(right, (int, float)) and left == right
    return type(left) is type(right) and left == right


def _sort_key(element: Any) -> bytes:
    """Total order over canonically rendered elements: their UTF-8 bytes."""
    return canonical_bytes(element)


@dataclass(frozen=True)
class Walk:
    """What the traversal does with the classification it applies.

    The default is the content-hash form. Another walk reuses the same
    classification for another purpose -- the order a manifest is written in --
    and cannot change what is hashed.
    """

    #: Order of the elements of a ``SORTED`` list.
    sort_key: Callable[[Any], Any] = _sort_key
    #: Rewrite the key order of each rendered model; ``None`` keeps it.
    order_keys: Callable[[dict[str, Any]], dict[str, Any]] | None = None
    #: Sort the keys of a ``CLASSIFIED_MAPPINGS`` value.
    sort_mapping_keys: bool = False
    #: Remove every member equal to its constant default (spec §6.2). The
    #: payload is then the full dump, nulls included.
    omit_defaults: bool = True
    #: The order of a list :data:`LIST_ORDER` does not classify; ``None``
    #: refuses it (:class:`UnclassifiedListField`).
    unclassified: ListOrder | None = None


HASH_WALK = Walk()


#: The members that select the type of a union (spec §6.2): never omitted, even
#: when equal to their default. A discriminator is a single-value ``Literal``
#: field under one of these names; ``test_canonicalize.py`` checks the set
#: against the discriminated unions of the contract and the operations.
DISCRIMINATOR_NAMES: frozenset[str] = frozenset({"op", "type", "mode"})

#: What :func:`constant_default` returns for a required or computed member.
NO_DEFAULT = object()
#: Every canonical dump is of the normal form (spec §5.4).
_NORMAL: dict[str, bool] = {NORMAL_FORM: True}
_DEFAULTS: dict[tuple[type, str], Any] = {}


def is_discriminator(info: Any, name: str) -> bool:
    """Whether the field *name* (its ``FieldInfo``) is a union discriminator."""
    annotation = info.annotation
    return (
        name in DISCRIMINATOR_NAMES
        and get_origin(annotation) is Literal
        and len(get_args(annotation)) == 1
    )


def constant_default(model: type[BaseModel], name: str) -> Any:
    """The constant default of *model*'s field *name*, as a canonical JSON value.

    ``NO_DEFAULT`` when the field is required, or its default is computed from
    the other members (a ``default_factory`` that takes the validated data):
    such a member is never omitted. Spec Appendix A lists the same values.
    """
    key = (model, name)
    if key in _DEFAULTS:
        return _DEFAULTS[key]
    info = model.model_fields[name]
    rendered: Any = NO_DEFAULT
    if not info.is_required():
        try:
            default: Any = info.get_default(call_default_factory=True)
        except TypeError:
            default = NO_DEFAULT
        if default is not NO_DEFAULT:
            dumped = (
                default.model_dump(mode="json", by_alias=True, context=_NORMAL)
                if isinstance(default, BaseModel)
                else to_jsonable_python(default, by_alias=True, context=_NORMAL)
            )
            rendered = _canonicalize_value(
                default,
                dumped,
                model_name=model.__name__,
                field_name=name,
                classify=True,
                # The member's own value is classified by its own walk; a
                # default only needs a rendering to compare against.
                walk=OP_WALK,
            )
    _DEFAULTS[key] = rendered
    return rendered


def _model_fields(obj: Any) -> dict[str, Any] | None:
    """Pydantic ``model_fields`` for *obj*, or None when it is not a model."""
    fields = getattr(type(obj), "model_fields", None)
    return fields if isinstance(fields, dict) else None


def dump_key(name: str, info: Any) -> str:
    """The key *name* is rendered under by ``model_dump(by_alias=True)``.

    ``serialization_alias`` must be consulted first: the contract sets several
    fields through ``AliasChoices`` (``graph_schema`` dumps as ``schema``), and
    those leave ``alias`` itself as ``None``. Reading only ``alias`` silently
    misses the key in the payload and skips that whole subtree -- which reads
    exactly like the canonicalization not being applied at all.
    """
    return getattr(info, "serialization_alias", None) or info.alias or name


def walk_payload(model: Any, payload: Any, walk: Walk) -> Any:
    """Apply *walk* to *payload*, the ``model_dump(by_alias=True)`` of *model*.

    Lists are classified by :data:`LIST_ORDER`, exactly as for the hash.
    """
    return _canonicalize_node(model, payload, walk)


def _canonicalize_node(obj: Any, payload: Any, walk: Walk = HASH_WALK) -> Any:
    """Rewrite *payload* -- the dump of *obj* -- into canonical order.

    Walks the model instances and their rendered payload in lockstep: the
    instances carry the exact classes the audit table is keyed by, and the
    payload carries the serialization rules already settled elsewhere. Both
    orders agree because ``model_dump`` preserves list order.
    """
    fields = _model_fields(obj)
    if fields is None or not isinstance(payload, dict):
        return payload

    for name, info in fields.items():
        key = dump_key(name, info)
        if key not in payload:
            continue
        rendered = _canonicalize_value(
            getattr(obj, name, None),
            payload[key],
            model_name=type(obj).__name__,
            field_name=name,
            classify=True,
            walk=walk,
        )
        if walk.omit_defaults and _is_omitted(type(obj), name, info, rendered):
            del payload[key]
        else:
            payload[key] = rendered
    return walk.order_keys(payload) if walk.order_keys is not None else payload


def _is_omitted(model: type[BaseModel], name: str, info: Any, rendered: Any) -> bool:
    """Spec §6.2: a member equal to its constant default, discriminators kept."""
    default = constant_default(model, name)
    return (
        default is not NO_DEFAULT
        and not is_discriminator(info, name)
        and json_equal(rendered, default)
    )


def _canonicalize_value(
    value: Any,
    node: Any,
    *,
    model_name: str,
    field_name: str,
    classify: bool,
    walk: Walk = HASH_WALK,
) -> Any:
    """Canonicalize one rendered *node*, guided by its live *value*.

    ``classify`` says whether a list found here is still *this field's* list.
    Descending through a mapping keeps it true -- ``vertex_indexes`` is a dict
    of index lists, and each list is the field's own. Descending into a list's
    *elements* sets it false: an inner list is a nested structure with its own
    ordering semantics (a composite key inside ``Edge.identities``), never a
    second application of the outer field's policy. Entering a nested model
    resets attribution entirely and classification resumes there.
    """
    if _model_fields(value) is not None and isinstance(node, dict):
        return _canonicalize_node(value, node, walk)

    if isinstance(node, list):
        # A list or tuple field dumps as a list; its live value is either.
        items = (
            value
            if isinstance(value, (list, tuple)) and len(value) == len(node)
            else None
        )
        node = [
            _canonicalize_value(
                items[index] if items is not None else None,
                element,
                model_name=model_name,
                field_name=field_name,
                classify=False,
                walk=walk,
            )
            for index, element in enumerate(node)
        ]
        if not classify:
            return node
        order = LIST_ORDER.get((model_name, field_name), walk.unclassified)
        if order is None:
            raise UnclassifiedListField(model_name, field_name)
        if order is PRESERVED:
            return node
        return sorted(node, key=walk.sort_key)

    if isinstance(node, dict):
        source = value if isinstance(value, dict) else {}
        inner = classify and (model_name, field_name) in CLASSIFIED_MAPPINGS
        rendered = {
            map_key: _canonicalize_value(
                source.get(map_key),
                element,
                model_name=model_name,
                field_name=field_name,
                classify=inner,
                walk=walk,
            )
            for map_key, element in node.items()
        }
        if inner and walk.sort_mapping_keys:
            return dict(sorted(rendered.items()))
        return rendered

    return node


#: Operations (spec §8.1): a list the manifest's table does not classify
#: keeps its order, the safe direction.
OP_WALK = Walk(unclassified=PRESERVED)


def canonical_op_payload(op: Any) -> dict[str, Any]:
    """The operation payload a commit records (spec §8.1).

    The canonical form of *op*, computed as for a manifest: every member equal
    to its constant default removed, ``op`` always kept, lists ordered by
    :data:`LIST_ORDER` and otherwise preserved.
    """
    payload = op.model_dump(mode="json", by_alias=True, context=_NORMAL)
    return _canonicalize_node(op, payload, OP_WALK)


def canonical_payload(model: Any) -> Any:
    """Canonical, hashable payload for any GraFlo config model (spec §6.2, §6.3).

    The full JSON dump of *model*, with every member equal to its constant
    default removed (``null`` is a value like any other; discriminators are
    kept) and every order-insignificant list sorted. Raises
    :class:`UnclassifiedListField` if the model tree reaches a list field the
    audit table does not classify.
    """
    payload = model.model_dump(mode="json", by_alias=True, context=_NORMAL)
    return _canonicalize_node(model, payload)
