"""Where every name in a manifest lives: one declaration per model class.

A **reference** is a place in a model that holds the name of a vertex, a
relation, a resource, a vertex property or a secondary identity. Each model
class reachable from a manifest declares its places once, in :data:`TABLE`;
a class that holds no name says so with an empty entry. Everything that needs
to know where names are is derived from that declaration:

* what a part of a manifest reads (:func:`reads`): each reference reads the
  slots its place declares, and an entry adds the reads that depend on several
  of its fields at once (an edge step's edge slot, a namespace an open step
  may reach);
* the plain rename of vertices, relations and resources (:func:`renamed`),
  which maps every place of those kinds at once.

A place names its field, its kind, its shape (one name, a list, dict keys,
dict values, rows) and where the owner of a property or secondary-identity
name comes from: a sibling field, or the vertex the enclosing place hands down
(:class:`Context`). Nested models are reached through :class:`Models`.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from pydantic import BaseModel

from graflo.architecture.refusal import OpRefusal

from .footprint import (
    PROPERTY,
    PROPERTY_NAMES,
    Slot,
    edge_property_slot,
    edge_slot,
    property_slot,
    relation_slot,
    resource_slot,
    vertex_slot,
)
from .refusal_subjects import names as subject_names


class Kind(StrEnum):
    """What a reference names."""

    VERTEX = "vertex"
    RELATION = "relation"
    RESOURCE = "resource"
    PROPERTY = "property"
    """A property of a vertex; its owner is the vertex."""
    SECONDARY = "secondary"
    """A secondary identity of a vertex, by name; its owner is the vertex."""


# Facets: which slots a reference reads, relative to what it names.

#: The named thing's own slot (a property's or a secondary identity's: under
#: its owner).
NAME = "name"
#: A vertex's identity, or its secondary identities.
IDENTITY = "identity"
SECONDARY = "secondary"
#: A relation's declared inverse.
INVERSE = "inverse"
#: Every edge a relation has in the base, and the edges' endpoints: what a
#: declaration about the relation lasts by.
DECLARED = "declared"

#: Facets per kind when a place does not say.
DEFAULT_READS: dict[Kind, tuple[str, ...]] = {
    Kind.VERTEX: (NAME, PROPERTY_NAMES),
    Kind.RELATION: (NAME,),
    Kind.RESOURCE: (NAME,),
    Kind.PROPERTY: (NAME,),
    Kind.SECONDARY: (NAME,),
}


@dataclass(frozen=True, slots=True)
class Ref:
    """One name a model holds, what it names, and the slots it reads."""

    kind: Kind
    name: str
    owner: str | None
    reads: frozenset[Slot]


@dataclass(frozen=True, slots=True)
class Context:
    """What a place needs beyond its model.

    *owner* is the vertex the enclosing place hands down (a dict key, or the
    enclosing model's own vertex); *base* the manifest, for reads that depend
    on what the schema declares; *scope* the classes in scope at a step, when
    the reads are taken during a walk of the pipeline; *declared* the schema's
    classes before a rename, which a router is evolved against; *roles* what
    each role of the pipeline can hold (``None``: any class).
    """

    owner: str | None = None
    base: Any = None
    scope: frozenset[str] | None = None
    declared: Collection[str] | None = None
    roles: Mapping[str, frozenset[str] | None] | None = None

    def under(self, owner: str | None) -> Context:
        return Context(owner, self.base, self.scope, self.declared, self.roles)


def _declared_edges(relation: str, base: Any) -> set[Slot]:
    """The edges *relation* has in *base*, and their endpoints."""
    schema = base.graph_schema if base is not None else None
    if schema is None:
        return set()
    wanted = relation_slot(relation)
    out: set[Slot] = set()
    for edge in schema.core_schema.edge_config.edges:
        if edge.relation is not None and relation_slot(edge.relation) == wanted:
            out |= {
                edge_slot(edge.source, edge.target, edge.relation),
                vertex_slot(edge.source),
                vertex_slot(edge.target),
            }
    return out


def _slots(
    kind: Kind,
    name: str,
    owner: str | None,
    facets: tuple[str, ...],
    ctx: Context,
) -> set[Slot]:
    out: set[Slot] = set()
    for facet in facets:
        if kind is Kind.VERTEX:
            slot = vertex_slot(name)
            out.add(slot if facet == NAME else (*slot, facet))
        elif kind is Kind.RELATION:
            if facet == NAME:
                out.add(relation_slot(name))
            elif facet == INVERSE:
                out.add((*relation_slot(name), INVERSE))
            else:
                out |= {relation_slot(name)} | _declared_edges(name, ctx.base)
        elif kind is Kind.RESOURCE:
            out.add(resource_slot(name))
        elif owner is None:
            continue
        elif kind is Kind.PROPERTY:
            out.add(property_slot(owner, name))
        else:
            out.add((*vertex_slot(owner), SECONDARY))
    return out


#: Names, by kind, mapped to new names: the argument of :func:`renamed`.
Renames = Mapping[Kind, Mapping[str, str]]


# ── places ──────────────────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class Place:
    """Where a model holds names of one kind, and the slots each reads.

    *owner*, for a property or secondary-identity name: ``"member:<name>"``
    takes the vertex a sibling field names, ``"context"`` the vertex the
    enclosing place hands down. *reads* is the facets each name reads; by
    default, those of its kind (:data:`DEFAULT_READS`).
    """

    field: str
    kind: Kind
    owner: str | None = None
    reads: tuple[str, ...] | None = None

    def owner_of(self, model: Any, ctx: Context) -> str | None:
        if self.owner is None:
            return None
        if self.owner == "context":
            return ctx.owner
        value = getattr(model, self.owner.removeprefix("member:"))
        return value if isinstance(value, str) else None

    def ref(self, name: str, model: Any, ctx: Context) -> Ref:
        owner = self.owner_of(model, ctx)
        facets = DEFAULT_READS[self.kind] if self.reads is None else self.reads
        return Ref(
            self.kind,
            name,
            owner,
            frozenset(_slots(self.kind, name, owner, facets, ctx)),
        )

    def names(self, value: Any) -> Iterator[str]:
        """The names *value*, the field's value, holds."""
        raise NotImplementedError

    def refs(self, model: Any, ctx: Context) -> Iterator[Ref]:
        for name in self.names(getattr(model, self.field)):
            yield self.ref(name, model, ctx)

    def map(self, value: Any, rename: Callable[[str], str]) -> Any:
        """*value*, the field's value, with each name mapped by *rename*."""
        raise NotImplementedError


class One(Place):
    """The field holds one name, or nothing."""

    def names(self, value: Any) -> Iterator[str]:
        if isinstance(value, str):
            yield value

    def map(self, value: Any, rename: Callable[[str], str]) -> Any:
        return rename(value) if isinstance(value, str) else value


class Many(Place):
    """The field holds a list of names; anything else (a flag) holds none."""

    def names(self, value: Any) -> Iterator[str]:
        if isinstance(value, list):
            yield from (name for name in value if isinstance(name, str))

    def map(self, value: Any, rename: Callable[[str], str]) -> Any:
        if not isinstance(value, list):
            return value
        return [rename(name) if isinstance(name, str) else name for name in value]


class Values(Place):
    """The field is a dict whose values are names."""

    def names(self, value: Any) -> Iterator[str]:
        if isinstance(value, dict):
            yield from (name for name in value.values() if isinstance(name, str))

    def map(self, value: Any, rename: Callable[[str], str]) -> Any:
        if not isinstance(value, dict):
            return value
        return {
            key: rename(name) if isinstance(name, str) else name
            for key, name in value.items()
        }


@dataclass(frozen=True, slots=True)
class Rows(Place):
    """The field is a list whose dict rows hold a name under *key*.

    Model rows in the same list are reached through :class:`Models`.
    """

    key: str = ""

    def names(self, value: Any) -> Iterator[str]:
        for row in value or ():
            if isinstance(row, dict) and isinstance(row.get(self.key), str):
                yield row[self.key]

    def map(self, value: Any, rename: Callable[[str], str]) -> Any:
        return [
            {**row, self.key: rename(row[self.key])}
            if isinstance(row, dict) and isinstance(row.get(self.key), str)
            else row
            for row in value
        ]


@dataclass(frozen=True, slots=True)
class Keys(Place):
    """The field is a dict whose keys are names.

    *inner* says what each value holds, owned by the key's vertex: property
    names as its keys (``"property-keys"``), one secondary identity
    (``"secondary"``), an endpoint selector (``"selector"``), or models with
    entries of their own (``"models"``). Values are never renamed: they hold
    property and identity names only. Renamed keys that meet keep one entry
    when their values agree, and are refused otherwise.
    """

    inner: str | None = None

    def names(self, value: Any) -> Iterator[str]:
        if isinstance(value, dict):
            yield from (name for name in value if isinstance(name, str))

    def refs(self, model: Any, ctx: Context) -> Iterator[Ref]:
        value = getattr(model, self.field)
        if not isinstance(value, dict):
            return
        for key, held in value.items():
            if not isinstance(key, str):
                continue
            yield self.ref(key, model, ctx)
            yield from _inner_refs(self.inner, held, key, ctx)

    def map(self, value: Any, rename: Callable[[str], str]) -> Any:
        if not isinstance(value, dict):
            return value
        out: dict[Any, Any] = {}
        for key, held in value.items():
            new = rename(key) if isinstance(key, str) else key
            if new in out and out[new] != held:
                raise OpRefusal(
                    f"renaming {key!r} to {new!r} meets an entry of {self.field} "
                    f"that says otherwise ({out[new]!r} and {held!r}); make them "
                    "agree first",
                    check="definition-conflict",
                    subjects=subject_names({key, new}),
                )
            out[new] = held
        return out


def _inner_refs(
    inner: str | None, held: Any, owner: str, ctx: Context
) -> Iterator[Ref]:
    if inner == "property-keys" and isinstance(held, dict):
        for name in held:
            yield Ref(
                Kind.PROPERTY, name, owner, frozenset({property_slot(owner, name)})
            )
    elif inner == "secondary" and isinstance(held, str):
        yield Ref(Kind.SECONDARY, held, owner, frozenset())
    elif inner == "selector":
        yield from _plain_selector_refs(held, owner)
    elif inner == "models":
        for child in held if isinstance(held, list) else [held]:
            if isinstance(child, BaseModel):
                yield from references(child, ctx.under(owner))


#: The selector keywords that name no identity of their own.
_SELECTOR_KEYWORDS = frozenset({"identity", "secondary"})


def _plain_selector_refs(selector: Any, owner: str | None) -> Iterator[Ref]:
    """A plain selector's names: a secondary identity, or a list of properties."""
    if isinstance(selector, str) and selector not in _SELECTOR_KEYWORDS:
        yield Ref(Kind.SECONDARY, selector, owner, frozenset())
    elif isinstance(selector, list):
        for name in selector:
            if isinstance(name, str):
                yield Ref(Kind.PROPERTY, name, owner, frozenset())


@dataclass(frozen=True, slots=True)
class Selector(Place):
    """An edge intent's endpoint selector: plain, or one per class.

    Its reads are the entry's: an endpoint matched by a selector depends on
    the identities it may match on.
    """

    endpoint: str = ""

    def refs(self, model: Any, ctx: Context) -> Iterator[Ref]:
        value = getattr(model, self.field)
        if isinstance(value, dict):
            for key, plain in value.items():
                yield Ref(Kind.VERTEX, key, None, frozenset())
                yield from _plain_selector_refs(plain, key)
        elif value is not None:
            yield from _plain_selector_refs(value, getattr(model, self.endpoint))

    def map(self, value: Any, rename: Callable[[str], str]) -> Any:
        # Classes merged into one keep a single entry when they selected the
        # same identity; different ones leave the merged class no single way
        # to be matched.
        if not isinstance(value, dict):
            return value
        out: dict[str, Any] = {}
        for vertex, plain in value.items():
            new = rename(vertex)
            if new in out and out[new] != plain:
                raise OpRefusal(
                    f"merging {vertex!r} into {new!r} leaves an edge endpoint with "
                    f"two selectors for it ({out[new]!r} and {plain!r}); give the "
                    "step one selector for the merged class first",
                    check="pipeline-conflict",
                    subjects=subject_names({vertex, new}),
                )
            out[new] = plain
        return out


@dataclass(frozen=True, slots=True)
class Models:
    """The field holds a model, or a list or tuple of models, with entries of their own.

    *owner* is the vertex the nested models see handed down:
    ``"member:<name>"`` the one a sibling field names, ``"context"`` the one
    handed to this model; ``None`` hands down none.
    """

    field: str
    owner: str | None = None
    renamed_by_owner: bool = False
    """The owning entry's ``rename`` renames these models itself."""

    def children(self, model: Any) -> list[BaseModel]:
        value = getattr(model, self.field)
        if isinstance(value, BaseModel):
            return [value]
        if isinstance(value, list | tuple):
            return [item for item in value if isinstance(item, BaseModel)]
        return []

    def context(self, model: Any, ctx: Context) -> Context:
        if self.owner is None:
            return ctx.under(None)
        if self.owner == "context":
            return ctx
        value = getattr(model, self.owner.removeprefix("member:"))
        return ctx.under(value if isinstance(value, str) else None)


# ── entries ─────────────────────────────────────────────────────────────────

ExtraReads = Callable[[Any, Context], set[Slot]]
Rename = Callable[[Any, Renames, Context], Any]


@dataclass(frozen=True, slots=True)
class Entry:
    """A model class's places and nested models, and the reads of several fields.

    *reads* is what the model as a whole reads beyond its names; *field_reads*
    the same for one field, so a part made of some fields reads what those
    fields do. *rename*, when set, replaces the plain rename of the model's
    own places (a router reroutes rather than substitutes); nested models are
    renamed either way.
    """

    places: tuple[Place, ...] = ()
    models: tuple[Models, ...] = ()
    reads: ExtraReads | None = None
    field_reads: Mapping[str, ExtraReads] | None = None
    rename: Rename | None = None


#: Every model class reachable from a manifest, and where it holds names.
TABLE: dict[type, Entry] = {}


#: The entry of a class that holds no name.
NAMES_NOTHING = Entry()


def declare(cls: type, entry: Entry = NAMES_NOTHING) -> None:
    """Record *entry* as where *cls* holds names; without one, it holds none."""
    TABLE[cls] = entry


def _entry(model: Any) -> Entry:
    try:
        return TABLE[type(model)]
    except KeyError:
        raise TypeError(f"no reference entry for {type(model).__name__}") from None


def references(
    model: Any, ctx: Context | None = None, *, fields: Collection[str] | None = None
) -> Iterator[Ref]:
    """Every reference *model* holds, its nested models' included.

    With *fields*, only those in the named fields.
    """
    ctx = ctx or Context()
    entry = _entry(model)
    for place in entry.places:
        if fields is None or place.field in fields:
            yield from place.refs(model, ctx)
    for nested in entry.models:
        if fields is not None and nested.field not in fields:
            continue
        sub = nested.context(model, ctx)
        for child in nested.children(model):
            yield from references(child, sub)


def reads(
    model: Any, ctx: Context | None = None, *, fields: Collection[str] | None = None
) -> set[Slot]:
    """Everything *model* reads, its nested models' included.

    With *fields*, what those fields read: their names, and the entry's reads
    tied to them; the reads of the model as a whole only without *fields*.
    """
    ctx = ctx or Context()
    entry = _entry(model)
    out: set[Slot] = set()
    for place in entry.places:
        if fields is None or place.field in fields:
            for ref in place.refs(model, ctx):
                out |= ref.reads
    for name, extra in (entry.field_reads or {}).items():
        if fields is None or name in fields:
            out |= extra(model, ctx)
    if fields is None and entry.reads is not None:
        out |= entry.reads(model, ctx)
    for nested in entry.models:
        if fields is not None and nested.field not in fields:
            continue
        sub = nested.context(model, ctx)
        for child in nested.children(model):
            out |= reads(child, sub)
    return out


def renamed(
    model: Any,
    renames: Renames,
    ctx: Context | None = None,
    *,
    skip: Collection[str] = (),
) -> Any:
    """*model* with every vertex, relation and resource name mapped by *renames*.

    A name *renames* does not list stays. Nested models are renamed too,
    except those under a field in *skip*; the model is returned as it is when
    nothing in it changes.

    Raises:
        OpRefusal: Renamed dict keys meet with different values, or a router
            cannot route as before under the new names.
    """
    from .pipeline_fold import revised

    ctx = ctx or Context()
    entry = _entry(model)
    if entry.rename is not None:
        model = entry.rename(model, renames, ctx)
    else:
        changes: dict[str, Any] = {}
        for place in entry.places:
            table = renames.get(place.kind)
            if not table:
                continue
            value = changes.get(place.field, getattr(model, place.field))
            changes[place.field] = place.map(
                value, lambda name, t=table: t.get(name, name)
            )
        model = revised(model, **changes)
    nested_changes: dict[str, Any] = {}
    for nested in entry.models:
        if nested.field in skip or (nested.renamed_by_owner and entry.rename):
            continue
        value = getattr(model, nested.field)
        sub = nested.context(model, ctx)
        if isinstance(value, BaseModel):
            nested_changes[nested.field] = renamed(value, renames, sub)
        elif isinstance(value, list | tuple):
            nested_changes[nested.field] = type(value)(
                renamed(item, renames, sub) if isinstance(item, BaseModel) else item
                for item in value
            )
    return revised(model, **nested_changes)


# ── declarations: the resource pipeline ────────────────────────────────────


def _intent_reads(intent: Any, ctx: Context) -> set[Slot]:
    """What one edge intent matches on and writes, beyond its names.

    An open relation reads the relation name space; an endpoint addressed by
    role, the classes the role holds (when the context knows the roles); a
    selector, the identities of the classes it selects for; a fixed endpoint
    pair, the edge it writes on each relation and, with a base, the declared
    inverse it mirrors into.
    """
    from graflo.architecture.contract.ingestion.steps.ref import relations_written

    out: set[Slot] = set()
    written = relations_written(intent)
    if written is None:
        out.add(("relation",))
    if ctx.roles is not None:
        for role in (intent.source_role, intent.target_role):
            if role is None or role not in ctx.roles:
                continue
            held = ctx.roles[role]
            out |= {("vertex",)} if held is None else {vertex_slot(v) for v in held}
    for endpoint, selector in (
        (intent.source, intent.source_match),
        (intent.target, intent.target_match),
    ):
        classes = set(selector) if isinstance(selector, dict) else set()
        if endpoint is not None and selector is not None and not classes:
            classes.add(endpoint)
        out |= {
            (*vertex_slot(v), part) for v in classes for part in (IDENTITY, SECONDARY)
        }
    if intent.source is None or intent.target is None:
        return out
    schema = ctx.base.graph_schema if ctx.base is not None else None
    edge_config = schema.core_schema.edge_config if schema is not None else None
    for relation in written or ():
        out.add(edge_slot(intent.source, intent.target, relation))
        inverse = edge_config.inverse_of(relation) if edge_config else None
        if intent.emit_inverse and inverse is not None:
            out.add(edge_slot(intent.target, intent.source, inverse))
    return out


def _edge_step_reads(step: Any, ctx: Context) -> set[Slot]:
    """An edge step's intent, when it has no links, and its relations' properties."""
    from graflo.architecture.contract.ingestion.steps.ref import relations_written

    out = _intent_reads(step, ctx) if step.links is None else set()
    if step.properties:
        relations = set(relations_written(step) or ())
        relations |= {step.relation} if step.relation is not None else set()
        relations |= set((step.relation_map or {}).values())
        for link in step.links or ():
            relations |= set(relations_written(link) or ())
        out |= {(*relation_slot(r), PROPERTY) for r in relations}
    return out


def _router_reads(router: Any, ctx: Context) -> set[Slot]:
    """A router that reaches whatever class a record names reads the vertex name space."""
    if router.vertex_types is None and not router.type_map_only:
        return {("vertex",)}
    return set()


def _transform_reads(step: Any, ctx: Context) -> set[Slot]:
    """A transform writes the properties of the classes in scope, by name."""
    return {(*vertex_slot(v), PROPERTY_NAMES) for v in ctx.scope or ()}


def _extra_weight_reads(entry: Any, ctx: Context) -> set[Slot]:
    """Weights read their edge's endpoints' properties."""
    return {
        (*vertex_slot(v), PROPERTY_NAMES)
        for v in (entry.edge.source, entry.edge.target)
    }


def _renamed_router(router: Any, renames: Renames, ctx: Context) -> Any:
    """A router reroutes under renamed classes; it is never substituted.

    It is kept as it is when it would route nothing, and a rename that folds
    classes it projects differently is refused.
    """
    from .rewrite import evolve_router

    vertices = renames.get(Kind.VERTEX)
    if not vertices:
        return router
    evolved = evolve_router(router, vertices, declared=ctx.declared)
    if len(evolved) > 1:
        raise OpRefusal(
            f"vertex_router on {router.type_field!r}: renaming "
            f"{sorted(vertices)} folds classes it projects differently; "
            "merge them with merge_vertices or canonicalize instead",
            check="pipeline-conflict",
            subjects=subject_names(vertices),
        )
    return evolved[0] if evolved else router


def _declare_pipeline() -> None:
    from graflo.architecture.contract.ingestion.aggregate import (
        AggregateEdge,
        AggregateEdgeRoot,
        AggregateRoot,
        ResourceAggregate,
    )
    from graflo.architecture.contract.ingestion.model import IngestionModel
    from graflo.architecture.contract.ingestion.resource import (
        EdgeInferSpec,
        ResourceConfig,
        ResourceExtraWeightEntry,
    )
    from graflo.architecture.contract.ingestion.steps import (
        DescendActorConfig,
        EdgeActorConfig,
        EdgeLinkConfig,
        TransformActorConfig,
        VertexActorConfig,
        VertexRouterActorConfig,
    )
    from graflo.architecture.contract.ingestion.sync import (
        ResourceSync,
        SyncEdge,
        SyncVertex,
    )
    from graflo.architecture.graph_types import Weight

    endpoint = (NAME, PROPERTY_NAMES, IDENTITY)
    intent_places: tuple[Place, ...] = (
        One("source", Kind.VERTEX, reads=endpoint),
        One("target", Kind.VERTEX, reads=endpoint),
        Selector("source_match", Kind.VERTEX, endpoint="source"),
        Selector("target_match", Kind.VERTEX, endpoint="target"),
        One("relation", Kind.RELATION),
    )
    declare(IngestionModel, Entry(models=(Models("resources"),)))
    declare(
        ResourceConfig,
        Entry(
            # A resource's own name is what it is called, not what it reads.
            places=(One("name", Kind.RESOURCE, reads=()),),
            models=(
                Models("pipeline"),
                Models("infer_edge_only"),
                Models("infer_edge_except"),
                Models("extra_weights"),
                Models("sync"),
                Models("aggregate"),
            ),
        ),
    )
    declare(
        VertexActorConfig,
        Entry(
            places=(
                One("vertex", Kind.VERTEX),
                One("find", Kind.SECONDARY, owner="member:vertex"),
                Keys("from_doc", Kind.PROPERTY, owner="member:vertex"),
                # Read through the vertex's field names.
                Many("keep_properties", Kind.PROPERTY, owner="member:vertex", reads=()),
            )
        ),
    )
    declare(
        VertexRouterActorConfig,
        Entry(
            places=(
                Values("type_map", Kind.VERTEX),
                Keys("vertex_from_map", Kind.VERTEX, inner="property-keys"),
                Many("vertex_types", Kind.VERTEX),
                Many("lookup_only", Kind.VERTEX),
                Keys(
                    "find",
                    Kind.VERTEX,
                    reads=(NAME, PROPERTY_NAMES, SECONDARY),
                    inner="secondary",
                ),
                # A router's own `from` and `keep_properties` name properties of
                # whatever class a record routes to.
                Keys("from_doc", Kind.PROPERTY),
                Many("keep_properties", Kind.PROPERTY, reads=()),
            ),
            reads=_router_reads,
            rename=_renamed_router,
        ),
    )
    declare(
        EdgeActorConfig,
        Entry(
            places=(
                *intent_places,
                Values("relation_map", Kind.RELATION),
            ),
            models=(Models("links"), Models("vertex_weights")),
            reads=_edge_step_reads,
        ),
    )
    declare(EdgeLinkConfig, Entry(places=intent_places, reads=_intent_reads))
    declare(TransformActorConfig, Entry(reads=_transform_reads))
    declare(DescendActorConfig, Entry(models=(Models("pipeline"),)))
    declare(
        EdgeInferSpec,
        Entry(
            places=(
                One("source", Kind.VERTEX),
                One("target", Kind.VERTEX),
                One("relation", Kind.RELATION),
            )
        ),
    )
    declare(
        ResourceExtraWeightEntry,
        Entry(
            models=(Models("edge"), Models("vertex_weights")),
            reads=_extra_weight_reads,
        ),
    )
    declare(
        Weight,
        Entry(
            places=(
                One("name", Kind.VERTEX),
                Many("properties", Kind.PROPERTY, owner="member:name", reads=()),
            )
        ),
    )
    declare(
        ResourceSync,
        Entry(
            places=(One("owns", Kind.VERTEX),),
            models=(
                Models("edges", owner="member:owns"),
                Models("vertices", owner="member:owns"),
            ),
        ),
    )
    declare(
        SyncVertex,
        Entry(places=(One("type", Kind.VERTEX),), models=(Models("via"),)),
    )
    declare(
        ResourceAggregate,
        Entry(models=(Models("defines"), Models("edges"))),
    )
    declare(
        AggregateRoot,
        Entry(
            places=(
                One("type", Kind.VERTEX),
                Many("properties", Kind.PROPERTY, owner="member:type"),
            )
        ),
    )
    declare(AggregateEdgeRoot, Entry(models=(Models("edge"),)))
    declare(
        AggregateEdge,
        Entry(
            places=(
                One("source", Kind.VERTEX),
                One("target", Kind.VERTEX),
                One("relation", Kind.RELATION),
            ),
            reads=_aggregate_edge_reads,
        ),
    )
    declare(
        SyncEdge,
        Entry(
            places=(
                One("source", Kind.VERTEX),
                One("target", Kind.VERTEX),
                One("relation", Kind.RELATION),
                One("owner_property", Kind.PROPERTY, owner="context"),
            )
        ),
    )


# ── declarations: the schema and its database profile ─────────────────────

#: Edge identity tokens that stand for an endpoint or the relation, not a property.
_ENDPOINT_TOKENS = frozenset({"source", "target", "relation"})


def _edge_identity_reads(edge: Any, ctx: Context) -> set[Slot]:
    """The edge properties an edge's identities key on."""
    fields = edge_property_slot(edge.source, edge.target, edge.relation)
    return {
        (*fields, token)
        for key in edge.identities
        for token in key
        if token not in _ENDPOINT_TOKENS
    }


def _edge_ref_reads(ref: Any, ctx: Context) -> set[Slot]:
    """A model naming one edge by its triple reads that edge."""
    return {edge_slot(ref.source, ref.target, ref.relation)}


def _aggregate_edge_reads(entry: Any, ctx: Context) -> set[Slot]:
    """A block's edge reads its edge, and the edge property naming its owner."""
    reads = _edge_ref_reads(entry, ctx)
    if entry.owner_property is not None:
        fields = edge_property_slot(entry.source, entry.target, entry.relation)
        reads.add((*fields, entry.owner_property))
    return reads


def _edge_spec_reads(spec: Any, ctx: Context) -> set[Slot]:
    """A physical spec reads its edge, and the properties it indexes or stores."""
    fields = edge_property_slot(spec.source, spec.target, spec.relation)
    return (
        _edge_ref_reads(spec, ctx)
        | {(*fields, f) for index in spec.indexes for f in index.properties}
        | {(*fields, f) for f in spec.property_names}
    )


def _edge_defaults_reads(entry: Any, ctx: Context) -> set[Slot]:
    """Default edge values read their edge, and the properties they fill."""
    fields = edge_property_slot(entry.source, entry.target, entry.relation)
    return _edge_ref_reads(entry, ctx) | {(*fields, f) for f in entry.values}


def _renamed_inverse_table(edge_config: Any, renames: Renames, ctx: Context) -> Any:
    """The declared inverses and symmetric relations, carried through as one table.

    A map sending a pair onto one relation, or one relation to two inverses,
    is refused (:func:`~graflo.architecture.schema.edge.remap_inverses`).
    """
    from graflo.architecture.schema.edge import remap_inverses

    from .pipeline_fold import revised

    relations = renames.get(Kind.RELATION)
    if not relations or not (edge_config.inverses or edge_config.symmetric):
        return edge_config
    inverses, symmetric = remap_inverses(
        list(edge_config.inverses),
        list(edge_config.symmetric),
        dict(relations),
        kind="rename_relations",
    )
    return revised(edge_config, inverses=inverses, symmetric=symmetric)


def _declare_schema() -> None:
    from graflo.architecture.contract.manifest import GraphManifest
    from graflo.architecture.graph_types import Index
    from graflo.architecture.schema.core import CoreSchema
    from graflo.architecture.schema.database_features import (
        DatabaseProfile,
        DefaultPropertyValues,
        EdgePhysicalSpec,
        EdgePropertyDefaults,
    )
    from graflo.architecture.schema.document import Schema
    from graflo.architecture.schema.edge import (
        Edge,
        EdgeConfig,
        EdgeInverse,
        SuperProperty,
    )
    from graflo.architecture.schema.edge_ref import EdgeRef
    from graflo.architecture.schema.identity_funnel import (
        IdentityBranch,
        IdentityFunnel,
    )
    from graflo.architecture.schema.vertex import (
        MemberOf,
        Property,
        PropertyDerived,
        SecondaryIdentity,
        SuperClass,
        Vertex,
        VertexConfig,
    )
    from graflo.filter.onto import FilterExpression

    declare(
        GraphManifest,
        Entry(
            models=(
                Models("graph_schema"),
                Models("ingestion_model"),
                Models("bindings"),
            )
        ),
    )
    declare(Schema, Entry(models=(Models("core_schema"), Models("db_profile"))))
    declare(CoreSchema, Entry(models=(Models("vertex_config"), Models("edge_config"))))
    declare(
        VertexConfig,
        Entry(
            places=(Keys("force_types", Kind.VERTEX, reads=()),),
            models=(Models("vertices"),),
        ),
    )
    declare(
        Vertex,
        Entry(
            places=(
                # A vertex's own name is what it is called, not what it reads.
                One("name", Kind.VERTEX, reads=()),
                Many("identity", Kind.PROPERTY, owner="member:name"),
                Many("hash_identity_properties", Kind.PROPERTY, owner="member:name"),
            ),
            models=(
                Models("properties", owner="member:name"),
                Models("filters", owner="member:name"),
                Models("subclass_of"),
                Models("identity_funnel", owner="member:name"),
                Models("secondary_identities", owner="member:name"),
                Models("member_of"),
            ),
        ),
    )
    declare(Property, Entry(models=(Models("derived", owner="context"),)))
    declare(
        PropertyDerived, Entry(places=(One("source", Kind.PROPERTY, owner="context"),))
    )
    declare(
        FilterExpression,
        Entry(
            places=(One("property", Kind.PROPERTY, owner="context"),),
            models=(Models("deps", owner="context"),),
        ),
    )
    declare(SuperClass, Entry(places=(One("vertex", Kind.VERTEX, reads=(NAME,)),)))
    declare(
        MemberOf,
        Entry(
            places=(One("type", Kind.VERTEX, reads=(NAME,)),), models=(Models("via"),)
        ),
    )
    declare(IdentityFunnel, Entry(models=(Models("branches", owner="context"),)))
    declare(
        IdentityBranch,
        Entry(
            places=(
                Many("properties", Kind.PROPERTY, owner="context"),
                Many("when_all_present", Kind.PROPERTY, owner="context"),
            )
        ),
    )
    declare(
        SecondaryIdentity,
        Entry(
            places=(
                One("name", Kind.SECONDARY, owner="context", reads=()),
                Many("properties", Kind.PROPERTY, owner="context"),
            )
        ),
    )
    # A model naming one edge by its triple reads the edge (its own slot, or
    # the one its entry reads), which lies under the relation's slot.
    ends: tuple[Place, ...] = (
        One("source", Kind.VERTEX, reads=(NAME,)),
        One("target", Kind.VERTEX, reads=(NAME,)),
        One("relation", Kind.RELATION, reads=()),
    )
    declare(
        Edge,
        Entry(
            places=(*ends, One("by", Kind.VERTEX, reads=(NAME,))),
            models=(Models("properties"), Models("subproperty_of")),
            field_reads={"identities": _edge_identity_reads},
        ),
    )
    declare(SuperProperty, Entry(models=(Models("edge"),)))
    declare(EdgeRef, Entry(places=ends, reads=_edge_ref_reads))
    declare(
        EdgeConfig,
        Entry(
            places=(Many("symmetric", Kind.RELATION, reads=(NAME, DECLARED)),),
            models=(Models("edges"), Models("inverses", renamed_by_owner=True)),
            rename=_renamed_inverse_table,
        ),
    )
    pair = (NAME, DECLARED, INVERSE)
    declare(
        EdgeInverse,
        Entry(
            places=(
                One("relation", Kind.RELATION, reads=pair),
                One("inverse", Kind.RELATION, reads=pair),
            )
        ),
    )
    declare(
        DatabaseProfile,
        Entry(
            places=(
                Keys("vertex_storage_names", Kind.VERTEX, reads=(NAME,)),
                Keys(
                    "vertex_property_names",
                    Kind.VERTEX,
                    reads=(NAME,),
                    inner="property-keys",
                ),
                Keys("vertex_indexes", Kind.VERTEX, reads=(), inner="models"),
                # A native inverse lapses with its declared pair.
                Many("native_inverses", Kind.RELATION, reads=pair),
            ),
            models=(Models("edge_specs"), Models("default_property_values")),
        ),
    )
    declare(Index, Entry(places=(Many("properties", Kind.PROPERTY, owner="context"),)))
    declare(
        EdgePhysicalSpec,
        Entry(places=ends, models=(Models("indexes"),), reads=_edge_spec_reads),
    )
    declare(
        DefaultPropertyValues,
        Entry(
            places=(
                Keys("vertices", Kind.VERTEX, reads=(NAME,), inner="property-keys"),
            ),
            models=(Models("edges"),),
        ),
    )
    declare(EdgePropertyDefaults, Entry(places=ends, reads=_edge_defaults_reads))


# ── declarations: bindings, and the parts that hold no name ────────────────


def _declare_rest() -> None:
    from graflo.architecture.contract.bindings import connectors as c
    from graflo.architecture.contract.bindings.column_time_filter import (
        ColumnTimeFilter,
    )
    from graflo.architecture.contract.bindings.core import (
        BindingsRegistry,
        ConnectorConnectionBinding,
        ConnectorTemplate,
        ResourceConnectorBinding,
    )
    from graflo.architecture.contract.ingestion.steps.models import (
        TransformCallConfig,
        TransformGuardConfig,
    )
    from graflo.architecture.contract.ingestion.transform import (
        DressConfig,
        KeySelectionConfig,
        ProtoTransform,
    )
    from graflo.architecture.contract.provenance import ManifestMetadata
    from graflo.architecture.schema.metadata import GraphMetadata
    from graflo.architecture.schema.naming import NamingConvention
    from graflo.architecture.schema.provenance import Provenance
    from graflo.architecture.schema.semantics import PropertySemantics, Semantics
    from graflo.architecture.schema.vertex import PropertyMatch, PropertyParts
    from graflo.filter.select import JoinClause

    declare(
        BindingsRegistry,
        Entry(
            places=(Rows("resource_connector", Kind.RESOURCE, key="resource"),),
            models=(Models("connectors"), Models("resource_connector")),
        ),
    )
    declare(ResourceConnectorBinding, Entry(places=(One("resource", Kind.RESOURCE),)))
    for connector in (
        c.APIConnector,
        c.FileConnector,
        c.KafkaConnector,
        c.PushConnector,
        c.SparqlConnector,
        c.TableConnector,
    ):
        declare(connector, Entry(places=(One("resource_name", Kind.RESOURCE),)))
    # Record fields, connector names, transform names, metadata and semantics:
    # none of them is a schema or resource name.
    for cls in (
        ColumnTimeFilter,
        c.ApiResponseStructure,
        c.PaginationConfig,
        c.PaginationRequestConfig,
        c.ParentRequest,
        c.WatermarkConfig,
        ConnectorConnectionBinding,
        ConnectorTemplate,
        TransformCallConfig,
        TransformGuardConfig,
        DressConfig,
        KeySelectionConfig,
        ProtoTransform,
        ManifestMetadata,
        GraphMetadata,
        NamingConvention,
        Provenance,
        PropertySemantics,
        Semantics,
        PropertyMatch,
        PropertyParts,
        JoinClause,
    ):
        declare(cls)


_declare_pipeline()
_declare_schema()
_declare_rest()


__all__ = [
    "TABLE",
    "Context",
    "Entry",
    "Keys",
    "Kind",
    "Many",
    "Models",
    "One",
    "Place",
    "Ref",
    "Renames",
    "Rows",
    "Selector",
    "Values",
    "declare",
    "reads",
    "references",
    "renamed",
]
