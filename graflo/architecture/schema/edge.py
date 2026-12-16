"""Edge configuration and management for graph databases.

This module provides classes and utilities for managing edges in graph databases.
It handles edge configuration, weight management, indexing, and relationship operations.
The module supports both ArangoDB and Neo4j through the DBType enum.

Key Components:
    - Edge: Abstract graph edge kind (schema / ``edge_config`` only)
    - EdgeDerivation: Ingestion wiring (see ``graflo.architecture.graph_types.edge_derivation``)
    - EdgeConfig: Manages collections of edges and their configurations
    - WeightConfig: DTO for DB projection helpers (e.g. effective weights); schema uses ``properties``

Direction semantics:
    ``Edge.directed`` is a statement about the *model*, not about storage: when
    false, endpoint order carries no meaning and the two orientations denote one
    relationship. Backends express that to very different degrees, and only
    TigerGraph has an undirected edge type. What the flag costs elsewhere is a
    read-path question — reaching an edge from its target endpoint — and the
    per-backend answer is one table,
    :mod:`graflo.architecture.schema.edge_direction`. Per-schema diagnostics
    built on it are reported at schema-apply time by
    :mod:`graflo.db.edge_direction_support`.

Example:
    >>> edge = Edge(source="user", target="post")
    >>> config = EdgeConfig(edges=[edge])
    >>> edge.finish_init(vertex_config=vertex_config)
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

from pydantic import (
    Field as PydanticField,
)
from pydantic import (
    PrivateAttr,
    SerializerFunctionWrapHandler,
    field_serializer,
    field_validator,
    model_validator,
)

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.graph_types import (
    EdgeId,
    EdgeType,
)
from graflo.architecture.schema.semantics import Semantics, check_iri
from graflo.architecture.schema.vertex import (
    Property,
    PropertyMerge,
    VertexConfig,
    VertexName,
    union_property_lists,
)

if TYPE_CHECKING:
    from graflo.architecture.schema.inverse_realization import InverseFinding

# Default relation name for TigerGraph edges when relation is not specified
DEFAULT_TIGERGRAPH_RELATION = "relates"

# Default field name for storing extracted relations in TigerGraph weights
DEFAULT_TIGERGRAPH_RELATION_WEIGHTNAME = "relation"


def _normalize_direct_item(item: str | Property | dict[str, Any]) -> Property:
    """Convert a single direct field item (str, Property, or dict) to Property.

    A dict is handed to the model whole rather than copied key by key: an
    enumerated constructor silently drops every field it was not written for
    (``item_type`` and ``semantics`` were lost that way), and ``extra="forbid"``
    only protects what actually reaches validation.
    """
    if isinstance(item, Property):
        return item
    if isinstance(item, str):
        return Property(name=item, type=None)
    if isinstance(item, dict):
        if item.get("name") is None:
            raise ValueError(f"Property dict must have 'name' key: {item}")
        return Property.model_validate(item)
    raise TypeError(f"Property must be str, Property, or dict, got {type(item)}")


class EdgeRef(ConfigBaseModel):
    """An edge of the same schema, by its ``(source, target, relation)`` id."""

    source: VertexName = PydanticField(..., description="Source vertex type name.")
    target: VertexName = PydanticField(..., description="Target vertex type name.")
    relation: str | None = PydanticField(
        default=None, description="Relation name; None for a relation-less edge."
    )

    @property
    def edge_id(self) -> EdgeId:
        return self.source, self.target, self.relation

    @classmethod
    def of(cls, edge_id: EdgeId) -> EdgeRef:
        source, target, relation = edge_id
        return cls(source=source, target=target, relation=relation)


class SuperProperty(ConfigBaseModel):
    """A relation an edge type is a subproperty of (``rdfs:subPropertyOf``).

    Either an edge of the same schema, by id, or a property outside it, by IRI.
    A logical assertion: every pair the subproperty relates, the parent relates
    too. Core checks the hierarchy and computes what it entails
    (:mod:`graflo.architecture.schema.hierarchy`); nothing is inherited.

    Examples:
        >>> SuperProperty(edge=EdgeRef(source="Controller", target="Asset", relation="depends_on"))
        >>> SuperProperty(iri="http://www.w3.org/2004/02/skos/core#related")
    """

    edge: EdgeRef | None = PydanticField(
        default=None, description="An edge of the same schema."
    )
    iri: str | None = PydanticField(
        default=None, description="Absolute IRI of a property outside the schema."
    )

    @model_validator(mode="after")
    def _one_parent(self) -> SuperProperty:
        if (self.edge is None) == (self.iri is None):
            raise ValueError("a superproperty names exactly one of `edge` or `iri`")
        if self.iri is not None:
            check_iri(self.iri, "superproperty iri")
        return self


class Edge(ConfigBaseModel):
    """Abstract graph edge kind (schema / ``edge_config`` only).

    Ingestion-only behavior (location filters, relation column, relation from
    key, etc.) belongs on :class:`~graflo.architecture.graph_types.edge_derivation.EdgeDerivation`
    in pipeline edge steps, not on this model.

    .. note::
       An undirected edge between one type is written with its ends in
       canonical order (the end whose identity key sorts first is the
       source), so ``(a, b)`` and ``(b, a)`` are one edge and its ``source``
       and ``target`` identity tokens name the same end on every write.
    """

    # Frozen: together they are the edge id `EdgeConfig` indexes edges by, so
    # a retargeted or renamed edge is a new edge.
    source: VertexName = PydanticField(
        ...,
        frozen=True,
        description="Source vertex type name (e.g. user, company).",
    )
    target: VertexName = PydanticField(
        ...,
        frozen=True,
        description="Target vertex type name (e.g. post, company).",
    )
    relation: str | None = PydanticField(
        default=None,
        frozen=True,
        description="Relation/edge type name (e.g. Neo4j relationship type). For ArangoDB used as weight.",
    )
    description: str | None = PydanticField(
        default=None,
        description="Optional semantic description of edge intent, direction semantics, and business meaning.",
    )
    semantics: Semantics | None = PydanticField(
        default=None,
        description="Optional external-vocabulary anchors for this edge type.",
    )
    subproperty_of: list[SuperProperty] = PydanticField(
        default_factory=list,
        description=(
            "Relations this edge type is a subproperty of (``rdfs:subPropertyOf``): "
            "an edge of this schema by id, or an external property by IRI. A "
            "logical assertion, checked and entailed; nothing is inherited."
        ),
    )
    directed: bool = PydanticField(
        default=True,
        description=(
            "When True (default), source→target order is meaningful. When False, the "
            "edge is logically undirected: the two orientations denote one "
            "relationship, so inverse-edge ops must not duplicate it and traversal "
            "may follow it either way. This asserts something about the model, not "
            "about storage — only TigerGraph has an undirected edge type, and every "
            "other backend honours it to the extent it can (see "
            "``graflo.db.edge_direction_support``). An undirected edge has no "
            "declared inverse, and so no native inverse either."
        ),
    )

    identities: list[list[str]] = PydanticField(
        default_factory=list,
        description=(
            "Logical uniqueness keys for this edge: each key names properties that, "
            "together with the resolved source and target vertex ids, must be unique "
            "(``source`` / ``target`` tokens stand for endpoints; other tokens are edge "
            "attributes). Multiple keys define multiple uniqueness constraints. "
            "Non-endpoint tokens are merged into ``properties`` during "
            ":meth:`normalize` if not already declared (same idea as vertex identity)."
        ),
    )
    merge: PropertyMerge = PydanticField(
        default="union",
        description=(
            "How many targets one source holds in this relation. ``union`` "
            "(default): targets accumulate. ``replace``: one target per source; "
            "a newer one replaces the old. Same words as a property's ``merge``."
        ),
    )
    exclusive: bool = PydanticField(
        default=False,
        description=(
            "With ``merge: replace``: a different target is a conflict to report, "
            "not an update. For a relation that never changes, such as a part's "
            "model."
        ),
    )
    properties: list[Property] = PydanticField(
        default_factory=list,
        description=(
            "Edge property names/types (relationship properties). "
            "Vertex-derived bindings belong in ingestion (:class:`~graflo.architecture.contract."
            "runtime.edge_derivation.EdgeDerivationRegistry`)."
        ),
    )

    type: EdgeType = PydanticField(
        default=EdgeType.DIRECT,
        description="Edge type: DIRECT (created during ingestion) or INDIRECT (pre-existing collection).",
    )

    by: str | None = PydanticField(
        default=None,
        description="For INDIRECT edges: vertex type name used to define the edge.",
    )

    @field_validator("properties", mode="before")
    @classmethod
    def normalize_properties(cls, v: Any) -> Any:
        if not isinstance(v, list):
            return v
        return [_normalize_direct_item(item) for item in v]

    @field_validator("identities", mode="before")
    @classmethod
    def normalize_identities(cls, v: Any) -> Any:
        if v is None:
            raise ValueError(
                "identities is an array: write [] or leave it out, not null"
            )
        if isinstance(v, list):
            # An array of keys, each an array of names: [["source", "target", "k"]].
            if v and all(isinstance(item, str) for item in v):
                raise ValueError(
                    "identities is an array of keys: write [[...]] for one key, "
                    f"not {v!r}"
                )
            normalized: list[list[str]] = []
            for item in v:
                if isinstance(item, tuple):
                    item = list(item)
                if not isinstance(item, list) or not all(
                    isinstance(token, str) for token in item
                ):
                    raise ValueError("edge identities must be list[list[str]]")
                normalized.append(cast(list[str], item))
            return normalized
        raise ValueError("edge identities must be list[list[str]]")

    @model_validator(mode="after")
    def fold_duplicate_properties(self) -> Edge:
        """Fold properties declared twice, refusing an incompatible redeclaration.

        ``_normalize_direct_item`` maps each authored entry independently, so
        ``properties: ["tags", {name: tags, type: LIST, item_type: STRING}]``
        yields two fields of one name and nothing downstream collapses them --
        they reach DDL emission as two attributes. Vertices have folded
        duplicates since they gained typed properties; edges are brought to the
        same rule here, with the same merge and the same refusals.
        """
        owner = f"edge ({self.source!r}, {self.target!r}, {self.relation!r})"
        declared = [f.name for f in self.properties if f.match or f.derived]
        if declared:
            # Linking compares and derives vertex properties only.
            raise ValueError(
                f"{owner}: match and derived are vertex property declarations, "
                f"found on {declared}"
            )
        synced = [f.name for f in self.properties if f.set_by == "sync"]
        if synced:
            # A sync hash describes an owner record, which is a vertex.
            raise ValueError(
                f"{owner}: set_by 'sync' is a vertex property, found on {synced}"
            )
        object.__setattr__(
            self,
            "properties",
            union_property_lists(self.properties, owner=owner),
        )
        return self

    @model_validator(mode="after")
    def normalize_identity_keys(self) -> Edge:
        deduped_keys: list[list[str]] = []
        seen_keys: set[tuple[str, ...]] = set()
        for key in self.identities:
            deduped_tokens: list[str] = []
            for token in key:
                if token not in deduped_tokens:
                    deduped_tokens.append(token)
            key_tuple = tuple(deduped_tokens)
            if key_tuple and key_tuple not in seen_keys:
                seen_keys.add(key_tuple)
                deduped_keys.append(deduped_tokens)
        object.__setattr__(self, "identities", deduped_keys)
        return self

    @model_validator(mode="after")
    def check_single_valued(self) -> Edge:
        """``merge: replace`` keys the edge on its source, so it cannot also
        declare parallel-edge ``identities``; ``exclusive`` needs one value.

        Runs after :meth:`normalize_identity_keys`, which drops empty keys.
        """
        owner = f"edge ({self.source!r}, {self.target!r}, {self.relation!r})"
        if self.merge == "replace" and self.identities:
            raise ValueError(
                f"{owner}: merge 'replace' holds one target per source, so it "
                "cannot declare identities for parallel edges"
            )
        if self.exclusive and self.merge != "replace":
            raise ValueError(f"{owner}: exclusive needs merge 'replace'")
        if self.merge == "replace" and not self.directed and self.source == self.target:
            raise ValueError(
                f"{owner}: merge 'replace' holds one target per source, and an "
                "undirected edge between one type has no source"
            )
        return self

    def finish_init(self, vertex_config: VertexConfig) -> None:
        """Normalize, then validate; *vertex_config* is not consulted."""
        _ = vertex_config
        self.normalize()
        self.validate()

    def normalize(self) -> None:
        """Declare each identity token as a property. Idempotent.

        Endpoint tokens ``source`` and ``target`` are not edge properties; every
        other token (including ``relation``) is materialized like vertex identity.
        """
        endpoint_tokens = frozenset({"source", "target"})
        seen_names = {f.name for f in self.properties}
        augmented = list(self.properties)
        for key in self.identities:
            for token in key:
                if token in endpoint_tokens:
                    continue
                if token not in seen_names:
                    augmented.append(Property(name=token, type=None))
                    seen_names.add(token)
        if len(augmented) != len(self.properties):
            object.__setattr__(self, "properties", augmented)

    def declare_properties(self, fields: Iterable[Property]) -> None:
        """Declare *fields* as properties, folding each into a same-named one. Idempotent.

        Raises:
            ValueError: A field disagrees with the same-named declared one.
        """
        merged = union_property_lists(
            [*self.properties, *fields], owner=f"edge {self.edge_id}"
        )
        # Assigned unconditionally: fields compare equal by name alone.
        object.__setattr__(self, "properties", merged)

    def validate(self) -> None:  # ty: ignore[incompatible-method-override]
        """Refuse an identity token that is neither reserved nor a declared property.

        Pure: reads a normalized edge and never changes it.
        """
        reserved = {"source", "target", "relation"}
        direct_weight_fields = set(self.property_names)
        # Identity token "relation" maps to the default TigerGraph attribute name
        # when physical fields are declared (see EdgeConfigDBAware.effective_weights).
        logical_relation_attr = {DEFAULT_TIGERGRAPH_RELATION_WEIGHTNAME}
        allowed_fields = reserved | direct_weight_fields | logical_relation_attr
        unknown_by_key = [
            [token for token in key if token not in allowed_fields]
            for key in self.identities
        ]
        unknown_by_key = [u for u in unknown_by_key if u]
        if unknown_by_key:
            raise ValueError(
                "Edge identity key fields must use reserved tokens "
                "('source', 'target', 'relation') or declared edge property / relation fields. "
                f"Edge ({self.source}, {self.target}, {self.relation}) has unknown identity properties: {unknown_by_key}"
            )

    @property
    def edge_name_dyad(self) -> tuple[str, str]:
        """Get the edge name as a dyad (source, target).

        Returns:
            tuple[str, str]: Source and target vertex names
        """
        return self.source, self.target

    @property
    def edge_id(self) -> EdgeId:
        """Alias for edge_id."""
        return self.source, self.target, self.relation

    @property
    def property_names(self) -> list[str]:
        """Declared materialized edge property names."""
        return [f.name for f in self.properties]


class EdgeInverse(ConfigBaseModel):
    """Declared inverse pair: two relation names reading one fact from its two endpoints.

    For every *directed* edge ``(S, T, a)`` the inverse is ``(T, S, b)``, and for
    every ``(S, T, b)`` it is ``(T, S, a)``: the pair is unordered, so
    ``{relation: a, inverse: b}`` and ``{relation: b, inverse: a}`` state the same
    thing, and the table stores each pair once, its names in sorted order. A
    relation that is its own inverse is *symmetric* and is declared in
    ``edge_config.symmetric`` instead.

    The declaration is purely logical and creates nothing. It is realized in one
    of two ways, never both for one relation:

    - **inverse edges**: explicit logical edges ``(T, S, b)`` in
      ``edge_config.edges``, portable to every backend (``add_inverse_edges``);
    - a **native inverse**: ``db_profile.native_inverses``, where the database
      maintains the paired type itself (TigerGraph only).
    """

    relation: str = PydanticField(
        ..., min_length=1, description="One relation of the pair."
    )
    inverse: str = PydanticField(
        ...,
        min_length=1,
        description="The other relation: the same fact read from the other endpoint.",
    )

    @model_validator(mode="after")
    def _reject_self_inverse(self) -> EdgeInverse:
        if self.relation == self.inverse:
            raise ValueError(
                f"relation {self.relation!r} cannot be paired with itself; declare "
                "a relation that is its own inverse in `symmetric`"
            )
        return self


def normalize_inverse_table(
    pairs: Iterable[tuple[str, str]], symmetric: Iterable[str], *, kind: str
) -> tuple[list[EdgeInverse], list[str]]:
    """The one consistency rule for declared inverses, and their canonical form.

    Pairs and symmetric names together define ``inv`` over relation names, which
    must be a function: every name has at most one inverse. Restating a pair in
    either order, or a symmetric name twice, is the same statement and is kept
    once. A chain (``a-b`` with ``b-c``), a name both paired and symmetric, or a
    name paired with itself is refused.

    Returns:
        Pairs sorted, each with its two names in sorted order, and the sorted
        symmetric names -- so two tables stating the same map compare equal.

    Raises:
        ValueError: naming every relation that would get two inverses.
    """
    inv: dict[str, str] = {}
    conflicts: set[str] = set()
    self_paired: set[str] = set()

    def _bind(name: str, other: str) -> None:
        bound = inv.setdefault(name, other)
        if bound != other:
            conflicts.add(f"{name!r}: {bound!r} vs {other!r}")

    for relation, inverse in pairs:
        if relation == inverse:
            self_paired.add(relation)
            continue
        _bind(relation, inverse)
        _bind(inverse, relation)
    for name in symmetric:
        _bind(name, name)

    if self_paired:
        raise ValueError(
            f"{kind}: relations cannot be paired with themselves: "
            f"{sorted(self_paired)}; declare them as symmetric instead"
        )
    if conflicts:
        raise ValueError(
            f"{kind}: each relation has at most one inverse (a symmetric relation "
            f"is its own); conflicting: {'; '.join(sorted(conflicts))}"
        )
    out_pairs = sorted(
        {
            (min(name, other), max(name, other))
            for name, other in inv.items()
            if name != other
        }
    )
    return (
        [EdgeInverse(relation=a, inverse=b) for a, b in out_pairs],
        sorted(name for name, other in inv.items() if name == other),
    )


def normalize_inverse_mapping(
    inverses: Mapping[str, str], symmetric: Iterable[str], *, kind: str
) -> tuple[dict[str, str], list[str]]:
    """:func:`normalize_inverse_table` for a ``{relation: inverse}`` mapping.

    Returns:
        Each pair once, keyed by its code-point-lesser name, and the sorted
        symmetric names.
    """
    pairs, names = normalize_inverse_table(inverses.items(), symmetric, kind=kind)
    return {pair.relation: pair.inverse for pair in pairs}, names


def inverse_map(
    inverses: Iterable[EdgeInverse], symmetric: Iterable[str] = ()
) -> dict[str, str]:
    """``inv`` as a dict: both directions of every pair, and ``name -> name`` if symmetric."""
    out: dict[str, str] = {}
    for pair in inverses:
        out[pair.relation] = pair.inverse
        out[pair.inverse] = pair.relation
    for name in symmetric:
        out[name] = name
    return out


def remap_inverses(
    inverses: list[EdgeInverse],
    symmetric: list[str],
    relation_map: dict[str, str],
    *,
    kind: str,
) -> tuple[list[EdgeInverse], list[str]]:
    """Carry the declared inverses through a relation rename or merge.

    A merge (non-injective map) can collapse a pair onto one name. That is
    refused rather than read as "now symmetric": merging a relation with its
    inverse discards which way each edge was read, it does not make the
    relationship symmetric. A merge that gives one name two inverses is refused
    by :func:`normalize_inverse_table`.

    Raises:
        ValueError: naming the pairs the remap would corrupt.
    """
    collapsed = sorted(
        (pair.relation, pair.inverse)
        for pair in inverses
        if relation_map.get(pair.relation, pair.relation)
        == relation_map.get(pair.inverse, pair.inverse)
    )
    if collapsed:
        raise ValueError(
            f"{kind}: declared inverse pairs would collapse onto one relation: "
            f"{collapsed}; retract the pairs first"
        )
    return normalize_inverse_table(
        [
            (
                relation_map.get(pair.relation, pair.relation),
                relation_map.get(pair.inverse, pair.inverse),
            )
            for pair in inverses
        ],
        [relation_map.get(name, name) for name in symmetric],
        kind=kind,
    )


def union_inverses(
    left: EdgeConfig, right: EdgeConfig
) -> tuple[list[EdgeInverse], list[str]]:
    """Union two declared inverse tables, refusing a relation with two inverses.

    Raises:
        ValueError: when the sides declare different inverses for one relation.
    """
    return normalize_inverse_table(
        [(p.relation, p.inverse) for p in (*left.inverses, *right.inverses)],
        [*left.symmetric, *right.symmetric],
        kind="conflicting declared inverses",
    )


class EdgeConfig(ConfigBaseModel):
    """Configuration for managing collections of edges.

    This class manages a collection of edges, providing methods for accessing
    and manipulating edge configurations.

    Attributes:
        edges: List of edge configurations
        inverses: Declared inverse relation pairs (see :class:`EdgeInverse`)
        symmetric: Declared symmetric relations (each its own inverse)
    """

    # A tuple, so the indexes below cannot fall behind it: a change of
    # membership is a new config (`with_edges`), a reassignment, or
    # `update_edges`, each of which updates the indexes with it.
    edges: tuple[Edge, ...] = PydanticField(
        default_factory=tuple,
        description="List of edge definitions (source, target, identities, properties, relation, etc.).",
    )
    inverses: list[EdgeInverse] = PydanticField(
        default_factory=list,
        description=(
            "Declared inverse relation pairs, unordered. Logical only: a pair is "
            "realized either by explicit inverse edges or by a native inverse on "
            "the db_profile."
        ),
    )
    symmetric: list[str] = PydanticField(
        default_factory=list,
        description=(
            "Declared symmetric relations: each is its own inverse. Logical only: "
            "every edge naming one must be `directed: false`, which is its "
            "realization."
        ),
    )
    _edges_map: dict[EdgeId, Edge] = PrivateAttr()
    # Per source vertex, (declaration rank, edge id); entries are replaced, not
    # appended to, so a reader on another thread sees a whole tuple.
    _edges_by_source: dict[str, tuple[tuple[int, EdgeId], ...]] = PrivateAttr()

    @field_serializer("edges", mode="wrap")
    def _dump_edges_as_list(
        self, value: tuple[Edge, ...], handler: SerializerFunctionWrapHandler
    ) -> list[Any]:
        # The tuple guards the indexes; a dump stays the list it always was.
        return list(handler(value))

    @model_validator(mode="after")
    def _normalize_inverse_table(self) -> EdgeConfig:
        # Every consumer of the table assumes "the inverse of b" has one answer;
        # normalizing here also makes two orderings of one table hash alike.
        pairs, symmetric = normalize_inverse_table(
            [(pair.relation, pair.inverse) for pair in self.inverses],
            self.symmetric,
            kind="edge_config",
        )
        object.__setattr__(self, "inverses", pairs)
        object.__setattr__(self, "symmetric", symmetric)
        return self

    def inverse_of(self, relation: str | None) -> str | None:
        """Declared inverse of ``relation``: its pair partner, itself if symmetric, else ``None``."""
        if relation is None:
            return None
        return inverse_map(self.inverses, self.symmetric).get(relation)

    def is_symmetric(self, relation: str | None) -> bool:
        """Whether ``relation`` is declared its own inverse."""
        return relation is not None and relation in self.symmetric

    def with_edges(self, edges: Sequence[Edge]) -> EdgeConfig:
        """A config over ``edges`` that keeps the declared inverses.

        Pairs whose two relations both vanished, and symmetric relations that
        vanished, are dropped: the declaration is about relations, and one
        naming nothing is dangling. Every rebuild of an edge config inside the
        evolution machinery must go through here, or the table is silently lost.
        """
        relations = {e.relation for e in edges if e.relation is not None}
        inverses = [
            pair.model_copy(deep=True)
            for pair in self.inverses
            if pair.relation in relations or pair.inverse in relations
        ]
        symmetric = [name for name in self.symmetric if name in relations]
        return EdgeConfig(edges=tuple(edges), inverses=inverses, symmetric=symmetric)

    def validate_inverses(self) -> None:
        """Check the declared inverses against the declared edges.

        Raises:
            ValueError: when a declaration names no edge at all, when a paired
                relation names an undirected edge (an undirected relationship
                already reads both ways), or when a symmetric relation names a
                directed edge (symmetric means both orientations are one fact).
        """
        relations = {e.relation for e in self.edges if e.relation is not None}
        # A relation-less template edge admits relations named only at ingest
        # time (``relation_field``), so a declaration can legitimately name none yet.
        has_template = any(e.relation is None for e in self.edges)
        dangling = sorted(
            [
                str((pair.relation, pair.inverse))
                for pair in self.inverses
                if pair.relation not in relations and pair.inverse not in relations
            ]
            + [repr(name) for name in self.symmetric if name not in relations]
        )
        if dangling and not has_template:
            raise ValueError(
                f"edge_config: declared inverses name no declared edge: {dangling}"
            )
        paired = inverse_map(self.inverses)
        undirected = sorted(
            str(e.edge_id)
            for e in self.edges
            if not e.directed and e.relation is not None and e.relation in paired
        )
        if undirected:
            raise ValueError(
                "edge_config.inverses: an undirected edge has no inverse pair "
                "(it already reads both ways; declare its relation symmetric "
                f"instead): {undirected}"
            )
        directed = sorted(
            str(e.edge_id)
            for e in self.edges
            if e.directed and e.relation in self.symmetric
        )
        if directed:
            raise ValueError(
                "edge_config.symmetric: an edge naming a symmetric relation must "
                f"be undirected (set_edge_directed with directed=false): {directed}"
            )

    def inverse_advisories(self) -> list[str]:
        """The messages of :meth:`inverse_advisory_findings`, in its order."""
        return [finding.message for finding in self.inverse_advisory_findings()]

    def inverse_advisory_findings(self) -> list[InverseFinding]:
        """Non-fatal findings about how declared pairs are realized as explicit edges.

        Realizing a pair is optional, so nothing here is an error. What is worth
        reporting is a realization that no longer matches itself: an inverse
        edge whose properties or identity keys drifted from its forward edge, a
        relation realized for some endpoint pairs but not others, and a pair
        read from the same side (``(S, T, a)`` next to ``(S, T, b)``), which
        usually means one of the two was modeled backwards.

        Typed records of
        :func:`graflo.architecture.schema.inverse_realization.edge_inverse_findings`,
        which carry the relations, edges, severity and stable id a caller can
        act on.
        """
        # Deferred: the findings module builds on this one.
        from graflo.architecture.schema.inverse_realization import (
            edge_inverse_findings,
        )

        position = {edge.edge_id: index for index, edge in enumerate(self.edges)}
        per_edge = [
            "same-side-pair",
            "property-type-drift",
            "property-drift",
            "identity-drift",
        ]
        findings = [
            finding
            for finding in edge_inverse_findings(self)
            if finding.kind in per_edge
        ]
        findings.sort(
            key=lambda finding: (
                position.get(finding.edges[0], len(position)),
                per_edge.index(finding.kind),
            )
        )
        return findings + [
            finding
            for finding in edge_inverse_findings(self)
            if finding.kind == "partial-endpoint-pairs"
        ]

    @model_validator(mode="after")
    def _build_edges_map(self) -> EdgeConfig:
        """Build internal mapping of edge IDs to edge configurations."""
        # See VertexConfig.build_vertices_map: the list is the serialized truth and the
        # map the lookup truth, so a duplicate edge_id lets them disagree silently.
        duplicates = sorted(
            str(edge_id)
            for edge_id, count in Counter(e.edge_id for e in self.edges).items()
            if count > 1
        )
        if duplicates:
            raise ValueError(f"duplicate edge definitions: {duplicates}")
        object.__setattr__(self, "_edges_map", {e.edge_id: e for e in self.edges})
        by_source: dict[str, tuple[tuple[int, EdgeId], ...]] = {}
        for rank, edge_id in enumerate(self._edges_map):
            by_source[edge_id[0]] = (*by_source.get(edge_id[0], ()), (rank, edge_id))
        object.__setattr__(self, "_edges_by_source", by_source)
        return self

    @staticmethod
    def _map_key(edge: Edge) -> EdgeId:
        return edge.edge_id

    def validate_directedness(self) -> None:
        """Refuse a relation whose edges disagree on ``directed``.

        ``directed: false`` and ``symmetric`` state one fact at two
        granularities -- per edge and per relation -- and they can only agree if
        a relation is undirected everywhere or nowhere. A backend whose edge
        type spans every endpoint pair of a relation cannot express the mix
        either: it would need one type name both directed and undirected.

        Raises:
            ValueError: naming each mixed relation and its edges.
        """
        # Deferred: the findings module builds on this one.
        from graflo.architecture.schema.inverse_realization import (
            mixed_directed_relations,
        )

        mixed = mixed_directed_relations(self)
        if mixed:
            detail = "; ".join(
                f"{relation!r}: "
                + ", ".join(
                    f"{edge_id} is "
                    + (
                        "directed"
                        if self._edges_map[edge_id].directed
                        else "undirected"
                    )
                    for edge_id in edge_ids
                )
                for relation, edge_ids in mixed.items()
            )
            raise ValueError(
                "edge_config: edges of one relation must agree on `directed` (a "
                f"relation is symmetric or it is not): {detail}"
            )

    def directed_for(self, relation: str | None) -> bool:
        """The ``directed`` value a new edge of ``relation`` must take to agree with the rest.

        Follows the declared edges of the relation, then a ``symmetric``
        declaration, and defaults to directed.
        """
        if relation is None:
            return True
        for edge in self.edges:
            if edge.relation == relation:
                return edge.directed
        return relation not in self.symmetric

    def finish_init(self, vc: VertexConfig) -> None:
        """Normalize, then validate; *vc* is not consulted."""
        _ = vc
        self.normalize()
        self.validate()

    def normalize(self) -> None:
        """Normalize every edge (see :meth:`Edge.normalize`). Idempotent."""
        for edge in self.edges:
            edge.normalize()

    def validate(self) -> None:  # ty: ignore[incompatible-method-override]
        """Check every edge, then directedness and the declared inverses.

        Pure: reads a normalized config and never changes it.
        """
        for edge in self.edges:
            edge.validate()
        self.validate_directedness()
        self.validate_inverses()

    def values(self) -> Iterator[Edge]:
        """Iterate over edge configurations."""
        return iter(self._edges_map.values())

    def items(self) -> Iterator[tuple[EdgeId, Edge]]:
        """Iterate over ``(edge_id, edge)`` pairs."""
        return iter(self._edges_map.items())

    def __contains__(self, item: EdgeId | Edge) -> bool:
        """Check if edge exists in configuration.

        Args:
            item: Edge ID or Edge instance to check

        Returns:
            bool: True if edge exists, False otherwise
        """
        if isinstance(item, Edge):
            return self._map_key(item) in self._edges_map
        if isinstance(item, tuple) and len(item) == 3:
            return item in self._edges_map
        return False

    def update_edges(
        self,
        edge: Edge,
        vertex_config: VertexConfig,
    ):
        """Merge *edge* into the declared edge of its id, or register it as a new one.

        The one in-place change of membership, for a runtime's own copy of the
        config: a step registers the edges it writes, including relations first
        read from the data. The edge tuple and both indexes change together.

        Args:
            edge: Edge configuration to update
            vertex_config: Vertex configuration
        """
        edge_key = self._map_key(edge)
        if edge_key in self._edges_map:
            self._edges_map[edge_key].update(edge)
        else:
            rank = len(self._edges_map)
            self._edges_map[edge_key] = edge
            object.__setattr__(self, "edges", (*self.edges, edge))
            source = edge_key[0]
            self._edges_by_source[source] = (
                *self._edges_by_source.get(source, ()),
                (rank, edge_key),
            )

        self._edges_map[edge_key].finish_init(
            vertex_config=vertex_config,
        )

    def ids_between(self, vertices: Collection[str]) -> list[EdgeId]:
        """Ids of the edges whose source and target are both in *vertices*.

        In declaration order, at a cost that follows the edges leaving
        *vertices* rather than every declared edge.
        """
        found = [
            ranked
            for source in vertices
            for ranked in self._edges_by_source.get(source, ())
            if ranked[1][1] in vertices
        ]
        return [edge_id for _, edge_id in sorted(found)]

    def declared(self, edge_id: EdgeId) -> Edge | None:
        """The edge that declares *edge_id*, or ``None`` if none does.

        *edge_id* itself, else the relation-less template between its endpoints,
        which declares every relation a step reads from the data.
        """
        edge = self._edges_map.get(edge_id)
        if edge is not None:
            return edge
        return self._edges_map.get((edge_id[0], edge_id[1], None))

    def edge_for(self, edge_id: EdgeId) -> Edge:
        """Return the config-owned :class:`Edge` instance for ``edge_id`` after merges.

        Pipeline actors may construct a partial :class:`Edge` that is merged into the
        schema edge via :meth:`update_edges`. Callers that need properties, identities,
        etc. must use this object (same reference as in :meth:`items`), not the
        pre-merge actor copy.
        """
        return self._edges_map[edge_id]

    @property
    def vertices(self) -> set[str]:
        """Get set of vertex names involved in edges.

        Returns:
            set[str]: Set of vertex names
        """
        return {e.source for e in self.edges} | {e.target for e in self.edges}
