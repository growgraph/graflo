"""Which existing vertices a short text may name.

:func:`lookup_candidates` reads a graph for vertices a text mentions, by five
lanes, all exact or rule-based -- no model and no vectors:

- ``exact``: a run of the text's words equals a label field;
- ``key``: a declared pattern matches the text and its value equals a key field;
- ``normalized``: a run of words, through its source's normalizer, equals a
  derived normal-form field (``derived: {form: normal}``);
- ``alias``: a label lane finds a vertex of a declared alias type, and its
  alias edge leads to the target;
- ``compatible``: a run of words, through its source's normalizer, is one of a
  derived keys field's less specific forms (``derived: {form: keys}``), read by
  ``ANY_IN``.

It returns keys and labels only, never other fields, so a caller can show the
candidates to a model without copying the graph's content into its prompt.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any, Literal, NamedTuple

from pydantic import Field

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.evolution.sanitize import with_physical_names
from graflo.architecture.graph_types.enums import EdgeDirection
from graflo.architecture.query.timeout import Deadline
from graflo.architecture.schema import Schema
from graflo.architecture.schema.derive import normal_value
from graflo.architecture.schema.physical_keys import PhysicalKeys
from graflo.architecture.schema.vertex import Property as SchemaProperty
from graflo.architecture.schema.vertex import Vertex
from graflo.filter.onto import ComparisonOperator, FilterExpression, conjoin

#: Property semantics IRIs that mark a property as a name a text may use.
LABEL_IRIS: frozenset[str] = frozenset(
    {
        "http://www.w3.org/2004/02/skos/core#prefLabel",
        "http://www.w3.org/2004/02/skos/core#altLabel",
        "http://www.w3.org/2000/01/rdf-schema#label",
        "https://schema.org/name",
        "http://schema.org/name",
    }
)

#: Property semantics IRIs that mark a property as the short code a reader names a
#: vertex by (a ticket key, a channel handle), as against its label.
NOTATION_IRIS: frozenset[str] = frozenset(
    {
        "http://www.w3.org/2004/02/skos/core#notation",
        "http://purl.org/dc/terms/identifier",
        "https://schema.org/identifier",
        "http://schema.org/identifier",
    }
)

Lane = Literal["exact", "key", "normalized", "alias", "compatible"]

#: Whether a field ``(vertex type, field)`` may be matched on.
Readable = Callable[[str, str], bool]
_LANE_RANK: dict[str, int] = {
    "exact": 0,
    "key": 1,
    "normalized": 2,
    "alias": 3,
    "compatible": 4,
}
_EDGE_PUNCTUATION = "\"'`.,;:!?()[]{}<>«»“”‘’"


class KeyPattern(ConfigBaseModel):
    """A pattern whose match in a text is a key value of a vertex type.

    Attributes:
        vertex_type: Logical vertex type the value identifies.
        field: Logical field holding the value (an identity or secondary key).
        pattern: Regular expression; its first group, else the whole match,
            is the value.
    """

    vertex_type: str
    field: str
    pattern: str


class AliasHop(ConfigBaseModel):
    """A vertex type whose labels name vertices of another type.

    Attributes:
        alias_type: Type of the alias vertices (e.g. ``Alias``).
        relation: Edge relation from an alias to what it names.
        target_type: Type the relation leads to.
    """

    alias_type: str
    relation: str
    target_type: str


class LookupSpec(ConfigBaseModel):
    """What :func:`lookup_candidates` searches and how.

    Attributes:
        vertex_types: Types to return candidates of; default every type except
            the alias types.
        label_fields: Label fields per type, replacing those found by
            :func:`label_fields`.
        key_patterns: Patterns for the ``key`` lane.
        aliases: Alias hops for the ``alias`` lane.
        max_seeds: Most candidates returned.
        max_words: Longest run of words tried as a label.
    """

    vertex_types: list[str] | None = None
    label_fields: dict[str, list[str]] = Field(default_factory=dict)
    key_patterns: list[KeyPattern] = Field(default_factory=list)
    aliases: list[AliasHop] = Field(default_factory=list)
    max_seeds: int = Field(default=20, ge=1)
    max_words: int = Field(default=4, ge=1)


class LaneHit(ConfigBaseModel):
    """One way a text names a vertex.

    Attributes:
        lane: How it was found.
        matched: The words or key value of the text it was found from.
        targets: ``alias`` lane: how many vertices the alias reached under the
            guard; ``compatible`` lane: how many vertices of the type hold the
            matched form among their keys under the guard. One means the text
            names only this vertex in the reader's view.
    """

    lane: Lane
    matched: str
    targets: int | None = None


class Candidate(ConfigBaseModel):
    """A vertex a text may name.

    Attributes:
        vertex_type: Logical type of the vertex.
        key: Its identity properties and values.
        label: The label of its best label hit, if a label lane found it.
        hits: The best hit of each lane that found it, best first.
    """

    vertex_type: str
    key: dict[str, Any]
    label: str | None = None
    hits: list[LaneHit] = Field(min_length=1)


class _Found(NamedTuple):
    vertex_type: str
    key: dict[str, Any]
    label: str | None
    hit: LaneHit


def _identity_key(key: dict[str, Any]) -> tuple[tuple[str, str], ...]:
    return tuple(sorted((k, str(v)) for k, v in key.items()))


def _rank(item: _Found) -> tuple[int, int, str, str, tuple[tuple[str, str], ...]]:
    return (
        _LANE_RANK[item.hit.lane],
        -len(item.hit.matched),
        item.hit.matched,
        item.vertex_type,
        _identity_key(item.key),
    )


def _merge(found: list[_Found]) -> list[Candidate]:
    """One candidate per vertex with its best hit in each lane, best vertex first.

    Ties break on matched text, so the candidates of one mention stay together,
    then on type and key; the order never follows the database's row order.
    """
    found = sorted(found, key=_rank)
    merged: dict[tuple[str, tuple[tuple[str, str], ...]], Candidate] = {}
    for item in found:
        identity_key = _identity_key(item.key)
        candidate = merged.get((item.vertex_type, identity_key))
        if candidate is None:
            merged[(item.vertex_type, identity_key)] = Candidate(
                vertex_type=item.vertex_type,
                key=dict(item.key),
                label=item.label,
                hits=[item.hit],
            )
        elif all(hit.lane != item.hit.lane for hit in candidate.hits):
            candidate.hits.append(item.hit)
            if candidate.label is None:
                candidate.label = item.label
    return list(merged.values())


def label_fields(vertex: Vertex) -> list[str]:
    """Properties of *vertex* whose semantics IRI is one of :data:`LABEL_IRIS`."""
    return [
        field.name
        for field in vertex.properties
        if field.semantics is not None and field.semantics.iri in LABEL_IRIS
    ]


def notation_fields(vertex: Vertex) -> list[str]:
    """Properties of *vertex* whose semantics IRI is one of :data:`NOTATION_IRIS`."""
    return [
        field.name
        for field in vertex.properties
        if field.semantics is not None and field.semantics.iri in NOTATION_IRIS
    ]


def word_runs(text: str, max_words: int) -> list[str]:
    """Runs of up to *max_words* words of *text*, longest first, without repeats."""
    words = [word.strip(_EDGE_PUNCTUATION) for word in text.split()]
    words = [word for word in words if word]
    runs: dict[str, None] = {}
    for size in range(min(max_words, len(words)), 0, -1):
        for start in range(len(words) - size + 1):
            runs.setdefault(" ".join(words[start : start + size]))
    return list(runs)


def read_deadline(db: Any, timeout_s: float | None) -> Deadline:
    """One limit for a call of several reads on *db*.

    Unbounded unless *db* is a connection declaring ``supports_query_timeout``.
    """
    # Deferred: hq sits above db, and an offline resolve opens no connection.
    from graflo.db.conn import Connection

    if isinstance(db, Connection):
        return db.query_deadline(timeout_s)
    return Deadline(None)


class _Reader:
    """Exact field lookups by logical names on one connection.

    Every read spends *deadline*, so a lookup of many reads has one limit.
    """

    def __init__(
        self,
        db: Any,
        schema: Schema,
        guard: FilterExpression | None = None,
        deadline: Deadline | None = None,
    ) -> None:
        self.db = db
        self.schema = schema
        self.guard = guard
        self.deadline = deadline or Deadline(None)
        # Only passed when set, so a backend that predates guards is untouched.
        self.guarded: dict[str, Any] = {"guard": guard} if guard is not None else {}
        named = with_physical_names(schema, db.flavor)
        self.keys = PhysicalKeys(named.db_profile)
        self.vertices = named.resolve_db_aware(db.flavor).vertex_config

    def identity(self, vertex_type: str) -> list[str]:
        return list(self.vertices.identity_properties(vertex_type))

    def find(
        self,
        vertex_type: str,
        field: str,
        values: list[str],
        returned: list[str],
    ) -> dict[int, list[dict[str, Any]]]:
        """Matches of each value of *values* on *field*, by position."""
        return self.find_by(
            vertex_type, [field], [{field: v} for v in values], returned
        )

    def find_by(
        self,
        vertex_type: str,
        fields: list[str],
        docs: list[dict[str, Any]],
        returned: list[str],
    ) -> dict[int, list[dict[str, Any]]]:
        """Matches of each of *docs* on all of *fields*, by position."""
        if not docs:
            return {}
        stored_docs = self.keys.vertex_docs(vertex_type, docs)
        found = self.db.resolve_vertices(
            self.vertices.vertex_dbname(vertex_type),
            stored_docs,
            tuple(self.keys.vertex_properties(vertex_type, fields)),
            tuple(self.keys.vertex_properties(vertex_type, returned)),
            **self.guarded,
            **self.deadline.kwargs(),
        )
        return {
            position: [self.keys.logical_vertex_doc(vertex_type, d) for d in docs]
            for position, docs in found.items()
        }

    def members(
        self,
        vertex_type: str,
        field: str,
        values: list[str],
        returned: list[str],
    ) -> list[dict[str, Any]]:
        """Vertices whose list *field* holds any of *values*, by ``ANY_IN``."""
        if not values:
            return []
        if not self.db.supports_membership_read:
            raise NotImplementedError(
                f"{type(self.db).__name__} cannot read a list property by ANY_IN, "
                f"so {vertex_type}.{field} cannot be looked up"
            )
        (stored,) = self.keys.vertex_properties(vertex_type, [field])
        match = FilterExpression(
            kind="leaf",
            property=stored,
            cmp_operator=ComparisonOperator.ANY_IN,
            value=[sorted(set(values))],
        )
        # Cypher fetch_docs takes no guard argument: it travels in the filter.
        docs = self.db.fetch_docs(
            self.vertices.vertex_dbname(vertex_type),
            filters=conjoin(match, self.guard),
            return_keys=self.keys.vertex_properties(
                vertex_type, list(dict.fromkeys([*returned, field]))
            ),
            **self.deadline.kwargs(),
        )
        return [self.keys.logical_vertex_doc(vertex_type, d) for d in docs or []]

    def neighbours(
        self, vertex_type: str, key: dict[str, Any], relation: str, target: str
    ) -> list[dict[str, Any]]:
        reached = self.db.graph_neighbors(
            vertex_type,
            key,
            hops=1,
            direction=EdgeDirection.OUT,
            edge_types=[relation],
            schema=self.schema,
            **self.guarded,
            **self.deadline.kwargs(),
        )
        return list(reached.vertices.get(target, []))


def _derived(
    vertex: Vertex | None, form: str, readable: Readable
) -> list[tuple[SchemaProperty, SchemaProperty]]:
    """``(derived property, its source)`` pairs of *vertex* in *form*, both readable."""
    if vertex is None:
        return []
    by_name = {f.name: f for f in vertex.properties}
    return [
        (field, by_name[field.derived.source])
        for field in vertex.derived_properties
        if field.derived is not None
        and field.derived.form == form
        and readable(vertex.name, field.name)
        and readable(vertex.name, field.derived.source)
    ]


def _normal_runs(source: SchemaProperty, runs: list[str]) -> list[tuple[str, str]]:
    """``(run, its normal form)`` for every run that has one, under *source*."""
    out: list[tuple[str, str]] = []
    for run in runs:
        normal = normal_value(source, run)
        if normal is not None:
            out.append((run, str(normal)))
    return out


def _label(doc: dict[str, Any], labels: list[str]) -> str | None:
    return next((doc[f] for f in labels if doc.get(f) is not None), None)


def _label_lanes(
    reader: _Reader,
    vertex: Vertex | None,
    vertex_type: str,
    runs: list[str],
    labels: list[str],
    readable: Readable,
) -> list[_Found]:
    """The ``exact`` and ``normalized`` lanes for one type."""
    identity = reader.identity(vertex_type)
    if not identity:
        return []
    lanes: list[tuple[Lane, str, list[tuple[str, str]]]] = [
        ("exact", field, [(run, run) for run in runs]) for field in labels
    ]
    lanes += [
        ("normalized", field.name, _normal_runs(source, runs))
        for field, source in _derived(vertex, "normal", readable)
    ]
    returned = list(dict.fromkeys([*identity, *labels]))
    found: list[_Found] = []
    for lane, field, pairs in lanes:
        if not pairs:
            continue
        values = [value for _, value in pairs]
        for position, docs in reader.find(vertex_type, field, values, returned).items():
            for doc in docs:
                found.append(
                    _Found(
                        vertex_type,
                        {f: doc.get(f) for f in identity},
                        _label(doc, labels),
                        LaneHit(lane=lane, matched=pairs[position][0]),
                    )
                )
    return found


def _compatible_lane(
    reader: _Reader,
    vertex: Vertex | None,
    vertex_type: str,
    runs: list[str],
    labels: list[str],
    readable: Readable,
) -> list[_Found]:
    """Vertices one of whose derived keys equals a run of the text.

    Each hit counts the vertices holding its matched form (``targets``).
    """
    identity = reader.identity(vertex_type)
    if not identity:
        return []
    returned = list(dict.fromkeys([*identity, *labels]))
    found: list[_Found] = []
    for field, source in _derived(vertex, "keys", readable):
        run_of: dict[str, str] = {}
        for run, normal in _normal_runs(source, runs):
            run_of.setdefault(normal, run)  # runs come longest first
        docs = reader.members(vertex_type, field.name, list(run_of), returned)
        holders: dict[str, set[tuple[tuple[str, str], ...]]] = {}
        best: list[tuple[dict[str, Any], str]] = []
        for doc in docs:
            key = {f: doc.get(f) for f in identity}
            held = [k for k in doc.get(field.name) or [] if k in run_of]
            for k in held:
                holders.setdefault(k, set()).add(_identity_key(key))
            if held:
                normal = max(held, key=lambda k: (len(run_of[k]), run_of[k]))
                best.append((doc, normal))
        for doc, normal in best:
            found.append(
                _Found(
                    vertex_type,
                    {f: doc.get(f) for f in identity},
                    _label(doc, labels),
                    LaneHit(
                        lane="compatible",
                        matched=run_of[normal],
                        targets=len(holders[normal]),
                    ),
                )
            )
    return found


def lookup_candidates(
    db: Any,
    schema: Schema,
    text: str,
    spec: LookupSpec | None = None,
    *,
    guard: FilterExpression | None = None,
    comparable: Readable | None = None,
    timeout_s: float | None = None,
) -> list[Candidate]:
    """Vertices of *db* that *text* may name, best first, at most ``max_seeds``.

    One candidate per vertex, carrying the best hit of every lane that found
    it, in the order ``exact``, ``key``, ``normalized``, ``alias``,
    ``compatible``; within a lane the longer match wins. Vertices are ordered
    by their best hit.

    Args:
        db: An open graph connection.
        schema: The graph's logical schema.
        text: The text to look in.
        spec: What to search; a default spec searches the label fields of
            every type.
        guard: A trusted read guard (see ``Connection.graph_neighbors``); a
            vertex it hides is never a candidate, and an alias is followed
            only through elements it lets through.
        comparable: Which fields may be matched on, as ``(vertex type, field)
            -> bool``. A label, a key pattern's field or a derived property (or
            its source) it refuses is never read. Default: every field.
        timeout_s: Seconds the whole lookup may run, every read included;
            ``None`` for no limit. Enforced only where the backend declares
            ``supports_query_timeout``.

    Returns:
        The candidates; empty when the text names nothing found.

    Raises:
        NotImplementedError: A *guard* on a backend that cannot apply one, or
            a type with a derived keys field on a backend that cannot read one.
        GuardCoverageError: A type of *schema* lacks a field *guard* names.
        QueryTimeoutError: The lookup ran past *timeout_s*.
    """
    spec = spec or LookupSpec()
    if guard is not None:
        db.require_read_guard()
        db.check_guard_coverage(schema, guard)
    deadline = read_deadline(db, timeout_s)
    with deadline.spent():
        return _lookup_candidates(
            _Reader(db, schema, guard, deadline), schema, text, spec, comparable
        )


def _lookup_candidates(
    reader: _Reader,
    schema: Schema,
    text: str,
    spec: LookupSpec,
    comparable: Readable | None,
) -> list[Candidate]:
    """:func:`lookup_candidates` once its reader is open."""
    vertex_by_name = {v.name: v for v in schema.core_schema.vertex_config.vertices}
    alias_types = {hop.alias_type for hop in spec.aliases}
    types = spec.vertex_types or [
        name for name in vertex_by_name if name not in alias_types
    ]
    runs = word_runs(text, spec.max_words)
    readable: Readable = comparable or (lambda _type, _property: True)

    def labels_of(vertex_type: str) -> list[str]:
        if vertex_type in spec.label_fields:
            named = list(spec.label_fields[vertex_type])
        else:
            vertex = vertex_by_name.get(vertex_type)
            named = label_fields(vertex) if vertex is not None else []
        return [f for f in named if readable(vertex_type, f)]

    found: list[_Found] = []
    for vertex_type in types:
        vertex = vertex_by_name.get(vertex_type)
        labels = labels_of(vertex_type)
        found.extend(_label_lanes(reader, vertex, vertex_type, runs, labels, readable))
        found.extend(
            _compatible_lane(reader, vertex, vertex_type, runs, labels, readable)
        )

    for pattern in spec.key_patterns:
        if pattern.vertex_type not in types or not readable(
            pattern.vertex_type, pattern.field
        ):
            continue
        values = list(
            dict.fromkeys(
                match.group(1) if match.groups() else match.group(0)
                for match in re.finditer(pattern.pattern, text)
            )
        )
        identity = reader.identity(pattern.vertex_type)
        returned = list(dict.fromkeys([*identity, pattern.field]))
        for position, docs in reader.find(
            pattern.vertex_type, pattern.field, values, returned
        ).items():
            found.extend(
                _Found(
                    pattern.vertex_type,
                    {f: doc.get(f) for f in identity},
                    None,
                    LaneHit(lane="key", matched=values[position]),
                )
                for doc in docs
            )

    for hop in spec.aliases:
        if hop.target_type not in types:
            continue
        target_identity = reader.identity(hop.target_type)
        for alias in _label_lanes(
            reader,
            vertex_by_name.get(hop.alias_type),
            hop.alias_type,
            runs,
            labels_of(hop.alias_type),
            readable,
        ):
            reached = reader.neighbours(
                hop.alias_type, alias.key, hop.relation, hop.target_type
            )
            targets = {
                _identity_key({f: doc.get(f) for f in target_identity})
                for doc in reached
            }
            for doc in reached:
                found.append(
                    _Found(
                        hop.target_type,
                        {f: doc.get(f) for f in target_identity},
                        alias.label,
                        LaneHit(
                            lane="alias",
                            matched=alias.hit.matched,
                            targets=len(targets),
                        ),
                    )
                )

    return _merge(found)[: spec.max_seeds]
