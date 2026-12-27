"""The derived facts that statements and rows give together.

On a maintained manifest a record states an element of a ``derived`` type in one
of two ways: a cast leaves a :class:`~graflo.link.statements.Statement`, and a
row leaves a :class:`~graflo.architecture.tables.aggregates.Support`.
:func:`derive_facts` weighs both by :func:`~graflo.link.statements.resolve`, a
row as a statement of basis ``recorded`` without a time:

- **An entity** exists while a statement of its ``rdf:type`` holds or a row
  defines it. A row defines an entity when it gives more than its key; a row
  that gives the key alone refers to it. Of a type that has nothing but its key,
  every row defines.
- **A property** holds what its slot resolves to. A list that merges by
  ``union`` holds every member that stands.
- **A relation** holds as :func:`resolve` says. Its properties come from rows.

An element carries the reserved properties :class:`~graflo.link.labels.Labels`
computes from what gives it. A property never widens or narrows them: a value
that some reader of the element may not see at its source is left out.

Where rows of several resources disagree on a single-valued slot, *prefer*
orders the resources; the rows of the first one that states the slot count.
Without an order the slot is a conflict and holds nothing.

:func:`weigh` resolves the same statements and rows the same way without writing
a fact: what a reader of some of them would see hold, and what gives it.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from typing import Any, ClassVar

from pydantic import Field

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.evolution.aspects.access.plan import ACCESS_ZONES, zone_field
from graflo.architecture.evolution.aspects.provenance.vocabulary import TYPE
from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.pipeline.runtime.stored_values import (
    PropertyValueError,
    StoredForms,
)
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import Property, PropertyType
from graflo.architecture.tables.aggregates import Support, typed_zones
from graflo.db.graph_tables.connection import GraphTablesConnection
from graflo.hq.bulk.stage import key_values
from graflo.hq.container_write import edge_label
from graflo.link.labels import Labels, Stamp, UnionLabels
from graflo.link.statements import (
    Basis,
    Modality,
    Polarity,
    Resolution,
    SlotKind,
    SlotRule,
    Statement,
    entity_key,
    resolve,
    slot_rules,
)
from graflo.util.typed_values import encode, typed_key

Pair = tuple[str, str]
"""``(source key, target key)``, each as :func:`entity_key` gives it."""


class Derived:
    """A derived element: its properties, its key left out, and its reserved ones."""

    __slots__ = ("properties", "stamp")

    def __init__(self, properties: dict[str, Any], stamp: Stamp) -> None:
        self.properties = properties
        self.stamp = stamp


class Facts:
    """What the statements and rows of a graph give, and what they could not.

    Attributes:
        vertices: Per derived vertex type, its elements by :func:`entity_key`.
        edges: Per derived edge, its elements by the keys of its ends.
        conflicts: Slots whose values disagreed.
        contested: Per slot, the conflicts that left it empty.
        withheld: Per slot, those with a value left out because some reader of
            the element may not see its source.
        unlabelled: Per type or relation, the elements left out because nothing
            that gives them says who may see them.
        evidence: Per slot, the statements about what a writer owns.
        unused: Per slot, the statements about a derived type that give it
            nothing: an undeclared property, a value of another type, or a
            property of an entity that is left out.
    """

    __slots__ = (
        "conflicts",
        "contested",
        "edges",
        "evidence",
        "unlabelled",
        "unused",
        "vertices",
        "withheld",
    )

    def __init__(self) -> None:
        self.vertices: dict[str, dict[str, Derived]] = {}
        self.edges: dict[EdgeId, dict[Pair, Derived]] = {}
        self.conflicts = 0
        self.contested: Counter[str] = Counter()
        self.withheld: Counter[str] = Counter()
        self.unlabelled: Counter[str] = Counter()
        self.evidence: Counter[str] = Counter()
        self.unused: Counter[str] = Counter()


def slot_name(edge: Edge) -> str:
    """The slot *edge* fills on its source: its relation."""
    return str(edge.relation or "")


class _Owner:
    """What the slots of one derived type or edge hold."""

    __slots__ = ("identity", "name", "reserved", "slots", "zones")

    def __init__(
        self,
        name: str,
        properties: Iterable[Property],
        key: Iterable[str] = (),
    ) -> None:
        properties, key = list(properties), set(key)
        self.name = name
        self.reserved = [p for p in properties if p.reserved]
        self.zones = zone_field(self.reserved)
        self.slots = {
            p.name: p
            for p in properties
            if p.name not in key and not p.reserved and p.derived is None
        }
        self.identity = key

    def many(self, slot: str) -> bool:
        field = self.slots[slot]
        return field.type == PropertyType.LIST and field.merge == "union"


class _RowValue:
    """One slot's value that a row gives: :class:`Stated` as recorded, without a time."""

    __slots__ = (
        "id",
        "key",
        "kind",
        "slot",
        "support",
        "target_type",
        "value",
        "vertex_type",
    )

    polarity: ClassVar[Polarity] = "stated"
    modality: ClassVar[Modality] = "actual"
    basis = Basis.RECORDED
    valid_from = valid_to = granularity = said_at = record = thread = None

    def __init__(
        self,
        id: str,
        support: Support,
        vertex_type: str,
        key: str,
        slot: str,
        value: Any,
        *,
        kind: SlotKind = "property",
        target_type: str | None = None,
    ) -> None:
        self.id = id
        self.support = support
        self.vertex_type = vertex_type
        self.key = key
        self.slot = slot
        self.value = value
        self.kind: SlotKind = kind
        self.target_type = target_type

    def statement(self) -> Statement:
        """The same as a :class:`Statement`, to hand out."""
        return Statement(
            id=self.id,
            vertex_type=self.vertex_type,
            key=self.key,
            slot=self.slot,
            kind=self.kind,
            value=self.value,
            target_type=self.target_type,
            basis=self.basis,
        )


class _Inputs:
    """The statements and row values that fill one kind of slot, with each one's stamp."""

    __slots__ = ("members", "stamps", "statements")

    def __init__(self) -> None:
        self.members: dict[str, str] = {}
        """Per member of a list one statement gives, by id, that statement's id."""
        self.statements: list[Statement | _RowValue] = []
        self.stamps: dict[str, Mapping[str, Any]] = {}

    def add(self, stated: Statement | _RowValue, stamp: Mapping[str, Any]) -> None:
        self.statements.append(stated)
        self.stamps[stated.id] = stamp


class _Deriver:
    def __init__(
        self,
        schema: Schema,
        labels: Labels,
        prefer: Mapping[str, Sequence[str]],
        as_of: datetime | None,
    ) -> None:
        core = schema.core_schema
        self._vc = core.vertex_config
        self._labels = labels
        self._as_of = as_of
        self._forms = StoredForms(core.vertex_config, core.edge_config)
        self._rules = slot_rules(schema)
        self.facts = Facts()
        self._vertices = {
            v.name: _Owner(
                v.name,
                self._vc.properties(v.name),
                self._vc.identity_properties(v.name),
            )
            for v in core.vertex_config.vertices
            if v.derived
        }
        self._by_slot = {
            (edge.source, slot_name(edge), edge.target): edge
            for edge in core.edge_config.values()
        }
        self._edges = {
            edge.edge_id: _Owner(edge_label(edge.edge_id), edge.properties)
            for edge in self._by_slot.values()
            if edge.derived
        }
        self._orders = dict(prefer)
        self._orders.update(
            (owner.name, prefer[edge_id[0]])
            for edge_id, owner in self._edges.items()
            if edge_id[0] in prefer
        )
        self._types = _Inputs()
        self._properties = _Inputs()
        self._relations = _Inputs()
        self._edge_properties = _Inputs()

    # -- inputs ----------------------------------------------------------------

    def state(self, statement: Statement, stamp: Mapping[str, Any]) -> bool:
        """Take one statement of the graph; whether a derived slot takes it."""
        slot = f"{statement.vertex_type}.{statement.slot}"
        if statement.kind == "relation":
            edge = self._by_slot.get(
                (statement.vertex_type, statement.slot, statement.target_type or "")
            )
            if edge is None:
                self.facts.unused[slot] += 1
            elif not edge.derived:
                self.facts.evidence[slot] += 1
            else:
                self._relations.add(statement, stamp)
                return True
            return False
        owner = self._vertices.get(statement.vertex_type)
        if owner is None:
            self.facts.evidence[slot] += 1
        elif statement.slot == TYPE:
            self._types.add(statement, stamp)
            return True
        elif statement.slot in owner.identity:
            return False
        elif statement.slot not in owner.slots:
            self.facts.unused[slot] += 1
        else:
            doc = {statement.slot: statement.value}
            try:
                self._forms.store_vertex(statement.vertex_type, doc)
            except PropertyValueError:
                self.facts.unused[slot] += 1
                return False
            stored = statement.model_copy(update={"value": doc[statement.slot]})
            if not owner.many(statement.slot):
                self._properties.add(stored, stamp)
                return True
            for i, member in enumerate(stored.value):
                one = {"id": f"{statement.id} {i}", "value": member}
                self._properties.add(stored.model_copy(update=one), stamp)
                self._properties.members[one["id"]] = statement.id
            return True
        return False

    def row(self, name: str | EdgeId, support: Support) -> None:
        """Take one row's element of the derived type or edge *name*."""
        at = json.dumps(support.address)
        if isinstance(name, str):
            owner, doc = self._vertices[name], support.value()
            stamp = _zones(owner, support)
            key = entity_key(doc, sorted(owner.identity))
            given = {
                slot: value
                for slot in owner.slots
                if (value := doc.get(slot)) is not None
            }
            if given or not owner.slots:
                defines = _RowValue(f"{at} {TYPE}", support, name, key, TYPE, name)
                self._types.add(defines, stamp)
            self._fill(self._properties, owner, at, support, key, given, stamp)
            return
        owner = self._edges[name]
        edge = self._by_slot[name[0], str(name[2] or ""), name[1]]
        source, target, properties = support.value()
        stamp = _zones(owner, support)
        ends = (self._key(name[0], source), self._key(name[1], target))
        relation = _RowValue(
            at,
            support,
            name[0],
            ends[0],
            slot_name(edge),
            ends[1],
            kind="relation",
            target_type=name[1],
        )
        self._relations.add(relation, stamp)
        given = {
            slot: value
            for slot in owner.slots
            if (value := (properties or {}).get(slot)) is not None
        }
        self._fill(
            self._edge_properties, owner, at, support, json.dumps(ends), given, stamp
        )

    def _key(self, vertex_type: str, doc: Mapping[str, Any]) -> str:
        return entity_key(doc, self._vc.identity_properties(vertex_type))

    def _fill(
        self,
        inputs: _Inputs,
        owner: _Owner,
        at: str,
        support: Support,
        key: str,
        given: Mapping[str, Any],
        stamp: Mapping[str, Any],
    ) -> None:
        """Add what a row at *at* gives each slot: one value per member where it holds many."""
        for slot, value in given.items():
            many = owner.many(slot)
            for i, one in enumerate(value if many else (value,)):
                sid = f"{at} {slot} {i}" if many else f"{at} {slot}"
                inputs.add(_RowValue(sid, support, owner.name, key, slot, one), stamp)

    def slots(self) -> _Inputs:
        """What fills the slots of vertices: their types, properties and relations."""
        out = _Inputs()
        for given in (self._types, self._properties, self._relations):
            out.statements += given.statements
            out.members |= given.members
        return out

    # -- resolution ------------------------------------------------------------

    def derive(self) -> Facts:
        """The facts everything taken so far gives."""
        entities: dict[str, dict[str, list[str]]] = defaultdict(dict)
        for fact in self._resolve(self._types, {}).current:
            if fact.value == fact.vertex_type:
                entities[fact.vertex_type][fact.key] = fact.supports
        for name, by_key in entities.items():
            labelled = self._label(self._vertices[name], name, by_key, self._types)
            self.facts.vertices[name] = labelled
        self._properties_of(
            self._properties,
            {name: self.facts.vertices.get(name, {}) for name in self._vertices},
            self._vertices,
            self._rules,
        )

        relations: dict[EdgeId, dict[Pair, list[str]]] = defaultdict(dict)
        for fact in self._resolve(self._relations, self._rules).current:
            edge = self._by_slot[fact.vertex_type, fact.slot, fact.target_type or ""]
            relations[edge.edge_id][fact.key, str(fact.value)] = fact.supports
        for edge_id, by_pair in relations.items():
            relation = str(edge_id[2] or "") or self._edges[edge_id].name
            self.facts.edges[edge_id] = self._label(
                self._edges[edge_id], relation, by_pair, self._relations
            )
        owners = {owner.name: owner for owner in self._edges.values()}
        self._properties_of(
            self._edge_properties,
            {
                owner.name: {
                    json.dumps(pair): element
                    for pair, element in self.facts.edges.get(edge_id, {}).items()
                }
                for edge_id, owner in self._edges.items()
            },
            owners,
            {
                (owner.name, slot): SlotRule(single=not owner.many(slot))
                for owner in owners.values()
                for slot in owner.slots
            },
        )
        return self.facts

    def _resolve(
        self, inputs: _Inputs, rules: Mapping[tuple[str, str], SlotRule]
    ) -> Resolution:
        """What *inputs* resolve to, the rows of less trusted resources left out."""
        result = resolve(self.trusted(inputs, rules), rules, as_of=self._as_of)
        held = {(f.vertex_type, f.key, f.slot) for f in result.current}
        self.facts.conflicts += len(result.conflicts)
        empty = {(c.vertex_type, c.key, c.slot) for c in result.conflicts} - held
        self.facts.contested.update(f"{owner}.{slot}" for owner, _, slot in empty)
        return result

    def trusted(
        self, inputs: _Inputs, rules: Mapping[tuple[str, str], SlotRule]
    ) -> list[Statement | _RowValue]:
        ranks: dict[str, int] = {}
        best: dict[tuple[str, str, str], int] = {}
        for s in inputs.statements:
            order = self._orders.get(s.vertex_type)
            rule = rules.get((s.vertex_type, s.slot))
            if not order or rule is None or not rule.single:
                continue
            if not isinstance(s, _RowValue):
                continue
            writer = s.support.writer
            rank = order.index(writer) if writer in order else len(order)
            ranks[s.id] = rank
            slot = (s.vertex_type, s.key, s.slot)
            best[slot] = min(rank, best.get(slot, rank))
        return [
            s
            for s in inputs.statements
            if s.id not in ranks or ranks[s.id] == best[s.vertex_type, s.key, s.slot]
        ]

    def _label[K](
        self,
        owner: _Owner,
        name: str,
        elements: Mapping[K, list[str]],
        inputs: _Inputs,
    ) -> dict[K, Derived]:
        """Each of *elements* with the reserved properties its supports give it."""
        out: dict[K, Derived] = {}
        for key, supports in elements.items():
            stamps = [_stamp(owner, inputs.stamps[sid]) for sid in supports]
            given = [[stamp] for stamp in stamps if stamp is not None]
            if not owner.reserved:
                out[key] = Derived({}, {})
            elif given and (label := self._labels.label(given)) is not None:
                out[key] = Derived({}, label)
            else:
                self.facts.unlabelled[name] += 1
        return out

    def _properties_of(
        self,
        inputs: _Inputs,
        elements: Mapping[str, Mapping[str, Derived]],
        owners: Mapping[str, _Owner],
        rules: Mapping[tuple[str, str], SlotRule],
    ) -> None:
        """Set the properties of *elements* (by owner name, then key) from *inputs*."""
        shown = _Inputs()
        withheld: set[tuple[str, str, str]] = set()
        for s in inputs.statements:
            element = elements[s.vertex_type].get(s.key)
            if element is None:
                if not isinstance(s, _RowValue):
                    self.facts.unused[f"{s.vertex_type}.{s.slot}"] += 1
                continue
            owner = owners[s.vertex_type]
            stamp = _stamp(owner, inputs.stamps[s.id])
            if owner.reserved and (
                stamp is None or not self._labels.admits(element.stamp, stamp)
            ):
                withheld.add((s.vertex_type, s.key, s.slot))
                continue
            shown.add(s, inputs.stamps[s.id])
        self.facts.withheld.update(f"{name}.{slot}" for name, _, slot in withheld)
        many: dict[tuple[str, str, str], list[Any]] = defaultdict(list)
        for fact in self._resolve(shown, rules).current:
            if owners[fact.vertex_type].many(fact.slot):
                many[fact.vertex_type, fact.key, fact.slot].append(fact.value)
            else:
                element = elements[fact.vertex_type][fact.key]
                element.properties[fact.slot] = fact.value
        for (name, key, slot), members in many.items():
            elements[name][key].properties[slot] = sorted(
                members, key=lambda member: json.dumps(encode(member), sort_keys=True)
            )


def _zones(owner: _Owner, support: Support) -> dict[str, Any]:
    """The zones *support* was stamped with, in the type *owner* declares them."""
    if owner.zones is None or not support.zones:
        return {}
    return {ACCESS_ZONES: typed_zones(support.zones, owner.zones)}


def _stamp(owner: _Owner, given: Mapping[str, Any]) -> Stamp | None:
    """The reserved properties of *owner* in *given*; None when one is missing."""
    stamp = {field.name: given.get(field.name) for field in owner.reserved}
    return None if any(v is None or v == [] for v in stamp.values()) else stamp


def derive_facts(
    schema: Schema,
    statements: Iterable[Statement],
    reserved: Mapping[str, Mapping[str, Any]],
    rows: Mapping[str | EdgeId, Iterable[Support]],
    *,
    labels: Labels,
    prefer: Mapping[str, Sequence[str]] | None = None,
    as_of: datetime | None = None,
) -> Facts:
    """The elements of derived types that *statements* and *rows* give, in stored form.

    The result does not depend on the order of either.

    Args:
        schema: The maintained schema.
        statements: The graph's statements.
        reserved: Per statement id, the reserved properties its assertion carries.
        rows: Per derived vertex type or edge id, its supports.
        labels: Computes an element's reserved properties from its inputs'.
        prefer: Per vertex type, resources in order of trust, for the
            single-valued slots of the type and of the edges that leave it; a
            resource left out comes last.
        as_of: When to resolve at, as for :func:`resolve`.
    """
    deriver = _Deriver(schema, labels, prefer or {}, as_of)
    for statement in statements:
        deriver.state(statement, reserved.get(statement.id, {}))
    for name, supports in rows.items():
        for support in supports:
            deriver.row(name, support)
    return deriver.derive()


class RowStatement(ConfigBaseModel):
    """What one row states about one slot, and the record that holds it."""

    statement: Statement
    resource: str = Field(description="The resource whose row it is.")
    root: str = Field(description="The type of the vertex the row describes.")
    root_key: dict[str, Any] = Field(description="That vertex's key.")


class Weighed(ConfigBaseModel):
    """What some statements and rows hold together, by the rules facts are written with."""

    resolution: Resolution = Field(
        description="Its facts name the statements and rows behind them by id."
    )
    rows: list[RowStatement] = Field(default_factory=list)


def rows_about(
    conn: GraphTablesConnection, schema: Schema, about: tuple[str, Mapping[str, Any]]
) -> dict[str | EdgeId, list[Support]]:
    """The rows' supports that concern one vertex, *about* its type and whole key.

    Those of the vertex, where its type is derived, and of the derived edges it
    is an end of.

    Raises:
        IdentityKeyError: The key has no value.
    """
    vertex_type, key = about
    core = schema.core_schema
    doc = dict(key)
    StoredForms(core.vertex_config, core.edge_config).store_vertex(vertex_type, doc)
    identity = core.vertex_config.identity_properties(vertex_type)
    at = (vertex_type, typed_key(doc.get(name) for name in identity))
    names: list[str | EdgeId] = [
        v.name
        for v in core.vertex_config.vertices
        if v.derived and v.name == vertex_type
    ]
    names += [
        edge.edge_id
        for edge in core.edge_config.values()
        if edge.derived and vertex_type in (edge.source, edge.target)
    ]
    found = {name: conn.supports(name, about=at) for name in names}
    return {name: supports for name, supports in found.items() if supports}


def weigh(
    schema: Schema,
    statements: Iterable[Statement],
    rows: Mapping[str | EdgeId, Iterable[Support]],
    *,
    prefer: Mapping[str, Sequence[str]] | None = None,
    as_of: datetime | None = None,
) -> Weighed:
    """What *statements* and *rows* hold, slot by slot, resolved as :func:`derive_facts` does.

    Nothing is labelled or left out: give only what the reader may see. A
    statement about a type that is not derived is resolved too. A relation's own
    properties are not among the slots.

    Args:
        schema: The graph's schema.
        statements: The statements to weigh.
        rows: Per derived vertex type or edge id, the supports to weigh.
        prefer: As for :func:`derive_facts`.
        as_of: As for :func:`resolve`.
    """
    deriver = _Deriver(schema, UnionLabels(), prefer or {}, as_of)
    other = [s for s in statements if not deriver.state(s, {})]
    vc = schema.core_schema.vertex_config
    for name, supports in rows.items():
        for support in supports:
            deriver.row(name, support)
    inputs = deriver.slots()
    inputs.statements += other
    rules = slot_rules(schema)
    result = resolve(deriver.trusted(inputs, rules), rules, as_of=as_of)
    for fact in (*result.current, *result.pending, *result.history):
        whole = [inputs.members.get(sid, sid) for sid in fact.supports]
        fact.supports = list(dict.fromkeys(whole))
    stated = [
        RowStatement(
            statement=s.statement(),
            resource=s.support.writer,
            root=s.support.root,
            root_key=dict(
                zip(
                    vc.identity_properties(s.support.root),
                    key_values(s.support.root_key),
                    strict=True,
                )
            ),
        )
        for s in inputs.statements
        if isinstance(s, _RowValue)
    ]
    return Weighed(resolution=result, rows=stated)


__all__ = [
    "Derived",
    "Facts",
    "Pair",
    "RowStatement",
    "Weighed",
    "derive_facts",
    "rows_about",
    "weigh",
]
