"""lookup_candidates: which existing vertices a short text may name."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.schema import CoreSchema, GraphMetadata, Schema
from graflo.architecture.schema.derive import derive_properties
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.semantics import PropertySemantics
from graflo.architecture.schema.vertex import (
    Property,
    PropertyDerived,
    PropertyMatch,
    PropertyParts,
    Vertex,
    VertexConfig,
)
from graflo.connections.graph_tables import GraphTablesConfig
from graflo.db.conn import Connection
from graflo.db.graph_tables.connection import GraphTablesConnection
from graflo.db.manager import ConnectionManager
from graflo.filter.onto import ComparisonOperator, FilterExpression
from graflo.hq.lookup import (
    AliasHop,
    Candidate,
    KeyPattern,
    LookupSpec,
    label_fields,
    lookup_candidates,
    notation_fields,
)
from graflo.onto import DBType
from graflo.util.transform import normalize_label
from test.access_lift import lift_access
from test.tables_seed import seed

NAME = "https://schema.org/name"
ALT_LABEL = "http://www.w3.org/2004/02/skos/core#altLabel"
LABEL_MATCH = PropertyMatch(normalizer="label_v1")
NORMAL_OF_NAME = PropertyDerived(source="name", form="normal")
NORMAL_OF_LABEL = PropertyDerived(source="label", form="normal")


def zones_guard(zones: set[int]) -> FilterExpression:
    """A read guard: the element shares a zone with *zones*."""
    return FilterExpression(
        kind="leaf",
        property="access_zones",
        cmp_operator=ComparisonOperator.ANY_IN,
        value=[sorted(zones)],
    )


def _schema() -> Schema:
    return Schema(
        metadata=GraphMetadata(name="support"),
        core_schema=CoreSchema(
            vertex_config=VertexConfig(
                vertices=[
                    Vertex(
                        name="Product",
                        properties=[
                            Property(name="sku"),
                            Property(
                                name="name",
                                semantics=PropertySemantics(iri=NAME),
                                match=LABEL_MATCH,
                            ),
                            Property(name="name_norm", derived=NORMAL_OF_NAME),
                        ],
                        identity=["sku"],
                    ),
                    Vertex(
                        name="Alias",
                        properties=[
                            Property(
                                name="label",
                                semantics=PropertySemantics(iri=ALT_LABEL),
                                match=LABEL_MATCH,
                            ),
                            Property(name="label_norm", derived=NORMAL_OF_LABEL),
                        ],
                        identity=["label"],
                    ),
                    Vertex(
                        name="Ticket",
                        properties=[Property(name="number"), Property(name="title")],
                        identity=["number"],
                    ),
                ]
            ),
            edge_config=EdgeConfig(
                edges=[Edge(source="Alias", target="Product", relation="ALIAS_OF")]
            ),
        ),
    )


def _product(sku: str, name: str) -> dict[str, Any]:
    return {"sku": sku, "name": name, "name_norm": normalize_label(name)}


@pytest.fixture
def conn(tmp_path: Path) -> Iterator[Any]:
    schema = _schema()
    seed(
        tmp_path,
        schema,
        GraphContainer(
            vertices={
                "Product": [
                    _product("P-200", "Pump X1"),
                    _product("P-300", "Valve Pro"),
                ],
                "Alias": [
                    {
                        "label": "Berlin pump",
                        "label_norm": normalize_label("Berlin pump"),
                    }
                ],
                "Ticket": [{"number": "SUP-42", "title": "pump noise"}],
            },
            edges={
                ("Alias", "Product", "ALIAS_OF"): [
                    ({"label": "Berlin pump"}, {"sku": "P-200"}, {})
                ]
            },
        ),
    )
    with ConnectionManager(
        connection_config=GraphTablesConfig(root=tmp_path)
    ) as connection:
        yield connection


SPEC = LookupSpec(
    key_patterns=[
        KeyPattern(vertex_type="Ticket", field="number", pattern=r"\bSUP-\d+\b")
    ],
    aliases=[AliasHop(alias_type="Alias", relation="ALIAS_OF", target_type="Product")],
)


def _found(candidates: list[Any]) -> set[tuple[str, str, str]]:
    return {
        (c.vertex_type, next(iter(c.key.values())), hit.lane)
        for c in candidates
        for hit in c.hits
    }


class TestNormalizeLabel:
    @pytest.mark.parametrize(
        ("raw", "normal"),
        [
            ("Pump X1", "pump x1"),
            ("  PUMP   x1 ", "pump x1"),
            ("Pump-X1!", "pump x1"),
            ("Ｐｕｍｐ", "pump"),
        ],
    )
    def test_case_punctuation_width_and_spacing_fold(
        self, raw: str, normal: str
    ) -> None:
        assert normalize_label(raw) == normal

    def test_empty_is_none(self) -> None:
        assert normalize_label(" -- ") is None
        assert normalize_label(None) is None


class TestLabelFields:
    def test_fields_with_a_label_iri(self) -> None:
        schema = _schema()
        vertices = {v.name: v for v in schema.core_schema.vertex_config.vertices}
        assert label_fields(vertices["Product"]) == ["name"]
        assert label_fields(vertices["Alias"]) == ["label"]
        assert label_fields(vertices["Ticket"]) == []


class TestNotationFields:
    def test_fields_with_a_notation_iri_and_never_a_label(self) -> None:
        ticket = Vertex(
            name="Ticket",
            properties=[
                Property(name="issue_id"),
                Property(
                    name="key",
                    semantics=PropertySemantics(
                        iri="http://www.w3.org/2004/02/skos/core#notation"
                    ),
                ),
                Property(
                    name="summary",
                    semantics=PropertySemantics(iri="https://schema.org/name"),
                ),
            ],
            identity=["issue_id"],
        )
        assert notation_fields(ticket) == ["key"]
        assert label_fields(ticket) == ["summary"]


class TestLookup:
    def test_an_exact_label(self, conn: Any) -> None:
        found = lookup_candidates(conn, _schema(), "is the Pump X1 down?", SPEC)
        assert ("Product", "P-200", "exact") in _found(found)

    def test_a_normalized_label(self, conn: Any) -> None:
        found = lookup_candidates(conn, _schema(), "the PUMP-x1 is down", SPEC)
        assert ("Product", "P-200", "normalized") in _found(found)

    def test_a_key_pattern(self, conn: Any) -> None:
        found = lookup_candidates(conn, _schema(), "see SUP-42 again", SPEC)
        assert ("Ticket", "SUP-42", "key") in _found(found)

    def test_an_alias_hops_to_its_target(self, conn: Any) -> None:
        found = lookup_candidates(
            conn, _schema(), "the berlin pump is down again", SPEC
        )
        targets = [c for c in found if c.vertex_type == "Product"]
        assert [(c.key, [h.lane for h in c.hits]) for c in targets] == [
            ({"sku": "P-200"}, ["alias"])
        ]
        assert targets[0].hits[0].matched.lower() == "berlin pump"
        assert targets[0].hits[0].targets == 1

    def test_a_candidate_carries_its_label_and_what_matched(self, conn: Any) -> None:
        (candidate,) = [
            c
            for c in lookup_candidates(conn, _schema(), "Valve Pro leaks", SPEC)
            if c.vertex_type == "Product"
        ]
        assert candidate.label == "Valve Pro"
        assert candidate.hits[0].matched == "Valve Pro"

    def test_one_candidate_per_vertex_with_every_lane_best_first(
        self, conn: Any
    ) -> None:
        found = lookup_candidates(conn, _schema(), "Pump X1 or pump x1", SPEC)
        products = [c for c in found if c.vertex_type == "Product"]
        assert [(c.key["sku"], [h.lane for h in c.hits]) for c in products] == [
            ("P-200", ["exact", "normalized"])
        ]

    def test_a_candidate_has_at_least_one_hit(self) -> None:
        with pytest.raises(ValueError, match="hits"):
            Candidate(vertex_type="Product", key={"sku": "P-200"}, hits=[])

    def test_the_cap_holds(self, conn: Any) -> None:
        spec = SPEC.model_copy(update={"max_seeds": 1})
        found = lookup_candidates(
            conn, _schema(), "Pump X1 and Valve Pro and SUP-42", spec
        )
        assert len(found) == 1

    def test_types_restrict_the_search(self, conn: Any) -> None:
        spec = SPEC.model_copy(update={"vertex_types": ["Ticket"]})
        found = lookup_candidates(conn, _schema(), "Pump X1 and SUP-42", spec)
        assert _found(found) == {("Ticket", "SUP-42", "key")}

    def test_nothing_named_finds_nothing(self, conn: Any) -> None:
        assert lookup_candidates(conn, _schema(), "all quiet today", SPEC) == []


class _GuardedReader:
    """A Neo4j-flavoured stand-in that records what each read was given."""

    flavor = DBType.NEO4J
    supports_read_guard = True

    def __init__(self) -> None:
        self.resolve_kwargs: list[dict[str, Any]] = []
        self.neighbour_kwargs: list[dict[str, Any]] = []

    require_read_guard = Connection.require_read_guard
    check_guard_coverage = Connection.check_guard_coverage

    def resolve_vertices(self, *args: Any, **kwargs: Any) -> dict:
        self.resolve_kwargs.append(kwargs)
        return {0: [{"sku": "P-200", "label": "the Berlin pump", "number": "1"}]}

    def graph_neighbors(self, *args: Any, **kwargs: Any) -> Any:
        self.neighbour_kwargs.append(kwargs)
        return SimpleNamespace(vertices={})


def test_a_guard_reaches_every_read_the_lookup_makes() -> None:
    reader = _GuardedReader()
    guard = zones_guard({1})

    lookup_candidates(
        reader,
        lift_access(_schema()),
        "the Berlin pump",
        LookupSpec(
            aliases=[
                AliasHop(
                    alias_type="Alias",
                    relation="ALIAS_OF",
                    target_type="Product",
                )
            ]
        ),
        guard=guard,
    )

    assert reader.resolve_kwargs
    assert all(kw["guard"] is guard for kw in reader.resolve_kwargs)
    assert reader.neighbour_kwargs
    assert all(kw["guard"] is guard for kw in reader.neighbour_kwargs)


def test_a_time_limit_reaches_every_read_the_lookup_makes(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A backend that declares an enforced time limit.
    monkeypatch.setattr(GraphTablesConnection, "supports_query_timeout", True)
    limits: list[tuple[str, float | None]] = []
    for method in ("resolve_vertices", "graph_neighbors"):
        original = getattr(conn, method)

        def recorded(*args: Any, _name=method, _read=original, **kwargs: Any) -> Any:
            limits.append((_name, kwargs.get("timeout_s")))
            return _read(*args, **kwargs)

        monkeypatch.setattr(conn, method, recorded)

    found = lookup_candidates(
        conn, _schema(), "the Berlin pump and SUP-42", SPEC, timeout_s=30.0
    )

    assert ("Product", "P-200", "alias") in _found(found)
    assert {name for name, _ in limits} == {"resolve_vertices", "graph_neighbors"}
    # One deadline: every read is given what is left of it, never more.
    given = [limit for _, limit in limits if limit is not None]
    assert len(given) == len(limits)
    assert all(0 < limit <= 30.0 for limit in given)
    assert given == sorted(given, reverse=True)


def test_a_lookup_without_a_limit_passes_none(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(GraphTablesConnection, "supports_query_timeout", True)
    seen: list[dict[str, Any]] = []
    original = conn.resolve_vertices

    def recorded(*args: Any, **kwargs: Any) -> Any:
        seen.append(kwargs)
        return original(*args, **kwargs)

    monkeypatch.setattr(conn, "resolve_vertices", recorded)
    lookup_candidates(conn, _schema(), "the Berlin pump", SPEC)

    assert seen
    assert all("timeout_s" not in kwargs for kwargs in seen)


def test_a_guard_is_refused_where_the_backend_cannot_apply_it(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A backend that declares no read guard.
    monkeypatch.setattr(GraphTablesConnection, "supports_read_guard", False)
    with pytest.raises(NotImplementedError, match="read guard"):
        lookup_candidates(conn, _schema(), "pump", guard=zones_guard({1}))


# -- the compatible lane ------------------------------------------------------

SITE = PropertyMatch(
    normalizer="label_v1",
    parts=PropertyParts(split=[",", "/"], order="general_first"),
)


def _sites(match: PropertyMatch = SITE) -> Schema:
    unit = Vertex(
        name="Unit",
        properties=[
            Property(name="serial", semantics=PropertySemantics(iri=NAME)),
            Property(name="site", match=match),
            Property(
                name="site_keys",
                type="LIST",
                item_type="STRING",
                derived=PropertyDerived(source="site", form="keys"),
            ),
        ],
        identity=["serial"],
    )
    return Schema(
        metadata=GraphMetadata(name="sites"),
        core_schema=CoreSchema(
            vertex_config=VertexConfig(vertices=[unit]),
            edge_config=EdgeConfig(edges=[]),
        ),
    )


@pytest.fixture
def sites(tmp_path: Path) -> Iterator[Any]:
    schema = _sites()
    (unit,) = schema.core_schema.vertex_config.vertices
    rows = [
        {"serial": "KP-1", "site": "Berlin, pump hall 2"},
        {"serial": "KP-2", "site": "Berlin / hall 5"},
        {"serial": "KP-3", "site": "Lyon"},
    ]
    seed(
        tmp_path,
        schema,
        GraphContainer(
            vertices={"Unit": [derive_properties(unit, dict(r)) for r in rows]}
        ),
    )
    with ConnectionManager(
        connection_config=GraphTablesConfig(root=tmp_path)
    ) as connection:
        yield connection


def test_a_less_specific_form_finds_every_value_it_is_part_of(sites: Any) -> None:
    found = lookup_candidates(sites, _sites(), "the Berlin pump is down")
    assert [
        (c.key["serial"], [(h.lane, h.matched) for h in c.hits]) for c in found
    ] == [
        ("KP-1", [("compatible", "Berlin")]),
        ("KP-2", [("compatible", "Berlin")]),
    ]


def test_the_most_specific_run_matched_ranks_first(sites: Any) -> None:
    found = lookup_candidates(sites, _sites(), "seen in Berlin pump hall 2 today")
    assert [(c.key["serial"], c.hits[0].matched) for c in found] == [
        ("KP-1", "Berlin pump hall 2"),
        ("KP-2", "Berlin"),
    ]


ELIDED = PropertyMatch(
    normalizer="label_v1",
    parts=PropertyParts(split=[","], order="general_first", elide=True),
)


def test_an_elided_form_finds_the_one_value_it_shortens(tmp_path: Path) -> None:
    schema = _sites(ELIDED)
    (unit,) = schema.core_schema.vertex_config.vertices
    rows = [
        {"serial": "SD-1", "site": "Northfield, East depot, bay 3"},
        {"serial": "SD-2", "site": "Northfield, East depot, bay 4"},
        {"serial": "SD-3", "site": "Southport, West depot, bay 1"},
    ]
    seed(
        tmp_path,
        schema,
        GraphContainer(
            vertices={"Unit": [derive_properties(unit, dict(r)) for r in rows]}
        ),
    )
    with ConnectionManager(
        connection_config=GraphTablesConfig(root=tmp_path)
    ) as connection:
        found = lookup_candidates(connection, schema, "East bay 3 tripped again")

    best = found[0]
    assert (best.key["serial"], best.hits[0].matched, best.hits[0].targets) == (
        "SD-1",
        "East bay 3",
        1,
    )
    assert "SD-3" not in {c.key["serial"] for c in found}


def test_a_keys_field_is_refused_where_membership_cannot_be_read(
    sites: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(GraphTablesConnection, "supports_membership_read", False)
    with pytest.raises(NotImplementedError, match="ANY_IN"):
        lookup_candidates(sites, _sites(), "Berlin")
