"""The domain TBox and SHACL shapes a schema exports."""

from __future__ import annotations

import pathlib

import pytest
import yaml
from rdflib import RDF, RDFS, Graph, Literal, URIRef
from rdflib.collection import Collection
from rdflib.namespace import OWL, SDO, SH, XSD

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema.document import Schema
from graflo.hq.rdf_inferencer import RdfInferenceManager
from graflo.rdf import namespace as ns
from graflo.rdf.tbox import schema_to_owl, schema_to_shacl

EXAMPLES = pathlib.Path(__file__).resolve().parents[2] / "examples"
BASE = "http://example.org/hr/"


def _schema(base_iri: str | None = BASE) -> Schema:
    metadata: dict = {"name": "hr", "version": "2.0.0"}
    if base_iri is not None:
        metadata["base_iri"] = base_iri
    schema = Schema.model_validate(
        {
            "metadata": metadata,
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "Person",
                            "properties": [
                                {"name": "id", "type": "STRING"},
                                {"name": "email", "type": "STRING"},
                                {"name": "age", "type": "INT"},
                                {"name": "tags", "type": "LIST", "item_type": "STRING"},
                            ],
                            "identity": ["id"],
                            "secondary_identities": [{"properties": ["email"]}],
                            "semantics": {
                                "synonyms": ["Employee"],
                                "exact_match": ["https://schema.org/Person"],
                            },
                        },
                        {
                            "name": "Manager",
                            "properties": [{"name": "id", "type": "STRING"}],
                            "identity": ["id"],
                            "subclass_of": [{"vertex": "Person"}],
                        },
                        {
                            "name": "Team",
                            "properties": [{"name": "code", "type": "STRING"}],
                            "identity": ["code"],
                            "semantics": {"iri": "https://example.com/vocab/Team"},
                        },
                    ]
                },
                "edge_config": {
                    "edges": [
                        {"source": "Person", "target": "Team", "relation": "member_of"},
                        {
                            "source": "Manager",
                            "target": "Team",
                            "relation": "member_of",
                        },
                        {
                            "source": "Team",
                            "target": "Person",
                            "relation": "has_member",
                            "properties": [{"name": "since", "type": "DATETIME"}],
                        },
                        {
                            "source": "Person",
                            "target": "Person",
                            "relation": "knows",
                            "directed": False,
                        },
                    ],
                    "inverses": [{"relation": "member_of", "inverse": "has_member"}],
                    "symmetric": ["knows"],
                },
            },
        }
    )
    schema.finish_init()
    return schema


@pytest.fixture(scope="module")
def owl() -> Graph:
    return schema_to_owl(_schema())


def test_vertices_are_classes_with_their_names(owl: Graph) -> None:
    person = URIRef(BASE + "Person")
    assert (person, RDF.type, OWL.Class) in owl
    assert (person, ns.elementName, Literal("Person")) in owl
    assert (person, ns.altLabel, Literal("Employee")) in owl
    assert (person, ns.exactMatch, URIRef("https://schema.org/Person")) in owl


def test_semantics_iri_wins_over_the_minted_one(owl: Graph) -> None:
    assert (URIRef("https://example.com/vocab/Team"), RDF.type, OWL.Class) in owl
    assert (URIRef(BASE + "Team"), RDF.type, OWL.Class) not in owl


def test_subclass_of_a_vertex(owl: Graph) -> None:
    assert (URIRef(BASE + "Manager"), RDFS.subClassOf, URIRef(BASE + "Person")) in owl


def test_fields_have_one_domain_and_an_xsd_range(owl: Graph) -> None:
    age = URIRef(BASE + "Person_age")
    assert (age, RDF.type, OWL.DatatypeProperty) in owl
    assert list(owl.objects(age, RDFS.domain)) == [URIRef(BASE + "Person")]
    assert (age, RDFS.range, XSD.integer) in owl
    assert (age, RDF.type, OWL.FunctionalProperty) in owl


def test_a_list_field_is_not_functional(owl: Graph) -> None:
    tags = URIRef(BASE + "Person_tags")
    assert (tags, RDFS.range, XSD.string) in owl
    assert (tags, RDF.type, OWL.FunctionalProperty) not in owl


def test_identity_and_secondary_identity_are_keys(owl: Graph) -> None:
    keys = [
        list(Collection(owl, head))
        for head in owl.objects(URIRef(BASE + "Person"), OWL.hasKey)
    ]
    assert sorted(keys) == sorted(
        [[URIRef(BASE + "Person_id")], [URIRef(BASE + "Person_email")]]
    )


def test_a_shared_relation_is_split_under_one_parent(owl: Graph) -> None:
    parent = URIRef(BASE + "member_of")
    for source in ("Person", "Manager"):
        prop = URIRef(f"{BASE}{source}_member_of_Team")
        assert (prop, RDFS.subPropertyOf, parent) in owl
        assert list(owl.objects(prop, RDFS.domain)) == [URIRef(BASE + source)]
    assert not list(owl.objects(parent, RDFS.domain))


def test_inverse_and_symmetric_relations(owl: Graph) -> None:
    assert (
        URIRef(BASE + "has_member"),
        OWL.inverseOf,
        URIRef(BASE + "member_of"),
    ) in owl
    assert (URIRef(BASE + "knows"), RDF.type, OWL.SymmetricProperty) in owl


def test_edge_attributes_travel_as_an_annotation(owl: Graph) -> None:
    [extension] = owl.objects(URIRef(BASE + "has_member"), ns.edgeExtension)
    assert '"since"' in str(extension)
    [undirected] = owl.objects(URIRef(BASE + "knows"), ns.edgeExtension)
    assert '"directed": false' in str(undirected)


def test_ontology_header(owl: Graph) -> None:
    ontology = URIRef("http://example.org/hr")
    assert (ontology, RDF.type, OWL.Ontology) in owl
    assert (ontology, OWL.versionInfo, Literal("2.0.0")) in owl


def test_without_a_base_iri_terms_are_urns() -> None:
    graph = schema_to_owl(_schema(base_iri=None))
    assert (URIRef("urn:graflo:hr:Person"), RDF.type, OWL.Class) in graph


def test_an_explicit_base_iri_overrides_metadata() -> None:
    graph = schema_to_owl(_schema(), base_iri="https://other.org/")
    assert (URIRef("https://other.org/Person"), RDF.type, OWL.Class) in graph


def test_serialization_is_deterministic() -> None:
    first = schema_to_owl(_schema()).serialize(format="turtle")
    assert first == schema_to_owl(_schema()).serialize(format="turtle")
    shapes = schema_to_shacl(_schema()).serialize(format="turtle")
    assert shapes == schema_to_shacl(_schema()).serialize(format="turtle")


def test_shapes_state_keys_and_cardinalities() -> None:
    shapes = schema_to_shacl(_schema())
    node = URIRef(BASE + "PersonShape")
    assert (node, RDF.type, SH.NodeShape) in shapes
    assert (node, SH.targetClass, URIRef(BASE + "Person")) in shapes
    identity = URIRef(BASE + "PersonShape_id")
    assert (identity, SH.minCount, Literal(1)) in shapes
    assert (identity, SH.maxCount, Literal(1)) in shapes
    tags = URIRef(BASE + "PersonShape_tags")
    assert (tags, SH.datatype, XSD.string) in shapes
    assert not list(shapes.objects(tags, SH.maxCount))
    edge = URIRef(BASE + "PersonShape_member_of_Team")
    assert (edge, SH["class"], URIRef("https://example.com/vocab/Team")) in shapes


def test_reimport_keeps_vertices_and_relations(tmp_path: pathlib.Path) -> None:
    """The inbound inferencer reads the TBox back; fields come back IRI-named."""
    path = EXAMPLES / "11-connection-proxy" / "manifest_shop.yaml"
    manifest = GraphManifest.from_dict(yaml.safe_load(path.read_text()))
    manifest.finish_init()
    schema = manifest.graph_schema
    assert schema is not None
    ttl = tmp_path / "shop.ttl"
    schema_to_owl(schema, base_iri="http://example.org/shop/").serialize(
        str(ttl), format="turtle"
    )
    back, _ = RdfInferenceManager().infer_schema(ttl)
    vertex_names = {v.name for v in back.core_schema.vertex_config.vertices}
    assert vertex_names == {v.name for v in schema.core_schema.vertex_config.vertices}
    relations = {
        (e.source, e.target, e.relation) for e in back.core_schema.edge_config.edges
    }
    assert relations == {
        (e.source, e.target, e.relation) for e in schema.core_schema.edge_config.edges
    }


def _dated() -> Schema:
    schema = Schema.model_validate(
        {
            "metadata": {"name": "hr", "version": "2.0.0", "base_iri": BASE},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "Person",
                            "properties": [
                                {"name": "id", "type": "STRING"},
                                {"name": "hired", "type": "DATE"},
                            ],
                            "identity": ["id"],
                        }
                    ]
                },
                "edge_config": {"edges": []},
            },
        }
    )
    schema.finish_init()
    return schema


def test_a_date_ranges_over_the_union_of_its_precisions() -> None:
    owl = schema_to_owl(_dated())
    [union] = owl.objects(URIRef(BASE + "Person_hired"), RDFS.range)
    assert (union, RDF.type, RDFS.Datatype) in owl
    head = owl.value(union, OWL.unionOf)
    assert head is not None
    members = Collection(owl, head)
    assert list(members) == [XSD.date, XSD.gYearMonth, XSD.gYear]


def test_a_date_shape_accepts_any_of_its_precisions() -> None:
    shapes = schema_to_shacl(_dated())
    hired = URIRef(BASE + "PersonShape_hired")
    assert not list(shapes.objects(hired, SH.datatype))
    head = shapes.value(hired, SH["or"])
    assert head is not None
    alternatives = Collection(shapes, head)
    assert [shapes.value(a, SH.datatype) for a in alternatives] == [
        XSD.date,
        XSD.gYearMonth,
        XSD.gYear,
    ]


VOCAB = "https://example.com/vocab/"
AMOUNT, SUPPLIES = URIRef(VOCAB + "amount"), URIRef(VOCAB + "supplies")


def _shared_terms() -> Schema:
    """Three vertices whose fields and edges are grounded in one term each."""

    def vertex(name: str, amount: dict) -> dict:
        field = {"name": "amount", "semantics": {"iri": str(AMOUNT)}, **amount}
        key = {"name": "id", "type": "STRING"}
        return {"name": name, "properties": [key, field], "identity": ["id"]}

    def edge(source: str, target: str) -> dict:
        grounding = {"iri": str(SUPPLIES)}
        return {
            "source": source,
            "target": target,
            "relation": "supplies",
            "semantics": grounding,
        }

    schema = Schema.model_validate(
        {
            "metadata": {"name": "supply", "base_iri": BASE},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        vertex("Firm", {"type": "INT"}),
                        vertex("Plant", {"type": "LIST", "item_type": "STRING"}),
                        vertex("Country", {"type": "INT"}),
                    ]
                },
                "edge_config": {
                    "edges": [edge("Plant", "Firm"), edge("Country", "Firm")]
                },
            },
        }
    )
    schema.finish_init()
    return schema


def test_a_term_shared_by_several_classes_implies_membership_in_none() -> None:
    """Several ``rdfs:domain`` axioms would put every subject in all the classes."""
    owl = schema_to_owl(_shared_terms())
    for term, classes in (
        (SUPPLIES, ("Plant", "Country")),
        (AMOUNT, ("Firm", "Plant", "Country")),
    ):
        assert not list(owl.objects(term, RDFS.domain))
        named = set(owl.objects(term, SDO.domainIncludes))
        assert named == {URIRef(BASE + name) for name in classes}


def test_a_side_with_one_class_keeps_its_axiom() -> None:
    owl = schema_to_owl(_shared_terms())
    assert list(owl.objects(SUPPLIES, RDFS.range)) == [URIRef(BASE + "Firm")]
    assert not list(owl.objects(SUPPLIES, SDO.rangeIncludes))


def test_a_shared_field_states_only_what_holds_for_every_vertex() -> None:
    owl = schema_to_owl(_shared_terms())
    assert not list(owl.objects(AMOUNT, RDFS.range))
    assert set(owl.objects(AMOUNT, SDO.rangeIncludes)) == {XSD.integer, XSD.string}
    assert (AMOUNT, RDF.type, OWL.FunctionalProperty) not in owl


def test_reimport_reads_the_classes_of_a_shared_term(tmp_path: pathlib.Path) -> None:
    ttl = tmp_path / "supply.ttl"
    schema_to_owl(_shared_terms()).serialize(str(ttl), format="turtle")
    back = RdfInferenceManager().infer_schema(ttl)[0].core_schema
    edges = {(e.source, e.relation, e.target) for e in back.edge_config.edges}
    assert edges == {("Plant", "supplies", "Firm"), ("Country", "supplies", "Firm")}
    assert all(
        "amount" in {p.name for p in v.properties} for v in back.vertex_config.vertices
    )
