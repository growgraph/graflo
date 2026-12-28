"""A schema as a domain ontology: OWL 2 RL TBox and SHACL shapes.

Unlike :mod:`graflo.rdf.serializer`, which describes the manifest itself in the
``gf:`` meta-ontology, these functions describe the *domain* a schema models,
so an RDF tool can read it without graflo:

========================================  =====================================
Schema                                    OWL
========================================  =====================================
vertex                                    ``owl:Class``
``subclass_of``                           ``rdfs:subClassOf``
property                                  ``owl:DatatypeProperty``, its vertex as domain,
                                          XSD range (a ``DATE``: the union of
                                          ``xsd:date``, ``xsd:gYearMonth``,
                                          ``xsd:gYear``); ``owl:FunctionalProperty``
                                          unless a ``LIST``
``identity``, ``secondary_identities``    ``owl:hasKey``, one axiom each
edge                                      ``owl:ObjectProperty``, domain x range
``subproperty_of``                        ``rdfs:subPropertyOf``
``edge_config.inverses`` / ``symmetric``  ``owl:inverseOf`` / ``owl:SymmetricProperty``
``semantics``                             ``rdfs:label``, ``skos:*``
========================================  =====================================

Vertices or edges grounded in one ``semantics.iri`` share a term. Where they differ in
a domain or range, that side is stated with ``schema:domainIncludes`` or
``schema:rangeIncludes``: several ``rdfs:domain`` axioms would hold together and put
every subject in all the classes, and OWL 2 RL has no union there. The SHACL shapes
state which source goes with which target.

Edge facts OWL has no construct for (properties, identities, undirected,
indirect) travel as the ``gf:edgeExtension`` annotation, and every exported term
carries its manifest name as ``gf:elementName``.

:func:`schema_to_shacl` emits the shapes a user's instance data must satisfy:
one ``sh:NodeShape`` per class, a property shape per property (identity properties
exactly once) and per edge. Keys are therefore stated twice, as ``owl:hasKey``
and as SHACL cardinalities, because ``owl:hasKey`` neither requires a value nor
enforces uniqueness on its own.

IRIs come from :mod:`graflo.rdf.iri`.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from rdflib import RDF, RDFS, BNode, Graph, Literal, Node, URIRef
from rdflib.collection import Collection
from rdflib.namespace import OWL, SDO, SH, XSD
from suthing import slugify

from graflo.architecture.graph_types.enums import EdgeType
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.semantics import Semantics
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    property_type_value,
)
from graflo.rdf import namespace as ns
from graflo.rdf.iri import _Minter
from graflo.rdf.utils import json_literal

#: The XSD datatype each scalar property type is exported as.
XSD_BY_PROPERTY_TYPE: dict[str, URIRef] = {
    PropertyType.INT.value: XSD.integer,
    PropertyType.UINT.value: XSD.nonNegativeInteger,
    PropertyType.FLOAT.value: XSD.float,
    PropertyType.DOUBLE.value: XSD.double,
    PropertyType.BOOL.value: XSD.boolean,
    PropertyType.STRING.value: XSD.string,
    PropertyType.DATETIME.value: XSD.dateTime,
    PropertyType.UUID.value: XSD.string,
}


#: The XSD datatypes a ``DATE`` value takes, one per precision.
DATE_DATATYPES: tuple[URIRef, ...] = (XSD.date, XSD.gYearMonth, XSD.gYear)


def _datatypes(prop: Property) -> tuple[URIRef, ...]:
    """The XSD datatypes *prop*'s values take; empty when it is untyped."""
    type_value = property_type_value(prop.type)
    if type_value == PropertyType.LIST.value:
        type_value = property_type_value(prop.item_type)
    if type_value is None:
        return ()
    if type_value == PropertyType.DATE.value:
        return DATE_DATATYPES
    return (XSD_BY_PROPERTY_TYPE[type_value],)


def _range(graph: Graph, datatypes: tuple[URIRef, ...]) -> URIRef | BNode:
    """One datatype, or an ``rdfs:Datatype`` that is the union of several."""
    if len(datatypes) == 1:
        return datatypes[0]
    union, members = BNode(), BNode()
    Collection(graph, members, list[Node](datatypes))
    graph.add((union, RDF.type, RDFS.Datatype))
    graph.add((union, OWL.unionOf, members))
    return union


def _state_side(
    graph: Graph,
    terms: Mapping[URIRef, Iterable[URIRef]],
    axiom: URIRef,
    includes: URIRef,
) -> None:
    """State each term's classes: as *axiom* when there is one, else as *includes*."""
    for term, classes in terms.items():
        distinct = set(classes)
        predicate = axiom if len(distinct) == 1 else includes
        for cls in distinct:
            graph.add((term, predicate, cls))


def _state_fields(graph: Graph, fields: Mapping[URIRef, list[Property]]) -> None:
    """State the range and functionality that hold for every field sharing a term."""
    for term, props in fields.items():
        ranges = {_datatypes(prop) for prop in props}
        if len(ranges) == 1:
            [datatypes] = ranges
            if datatypes:
                graph.add((term, RDFS.range, _range(graph, datatypes)))
        else:
            for datatype in {d for datatypes in ranges for d in datatypes}:
                graph.add((term, SDO.rangeIncludes, datatype))
        if not any(_is_list(prop) for prop in props):
            graph.add((term, RDF.type, OWL.FunctionalProperty))


def _is_list(prop: Property) -> bool:
    return property_type_value(prop.type) == PropertyType.LIST.value


def _new_graph(schema: Schema) -> Graph:
    graph = Graph()
    graph.bind("owl", OWL)
    graph.bind("skos", ns.SKOS)
    graph.bind("gf", ns.GF)
    for prefix, iri in sorted(schema.metadata.namespaces.items()):
        graph.bind(prefix, iri)
    return graph


def _add_semantics(graph: Graph, subject: URIRef, semantics: Semantics | None) -> None:
    if semantics is None:
        return
    if semantics.label:
        graph.add((subject, RDFS.label, Literal(semantics.label)))
    for synonym in semantics.synonyms:
        graph.add((subject, ns.altLabel, Literal(synonym)))
    for iri in semantics.exact_match:
        graph.add((subject, ns.exactMatch, URIRef(iri)))
    for iri in semantics.close_match:
        graph.add((subject, ns.closeMatch, URIRef(iri)))
    for iri in semantics.broader:
        graph.add((subject, ns.broader, URIRef(iri)))


def _add_term(
    graph: Graph,
    subject: URIRef,
    kind: URIRef,
    name: str,
    description: str | None,
    semantics: Semantics | None,
) -> None:
    graph.add((subject, RDF.type, kind))
    graph.add((subject, ns.elementName, Literal(name)))
    if semantics is None or not semantics.label:
        graph.add((subject, RDFS.label, Literal(name)))
    if description:
        graph.add((subject, RDFS.comment, Literal(description)))
    _add_semantics(graph, subject, semantics)


def _edge_extension(edge: Edge) -> dict[str, object]:
    extension: dict[str, object] = {}
    if edge.properties:
        extension["properties"] = [
            prop.model_dump(mode="json", exclude_defaults=True)
            for prop in edge.properties
        ]
    if edge.identities:
        extension["identities"] = edge.identities
    if not edge.directed:
        extension["directed"] = False
    if edge.type == EdgeType.INDIRECT:
        extension["type"] = EdgeType.INDIRECT.value
        extension["by"] = edge.by
    return extension


def _add_key(graph: Graph, cls: URIRef, label: str, properties: list[URIRef]) -> None:
    # Cells get ids derived from the key, so a serialization is reproducible:
    # random blank-node ids reorder a class's keys between runs.
    cells = [BNode(f"key_{label}_{index}") for index in range(len(properties))]
    graph.add((cls, OWL.hasKey, cells[0]))
    for index, (cell, prop) in enumerate(zip(cells, properties)):
        graph.add((cell, RDF.first, prop))
        rest = cells[index + 1] if index + 1 < len(cells) else RDF.nil
        graph.add((cell, RDF.rest, rest))


def schema_to_owl(schema: Schema, base_iri: str | None = None) -> Graph:
    """The domain ontology *schema* declares, as an OWL 2 RL TBox.

    Args:
        schema: An initialised schema.
        base_iri: Overrides ``schema.metadata.base_iri`` for minted IRIs.

    Returns:
        A new graph; serialize it with ``graph.serialize(format="turtle")``.
    """
    mint = _Minter(schema, base_iri)
    graph = _new_graph(schema)
    ontology = URIRef(mint.ontology)
    graph.add((ontology, RDF.type, OWL.Ontology))
    if schema.metadata.version:
        graph.add((ontology, OWL.versionInfo, Literal(schema.metadata.version)))
    if schema.metadata.description:
        graph.add((ontology, RDFS.comment, Literal(schema.metadata.description)))

    domains: dict[URIRef, list[URIRef]] = {}
    ranges: dict[URIRef, list[URIRef]] = {}
    fields: dict[URIRef, list[Property]] = {}

    vertices = schema.core_schema.vertex_config.vertices
    for vertex in vertices:
        cls = URIRef(mint.vertex(vertex))
        _add_term(
            graph, cls, OWL.Class, vertex.name, vertex.description, vertex.semantics
        )
        for parent in vertex.subclass_of:
            target = (
                mint.vertex_by_name(parent.vertex)
                if parent.vertex is not None
                else parent.iri
            )
            graph.add((cls, RDFS.subClassOf, URIRef(str(target))))

        prop_iris: dict[str, URIRef] = {}
        for prop in vertex.properties:
            prop_iri = URIRef(mint.vertex_property(vertex.name, prop))
            prop_iris[prop.name] = prop_iri
            _add_term(
                graph,
                prop_iri,
                OWL.DatatypeProperty,
                prop.name,
                prop.description,
                prop.semantics,
            )
            domains.setdefault(prop_iri, []).append(cls)
            fields.setdefault(prop_iri, []).append(prop)

        keys = [vertex.identity] + [s.properties for s in vertex.secondary_identities]
        for number, key in enumerate(keys):
            if key and all(name in prop_iris for name in key):
                label = f"{slugify(vertex.name, fallback='vertex')}_{number}"
                _add_key(graph, cls, label, [prop_iris[name] for name in key])

    edge_config = schema.core_schema.edge_config
    for edge in edge_config.edges:
        prop = URIRef(mint.edge(edge))
        _add_term(
            graph,
            prop,
            OWL.ObjectProperty,
            edge.relation or f"{edge.source}_{edge.target}",
            edge.description,
            edge.semantics,
        )
        domains.setdefault(prop, []).append(URIRef(mint.vertex_by_name(edge.source)))
        ranges.setdefault(prop, []).append(URIRef(mint.vertex_by_name(edge.target)))
        if mint.is_shared(edge) and (
            edge.semantics is None or edge.semantics.iri is None
        ):
            parent = URIRef(mint.relation(edge.relation or ""))
            graph.add((parent, RDF.type, OWL.ObjectProperty))
            graph.add((parent, ns.elementName, Literal(edge.relation or "")))
            graph.add((prop, RDFS.subPropertyOf, parent))
        for parent_ref in edge.subproperty_of:
            if parent_ref.edge is not None:
                parent_edge = edge_config.edge_for(parent_ref.edge.edge_id)
                target = mint.edge(parent_edge)
            else:
                target = str(parent_ref.iri)
            graph.add((prop, RDFS.subPropertyOf, URIRef(target)))
        extension = _edge_extension(edge)
        if extension:
            graph.add((prop, ns.edgeExtension, json_literal(extension)))

    _state_side(graph, domains, RDFS.domain, SDO.domainIncludes)
    _state_side(graph, ranges, RDFS.range, SDO.rangeIncludes)
    _state_fields(graph, fields)

    for pair in edge_config.inverses:
        graph.add(
            (
                URIRef(mint.relation(pair.relation)),
                OWL.inverseOf,
                URIRef(mint.relation(pair.inverse)),
            )
        )
    for relation in edge_config.symmetric:
        graph.add((URIRef(mint.relation(relation)), RDF.type, OWL.SymmetricProperty))
    return graph


def schema_to_shacl(schema: Schema, base_iri: str | None = None) -> Graph:
    """SHACL shapes for instance data of *schema* (SHACL-D).

    Args:
        schema: An initialised schema.
        base_iri: Overrides ``schema.metadata.base_iri`` for minted IRIs.

    Returns:
        A new graph of ``sh:NodeShape`` resources, one per vertex type.
    """
    mint = _Minter(schema, base_iri)
    graph = _new_graph(schema)
    graph.bind("sh", SH)
    edges_by_source: dict[str, list[Edge]] = {}
    for edge in schema.core_schema.edge_config.edges:
        edges_by_source.setdefault(edge.source, []).append(edge)

    for vertex in schema.core_schema.vertex_config.vertices:
        cls = URIRef(mint.vertex(vertex))
        shape = URIRef(f"{mint.base}{vertex.name}Shape")
        graph.add((shape, RDF.type, SH.NodeShape))
        graph.add((shape, SH.targetClass, cls))
        graph.add((shape, ns.elementName, Literal(vertex.name)))
        identity = set(vertex.identity)
        for prop in vertex.properties:
            prop_shape = URIRef(f"{shape}_{prop.name}")
            graph.add((shape, SH.property, prop_shape))
            graph.add(
                (prop_shape, SH.path, URIRef(mint.vertex_property(vertex.name, prop)))
            )
            datatypes = _datatypes(prop)
            if len(datatypes) == 1:
                graph.add((prop_shape, SH.datatype, datatypes[0]))
            elif datatypes:
                alternatives: list[Node] = []
                for datatype in datatypes:
                    alternative = BNode()
                    graph.add((alternative, SH.datatype, datatype))
                    alternatives.append(alternative)
                members = BNode()
                Collection(graph, members, alternatives)
                graph.add((prop_shape, SH["or"], members))
            if prop.name in identity:
                graph.add((prop_shape, SH.minCount, Literal(1)))
            if prop.name in identity or not _is_list(prop):
                graph.add((prop_shape, SH.maxCount, Literal(1)))
        for edge in edges_by_source.get(vertex.name, []):
            relation = edge.relation or f"{edge.source}_{edge.target}"
            prop_shape = URIRef(f"{shape}_{relation}_{edge.target}")
            graph.add((shape, SH.property, prop_shape))
            graph.add((prop_shape, SH.path, URIRef(mint.edge(edge))))
            graph.add(
                (prop_shape, SH["class"], URIRef(mint.vertex_by_name(edge.target)))
            )
    return graph
