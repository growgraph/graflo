"""Serialize GraphManifest instances to RDF."""

from __future__ import annotations

import json
from typing import Any

from rdflib import RDF, BNode, Graph, Literal, URIRef
from rdflib.namespace import XSD

from graflo.architecture.contract.bindings.core import AnyConnector
from graflo.architecture.contract.ingestion.aggregate import ResourceAggregate
from graflo.architecture.contract.ingestion.resource import step_produces_vertices
from graflo.architecture.contract.ingestion.steps import (
    ActorConfig,
    DescendActorConfig,
    EdgeActorConfig,
    TransformActorConfig,
    VertexActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.ingestion.transform import (
    DressConfig,
    KeySelectionConfig,
    ProtoTransform,
)
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import EdgeId
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import Property, Vertex
from graflo.rdf import namespace as ns
from graflo.rdf.utils import (
    actor_step_class,
    add_enum_individual,
    add_literal,
    join_uri,
    json_literal,
    load_ontology_graph,
)


class ManifestRdfSerializer:
    """Convert a :class:`GraphManifest` into RDF using the GraFlo meta-ontology."""

    def __init__(self, *, include_ontology: bool = True) -> None:
        self._include_ontology = include_ontology

    def to_graph(self, manifest: GraphManifest, base_uri: str) -> Graph:
        """Serialize manifest to an rdflib graph."""
        graph = Graph()
        graph.bind("gf", ns.GF)
        graph.bind("xsd", XSD)
        if self._include_ontology:
            graph += load_ontology_graph()

        manifest_uri = URIRef(base_uri.rstrip("/"))
        graph.add((manifest_uri, RDF.type, ns.GraphManifest))
        if manifest.maintained:
            add_literal(graph, manifest_uri, ns.maintained, True)
        vertex_uri_by_name: dict[str, URIRef] | None = None
        edge_uri_by_id: dict[EdgeId, URIRef] | None = None

        if manifest.graph_schema is not None:
            schema_uri = URIRef(join_uri(base_uri, "schema"))
            graph.add((manifest_uri, ns.hasSchema, schema_uri))
            self._emit_schema(graph, schema_uri, manifest.graph_schema)
            core_uri = URIRef(join_uri(str(schema_uri), "core"))
            vertex_uri_by_name = {
                vertex.name: URIRef(join_uri(str(core_uri), "vertex", vertex.name))
                for vertex in manifest.graph_schema.core_schema.vertex_config.vertices
            }
            edge_uri_by_id = {
                edge.edge_id: URIRef(
                    join_uri(str(core_uri), "edge", self._edge_key(edge))
                )
                for edge in manifest.graph_schema.core_schema.edge_config.edges
            }

        if manifest.ingestion_model is not None:
            ingestion_uri = URIRef(join_uri(base_uri, "ingestion"))
            graph.add((manifest_uri, ns.hasIngestionModel, ingestion_uri))
            self._emit_ingestion_model(
                graph,
                base_uri,
                ingestion_uri,
                manifest.ingestion_model,
                vertex_uri_by_name=vertex_uri_by_name,
                edge_uri_by_id=edge_uri_by_id,
            )

        if manifest.bindings is not None:
            bindings_uri = URIRef(join_uri(base_uri, "bindings"))
            graph.add((manifest_uri, ns.hasBindings, bindings_uri))
            self._emit_bindings(graph, base_uri, bindings_uri, manifest.bindings)

        return graph

    def to_turtle(self, manifest: GraphManifest, base_uri: str) -> str:
        """Serialize manifest to Turtle."""
        return self.to_graph(manifest, base_uri).serialize(format="turtle")

    def to_json_ld(self, manifest: GraphManifest, base_uri: str) -> str:
        """Serialize manifest to JSON-LD."""
        return self.to_graph(manifest, base_uri).serialize(format="json-ld")

    def _emit_schema(self, graph: Graph, schema_uri: URIRef, schema: Any) -> None:
        graph.add((schema_uri, RDF.type, ns.Schema))

        metadata_uri = URIRef(join_uri(str(schema_uri), "metadata"))
        graph.add((schema_uri, ns.hasMetadata, metadata_uri))
        graph.add((metadata_uri, RDF.type, ns.GraphMetadata))
        add_literal(graph, metadata_uri, ns.name, schema.metadata.name)
        add_literal(graph, metadata_uri, ns.version, schema.metadata.version)
        add_literal(graph, metadata_uri, ns.description, schema.metadata.description)
        self._emit_semantics(graph, metadata_uri, schema.metadata.semantics)
        self._emit_naming(graph, metadata_uri, schema.metadata.naming)
        if schema.metadata.base_iri:
            graph.add((metadata_uri, ns.baseIri, URIRef(schema.metadata.base_iri)))
        for prefix, iri in sorted(schema.metadata.namespaces.items()):
            binding = BNode()
            graph.add((metadata_uri, ns.hasNamespace, binding))
            graph.add((binding, RDF.type, ns.NamespaceBinding))
            add_literal(graph, binding, ns.namespacePrefix, prefix)
            graph.add((binding, ns.namespaceIri, URIRef(iri)))

        core_uri = URIRef(join_uri(str(schema_uri), "core"))
        graph.add((schema_uri, ns.hasCoreSchema, core_uri))
        graph.add((core_uri, RDF.type, ns.CoreSchema))

        vertex_config_uri = URIRef(join_uri(str(core_uri), "vertex-config"))
        graph.add((core_uri, ns.hasVertexConfig, vertex_config_uri))
        graph.add((vertex_config_uri, RDF.type, ns.VertexConfig))
        self._emit_vertex_config(
            graph, vertex_config_uri, schema.core_schema.vertex_config
        )

        edge_config_uri = URIRef(join_uri(str(core_uri), "edge-config"))
        graph.add((core_uri, ns.hasEdgeConfig, edge_config_uri))
        graph.add((edge_config_uri, RDF.type, ns.EdgeConfig))

        vertex_uri_by_name: dict[str, URIRef] = {}
        for index, vertex in enumerate(schema.core_schema.vertex_config.vertices):
            vertex_uri = URIRef(join_uri(str(core_uri), "vertex", vertex.name))
            vertex_uri_by_name[vertex.name] = vertex_uri
            graph.add((vertex_config_uri, ns.hasVertex, vertex_uri))
            add_literal(graph, vertex_uri, ns.artifactIndex, index)
            self._emit_vertex(graph, vertex_uri, vertex)
        # After every vertex has its node: a local superclass may be declared later.
        for vertex in schema.core_schema.vertex_config.vertices:
            for parent in vertex.subclass_of:
                target = (
                    vertex_uri_by_name[parent.vertex]
                    if parent.vertex is not None
                    else URIRef(str(parent.iri))
                )
                graph.add((vertex_uri_by_name[vertex.name], ns.subclassOf, target))

        edge_uri_by_id: dict[EdgeId, URIRef] = {}
        for index, edge in enumerate(schema.core_schema.edge_config.edges):
            edge_key = self._edge_key(edge)
            edge_uri = URIRef(join_uri(str(core_uri), "edge", edge_key))
            edge_uri_by_id[edge.edge_id] = edge_uri
            graph.add((edge_config_uri, ns.hasEdge, edge_uri))
            add_literal(graph, edge_uri, ns.artifactIndex, index)
            self._emit_edge(graph, edge_uri, edge, vertex_uri_by_name)
        # After every edge has its node, as for vertices.
        for edge in schema.core_schema.edge_config.edges:
            for parent in edge.subproperty_of:
                target = (
                    edge_uri_by_id[parent.edge.edge_id]
                    if parent.edge is not None
                    else URIRef(str(parent.iri))
                )
                graph.add((edge_uri_by_id[edge.edge_id], ns.subpropertyOf, target))
        # After every edge has its node too: a member names its via edge.
        for vertex in schema.core_schema.vertex_config.vertices:
            if vertex.member_of is None:
                continue
            member_uri = vertex_uri_by_name[vertex.name]
            root_uri = vertex_uri_by_name[vertex.member_of.type]
            via_uri = edge_uri_by_id[vertex.member_of.via.edge_id]
            graph.add((member_uri, ns.memberOf, root_uri))
            graph.add((member_uri, ns.memberVia, via_uri))

        for index, pair in enumerate(schema.core_schema.edge_config.inverses):
            inverse_uri = URIRef(
                join_uri(str(core_uri), "inverse", pair.relation, pair.inverse)
            )
            graph.add((edge_config_uri, ns.hasInverse, inverse_uri))
            graph.add((inverse_uri, RDF.type, ns.EdgeInverse))
            add_literal(graph, inverse_uri, ns.artifactIndex, index)
            add_literal(graph, inverse_uri, ns.relation, pair.relation)
            add_literal(graph, inverse_uri, ns.inverseRelation, pair.inverse)
        for name in schema.core_schema.edge_config.symmetric:
            add_literal(graph, edge_config_uri, ns.symmetricRelation, name)

        profile_uri = URIRef(join_uri(str(schema_uri), "db-profile"))
        graph.add((schema_uri, ns.hasDatabaseProfile, profile_uri))
        self._emit_database_profile(
            graph, profile_uri, schema.db_profile, edge_uri_by_id=edge_uri_by_id
        )

    def _emit_vertex_config(
        self,
        graph: Graph,
        vertex_config_uri: URIRef,
        vertex_config: Any,
    ) -> None:
        if vertex_config.force_types:
            graph.add(
                (
                    vertex_config_uri,
                    ns.forceTypes,
                    json_literal(vertex_config.force_types),
                )
            )
        add_literal(
            graph,
            vertex_config_uri,
            ns.identityFromAllProperties,
            vertex_config.identity_from_all_properties,
        )

    def _emit_vertex(self, graph: Graph, vertex_uri: URIRef, vertex: Vertex) -> None:
        graph.add((vertex_uri, RDF.type, ns.Vertex))
        add_literal(graph, vertex_uri, ns.name, vertex.name)
        add_literal(graph, vertex_uri, ns.description, vertex.description)
        self._emit_semantics(graph, vertex_uri, vertex.semantics)
        add_literal(graph, vertex_uri, ns.blank, vertex.blank)
        add_literal(graph, vertex_uri, ns.assigned, vertex.assigned)
        if vertex.derived:
            add_literal(graph, vertex_uri, ns.vertexDerived, True)

        self._emit_identity_names(graph, vertex_uri, ns.hasIdentity, vertex.identity)
        self._emit_identity_names(
            graph, vertex_uri, ns.hasHashIdentity, vertex.hash_identity_properties
        )

        if vertex.identity_funnel is not None:
            self._emit_identity_funnel(graph, vertex_uri, vertex.identity_funnel)

        for index, secondary in enumerate(vertex.secondary_identities):
            secondary_node = BNode()
            graph.add((vertex_uri, ns.hasSecondaryIdentity, secondary_node))
            graph.add((secondary_node, RDF.type, ns.SecondaryIdentity))
            add_literal(graph, secondary_node, ns.artifactIndex, index)
            add_literal(graph, secondary_node, ns.name, secondary.name)
            self._emit_identity_names(
                graph, secondary_node, ns.hasIdentity, secondary.properties
            )

        payload = {}
        if vertex.filters:
            payload["filters"] = [
                f.model_dump(mode="json", by_alias=True)
                if hasattr(f, "model_dump")
                else f
                for f in vertex.filters
            ]
        if payload:
            graph.add((vertex_uri, ns.vertexPayload, json_literal(payload)))

        for index, prop in enumerate(vertex.properties):
            self._emit_property(graph, vertex_uri, prop, index)

    def _emit_identity_funnel(
        self, graph: Graph, vertex_uri: URIRef, funnel: Any
    ) -> None:
        """Emit a funnel as an ordered chain of branch nodes.

        Branch order decides which key a document gets, so it must survive the
        round-trip: ``gf:artifactIndex`` carries it, exactly as it does for
        identity property chains.
        """
        funnel_node = BNode()
        graph.add((vertex_uri, ns.hasIdentityFunnel, funnel_node))
        graph.add((funnel_node, RDF.type, ns.IdentityFunnel))
        add_literal(graph, funnel_node, ns.funnelDigest, funnel.digest)
        add_literal(
            graph, funnel_node, ns.funnelIncludeBranchId, funnel.include_branch_id
        )
        for index, branch in enumerate(funnel.branches):
            branch_node = BNode()
            graph.add((funnel_node, ns.hasIdentityBranch, branch_node))
            graph.add((branch_node, RDF.type, ns.IdentityBranch))
            add_literal(graph, branch_node, ns.artifactIndex, index)
            add_literal(graph, branch_node, ns.branchId, branch.id)
            self._emit_identity_names(
                graph, branch_node, ns.hasIdentity, branch.properties
            )
            if branch.when_all_present is not None:
                self._emit_identity_names(
                    graph,
                    branch_node,
                    ns.hasBranchCondition,
                    branch.when_all_present,
                )

    def _emit_semantics(
        self,
        graph: Graph,
        subject: URIRef | BNode,
        semantics: Any,
    ) -> None:
        """Emit the optional semantic-grounding block for any element.

        One helper for all four attachment points (schema metadata, vertex, edge,
        prop) so the vocabulary cannot drift between them.
        """
        if semantics is None:
            return
        if semantics.iri:
            graph.add((subject, ns.semanticIri, URIRef(semantics.iri)))
        for iri in semantics.exact_match:
            graph.add((subject, ns.exactMatch, URIRef(iri)))
        for synonym in semantics.synonyms:
            add_literal(graph, subject, ns.altLabel, synonym)
        add_literal(graph, subject, ns.rdfsLabel, semantics.label)
        for iri in semantics.close_match:
            graph.add((subject, ns.closeMatch, URIRef(iri)))
        for iri in semantics.broader:
            graph.add((subject, ns.broader, URIRef(iri)))
        add_literal(graph, subject, ns.unit, getattr(semantics, "unit", None))

    def _emit_naming(
        self,
        graph: Graph,
        subject: URIRef | BNode,
        naming: Any,
    ) -> None:
        """Emit the optional declared naming convention.

        A node of its own rather than four predicates on the metadata: the
        convention is a single decision, and splitting it would let a consumer
        read a vertex style with no relation style and believe the schema
        declared one.
        """
        if naming is None:
            return
        naming_uri = URIRef(join_uri(str(subject), "naming"))
        graph.add((subject, ns.hasNamingConvention, naming_uri))
        graph.add((naming_uri, RDF.type, ns.NamingConvention))
        for predicate, value in (
            (ns.vertexCase, naming.vertex_case),
            (ns.relationCase, naming.relation_case),
            (ns.propertyCase, naming.property_case),
        ):
            add_enum_individual(
                graph, naming_uri, predicate, str(value), ns.NAME_CASE_INDIVIDUALS
            )
        graph.add(
            (
                naming_uri,
                ns.singularVertexNames,
                Literal(bool(naming.singular_vertex_names)),
            )
        )

    @staticmethod
    def _emit_identity_names(
        graph: Graph,
        owner: URIRef | BNode,
        predicate: URIRef,
        names: list[str],
    ) -> None:
        """Emit an ordered chain of ``gf:Identity`` nodes under ``predicate``.

        The index is what makes the chain ordered: identity lists are positional
        and RDF triples are not, so a reader without ``gf:artifactIndex`` can
        only recover the set, not the sequence.
        """
        for index, name in enumerate(names):
            identity_node = BNode()
            graph.add((owner, predicate, identity_node))
            graph.add((identity_node, RDF.type, ns.Identity))
            add_literal(graph, identity_node, ns.artifactIndex, index)
            add_literal(graph, identity_node, ns.identityName, name)

    def _emit_property(
        self,
        graph: Graph,
        owner_uri: URIRef,
        prop: Property | str,
        index: int,
    ) -> None:
        if isinstance(prop, str):
            prop_obj = Property(name=prop)
        else:
            prop_obj = prop
        prop_uri = URIRef(join_uri(str(owner_uri), "property", prop_obj.name))
        graph.add((owner_uri, ns.hasProperty, prop_uri))
        graph.add((prop_uri, RDF.type, ns.Property))
        add_literal(graph, prop_uri, ns.artifactIndex, index)
        add_literal(graph, prop_uri, ns.name, prop_obj.name)
        add_literal(graph, prop_uri, ns.description, prop_obj.description)
        self._emit_semantics(graph, prop_uri, prop_obj.semantics)
        if prop_obj.type is not None:
            add_enum_individual(
                graph,
                prop_uri,
                ns.propertyType,
                str(prop_obj.type),
                ns.ENUM_REGISTRIES["property_type"],
            )
        # A `LIST` carries its element type in a second slot; without it the
        # property round-trips to a list of nothing and fails its own validator.
        if prop_obj.item_type is not None:
            add_enum_individual(
                graph,
                prop_uri,
                ns.itemType,
                str(prop_obj.item_type),
                ns.ENUM_REGISTRIES["property_type"],
            )
        # Emitted only when not the default, as `directed` is.
        if prop_obj.reserved:
            add_literal(graph, prop_uri, ns.propertyReserved, True)
        if prop_obj.merge != "replace":
            add_literal(graph, prop_uri, ns.propertyMergeMode, prop_obj.merge)
        if prop_obj.strict:
            add_literal(graph, prop_uri, ns.propertyStrict, True)
        self._emit_match(graph, prop_uri, prop_obj)
        if prop_obj.derived is not None:
            add_literal(graph, prop_uri, ns.derivedSource, prop_obj.derived.source)
            add_literal(graph, prop_uri, ns.derivedForm, prop_obj.derived.form)

    def _emit_match(self, graph: Graph, prop_uri: URIRef, prop_obj: Property) -> None:
        """Emit a property's ``match`` as a node of its own, so an empty one survives."""
        match = prop_obj.match
        if match is None:
            return
        match_uri = URIRef(join_uri(str(prop_uri), "match"))
        graph.add((prop_uri, ns.propertyMatch, match_uri))
        graph.add((match_uri, RDF.type, ns.PropertyMatch))
        add_literal(graph, match_uri, ns.matchNormalizer, match.normalizer)
        if match.parts is not None:
            split = match.parts.split
            # One literal: separators keep their order, and "words" stays a mode.
            add_literal(
                graph,
                match_uri,
                ns.matchSplit,
                split if isinstance(split, str) else json.dumps(split),
            )
            add_literal(graph, match_uri, ns.matchOrder, match.parts.order)
            if match.parts.elide:
                add_literal(graph, match_uri, ns.matchElide, True)
        if match.exclusive is not None:
            add_literal(graph, match_uri, ns.matchExclusive, match.exclusive)

    def _emit_edge(
        self,
        graph: Graph,
        edge_uri: URIRef,
        edge: Edge,
        vertex_uri_by_name: dict[str, URIRef],
    ) -> None:
        graph.add((edge_uri, RDF.type, ns.Edge))
        add_literal(graph, edge_uri, ns.relation, edge.relation)
        add_literal(graph, edge_uri, ns.description, edge.description)
        self._emit_semantics(graph, edge_uri, edge.semantics)

        source_uri = vertex_uri_by_name.get(edge.source)
        target_uri = vertex_uri_by_name.get(edge.target)
        if source_uri is not None:
            graph.add((edge_uri, ns.edgeSource, source_uri))
        if target_uri is not None:
            graph.add((edge_uri, ns.edgeTarget, target_uri))

        # Emitted only when false: `directed` defaults to true, and the round-trip
        # is asserted on the model, so the common case stays out of the graph.
        #
        # Written twice on purpose. `gf:edgeDirected` is the contract term, but a
        # reader older than ontology 1.3.0 only knows `gf:edgePayload` and would
        # silently drop the flag — turning an undirected edge directed. The
        # duplicate is one triple on the rare branch; the alternative is data loss
        # in a direction the version bump cannot warn about.
        if not edge.directed:
            add_literal(graph, edge_uri, ns.edgeDirected, edge.directed)
            graph.add(
                (edge_uri, ns.edgePayload, json_literal({"directed": edge.directed}))
            )
        if edge.identities:
            graph.add((edge_uri, ns.edgeIdentities, json_literal(edge.identities)))
        # Emitted only when not the default, as `directed` is.
        if edge.merge != "union":
            add_literal(graph, edge_uri, ns.edgeMergeMode, edge.merge)
        if edge.exclusive:
            add_literal(graph, edge_uri, ns.edgeExclusive, edge.exclusive)
        if edge.type is not None:
            add_literal(graph, edge_uri, ns.edgeType, str(edge.type))
        if edge.by is not None:
            add_literal(graph, edge_uri, ns.edgeBy, edge.by)
        if edge.derived:
            add_literal(graph, edge_uri, ns.edgeDerived, True)

        for index, prop in enumerate(edge.properties):
            self._emit_property(graph, edge_uri, prop, index)

    def _emit_database_profile(
        self,
        graph: Graph,
        profile_uri: URIRef,
        profile: Any,
        *,
        edge_uri_by_id: dict[EdgeId, URIRef] | None = None,
    ) -> None:
        graph.add((profile_uri, RDF.type, ns.DatabaseProfile))
        add_enum_individual(
            graph,
            profile_uri,
            ns.dbFlavor,
            str(profile.db_flavor),
            ns.ENUM_REGISTRIES["db_type"],
        )
        add_literal(graph, profile_uri, ns.targetNamespace, profile.target_namespace)
        for relation in profile.native_inverses:
            add_literal(graph, profile_uri, ns.nativeInverseRelation, relation)
        self._emit_profile_indexes(
            graph, profile_uri, profile, edge_uri_by_id=edge_uri_by_id
        )

        payload = self._model_payload(
            profile, ns.MODEL_PAYLOAD_EXCLUDES["database_profile"]
        )
        if payload:
            graph.add((profile_uri, ns.profilePayload, json_literal(payload)))

    def _emit_profile_indexes(
        self,
        graph: Graph,
        profile_uri: URIRef,
        profile: Any,
        *,
        edge_uri_by_id: dict[EdgeId, URIRef] | None = None,
    ) -> None:
        for vertex_name, indexes in profile.vertex_indexes.items():
            for index_position, index in enumerate(indexes):
                index_uri = URIRef(
                    join_uri(
                        str(profile_uri),
                        "vertex-index",
                        vertex_name,
                        str(index_position),
                    )
                )
                graph.add((profile_uri, ns.hasVertexIndex, index_uri))
                self._emit_index(
                    graph,
                    index_uri,
                    index,
                    vertex_name=vertex_name,
                )

        for spec_position, edge_spec in enumerate(profile.edge_specs):
            spec_uri = URIRef(
                join_uri(str(profile_uri), "edge-spec", str(spec_position))
            )
            graph.add((profile_uri, ns.hasEdgeSpec, spec_uri))
            graph.add((spec_uri, RDF.type, ns.EdgePhysicalSpec))
            add_literal(graph, spec_uri, ns.specSource, edge_spec.source)
            add_literal(graph, spec_uri, ns.specTarget, edge_spec.target)
            add_literal(graph, spec_uri, ns.specRelation, edge_spec.relation)
            add_literal(graph, spec_uri, ns.specPurpose, edge_spec.purpose)
            add_literal(graph, spec_uri, ns.specRelationName, edge_spec.relation_name)
            add_literal(graph, spec_uri, ns.specIndexesMode, edge_spec.indexes_mode)
            if edge_uri_by_id is not None:
                edge_uri = edge_uri_by_id.get(
                    (edge_spec.source, edge_spec.target, edge_spec.relation)
                )
                if edge_uri is not None:
                    graph.add((spec_uri, ns.refinesEdge, edge_uri))

            for index_position, index in enumerate(edge_spec.indexes):
                index_uri = URIRef(
                    join_uri(str(spec_uri), "index", str(index_position))
                )
                graph.add((spec_uri, ns.hasIndex, index_uri))
                self._emit_index(graph, index_uri, index)

    def _emit_index(
        self,
        graph: Graph,
        index_uri: URIRef,
        index: Any,
        *,
        vertex_name: str | None = None,
    ) -> None:
        graph.add((index_uri, RDF.type, ns.Index))
        add_literal(graph, index_uri, ns.profileVertexName, vertex_name)
        add_literal(graph, index_uri, ns.indexName, index.name)
        add_literal(graph, index_uri, ns.indexUnique, index.unique)
        index_type = getattr(index.type, "value", str(index.type))
        add_literal(graph, index_uri, ns.indexType, index_type)
        add_literal(graph, index_uri, ns.indexDeduplicate, index.deduplicate)
        add_literal(graph, index_uri, ns.indexSparse, index.sparse)
        add_literal(
            graph,
            index_uri,
            ns.indexExcludeEdgeEndpoints,
            index.exclude_edge_endpoints,
        )
        for prop in index.properties:
            add_literal(graph, index_uri, ns.indexProperty, prop)

    def _emit_ingestion_model(
        self,
        graph: Graph,
        base_uri: str,
        ingestion_uri: URIRef,
        ingestion_model: Any,
        *,
        vertex_uri_by_name: dict[str, URIRef] | None = None,
        edge_uri_by_id: dict[EdgeId, URIRef] | None = None,
    ) -> None:
        graph.add((ingestion_uri, RDF.type, ns.IngestionModel))

        transform_uri_by_name: dict[str, URIRef] = {}
        for index, transform in enumerate(ingestion_model.transforms):
            transform_uri = URIRef(
                join_uri(
                    base_uri, "ingestion", "transform", transform.name or "unnamed"
                )
            )
            if transform.name:
                transform_uri_by_name[transform.name] = transform_uri
            graph.add((ingestion_uri, ns.hasTransform, transform_uri))
            add_literal(graph, transform_uri, ns.artifactIndex, index)
            self._emit_proto_transform(graph, transform_uri, transform)

        for index, resource in enumerate(ingestion_model.resources):
            resource_uri = URIRef(
                join_uri(base_uri, "ingestion", "resource", resource.name)
            )
            graph.add((ingestion_uri, ns.hasResource, resource_uri))
            add_literal(graph, resource_uri, ns.artifactIndex, index)
            self._emit_resource(
                graph,
                resource_uri,
                resource,
                transform_uri_by_name=transform_uri_by_name,
                vertex_uri_by_name=vertex_uri_by_name,
                edge_uri_by_id=edge_uri_by_id,
            )

        for index, writer in enumerate(ingestion_model.container_writers):
            writer_uri = URIRef(
                join_uri(base_uri, "ingestion", "container-writer", writer.name)
            )
            graph.add((ingestion_uri, ns.hasContainerWriter, writer_uri))
            graph.add((writer_uri, RDF.type, ns.ContainerWriter))
            add_literal(graph, writer_uri, ns.artifactIndex, index)
            add_literal(graph, writer_uri, ns.name, writer.name)
            payload = self._model_payload(writer.aggregate, set())
            graph.add((writer_uri, ns.aggregatePayload, json_literal(payload)))
            if vertex_uri_by_name is not None and edge_uri_by_id is not None:
                self._emit_aggregate_index(
                    graph,
                    writer_uri,
                    writer.aggregate,
                    vertex_uri_by_name=vertex_uri_by_name,
                    edge_uri_by_id=edge_uri_by_id,
                )

    def _emit_proto_transform(
        self,
        graph: Graph,
        transform_uri: URIRef,
        transform: ProtoTransform,
    ) -> None:
        graph.add((transform_uri, RDF.type, ns.ProtoTransform))
        add_literal(graph, transform_uri, ns.name, transform.name)
        add_literal(graph, transform_uri, ns.transformFunction, transform.function)

        for item in transform.input:
            add_literal(graph, transform_uri, ns.transformInput, item)
        for item in transform.output:
            add_literal(graph, transform_uri, ns.transformOutput, item)

        extra_payload: dict[str, Any] = {}
        if transform.params:
            extra_payload["params"] = transform.params
        if transform.input_groups:
            extra_payload["input_groups"] = [
                list(group) for group in transform.input_groups
            ]
        if transform.output_groups:
            extra_payload["output_groups"] = [
                list(group) for group in transform.output_groups
            ]
        if extra_payload:
            graph.add((transform_uri, ns.transformParams, json_literal(extra_payload)))

        add_enum_individual(
            graph,
            transform_uri,
            ns.transformTarget,
            transform.target,
            ns.ENUM_REGISTRIES["transform_target"],
        )

        if transform.dress is not None:
            dress_uri = BNode()
            graph.add((transform_uri, ns.hasDress, dress_uri))
            self._emit_dress_config(graph, dress_uri, transform.dress)

        if transform.keys.mode != "all" or transform.keys.names:
            keys_uri = BNode()
            graph.add((transform_uri, ns.hasKeySelection, keys_uri))
            self._emit_key_selection(graph, keys_uri, transform.keys)

    def _emit_dress_config(
        self, graph: Graph, dress_uri: BNode, dress: DressConfig
    ) -> None:
        graph.add((dress_uri, RDF.type, ns.DressConfig))
        add_literal(graph, dress_uri, ns.dressKey, dress.key)
        add_literal(graph, dress_uri, ns.dressValue, dress.value)

    def _emit_key_selection(
        self,
        graph: Graph,
        keys_uri: BNode,
        keys: KeySelectionConfig,
    ) -> None:
        graph.add((keys_uri, RDF.type, ns.KeySelectionConfig))
        add_enum_individual(
            graph,
            keys_uri,
            ns.keySelectionMode,
            keys.mode,
            ns.ENUM_REGISTRIES["key_selection_mode"],
        )
        for key_name in keys.names:
            add_literal(graph, keys_uri, ns.keySelectionName, key_name)

    def _emit_resource(
        self,
        graph: Graph,
        resource_uri: URIRef,
        resource: Any,
        *,
        transform_uri_by_name: dict[str, URIRef] | None = None,
        vertex_uri_by_name: dict[str, URIRef] | None = None,
        edge_uri_by_id: dict[EdgeId, URIRef] | None = None,
    ) -> None:
        graph.add((resource_uri, RDF.type, ns.Resource))
        add_literal(graph, resource_uri, ns.name, resource.name)

        payload = self._model_payload(resource, ns.MODEL_PAYLOAD_EXCLUDES["resource"])
        if payload:
            graph.add((resource_uri, ns.resourcePayload, json_literal(payload)))

        for index, step in enumerate(resource.pipeline):
            step_node = self._emit_actor_step(
                graph,
                step,
                index=index,
                transform_uri_by_name=transform_uri_by_name,
                vertex_uri_by_name=vertex_uri_by_name,
                edge_uri_by_id=edge_uri_by_id,
            )
            graph.add((resource_uri, ns.hasActor, step_node))

        if (
            resource.aggregate is not None
            and vertex_uri_by_name is not None
            and edge_uri_by_id is not None
        ):
            self._emit_aggregate_index(
                graph,
                resource_uri,
                resource.aggregate,
                vertex_uri_by_name=vertex_uri_by_name,
                edge_uri_by_id=edge_uri_by_id,
            )

        for spec in resource.infer_edge_only:
            spec_uri = BNode()
            graph.add((resource_uri, ns.hasEdgeInferOnly, spec_uri))
            self._emit_edge_infer_spec(graph, spec_uri, spec)
        for spec in resource.infer_edge_except:
            spec_uri = BNode()
            graph.add((resource_uri, ns.hasEdgeInferExcept, spec_uri))
            self._emit_edge_infer_spec(graph, spec_uri, spec)

    @staticmethod
    def _emit_aggregate_index(
        graph: Graph,
        resource_uri: URIRef,
        block: ResourceAggregate,
        *,
        vertex_uri_by_name: dict[str, URIRef],
        edge_uri_by_id: dict[EdgeId, URIRef],
    ) -> None:
        """Link a writer to the types and properties its aggregate block names.

        An index for queries, never read back: the block travels in
        ``gf:resourcePayload`` or ``gf:aggregatePayload``. A validated
        manifest's block names declared types and properties only, so every
        link has its node.
        """
        for root in block.vertex_roots:
            vertex_uri = vertex_uri_by_name[root.type]
            graph.add((resource_uri, ns.aggregateRoot, vertex_uri))
            for prop in root.properties:
                prop_uri = URIRef(join_uri(str(vertex_uri), "property", prop))
                graph.add((resource_uri, ns.aggregateProperty, prop_uri))
        for edge_root in block.edge_roots:
            graph.add(
                (resource_uri, ns.aggregateRoot, edge_uri_by_id[edge_root.edge_id])
            )
        for entry in block.edges:
            graph.add((resource_uri, ns.aggregateEdge, edge_uri_by_id[entry.edge_id]))

    def _emit_edge_infer_spec(self, graph: Graph, spec_uri: BNode, spec: Any) -> None:
        graph.add((spec_uri, RDF.type, ns.EdgeInferSpec))
        graph.add(
            (
                spec_uri,
                ns.stepPayload,
                json_literal(
                    {
                        "source": spec.source,
                        "target": spec.target,
                        "relation": spec.relation,
                    }
                ),
            )
        )

    def _emit_actor_step(
        self,
        graph: Graph,
        step: ActorConfig,
        *,
        index: int,
        transform_uri_by_name: dict[str, URIRef] | None = None,
        vertex_uri_by_name: dict[str, URIRef] | None = None,
        edge_uri_by_id: dict[EdgeId, URIRef] | None = None,
    ) -> BNode:
        step_node = BNode()
        step_type = step.type
        graph.add((step_node, RDF.type, URIRef(str(actor_step_class(step_type)))))
        graph.add((step_node, RDF.type, ns.Actor))
        add_literal(graph, step_node, ns.actorType, step_type)
        add_literal(graph, step_node, ns.stepIndex, index)
        # A descend's children are actors of their own, linked by hasActor.
        payload = {
            "type": step_type,
            **step.to_minimal_canonical_dict(exclude={"pipeline"}),
        }
        graph.add((step_node, ns.stepPayload, json_literal(payload)))
        if (
            isinstance(step, VertexActorConfig)
            and vertex_uri_by_name is not None
            and step.vertex in vertex_uri_by_name
        ):
            graph.add((step_node, ns.targetsVertex, vertex_uri_by_name[step.vertex]))
        if isinstance(step, VertexRouterActorConfig) and vertex_uri_by_name is not None:
            # The classes the router names: its reach when that is bounded, its
            # table's targets when it routes any class.
            for mapped in sorted(step_produces_vertices(step)):
                if mapped in vertex_uri_by_name:
                    graph.add((step_node, ns.targetsVertex, vertex_uri_by_name[mapped]))
        if isinstance(step, EdgeActorConfig) and edge_uri_by_id is not None:
            for intent in step.intents():
                if intent.source is None or intent.target is None:
                    continue
                edge_uri = edge_uri_by_id.get(
                    (intent.source, intent.target, intent.relation)
                )
                if edge_uri is not None:
                    graph.add((step_node, ns.targetsEdge, edge_uri))
        if (
            isinstance(step, TransformActorConfig)
            and step.call is not None
            and step.call.use is not None
            and transform_uri_by_name is not None
        ):
            transform_uri = transform_uri_by_name.get(step.call.use)
            if transform_uri is not None:
                graph.add((step_node, ns.executesTransform, transform_uri))
        if isinstance(step, DescendActorConfig):
            for nested_index, nested_step in enumerate(step.pipeline):
                nested_node = self._emit_actor_step(
                    graph,
                    nested_step,
                    index=nested_index,
                    transform_uri_by_name=transform_uri_by_name,
                    vertex_uri_by_name=vertex_uri_by_name,
                    edge_uri_by_id=edge_uri_by_id,
                )
                graph.add((step_node, ns.hasActor, nested_node))
        return step_node

    def _emit_bindings(
        self,
        graph: Graph,
        base_uri: str,
        bindings_uri: URIRef,
        bindings: Any,
    ) -> None:
        graph.add((bindings_uri, RDF.type, ns.Bindings))

        for index, connector in enumerate(bindings.connectors):
            connector_hash = connector.hash or connector.__class__.__name__
            connector_uri = URIRef(
                join_uri(base_uri, "bindings", "connector", connector_hash)
            )
            graph.add((bindings_uri, ns.hasConnector, connector_uri))
            add_literal(graph, connector_uri, ns.artifactIndex, index)
            self._emit_connector(graph, connector_uri, connector)

        for mapping in bindings.resource_connector:
            binding_uri = BNode()
            graph.add((bindings_uri, ns.bindsResourceToConnector, binding_uri))
            graph.add((binding_uri, RDF.type, ns.ResourceConnectorBinding))
            resource = (
                mapping.resource
                if hasattr(mapping, "resource")
                else mapping["resource"]
            )
            connector = (
                mapping.connector
                if hasattr(mapping, "connector")
                else mapping["connector"]
            )
            add_literal(graph, binding_uri, ns.resourceName, resource)
            add_literal(graph, binding_uri, ns.connectorName, connector)

        for mapping in bindings.connector_connection:
            binding_uri = BNode()
            graph.add((bindings_uri, ns.bindsConnectorToConnProxy, binding_uri))
            graph.add((binding_uri, RDF.type, ns.ConnectorConnectionBinding))
            connector = (
                mapping.connector
                if hasattr(mapping, "connector")
                else mapping["connector"]
            )
            proxy = (
                mapping.conn_proxy
                if hasattr(mapping, "conn_proxy")
                else mapping["conn_proxy"]
            )
            add_literal(graph, binding_uri, ns.connectorName, connector)
            add_literal(graph, binding_uri, ns.connProxy, proxy)

    def _emit_connector(
        self,
        graph: Graph,
        connector_uri: URIRef,
        connector: AnyConnector,
    ) -> None:
        connector_class = ns.CONNECTOR_CLASSES[type(connector).__name__]
        graph.add((connector_uri, RDF.type, URIRef(str(connector_class))))
        graph.add((connector_uri, RDF.type, ns.BoundConnector))
        add_literal(graph, connector_uri, ns.name, connector.name)
        add_literal(graph, connector_uri, ns.resourceName, connector.resource_name)
        add_enum_individual(
            graph,
            connector_uri,
            ns.boundSourceKind,
            connector.bound_source_kind().value,
            ns.ENUM_REGISTRIES["bound_source_kind"],
        )

        payload = self._model_payload(connector, ns.MODEL_PAYLOAD_EXCLUDES["connector"])
        if payload:
            graph.add((connector_uri, ns.connectorPayload, json_literal(payload)))

    @staticmethod
    def _model_payload(model: Any, exclude_fields: set[str]) -> dict[str, Any]:
        payload = model.model_dump(
            mode="json",
            by_alias=True,
            exclude=exclude_fields,
            exclude_none=True,
            exclude_defaults=True,
        )
        return payload if isinstance(payload, dict) else {}

    @staticmethod
    def _edge_key(edge: Edge) -> str:
        relation = edge.relation or "relates"
        return f"{edge.source}_{relation}_{edge.target}"
