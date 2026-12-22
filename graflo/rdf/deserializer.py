"""Deserialize RDF graphs into GraphManifest instances."""

from __future__ import annotations

import json
from typing import Any

from rdflib import BNode, Graph, Literal, URIRef
from rdflib.namespace import RDF

from graflo.architecture.contract.manifest import GraphManifest
from graflo.rdf import namespace as ns
from graflo.rdf.utils import parse_json_literal, reverse_enum

_XSD_BOOLEAN = {"true": True, "1": True, "false": False, "0": False}


def _xsd_boolean(lexical: str) -> bool:
    """The value of an ``xsd:boolean`` literal; any other lexical form is refused."""
    value = _XSD_BOOLEAN.get(lexical.strip())
    if value is None:
        raise ValueError(f"{lexical!r} is not an xsd:boolean (true, false, 1 or 0)")
    return value


class ManifestRdfDeserializer:
    """Reconstruct a :class:`GraphManifest` from RDF using the GraFlo meta-ontology."""

    def from_turtle(self, ttl: str, manifest_uri: str) -> GraphManifest:
        """Load Turtle and deserialize."""
        graph = Graph()
        graph.parse(data=ttl, format="turtle")
        return self.from_graph(graph, manifest_uri)

    def from_graph(self, graph: Graph, manifest_uri: str) -> GraphManifest:
        """Deserialize manifest from an rdflib graph."""
        manifest_ref = URIRef(manifest_uri.rstrip("/"))
        payload: dict[str, Any] = {}

        schema_uri = self._object(graph, manifest_ref, ns.hasSchema)
        if schema_uri is not None:
            payload["schema"] = self._parse_schema(graph, schema_uri)

        ingestion_uri = self._object(graph, manifest_ref, ns.hasIngestionModel)
        if ingestion_uri is not None:
            payload["ingestion_model"] = self._parse_ingestion_model(
                graph, ingestion_uri
            )

        bindings_uri = self._object(graph, manifest_ref, ns.hasBindings)
        if bindings_uri is not None:
            payload["bindings"] = self._parse_bindings(graph, bindings_uri)

        maintained = self._literal(graph, manifest_ref, ns.maintained)
        if maintained is not None:
            payload["maintained"] = _xsd_boolean(maintained)

        return GraphManifest.from_dict(payload)

    def _parse_schema(self, graph: Graph, schema_uri: URIRef | BNode) -> dict[str, Any]:
        metadata_uri = self._object(graph, schema_uri, ns.hasMetadata)
        core_uri = self._object(graph, schema_uri, ns.hasCoreSchema)
        profile_uri = self._object(graph, schema_uri, ns.hasDatabaseProfile)

        schema: dict[str, Any] = {}
        if metadata_uri is not None:
            schema["metadata"] = {
                "name": self._literal(graph, metadata_uri, ns.name),
                "version": self._literal(graph, metadata_uri, ns.version),
                "description": self._literal(graph, metadata_uri, ns.description),
            }
            metadata: dict[str, Any] = {
                key: value
                for key, value in schema["metadata"].items()
                if value is not None
            }
            metadata_semantics = self._read_semantics(graph, metadata_uri)
            if metadata_semantics is not None:
                metadata["semantics"] = metadata_semantics
            metadata_naming = self._read_naming(graph, metadata_uri)
            if metadata_naming is not None:
                metadata["naming"] = metadata_naming
            base_iri = self._object(graph, metadata_uri, ns.baseIri)
            if isinstance(base_iri, URIRef):
                metadata["base_iri"] = str(base_iri)
            namespaces = {}
            for binding in graph.objects(metadata_uri, ns.hasNamespace):
                if not isinstance(binding, (URIRef, BNode)):
                    continue
                prefix = self._literal(graph, binding, ns.namespacePrefix)
                iri = self._object(graph, binding, ns.namespaceIri)
                if prefix is not None and isinstance(iri, URIRef):
                    namespaces[prefix] = str(iri)
            if namespaces:
                metadata["namespaces"] = dict(sorted(namespaces.items()))
            schema["metadata"] = metadata

        if core_uri is not None:
            schema["core_schema"] = self._parse_core_schema(graph, core_uri)

        if profile_uri is not None:
            schema["db_profile"] = self._parse_database_profile(graph, profile_uri)

        return schema

    def _parse_core_schema(
        self, graph: Graph, core_uri: URIRef | BNode
    ) -> dict[str, Any]:
        vertex_config_uri = self._object(graph, core_uri, ns.hasVertexConfig)
        edge_config_uri = self._object(graph, core_uri, ns.hasEdgeConfig)
        vertices = self._ordered_nodes(
            graph,
            vertex_config_uri,
            ns.hasVertex,
            self._parse_vertex,
        )
        edges = self._ordered_nodes(
            graph,
            edge_config_uri,
            ns.hasEdge,
            self._parse_edge,
        )
        inverses = self._ordered_nodes(
            graph,
            edge_config_uri,
            ns.hasInverse,
            lambda g, node: {
                "relation": self._literal(g, node, ns.relation),
                "inverse": self._literal(g, node, ns.inverseRelation),
            },
        )
        edge_config: dict[str, Any] = {"edges": edges}
        if inverses:
            edge_config["inverses"] = inverses
        symmetric = self._literals(graph, edge_config_uri, ns.symmetricRelation)
        if symmetric:
            edge_config["symmetric"] = sorted(symmetric)
        return {
            "vertex_config": self._parse_vertex_config(
                graph, vertex_config_uri, vertices
            ),
            "edge_config": edge_config,
        }

    def _parse_vertex_config(
        self,
        graph: Graph,
        vertex_config_uri: URIRef | BNode | None,
        vertices: list[dict[str, Any]],
    ) -> dict[str, Any]:
        vertex_config: dict[str, Any] = {"vertices": vertices}
        force_types = parse_json_literal(
            self._literal(graph, vertex_config_uri, ns.forceTypes)
        )
        if isinstance(force_types, dict):
            vertex_config["force_types"] = force_types

        identity_from_all_properties = self._literal(
            graph, vertex_config_uri, ns.identityFromAllProperties
        )
        if identity_from_all_properties is not None:
            vertex_config["identity_from_all_properties"] = _xsd_boolean(
                identity_from_all_properties
            )
        return vertex_config

    def _parse_vertex(self, graph: Graph, vertex_uri: URIRef | BNode) -> dict[str, Any]:
        vertex: dict[str, Any] = {
            "name": self._literal(graph, vertex_uri, ns.name),
            "identity": self._identity_names(graph, vertex_uri, ns.hasIdentity),
            "properties": self._ordered_nodes(
                graph,
                vertex_uri,
                ns.hasProperty,
                self._parse_property,
            ),
        }
        description = self._literal(graph, vertex_uri, ns.description)
        if description is not None:
            vertex["description"] = description
        semantics = self._read_semantics(graph, vertex_uri)
        if semantics is not None:
            vertex["semantics"] = semantics
        parents = []
        for parent in graph.objects(vertex_uri, ns.subclassOf):
            local = (
                self._literal(graph, parent, ns.name)
                if isinstance(parent, URIRef) and (parent, RDF.type, ns.Vertex) in graph
                else None
            )
            parents.append({"vertex": local} if local else {"iri": str(parent)})
        if parents:
            # A set, read back in canonical order as the other set-valued terms are.
            vertex["subclass_of"] = sorted(
                parents, key=lambda p: json.dumps(p, sort_keys=True)
            )
        blank_value = self._literal(graph, vertex_uri, ns.blank)
        if blank_value is not None:
            vertex["blank"] = _xsd_boolean(blank_value)
        assigned_value = self._literal(graph, vertex_uri, ns.assigned)
        if assigned_value is not None:
            vertex["assigned"] = _xsd_boolean(assigned_value)
        derived = self._literal(graph, vertex_uri, ns.vertexDerived)
        if derived is not None:
            vertex["derived"] = _xsd_boolean(derived)
        root_uri = self._object(graph, vertex_uri, ns.memberOf)
        via_uri = self._object(graph, vertex_uri, ns.memberVia)
        # One half without the other is left for the model to refuse.
        if root_uri is not None or via_uri is not None:
            vertex["member_of"] = {
                "type": self._literal(graph, root_uri, ns.name) if root_uri else None,
                "via": (
                    self._edge_ref(graph, via_uri)
                    if isinstance(via_uri, URIRef)
                    else None
                ),
            }

        hash_identity = self._identity_names(graph, vertex_uri, ns.hasHashIdentity)
        if hash_identity:
            vertex["hash_identity_properties"] = hash_identity

        funnel = self._parse_identity_funnel(graph, vertex_uri)
        if funnel is not None:
            vertex["identity_funnel"] = funnel

        secondary = self._ordered_nodes(
            graph,
            vertex_uri,
            ns.hasSecondaryIdentity,
            self._parse_secondary_identity,
        )
        if secondary:
            vertex["secondary_identities"] = secondary

        payload = parse_json_literal(self._literal(graph, vertex_uri, ns.vertexPayload))
        if isinstance(payload, dict):
            vertex.update(payload)

        return vertex

    def _identity_names(
        self,
        graph: Graph,
        owner: URIRef | BNode,
        predicate: URIRef,
    ) -> list[str]:
        """Ordered identity token values under ``predicate``.

        Graphs written before ``gf:artifactIndex`` reached identity nodes have no
        index; ``_ordered_nodes`` treats those as index 0, so they degrade to
        arbitrary order rather than failing.
        """
        names = self._ordered_nodes(
            graph,
            owner,
            predicate,
            lambda g, node: self._literal(g, node, ns.identityName),
        )
        return [name for name in names if name is not None]

    def _parse_identity_funnel(
        self, graph: Graph, vertex_uri: URIRef | BNode
    ) -> dict[str, Any] | None:
        """Rebuild ``identity_funnel`` from its branch chain, or ``None``."""
        funnel_node = self._object(graph, vertex_uri, ns.hasIdentityFunnel)
        if funnel_node is None:
            return None
        branches = self._ordered_nodes(
            graph,
            funnel_node,
            ns.hasIdentityBranch,
            self._parse_identity_branch,
        )
        if not branches:
            return None
        funnel: dict[str, Any] = {"branches": branches}
        digest = self._literal(graph, funnel_node, ns.funnelDigest)
        if digest is not None:
            funnel["digest"] = digest
        include_branch_id = self._literal(graph, funnel_node, ns.funnelIncludeBranchId)
        if include_branch_id is not None:
            funnel["include_branch_id"] = _xsd_boolean(include_branch_id)
        return funnel

    def _parse_identity_branch(
        self, graph: Graph, node: URIRef | BNode
    ) -> dict[str, Any]:
        branch: dict[str, Any] = {
            "id": self._literal(graph, node, ns.branchId),
            "properties": self._identity_names(graph, node, ns.hasIdentity),
        }
        # Omit rather than null: an absent condition means "default to properties",
        # which is not the same as an empty condition (the model rejects that).
        condition = self._identity_names(graph, node, ns.hasBranchCondition)
        if condition:
            branch["when_all_present"] = condition
        return branch

    def _parse_secondary_identity(
        self, graph: Graph, node: URIRef | BNode
    ) -> dict[str, Any]:
        secondary: dict[str, Any] = {
            "properties": self._identity_names(graph, node, ns.hasIdentity)
        }
        # Omit rather than null: an unnamed entry must reach SecondaryIdentity's
        # auto-naming validator, which assigns ``secondary_{position}``.
        name = self._literal(graph, node, ns.name)
        if name is not None:
            secondary["name"] = name
        return secondary

    def _parse_property(
        self, graph: Graph, prop_uri: URIRef | BNode
    ) -> dict[str, Any] | str:
        name = self._literal(graph, prop_uri, ns.name)
        if name is None:
            return {}
        property_type_uri = self._object(graph, prop_uri, ns.propertyType)
        item_type_uri = self._object(graph, prop_uri, ns.itemType)
        description = self._literal(graph, prop_uri, ns.description)
        semantics = self._read_semantics(graph, prop_uri)
        reserved = self._literal(graph, prop_uri, ns.propertyReserved)
        merge_mode = self._literal(graph, prop_uri, ns.propertyMergeMode)
        strict = self._literal(graph, prop_uri, ns.propertyStrict)
        match = self._read_match(graph, prop_uri)
        derived_source = self._literal(graph, prop_uri, ns.derivedSource)
        derived_form = self._literal(graph, prop_uri, ns.derivedForm)
        # A property with nothing but a name round-trips as a bare string, which is
        # how most schemas author it. Semantics has to join that condition or a
        # grounded property would collapse back to a string and lose its block.
        if (
            property_type_uri is None
            and item_type_uri is None
            and description is None
            and semantics is None
            and reserved is None
            and merge_mode is None
            and strict is None
            and match is None
            and derived_source is None
        ):
            return name
        prop: dict[str, Any] = {"name": name}
        if property_type_uri is not None:
            property_type = reverse_enum(
                ns.ENUM_REGISTRIES["property_type"], property_type_uri
            )
            if property_type is not None:
                prop["type"] = property_type
        if item_type_uri is not None:
            item_type = reverse_enum(ns.ENUM_REGISTRIES["property_type"], item_type_uri)
            if item_type is not None:
                prop["item_type"] = item_type
        if description is not None:
            prop["description"] = description
        if semantics is not None:
            prop["semantics"] = semantics
        if reserved is not None:
            prop["reserved"] = _xsd_boolean(reserved)
        if merge_mode is not None:
            prop["merge"] = merge_mode
        if strict is not None:
            prop["strict"] = _xsd_boolean(strict)
        if match is not None:
            prop["match"] = match
        if derived_source is not None:
            prop["derived"] = {"source": derived_source, "form": derived_form}
        return prop

    def _read_match(
        self, graph: Graph, prop_uri: URIRef | BNode
    ) -> dict[str, Any] | None:
        """Mirror of ``ManifestRdfSerializer._emit_match``."""
        match_uri = self._object(graph, prop_uri, ns.propertyMatch)
        if match_uri is None:
            return None
        match: dict[str, Any] = {}
        normalizer = self._literal(graph, match_uri, ns.matchNormalizer)
        if normalizer is not None:
            match["normalizer"] = normalizer
        split = self._literal(graph, match_uri, ns.matchSplit)
        if split is not None:
            match["parts"] = {
                "split": split if split == "words" else json.loads(split),
                "order": self._literal(graph, match_uri, ns.matchOrder),
            }
            elide = self._literal(graph, match_uri, ns.matchElide)
            if elide is not None:
                match["parts"]["elide"] = _xsd_boolean(elide)
        exclusive = self._literal(graph, match_uri, ns.matchExclusive)
        if exclusive is not None:
            match["exclusive"] = _xsd_boolean(exclusive)
        return match

    def _read_naming(
        self, graph: Graph, subject: URIRef | BNode | None
    ) -> dict[str, Any] | None:
        """Read the declared naming convention, or None when absent.

        Mirror of ``ManifestRdfSerializer._emit_naming``.
        """
        if subject is None:
            return None
        naming_uri = graph.value(subject, ns.hasNamingConvention)
        if naming_uri is None:
            return None
        naming: dict[str, Any] = {}
        for key, predicate in (
            ("vertex_case", ns.vertexCase),
            ("relation_case", ns.relationCase),
            ("property_case", ns.propertyCase),
        ):
            individual = graph.value(naming_uri, predicate)
            if isinstance(individual, URIRef | BNode):
                value = reverse_enum(ns.NAME_CASE_INDIVIDUALS, individual)
                if value is not None:
                    naming[key] = value
        singular = graph.value(naming_uri, ns.singularVertexNames)
        if isinstance(singular, Literal):
            naming["singular_vertex_names"] = bool(singular.toPython())
        return naming or None

    def _read_semantics(
        self, graph: Graph, subject: URIRef | BNode | None
    ) -> dict[str, Any] | None:
        """Read the semantic-grounding block, or None when nothing was emitted.

        Mirror of ``ManifestRdfSerializer._emit_semantics``; one reader for all
        four attachment points so the round trip cannot go lossy on one of them.
        """
        if subject is None:
            return None
        block: dict[str, Any] = {}
        iri = self._object(graph, subject, ns.semanticIri)
        if iri is not None:
            block["iri"] = str(iri)
        exact_match = [str(obj) for obj in graph.objects(subject, ns.exactMatch)]
        if exact_match:
            block["exact_match"] = sorted(exact_match)
        synonyms = self._literals(graph, subject, ns.altLabel)
        if synonyms:
            block["synonyms"] = sorted(synonyms)
        label = self._literal(graph, subject, ns.rdfsLabel)
        if label is not None:
            block["label"] = label
        for key, predicate in (("close_match", ns.closeMatch), ("broader", ns.broader)):
            iris = [str(obj) for obj in graph.objects(subject, predicate)]
            if iris:
                block[key] = sorted(iris)
        unit = self._literal(graph, subject, ns.unit)
        if unit is not None:
            block["unit"] = unit
        return block or None

    def _parse_edge(self, graph: Graph, edge_uri: URIRef | BNode) -> dict[str, Any]:
        source_uri = self._object(graph, edge_uri, ns.edgeSource)
        target_uri = self._object(graph, edge_uri, ns.edgeTarget)
        edge: dict[str, Any] = {
            "source": self._literal(graph, source_uri, ns.name) if source_uri else None,
            "target": self._literal(graph, target_uri, ns.name) if target_uri else None,
        }
        relation = self._literal(graph, edge_uri, ns.relation)
        if relation is not None:
            edge["relation"] = relation
        description = self._literal(graph, edge_uri, ns.description)
        if description is not None:
            edge["description"] = description
        semantics = self._read_semantics(graph, edge_uri)
        if semantics is not None:
            edge["semantics"] = semantics
        parents = [
            {"edge": self._edge_ref(graph, parent)}
            if isinstance(parent, URIRef) and (parent, RDF.type, ns.Edge) in graph
            else {"iri": str(parent)}
            for parent in graph.objects(edge_uri, ns.subpropertyOf)
        ]
        if parents:
            edge["subproperty_of"] = sorted(
                parents, key=lambda p: json.dumps(p, sort_keys=True)
            )

        # `gf:edgePayload` predates the first-class predicates below and is still
        # read so graphs serialized before `gf:edgeDirected` existed keep loading.
        payload = parse_json_literal(self._literal(graph, edge_uri, ns.edgePayload))
        if isinstance(payload, dict):
            edge.update(payload)
        directed = self._literal(graph, edge_uri, ns.edgeDirected)
        if directed is not None:
            edge["directed"] = _xsd_boolean(directed)
        identities = parse_json_literal(
            self._literal(graph, edge_uri, ns.edgeIdentities)
        )
        if isinstance(identities, list):
            edge["identities"] = identities
        merge_mode = self._literal(graph, edge_uri, ns.edgeMergeMode)
        if merge_mode is not None:
            edge["merge"] = merge_mode
        exclusive = self._literal(graph, edge_uri, ns.edgeExclusive)
        if exclusive is not None:
            edge["exclusive"] = _xsd_boolean(exclusive)
        edge_type = self._literal(graph, edge_uri, ns.edgeType)
        if edge_type is not None:
            edge["type"] = edge_type
        edge_by = self._literal(graph, edge_uri, ns.edgeBy)
        if edge_by is not None:
            edge["by"] = edge_by
        derived = self._literal(graph, edge_uri, ns.edgeDerived)
        if derived is not None:
            edge["derived"] = _xsd_boolean(derived)

        properties = self._ordered_nodes(
            graph,
            edge_uri,
            ns.hasProperty,
            self._parse_property,
        )
        if properties:
            edge["properties"] = properties

        return edge

    def _edge_ref(self, graph: Graph, edge_uri: URIRef) -> dict[str, Any]:
        """A local edge node as an ``EdgeRef`` payload: its endpoints' names and relation."""
        source_uri = self._object(graph, edge_uri, ns.edgeSource)
        target_uri = self._object(graph, edge_uri, ns.edgeTarget)
        return {
            "source": self._literal(graph, source_uri, ns.name) if source_uri else None,
            "target": self._literal(graph, target_uri, ns.name) if target_uri else None,
            "relation": self._literal(graph, edge_uri, ns.relation),
        }

    def _parse_database_profile(
        self, graph: Graph, profile_uri: URIRef | BNode
    ) -> dict[str, Any]:
        profile: dict[str, Any] = {}
        db_flavor_uri = self._object(graph, profile_uri, ns.dbFlavor)
        if db_flavor_uri is not None:
            db_flavor = reverse_enum(ns.ENUM_REGISTRIES["db_type"], db_flavor_uri)
            if db_flavor is not None:
                profile["db_flavor"] = db_flavor
        target_namespace = self._literal(graph, profile_uri, ns.targetNamespace)
        if target_namespace is not None:
            profile["target_namespace"] = target_namespace
        native_inverses = self._literals(graph, profile_uri, ns.nativeInverseRelation)
        if native_inverses:
            profile["native_inverses"] = sorted(native_inverses)
        self._parse_profile_indexes(graph, profile_uri, profile)

        payload = parse_json_literal(
            self._literal(graph, profile_uri, ns.profilePayload)
        )
        if isinstance(payload, dict):
            profile.update(payload)
        return profile

    def _parse_profile_indexes(
        self,
        graph: Graph,
        profile_uri: URIRef | BNode,
        profile: dict[str, Any],
    ) -> None:
        vertex_indexes: dict[str, list[dict[str, Any]]] = {}
        for index_node in self._related_nodes(graph, profile_uri, ns.hasVertexIndex):
            index_payload = self._parse_index(graph, index_node)
            vertex_name = self._literal(graph, index_node, ns.profileVertexName)
            if vertex_name is None:
                continue
            vertex_indexes.setdefault(vertex_name, []).append(index_payload)
        if vertex_indexes:
            profile["vertex_indexes"] = vertex_indexes

        edge_specs: list[dict[str, Any]] = []
        for spec_node in self._related_nodes(graph, profile_uri, ns.hasEdgeSpec):
            spec_payload: dict[str, Any] = {
                "source": self._literal(graph, spec_node, ns.specSource),
                "target": self._literal(graph, spec_node, ns.specTarget),
            }
            relation = self._literal(graph, spec_node, ns.specRelation)
            if relation is not None:
                spec_payload["relation"] = relation
            purpose = self._literal(graph, spec_node, ns.specPurpose)
            if purpose is not None:
                spec_payload["purpose"] = purpose
            relation_name = self._literal(graph, spec_node, ns.specRelationName)
            if relation_name is not None:
                spec_payload["relation_name"] = relation_name
            indexes_mode = self._literal(graph, spec_node, ns.specIndexesMode)
            if indexes_mode is not None:
                spec_payload["indexes_mode"] = indexes_mode
            indexes = [
                self._parse_index(graph, index_node)
                for index_node in self._related_nodes(graph, spec_node, ns.hasIndex)
            ]
            if indexes:
                spec_payload["indexes"] = indexes
            edge_specs.append(spec_payload)
        if edge_specs:
            profile["edge_specs"] = edge_specs

        # Backward compatibility with legacy JSON payload predicates.
        if "vertex_indexes" not in profile:
            legacy_vertex_indexes = parse_json_literal(
                self._literal(graph, profile_uri, ns.vertexIndexes)
            )
            if isinstance(legacy_vertex_indexes, dict):
                profile["vertex_indexes"] = legacy_vertex_indexes
        if "edge_specs" not in profile:
            legacy_edge_specs = parse_json_literal(
                self._literal(graph, profile_uri, ns.edgeSpecs)
            )
            if isinstance(legacy_edge_specs, list):
                profile["edge_specs"] = legacy_edge_specs

    def _parse_index(self, graph: Graph, index_node: URIRef | BNode) -> dict[str, Any]:
        index: dict[str, Any] = {
            "properties": self._literals(graph, index_node, ns.indexProperty)
        }
        name = self._literal(graph, index_node, ns.indexName)
        if name is not None:
            index["name"] = name
        unique = self._literal(graph, index_node, ns.indexUnique)
        if unique is not None:
            index["unique"] = _xsd_boolean(unique)
        index_type = self._literal(graph, index_node, ns.indexType)
        if index_type is not None:
            index["type"] = index_type
        deduplicate = self._literal(graph, index_node, ns.indexDeduplicate)
        if deduplicate is not None:
            index["deduplicate"] = _xsd_boolean(deduplicate)
        sparse = self._literal(graph, index_node, ns.indexSparse)
        if sparse is not None:
            index["sparse"] = _xsd_boolean(sparse)
        exclude_edge_endpoints = self._literal(
            graph, index_node, ns.indexExcludeEdgeEndpoints
        )
        if exclude_edge_endpoints is not None:
            index["exclude_edge_endpoints"] = _xsd_boolean(exclude_edge_endpoints)
        return index

    def _parse_ingestion_model(
        self, graph: Graph, ingestion_uri: URIRef | BNode
    ) -> dict[str, Any]:
        model: dict[str, Any] = {}

        transforms = self._ordered_nodes(
            graph,
            ingestion_uri,
            ns.hasTransform,
            self._parse_proto_transform,
        )
        if transforms:
            model["transforms"] = transforms

        resources = self._ordered_nodes(
            graph,
            ingestion_uri,
            ns.hasResource,
            self._parse_resource,
        )
        if resources:
            model["resources"] = resources
        writers = self._ordered_nodes(
            graph,
            ingestion_uri,
            ns.hasContainerWriter,
            self._parse_container_writer,
        )
        if writers:
            model["container_writers"] = writers
        return model

    def _parse_container_writer(
        self, graph: Graph, writer_uri: URIRef | BNode
    ) -> dict[str, Any]:
        return {
            "name": self._literal(graph, writer_uri, ns.name),
            "aggregate": parse_json_literal(
                self._literal(graph, writer_uri, ns.aggregatePayload)
            ),
        }

    def _parse_proto_transform(
        self, graph: Graph, transform_uri: URIRef | BNode
    ) -> dict[str, Any]:
        transform: dict[str, Any] = {
            "name": self._literal(graph, transform_uri, ns.name),
            "function": self._literal(graph, transform_uri, ns.transformFunction),
            "input": self._literals(graph, transform_uri, ns.transformInput),
            "output": self._literals(graph, transform_uri, ns.transformOutput),
        }

        params = parse_json_literal(
            self._literal(graph, transform_uri, ns.transformParams)
        )
        if isinstance(params, dict):
            if "params" in params:
                transform["params"] = params["params"]
            if params.get("input_groups") is not None:
                transform["input_groups"] = params["input_groups"]
            if params.get("output_groups") is not None:
                transform["output_groups"] = params["output_groups"]
            if (
                "params" not in params
                and "input_groups" not in params
                and "output_groups" not in params
            ):
                transform["params"] = params

        target_uri = self._object(graph, transform_uri, ns.transformTarget)
        if target_uri is not None:
            target = reverse_enum(ns.ENUM_REGISTRIES["transform_target"], target_uri)
            if target is not None:
                transform["target"] = target

        dress_uri = self._object(graph, transform_uri, ns.hasDress)
        if dress_uri is not None:
            transform["dress"] = {
                "key": self._literal(graph, dress_uri, ns.dressKey),
                "value": self._literal(graph, dress_uri, ns.dressValue),
            }

        keys_uri = self._object(graph, transform_uri, ns.hasKeySelection)
        if keys_uri is not None:
            mode_uri = self._object(graph, keys_uri, ns.keySelectionMode)
            mode = (
                reverse_enum(ns.ENUM_REGISTRIES["key_selection_mode"], mode_uri)
                if mode_uri
                else "all"
            )
            transform["keys"] = {
                "mode": mode or "all",
                "names": self._literals(graph, keys_uri, ns.keySelectionName),
            }

        return {
            key: value
            for key, value in transform.items()
            if value not in (None, [], {})
        }

    def _parse_resource(
        self, graph: Graph, resource_uri: URIRef | BNode
    ) -> dict[str, Any]:
        resource: dict[str, Any] = {"name": self._literal(graph, resource_uri, ns.name)}

        payload = parse_json_literal(
            self._literal(graph, resource_uri, ns.resourcePayload)
        )
        if isinstance(payload, dict):
            resource.update(payload)

        steps = self._parse_pipeline_steps(graph, resource_uri)
        if steps:
            resource["pipeline"] = steps

        infer_only = [
            self._parse_edge_infer_spec(graph, spec_node)
            for spec_node in self._related_nodes(
                graph, resource_uri, ns.hasEdgeInferOnly
            )
        ]
        if infer_only:
            resource["infer_edge_only"] = infer_only

        infer_except = [
            self._parse_edge_infer_spec(graph, spec_node)
            for spec_node in self._related_nodes(
                graph, resource_uri, ns.hasEdgeInferExcept
            )
        ]
        if infer_except:
            resource["infer_edge_except"] = infer_except

        return resource

    def _parse_pipeline_steps(
        self,
        graph: Graph,
        resource_uri: URIRef | BNode,
    ) -> list[dict[str, Any]]:
        step_nodes = self._related_nodes(graph, resource_uri, ns.hasActor)
        indexed_steps: list[tuple[int, dict[str, Any]]] = []
        for step_node in step_nodes:
            index_literal = self._literal(graph, step_node, ns.stepIndex)
            index = int(index_literal) if index_literal is not None else 0
            payload = self._parse_actor_step(graph, step_node)
            if payload:
                indexed_steps.append((index, payload))
        indexed_steps.sort(key=lambda item: item[0])
        return [step for _, step in indexed_steps]

    def _parse_actor_step(
        self, graph: Graph, step_node: URIRef | BNode
    ) -> dict[str, Any]:
        payload = parse_json_literal(self._literal(graph, step_node, ns.stepPayload))
        if not isinstance(payload, dict):
            return {}

        actor_type = self._literal(graph, step_node, ns.actorType)
        if actor_type == "descend":
            nested_nodes = self._related_nodes(graph, step_node, ns.hasActor)
            nested_indexed: list[tuple[int, dict[str, Any]]] = []
            for nested_node in nested_nodes:
                nested_index_literal = self._literal(graph, nested_node, ns.stepIndex)
                nested_index = (
                    int(nested_index_literal) if nested_index_literal is not None else 0
                )
                nested_payload = self._parse_actor_step(graph, nested_node)
                if nested_payload:
                    nested_indexed.append((nested_index, nested_payload))
            nested_indexed.sort(key=lambda item: item[0])
            payload["pipeline"] = [item for _, item in nested_indexed]
        return payload

    def _parse_edge_infer_spec(
        self,
        graph: Graph,
        spec_node: URIRef | BNode,
    ) -> dict[str, Any]:
        payload = parse_json_literal(self._literal(graph, spec_node, ns.stepPayload))
        if isinstance(payload, dict):
            return payload
        return {}

    def _parse_bindings(
        self, graph: Graph, bindings_uri: URIRef | BNode
    ) -> dict[str, Any]:
        bindings: dict[str, Any] = {}
        connectors = self._ordered_nodes(
            graph,
            bindings_uri,
            ns.hasConnector,
            self._parse_connector,
        )
        if connectors:
            bindings["connectors"] = connectors

        resource_connector = []
        for binding_node in self._related_nodes(
            graph, bindings_uri, ns.bindsResourceToConnector
        ):
            resource_connector.append(
                {
                    "resource": self._literal(graph, binding_node, ns.resourceName),
                    "connector": self._literal(graph, binding_node, ns.connectorName),
                }
            )
        if resource_connector:
            bindings["resource_connector"] = resource_connector

        connector_connection = []
        for binding_node in self._related_nodes(
            graph, bindings_uri, ns.bindsConnectorToConnProxy
        ):
            connector_connection.append(
                {
                    "connector": self._literal(graph, binding_node, ns.connectorName),
                    "conn_proxy": self._literal(graph, binding_node, ns.connProxy),
                }
            )
        if connector_connection:
            bindings["connector_connection"] = connector_connection

        return bindings

    def _parse_connector(
        self, graph: Graph, connector_uri: URIRef | BNode
    ) -> dict[str, Any]:
        rdf_types = {str(value) for value in graph.objects(connector_uri, RDF.type)}
        connector_model = "FileConnector"
        for rdf_type, model_name in ns.CONNECTOR_CLASS_BY_RDF_TYPE.items():
            if str(rdf_type) in rdf_types:
                connector_model = model_name
                break

        connector: dict[str, Any] = {}
        name = self._literal(graph, connector_uri, ns.name)
        if name is not None:
            connector["name"] = name
        resource_name = self._literal(graph, connector_uri, ns.resourceName)
        if resource_name is not None:
            connector["resource_name"] = resource_name

        payload = parse_json_literal(
            self._literal(graph, connector_uri, ns.connectorPayload)
        )
        if isinstance(payload, dict):
            connector.update(payload)

        connector_cls = ns.CONNECTOR_MODELS[connector_model]
        validated = connector_cls.model_validate(connector)
        return validated.model_dump(
            mode="json", by_alias=True, exclude={"hash"}, exclude_none=True
        )

    def _ordered_nodes(
        self,
        graph: Graph,
        subject: URIRef | BNode | None,
        predicate: URIRef,
        parser: Any,
    ) -> list[Any]:
        if subject is None:
            return []
        indexed: list[tuple[int, Any]] = []
        for node in self._related_nodes(graph, subject, predicate):
            index_literal = self._literal(graph, node, ns.artifactIndex)
            index = int(index_literal) if index_literal is not None else 0
            indexed.append((index, parser(graph, node)))
        indexed.sort(key=lambda item: item[0])
        return [value for _, value in indexed]

    @staticmethod
    def _related_nodes(
        graph: Graph,
        subject: URIRef | BNode,
        predicate: URIRef,
    ) -> list[URIRef | BNode]:
        return [
            obj
            for obj in graph.objects(subject, predicate)
            if isinstance(obj, (URIRef, BNode))
        ]

    @staticmethod
    def _object(
        graph: Graph,
        subject: URIRef | BNode | None,
        predicate: URIRef,
    ) -> URIRef | BNode | None:
        if subject is None:
            return None
        for obj in graph.objects(subject, predicate):
            if isinstance(obj, (URIRef, BNode)):
                return obj
        return None

    @staticmethod
    def _objects(
        graph: Graph, subject: URIRef | BNode, predicate: URIRef
    ) -> list[URIRef]:
        return [
            obj for obj in graph.objects(subject, predicate) if isinstance(obj, URIRef)
        ]

    @staticmethod
    def _literal(
        graph: Graph,
        subject: URIRef | BNode | None,
        predicate: URIRef,
    ) -> str | None:
        if subject is None:
            return None
        for obj in graph.objects(subject, predicate):
            if isinstance(obj, Literal):
                return str(obj)
        return None

    @staticmethod
    def _literals(
        graph: Graph,
        subject: URIRef | BNode | None,
        predicate: URIRef,
    ) -> list[str]:
        if subject is None:
            return []
        return [
            str(obj)
            for obj in graph.objects(subject, predicate)
            if isinstance(obj, Literal)
        ]
