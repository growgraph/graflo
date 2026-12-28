"""GraFlo RDF namespace and vocabulary term constants."""

from __future__ import annotations

from rdflib import Namespace
from rdflib.namespace import RDFS
from rdflib.term import URIRef

from graflo.architecture.contract.bindings.connectors import (
    APIConnector as APIConnectorModel,
)
from graflo.architecture.contract.bindings.connectors import (
    FileConnector as FileConnectorModel,
)
from graflo.architecture.contract.bindings.connectors import (
    KafkaConnector as KafkaConnectorModel,
)
from graflo.architecture.contract.bindings.connectors import (
    PushConnector as PushConnectorModel,
)
from graflo.architecture.contract.bindings.connectors import (
    SparqlConnector as SparqlConnectorModel,
)
from graflo.architecture.contract.bindings.connectors import (
    TableConnector as TableConnectorModel,
)

GF_ONTOLOGY_IRI = "https://ontology.growgraph.dev/graflo"
GF_VERSION = "2.3.0"
GF_VERSION_IRI = f"{GF_ONTOLOGY_IRI}/{GF_VERSION}"
GF_BASE = "https://ontology.growgraph.dev/graflo/"
GF = Namespace(GF_BASE)

SKOS = Namespace("http://www.w3.org/2004/02/skos/core#")
exactMatch = SKOS.exactMatch
altLabel = SKOS.altLabel
closeMatch = SKOS.closeMatch
broader = SKOS.broader
rdfsLabel = RDFS.label

# Classes
GraphManifest = GF.GraphManifest
Schema = GF.Schema
CoreSchema = GF.CoreSchema
VertexConfig = GF.VertexConfig
EdgeConfig = GF.EdgeConfig
EdgeInverse = GF.EdgeInverse
GraphMetadata = GF.GraphMetadata
DatabaseProfile = GF.DatabaseProfile
Vertex = GF.Vertex
Edge = GF.Edge
Property = GF.Property
Identity = GF.Identity
SecondaryIdentity = GF.SecondaryIdentity
IdentityFunnel = GF.IdentityFunnel
IdentityBranch = GF.IdentityBranch
IngestionModel = GF.IngestionModel
Resource = GF.Resource
ContainerWriter = GF.ContainerWriter
EdgeInferSpec = GF.EdgeInferSpec
ProtoTransform = GF.ProtoTransform
Transform = GF.Transform
DressConfig = GF.DressConfig
KeySelectionConfig = GF.KeySelectionConfig
Actor = GF.Actor
VertexProducingActor = GF.VertexProducingActor
VertexActorStep = GF.VertexActor
EdgeActorStep = GF.EdgeActor
TransformActorStep = GF.TransformActor
DescendActorStep = GF.DescendActor
VertexRouterActorStep = GF.VertexRouterActor
Bindings = GF.Bindings
BoundConnector = GF.BoundConnector
FileConnector = GF.FileConnector
TableConnector = GF.TableConnector
SparqlConnector = GF.SparqlConnector
APIConnector = GF.APIConnector
KafkaConnector = GF.KafkaConnector
PushConnector = GF.PushConnector
ResourceConnectorBinding = GF.ResourceConnectorBinding
ConnectorConnectionBinding = GF.ConnectorConnectionBinding
EdgePhysicalSpec = GF.EdgePhysicalSpec
Index = GF.Index

# Object properties
hasSchema = GF.hasSchema
hasIngestionModel = GF.hasIngestionModel
hasBindings = GF.hasBindings
hasCoreSchema = GF.hasCoreSchema
hasVertexConfig = GF.hasVertexConfig
hasEdgeConfig = GF.hasEdgeConfig
hasMetadata = GF.hasMetadata
hasDatabaseProfile = GF.hasDatabaseProfile
hasVertex = GF.hasVertex
hasEdge = GF.hasEdge
hasInverse = GF.hasInverse
hasProperty = GF.hasProperty
hasIdentity = GF.hasIdentity
hasHashIdentity = GF.hasHashIdentity
hasSecondaryIdentity = GF.hasSecondaryIdentity
hasIdentityFunnel = GF.hasIdentityFunnel
hasIdentityBranch = GF.hasIdentityBranch
hasBranchCondition = GF.hasBranchCondition
funnelDigest = GF.funnelDigest
funnelIncludeBranchId = GF.funnelIncludeBranchId
branchId = GF.branchId
# Super-property of the links that point at a node held elsewhere, not contained.
refersTo = GF.refersTo
edgeSource = GF.edgeSource
edgeTarget = GF.edgeTarget
hasResource = GF.hasResource
hasContainerWriter = GF.hasContainerWriter
hasTransform = GF.hasTransform
hasActor = GF.hasActor
targetsVertex = GF.targetsVertex
targetsEdge = GF.targetsEdge
executesTransform = GF.executesTransform
hasDress = GF.hasDress
hasKeySelection = GF.hasKeySelection
hasConnector = GF.hasConnector
bindsResourceToConnector = GF.bindsResourceToConnector
bindsConnectorToConnProxy = GF.bindsConnectorToConnProxy
hasVertexIndex = GF.hasVertexIndex
hasEdgeSpec = GF.hasEdgeSpec
refinesEdge = GF.refinesEdge
hasIndex = GF.hasIndex
hasEdgeInferOnly = GF.hasEdgeInferOnly
hasEdgeInferExcept = GF.hasEdgeInferExcept

# Datatype properties
name = GF.name
version = GF.version
description = GF.description
# Semantic grounding. `semanticIri` is GraFlo's own term; equivalence and
# alternative labels reuse SKOS rather than minting parallel vocabulary.
semanticIri = GF.semanticIri
unit = GF.unit
# A vertex type's superclass (a logical assertion): a vertex node of the same
# manifest, or an external class IRI.
subclassOf = GF.subclassOf
# An edge type's superproperty: an edge node of the same manifest, or an
# external property IRI.
subpropertyOf = GF.subpropertyOf
# Where a schema mints IRIs, and the vocabulary prefixes its IRIs come from.
baseIri = GF.baseIri
NamespaceBinding = GF.NamespaceBinding
hasNamespace = GF.hasNamespace
namespacePrefix = GF.namespacePrefix
namespaceIri = GF.namespaceIri

# Declared naming style. Like the grounding terms above, these are descriptive:
# they record how the schema's invented identifiers were spelled, and nothing
# consults them at runtime.
NamingConvention = GF.NamingConvention
NameCase = GF.NameCase
hasNamingConvention = GF.hasNamingConvention
vertexCase = GF.vertexCase
relationCase = GF.relationCase
propertyCase = GF.propertyCase
singularVertexNames = GF.singularVertexNames
enumValue = GF.enumValue
propertyType = GF.propertyType
itemType = GF.itemType
propertyReserved = GF.propertyReserved
propertyMergeMode = GF.propertyMergeMode
propertyStrict = GF.propertyStrict
PropertyMatch = GF.PropertyMatch
propertyMatch = GF.propertyMatch
matchNormalizer = GF.matchNormalizer
matchSplit = GF.matchSplit
matchOrder = GF.matchOrder
matchElide = GF.matchElide
matchExclusive = GF.matchExclusive
derivedSource = GF.derivedSource
derivedForm = GF.derivedForm
dbFlavor = GF.dbFlavor
targetNamespace = GF.targetNamespace
identityName = GF.identityName
relation = GF.relation
blank = GF.blank
assigned = GF.assigned
resourceName = GF.resourceName
connectorName = GF.connectorName
connProxy = GF.connProxy
actorType = GF.actorType
stepIndex = GF.stepIndex
stepPayload = GF.stepPayload
transformFunction = GF.transformFunction
transformInput = GF.transformInput
transformOutput = GF.transformOutput
transformParams = GF.transformParams
transformTarget = GF.transformTarget
transformStrategy = GF.transformStrategy
renameMap = GF.renameMap
dressKey = GF.dressKey
dressValue = GF.dressValue
keySelectionMode = GF.keySelectionMode
keySelectionName = GF.keySelectionName
boundSourceKind = GF.boundSourceKind
connectorPayload = GF.connectorPayload
resourcePayload = GF.resourcePayload
aggregatePayload = GF.aggregatePayload
profilePayload = GF.profilePayload
edgePayload = GF.edgePayload
vertexPayload = GF.vertexPayload
artifactIndex = GF.artifactIndex
forceTypes = GF.forceTypes
identityFromAllProperties = GF.identityFromAllProperties
edgeIdentities = GF.edgeIdentities
edgeType = GF.edgeType
edgeBy = GF.edgeBy
edgeDirected = GF.edgeDirected
edgeMergeMode = GF.edgeMergeMode
edgeExclusive = GF.edgeExclusive
vertexIndexes = GF.vertexIndexes
edgeSpecs = GF.edgeSpecs
profileVertexName = GF.profileVertexName
indexName = GF.indexName
indexProperty = GF.indexProperty
indexUnique = GF.indexUnique
indexType = GF.indexType
indexDeduplicate = GF.indexDeduplicate
indexSparse = GF.indexSparse
indexExcludeEdgeEndpoints = GF.indexExcludeEdgeEndpoints
specSource = GF.specSource
specTarget = GF.specTarget
specRelation = GF.specRelation
specPurpose = GF.specPurpose
specRelationName = GF.specRelationName
specIndexesMode = GF.specIndexesMode
inverseRelation = GF.inverseRelation
symmetricRelation = GF.symmetricRelation
elementName = GF.elementName
edgeExtension = GF.edgeExtension
nativeInverseRelation = GF.nativeInverseRelation

# Maintained manifests: the flag and the type marks round-trip; the aggregate
# links are an index derived from each writer's aggregate block, never read.
maintained = GF.maintained
memberOf = GF.memberOf
memberVia = GF.memberVia
vertexDerived = GF.vertexDerived
edgeDerived = GF.edgeDerived
aggregateRoot = GF.aggregateRoot
aggregateProperty = GF.aggregateProperty
aggregateEdge = GF.aggregateEdge

# Actor step type mapping
ACTOR_STEP_CLASSES: dict[str, object] = {
    "vertex": VertexActorStep,
    "edge": EdgeActorStep,
    "transform": TransformActorStep,
    "descend": DescendActorStep,
    "vertex_router": VertexRouterActorStep,
}

# DBType enum value -> named individual
DB_TYPE_INDIVIDUALS: dict[str, object] = {
    "arango": GF.ArangoDB,
    "neo4j": GF.Neo4j,
    "tigergraph": GF.TigerGraph,
    "falkordb": GF.FalkorDB,
    "memgraph": GF.Memgraph,
    "nebula": GF.Nebula,
    "postgres": GF.Postgres,
    "mysql": GF.MySQL,
    "mongodb": GF.MongoDB,
    "sqlite": GF.SQLite,
    "sparql": GF.SparqlEndpoint,
}

PROPERTY_TYPE_INDIVIDUALS: dict[str, object] = {
    "INT": GF.INT,
    "UINT": GF.UINT,
    "FLOAT": GF.FLOAT,
    "DOUBLE": GF.DOUBLE,
    "BOOL": GF.BOOL,
    "STRING": GF.STRING,
    "DATETIME": GF.DATETIME,
    "DATE": GF.DATE,
    "UUID": GF.UUID,
    "LIST": GF.LIST,
}

NAME_CASE_INDIVIDUALS: dict[str, object] = {
    "pascal": GF.PascalCase,
    "camel": GF.CamelCase,
    "snake": GF.SnakeCase,
    "upper_snake": GF.UpperSnakeCase,
    "kebab": GF.KebabCase,
    "preserve": GF.PreserveCase,
}

BOUND_SOURCE_KIND_INDIVIDUALS: dict[str, object] = {
    "file": GF.FileSource,
    "sql_table": GF.SqlTableSource,
    "sparql": GF.SparqlSource,
    "api": GF.ApiSource,
    "kafka": GF.KafkaSource,
    "push": GF.PushSource,
}

TRANSFORM_TARGET_INDIVIDUALS: dict[str, object] = {
    "values": GF.ValuesTarget,
    "keys": GF.KeysTarget,
}

TRANSFORM_STRATEGY_INDIVIDUALS: dict[str, object] = {
    "single": GF.SingleStrategy,
    "each": GF.EachStrategy,
    "all": GF.AllStrategy,
}

KEY_SELECTION_MODE_INDIVIDUALS: dict[str, object] = {
    "all": GF.AllKeysMode,
    "include": GF.IncludeKeysMode,
    "exclude": GF.ExcludeKeysMode,
}

CONNECTOR_CLASSES: dict[str, object] = {
    "FileConnector": FileConnector,
    "TableConnector": TableConnector,
    "SparqlConnector": SparqlConnector,
    "APIConnector": APIConnector,
    "KafkaConnector": KafkaConnector,
    "PushConnector": PushConnector,
}

CONNECTOR_CLASS_BY_RDF_TYPE: dict[URIRef, str] = {
    FileConnector: "FileConnector",
    TableConnector: "TableConnector",
    SparqlConnector: "SparqlConnector",
    APIConnector: "APIConnector",
    KafkaConnector: "KafkaConnector",
    PushConnector: "PushConnector",
}

CONNECTOR_MODELS = {
    "FileConnector": FileConnectorModel,
    "TableConnector": TableConnectorModel,
    "SparqlConnector": SparqlConnectorModel,
    "APIConnector": APIConnectorModel,
    "KafkaConnector": KafkaConnectorModel,
    "PushConnector": PushConnectorModel,
}

ENUM_REGISTRIES: dict[str, dict[str, object]] = {
    "db_type": DB_TYPE_INDIVIDUALS,
    "property_type": PROPERTY_TYPE_INDIVIDUALS,
    "bound_source_kind": BOUND_SOURCE_KIND_INDIVIDUALS,
    "transform_target": TRANSFORM_TARGET_INDIVIDUALS,
    "transform_strategy": TRANSFORM_STRATEGY_INDIVIDUALS,
    "key_selection_mode": KEY_SELECTION_MODE_INDIVIDUALS,
}

MODEL_PAYLOAD_EXCLUDES: dict[str, set[str]] = {
    "database_profile": {
        "db_flavor",
        "target_namespace",
        "vertex_indexes",
        "edge_specs",
        "native_inverses",
    },
    "resource": {"name", "pipeline"},
    "connector": {"hash", "name", "resource_name"},
}
