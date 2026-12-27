"""The provenance aspect's types: where a fact came from, and who produced it.

``SourceRecord`` is the record a fact was read from -- a document, a message,
an API response, a table row. It carries the *address* of that record and a
hash of its content, never the content: the text or the row stays where it
was landed, and the graph points at it. ``lake_key`` is the opaque address of
the landed payload (:mod:`graflo.lake`), ``lake_pointer`` a JSON pointer into
it, ``""`` for the whole payload. ``Agent`` is who or what produced the
record. ``Activity`` is the run that produced a record -- a pull from a
source, an upload -- or read statements from it, a cast, which also carries the
``model`` and the ``slice_digest``. ``wasGeneratedBy`` points a record or an
assertion at it: a record folds its versions, so the edge names the run that
produced the current one.
All three are ``prov:`` types; ``wasDerivedFrom``, ``wasAttributedTo`` and
``wasGeneratedBy`` are the PROV-O relations. ``mentions`` says a record names an entity, which holds
whether or not the entity's facts were read from that record.

``Assertion`` is one statement a record makes, one triple (``rdf:Statement``):
its ``subject`` edge names the entity, ``predicate`` the property or relation
stated, and the stated value is a literal ``value`` for a property or an
``object`` edge for a relation. It carries the quote it was read from, when the
statement says it holds, whether it reports something done, planned or
uncertain, whether it denies it, and how it was obtained (``basis``). When a
person confirmed it, ``wasAttributedTo`` names that ``Agent``. A fact's
current value is resolved from its assertions; the assertions are never
overwritten.

An assertion is keyed by a hash of what it states and where: the entity's type
and key, the predicate, the value (a relation's target key), the target's type
and the start of the quote. A digest reads a vertex's own fields only, so
``subject_type``, ``subject_key``, ``object_type`` and a relation's ``value``
repeat as fields what the edges say, as it was stated. On a maintained manifest
an assertion is a member of its record, keyed under it.
"""

from __future__ import annotations

from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.semantics import PropertySemantics, Semantics
from graflo.architecture.schema.vertex import (
    Property,
    PropertyMerge,
    PropertyType,
    Vertex,
)

from ..iris import (
    PROV_ACTIVITY,
    PROV_AGENT,
    PROV_ENDED_AT,
    PROV_ENTITY,
    PROV_GENERATED_AT,
    PROV_STARTED_AT,
    PROV_WAS_ATTRIBUTED_TO,
    PROV_WAS_DERIVED_FROM,
    PROV_WAS_GENERATED_BY,
    RDF_OBJECT,
    RDF_PREDICATE,
    RDF_STATEMENT,
    RDF_SUBJECT,
    RDFS_LABEL,
    SCHEMA_MENTIONS,
    SOSA_SENSOR,
    TIME_HAS_BEGINNING,
    TIME_HAS_END,
)

SOURCE_RECORD = "SourceRecord"
AGENT = "Agent"
ACTIVITY = "Activity"
ASSERTION = "Assertion"

SOURCE_RECORD_ID = "source_record_id"
SOURCE_URI = "source_uri"
MEDIA_TYPE = "media_type"
CONTENT_HASH = "content_hash"
WRITTEN_AT = "written_at"
RETRIEVED_AT = "retrieved_at"
LAKE_KEY = "lake_key"
LAKE_POINTER = "lake_pointer"
ROLE = "role"

ACTIVITY_ID = "activity_id"
ACTIVITY_KIND = "activity_kind"
STARTED_AT = "started_at"
ENDED_AT = "ended_at"

MENTIONS = "mentions"
DERIVED_FROM = "wasDerivedFrom"
GENERATED_BY = "wasGeneratedBy"
ATTRIBUTED_TO = "wasAttributedTo"
SUBJECT = "subject"
OBJECT = "object"

ASSERTION_ID = "assertion_id"
SUBJECT_TYPE = "subject_type"
SUBJECT_KEY = "subject_key"
OBJECT_TYPE = "object_type"
RECORD_HASH = "record_hash"
MODEL = "model"
SLICE_DIGEST = "slice_digest"
PREDICATE = "predicate"
VALUE = "value"
POLARITY = "polarity"
MODALITY = "modality"
VALID_FROM = "valid_from"
VALID_TO = "valid_to"
GRANULARITY = "granularity"
QUOTE = "quote"
SPAN_START = "span_start"
SPAN_END = "span_end"
BASIS = "basis"

TYPE = "rdf:type"
"""The ``predicate`` of a statement that says its subject exists: ``value`` is its type."""

ASSERTION_KEYED_BY = (
    SUBJECT_TYPE,
    SUBJECT_KEY,
    PREDICATE,
    VALUE,
    OBJECT_TYPE,
    SPAN_START,
)
"""The fields an ``Assertion``'s ``assertion_id`` digests."""

MEMBER_VIA: dict[str, EdgeId] = {ASSERTION: (ASSERTION, SOURCE_RECORD, DERIVED_FROM)}
"""The edge each member type of the vocabulary is reached by from its root.

``Statement.id`` is keyed by it, so a lift places the type nowhere else.
"""


def source_record_vertex() -> Vertex:
    """The record a fact was read from: its address and hash, never its content."""
    return Vertex(
        name=SOURCE_RECORD,
        description=(
            "The record a fact was read from: a document, a message, an API "
            "response, a table row. Carries where the record is and a hash of "
            "what it held, not the content itself; when it was written and when "
            "it was read."
        ),
        semantics=Semantics(iri=PROV_ENTITY, exact_match=[PROV_ENTITY]),
        properties=[
            Property(name=SOURCE_RECORD_ID, type=PropertyType.STRING),
            Property(name=SOURCE_URI, type=PropertyType.STRING),
            Property(name=MEDIA_TYPE, type=PropertyType.STRING),
            Property(name=CONTENT_HASH, type=PropertyType.STRING),
            # When the record itself was written, which is what relative times in
            # its text ("this morning") are read against.
            Property(
                name=WRITTEN_AT,
                type=PropertyType.DATETIME,
                semantics=PropertySemantics(iri=PROV_GENERATED_AT),
            ),
            Property(name=RETRIEVED_AT, type=PropertyType.DATETIME),
            # Where the payload is: an address a lake returned, moved only by
            # a lake rewrite, and a pointer into it.
            Property(name=LAKE_KEY, type=PropertyType.STRING),
            Property(name=LAKE_POINTER, type=PropertyType.STRING),
        ],
        identity=[SOURCE_RECORD_ID],
    )


def agent_vertex() -> Vertex:
    """Who or what acted or measured: a person, a team, a sensor, a system."""
    return Vertex(
        name=AGENT,
        description="Who or what acted or measured.",
        semantics=Semantics(iri=PROV_AGENT, exact_match=[PROV_AGENT, SOSA_SENSOR]),
        properties=[
            Property(name="agent_id", type=PropertyType.STRING),
            Property(
                name="label",
                type=PropertyType.STRING,
                semantics=PropertySemantics(iri=RDFS_LABEL),
            ),
            Property(name="agent_kind", type=PropertyType.STRING),
        ],
        identity=["agent_id"],
    )


def activity_vertex() -> Vertex:
    """A run that produced records or assertions: a pull, an upload, a cast."""
    return Vertex(
        name=ACTIVITY,
        description=(
            "A run that produced records or assertions: a pull from a source, an "
            "upload, a cast of records by a model. When it started and, once it "
            "is over, when it ended."
        ),
        semantics=Semantics(iri=PROV_ACTIVITY, exact_match=[PROV_ACTIVITY]),
        properties=[
            Property(name=ACTIVITY_ID, type=PropertyType.STRING),
            Property(name=ACTIVITY_KIND, type=PropertyType.STRING),
            Property(
                name=STARTED_AT,
                type=PropertyType.DATETIME,
                semantics=PropertySemantics(iri=PROV_STARTED_AT),
            ),
            # Unset while the run is open.
            Property(
                name=ENDED_AT,
                type=PropertyType.DATETIME,
                semantics=PropertySemantics(iri=PROV_ENDED_AT),
            ),
            # Of a cast: the model that read the records, and the digest of the
            # schema slice it was given.
            Property(name=MODEL, type=PropertyType.STRING),
            Property(name=SLICE_DIGEST, type=PropertyType.STRING),
        ],
        identity=[ACTIVITY_ID],
    )


def assertion_vertex() -> Vertex:
    """One statement a record makes: one triple, with its quote, time and mood."""
    string = PropertyType.STRING
    return Vertex(
        name=ASSERTION,
        description=(
            "One statement a record makes, one triple: the entity it is about "
            "(subject), the property or relation stated (predicate), and a "
            "property's value or a relation's target (object). With the quote it "
            "was read from, when it says the fact holds, whether it reports "
            "something done, planned or uncertain, whether it denies it, and how "
            "it was obtained."
        ),
        semantics=Semantics(iri=RDF_STATEMENT, exact_match=[RDF_STATEMENT]),
        properties=[
            Property(name=ASSERTION_ID, type=string),
            # The entity's type and key as stated; the `subject` edge names it.
            Property(name=SUBJECT_TYPE, type=string),
            Property(name=SUBJECT_KEY, type=string),
            Property(
                name=PREDICATE,
                type=string,
                semantics=PropertySemantics(iri=RDF_PREDICATE),
            ),
            # A property's value as text, read back as the property's type; a
            # relation's target key as stated, whose vertex the `object` edge names.
            Property(name=VALUE, type=string),
            # A relation's target type; absent on a property.
            Property(name=OBJECT_TYPE, type=string),
            # `stated` or `denied`.
            Property(name=POLARITY, type=string),
            # `actual`, `planned` or `hedged`.
            Property(name=MODALITY, type=string),
            Property(
                name=VALID_FROM,
                type=PropertyType.DATETIME,
                semantics=PropertySemantics(iri=TIME_HAS_BEGINNING),
            ),
            Property(
                name=VALID_TO,
                type=PropertyType.DATETIME,
                semantics=PropertySemantics(iri=TIME_HAS_END),
            ),
            # `instant`, `day`, `week`, `month` or `year`.
            Property(name=GRANULARITY, type=string),
            Property(name=QUOTE, type=string),
            Property(name=SPAN_START, type=PropertyType.INT),
            Property(name=SPAN_END, type=PropertyType.INT),
            # `extracted` (read from text by a model), `confirmed` (by a
            # person) or `recorded` (by a system of record).
            Property(name=BASIS, type=string),
            # The `content_hash` of the record's version it was read from.
            Property(name=RECORD_HASH, type=string),
        ],
        identity=[ASSERTION_ID],
        hash_identity_properties=list(ASSERTION_KEYED_BY),
    )


def grounded_edge(
    source: str,
    target: str,
    relation: str,
    iri: str,
    description: str,
    *,
    properties: list[Property] | None = None,
    merge: PropertyMerge = "union",
) -> Edge:
    """A directed edge grounded in one IRI, as every aspect edge is."""
    return Edge(
        source=source,
        target=target,
        relation=relation,
        directed=True,
        description=description,
        semantics=Semantics(iri=iri, exact_match=[iri]),
        properties=list(properties or []),
        merge=merge,
    )


def derived_from_edge(source: str) -> Edge:
    """``<source> -wasDerivedFrom-> SourceRecord``."""
    return grounded_edge(
        source,
        SOURCE_RECORD,
        DERIVED_FROM,
        PROV_WAS_DERIVED_FROM,
        "What this fact was read from.",
    )


def generated_by_edge() -> Edge:
    """``SourceRecord -wasGeneratedBy-> Activity``: the run behind the current version.

    One target per record (``merge: replace``): a record folds its versions,
    and each version is generated by one run.
    """
    return grounded_edge(
        SOURCE_RECORD,
        ACTIVITY,
        GENERATED_BY,
        PROV_WAS_GENERATED_BY,
        "The run that produced this record's current version.",
        merge="replace",
    )


def stated_by_edge() -> Edge:
    """``Assertion -wasGeneratedBy-> Activity``: the cast that read the statement.

    One target per assertion (``merge: replace``): a cast that reads the same
    statement again takes it over.
    """
    return grounded_edge(
        ASSERTION,
        ACTIVITY,
        GENERATED_BY,
        PROV_WAS_GENERATED_BY,
        "The run that read this statement from its record.",
        merge="replace",
    )


def confirmed_by_edge() -> Edge:
    """``Assertion -wasAttributedTo-> Agent``: who confirmed the statement.

    One target per assertion (``merge: replace``): a later confirmation takes
    it over.
    """
    return grounded_edge(
        ASSERTION,
        AGENT,
        ATTRIBUTED_TO,
        PROV_WAS_ATTRIBUTED_TO,
        "Who confirmed this statement.",
        merge="replace",
    )


def mentions_edge(target: str) -> Edge:
    """``SourceRecord -mentions-> <target>``."""
    return grounded_edge(
        SOURCE_RECORD,
        target,
        MENTIONS,
        SCHEMA_MENTIONS,
        "An entity this record names.",
    )


def subject_edge(target: str) -> Edge:
    """``Assertion -subject-> <target>``: the vertex stated, or a relation's source."""
    return grounded_edge(
        ASSERTION,
        target,
        SUBJECT,
        RDF_SUBJECT,
        "The vertex this statement is about, or the source of the relation it states.",
    )


def object_edge(target: str) -> Edge:
    """``Assertion -object-> <target>``: the target of a stated relation."""
    return grounded_edge(
        ASSERTION,
        target,
        OBJECT,
        RDF_OBJECT,
        "The target of the relation this statement states.",
    )


def attributed_to_edge() -> Edge:
    """``SourceRecord -wasAttributedTo-> Agent``, with the agent's role on the edge."""
    return grounded_edge(
        SOURCE_RECORD,
        AGENT,
        ATTRIBUTED_TO,
        PROV_WAS_ATTRIBUTED_TO,
        "Who or what produced this record, and in which role.",
        properties=[Property(name=ROLE, type=PropertyType.STRING)],
    )


__all__ = [
    "ACTIVITY",
    "ACTIVITY_ID",
    "ACTIVITY_KIND",
    "AGENT",
    "ASSERTION",
    "ASSERTION_ID",
    "ASSERTION_KEYED_BY",
    "ATTRIBUTED_TO",
    "BASIS",
    "CONTENT_HASH",
    "DERIVED_FROM",
    "ENDED_AT",
    "GENERATED_BY",
    "GRANULARITY",
    "MEDIA_TYPE",
    "MEMBER_VIA",
    "MENTIONS",
    "MODALITY",
    "MODEL",
    "OBJECT",
    "OBJECT_TYPE",
    "POLARITY",
    "PREDICATE",
    "QUOTE",
    "RECORD_HASH",
    "RETRIEVED_AT",
    "ROLE",
    "SLICE_DIGEST",
    "SOURCE_RECORD",
    "SOURCE_RECORD_ID",
    "SOURCE_URI",
    "SPAN_END",
    "SPAN_START",
    "STARTED_AT",
    "SUBJECT",
    "SUBJECT_KEY",
    "SUBJECT_TYPE",
    "TYPE",
    "VALID_FROM",
    "VALID_TO",
    "VALUE",
    "WRITTEN_AT",
    "activity_vertex",
    "agent_vertex",
    "assertion_vertex",
    "attributed_to_edge",
    "confirmed_by_edge",
    "derived_from_edge",
    "generated_by_edge",
    "grounded_edge",
    "mentions_edge",
    "object_edge",
    "source_record_vertex",
    "stated_by_edge",
    "subject_edge",
]
