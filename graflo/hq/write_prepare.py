"""What a batch becomes before a backend sees it, without a connection.

Every write of a cast batch runs the same steps: derived properties are set,
generated identities minted, documents with no identity value dropped, and
logical names translated to the names the target stores. They read the schema
and the target flavor only, so the upsert writer and any other writer of the
same graph run them identically.
"""

from __future__ import annotations

import logging
from typing import Any

from pydantic import BaseModel, ConfigDict

from graflo.architecture.evolution.sanitize import with_physical_names
from graflo.architecture.schema import EdgeRuntime, Schema, SchemaDBAware
from graflo.architecture.schema.derive import derive_properties
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.identity_blank import blank_key
from graflo.architecture.schema.identity_digest import (
    ensure_digest_identities_on_docs,
)
from graflo.architecture.schema.identity_uuid import (
    ensure_assigned_uuids_on_docs,
    validate_uuid_typed_identity_properties,
)
from graflo.architecture.schema.physical_keys import PhysicalKeys
from graflo.onto import DBType
from graflo.util.typed_values import IdentityKeyError, typed_key

logger = logging.getLogger(__name__)

CYPHER_FLAVORS = frozenset(
    {DBType.NEO4J, DBType.MEMGRAPH, DBType.FALKORDB, DBType.GRAFEO, DBType.HYDRADB}
)


class UnnamedRelationError(ValueError):
    """Edges whose relation is read from the data carry none, for a target that names every relationship."""


def stored_relation_name(
    ctx: WriteContext, edge: Edge, relation: str | None
) -> str | None:
    """The relation name the target stores *edge*'s rows of the concrete *relation* under."""
    runtime = ctx.db_aware.edge_config.runtime(edge)
    if ctx.flavor in CYPHER_FLAVORS:
        return runtime.db_profile.edge_relation_name(
            (edge.source, edge.target, relation), default_relation=relation
        )
    if ctx.flavor == DBType.TIGERGRAPH:
        return runtime.relation_name
    return relation


def require_relation_name(
    ctx: WriteContext, edge: Edge, relation: str | None, rows: int
) -> None:
    """Refuse *rows* of *edge* a Cypher target cannot type.

    A relationship there needs a type. Rows of an edge whose relation is read
    from the data, from records whose relation field is null, have none,
    unless the profile names one for the edge.

    Raises:
        UnnamedRelationError: *rows* is positive and the target stores no name.
    """
    if (
        rows
        and ctx.flavor in CYPHER_FLAVORS
        and stored_relation_name(ctx, edge, relation) is None
    ):
        raise UnnamedRelationError(
            f"edge {edge.source} -> {edge.target}: {rows} rows have no relation "
            "(their records' relation field is null), and a "
            f"{ctx.flavor.value} relationship needs a type; give those records "
            "a relation, or leave them out"
        )


class WriteContext(BaseModel):
    """The schema resolved for one target flavor, with its stored names.

    Built from the flavor alone: no connection is opened.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    named_schema: Schema
    db_aware: SchemaDBAware
    keys: PhysicalKeys
    flavor: DBType

    @classmethod
    def for_flavor(cls, schema: Schema, flavor: DBType) -> WriteContext:
        """Resolve *schema* for *flavor*, physical names filled in as DDL declares them."""
        named = with_physical_names(schema, flavor)
        return cls(
            named_schema=named,
            db_aware=named.resolve_db_aware(flavor),
            keys=PhysicalKeys(named.db_profile),
            flavor=flavor,
        )


class StoredVertices(BaseModel):
    """One vertex type's documents as the target stores them."""

    docs: list[dict[str, Any]]
    class_name: str
    match_keys: list[str]
    union_properties: tuple[str, ...]


class StoredEdges(BaseModel):
    """One concrete edge's rows as the target stores them."""

    docs: list[Any]
    source_class: str
    target_class: str
    relation_name: str | None
    match_keys_source: tuple[str, ...]
    match_keys_target: tuple[str, ...]
    collection_name: str | None
    merge_properties: tuple[str, ...] | None
    union_properties: tuple[str, ...]


# -- vertices ---------------------------------------------------------------


def prepare_vertices(ctx: WriteContext, vcol: str, data: list[dict]) -> list[dict]:
    """Set derived properties and generated identities on *data*; return what can be written.

    *data* is changed in place. Documents with none of their vertex's identity
    fields are left out of the result.
    """
    derive_vertex_properties(ctx, vcol, data)
    mint_identities(ctx, vcol, data)
    return drop_unkeyed(ctx, vcol, data)


def derive_vertex_properties(ctx: WriteContext, vcol: str, data: list[dict]) -> None:
    """Set *vcol*'s derived properties on every document, overwriting a stated value."""
    vertex = ctx.db_aware.vertex_config.logical._get_vertex_by_name(vcol)
    if vertex.derived_properties:
        for doc in data:
            derive_properties(vertex, doc)


def mint_identities(ctx: WriteContext, vcol: str, data: list[dict]) -> None:
    """Fill *vcol*'s generated identity on *data*, by its identity mode.

    ``hash`` vertices get their digest and ``assigned`` vertices a uuid4, each
    only where no value is set (the cast normally sets both). A ``blank``
    vertex keeps the key the cast derived from its record; one that comes
    without a key, from a container no cast built, gets the key of its own
    fields (:func:`~graflo.architecture.schema.identity_blank.blank_key`). A natural identity is never invented: UUID-typed identity
    fields are validated instead.

    Raises:
        ValueError: A UUID-typed identity value that is not a UUID.
    """
    vc = ctx.db_aware.vertex_config
    _, preferred = default_and_preferred(ctx, vcol)
    if vc.is_hash_identity(vcol):
        vertex = vc.logical._get_vertex_by_name(vcol)
        ensure_digest_identities_on_docs(data, vertex, preferred_field=preferred)
    elif vc.is_assigned(vcol):
        ensure_assigned_uuids_on_docs(data, preferred_field=preferred)
    elif vc.is_blank(vcol):
        for doc in data:
            if doc.get(preferred) is None or doc.get(preferred) == "":
                doc[preferred] = blank_key(vc.logical._get_vertex_by_name(vcol), doc)
    else:
        vertex = vc.logical._get_vertex_by_name(vcol)
        for doc in data:
            validate_uuid_typed_identity_properties(doc, vertex)
    mirror_default_identity(ctx, vcol, data)


def drop_unkeyed(ctx: WriteContext, vcol: str, data: list[dict]) -> list[dict]:
    """The documents of *data* that carry at least one identity value.

    A document with no key cannot be upserted: every backend would either
    invent one or fold the batch onto a single keyless vertex. It usually means
    the resource references the vertex rather than owning it.
    """
    identity_properties = ctx.db_aware.vertex_config.identity_properties(vcol)
    if not identity_properties:
        return data
    writable = [
        doc for doc in data if any(doc.get(f) is not None for f in identity_properties)
    ]
    dropped = len(data) - len(writable)
    if dropped:
        logger.warning(
            "Skipped %s '%s' document(s) with no identity value for %s; "
            "they cannot be upserted. Mark the step lookup_only if the "
            "resource only references this vertex.",
            dropped,
            vcol,
            identity_properties,
        )
    return writable


def default_and_preferred(ctx: WriteContext, vcol: str) -> tuple[str, str]:
    """The flavor's default key field and *vcol*'s first identity property.

    The default is ``_key`` on Arango and ``id`` elsewhere; a vertex without
    identity properties is keyed on the default itself.
    """
    identity_properties = ctx.db_aware.vertex_config.identity_properties(vcol)
    default_field = "_key" if ctx.flavor == DBType.ARANGO else "id"
    return default_field, identity_properties[
        0
    ] if identity_properties else default_field


def mirror_default_identity(ctx: WriteContext, vcol: str, data: list[dict]) -> None:
    """Set the flavor's default key field from *vcol*'s identity.

    On ArangoDB, ``_key`` is derived from the whole identity
    (:func:`graflo.db.arango.keys.vertex_key`) in every identity mode and
    replaces a value already there, because edges derive it the same way from
    their endpoints. Elsewhere, a generated identity's first value is copied
    into ``id`` only when *vcol* declares a property ``id``, and never over a
    value already there: the writer adds no field the schema does not declare,
    which a backend with typed vertex types would reject.
    """
    vc = ctx.db_aware.vertex_config
    if ctx.flavor == DBType.ARANGO:
        fields = vc.identity_properties(vcol)
        if not fields or "_key" in fields:
            return
        # Deferred: importing the ArangoDB package loads its driver.
        from graflo.db.arango.keys import vertex_key

        for doc in data:
            key = vertex_key([doc.get(f) for f in fields])
            if key is None:
                doc.pop("_key", None)
            else:
                doc["_key"] = key
        return
    if not (vc.is_hash_identity(vcol) or vc.is_assigned(vcol) or vc.is_blank(vcol)):
        return
    default_field, preferred = default_and_preferred(ctx, vcol)
    if default_field == preferred:
        return
    if default_field not in {f.name for f in vc.properties(vcol)}:
        return
    for doc in data:
        value = doc.get(preferred)
        if value is not None and value != "" and default_field not in doc:
            doc[default_field] = value


def union_properties(ctx: WriteContext, vcol: str) -> tuple[str, ...]:
    """Logical names of *vcol*'s ``merge: union`` fields."""
    return tuple(
        f.name
        for f in ctx.db_aware.vertex_config.properties(vcol)
        if f.merge == "union"
    )


def project_vertices(
    ctx: WriteContext, vcol: str, docs: list[dict[str, Any]]
) -> StoredVertices:
    """*docs* of *vcol*, with the storage name, key and union fields, as stored."""
    vc = ctx.db_aware.vertex_config
    keys = ctx.keys
    return StoredVertices(
        docs=keys.vertex_docs(vcol, docs),
        class_name=vc.vertex_dbname(vcol),
        match_keys=keys.vertex_properties(vcol, vc.identity_properties(vcol)),
        union_properties=tuple(
            keys.vertex_properties(vcol, list(union_properties(ctx, vcol)))
        ),
    )


# -- edges ------------------------------------------------------------------


def unordered_endpoints(edge: Edge) -> bool:
    """Whether *edge*'s two ends are interchangeable: undirected, one type at both."""
    return not edge.directed and edge.source == edge.target


def canonical_endpoint_order(edge: Edge, identity: list[str], rows: list) -> list:
    """*rows* of *edge*, each with its lesser end first, if the ends are interchangeable.

    An undirected edge between one type stores ``(a, b)`` and ``(b, a)`` as one
    edge only when every write orients it the same way: the end whose
    :func:`~graflo.util.typed_values.typed_key` over *identity* sorts first is
    the source. A row whose ends cannot be keyed is left as it is.
    """
    if not unordered_endpoints(edge):
        return rows
    ordered: list = []
    for row in rows:
        source, target = row[0], row[1]
        try:
            swap = typed_key(target.get(f) for f in identity) < typed_key(
                source.get(f) for f in identity
            )
        except IdentityKeyError:
            swap = False
        ordered.append((target, source, *row[2:]) if swap else row)
    return ordered


def edge_union_properties(edge: Edge) -> list[str]:
    """Logical names of *edge*'s ``merge: union`` fields."""
    return [f.name for f in edge.properties if f.merge == "union"]


def project_edge_docs(
    ctx: WriteContext, docs: list, relation: str | None, runtime: EdgeRuntime
) -> tuple[list, str | None]:
    """*docs* of one concrete relation, and the relation name the target stores.

    Cypher targets take the relationship type the profile names for the
    relation. TigerGraph keeps one edge type and, when configured, stores an
    extracted relation as an edge property.
    """
    if ctx.flavor in CYPHER_FLAVORS:
        require_relation_name(ctx, runtime.edge, relation, len(docs))
        return docs, stored_relation_name(ctx, runtime.edge, relation)
    if ctx.flavor != DBType.TIGERGRAPH:
        return docs, relation

    relation_name = runtime.relation_name
    relation_field = runtime.effective_relation_field
    if not runtime.store_extracted_relation_as_weight or relation_field is None:
        return docs, relation_name
    projected: list = []
    for source_doc, target_doc, weight in docs:
        next_weight = dict(weight)
        if relation is not None:
            next_weight[relation_field] = relation
        projected.append((source_doc, target_doc, next_weight))
    return projected, relation_name


def project_edges(
    ctx: WriteContext, edge: Edge, relation: str | None, docs: list
) -> StoredEdges:
    """Rows of *edge* under the concrete *relation*, with everything a target needs, as stored."""
    vc = ctx.db_aware.vertex_config
    ec = ctx.db_aware.edge_config
    keys = ctx.keys
    runtime = ec.runtime(edge)
    merge = ec.relationship_merge_property_names(edge)
    data, relation_name = project_edge_docs(ctx, docs, relation, runtime)
    return StoredEdges(
        docs=keys.edge_triples(edge.edge_id, edge.source, edge.target, data),
        source_class=vc.vertex_dbname(edge.source),
        target_class=vc.vertex_dbname(edge.target),
        relation_name=relation_name,
        match_keys_source=tuple(
            keys.vertex_properties(edge.source, vc.identity_properties(edge.source))
        ),
        match_keys_target=tuple(
            keys.vertex_properties(edge.target, vc.identity_properties(edge.target))
        ),
        collection_name=runtime.storage_name(),
        merge_properties=tuple(keys.edge_properties(edge.edge_id, merge))
        if merge
        else None,
        union_properties=tuple(
            keys.edge_properties(edge.edge_id, edge_union_properties(edge))
        ),
    )
