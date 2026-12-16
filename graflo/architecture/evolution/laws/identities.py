"""The laws of the identities ops: how each applies, what it writes and reads, how it is undone."""

from __future__ import annotations

import logging
from typing import Any, NamedTuple

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.identity_funnel import IdentityFunnel
from graflo.architecture.schema.vertex import SecondaryIdentity, Vertex

from .. import ops
from ..canonicalize import canonical_payload
from ..footprint import (
    PROPERTY,
    RelationAliases,
    Slot,
    _edge_triple_writes,
    _reads_profile,
    property_slot,
    relation_slot,
    vertex_slot,
)
from ..identity import SYNTHETIC_ID_FIELD, _matches_selector
from ..ops import (
    AddSecondaryIdentitiesOp,
    EdgeIdentitiesEntry,
    IdentityReplacement,
    IdentityTarget,
    ManifestOp,
    RemoveSecondaryIdentitiesOp,
    ReplaceEdgeIdentitiesOp,
    ReplaceIdentityOp,
)
from ..refusal_subjects import edge_subject, names, prop_subject
from ..refusal_subjects import edges as edge_subjects
from . import register
from ._shared import _cascade, _edges, _vertex, _vertices

logger = logging.getLogger(__name__)


def _replace_identity_writes(
    op: ops.ReplaceIdentityOp, base: GraphManifest | None
) -> set[Slot]:
    # Identity is a property of the vertex as a whole, not of one field, so
    # two sides re-keying the same vertex must collide even when they name
    # entirely different fields.
    slots: set[Slot] = set()
    for vertex, replacement in op.replacements.items():
        slot = vertex_slot(vertex)
        slots.add((*slot, "identity"))
        if replacement.retire == "demote":
            # The retired key becomes a secondary identity, with its index.
            slots |= {(*slot, "secondary"), (*slot, "index")}
        current = _vertex(base, vertex)
        if current is None:
            continue
        if current.secondary_identities:
            # A lookup key the new identity restates is dropped.
            slots.add((*slot, "secondary"))
        schema = base.graph_schema if base is not None else None
        if schema is not None and vertex in schema.db_profile.vertex_indexes:
            # The old identity's indexes are dropped.
            slots.add((*slot, "index"))
        if replacement.retire == "drop":
            # The old key's fields are removed, cascade and all.
            dropped = {property_slot(vertex, field) for field in current.identity}
            slots |= dropped | _cascade(base, dropped)
        if replacement.endpoints == "pin_to_retired":
            # Repoints the edge steps that match the vertex on its identity.
            slots |= _cascade(base, {(*slot, "identity")})
    return slots


def _add_secondary_identities_writes(
    op: ops.AddSecondaryIdentitiesOp, base: GraphManifest | None
) -> set[Slot]:
    # A secondary identity carries a derived index in the vertex's indexes.
    return {
        (*vertex_slot(vertex), part)
        for vertex in op.additions
        for part in ("secondary", "index")
    }


def _remove_secondary_identities_writes(
    op: ops.RemoveSecondaryIdentitiesOp,
    base: GraphManifest | None,
) -> set[Slot]:
    return {
        (*vertex_slot(vertex), part)
        for vertex in op.removals
        for part in ("secondary", "index")
    }


@_reads_profile
def _remove_secondary_identities_reads(
    op: ops.RemoveSecondaryIdentitiesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    """The fields of each key withdrawn: a property a key names cannot be removed.

    A key addressed by name is resolved against *base*.
    """
    vertices = _vertices(base) if base is not None else {}
    reads: set[Slot] = set()
    for name, selectors in op.removals.items():
        vertex = vertices.get(name)
        for selector in selectors:
            if isinstance(selector, list):
                fields = set(selector)
            elif vertex is None:
                continue
            else:
                count = len(vertex.secondary_identities)
                fields = {
                    field
                    for entry in vertex.secondary_identities
                    if _matches_selector(entry, selector, count)
                    for field in entry.properties
                }
            reads |= {property_slot(name, field) for field in fields}
    return reads


_ENDPOINT_TOKENS = frozenset({"source", "target", "relation"})


def _key_property_reads(vertex: str, fields: list[str]) -> set[Slot]:
    """A keying field, and its type: an identity property may not become a list."""
    reads: set[Slot] = set()
    for field in fields:
        reads |= {property_slot(vertex, field), (*property_slot(vertex, field), "type")}
    return reads


def _identity_target_properties(target: Any) -> list[str]:
    if isinstance(target, ops.NaturalIdentityTarget):
        return list(target.identity)
    if isinstance(target, ops.HashIdentityTarget):
        return list(target.hash_from)
    if isinstance(target, ops.FunnelIdentityTarget):
        return [
            field
            for branch in target.funnel.branches
            for field in [*branch.properties, *(branch.when_all_present or [])]
        ]
    return []


def _replace_edge_identities_reads(
    op: ops.ReplaceEdgeIdentitiesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for entry in op.edges:
        reads |= {vertex_slot(entry.source), vertex_slot(entry.target)}
        tokens = {token for key in entry.identities for token in key}
        if entry.relation is not None and tokens - _ENDPOINT_TOKENS:
            reads.add((*relation_slot(entry.relation), PROPERTY))
    return reads


@_reads_profile
def _replace_identity_reads(
    op: ops.ReplaceIdentityOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for vertex, replacement in op.replacements.items():
        reads |= _key_property_reads(
            vertex, _identity_target_properties(replacement.to)
        )
        # Whether it drops a lookup key or an index depends on which exist, so
        # one added beside it meets it here.
        slot = vertex_slot(vertex)
        reads |= {(*slot, "secondary"), (*slot, "index")}
    return reads


@_reads_profile
def _add_secondary_identities_reads(
    op: ops.AddSecondaryIdentitiesOp,
    base: GraphManifest | None,
    aliases: RelationAliases | None,
) -> set[Slot]:
    reads: set[Slot] = set()
    for vertex, entries in op.additions.items():
        for entry in entries:
            reads |= _key_property_reads(vertex, list(entry.properties))
    return reads


def _invert_add_secondary_identities(
    op: AddSecondaryIdentitiesOp, _manifest: GraphManifest
) -> ManifestOp | None:
    removals: dict[str, list[str]] = {}
    for name, entries in op.additions.items():
        names = [entry.name for entry in entries if entry.name]
        if len(names) != len(entries):
            return None  # unnamed entries cannot be addressed for removal
        removals[name] = names
    return RemoveSecondaryIdentitiesOp(removals=removals)


def _invert_remove_secondary_identities(
    op: RemoveSecondaryIdentitiesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore the withdrawn entries, resolving selectors the way the forward op does.

    A selector is a name, a field list, or the bare ``secondary`` shorthand;
    only the forward op's matcher knows all three, so it is reused rather than
    re-implemented against names alone.
    """
    from ..identity import _matches_selector

    vertices = _vertices(manifest)
    additions: dict[str, list[Any]] = {}
    for name, selectors in op.removals.items():
        vertex = vertices.get(name)
        if vertex is None:
            return None
        declared = len(vertex.secondary_identities)
        present: list[Any] = []
        for selector in selectors:
            matched = [
                entry
                for entry in vertex.secondary_identities
                if _matches_selector(entry, selector, declared)
            ]
            if len(matched) != 1:
                return None
            if matched[0] not in present:
                present.append(matched[0])
        additions[name] = present
    return AddSecondaryIdentitiesOp(additions=additions) if additions else None


def _invert_replace_edge_identities(
    op: ReplaceEdgeIdentitiesOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each edge's prior uniqueness keys from the pre-state.

    Partial by design: ``Edge.finish_init`` folds every non-endpoint identity
    token into ``properties``, and no single op both restores the keys and
    removes those properties. A new key naming a token that is neither an
    endpoint nor an existing property therefore has no inverse; returning
    ``None`` says so rather than restoring the keys and leaving the property.
    """
    existing = {(e.source, e.target, e.relation): e for e in _edges(manifest)}
    entries: list[EdgeIdentitiesEntry] = []
    for entry in op.edges:
        edge = existing.get(entry.edge_id())
        if edge is None:
            return None
        declared = {field.name for field in edge.properties} | {"source", "target"}
        if any(token not in declared for key in entry.identities for token in key):
            return None
        entries.append(
            EdgeIdentitiesEntry(
                source=entry.source,
                target=entry.target,
                relation=entry.relation,
                identities=[list(key) for key in edge.identities],
            )
        )
    return ReplaceEdgeIdentitiesOp(edges=entries)


def _invert_replace_identity(
    op: ReplaceIdentityOp, manifest: GraphManifest
) -> ManifestOp | None:
    """Restore each vertex's prior identity policy, read from the pre-state."""
    from ..autogenerate import _identity_target

    vertices = _vertices(manifest)
    restored: dict[str, dict[str, Any]] = {}
    for name, spec in op.replacements.items():
        vertex = vertices.get(name)
        if vertex is None:
            return None
        if spec.retire != "keep":
            # Demotion and dropping mutate secondary identities and properties
            # too; restoring only the primary key would leave the rest changed.
            return None
        restored[name] = {"to": _identity_target(vertex), "retire": "keep"}
    return ReplaceIdentityOp(replacements=restored) if restored else None


#: Name given to a demoted identity when the op does not supply ``retire_as``.
DEFAULT_RETIRED_IDENTITY_NAME = "retired_identity"


class _TargetState(NamedTuple):
    """Resolved identity properties and flags for an :class:`IdentityTarget`."""

    identity: list[str]
    blank: bool
    assigned: bool
    hash_properties: list[str]
    funnel: IdentityFunnel | None


def _target_state(target: IdentityTarget) -> _TargetState:
    """Identity properties and mode flags for *target*."""
    if target.mode == "natural":
        return _TargetState(list(target.identity), False, False, [], None)
    if target.mode == "hash":
        return _TargetState(
            [SYNTHETIC_ID_FIELD], False, False, list(target.hash_from), None
        )
    if target.mode == "funnel":
        return _TargetState([target.digest_property], False, False, [], target.funnel)
    if target.mode == "assigned":
        return _TargetState([SYNTHETIC_ID_FIELD], False, True, [], None)
    return _TargetState([SYNTHETIC_ID_FIELD], True, False, [], None)


def _is_noop(
    vertex: Vertex,
    *,
    mode: str,
    identity: list[str],
    hash_properties: list[str],
    funnel: IdentityFunnel | None = None,
) -> bool:
    # ``funnel`` and ``hash`` targets both resolve to identity mode ``hash``, so
    # the funnel itself has to be compared to tell a no-op from a real change.
    # Digest inputs are compared as sets: their order does not reach the key.
    resolved_mode = "hash" if mode == "funnel" else mode
    return (
        vertex.identity_mode == resolved_mode
        and _funnel_payload(vertex.identity_funnel) == _funnel_payload(funnel)
        and list(vertex.identity) == identity
        and sorted(vertex.hash_identity_properties) == sorted(hash_properties)
    )


def _funnel_payload(funnel: IdentityFunnel | None) -> Any:
    return None if funnel is None else canonical_payload(funnel)


def _require_properties_exist(vertex: Vertex, required: list[str]) -> None:
    """Refuse to key a vertex on properties it does not declare.

    ``Vertex.set_identity`` would silently synthesise them as ``type=None`` fields,
    which makes an empty column the primary key — a footgun worth an error.
    """
    if not required:
        return
    declared = {field.name for field in vertex.properties}
    missing = [name for name in required if name not in declared]
    if missing:
        raise OpRefusal(
            f"replace_identity: vertex '{vertex.name}' does not declare "
            f"{missing}; add them with AddVertexPropertiesOp before making them "
            "the identity",
            check="unknown-property",
            subjects=names(prop_subject(vertex.name, name) for name in missing),
        )


def _resolve_retire_policy(
    vertex: Vertex,
    spec: IdentityReplacement,
    *,
    old_identity: list[str],
    new_identity: list[str],
    new_is_blank: bool,
) -> str:
    """Downgrade ``demote`` where demotion is meaningless or forbidden."""
    if spec.retire != "demote":
        return spec.retire

    if new_is_blank:
        raise OpRefusal(
            f"replace_identity: vertex '{vertex.name}' cannot demote its old identity "
            "when the new mode is blank — a blank vertex has no source-visible key and "
            "cannot declare secondary_identities. Use retire: keep or retire: drop",
            check="invalid-op",
            subjects=(vertex.name,),
        )
    if vertex.identity_mode != "natural":
        logger.warning(
            "replace_identity: vertex %r had a synthetic %s identity; demoting %s "
            "would create a lookup key no source carries. Retiring as 'keep' instead.",
            vertex.name,
            vertex.identity_mode,
            old_identity,
        )
        return "keep"
    if frozenset(old_identity) == frozenset(new_identity):
        logger.warning(
            "replace_identity: vertex %r keeps the same identity property-set %s; "
            "demotion skipped (it would restate the primary identity).",
            vertex.name,
            old_identity,
        )
        return "keep"
    return "demote"


def _demoted_secondary_identities(
    vertex: Vertex, spec: IdentityReplacement, old_identity: list[str]
) -> tuple[list[SecondaryIdentity], str]:
    """Existing secondary identities plus the retired one; returns its resolved name."""
    old_field_set = frozenset(old_identity)
    requested = spec.retire_as or DEFAULT_RETIRED_IDENTITY_NAME

    for entry in vertex.secondary_identities:
        if entry.field_set == old_field_set:
            # Already declared as a lookup key — reuse it rather than duplicating.
            return list(vertex.secondary_identities), entry.name or requested
        if entry.name == requested:
            raise OpRefusal(
                f"replace_identity: vertex '{vertex.name}' already declares a "
                f"secondary identity named '{requested}' with fields "
                f"{entry.properties}; pass a different retire_as",
                check="name-collision",
                subjects=(prop_subject(vertex.name, requested),),
            )

    retired = SecondaryIdentity(name=requested, properties=list(old_identity))
    return [*vertex.secondary_identities, retired], requested


def _drop_promoted_secondary_identities(
    vertex_name: str,
    secondary_identities: list[SecondaryIdentity],
    new_identity: list[str],
) -> list[SecondaryIdentity]:
    """Drop lookup keys that the replacement promotes to the primary identity.

    ``Vertex._validated_secondary_identities`` rejects a secondary identity that
    restates the primary, so a set which *becomes* the new identity has to go. It is
    not a loss: the primary identity is already the strongest lookup path.
    """
    new_field_set = frozenset(new_identity)
    kept: list[SecondaryIdentity] = []
    for entry in secondary_identities:
        if entry.field_set == new_field_set:
            logger.debug(
                "replace_identity: vertex %r secondary identity %r is now the primary "
                "identity; dropping the redundant declaration",
                vertex_name,
                entry.name,
            )
            continue
        kept.append(entry)
    return kept


def _replaced_vertex(
    vertex: Vertex,
    *,
    identity: list[str],
    blank: bool,
    assigned: bool,
    hash_properties: list[str],
    secondary_identities: list[SecondaryIdentity],
    funnel: IdentityFunnel | None = None,
) -> Vertex:
    """Rebuild *vertex* with a new identity policy.

    Built through ``model_validate`` rather than field assignment: the identity flags
    are mutually constrained, so a piecewise assignment can trip
    ``Vertex.set_identity`` on an intermediate state that the caller never asked for.
    """
    payload: dict[str, Any] = vertex.to_dict(skip_defaults=False)
    payload["identity"] = identity
    payload["blank"] = blank
    payload["assigned"] = assigned
    payload["hash_identity_properties"] = hash_properties
    payload["identity_funnel"] = (
        funnel.to_dict(skip_defaults=False) if funnel is not None else None
    )
    payload["secondary_identities"] = [
        entry.to_dict(skip_defaults=False) for entry in secondary_identities
    ]
    return Vertex.model_validate(payload)


def _drop_old_identity_indexes(
    manifest: GraphManifest, vertex_name: str, old_identity: list[str]
) -> None:
    """Drop profile indexes that encoded the retired identity's uniqueness."""
    schema = manifest.graph_schema
    if schema is None:
        return
    indexes = schema.db_profile.vertex_indexes.get(vertex_name)
    if not indexes:
        return
    old_field_set = frozenset(old_identity)
    schema.db_profile.vertex_indexes[vertex_name] = [
        index for index in indexes if frozenset(index.properties) != old_field_set
    ]


def apply_replace_identity(manifest: GraphManifest, op: ReplaceIdentityOp) -> None:
    """Replace vertex identity policies and cascade the consequences.

    Mutates *manifest* in place:

    - Rewrites ``identity`` and the identity-mode flags on each named vertex.
    - Applies the retire policy: demote the old field-set to a secondary identity,
      keep it as a plain property, or drop it.
    - Drops ``db_profile`` vertex indexes that encoded the retired identity.
    - With ``endpoints: pin_to_retired``, repoints edge steps that matched the vertex
      on its primary identity at the demoted secondary identity.
    """
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "replace_identity requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    vertex_config = schema.core_schema.vertex_config
    unknown = sorted(set(op.replacements) - vertex_config.vertex_set)
    if unknown:
        raise OpRefusal(
            f"replace_identity: unknown vertices: {unknown}",
            check="unknown-vertex",
            subjects=names(unknown),
        )

    in_use = _selectors_in_use(manifest)
    replacements: dict[str, Vertex] = {}
    dropped_fields: dict[str, list[str]] = {}
    pinned_selectors: dict[str, str] = {}
    retired_indexes: dict[str, list[str]] = {}

    for vertex in vertex_config.vertices:
        spec = op.replacements.get(vertex.name)
        if spec is None:
            continue

        identity, blank, assigned, hash_properties, funnel = _target_state(spec.to)
        if _is_noop(
            vertex,
            mode=spec.to.mode,
            identity=identity,
            hash_properties=hash_properties,
            funnel=funnel,
        ):
            logger.debug(
                "replace_identity: vertex %r already has the requested identity; "
                "skipping",
                vertex.name,
            )
            continue

        if spec.to.mode == "natural":
            required_properties = identity
        elif spec.to.mode == "funnel":
            required_properties = funnel.field_names if funnel else []
        else:
            required_properties = hash_properties
        _require_properties_exist(vertex, required_properties)
        digest_property = identity[0]
        if (
            spec.to.mode in ("hash", "funnel")
            and vertex.identity_mode == "natural"
            and digest_property in vertex.property_names
        ):
            # The digest owns its field: a record's own value there is
            # discarded at cast, so the property's values would be lost silently.
            remedy = (
                "rename the property first, or store the digest elsewhere "
                "with `digest_property`"
                if spec.to.mode == "funnel"
                else "rename the property first"
            )
            raise OpRefusal(
                f"replace_identity: vertex '{vertex.name}' declares a property "
                f"`{digest_property}`, which a {spec.to.mode} identity uses "
                f"for its synthetic key; {remedy}",
                check="name-collision",
                subjects=(prop_subject(vertex.name, digest_property),),
            )

        old_identity = list(vertex.identity)
        retire = _resolve_retire_policy(
            vertex,
            spec,
            old_identity=old_identity,
            new_identity=identity,
            new_is_blank=blank,
        )

        secondary_identities = list(vertex.secondary_identities)
        if retire == "demote":
            secondary_identities, retired_name = _demoted_secondary_identities(
                vertex, spec, old_identity
            )
            if spec.endpoints == "pin_to_retired":
                pinned_selectors[vertex.name] = retired_name
        elif retire == "drop":
            preserved = (
                set(identity)
                | set(hash_properties)
                | set(funnel.field_names if funnel else [])
                | {name for entry in secondary_identities for name in entry.properties}
            )
            to_drop = [name for name in old_identity if name not in preserved]
            if to_drop:
                dropped_fields[vertex.name] = to_drop
        elif spec.endpoints == "pin_to_retired":
            # Unreachable via the op model (validated there); guard the direct-call path.
            raise OpRefusal(
                f"replace_identity: vertex '{vertex.name}' cannot pin endpoints to a "
                "retired identity because demotion did not happen",
                check="invalid-op",
                subjects=(vertex.name,),
            )

        if blank:
            secondary_identities = []
        else:
            secondary_identities = _drop_promoted_secondary_identities(
                vertex.name, secondary_identities, identity
            )

        replacements[vertex.name] = _replaced_vertex(
            vertex,
            identity=identity,
            blank=blank,
            assigned=assigned,
            hash_properties=hash_properties,
            secondary_identities=secondary_identities,
            funnel=funnel,
        )
        _refuse_lost_selectors(
            "replace_identity", vertex, replacements[vertex.name], in_use
        )
        retired_indexes[vertex.name] = old_identity

    if not replacements:
        return

    vertex_config.vertices = tuple(
        replacements.get(vertex.name, vertex) for vertex in vertex_config.vertices
    )

    for vertex_name, old_identity in retired_indexes.items():
        _drop_old_identity_indexes(manifest, vertex_name, old_identity)

    schema.finish_init()

    if pinned_selectors:
        _pin_endpoints(manifest, pinned_selectors)

    if dropped_fields:
        _drop_retired_properties(manifest, dropped_fields)


def _selectors_in_use(manifest: GraphManifest) -> list[tuple[str, str | list[str]]]:
    """Every ``(vertex, selector)`` an edge step or a ``find`` depends on, across resources."""
    from ..rewrite import collect_endpoint_selectors

    if manifest.ingestion_model is None:
        return []
    out: list[tuple[str, str | list[str]]] = []
    for resource in manifest.ingestion_model.resources:
        out.extend(collect_endpoint_selectors(resource.pipeline))
    return out


def _refuse_lost_selectors(
    op: str,
    before: Vertex,
    after: Vertex,
    in_use: list[tuple[str, str | list[str]]],
) -> None:
    """Refuse a change of *before* to *after* under a lookup key still in use.

    A selector in use that resolved to a secondary identity of *before* must
    resolve to the same one on *after*: an edge step or a ``find`` left on a
    key that is gone, or that now names another, no longer loads.
    """
    for used_vertex, selector in in_use:
        if used_vertex != before.name:
            continue
        held = before.secondary_identity(selector)
        if held is not None and after.secondary_identity(selector) != held:
            raise OpRefusal(
                f"{op}: vertex '{before.name}' secondary identity {selector!r} is "
                "still selected by an edge step or a `find`; repoint it before "
                "removing the lookup key",
                check="still-referenced",
                subjects=_selector_subjects(before.name, selector),
            )


def _selector_subjects(vertex_name: str, selector: str | list[str]) -> tuple[str, ...]:
    """Refusal subjects for a secondary-identity selector on *vertex_name*.

    A named selector is the vertex-qualified name; a field-set selector is the
    vertex-qualified fields it lists.
    """
    if isinstance(selector, str):
        return (prop_subject(vertex_name, selector),)
    return names(prop_subject(vertex_name, field) for field in selector)


def apply_add_secondary_identities(
    manifest: GraphManifest, op: AddSecondaryIdentitiesOp
) -> None:
    """Declare alternate lookup keys on existing vertices.

    The derived non-unique index for each new field-set is registered by
    ``Schema.finish_init``; this op does not author indexes directly.
    """
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "add_secondary_identities requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    vertex_config = schema.core_schema.vertex_config
    unknown = sorted(set(op.additions) - vertex_config.vertex_set)
    if unknown:
        raise OpRefusal(
            f"add_secondary_identities: unknown vertices: {unknown}",
            check="unknown-vertex",
            subjects=names(unknown),
        )

    replacements: dict[str, Vertex] = {}
    for vertex in vertex_config.vertices:
        additions = op.additions.get(vertex.name)
        if not additions:
            continue
        if vertex.blank:
            raise OpRefusal(
                f"add_secondary_identities: vertex '{vertex.name}' is blank and has no "
                "source-visible key to match on; secondary identities are not allowed",
                check="not-applicable",
                subjects=(vertex.name,),
            )

        declared = {field.name for field in vertex.properties}
        combined = list(vertex.secondary_identities)
        known_field_sets = {entry.field_set for entry in combined}
        known_names = {entry.name for entry in combined if entry.name}

        for entry in additions:
            missing = [name for name in entry.properties if name not in declared]
            if missing:
                raise OpRefusal(
                    f"add_secondary_identities: vertex '{vertex.name}' does not "
                    f"declare {missing}; add them with AddVertexPropertiesOp first",
                    check="unknown-property",
                    subjects=names(prop_subject(vertex.name, name) for name in missing),
                )
            if entry.field_set in known_field_sets:
                raise OpRefusal(
                    f"add_secondary_identities: vertex '{vertex.name}' already "
                    f"declares a secondary identity on {entry.properties}",
                    check="already-exists",
                    subjects=_selector_subjects(vertex.name, list(entry.properties)),
                )
            if entry.name is not None and entry.name in known_names:
                raise OpRefusal(
                    f"add_secondary_identities: vertex '{vertex.name}' already "
                    f"declares a secondary identity named '{entry.name}'",
                    check="already-exists",
                    subjects=(prop_subject(vertex.name, entry.name),),
                )
            known_field_sets.add(entry.field_set)
            if entry.name is not None:
                known_names.add(entry.name)
            combined.append(entry)

        replacements[vertex.name] = _replaced_vertex(
            vertex,
            identity=list(vertex.identity),
            blank=vertex.blank,
            assigned=vertex.assigned,
            hash_properties=list(vertex.hash_identity_properties),
            funnel=vertex.identity_funnel,
            secondary_identities=combined,
        )

    if not replacements:
        return

    vertex_config.vertices = tuple(
        replacements.get(vertex.name, vertex) for vertex in vertex_config.vertices
    )
    schema.finish_init()


def apply_remove_secondary_identities(
    manifest: GraphManifest, op: RemoveSecondaryIdentitiesOp
) -> None:
    """Withdraw alternate lookup keys and drop the indexes derived from them."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "remove_secondary_identities requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    vertex_config = schema.core_schema.vertex_config
    unknown = sorted(set(op.removals) - vertex_config.vertex_set)
    if unknown:
        raise OpRefusal(
            f"remove_secondary_identities: unknown vertices: {unknown}",
            check="unknown-vertex",
            subjects=names(unknown),
        )

    in_use = _selectors_in_use(manifest)
    replacements: dict[str, Vertex] = {}
    removed_field_sets: dict[str, list[frozenset[str]]] = {}

    for vertex in vertex_config.vertices:
        selectors = op.removals.get(vertex.name)
        if not selectors:
            continue

        declared_count = len(vertex.secondary_identities)
        doomed: list[SecondaryIdentity] = []
        for selector in selectors:
            matched = [
                entry
                for entry in vertex.secondary_identities
                if _matches_selector(entry, selector, declared_count)
            ]
            if not matched:
                raise OpRefusal(
                    f"remove_secondary_identities: vertex '{vertex.name}' has no "
                    f"secondary identity matching {selector!r}; declared: "
                    f"{vertex.secondary_identity_names}",
                    check="unknown-secondary-identity",
                    subjects=_selector_subjects(vertex.name, selector),
                )
            doomed.extend(matched)

        doomed_field_sets = {entry.field_set for entry in doomed}
        replacements[vertex.name] = _replaced_vertex(
            vertex,
            identity=list(vertex.identity),
            blank=vertex.blank,
            assigned=vertex.assigned,
            hash_properties=list(vertex.hash_identity_properties),
            funnel=vertex.identity_funnel,
            secondary_identities=[
                entry
                for entry in vertex.secondary_identities
                if entry.field_set not in doomed_field_sets
            ],
        )
        _refuse_lost_selectors(
            "remove_secondary_identities", vertex, replacements[vertex.name], in_use
        )
        removed_field_sets[vertex.name] = list(doomed_field_sets)

    if not replacements:
        return

    vertex_config.vertices = tuple(
        replacements.get(vertex.name, vertex) for vertex in vertex_config.vertices
    )

    # Derived indexes are only ever added by finish_init, never withdrawn.
    for vertex_name, field_sets in removed_field_sets.items():
        indexes = schema.db_profile.vertex_indexes.get(vertex_name)
        if not indexes:
            continue
        schema.db_profile.vertex_indexes[vertex_name] = [
            index for index in indexes if frozenset(index.properties) not in field_sets
        ]

    schema.finish_init()


def apply_replace_edge_identities(
    manifest: GraphManifest, op: ReplaceEdgeIdentitiesOp
) -> None:
    """Replace the uniqueness keys of logical edges."""
    schema = manifest.graph_schema
    if schema is None:
        raise OpRefusal(
            "replace_edge_identities requires graph_schema",
            check="missing-block",
            subjects=("schema",),
        )

    edges = schema.core_schema.edge_config.edges
    by_edge_id = {edge.edge_id: edge for edge in edges}

    unknown_ids = [
        entry.edge_id() for entry in op.edges if entry.edge_id() not in by_edge_id
    ]
    unknown = sorted(str(edge_id) for edge_id in unknown_ids)
    if unknown:
        raise OpRefusal(
            f"replace_edge_identities: unknown edges: {unknown}",
            check="unknown-edge",
            subjects=edge_subjects(unknown_ids),
        )

    for entry in op.edges:
        edge = by_edge_id[entry.edge_id()]
        for key in entry.identities:
            if not key:
                raise OpRefusal(
                    f"replace_edge_identities: edge {entry.edge_id()} declares an "
                    "empty uniqueness key",
                    check="invalid-op",
                    subjects=(edge_subject(*entry.edge_id()),),
                )
        edge.identities = [list(key) for key in entry.identities]
        logger.debug(
            "replace_edge_identities: edge %s identities -> %s",
            entry.edge_id(),
            edge.identities,
        )

    schema.finish_init()


def _pin_endpoints(manifest: GraphManifest, selectors: dict[str, str]) -> None:
    from ..apply import _rebuild_ingestion_with_pipeline_rewrite
    from ..rewrite import rewrite_endpoint_selectors_in_pipeline

    if manifest.ingestion_model is None:
        return
    _rebuild_ingestion_with_pipeline_rewrite(
        manifest,
        lambda pipeline: rewrite_endpoint_selectors_in_pipeline(pipeline, selectors),
    )


def _drop_retired_properties(
    manifest: GraphManifest, dropped: dict[str, list[str]]
) -> None:
    """Remove retired identity properties, reusing the property-removal cascade."""
    from ..ops import RemoveVertexPropertiesOp
    from .vertices import apply_remove_vertex_properties

    apply_remove_vertex_properties(manifest, RemoveVertexPropertiesOp(removals=dropped))


register(
    ops.ReplaceIdentityOp,
    apply=apply_replace_identity,
    writes=_replace_identity_writes,
    reads=_replace_identity_reads,
    invert=_invert_replace_identity,
    split=(("replacements", "keys"),),
    rewrites_ingestion=True,
)


register(
    ops.AddSecondaryIdentitiesOp,
    apply=apply_add_secondary_identities,
    writes=_add_secondary_identities_writes,
    reads=_add_secondary_identities_reads,
    invert=_invert_add_secondary_identities,
    split=(("additions", "keys"),),
)


register(
    ops.RemoveSecondaryIdentitiesOp,
    apply=apply_remove_secondary_identities,
    writes=_remove_secondary_identities_writes,
    reads=_remove_secondary_identities_reads,
    invert=_invert_remove_secondary_identities,
    split=(("removals", "keys"),),
)


register(
    ops.ReplaceEdgeIdentitiesOp,
    apply=apply_replace_edge_identities,
    writes=_edge_triple_writes,
    reads=_replace_edge_identities_reads,
    invert=_invert_replace_edge_identities,
    split=(("edges", "items"),),
)
