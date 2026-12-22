"""Deterministic digest identity for hash-mode and funnel-mode vertices.

Identity is materialized at **assemble time**, before edges are assembled and
before documents are deduplicated on their identity properties. That ordering is not
incidental: a hash-mode vertex resolves to ``identity: ["id"]``, so a document
whose ``id`` is still empty has no dedup basis (``fuse_doc_basis`` folds the
whole batch into one document) and no endpoint key for its edges.

This module sits in ``architecture.schema`` (L2) rather than ``db`` (L5) because
``architecture.pipeline`` (L4) calls into it — see ``test_layering``. It mirrors
:mod:`~graflo.architecture.schema.identity_uuid`, which plays the same role for
``assigned`` mode.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

import rfc8785

from graflo.architecture.graph_types.transform import VertexRep
from graflo.architecture.schema.coerce import (
    CoercionError,
    coerce_value,
    scalar_text,
)
from graflo.architecture.schema.derive import complete_derived, derive_properties
from graflo.architecture.schema.identity_funnel import (
    BRANCH_PAYLOAD_KEY,
    IdentityFunnel,
)
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    Vertex,
    VertexConfig,
)

#: Names the member key rule (GSTL §6.8): the digest of a member's own
#: identity payload together with its root's type and key. Every stored member
#: key depends on it: change the rule only with a new name.
MEMBER_RULE = "gstl/member@1"


def _is_empty(value: Any) -> bool:
    return value is None or value == ""


def _digest(payload: dict[str, Any]) -> str:
    """Lowercase hex SHA-256 of the RFC 8785 rendering of *payload* (GSTL §6.8)."""
    return hashlib.sha256(rfc8785.dumps(payload)).hexdigest()


def _utc_text(moment: datetime) -> str:
    """RFC 3339 in UTC with ``Z``: a value without a zone is read as UTC, the
    fraction kept to the microsecond without trailing zeros."""
    moment = (
        moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment.astimezone(UTC)
    )
    text = moment.strftime("%Y-%m-%dT%H:%M:%S")
    if moment.microsecond:
        text += f".{moment.microsecond:06d}".rstrip("0")
    return text + "Z"


def _render(typed: Any, ptype: Any) -> str:
    if ptype == PropertyType.DATETIME:
        return _utc_text(datetime.fromisoformat(typed))
    return scalar_text(typed)


def _text(value: Any, prop: Property) -> str | None:
    """*value* converted to *prop*'s scalar type, as its text (GSTL §6.8).

    ``None`` when it is empty.

    Raises:
        CoercionError: the value does not fit the declared type.
    """
    if _is_empty(value):
        return None
    if prop.type == PropertyType.DATETIME and isinstance(value, datetime):
        return _utc_text(value)
    try:
        typed = coerce_value(value, prop)
    except CoercionError as exc:
        if exc.kind == "empty":
            return None
        raise
    return _render(typed, prop.type)


def value_text(value: Any, prop: Property) -> str | list[str] | None:
    """*value* as its text under *prop*'s declared type (GSTL §6.8, §6.10).

    A ``LIST`` gives the text of each item under its ``item_type``; ``None``
    when the value is empty or the list has no item.

    Raises:
        CoercionError: the value does not fit the declared type.
    """
    if prop.type != PropertyType.LIST:
        return _text(value, prop)
    if _is_empty(value):
        return None
    try:
        items = coerce_value(value, prop)
    except CoercionError as exc:
        if exc.kind == "empty":
            return None
        raise
    item_type = prop.item_type or PropertyType.STRING
    return [_render(item, item_type) for item in items] or None


def _flat_payload(
    doc: Mapping[str, Any],
    source_fields: list[str],
    properties: Mapping[str, Property],
) -> dict[str, Any]:
    return {name: _text(doc.get(name), properties[name]) for name in source_fields}


def _funnel_payload(
    doc: Mapping[str, Any],
    funnel: IdentityFunnel,
    properties: Mapping[str, Property],
) -> dict[str, Any] | None:
    for branch in funnel.branches:
        payload = _flat_payload(doc, branch.properties, properties)
        if any(payload[name] is None for name in branch.required_fields):
            continue
        if funnel.include_branch_id:
            payload[BRANCH_PAYLOAD_KEY] = branch.id
        return payload
    return None


def _derived_normalizers(vertex: Vertex) -> dict[str, str]:
    """The normalizer behind each derived property of *vertex*'s flat digest, by name."""
    by_name = {p.name: p for p in vertex.properties}
    out: dict[str, str] = {}
    for name in sorted(vertex.hash_identity_properties):
        derived = by_name[name].derived
        if derived is None:
            continue
        match = by_name[derived.source].match
        if match is not None and match.normalizer is not None:
            out[name] = match.normalizer
    return out


def compute_hash_identity(
    doc: Mapping[str, Any],
    source_fields: list[str],
    properties: Mapping[str, Property],
) -> str:
    """Digest of ``{field: text}`` over *source_fields* (GSTL §6.8).

    *properties* declares each field's type. An empty value (missing, ``None``,
    ``""``, or one its type reads as no value) is ``None`` in the payload.

    Raises:
        CoercionError: a value does not fit its declared type.
    """
    return _digest(_flat_payload(doc, source_fields, properties))


def compute_funnel_identity(
    doc: Mapping[str, Any],
    funnel: IdentityFunnel,
    properties: Mapping[str, Property],
) -> str | None:
    """Digest the first complete branch of *funnel*, or ``None`` if none fires.

    A branch fires when every field in its ``when_all_present`` (defaulting to
    its ``properties``) is present and non-empty once read as its type. ``None``
    means the document has no identity under this policy — callers must leave
    the identity property empty rather than inventing a key, so the caster can
    drop the document.

    Raises:
        CoercionError: a value of a branch that was tried does not fit its type.
    """
    payload = _funnel_payload(doc, funnel, properties)
    return None if payload is None else _digest(payload)


class DigestPlan:
    """A vertex's digest policy, read off it once for the documents it keys."""

    __slots__ = ("_derives", "_normalizers", "_properties", "vertex")

    def __init__(self, vertex: Vertex) -> None:
        self.vertex = vertex
        self._properties = {p.name: p for p in vertex.properties}
        self._normalizers = _derived_normalizers(vertex)
        self._derives = bool(vertex.derived_properties)

    def payload(
        self, doc: Mapping[str, Any], *, root: Mapping[str, Any] | None = None
    ) -> dict[str, Any] | None:
        """See :func:`digest_payload`."""
        own = self._own_payload(doc)
        if own is None or root is None:
            return own
        return {
            "rule": MEMBER_RULE,
            "type": self.vertex.name,
            "root": dict(root),
            "key": own,
        }

    def _own_payload(self, doc: Mapping[str, Any]) -> dict[str, Any] | None:
        vertex = self.vertex
        if vertex.identity_funnel is not None:
            return _funnel_payload(doc, vertex.identity_funnel, self._properties)
        if not vertex.hash_identity_properties:
            return None
        if self._normalizers:
            doc = complete_derived(vertex, doc)
        payload = _flat_payload(doc, vertex.hash_identity_properties, self._properties)
        if all(value is None for value in payload.values()):
            return None
        if self._normalizers:
            payload["normalizers"] = self._normalizers
        return payload

    def identity(
        self, doc: Mapping[str, Any], *, root: Mapping[str, Any] | None = None
    ) -> str | None:
        """See :func:`compute_vertex_identity`.

        Args:
            root: For a member, its root's type and key
                (:func:`~graflo.architecture.schema.identity_member.member_root`).
        """
        payload = self.payload(doc, root=root)
        if payload is None:
            return None
        return _digest(payload)

    def ensure(
        self,
        doc: dict[str, Any],
        field: str,
        *,
        root: Mapping[str, Any] | None = None,
    ) -> None:
        """Fill an empty *field* on *doc* with its digest identity, in place.

        Idempotent: a document that already carries a value is left untouched, so
        the writer-side safety net cannot overwrite an assemble-time key. Derived
        fields are set first (:func:`~graflo.architecture.schema.derive.derive_properties`),
        so identity is known before edges are built.

        Args:
            root: For a member, its root's type and key; see :meth:`identity`.
        """
        if self._derives:
            derive_properties(self.vertex, doc)
        if not _is_empty(doc.get(field)):
            return
        generated = self.identity(doc, root=root)
        if generated is not None:
            doc[field] = generated


def compute_vertex_identity(
    doc: Mapping[str, Any],
    vertex: Vertex,
    *,
    root: Mapping[str, Any] | None = None,
) -> str | None:
    """Synthetic identity for *doc* under *vertex*'s digest policy.

    Returns ``None`` when :func:`digest_payload` does. To key many documents of
    one vertex, hold a :class:`DigestPlan`.

    Args:
        root: For a member, its root's ``{"type", "key"}`` (:func:`digest_payload`).

    Raises:
        CoercionError: a digested value does not fit its declared type.
    """
    return DigestPlan(vertex).identity(doc, root=root)


def digest_payload(
    doc: Mapping[str, Any],
    vertex: Vertex,
    *,
    root: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    """The object *doc*'s digest identity hashes under *vertex* (GSTL §6.8).

    ``None`` when the vertex has no digest policy, when no funnel branch fires,
    or when every flat source field is empty: the last would otherwise digest
    ``{field: None}`` and fold every empty document onto one key.

    Args:
        root: For a member, its root's ``{"type", "key"}``: the payload is then
            the member envelope (rule :data:`MEMBER_RULE`) around the member's
            own payload.

    Raises:
        CoercionError: a digested value does not fit its declared type.
    """
    return DigestPlan(vertex).payload(doc, root=root)


class DigestPlans:
    """The :class:`DigestPlan` of each digest vertex of a config, built once each."""

    def __init__(self, vertex_config: VertexConfig) -> None:
        self.vertex_config = vertex_config
        self._plans: dict[str, DigestPlan | None] = {}

    def plan(self, vertex: str) -> DigestPlan | None:
        """The plan of *vertex*; ``None`` when it has no digest identity."""
        if vertex not in self._plans:
            config = self.vertex_config
            self._plans[vertex] = (
                DigestPlan(config._get_vertex_by_name(vertex))
                if config.is_hash_identity(vertex)
                else None
            )
        return self._plans[vertex]


def ensure_digest_identities_in_acc_vertex(
    acc_vertex: Mapping[str, Any], plans: DigestPlans
) -> None:
    """Materialize digest identities on ``acc_vertex`` docs before edge assembly.

    ``acc_vertex`` maps vertex name -> location -> list of ``VertexRep`` (or
    objects exposing a ``.vertex`` dict). Shaped like
    :func:`~graflo.architecture.schema.identity_uuid.ensure_assigned_uuids_in_acc_vertex`.
    """
    for vname, by_loc in acc_vertex.items():
        if not by_loc:
            continue
        plan = plans.plan(vname)
        if plan is None or plan.vertex.member_of is not None:
            # A member is keyed with its root's key, once the record's roots
            # are known (identity_member).
            continue
        identity = plan.vertex.identity
        preferred = identity[0] if identity else "id"
        for reps in by_loc.values():
            for rep in reps:
                if isinstance(rep, VertexRep) and rep.find is not None:
                    # Found by a secondary identity: it must not get a key of
                    # its own, which would make it a new vertex.
                    continue
                doc = rep.vertex if hasattr(rep, "vertex") else rep
                if isinstance(doc, dict):
                    plan.ensure(doc, preferred)


def ensure_digest_identities_on_docs(
    data: list[dict[str, Any]],
    vertex: Vertex,
    *,
    preferred_field: str,
) -> None:
    """Idempotent digest-identity ensure for a flat doc list (writer safety net).

    Raises:
        ValueError: A member document without its key; only the cast that
            reads its root can form one.
    """
    if vertex.member_of is not None:
        if any(_is_empty(doc.get(preferred_field)) for doc in data):
            raise ValueError(
                f"{vertex.name!r} is a member of {vertex.member_of.type!r}: its "
                "key digests its root's key, so write its documents with their key"
            )
        return
    plan = DigestPlan(vertex)
    for doc in data:
        plan.ensure(doc, preferred_field)
