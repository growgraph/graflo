"""Stage cast batches: one run per vertex type and per concrete edge, on disk.

Each batch goes through the same connection-free steps as an upsert (stamp,
derived properties, minted identities, documents with no identity dropped) and
lands as one file per type it holds. Every row carries:

- ``seq``: ``[resource, source, batch, part, position]``, the order that makes
  a row "later" than another of the same type (``part`` numbers the containers
  one batch casts to, one per stamp);
- ``key``: the typed identity (:func:`~graflo.hq.bulk.encode.typed_key`); for
  an edge, its endpoints' keys and the values of its identity properties;
- for an edge a ``sync`` block owns, ``okey``: the key of its owner vertex;
- the documents, logical names, values encoded losslessly.

A row whose identity is incomplete cannot be folded or written and goes to the
rejects with its reason. Staging for a graph-tables version also coerces every
typed property to the value its column stores, before keys are taken (a value
that does not fit sends its row to the rejects), and keys an edge as its table
does (:func:`~graflo.architecture.tables.contract.edge_identity_properties`).
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import re
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any
from uuid import uuid4

from pydantic import BaseModel

from graflo.architecture.contract.ingestion.sync import OwnedEdge
from graflo.architecture.graph_types import EdgeId, GraphContainer
from graflo.architecture.graph_types.merge import union_members
from graflo.architecture.schema import Schema
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import Property
from graflo.architecture.tables.contract import edge_identity_properties
from graflo.architecture.tables.types import column_type, stored_value
from graflo.hq.bulk.encode import (
    IdentityKeyError,
    dumps,
    encode,
    typed_key,
    write_rows,
)
from graflo.hq.db_writer import apply_stamp, check_stamp, refuse_reserved_properties
from graflo.hq.write_prepare import (
    WriteContext,
    edge_union_properties,
    prepare_vertices,
    union_properties,
    unordered_endpoints,
)
from graflo.util.typed_values import edge_key

logger = logging.getLogger(__name__)

STAGE = "stage"
REJECTS = "rejects"
TYPE_FILE = "type.json"

_UNSAFE = re.compile(r"[^A-Za-z0-9_]+")


class RunType(BaseModel):
    """What one run holds: a vertex type or one concrete edge."""

    kind: str
    name: str | None = None
    edge_id: tuple[str, str, str | None] | None = None
    union: list[str] = []
    owner: str | None = None
    """For an owned edge: the vertex type that owns it."""
    owner_side: str | None = None
    """For an owned edge: where its owner key is read (``source``, ``target``, ``field``)."""
    child: str | None = None
    """For an edge owned through a child: the child type whose key ``okey`` holds."""
    via: str | None = None
    """For the edge a child is owned through: the child endpoint, whose key the
    folded rows carry as ``ckey``."""

    @property
    def label(self) -> str:
        return str(self.name) if self.kind == "vertex" else str(self.edge_id)


def slot_for(run: RunType) -> str:
    """The directory name of *run*'s files: readable, and unique per type."""
    ident = run.name if run.kind == "vertex" else json.dumps(run.edge_id)
    readable = (
        run.name
        if run.kind == "vertex"
        else "-".join(str(part) for part in run.edge_id or ())
    )
    digest = hashlib.sha1(str(ident).encode()).hexdigest()[:10]
    return f"{run.kind[0]}-{_UNSAFE.sub('_', str(readable))[:48]}-{digest}"


def batch_name(seq: Sequence[int]) -> str:
    """The file name of one container's rows: sorts in ``seq`` order."""
    resource, source, batch, part = seq
    return f"r{resource:05d}-s{source:07d}-b{batch:010d}-p{part:05d}.jsonl.zst"


#: The suffix of a file of staged deletes.
DELETES_SUFFIX = ".del.jsonl.zst"


def deletes_name(seq: Sequence[int]) -> str:
    """The file name of one batch's staged deletes."""
    return batch_name(seq).removesuffix(".jsonl.zst") + DELETES_SUFFIX


def has_deletes(staging_dir: Path, slot: str) -> bool:
    """Whether run *slot* holds staged deletes."""
    return any((Path(staging_dir) / STAGE / slot).glob(f"*{DELETES_SUFFIX}"))


class Stager:
    """Writes cast batches into a staging directory, one file per type per batch.

    Batches may be staged concurrently and in any order; ``seq`` orders them.
    """

    def __init__(
        self,
        schema: Schema,
        ctx: WriteContext,
        staging_dir: Path,
        owners: Mapping[EdgeId, OwnedEdge] | None = None,
        *,
        version: bool = False,
    ) -> None:
        """*owners*: how each owned edge is owned, by declared edge id.

        *version*: stage the rows of a graph-tables version: every typed property
        in the form its column stores
        (:func:`~graflo.architecture.tables.types.stored_value`) before keying,
        rejecting a row whose value does not fit, and each edge keyed as its
        table keys it.
        """
        self.schema = schema
        self.ctx = ctx
        self.root = Path(staging_dir)
        self.owners = dict(owners or {})
        self.version = version
        self._known: set[str] = set()

    def spec(self) -> dict[str, Any]:
        """This stager as plain data, for :meth:`from_spec` in another process."""
        return {
            "schema": self.schema.to_dict(skip_defaults=False),
            "flavor": self.ctx.flavor.value,
            "staging_dir": str(self.root),
            "owners": [
                [list(edge_id), list(owned)] for edge_id, owned in self.owners.items()
            ],
            "version": self.version,
        }

    @classmethod
    def from_spec(cls, spec: Mapping[str, Any]) -> Stager:
        """The stager :meth:`spec` describes, writing into the same directory."""
        from graflo.onto import DBType

        schema = Schema.from_dict(spec["schema"])
        schema.finish_init()
        return cls(
            schema,
            WriteContext.for_flavor(schema, DBType(spec["flavor"])),
            Path(spec["staging_dir"]),
            {tuple(edge_id): OwnedEdge(*owned) for edge_id, owned in spec["owners"]},
            version=spec["version"],
        )

    def stage(
        self,
        gc: GraphContainer,
        seq: Sequence[int],
        *,
        stamp: Mapping[str, Any] | None = None,
        copy_reserved: bool = False,
        replace: Mapping[str | EdgeId, Collection[str]] | None = None,
    ) -> None:
        """Stage *gc*, cast as ``seq = (resource, source, batch, part)``.

        Every reserved property is set from *stamp*, as an upsert write sets it.
        With *copy_reserved*, reserved values stay as each element carries
        them, for a copy of a graph already written through stamps.

        *replace* names, per vertex type or edge id, ``merge: union`` fields
        whose members replace what earlier rows held instead of joining it, as
        an upsert that leaves them out of its ``union_properties`` does.

        *gc* is changed in place, as an upsert write changes it.

        Raises:
            ValueError: As the upsert write refuses a container (a reserved
                field the stamp does not set, or a copy of one on an edge).
        """
        if gc.is_empty():
            return
        if not copy_reserved:
            check_stamp(gc, self.schema, stamp)
        refuse_reserved_properties(gc, self.schema)
        if not copy_reserved:
            apply_stamp(gc, self.schema, stamp)
        name = batch_name(seq)
        replace = replace or {}
        for vcol, docs in gc.vertices.items():
            if docs:
                self._stage_vertices(vcol, docs, seq, name, replace.get(vcol, ()))
        core_ec = self.schema.core_schema.edge_config
        for edge_id, rows in gc.edges.items():
            if not rows:
                continue
            edge = core_ec.declared(edge_id)
            if edge is None:
                logger.warning(
                    "Edge %s is not staged: the schema does not declare it (%s rows)",
                    edge_id,
                    len(rows),
                )
                continue
            self._stage_edges(
                edge, edge_id, rows, seq, name, replace=replace.get(edge_id, ())
            )

    # -- vertices ---------------------------------------------------------

    def _stage_vertices(
        self,
        vcol: str,
        docs: list[dict],
        seq: Sequence[int],
        name: str,
        replace: Collection[str] = (),
    ) -> None:
        run = self.vertex_run(vcol)
        identity = self.ctx.db_aware.vertex_config.identity_properties(vcol)
        typed = self._typed_vertex_properties(vcol)
        rows: list[bytes] = []
        rejects: list[bytes] = []
        for position, doc in enumerate(prepare_vertices(self.ctx, vcol, docs)):
            doc = _normalized(doc, run.union)
            row_seq = [*seq, position]
            try:
                _coerce(doc, typed)
            except ValueError as exc:
                rejects.append(_reject(row_seq, str(exc), doc))
                continue
            try:
                key = typed_key(doc.get(field) for field in identity)
            except IdentityKeyError as exc:
                rejects.append(_reject(row_seq, f"identity {identity}: {exc}", doc))
                continue
            row = {"seq": row_seq, "key": key, "doc": encode(doc)}
            rows.append(dumps(_with_replace(row, doc, run.union, replace)))
        self._write(run, name, rows, rejects)

    # -- edges ------------------------------------------------------------

    def _stage_edges(
        self,
        edge: Edge,
        edge_id: tuple,
        triples: list,
        seq: Sequence[int],
        name: str,
        *,
        deleted: bool = False,
        replace: Collection[str] = (),
    ) -> None:
        vc = self.ctx.db_aware.vertex_config
        ec = self.ctx.db_aware.edge_config
        source_fields = vc.identity_properties(edge.source)
        target_fields = vc.identity_properties(edge.target)
        key_properties = (
            edge_identity_properties(edge)
            if self.version
            else list(ec.relationship_merge_property_names(edge))
        )
        run = self.edge_run(edge, edge_id)
        owned = self.owners.get(edge.edge_id)
        typed = self._typed(edge.properties)
        typed_source = self._typed_identity(edge.source)
        typed_target = self._typed_identity(edge.target)
        unordered = unordered_endpoints(edge)
        rows: list[bytes] = []
        rejects: list[bytes] = []
        for position, triple in enumerate(triples):
            source, target = triple[0], triple[1]
            props = triple[2] if len(triple) > 2 and triple[2] else {}
            props = _normalized(dict(props), run.union)
            row_seq = [*seq, position]
            if self.version:
                source, target = dict(source), dict(target)
                try:
                    _coerce(source, typed_source, "source ")
                    _coerce(target, typed_target, "target ")
                    _coerce(props, typed)
                except ValueError as exc:
                    rejects.append(
                        _reject(
                            row_seq,
                            str(exc),
                            {"source": source, "target": target, "doc": props},
                        )
                    )
                    continue
            try:
                skey = typed_key(source.get(f) for f in source_fields)
                tkey = typed_key(target.get(f) for f in target_fields)
            except IdentityKeyError as exc:
                rejects.append(
                    _reject(
                        row_seq,
                        f"endpoint identity: {exc}",
                        {"source": source, "target": target, "doc": props},
                    )
                )
                continue
            okey: str | None = None
            if owned is not None:
                try:
                    okey = _owner_key(owned, skey, tkey, props)
                except IdentityKeyError as exc:
                    rejects.append(
                        _reject(
                            row_seq,
                            f"owner {owned.owner_property!r}: {exc}",
                            {"source": source, "target": target, "doc": props},
                        )
                    )
                    continue
            if unordered and tkey < skey:
                # The rule of canonical_endpoint_order, on the coerced keys;
                # the owner, read above, is the end that listed the edge.
                source, target, skey, tkey = target, source, tkey, skey
            key = edge_key(skey, tkey, (props.get(f) for f in key_properties))
            if deleted:
                rows.append(
                    dumps(
                        {
                            "seq": row_seq,
                            "key": key,
                            "skey": skey,
                            "tkey": tkey,
                            "deleted": "key",
                        }
                    )
                )
                continue
            row = {
                "seq": row_seq,
                "key": key,
                "skey": skey,
                "tkey": tkey,
                "okey": okey,
                "source": encode(source),
                "target": encode(target),
                "doc": encode(props),
            }
            rows.append(dumps(_with_replace(row, props, run.union, replace)))
        self._write(run, name, rows, rejects)

    # -- deletes ----------------------------------------------------------

    def stage_vertex_deletes(
        self, vcol: str, key_docs: list[dict], seq: Sequence[int]
    ) -> None:
        """Stage deleting the vertices of *vcol* that *key_docs* identify.

        Each vertex's edges staged before the delete go with it. A document
        that lacks an identity property deletes nothing. The row keeps the
        identity, which the fold reports for a key the delete removed.
        """
        identity = self.ctx.db_aware.vertex_config.identity_properties(vcol)
        typed = self._typed_identity(vcol)
        rows: list[bytes] = []
        for position, doc in enumerate(key_docs):
            doc = dict(doc)
            try:
                _coerce(doc, typed)
                key = typed_key(doc.get(field) for field in identity)
            except (ValueError, IdentityKeyError):
                continue
            rows.append(
                dumps(
                    {
                        "seq": [*seq, position],
                        "key": key,
                        "doc": encode({field: doc.get(field) for field in identity}),
                        "deleted": "key",
                    }
                )
            )
        self._write(self.vertex_run(vcol), deletes_name(seq), rows, [])

    def stage_edge_deletes(
        self,
        edge: Edge,
        edge_id: EdgeId,
        endpoints: list[tuple[dict, dict]],
        seq: Sequence[int],
    ) -> None:
        """Stage deleting every edge *edge_id* between each ``(source, target)`` pair."""
        vc = self.ctx.db_aware.vertex_config
        source_fields = vc.identity_properties(edge.source)
        target_fields = vc.identity_properties(edge.target)
        typed_source = self._typed_identity(edge.source)
        typed_target = self._typed_identity(edge.target)
        unordered = unordered_endpoints(edge)
        rows: list[bytes] = []
        for position, (source, target) in enumerate(endpoints):
            source, target = dict(source), dict(target)
            try:
                _coerce(source, typed_source)
                _coerce(target, typed_target)
                skey = typed_key(source.get(f) for f in source_fields)
                tkey = typed_key(target.get(f) for f in target_fields)
            except (ValueError, IdentityKeyError):
                continue
            if unordered and tkey < skey:
                skey, tkey = tkey, skey
            rows.append(
                dumps(
                    {
                        "seq": [*seq, position],
                        "skey": skey,
                        "tkey": tkey,
                        "deleted": "pair",
                    }
                )
            )
        self._write(self.edge_run(edge, edge_id), deletes_name(seq), rows, [])

    def stage_edge_key_deletes(
        self, edge: Edge, edge_id: EdgeId, triples: list, seq: Sequence[int]
    ) -> None:
        """Stage deleting the edges *triples* (``source, target, properties``) are."""
        self._stage_edges(edge, edge_id, triples, seq, deletes_name(seq), deleted=True)

    def stage_vertex_key_deletes(
        self, vcol: str, keys: Iterable[str], seq: Sequence[int]
    ) -> None:
        """Stage deleting the vertices of *vcol* at the typed *keys*, with their edges."""
        identity = self.ctx.db_aware.vertex_config.identity_properties(vcol)
        rows = [
            dumps(
                {
                    "seq": [*seq, position],
                    "key": key,
                    "doc": encode(dict(zip(identity, key_values(key), strict=True))),
                    "deleted": "key",
                }
            )
            for position, key in enumerate(keys)
        ]
        self._write(self.vertex_run(vcol), deletes_name(seq), rows, [])

    def stage_edge_keys_deletes(
        self, edge: Edge, edge_id: EdgeId, keys: Iterable[str], seq: Sequence[int]
    ) -> None:
        """Stage deleting the edges of *edge_id* at the *keys* :meth:`edge_key` gives."""
        rows = []
        for position, key in enumerate(keys):
            source, target, _ = json.loads(key)
            rows.append(
                dumps(
                    {
                        "seq": [*seq, position],
                        "key": key,
                        "skey": _key_text(source),
                        "tkey": _key_text(target),
                        "deleted": "key",
                    }
                )
            )
        self._write(self.edge_run(edge, edge_id), deletes_name(seq), rows, [])

    # -- keys -------------------------------------------------------------

    def vertex_key(self, vcol: str, doc: Mapping[str, Any]) -> str:
        """The key a vertex row of *vcol* staged from *doc* takes.

        Raises:
            ValueError: An identity value does not fit its column.
            IdentityKeyError: *doc* has no identity value.
        """
        identity = self.ctx.db_aware.vertex_config.identity_properties(vcol)
        values = {f: doc.get(f) for f in identity}
        _coerce(values, self._typed_identity(vcol))
        return typed_key(values[f] for f in identity)

    def edge_key(self, edge: Edge, row: Sequence[Any]) -> str:
        """The key an edge row of *edge* (``source, target[, properties]``) takes.

        Raises:
            ValueError: A value does not fit its column.
            IdentityKeyError: An endpoint has no identity value.
        """
        vc = self.ctx.db_aware.vertex_config
        source_fields = vc.identity_properties(edge.source)
        target_fields = vc.identity_properties(edge.target)
        source = {f: row[0].get(f) for f in source_fields}
        target = {f: row[1].get(f) for f in target_fields}
        props = dict(row[2]) if len(row) > 2 and row[2] else {}
        _coerce(source, self._typed_identity(edge.source))
        _coerce(target, self._typed_identity(edge.target))
        _coerce(props, self._typed(edge.properties))
        skey = typed_key(source[f] for f in source_fields)
        tkey = typed_key(target[f] for f in target_fields)
        if unordered_endpoints(edge) and tkey < skey:
            skey, tkey = tkey, skey
        key_properties = (
            edge_identity_properties(edge)
            if self.version
            else list(
                self.ctx.db_aware.edge_config.relationship_merge_property_names(edge)
            )
        )
        return edge_key(skey, tkey, (props.get(f) for f in key_properties))

    # -- runs -------------------------------------------------------------

    def vertex_run(self, vcol: str) -> RunType:
        """The run that holds vertex type *vcol*."""
        return RunType(
            kind="vertex", name=vcol, union=list(union_properties(self.ctx, vcol))
        )

    def edge_run(self, edge: Edge, edge_id: EdgeId) -> RunType:
        """The run that holds the concrete edge *edge_id*, which *edge* declares."""
        owned = self.owners.get(edge.edge_id)
        source_type, target_type, relation = edge_id
        return RunType(
            kind="edge",
            edge_id=(source_type, target_type, relation),
            union=edge_union_properties(edge),
            owner=owned.owner if owned else None,
            owner_side=owned.side if owned else None,
            child=owned.child if owned else None,
            via=owned.via if owned else None,
        )

    def owner_key(
        self, edge: Edge, skey: str, tkey: str, props: Mapping[str, Any]
    ) -> str | None:
        """The key of the vertex that owns an edge of *edge*, if a sync block owns it.

        Raises:
            IdentityKeyError: The owner field holds no key.
        """
        owned = self.owners.get(edge.edge_id)
        return None if owned is None else _owner_key(owned, skey, tkey, props)

    def write_run(self, run: RunType, name: str, rows: Iterable[bytes]) -> int:
        """Write staged *rows* of *run* to the file *name* of its slot; return the count."""
        slot = slot_for(run)
        self._declare(slot, run)
        return write_rows(self.root / STAGE / slot / name, rows)

    def _typed_vertex_properties(self, vcol: str) -> dict[str, Property]:
        return self._typed(self.schema.core_schema.vertex_config.properties(vcol))

    def _typed_identity(self, vcol: str) -> dict[str, Property]:
        identity = set(self.ctx.db_aware.vertex_config.identity_properties(vcol))
        return {
            name: field
            for name, field in self._typed_vertex_properties(vcol).items()
            if name in identity
        }

    def _typed(self, fields: Sequence[Property]) -> dict[str, Property]:
        """The typed properties of *fields*, by name; none unless staging a version."""
        if not self.version:
            return {}
        return {f.name: f for f in fields if column_type(f) is not None}

    # -- files ------------------------------------------------------------

    def _write(
        self, run: RunType, name: str, rows: list[bytes], rejects: list[bytes]
    ) -> None:
        slot = slot_for(run)
        self._declare(slot, run)
        if rows:
            write_rows(self.root / STAGE / slot / name, rows)
        if rejects:
            write_rows(self.root / REJECTS / STAGE / slot / name, rejects)

    def _declare(self, slot: str, run: RunType) -> None:
        if slot in self._known:
            return
        path = self.root / STAGE / slot / TYPE_FILE
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            tmp = path.with_name(f"{TYPE_FILE}.{uuid4().hex}.tmp")
            tmp.write_text(run.model_dump_json())
            tmp.replace(path)
        self._known.add(slot)


def staged_runs(staging_dir: Path) -> Iterator[tuple[str, RunType]]:
    """``(slot, run type)`` of every run staged in *staging_dir*, by slot."""
    root = Path(staging_dir) / STAGE
    if not root.is_dir():
        return
    for slot_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        yield (
            slot_dir.name,
            RunType.model_validate_json((slot_dir / TYPE_FILE).read_text()),
        )


def _key_text(members: Any) -> str:
    """A typed key's text from its JSON members, as :func:`typed_key` writes it."""
    return json.dumps(members, separators=(",", ":"), ensure_ascii=False)


def key_values(key: str) -> list[Any]:
    """The identity values a :func:`typed_key` text holds."""
    out: list[Any] = []
    for member in json.loads(key):
        if member is None:
            out.append(None)
            continue
        kind, value = member
        if kind == "t":
            value = dt.datetime.fromisoformat(value)
        elif kind == "d":
            value = dt.date.fromisoformat(value)
        elif kind == "h":
            value = dt.time.fromisoformat(value)
        out.append(value)
    return out


def _owner_key(owned: OwnedEdge, skey: str, tkey: str, props: Mapping[str, Any]) -> str:
    """The key of the vertex that owns an edge, as its own key is written."""
    if owned.side == "source":
        return skey
    if owned.side == "target":
        return tkey
    assert owned.owner_property is not None
    return typed_key([props.get(owned.owner_property)])


def _coerce(
    doc: dict[str, Any], typed: Mapping[str, Property], where: str = ""
) -> None:
    """Replace each typed property of *doc*, in place, by its stored value.

    Raises:
        ValueError: A value does not fit its field's type, naming the field.
    """
    for name, field in typed.items():
        if doc.get(name) is None:
            continue
        try:
            doc[name] = stored_value(doc[name], field)
        except ValueError as exc:
            raise ValueError(f"{where}field {name!r}: {exc}") from None


def _with_replace(
    row: dict[str, Any],
    doc: Mapping[str, Any],
    union: Sequence[str],
    replace: Collection[str],
) -> dict[str, Any]:
    """*row* with ``replace``: the union fields of *replace* that *doc* carries."""
    fields = [f for f in union if f in replace and f in doc]
    if fields:
        row["replace"] = fields
    return row


def _normalized(doc: dict[str, Any], union: Sequence[str]) -> dict[str, Any]:
    """*doc* with its union fields as an upsert onto nothing leaves them."""
    for field in union:
        if field in doc:
            doc[field] = union_members(None, doc[field])
    return doc


def _reject(seq: list[int], reason: str, row: dict[str, Any]) -> bytes:
    return dumps({"seq": seq, "reason": reason, "row": encode(row)})
