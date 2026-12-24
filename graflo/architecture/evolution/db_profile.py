"""Update :class:`~graflo.architecture.schema.database_features.DatabaseProfile` after vertex changes."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from graflo.architecture.graph_types import EdgeId, EdgePhysicalKey, Index
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.database_features import (
    DatabaseProfile,
    DefaultPropertyValues,
    EdgePhysicalSpec,
    EdgePropertyDefaults,
    append_index,
)
from graflo.architecture.schema.edge_ref import EdgeRef

from .refusal_subjects import edge_subject, prop_subject

if TYPE_CHECKING:
    from graflo.architecture.schema.core import CoreSchema

logger = logging.getLogger(__name__)


def _merge_vertex_default_maps(
    a: dict[str, Any], b: dict[str, Any], *, label: str, owner: str | None = None
) -> dict[str, Any]:
    """Union two per-property maps, refusing two values for one property.

    *owner* is the vertex or edge subject the maps belong to; given, a conflict
    is an op refusal about ``owner.property``, otherwise a plain error.
    """
    out = dict(a)
    for pk, pv in b.items():
        if pk in out and out[pk] != pv:
            message = f"Conflicting {label} for property {pk!r}: {out[pk]!r} vs {pv!r}"
            if owner is None:
                raise ValueError(message)
            raise OpRefusal(
                message,
                check="definition-conflict",
                subjects=(prop_subject(owner, pk),),
            )
        out[pk] = pv
    return out


def _physical_subject(key: EdgePhysicalKey) -> str:
    """An edge spec's physical key as a refusal subject; the purpose is dropped."""
    source, target, relation, _ = key
    return edge_subject(source, target, relation)


def apply_vertex_removal_to_db_profile(
    profile: DatabaseProfile, removed: set[str]
) -> None:
    """Drop logical vertex keys and edge entries that reference removed vertices."""
    if not removed:
        return
    for name in removed:
        profile.vertex_storage_names.pop(name, None)
        profile.vertex_property_names.pop(name, None)
        profile.vertex_indexes.pop(name, None)

    dpv = profile.default_property_values
    if dpv is not None:
        for name in removed:
            dpv.vertices.pop(name, None)
        dpv.edges = [
            e for e in dpv.edges if e.source not in removed and e.target not in removed
        ]

    profile.edge_specs = [
        s
        for s in profile.edge_specs
        if s.source not in removed and s.target not in removed
    ]


def db_profile_of(
    profile: DatabaseProfile, declares: CoreSchema, core: CoreSchema
) -> DatabaseProfile:
    """A copy of *profile* with only what it says of *core*'s elements.

    *declares* is the profile's own schema: *core*, or one that adds to it. What
    names an added type, edge or property goes, an index over one whole, since
    it is no index of *core*'s properties alone. An entry that says nothing goes
    too, so two profiles that store *core* alike are equal.
    """
    out = profile.model_copy(deep=True)
    vertices = {v.name: v for v in core.vertex_config.vertices}
    apply_vertex_removal_to_db_profile(
        out, declares.vertex_config.vertex_set - vertices.keys()
    )
    kept_edges = {e.edge_id: e for e in core.edge_config.values()}
    apply_edge_id_removal_to_db_profile(
        out,
        {e.edge_id for e in declares.edge_config.values()} - kept_edges.keys(),
    )
    retain_native_inverses(out, {r for _, _, r in kept_edges if r is not None})

    def added(grown: Any, held: Any) -> set[str]:
        return {f.name for f in grown.properties} - {f.name for f in held.properties}

    new_fields = {
        v.name: added(v, vertices[v.name])
        for v in declares.vertex_config.vertices
        if v.name in vertices
    }
    new_edge_fields = {
        e.edge_id: added(e, kept_edges[e.edge_id])
        for e in declares.edge_config.values()
        if e.edge_id in kept_edges
    }

    def without(entries: Mapping[str, Any], names: set[str]) -> dict[str, Any]:
        return {name: value for name, value in entries.items() if name not in names}

    def indexes(entries: list[Index], names: set[str]) -> list[Index]:
        return [index for index in entries if not names & set(index.properties)]

    out.vertex_indexes = {
        name: kept
        for name, entries in out.vertex_indexes.items()
        if (kept := indexes(entries, new_fields.get(name, set())))
    }
    out.vertex_property_names = {
        name: kept
        for name, entries in out.vertex_property_names.items()
        if (kept := without(entries, new_fields.get(name, set())))
    }
    specs = [
        spec.model_copy(
            update={
                "indexes": indexes(
                    spec.indexes, new_edge_fields.get(spec.edge_id, set())
                ),
                "property_names": without(
                    spec.property_names, new_edge_fields.get(spec.edge_id, set())
                ),
            }
        )
        for spec in out.edge_specs
    ]
    out.edge_specs = [
        spec
        for spec in specs
        if spec
        != EdgePhysicalSpec(
            source=spec.source, target=spec.target, relation=spec.relation
        )
    ]
    if (defaults := out.default_property_values) is not None:
        by_vertex = {
            name: kept
            for name, values in defaults.vertices.items()
            if (kept := without(values, new_fields.get(name, set())))
        }
        by_edge = [
            entry.model_copy(update={"values": kept})
            for entry in defaults.edges
            if (
                kept := without(entry.values, new_edge_fields.get(entry.edge_id, set()))
            )
        ]
        out.default_property_values = (
            DefaultPropertyValues(vertices=by_vertex, edges=by_edge)
            if by_vertex or by_edge
            else None
        )
    return out


def apply_vertex_merge_to_db_profile(
    profile: DatabaseProfile,
    from_vertices: set[str],
    into: str,
) -> None:
    """Remap logical vertex keys in *profile* when merging *from_vertices* into *into*."""
    remap_vertices_in_db_profile(profile, {v: into for v in from_vertices})


def remap_vertices_in_db_profile(
    profile: DatabaseProfile, mapping: dict[str, str]
) -> None:
    """Remap logical vertex keys in *profile* by *mapping*, in one pass.

    Every key is looked up once against its original name, so a chain or a
    swap resolves without an intermediate state; keys landing on one name
    merge (index lists union, an index stated two ways is refused; default
    maps union; storage names must agree).
    """
    m = {k: v for k, v in mapping.items() if k != v}
    if not m:
        return

    new_vs: dict[str, str] = {}
    for k, v in profile.vertex_storage_names.items():
        nk = m.get(k, k)
        if nk in new_vs and new_vs[nk] != v:
            raise OpRefusal(
                f"Conflicting vertex_storage_names for logical {nk!r}: "
                f"{new_vs[nk]!r} vs {v!r}",
                check="definition-conflict",
                subjects=(nk,),
            )
        new_vs[nk] = v
    profile.vertex_storage_names = new_vs

    new_vi: dict[str, list[Any]] = {}
    for k, vlist in profile.vertex_indexes.items():
        nk = m.get(k, k)
        merged = new_vi.setdefault(nk, [])
        for index in vlist:
            try:
                append_index(merged, index, owner=f"vertex {nk!r}")
            except ValueError as exc:
                raise OpRefusal(
                    str(exc), check="definition-conflict", subjects=(nk,)
                ) from None
    profile.vertex_indexes = new_vi

    profile.edge_specs = [
        s.model_copy(
            update={
                "source": m.get(s.source, s.source),
                "target": m.get(s.target, s.target),
            },
            deep=True,
        )
        for s in profile.edge_specs
    ]

    # Merged vertices pool their properties, so their physical names union;
    # two different physical names for one logical property cannot both hold.
    merged_vpn: dict[str, dict[str, str]] = {}
    for k, names in profile.vertex_property_names.items():
        nk = m.get(k, k)
        merged_vpn[nk] = _merge_vertex_default_maps(
            merged_vpn.get(nk, {}),
            dict(names),
            label="vertex_property_names",
            owner=nk,
        )
    profile.vertex_property_names = merged_vpn

    dpv = profile.default_property_values
    if dpv is None:
        return

    merged_vert: dict[str, dict[str, Any]] = {}
    for k, props in dpv.vertices.items():
        nk = m.get(k, k)
        if nk not in merged_vert:
            merged_vert[nk] = dict(props)
        else:
            merged_vert[nk] = _merge_vertex_default_maps(
                merged_vert[nk],
                dict(props),
                label="default_property_values.vertices",
                owner=nk,
            )
    object.__setattr__(dpv, "vertices", merged_vert)

    new_edges: list[EdgePropertyDefaults] = []
    for e in dpv.edges:
        src = m.get(e.source, e.source)
        tgt = m.get(e.target, e.target)
        new_edges.append(
            EdgePropertyDefaults(
                source=src,
                target=tgt,
                relation=e.relation,
                values=dict(e.values),
            )
        )
    object.__setattr__(dpv, "edges", new_edges)


def _rewrite_index_fields(indexes: list[Index], renames: dict[str, str]) -> list[Index]:
    if not renames:
        return indexes
    new_indexes: list[Index] = []
    for idx in indexes:
        new_fields = [renames.get(f, f) for f in idx.properties]
        if new_fields == list(idx.properties):
            new_indexes.append(idx)
            continue
        new_indexes.append(idx.model_copy(update={"properties": new_fields}, deep=True))
    return new_indexes


def apply_property_rename_to_db_profile(
    profile: DatabaseProfile,
    renames: dict[str, dict[str, str]],
) -> None:
    """Rewrite vertex property names referenced by a :class:`DatabaseProfile`.

    ``renames`` maps each vertex name to a per-vertex ``{old_property: new_property}``
    map. Updates:

    - ``profile.vertex_indexes[vertex_name]`` field tuples.
    - ``profile.vertex_property_names[vertex_name]`` keys.
    - ``profile.default_property_values.vertices[vertex_name]`` keys.

    Edge specs are left alone: their index fields name *edge* attributes, and
    renaming a vertex property does not rename an edge property -- not even
    one copied from that property by ``vertex_weights``, which keeps its name.
    """
    if not renames:
        return

    new_vertex_indexes: dict[str, list[Index]] = {}
    for vertex_name, indexes in profile.vertex_indexes.items():
        per_vertex = renames.get(vertex_name) or {}
        new_vertex_indexes[vertex_name] = _rewrite_index_fields(
            list(indexes), per_vertex
        )
    profile.vertex_indexes = new_vertex_indexes

    # A physical name belongs to the property, not to its logical name.
    new_vpn: dict[str, dict[str, str]] = {}
    for vertex_name, names in profile.vertex_property_names.items():
        per_vertex = renames.get(vertex_name) or {}
        new_vpn[vertex_name] = {
            per_vertex.get(logical, logical): physical
            for logical, physical in names.items()
        }
    profile.vertex_property_names = new_vpn

    dpv = profile.default_property_values
    if dpv is None:
        return

    new_dpv_vertices: dict[str, dict[str, Any]] = {}
    for vertex_name, props in dpv.vertices.items():
        per_vertex = renames.get(vertex_name) or {}
        new_props: dict[str, Any] = {}
        for prop_name, value in props.items():
            new_props[per_vertex.get(prop_name, prop_name)] = value
        new_dpv_vertices[vertex_name] = new_props
    object.__setattr__(dpv, "vertices", new_dpv_vertices)


def apply_property_removal_to_db_profile(
    profile: DatabaseProfile,
    removals: dict[str, set[str]],
) -> None:
    """Drop what *profile* holds for removed vertex properties.

    ``removals`` maps each vertex name to the fields removed from it. Index
    fields, stored names and defaults go; an index left with no field goes too.
    Edge specs are left alone, as in :func:`apply_property_rename_to_db_profile`.
    """
    if not removals:
        return

    for vertex_name, indexes in list(profile.vertex_indexes.items()):
        removed = removals.get(vertex_name, set())
        if not removed:
            continue
        kept: list[Index] = []
        for index in indexes:
            fields = [field for field in index.properties if field not in removed]
            if fields:
                kept.append(index.model_copy(update={"properties": fields}))
        profile.vertex_indexes[vertex_name] = kept

    profile.vertex_property_names = {
        vertex_name: {
            logical: physical
            for logical, physical in names.items()
            if logical not in removals.get(vertex_name, set())
        }
        for vertex_name, names in profile.vertex_property_names.items()
    }

    dpv = profile.default_property_values
    if dpv is None:
        return
    vertices = {
        vertex_name: {
            name: value
            for name, value in props.items()
            if name not in removals.get(vertex_name, set())
        }
        for vertex_name, props in dpv.vertices.items()
    }
    object.__setattr__(dpv, "vertices", vertices)


def apply_relation_rename_to_db_profile(
    profile: DatabaseProfile, relation_renames: dict[str, str]
) -> None:
    """Rename logical edge relation keys in edge specs/default edge values."""
    if not relation_renames:
        return
    new_specs: list[EdgePhysicalSpec] = []
    for spec in profile.edge_specs:
        new_relation = (
            relation_renames.get(spec.relation, spec.relation)
            if spec.relation is not None
            else spec.relation
        )
        new_specs.append(
            spec.model_copy(
                update={"relation": new_relation},
                deep=True,
            )
        )
    profile.edge_specs = new_specs
    profile.native_inverses = [
        relation_renames.get(relation, relation) for relation in profile.native_inverses
    ]

    dpv = profile.default_property_values
    if dpv is None:
        return
    object.__setattr__(
        dpv,
        "edges",
        [
            edge.model_copy(
                update={
                    "relation": (
                        relation_renames.get(edge.relation, edge.relation)
                        if edge.relation is not None
                        else edge.relation
                    )
                },
                deep=True,
            )
            for edge in dpv.edges
        ],
    )


def apply_relation_removal_to_db_profile(
    profile: DatabaseProfile, removed_relations: set[str]
) -> None:
    """Drop edge specs/default values for removed relation names."""
    if not removed_relations:
        return
    profile.edge_specs = [
        spec for spec in profile.edge_specs if spec.relation not in removed_relations
    ]
    retain_native_inverses(profile, set(profile.native_inverses) - removed_relations)
    dpv = profile.default_property_values
    if dpv is None:
        return
    object.__setattr__(
        dpv,
        "edges",
        [edge for edge in dpv.edges if edge.relation not in removed_relations],
    )


def retain_native_inverses(profile: DatabaseProfile, relations: set[str]) -> None:
    """Keep only the native inverses of ``relations``.

    A native inverse is keyed by relation, so removing edges drops it only once
    the relation has no edge left; callers pass the relations that survive.
    """
    kept = [relation for relation in profile.native_inverses if relation in relations]
    if kept != profile.native_inverses:
        profile.native_inverses = kept


def apply_edge_id_removal_to_db_profile(
    profile: DatabaseProfile, removed_edge_ids: set[EdgeId]
) -> None:
    """Drop edge specs/default values for removed logical edge triples."""
    if not removed_edge_ids:
        return
    profile.edge_specs = [
        spec for spec in profile.edge_specs if spec.edge_id not in removed_edge_ids
    ]
    dpv = profile.default_property_values
    if dpv is None:
        return
    object.__setattr__(
        dpv,
        "edges",
        [edge for edge in dpv.edges if edge.edge_id not in removed_edge_ids],
    )


def merge_relation_entries_in_db_profile(profile: DatabaseProfile) -> None:
    """Merge duplicate edge-spec/default entries created by relation remaps."""
    merged_specs: dict[EdgePhysicalKey, EdgePhysicalSpec] = {}
    for spec in profile.edge_specs:
        key = spec.physical_key
        current = merged_specs.get(key)
        if current is None:
            merged_specs[key] = spec
            continue
        if current.relation_name != spec.relation_name:
            raise OpRefusal(
                "Conflicting relation_name while merging relation entries for "
                f"{key}: {current.relation_name!r} vs {spec.relation_name!r}",
                check="definition-conflict",
                subjects=(_physical_subject(key),),
            )
        if current.indexes_mode != spec.indexes_mode:
            raise OpRefusal(
                "Conflicting indexes_mode while merging relation entries for "
                f"{key}: {current.indexes_mode!r} vs {spec.indexes_mode!r}",
                check="definition-conflict",
                subjects=(_physical_subject(key),),
            )
        merged_specs[key] = current.model_copy(
            update={
                "indexes": list(current.indexes) + list(spec.indexes),
                "property_names": _merge_vertex_default_maps(
                    dict(current.property_names),
                    dict(spec.property_names),
                    label=f"property_names while merging relation entries for {key}",
                    owner=_physical_subject(key),
                ),
            },
            deep=True,
        )
    profile.edge_specs = list(merged_specs.values())

    dpv = profile.default_property_values
    if dpv is None:
        return
    merged_defaults: dict[EdgeId, EdgePropertyDefaults] = {}
    for edge in dpv.edges:
        current = merged_defaults.get(edge.edge_id)
        if current is None:
            merged_defaults[edge.edge_id] = edge
            continue
        merged_values = _merge_vertex_default_maps(
            dict(current.values),
            dict(edge.values),
            label="default_property_values.edges",
            owner=edge_subject(*edge.edge_id),
        )
        merged_defaults[edge.edge_id] = current.model_copy(
            update={"values": merged_values}, deep=True
        )
    object.__setattr__(dpv, "edges", list(merged_defaults.values()))


def apply_edge_property_rename_to_db_profile(
    profile: DatabaseProfile,
    renames_by_relation: dict[str, dict[str, str]],
    *,
    renames_by_edge: Mapping[EdgeId, dict[str, str]] | None = None,
) -> None:
    """Rename edge property references in edge indexes/default values."""
    by_edge = renames_by_edge or {}
    if not renames_by_relation and not by_edge:
        return

    def _renames(ref: EdgeRef) -> dict[str, str]:
        out = (
            dict(renames_by_relation.get(ref.relation, {}))
            if ref.relation is not None
            else {}
        )
        return out | by_edge.get(ref.edge_id, {})

    new_specs: list[EdgePhysicalSpec] = []
    for spec in profile.edge_specs:
        renames = _renames(spec)
        new_specs.append(
            spec.model_copy(
                update={
                    "indexes": _rewrite_index_fields(list(spec.indexes), renames),
                    "property_names": {
                        renames.get(logical, logical): physical
                        for logical, physical in spec.property_names.items()
                    },
                },
                deep=True,
            )
        )
    profile.edge_specs = new_specs
    dpv = profile.default_property_values
    if dpv is None:
        return
    new_edges: list[EdgePropertyDefaults] = []
    for edge in dpv.edges:
        renames = _renames(edge)
        values = {renames.get(name, name): value for name, value in edge.values.items()}
        new_edges.append(edge.model_copy(update={"values": values}, deep=True))
    object.__setattr__(dpv, "edges", new_edges)


def apply_edge_property_removal_to_db_profile(
    profile: DatabaseProfile,
    removals_by_relation: dict[str, set[str]],
    *,
    removals_by_edge: Mapping[EdgeId, set[str]] | None = None,
) -> None:
    """Remove edge property references from edge indexes/default values."""
    by_edge = removals_by_edge or {}
    if not removals_by_relation and not by_edge:
        return

    def _removals(ref: EdgeRef) -> set[str]:
        out = (
            set(removals_by_relation.get(ref.relation, set()))
            if ref.relation is not None
            else set()
        )
        return out | by_edge.get(ref.edge_id, set())

    updated_specs: list[EdgePhysicalSpec] = []
    for spec in profile.edge_specs:
        removals = _removals(spec)
        if not removals:
            updated_specs.append(spec)
            continue
        indexes: list[Index] = []
        for index in spec.indexes:
            fields = [field for field in index.properties if field not in removals]
            if fields:
                indexes.append(
                    index.model_copy(update={"properties": fields}, deep=True)
                )
        updated_specs.append(spec.model_copy(update={"indexes": indexes}, deep=True))
    profile.edge_specs = updated_specs

    dpv = profile.default_property_values
    if dpv is None:
        return
    new_edges: list[EdgePropertyDefaults] = []
    for edge in dpv.edges:
        removals = _removals(edge)
        if not removals:
            new_edges.append(edge)
            continue
        values = {
            name: value for name, value in edge.values.items() if name not in removals
        }
        new_edges.append(edge.model_copy(update={"values": values}, deep=True))
    object.__setattr__(dpv, "edges", new_edges)


def apply_inverse_edges_to_db_profile(
    profile: DatabaseProfile,
    relation_map: dict[str, str],
    created: set[EdgeId],
) -> None:
    """Give each created inverse edge a copy of its forward edge's specs and defaults.

    Only edges the op created are touched: an inverse edge that already existed
    keeps whatever physical profile its author gave it. ``relation_name`` is not
    copied -- it is the storage type name, and copying it would store the
    forward and inverse relations as one physical type. Native inverses are keyed by relation
    and are refused alongside explicit inverse edges, so there is none to copy.
    """
    if not relation_map or not created:
        return

    def _created_inverse(
        source: str, target: str, relation: str | None
    ) -> EdgeId | None:
        if relation is None or relation not in relation_map:
            return None
        inverse_id: EdgeId = (target, source, relation_map[relation])
        return inverse_id if inverse_id in created else None

    existing_spec_keys = {spec.physical_key for spec in profile.edge_specs}
    new_specs = list(profile.edge_specs)
    for spec in profile.edge_specs:
        inverse_id = _created_inverse(spec.source, spec.target, spec.relation)
        if inverse_id is None:
            continue
        inverse_spec = EdgePhysicalSpec(
            source=inverse_id[0],
            target=inverse_id[1],
            relation=inverse_id[2],
            purpose=spec.purpose,
            indexes=[idx.model_copy(deep=True) for idx in spec.indexes],
            indexes_mode=spec.indexes_mode,
        )
        if inverse_spec.physical_key not in existing_spec_keys:
            new_specs.append(inverse_spec)
            existing_spec_keys.add(inverse_spec.physical_key)
    profile.edge_specs = new_specs

    dpv = profile.default_property_values
    if dpv is None:
        return
    existing_default_ids = {entry.edge_id for entry in dpv.edges}
    new_defaults = list(dpv.edges)
    for entry in dpv.edges:
        inverse_id = _created_inverse(entry.source, entry.target, entry.relation)
        if inverse_id is None or inverse_id in existing_default_ids:
            continue
        new_defaults.append(
            EdgePropertyDefaults(
                source=inverse_id[0],
                target=inverse_id[1],
                relation=inverse_id[2],
                values=dict(entry.values),
            )
        )
        existing_default_ids.add(inverse_id)
    object.__setattr__(dpv, "edges", new_defaults)


def union_default_property_values(
    left: DefaultPropertyValues | None, right: DefaultPropertyValues | None
) -> DefaultPropertyValues | None:
    """Union two default-value blocks, refusing two defaults for one property.

    A default is a physical DDL claim about one attribute of one type, so two
    sides supplying different ones is a contradiction rather than an ordering:
    whichever the fold elected would silently decide what a column holds for
    every row written without that attribute.
    """
    if left is None or right is None:
        source = left if right is None else right
        return source.model_copy(deep=True) if source is not None else None

    vertices: dict[str, dict[str, Any]] = {
        name: dict(values) for name, values in left.vertices.items()
    }
    for name, values in right.vertices.items():
        if name not in vertices:
            vertices[name] = dict(values)
            continue
        vertices[name] = _merge_vertex_default_maps(
            vertices[name],
            dict(values),
            label=f"default_property_values on vertex {name!r}",
        )

    edges: dict[EdgeId, EdgePropertyDefaults] = {}
    for entry in list(left.edges) + list(right.edges):
        current = edges.get(entry.edge_id)
        if current is None:
            edges[entry.edge_id] = entry.model_copy(deep=True)
            continue
        edges[entry.edge_id] = current.model_copy(
            update={
                "values": _merge_vertex_default_maps(
                    dict(current.values),
                    dict(entry.values),
                    label=f"default_property_values on edge {entry.edge_id!r}",
                )
            },
            deep=True,
        )

    return DefaultPropertyValues(vertices=vertices, edges=list(edges.values()))


def _merge_declared_scalar(
    left: DatabaseProfile,
    right: DatabaseProfile,
    field: str,
) -> Any:
    """The declared value of a single-valued profile key, refusing two of them.

    Presence is read from ``skip_defaults=True`` rather than from the value:
    ``db_flavor`` defaults to Arango, so a value-based fold cannot tell a side
    that *declared* Arango from one that never spoke, and would let an
    undeclared left silently retarget a right that named its backend.
    """
    left_declared = left.to_dict(skip_defaults=True)
    right_declared = right.to_dict(skip_defaults=True)
    if field not in left_declared:
        return right_declared.get(field, getattr(left, field))
    if field not in right_declared:
        return left_declared[field]
    if left_declared[field] != right_declared[field]:
        hint = (
            " (set MergeManifestsOp.target_namespace to choose one)"
            if field == "target_namespace"
            else ""
        )
        raise ValueError(
            f"merge_manifests: conflicting {field}: "
            f"{left_declared[field]!r} vs {right_declared[field]!r}{hint}"
        )
    return left_declared[field]
