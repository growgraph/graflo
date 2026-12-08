"""The rewrites of resource pipelines an op cascades into.

Each rewrite is a function of one typed step, applied at every level by
:func:`.pipeline_fold.fold_pipeline`; a changed step is built anew and
validated (:func:`.pipeline_fold.revised`). An edge step's intents are the step
itself and each of its ``links``.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Collection, Mapping, Sequence
from functools import partial
from typing import Any

from graflo.architecture.contract.ingestion.resource import (
    EdgeInferSpec,
    ResourceExtraWeightEntry,
    iter_steps,
    role_reach,
)
from graflo.architecture.contract.ingestion.steps import (
    ActorConfig,
    DescendActorConfig,
    EdgeActorConfig,
    EdgeLinkConfig,
    TransformActorConfig,
    VertexActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.refusal import OpRefusal

from .pipeline_fold import Scope, StepResult, fold_pipeline, revised
from .refusal_subjects import edge_subject, names, prop_subject

logger = logging.getLogger(__name__)

#: One source→target binding of an edge step: the step, or one of its links.
EdgeIntent = EdgeActorConfig | EdgeLinkConfig

_SIDES = ("source", "target")
_PRIMARY_SELECTORS = (None, "identity")


def _intents(step: EdgeActorConfig) -> list[EdgeIntent]:
    """The step and each of its links."""
    return [step, *(step.links or [])]


def _with_links(
    step: EdgeActorConfig,
    rewrite: Callable[[EdgeIntent], dict[str, Any]],
) -> EdgeActorConfig:
    """*step* with ``rewrite(intent)``'s changes applied to it and to each link."""
    changes = rewrite(step)
    if step.links:
        changes["links"] = [revised(link, **rewrite(link)) for link in step.links]
    return revised(step, **changes)


# --- vertex weights ----------------------------------------------------------


def rewrite_vertex_weights_vertex_field_names(
    weights: Sequence[Any],
    renames_by_vertex: dict[str, dict[str, str]],
) -> list[dict[str, Any]]:
    """Rewrite :class:`~graflo.architecture.graph_types.Weight` references to vertex fields.

    Each weight's ``name`` selects the logical vertex whose ``renames_by_vertex[name]``
    map applies (old field name -> new field name). ``filter`` and ``map`` keys
    name vertex fields and follow the rename.

    The edge attribute a weight writes does **not** follow it: that name belongs
    to the edge, and renaming it is ``rename_edge_properties``' job. A renamed
    entry of ``fields`` -- whose attribute name *is* the vertex field's name -- is
    therefore moved to ``map`` as ``{new_field: old_attribute}`` -- unless ``map``
    already uses that key, in which case it cannot name a second attribute and the
    ``fields`` entry is renamed instead (with a warning).
    """
    from graflo.architecture.graph_types import Weight

    if not weights:
        return []
    out: list[dict[str, Any]] = []
    for raw in weights:
        w = Weight.model_validate(raw)
        per = {}
        vn = w.name
        if isinstance(vn, str) and vn in renames_by_vertex:
            per = renames_by_vertex[vn]
        if per:

            def _remap_obs_key(obs_key: Any, _per: dict = per) -> Any:
                if isinstance(obs_key, str):
                    return _per.get(obs_key, obs_key)
                return obs_key

            new_map = {_remap_obs_key(k): v for k, v in dict(w.map).items()}
            new_fields: list[Any] = []
            for fname in w.fields:
                if not isinstance(fname, str) or fname not in per:
                    new_fields.append(fname)
                elif per[fname] not in new_map:
                    new_map[per[fname]] = w.cfield(fname)
                else:
                    # The field also feeds a `map` entry, and one map key cannot
                    # name two attributes: the fields-derived one follows the rename.
                    logger.warning(
                        "vertex_weights on %r: %r is both in `fields` and a `map` "
                        "key, so its `fields` attribute is renamed to %r",
                        vn,
                        fname,
                        w.cfield(per[fname]),
                    )
                    new_fields.append(per[fname])
            new_filter = {_remap_obs_key(k): v for k, v in dict(w.filter).items()}
            w = w.model_copy(
                update={"fields": new_fields, "map": new_map, "filter": new_filter}
            )
        out.append(w.to_dict(skip_defaults=False))
    return out


def rewrite_extra_weights_vertex_field_names(
    entries: Sequence[ResourceExtraWeightEntry],
    renames_by_vertex: dict[str, dict[str, str]],
) -> list[ResourceExtraWeightEntry]:
    """``extra_weights`` with each entry's ``vertex_weights`` following vertex field renames."""
    if not renames_by_vertex:
        return list(entries)
    return [
        revised(
            entry,
            vertex_weights=rewrite_vertex_weights_vertex_field_names(
                entry.vertex_weights, renames_by_vertex
            ),
        )
        for entry in entries
    ]


def renamed_weight_names(
    weights: Sequence[Any], vertex_name: Callable[[str], str]
) -> list[Any]:
    """*weights* with each ``name`` renamed.

    ``Weight.name`` on an edge step is a *vertex* name — it selects which endpoint's
    observation columns the weight reads — and ``collect_vertex_names_from_pipeline``
    counts it as a vertex reference. Missing it leaves a pipeline pointing at a type
    the schema no longer has.
    """
    from graflo.architecture.graph_types import Weight

    out: list[Any] = []
    for weight in weights:
        if isinstance(weight, dict) and isinstance(weight.get("name"), str):
            out.append({**weight, "name": vertex_name(weight["name"])})
        elif isinstance(weight, Weight) and isinstance(weight.name, str):
            out.append(revised(weight, name=vertex_name(weight.name)))
        else:
            out.append(weight)
    return out


# --- selectors ----------------------------------------------------------------


def _renamed_selector(selector: Any, vertex_name: Callable[[str], str]) -> Any:
    """A per-class endpoint selector with its classes renamed.

    Classes merged into one keep a single entry when they selected the same
    identity. Selecting different ones leaves the merged class with no single
    way to be matched, which is refused rather than settled by dict order.
    """
    if not isinstance(selector, dict):
        return selector
    out: dict[str, Any] = {}
    for vertex, plain in selector.items():
        new = vertex_name(vertex) if isinstance(vertex, str) else vertex
        if new in out and out[new] != plain:
            raise OpRefusal(
                f"merging {vertex!r} into {new!r} leaves an edge endpoint with two "
                f"selectors for it ({out[new]!r} and {plain!r}); give the step one "
                "selector for the merged class first",
                check="pipeline-conflict",
                subjects=names({vertex, new}),
            )
        out[new] = plain
    return out


def _selector_classes_renamed(
    intent: EdgeIntent, vertex_name: Callable[[str], str]
) -> dict[str, Any]:
    """Changes renaming the classes of *intent*'s per-class selectors."""
    return {
        f"{side}_match": _renamed_selector(
            getattr(intent, f"{side}_match"), vertex_name
        )
        for side in _SIDES
        if isinstance(getattr(intent, f"{side}_match"), dict)
    }


# --- routers ------------------------------------------------------------------


def evolve_router(
    router: VertexRouterActorConfig,
    classes: Mapping[str, str | None],
    *,
    declared: Collection[str] | None = None,
) -> list[VertexRouterActorConfig]:
    """The routers that replace a router once an op maps its classes by *classes*.

    *classes* maps an old class to its new name, or to ``None`` when the op
    removes it; a class it does not name is unchanged. *declared* is the
    schema's classes before the op. Every discriminator value must route as
    before, to its class renamed (or nowhere, if it was removed): the table's
    values and ``vertex_types`` are renamed, and a pass-through router gains
    ``{old: new}`` for each renamed class it reaches. A value that named no
    class may come to route to a new name -- as an open router always routes
    a declared name -- but only when the router reached every class renamed
    onto it.

    Where those fields cannot say that -- a ``vertex_types`` router reaching
    one class of a merge and not another, or a removed table entry whose key
    names a class -- the router is closed instead: ``type_map_only`` over
    exactly the values it accepted, then renamed.

    A merge of classes the router projects differently -- each its own
    ``vertex_from_map`` entry, or the shared ``from`` -- cannot keep one
    projection per class: the router is split into closed routers on the same
    ``type_field`` and ``role``, one per projection, each keyed by the values
    that reached its classes. The values stay disjoint, so no row is routed
    twice. Without *declared* the router's reach is unknown; it is neither
    closed nor split, and colliding projections are unioned.

    Without *declared*, a new name is taken to be new to the schema and every
    other name to be declared.

    Returns the replacing routers: one as a rule, none when the router routes
    nothing any more, several when it was split.

    Raises:
        OpRefusal: If a merge joins a class the router only looks up with one
            it writes; one class cannot be both.
    """
    mapping = {old: new for old, new in classes.items() if old != new}
    reach = router.reach(declared)
    known_before = (
        set(declared) if declared is not None else _assumed_declared(router, mapping)
    )
    _refuse_mixed_lookup(router, mapping, reach, known_before)
    if reach is not None:
        pieces = _projection_pieces(router, mapping, reach, known_before)
        if len(pieces) > 1:
            closed = _closed_router(router, reach)
            out: list[VertexRouterActorConfig] = []
            for piece in pieces:
                renamed = _renamed_router(_router_piece(closed, piece), mapping, reach)
                if renamed is not None and not _routes_nothing(renamed):
                    out.append(renamed)
            return out

    known_after = (known_before - set(mapping)) | {
        new for new in mapping.values() if new is not None
    }
    candidate = _renamed_router(router, mapping, reach)
    if not _routes_as_before(
        router, candidate, mapping, reach, known_before, known_after
    ):
        if reach is None:
            logger.warning(
                "vertex_router on %r: renaming %s changes what it routes, and "
                "without the schema's classes it cannot be closed",
                router.type_field,
                sorted(mapping),
            )
        else:
            candidate = _renamed_router(_closed_router(router, reach), mapping, reach)
    return [] if candidate is None or _routes_nothing(candidate) else [candidate]


def _projection_key(projection: Any) -> str:
    return json.dumps(projection, sort_keys=True, default=str)


def _projection_pieces(
    router: VertexRouterActorConfig,
    mapping: Mapping[str, str | None],
    reach: frozenset[str],
    known_before: set[str],
) -> list[frozenset[str]]:
    """The classes of *reach* grouped into routers that each keep one projection.

    A class merged with others the router projects differently goes to the
    piece of its projection; every other class stays in the first piece. One
    piece when no merge mixes projections.
    """
    vertex_from_map = router.vertex_from_map or {}
    shared = router.from_doc
    groups: dict[str, set[str]] = {}
    for old, new in mapping.items():
        if new is not None:
            groups.setdefault(new, {new} & known_before).add(old)
    by_projection: dict[str, set[str]] = {}
    first: set[str] = set(reach)
    for _target, members in sorted(groups.items()):
        projections: dict[str, set[str]] = {}
        for member in sorted(members & reach):
            projection = vertex_from_map.get(member, shared)
            projections.setdefault(_projection_key(projection), set()).add(member)
        if len(projections) < 2:
            continue
        # The first projection stays; the others move to their own pieces.
        for key, classes in list(projections.items())[1:]:
            by_projection.setdefault(key, set()).update(classes)
            first -= classes
    return [frozenset(first)] + [frozenset(c) for c in by_projection.values()]


def _router_piece(
    closed: VertexRouterActorConfig, classes: frozenset[str]
) -> VertexRouterActorConfig:
    """The part of a *closed* router whose values route to one of *classes*."""
    changes: dict[str, Any] = {
        "type_map": {
            raw: c for raw, c in (closed.type_map or {}).items() if c in classes
        }
        or None
    }
    if closed.vertex_from_map is not None:
        kept = {c: m for c, m in closed.vertex_from_map.items() if c in classes}
        changes["vertex_from_map"] = kept or None
    if isinstance(closed.lookup_only, list):
        changes["lookup_only"] = [
            c for c in closed.lookup_only if c in classes
        ] or False
    if closed.find is not None:
        changes["find"] = {c: s for c, s in closed.find.items() if c in classes} or None
    return revised(closed, **changes)


def _assumed_declared(
    router: VertexRouterActorConfig, mapping: Mapping[str, str | None]
) -> set[str]:
    """Every name the router or the op mentions, but the op's new names."""
    names_ = set(mapping)
    table = router.type_map or {}
    names_ |= {value for value in table.values() if isinstance(value, str)}
    names_ |= set(router.vertex_types or [])
    names_ |= {key for key in table if isinstance(key, str)}
    fresh = {new for new in mapping.values() if new is not None} - set(mapping)
    return names_ - fresh


def _refuse_mixed_lookup(
    router: VertexRouterActorConfig,
    mapping: Mapping[str, str | None],
    reach: frozenset[str] | None,
    known_before: set[str],
) -> None:
    """Refuse a merge of classes the router produces in different ways.

    One class cannot be both looked up and written, nor found by a secondary
    identity and written by its primary, nor found by two secondaries.
    """
    lookup = router.lookup_only
    found = router.find
    if not isinstance(lookup, list) and found is None:
        return
    groups: dict[str, set[str]] = {}
    for old, new in mapping.items():
        if new is not None:
            # A target the schema already declared is merged into, not named.
            groups.setdefault(new, {new} & known_before).add(old)
    for target, members in sorted(groups.items()):
        routed = {m for m in members if reach is None or m in reach}
        looked_up = routed & set(lookup) if isinstance(lookup, list) else set()
        if looked_up and routed - looked_up:
            raise OpRefusal(
                f"vertex_router on {router.type_field!r}: merging "
                f"{sorted(routed)} into {target!r} joins classes it only looks up "
                f"({sorted(looked_up)}) with classes it writes "
                f"({sorted(routed - looked_up)}); split the router first",
                check="pipeline-conflict",
                subjects=names(routed | {target}),
            )
        by = {m: found[m] for m in routed if m in found} if found else {}
        if by and routed - set(by):
            raise OpRefusal(
                f"vertex_router on {router.type_field!r}: merging "
                f"{sorted(routed)} into {target!r} joins classes it finds by a "
                f"secondary identity ({sorted(by)}) with classes it writes by "
                f"their primary ({sorted(routed - set(by))}); split the router "
                "first",
                check="pipeline-conflict",
                subjects=names(routed | {target}),
            )
        if len(set(by.values())) > 1:
            raise OpRefusal(
                f"vertex_router on {router.type_field!r}: merging "
                f"{sorted(routed)} into {target!r} joins classes it finds by "
                f"different secondary identities ({by}); give them one first",
                check="pipeline-conflict",
                subjects=names(routed | {target}),
            )


def _renamed_router(
    router: VertexRouterActorConfig,
    mapping: Mapping[str, str | None],
    reach: frozenset[str] | None,
) -> VertexRouterActorConfig | None:
    """*router* with its classes mapped; pass-through renames materialized.

    ``None`` when every class its ``vertex_types`` listed is gone: it routes
    nothing, and a router cannot say so.
    """

    def new_name(name: str) -> str | None:
        return mapping.get(name, name)

    changes: dict[str, Any] = {}
    table: dict[Any, Any] | None = None
    if router.type_map is not None:
        table = {}
        for raw, target in router.type_map.items():
            if not isinstance(target, str):
                table[raw] = target
            elif (mapped := new_name(target)) is not None:
                table[raw] = mapped
    if not router.type_map_only:
        # Before the op a raw `old` reached `old` with no entry; after it only
        # an entry can send it on to `new`.
        original = router.type_map or {}
        added = {
            old: new
            for old, new in mapping.items()
            if new is not None
            and old not in original
            and (reach is None or old in reach)
        }
        if added:
            table = {**(table or {}), **added}
    if table is not None:
        changes["type_map"] = table or None

    if router.vertex_types is not None:
        bound = sorted(
            {
                mapped
                for name in router.vertex_types
                if (mapped := new_name(name)) is not None
            }
        )
        if not bound:
            return None
        changes["vertex_types"] = bound

    if isinstance(router.lookup_only, list):
        changes["lookup_only"] = [
            mapped
            for mapped in dict.fromkeys(new_name(name) for name in router.lookup_only)
            if mapped is not None
        ] or False

    if router.find is not None:
        # Merged classes share one selector: _refuse_mixed_lookup has checked.
        changes["find"] = {
            mapped: selector
            for name, selector in router.find.items()
            if (mapped := new_name(name)) is not None
        } or None

    if router.vertex_from_map is not None:
        # A projection for a class the router never routes is dead, and must
        # not merge into the projection of one it does.
        changes["vertex_from_map"] = (
            _merge_vertex_from_map(
                {
                    name: columns
                    for name, columns in router.vertex_from_map.items()
                    if new_name(name) is not None and (reach is None or name in reach)
                },
                {old: new for old, new in mapping.items() if new is not None},
            )
            or None
        )
    return revised(router, **changes)


def _closed_router(
    router: VertexRouterActorConfig, reach: frozenset[str]
) -> VertexRouterActorConfig:
    """*router* closed over the raw values that reached a class of *reach*."""
    table = router.type_map or {}
    closed = {raw: target for raw, target in table.items() if target in reach}
    if not router.type_map_only:
        # A class name passed through as itself -- unless the table keys it.
        closed |= {name: name for name in sorted(reach) if name not in table}
    return revised(router, type_map=closed or None, type_map_only=True)


def _route(
    router: VertexRouterActorConfig | None, raw: Any, declared: set[str]
) -> str | None:
    """Where *router* sends *raw*; ``None`` is a router that routes nothing."""
    return None if router is None else router.route(raw, declared)


def _routes_as_before(
    before: VertexRouterActorConfig,
    after: VertexRouterActorConfig | None,
    mapping: Mapping[str, str | None],
    reach: frozenset[str] | None,
    known_before: set[str],
    known_after: set[str],
) -> bool:
    """Whether *after* routes each value as *before* did, renamed.

    Checked on every value whose route the op can change: the table keys,
    the classes it lists or maps, and the op's names. Any other value names
    the same class (or none) on both sides of the op.
    """
    witnesses: set[Any] = set(mapping) | {n for n in mapping.values() if n}
    for router in (before, after):
        if router is not None:
            witnesses |= set(router.type_map or {})
            witnesses |= set(router.vertex_types or [])
    preimages: dict[str, set[str]] = {}
    for old, new in mapping.items():
        if new is not None:
            preimages.setdefault(new, set()).add(old)
    for value in witnesses:
        was = _route(before, value, known_before)
        now = _route(after, value, known_after)
        expected = None if was is None else mapping.get(was, was)
        if now == expected:
            continue
        fresh = (
            was is None
            and now == value
            and value not in known_before
            and all(reach is None or old in reach for old in preimages.get(value, ()))
        )
        if not fresh:
            return False
    return True


def _routes_nothing(router: VertexRouterActorConfig) -> bool:
    return router.type_map_only and not router.type_map


def _merge_vertex_from_map(
    vfm: dict[str, Any], mapping: dict[str, str]
) -> dict[str, Any]:
    """Remap ``vertex_from_map`` keys, unioning the column maps that collide.

    A merge points several vertex names at one, so their per-vertex ``from`` maps
    collide. Keeping the last one silently drops the other sources' column mappings,
    which is exactly the routed data going missing. Fields present in both must agree.
    """
    out: dict[str, Any] = {}
    origin: dict[str, dict[str, str]] = {}
    for name, columns in vfm.items():
        new_name = mapping.get(name, name)
        if new_name not in out:
            out[new_name] = columns
            origin[new_name] = {field: name for field in columns or {}}
            continue
        merged = dict(out[new_name])
        for field, column in columns.items():
            if field in merged and merged[field] != column:
                raise OpRefusal(
                    f"cannot merge vertex_from_map for {new_name!r}: field {field!r} "
                    f"reads {merged[field]!r} for {origin[new_name][field]!r} but "
                    f"{column!r} for {name!r}",
                    check="pipeline-conflict",
                    subjects=(prop_subject(new_name, field),),
                )
            merged[field] = column
            origin[new_name][field] = name
        out[new_name] = merged
    return out


# --- renaming vertices and relations ----------------------------------------


def _name(mapping: Mapping[str, str] | None) -> Callable[[str], str]:
    table = mapping or {}
    return lambda value: table.get(value, value)


def _entity_names_renamed(
    intent: EdgeIntent,
    vertex_name: Callable[[str], str],
    edge_name: Callable[[str], str],
) -> dict[str, Any]:
    changes: dict[str, Any] = {
        side: vertex_name(getattr(intent, side))
        for side in _SIDES
        if getattr(intent, side) is not None
    }
    changes |= _selector_classes_renamed(intent, vertex_name)
    if intent.relation is not None:
        changes["relation"] = edge_name(intent.relation)
    if isinstance(intent, EdgeActorConfig):
        changes["vertex_weights"] = renamed_weight_names(
            intent.vertex_weights, vertex_name
        )
        if intent.relation_map is not None:
            changes["relation_map"] = {
                raw: edge_name(mapped) for raw, mapped in intent.relation_map.items()
            }
    return changes


def rewrite_entity_names_in_pipeline(
    pipeline: Sequence[ActorConfig],
    *,
    vertices: dict[str, str] | None = None,
    edges: dict[str, str] | None = None,
    declared: Collection[str] | None = None,
) -> list[ActorConfig]:
    """*pipeline* with vertices and relations renamed.

    *declared* is the schema's classes before the rename; a router is evolved
    by :func:`evolve_router` against it, and kept as it was when it would
    route nothing.

    Raises:
        OpRefusal: A rename folds classes a router projects differently.
    """
    vertex_name = _name(vertices)
    edge_name = _name(edges)

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if isinstance(step, VertexActorConfig):
            return revised(step, vertex=vertex_name(step.vertex))
        if isinstance(step, VertexRouterActorConfig) and vertices:
            evolved = evolve_router(step, vertices, declared=declared)
            if len(evolved) > 1:
                raise OpRefusal(
                    f"vertex_router on {step.type_field!r}: renaming "
                    f"{sorted(vertices)} folds classes it projects differently; "
                    "merge them with merge_vertices or canonicalize instead",
                    check="pipeline-conflict",
                    subjects=names(vertices),
                )
            return evolved[0] if evolved else step
        if isinstance(step, EdgeActorConfig):
            return _with_links(
                step,
                lambda intent: _entity_names_renamed(intent, vertex_name, edge_name),
            )
        return step

    return fold_pipeline(pipeline, rewrite)


def renamed_infer_specs(
    specs: Sequence[EdgeInferSpec],
    vertex_name: Callable[[str], str],
    edge_name: Callable[[str], str],
) -> list[EdgeInferSpec]:
    """``infer_edge_only`` / ``infer_edge_except`` with vertices and relations renamed."""
    return [
        revised(
            spec,
            source=vertex_name(spec.source),
            target=vertex_name(spec.target),
            relation=None if spec.relation is None else edge_name(spec.relation),
        )
        for spec in specs
    ]


def renamed_extra_weights(
    entries: Sequence[ResourceExtraWeightEntry],
    vertex_name: Callable[[str], str],
    edge_name: Callable[[str], str],
) -> list[ResourceExtraWeightEntry]:
    """``extra_weights`` with vertices and relations renamed.

    Each entry's edge follows by its endpoints and relation; ``vertex_weights[].name``
    is a vertex name.
    """
    out: list[ResourceExtraWeightEntry] = []
    for entry in entries:
        edge = entry.edge
        edge_changes: dict[str, Any] = {
            "source": vertex_name(edge.source),
            "target": vertex_name(edge.target),
        }
        if edge.relation is not None:
            edge_changes["relation"] = edge_name(edge.relation)
        out.append(
            revised(
                entry,
                edge=revised(edge, **edge_changes),
                vertex_weights=renamed_weight_names(entry.vertex_weights, vertex_name),
            )
        )
    return out


def rewrite_vertex_names_in_step(
    step: ActorConfig,
    mapping: dict[str, str],
    *,
    declared: Collection[str] | None = None,
) -> ActorConfig:
    """*step* with vertex names rewritten per *mapping* (see :func:`rewrite_vertex_names_in_pipeline`).

    Raises:
        ValueError: If the rewrite splits a router into several steps; use
            :func:`rewrite_vertex_names_in_pipeline`, which can hold them.
    """
    steps = rewrite_vertex_names_in_pipeline([step], mapping, declared=declared)
    if len(steps) != 1:
        raise ValueError(
            f"rewriting {sorted(mapping)} turns one step into {len(steps)}"
        )
    return steps[0]


def rewrite_vertex_names_in_pipeline(
    pipeline: Sequence[ActorConfig],
    mapping: dict[str, str],
    *,
    declared: Collection[str] | None = None,
) -> list[ActorConfig]:
    """*pipeline* with its vertex names following *mapping*.

    A router is evolved by :func:`evolve_router` against *declared* (the
    schema's classes before the rewrite): it may go, when it routes nothing
    any more, or be split. Relations are left as they are.
    """
    if not mapping:
        return list(pipeline)
    vertex_name = _name(mapping)

    def renamed(intent: EdgeIntent) -> dict[str, Any]:
        changes: dict[str, Any] = {
            side: vertex_name(getattr(intent, side))
            for side in _SIDES
            if getattr(intent, side) is not None
        }
        changes |= _selector_classes_renamed(intent, vertex_name)
        if isinstance(intent, EdgeActorConfig):
            changes["vertex_weights"] = renamed_weight_names(
                intent.vertex_weights, vertex_name
            )
        return changes

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if isinstance(step, VertexActorConfig):
            return revised(step, vertex=vertex_name(step.vertex))
        if isinstance(step, VertexRouterActorConfig):
            return evolve_router(step, mapping, declared=declared)
        if isinstance(step, EdgeActorConfig):
            return _with_links(step, renamed)
        return step

    return fold_pipeline(pipeline, rewrite)


# --- secondary identities -----------------------------------------------------


def _endpoints_pinned(
    intent: EdgeIntent,
    selectors: dict[str, str],
    roles: dict[str, frozenset[str] | None],
) -> dict[str, Any]:
    """Changes pointing *intent*'s primary-identity endpoints at a named secondary.

    Only endpoints currently resolving via the primary identity are touched: a step
    that already names a secondary identity is expressing an explicit intent that an
    identity replacement must not override. An endpoint a role fills gets a
    per-class entry for each pinned class the role can hold, so the other classes
    routed there keep matching on their own primary identity.
    """
    changes: dict[str, Any] = {}
    for side in _SIDES:
        key = f"{side}_match"
        current = getattr(intent, key)
        vertex_name = getattr(intent, side)
        if vertex_name is not None:
            pinned = (
                {vertex_name: selectors[vertex_name]}
                if vertex_name in selectors
                else {}
            )
            if pinned and current in _PRIMARY_SELECTORS:
                changes[key] = pinned[vertex_name]
                continue
        else:
            role = getattr(intent, f"{side}_role")
            if role is None or role not in roles:
                continue
            held = roles[role]
            pinned = {
                vertex: selector
                for vertex, selector in selectors.items()
                if held is None or vertex in held
            }
            if pinned and current in _PRIMARY_SELECTORS:
                changes[key] = pinned
                continue
        if pinned and isinstance(current, dict):
            changes[key] = {
                **current,
                **{
                    vertex: selector
                    for vertex, selector in pinned.items()
                    if current.get(vertex) in _PRIMARY_SELECTORS
                },
            }
    return changes


def rewrite_endpoint_selectors_in_pipeline(
    pipeline: Sequence[ActorConfig], selectors: dict[str, str]
) -> list[ActorConfig]:
    """Pin primary-identity edge endpoints of *selectors* keys to a secondary identity.

    ``selectors`` maps a vertex name to the secondary identity name its endpoints
    should select. Used by ``ReplaceIdentityOp`` with ``endpoints: pin_to_retired`` so
    edge steps keep matching on the identity that was just retired, and by merge
    for a resource that references a re-keyed member. An endpoint a router role
    fills is pinned per class (``{Class: selector}``).
    """
    if not selectors:
        return list(pipeline)
    roles = role_reach(pipeline)

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if isinstance(step, EdgeActorConfig):
            return _with_links(
                step, lambda intent: _endpoints_pinned(intent, selectors, roles)
            )
        return step

    return fold_pipeline(pipeline, rewrite)


def collect_endpoint_selectors(
    pipeline: Sequence[ActorConfig],
) -> list[tuple[str, str | list[str]]]:
    """``(vertex_name, selector)`` for every use of a secondary identity.

    Each edge endpoint matched on one, and each class a vertex step or a
    router finds by one (``find``). Endpoints resolving through the primary
    identity are omitted — they carry no dependency on a named secondary
    identity.
    """
    out: list[tuple[str, str | list[str]]] = []
    for step in iter_steps(pipeline):
        if isinstance(step, VertexActorConfig) and step.find is not None:
            out.append((step.vertex, step.find))
        elif isinstance(step, VertexRouterActorConfig) and step.find is not None:
            out.extend(step.find.items())
        elif isinstance(step, EdgeActorConfig):
            for intent in _intents(step):
                for side in _SIDES:
                    selector = getattr(intent, f"{side}_match")
                    if isinstance(selector, dict):
                        out.extend(
                            (vertex, plain)
                            for vertex, plain in selector.items()
                            if plain not in _PRIMARY_SELECTORS
                            and isinstance(plain, (str, list))
                        )
                        continue
                    vertex = getattr(intent, side)
                    if vertex is None or selector in _PRIMARY_SELECTORS:
                        continue
                    if isinstance(selector, (str, list)):
                        out.append((vertex, selector))
    return out


def rename_secondary_selectors_in_pipeline(
    pipeline: Sequence[ActorConfig], renames: Mapping[str, Mapping[str, str]]
) -> list[ActorConfig]:
    """*pipeline* with every reference to a renamed secondary identity renamed.

    *renames* maps a class to ``{old name: new name}``. A vertex or router
    ``find`` and an edge endpoint's ``source_match`` / ``target_match`` that
    name an old name of their class take the new one; nothing else moves.
    """
    if not renames:
        return list(pipeline)

    def renamed(vertex: str, selector: Any) -> Any:
        if not isinstance(selector, str):
            return selector
        return renames.get(vertex, {}).get(selector, selector)

    def selectors_renamed(intent: EdgeIntent) -> dict[str, Any]:
        changes: dict[str, Any] = {}
        for side in _SIDES:
            key = f"{side}_match"
            current = getattr(intent, key)
            if isinstance(current, dict):
                changes[key] = {v: renamed(v, s) for v, s in current.items()}
            elif (vertex := getattr(intent, side)) is not None:
                changes[key] = renamed(vertex, current)
        return changes

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if isinstance(step, VertexActorConfig) and step.find is not None:
            return revised(step, find=renamed(step.vertex, step.find))
        if isinstance(step, VertexRouterActorConfig) and step.find is not None:
            return revised(step, find={v: renamed(v, s) for v, s in step.find.items()})
        if isinstance(step, EdgeActorConfig):
            return _with_links(step, selectors_renamed)
        return step

    return fold_pipeline(pipeline, rewrite)


# --- routers: closing, lookups, finds -------------------------------------


def close_routers_in_pipeline(
    pipeline: Sequence[ActorConfig],
    vocabulary: Collection[str],
    *,
    declared_properties: Mapping[str, Collection[str]] | None = None,
    pass_through: Collection[str] | None = None,
) -> list[ActorConfig]:
    """*pipeline* with every open router closed over *vocabulary*.

    An open router passes a value missing from its ``type_map`` through as the
    class name. Closing it lists each class of *vocabulary* the table does not
    already key -- as itself -- and sets ``type_map_only``, so it routes
    exactly what it routed when *vocabulary* was the whole schema. A router
    with ``vertex_types`` gets entries only for the classes it lists. Entries
    already there, authored or written by a rename, are kept.

    A class the router reached only by pass-through took the part of the
    router-level ``from`` it declares; a listed class must declare all of it.
    Given *declared_properties* (property names per class), every class such
    a value routes to after closing that lacks a target gets that declared
    part as its ``vertex_from_map`` entry, so closing never refuses a
    projection the open router accepted. *pass_through* names those values
    when the table was rewritten since (see :func:`pass_through_classes`);
    by default they are the values closing itself lists.
    """
    ordered = sorted(vocabulary)

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if not isinstance(step, VertexRouterActorConfig) or step.type_map_only:
            return step
        bound = step.vertex_types
        table = dict(step.type_map or {})
        # What the open router checked its `from` against at load: the
        # classes its table sends to, or every class it is bounded to.
        named = set(table.values()) if bound is None else set(bound)
        listed: list[str] = []
        for name in ordered:
            if bound is None or name in bound:
                if name not in table and name not in named:
                    listed.append(name)
                table.setdefault(name, name)
        changes: dict[str, Any] = {"type_map": table, "type_map_only": True}
        if declared_properties is not None and bound is None:
            values = listed if pass_through is None else pass_through
            targets = {table[value] for value in values if value in table}
            kept = _pass_through_projection(step, targets, declared_properties)
            if kept:
                changes["vertex_from_map"] = kept
        return revised(step, **changes)

    return fold_pipeline(pipeline, rewrite)


def pass_through_classes(
    pipeline: Sequence[ActorConfig], vocabulary: Collection[str]
) -> set[str]:
    """Classes of *vocabulary* the routers of *pipeline* reach only by pass-through.

    Empty unless some router is open and unbounded. A class any router names
    -- a table target, or a ``vertex_types`` entry -- is excluded: the router
    already checked its ``from`` against that class at load.
    """
    named: set[str] = set()
    unbounded = False
    for step in iter_steps(pipeline):
        if isinstance(step, VertexRouterActorConfig):
            named.update((step.type_map or {}).values())
            named.update(step.vertex_types or ())
            if not step.type_map_only and not step.vertex_types:
                unbounded = True
    return set(vocabulary) - named if unbounded else set()


def _pass_through_projection(
    router: VertexRouterActorConfig,
    classes: Collection[str],
    declared_properties: Mapping[str, Collection[str]],
) -> dict[str, dict[str, str]]:
    """*router*'s ``vertex_from_map`` with each of *classes* pinned to the part of ``from`` it declares."""
    from_doc = router.from_doc
    per_class = dict(router.vertex_from_map or {})
    if not from_doc:
        return per_class
    for name in sorted(classes):
        declared = declared_properties.get(name)
        if declared is None or name in per_class:
            continue
        part = {
            target: column for target, column in from_doc.items() if target in declared
        }
        if len(part) < len(from_doc):
            per_class[name] = part
    return per_class


def mark_lookup_only_in_pipeline(
    pipeline: Sequence[ActorConfig], vertex: str
) -> list[ActorConfig]:
    """*pipeline* with every production of *vertex* turned into a lookup.

    A ``vertex`` step for it gains ``lookup_only: true``. An open
    ``vertex_router`` routes an unmapped value as the class name, so it can
    produce *vertex* unless its ``vertex_types`` leaves it out, and a closed
    one (``type_map_only``) can when its table routes to it -- its
    reach (:meth:`VertexRouterActorConfig.reach`): such a router gains *vertex* in its ``lookup_only`` list,
    and the other classes it routes to are still written.
    """

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if isinstance(step, VertexActorConfig) and step.vertex == vertex:
            return revised(step, lookup_only=True)
        if isinstance(step, VertexRouterActorConfig):
            reach = step.reach()
            if reach is not None and vertex not in reach:
                return step
            current = step.lookup_only
            if isinstance(current, list):
                if vertex not in current:
                    return revised(step, lookup_only=[*current, vertex])
            elif current is not True:
                return revised(step, lookup_only=[vertex])
        return step

    return fold_pipeline(pipeline, rewrite)


def mark_find_in_pipeline(
    pipeline: Sequence[ActorConfig], vertex: str, selector: str
) -> list[ActorConfig]:
    """*pipeline* with every production of *vertex* found by *selector*.

    A ``vertex`` step for it gains ``find: <selector>``; a ``vertex_router``
    whose reach (:meth:`VertexRouterActorConfig.reach`) includes it gains ``{vertex: selector}`` in its
    ``find`` map, its other classes untouched. ``lookup_only`` is left as is:
    a step that wrote the class now attaches to the node it finds, one that
    only referenced it now references it by *selector*.
    """

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if isinstance(step, VertexActorConfig) and step.vertex == vertex:
            return revised(step, find=selector)
        if isinstance(step, VertexRouterActorConfig):
            reach = step.reach()
            if reach is None or vertex in reach:
                return revised(step, find={**(step.find or {}), vertex: selector})
        return step

    return fold_pipeline(pipeline, rewrite)


# --- retargeting edges --------------------------------------------------------


def rewrite_edge_endpoints_in_pipeline(
    pipeline: Sequence[ActorConfig],
    mapping: dict[tuple[str, str, str | None], tuple[str, str]],
) -> list[ActorConfig]:
    """Repoint edge steps whose ``EdgeId`` appears in *mapping* at new endpoints.

    Keyed on the full ``(source, target, relation)`` triple rather than on vertex
    names, so an edge step between the same pair of types under a different relation
    is left alone. Only a step with static endpoints is repointed; a step spelled
    with ``links`` is left as it is.
    """
    if not mapping:
        return list(pipeline)

    def retargeted(intent: EdgeIntent) -> dict[str, Any]:
        source, target = intent.source, intent.target
        if source is None or target is None:
            return {}
        new_endpoints = mapping.get((source, target, intent.relation))
        if new_endpoints is None:
            return {}
        new_source, new_target = new_endpoints
        changes: dict[str, Any] = {"source": new_source, "target": new_target}
        for side, old, new in (
            ("source", source, new_source),
            ("target", target, new_target),
        ):
            selector = getattr(intent, f"{side}_match")
            if isinstance(selector, dict) and old != new:
                changes[f"{side}_match"] = _renamed_selector(
                    selector, lambda name, o=old, n=new: n if name == o else name
                )
        return changes

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if not isinstance(step, EdgeActorConfig):
            return step
        return revised(step, **retargeted(step))

    return fold_pipeline(pipeline, rewrite)


# --- vertex fields ------------------------------------------------------------


def _apply_vertex_field_rename_to_from_doc(
    from_doc: dict[str, Any] | None, renames: dict[str, str]
) -> dict[str, str]:
    """Update a VertexActor ``from`` map for a per-vertex field rename.

    ``from_doc`` is ``{vertex_field: doc_field}`` (alias ``from``).

    Strategy:

    - Existing ``{old_field: doc_col}`` becomes ``{new_field: doc_col}`` (rename key).
    - For renames whose ``new_field`` is not yet present in the resulting map,
      inject ``{new_field: old_field}`` so the doc continues to address the
      attribute via its original name.
    """
    out: dict[str, str] = {}
    if isinstance(from_doc, dict):
        for v_f, d_f in from_doc.items():
            if not isinstance(v_f, str):
                continue
            mapped_v = renames.get(v_f, v_f)
            out[mapped_v] = d_f if isinstance(d_f, str) else v_f
    for old_field, new_field in renames.items():
        if new_field in out:
            continue
        out[new_field] = old_field
    return out


def _apply_vertex_field_rename_to_transform_rename(
    rename_map: dict[str, Any] | None,
    in_scope_renames: dict[str, str],
) -> dict[str, str]:
    """Update a TransformActor ``rename`` map for in-scope vertex field renames.

    ``rename`` is ``{input_key: output_key}`` (doc-side -> vertex-side).

    Rewrites existing entry *values* that match old vertex field names in scope.
    Injection of entirely new mappings is delegated to ``vertex`` ``from:`` /
    `_apply_vertex_field_rename_to_from_doc` so pipelines without a rename step
    still map renamed fields from raw doc columns correctly.
    """
    out: dict[str, str] = {}
    if isinstance(rename_map, dict):
        for k, v in rename_map.items():
            if not isinstance(k, str):
                continue
            mapped_v = in_scope_renames.get(v, v) if isinstance(v, str) else v
            out[k] = mapped_v if isinstance(mapped_v, str) else str(mapped_v)
    return out


def _rewrite_router_projections(
    router: VertexRouterActorConfig,
    per_class: Mapping[str, Callable[[dict[str, str] | None], dict[str, str] | None]],
    declared: Collection[str] | None,
) -> VertexRouterActorConfig:
    """*router* with ``vertex_from_map[V]`` rewritten for each class in *per_class*.

    A router's ``from`` is shared by every class it routes, so a change for
    one class goes into that class's own ``vertex_from_map`` entry, seeded
    from the shared map. Only classes the router reaches are touched. Each
    callable takes the class's current map (``None`` when it has none) and
    returns the new one, or ``None`` to leave the class as it is.
    """
    reach = router.reach(declared)
    vertex_from_map = dict(router.vertex_from_map or {})
    shared = router.from_doc
    changed = False
    for vertex, rewrite in per_class.items():
        if reach is not None and vertex not in reach:
            continue
        current = vertex_from_map.get(vertex) if vertex in vertex_from_map else shared
        rewritten = rewrite(dict(current) if current is not None else None)
        if rewritten is not None:
            vertex_from_map[vertex] = rewritten
            changed = True
    return revised(router, vertex_from_map=vertex_from_map) if changed else router


def rewrite_vertex_field_names_in_pipeline(
    pipeline: Sequence[ActorConfig],
    renames: dict[str, dict[str, str]],
    *,
    available_vertices: set[str] | None = None,
    declared: Collection[str] | None = None,
) -> list[ActorConfig]:
    """Rewrite vertex field names across a resource pipeline.

    - ``vertex`` steps: ensure ``from:`` covers the rename. Existing
      ``{old_field: doc_col}`` becomes ``{new_field: doc_col}``; missing entries
      are injected as ``{new_field: old_field}`` so the doc can still address
      the property by its original name. ``keep_fields`` follows the rename.
    - ``transform`` steps with ``rename``: rewrite values that pointed at renamed
      fields of a class in scope. ``call`` steps are unchanged.
    - ``edge`` steps: rewrite ``vertex_weights`` field/map/filter keys per
      ``Weight.name``.
    - ``vertex_router`` steps: the same ``from`` rewrite, per class the router
      reaches, in that class's ``vertex_from_map`` entry.

    A class is in scope at a level when that level or an enclosing one
    produces it, or it is in *available_vertices* (the scope outside the
    pipeline). *declared* is the schema's classes: the ones an unbounded
    router reaches.
    """
    if not renames:
        return list(pipeline)
    router_rewrites = {
        vertex: partial(_apply_vertex_field_rename_to_from_doc, renames=per)
        for vertex, per in renames.items()
        if per
    }

    def rewrite(step: ActorConfig, scope: Scope) -> StepResult:
        if isinstance(step, VertexRouterActorConfig):
            return _rewrite_router_projections(step, router_rewrites, declared)
        if isinstance(step, VertexActorConfig):
            per_vertex = renames.get(step.vertex)
            if not per_vertex:
                return step
            changes: dict[str, Any] = {
                "from_doc": _apply_vertex_field_rename_to_from_doc(
                    step.from_doc, per_vertex
                )
            }
            if step.keep_fields is not None:
                changes["keep_fields"] = [
                    per_vertex.get(name, name) for name in step.keep_fields
                ]
            return revised(step, **changes)
        if isinstance(step, TransformActorConfig):
            in_scope: dict[str, str] = {}
            for vertex in scope.vertices:
                in_scope.update(renames.get(vertex, {}))
            # Call-mode transforms omit ``rename``. Never synthesize one.
            if in_scope and step.rename:
                return revised(
                    step,
                    rename=_apply_vertex_field_rename_to_transform_rename(
                        step.rename, in_scope
                    ),
                )
            return step
        if isinstance(step, EdgeActorConfig):
            return revised(
                step,
                vertex_weights=rewrite_vertex_weights_vertex_field_names(
                    step.vertex_weights, renames
                ),
            )
        return step

    return fold_pipeline(
        pipeline, rewrite, declared=declared, available=available_vertices or ()
    )


def _weight_without(entry: Any, removals: dict[str, set[str]]) -> Any:
    """One ``vertex_weights`` entry without the fields of its vertex in *removals*."""
    if not isinstance(entry, dict):
        return entry
    name = entry.get("name")
    removed = removals.get(name, set()) if isinstance(name, str) else set()
    if not removed:
        return dict(entry)
    rewritten = dict(entry)
    fields = rewritten.get("fields")
    if isinstance(fields, list):
        rewritten["fields"] = [
            f for f in fields if not (isinstance(f, str) and f in removed)
        ]
    for key in ("map", "filter"):
        payload = rewritten.get(key)
        if isinstance(payload, dict):
            rewritten[key] = {
                k: v
                for k, v in payload.items()
                if not (isinstance(k, str) and k in removed)
            }
    return rewritten


def rewrite_remove_vertex_properties_in_pipeline(
    pipeline: Sequence[ActorConfig],
    removals: dict[str, set[str]],
    *,
    declared: Collection[str] | None = None,
) -> list[ActorConfig]:
    """Remove references to dropped vertex fields from pipeline steps.

    A router stops mapping them for each class it reaches -- *declared* is the
    schema's classes, the ones an unbounded router reaches -- in that class's
    own ``vertex_from_map`` entry, so the classes sharing its ``from`` keep it.
    """
    if not removals:
        return list(pipeline)

    def without(
        removed: set[str],
    ) -> Callable[[dict[str, str] | None], dict[str, str] | None]:
        def drop(current: dict[str, str] | None) -> dict[str, str] | None:
            if current is None or not set(current) & removed:
                return None
            return {k: v for k, v in current.items() if k not in removed}

        return drop

    router_rewrites = {v: without(fields) for v, fields in removals.items() if fields}
    blocked_fields = set().union(*removals.values())

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if isinstance(step, VertexRouterActorConfig):
            return _rewrite_router_projections(step, router_rewrites, declared)
        if isinstance(step, VertexActorConfig):
            removed = removals.get(step.vertex, set())
            if not removed:
                return step
            changes: dict[str, Any] = {}
            if step.from_doc is not None:
                changes["from_doc"] = {
                    key: value
                    for key, value in step.from_doc.items()
                    if key not in removed
                }
            if step.keep_fields is not None:
                changes["keep_fields"] = [
                    key for key in step.keep_fields if key not in removed
                ]
            return revised(step, **changes)
        if isinstance(step, TransformActorConfig) and step.rename is not None:
            return revised(
                step,
                rename={
                    key: value
                    for key, value in step.rename.items()
                    if value not in blocked_fields
                },
            )
        if isinstance(step, EdgeActorConfig):
            return revised(
                step,
                vertex_weights=[
                    _weight_without(entry, removals)
                    for entry in step.vertex_weights
                    if isinstance(entry, dict)
                ],
            )
        return step

    return fold_pipeline(pipeline, rewrite)


# --- removing edges and vertices -----------------------------------------------


def _drop_edge_intents(
    pipeline: Sequence[ActorConfig],
    removed: Callable[[EdgeIntent], bool],
    pruned_relation_map: Callable[[EdgeActorConfig], dict[str, str] | None],
) -> list[ActorConfig]:
    """Drop the edge intents *removed* selects, and prune each kept step's ``relation_map``.

    A step whose links are all removed goes too: it writes nothing. A
    ``descend`` emptied this way stays; a step that is not an edge is kept.
    """

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if not isinstance(step, EdgeActorConfig):
            return step
        if removed(step):
            return None
        changes: dict[str, Any] = {"relation_map": pruned_relation_map(step)}
        if step.links is not None:
            kept = [link for link in step.links if not removed(link)]
            if step.links and not kept:
                return None
            changes["links"] = kept
        return revised(step, **changes)

    return fold_pipeline(pipeline, rewrite)


def rewrite_remove_relations_in_pipeline(
    pipeline: Sequence[ActorConfig], removed_relations: set[str]
) -> list[ActorConfig]:
    """Drop edge steps (and links) targeting removed relations."""
    if not removed_relations:
        return list(pipeline)

    def pruned(step: EdgeActorConfig) -> dict[str, str] | None:
        if step.relation_map is None:
            return None
        return {
            k: v for k, v in step.relation_map.items() if v not in removed_relations
        }

    return _drop_edge_intents(
        pipeline, lambda intent: intent.relation in removed_relations, pruned
    )


def _intent_edge_id(intent: EdgeIntent) -> tuple[str, str, str | None] | None:
    """The logical edge id of an intent with static endpoints."""
    if intent.source is None or intent.target is None:
        return None
    return intent.source, intent.target, intent.relation


def rewrite_remove_edge_ids_in_pipeline(
    pipeline: Sequence[ActorConfig],
    removed_edge_ids: set[tuple[str, str, str | None]],
) -> list[ActorConfig]:
    """Drop edge steps (and links) targeting removed edge triples."""
    if not removed_edge_ids:
        return list(pipeline)

    def pruned(step: EdgeActorConfig) -> dict[str, str] | None:
        edge_id = _intent_edge_id(step)
        if step.relation_map is None or edge_id is None:
            return step.relation_map
        source, target, _relation = edge_id
        return {
            raw_key: mapped
            for raw_key, mapped in step.relation_map.items()
            if (source, target, mapped) not in removed_edge_ids
        }

    return _drop_edge_intents(
        pipeline,
        lambda intent: _intent_edge_id(intent) in removed_edge_ids,
        pruned,
    )


def _rewrite_edge_properties(
    properties: Sequence[Any],
    *,
    renames: dict[str, str],
    removals: set[str],
) -> list[Any]:
    """*properties* renamed, without the removed and the repeated names."""
    rewritten: list[Any] = []
    seen: set[str] = set()
    for prop in properties:
        if isinstance(prop, str):
            new_name = renames.get(prop, prop)
            if new_name in removals or new_name in seen:
                continue
            seen.add(new_name)
            rewritten.append(new_name)
            continue
        if isinstance(prop, dict) and isinstance(prop.get("name"), str):
            new_name = renames.get(prop["name"], prop["name"])
            if new_name in removals or new_name in seen:
                continue
            seen.add(new_name)
            rewritten.append({**prop, "name": new_name})
            continue
        rewritten.append(prop)
    return rewritten


def _payload_writes(
    step: EdgeActorConfig, edge_id: tuple[str, str, str | None]
) -> bool | None:
    """Whether an edge step writes *edge_id*: only it, never, or maybe.

    ``True`` when its endpoints and relation are static and name *edge_id*;
    ``False`` when nothing static about it can name *edge_id*; ``None`` when
    a role, a per-document relation or ``emit_inverse`` (which writes the
    inverse with the same properties) leaves it open.
    """
    source, target = step.source, step.target
    endpoints_static = (
        source is not None
        and target is not None
        and not (step.source_role or step.target_role)
    )
    relation_static = not (
        step.relation_field or step.relation_map or step.relation_from_key
    )
    inverse = step.emit_inverse

    def _ends(first: str | None, second: str | None) -> bool:
        return first in (None, edge_id[0]) and second in (None, edge_id[1])

    forward = _ends(source, target) and (
        not relation_static or step.relation == edge_id[2]
    )
    if not forward and not (inverse and _ends(target, source)):
        return False
    if endpoints_static and relation_static and not inverse:
        return True
    return None


def _declared_edge_property_names(properties: Sequence[Any]) -> set[str]:
    return {
        prop if isinstance(prop, str) else prop["name"]
        for prop in properties
        if isinstance(prop, str)
        or (isinstance(prop, dict) and isinstance(prop.get("name"), str))
    }


def _per_edge_reach(
    step: EdgeActorConfig,
    by_edge: Mapping[tuple[str, str, str | None], Collection[str]],
) -> list[tuple[str, str, str | None]]:
    """The per-edge entries that apply to *step*; refuses one it may write.

    A step that may write the edge and others too cannot be edited for one of
    them, so a per-edge change to a property it declares is refused rather
    than applied to, or withheld from, every edge it writes.
    """
    reached: list[tuple[str, str, str | None]] = []
    declared = _declared_edge_property_names(step.properties)
    for edge_id, props in by_edge.items():
        writes = _payload_writes(step, edge_id)
        if writes:
            reached.append(edge_id)
        elif writes is None and (named := sorted(declared & set(props))):
            raise OpRefusal(
                f"edge step {_intent_edge_id(step) or step.relation!r} "
                f"may write edge {edge_id} and others, and declares {named}: a "
                "per-edge change cannot edit it; give the step static endpoints "
                "and relation, or make the change for the whole relation",
                check="pipeline-conflict",
                subjects=tuple(
                    prop_subject(edge_subject(*edge_id), prop) for prop in named
                ),
            )
    return reached


def rewrite_edge_properties_in_pipeline(
    pipeline: Sequence[ActorConfig],
    *,
    renames_by_relation: dict[str, dict[str, str]] | None = None,
    removals_by_relation: dict[str, set[str]] | None = None,
    renames_by_edge: Mapping[tuple[str, str, str | None], dict[str, str]] | None = None,
    removals_by_edge: Mapping[tuple[str, str, str | None], set[str]] | None = None,
) -> list[ActorConfig]:
    """Rewrite edge steps' ``properties`` declarations by relation or by triple.

    Links declare no properties, so only the step's own are rewritten.
    """
    renames_ctx = renames_by_relation or {}
    removals_ctx = removals_by_relation or {}
    renames_edge_ctx = renames_by_edge or {}
    removals_edge_ctx = removals_by_edge or {}
    if not (renames_ctx or removals_ctx or renames_edge_ctx or removals_edge_ctx):
        return list(pipeline)

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if not isinstance(step, EdgeActorConfig):
            return step
        relation = step.relation
        renames = dict(renames_ctx.get(relation, {})) if relation is not None else {}
        removals = (
            set(removals_ctx.get(relation, set())) if relation is not None else set()
        )
        for edge_id in _per_edge_reach(step, renames_edge_ctx):
            renames |= renames_edge_ctx[edge_id]
        for edge_id in _per_edge_reach(step, removals_edge_ctx):
            removals |= removals_edge_ctx[edge_id]
        return revised(
            step,
            properties=_rewrite_edge_properties(
                step.properties, renames=renames, removals=removals
            ),
        )

    return fold_pipeline(pipeline, rewrite)


def _names_any(intent: EdgeIntent, classes: Collection[str]) -> bool:
    """Whether an edge intent names one of *classes* as a static endpoint."""
    return intent.source in classes or intent.target in classes


def _selectors_without(intent: EdgeIntent, removed: set[str]) -> dict[str, Any]:
    """Changes removing *removed* classes from *intent*'s per-class selectors."""
    changes: dict[str, Any] = {}
    for side in _SIDES:
        key = f"{side}_match"
        selector = getattr(intent, key)
        if isinstance(selector, dict):
            changes[key] = {
                k: v for k, v in selector.items() if k not in removed
            } or None
    return changes


def rewrite_remove_vertices_in_pipeline(
    pipeline: Sequence[ActorConfig],
    removed: set[str],
    *,
    declared: Collection[str] | None = None,
) -> list[ActorConfig]:
    """Trim *pipeline* to what survives removing the classes in *removed*.

    Step-wise, never resource-wise. A ``vertex`` or ``edge`` step naming a
    removed class goes. A ``vertex_router`` is evolved by
    :func:`evolve_router` against *declared* (the schema's classes before the
    removal): it loses its entries for the class and keeps routing the rest,
    and a router left routing nothing goes. The class also leaves the
    per-class selectors of the edge steps that survive. An edge step
    addressing a role that no step fills any more goes too. A ``descend``
    stays while anything survives under it; transforms are left as authored.
    """
    if not removed:
        return list(pipeline)
    removal: dict[str, str | None] = dict.fromkeys(removed)

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if isinstance(step, VertexActorConfig):
            return None if step.vertex in removed else step
        if isinstance(step, EdgeActorConfig):
            if _names_any(step, removed):
                return None
            changes = _selectors_without(step, removed)
            if step.links:
                kept = [link for link in step.links if not _names_any(link, removed)]
                if not kept:
                    return None
                changes["links"] = [
                    revised(link, **_selectors_without(link, removed)) for link in kept
                ]
            return revised(step, **changes)
        if isinstance(step, VertexRouterActorConfig):
            # A removal folds no classes, so it never splits a router.
            return evolve_router(step, removal, declared=declared)
        if isinstance(step, DescendActorConfig) and not step.pipeline:
            return None
        return step

    out = fold_pipeline(pipeline, rewrite)
    unfilled = set(role_reach(pipeline)) - {
        role for role, held in role_reach(out).items() if held != frozenset()
    }
    return _drop_edges_on_roles(out, unfilled) if unfilled else out


def _drop_edges_on_roles(
    pipeline: Sequence[ActorConfig], roles: set[str]
) -> list[ActorConfig]:
    """*pipeline* without the edge steps, and links, that address one of *roles*.

    A ``descend`` this empties goes too.
    """

    def addresses(intent: EdgeIntent) -> bool:
        return intent.source_role in roles or intent.target_role in roles

    def rewrite(step: ActorConfig, _scope: Scope) -> StepResult:
        if not isinstance(step, EdgeActorConfig):
            return step
        if addresses(step):
            return None
        if step.links:
            kept = [link for link in step.links if not addresses(link)]
            if not kept:
                return None
            return revised(step, links=kept)
        return step

    return fold_pipeline(pipeline, rewrite, drop_emptied=True)


def pipeline_mentions_any_vertex(
    pipeline: Sequence[ActorConfig], names_: set[str]
) -> bool:
    """Whether any step of *pipeline* names a class in *names_*."""
    return bool(names_) and any(
        _mentions(step, names_) for step in iter_steps(pipeline)
    )


def _mentions(step: ActorConfig, names_: set[str]) -> bool:
    if isinstance(step, VertexActorConfig):
        return step.vertex in names_
    if isinstance(step, VertexRouterActorConfig):
        return bool(
            names_ & set((step.type_map or {}).values())
            or names_ & set(step.vertex_from_map or {})
            or names_ & set(step.vertex_types or [])
        )
    if isinstance(step, EdgeActorConfig):
        return any(_names_any(intent, names_) for intent in _intents(step))
    return False
