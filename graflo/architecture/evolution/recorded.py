"""Stored history written by an earlier release, in the current vocabulary.

A commit store is read strictly: a payload carrying a removed key is refused.
:func:`lift_recorded_commit` translates a stored commit payload once, when a
rehash brings the store to this release and writes it back; nothing else reads
recorded payloads through it.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from graflo.architecture.base import LIFT_RENAMED
from graflo.architecture.refusal import RefusalKind

from .ops.accept import REMOVED_ALLOW_KINDS, REMOVED_FLAG_KINDS

#: The recorded ops whose acknowledgement flags became ``accept``.
_LIFTED_OPS = frozenset({"canonicalize", "merge_vertices"})

#: Op-level acknowledgements a recorded merge declaration may carry, and the
#: kind each became on every vertex equivalence.
_RECORDED_ACKNOWLEDGEMENTS: dict[str, RefusalKind] = {
    "allow_self_relations": "self-relation",
    "allow_observation_fusion": "observation-fusion",
    "allow_row_fusion": "observation-fusion",
}


def lift_removed_keys(payload: Mapping[str, Any]) -> dict[str, Any]:
    """*payload* with its removed flags, ``allow`` and overrides as ``accept``.

    A false flag is dropped; a true one becomes an entry.
    """
    out = dict(payload)
    entries: list[Any] = list(out.pop("accept", None) or [])

    def add(entry: Any) -> None:
        if entry not in entries:
            entries.append(entry)

    for key, kind in REMOVED_FLAG_KINDS.items():
        if out.pop(key, False):
            add(kind)
    for value in out.pop("allow", None) or []:
        add(REMOVED_ALLOW_KINDS[value])
    relations = list(out.pop("override_relation_semantics", None) or [])
    if relations:
        add({"kind": "semantics-conflict", "subjects": relations})
    if entries:
        out["accept"] = entries
    return out


def lift_recorded_op(payload: Any) -> Any:
    """A recorded op payload with its ``allow_*`` flags as ``accept`` entries."""
    if isinstance(payload, dict) and payload.get("op") in _LIFTED_OPS:
        return lift_removed_keys(payload)
    return payload


def _lift_inline_derivations(entry: dict[str, Any]) -> dict[str, Any]:
    """*entry* with each inline ``{name, sources}`` identity branch moved to ``derive``.

    The branch keeps its place in ``identity`` under its name; its derivation
    follows the ``derive`` entries already declared, the order the pipelines
    ran them in.
    """
    identity = entry.get("identity")
    if not isinstance(identity, list):
        return entry
    inline = [b for b in identity if isinstance(b, dict) and "sources" in b]
    if not inline:
        return entry
    derive = dict(entry.get("derive") or {})
    for branch in inline:
        derive[branch["name"]] = branch["sources"]
    return {
        **entry,
        "identity": [
            b["name"] if isinstance(b, dict) and "sources" in b else b for b in identity
        ],
        "derive": derive,
    }


def lift_recorded_merge_op(payload: Mapping[str, Any]) -> dict[str, Any]:
    """A recorded merge declaration in the current op vocabulary.

    ``vertices`` / ``relations`` become the ``*_equivalences`` lists,
    ``resource_renames`` becomes ``renames.right.resources``, an op-level
    acknowledgement goes onto every vertex equivalence's ``accept``,
    ``fuse_right`` becomes ``union_right``, ``allow_merges`` is dropped, an
    inline ``{name, sources}`` identity branch becomes a ``derive`` entry named
    in ``identity``, and every ``allow``, ``allow_*`` flag and
    ``override_relation_semantics`` -- on the op, its equivalences and its
    canonical maps -- becomes ``accept``.
    """
    out = dict(payload)
    for old, new in (
        ("vertices", "vertex_equivalences"),
        ("relations", "relation_equivalences"),
    ):
        if old in out:
            out.setdefault(new, out.pop(old))
    out.pop("allow_merges", None)
    resources = out.pop("resource_renames", None)
    if resources:
        renames = dict(out.get("renames") or {})
        right = dict(renames.get("right") or {})
        right["resources"] = {**dict(resources), **dict(right.get("resources") or {})}
        renames["right"] = right
        out["renames"] = renames
    acknowledged = list(
        dict.fromkeys(
            kind
            for key, kind in _RECORDED_ACKNOWLEDGEMENTS.items()
            if out.pop(key, False)
        )
    )
    equivalences = []
    for entry in out.get("vertex_equivalences", []):
        lifted = _lift_inline_derivations(lift_removed_keys(dict(entry)))
        accept = list(lifted.get("accept", []))
        accept += [kind for kind in acknowledged if kind not in accept]
        if accept:
            lifted["accept"] = accept
        equivalences.append(lifted)
    if "vertex_equivalences" in out:
        out["vertex_equivalences"] = equivalences
    if out.get("canonical_maps"):
        out["canonical_maps"] = {
            scope: lift_removed_keys(dict(cm))
            for scope, cm in dict(out["canonical_maps"]).items()
        }
    out = lift_removed_keys(out)
    if out.get("name_conflict") == "fuse_right":
        out["name_conflict"] = "union_right"
    return out


def _lift_recipe_key(data: dict[str, Any]) -> dict[str, Any]:
    """A recipe recorded under ``merge_recipe`` moved to ``recipe``, its kind stated.

    ``merge3`` was the default kind, so a dump left it out.
    """
    recorded = data.pop("merge_recipe", None)
    if recorded is not None and "recipe" not in data:
        recipe = dict(recorded)
        payload = recipe.get("payload")
        recipe.setdefault(
            "kind",
            payload.get("kind", "merge3") if isinstance(payload, dict) else "merge3",
        )
        data["recipe"] = recipe
    return data


#: Retired slot tags and their current names (``footprint.PROPERTY``,
#: ``footprint.PROPERTY_NAMES``).
_RENAMED_SLOT_TAGS = {"field": "property", "field-names": "property-names"}

#: Where a slot holds its tag: under a vertex or a relation, or under an edge
#: with no relation.
_SLOT_TAG_AT = {"vertex": 2, "relation": 2, "edge": 3}


def _lift_slot(slot: Any) -> Any:
    """A recorded slot with its retired tag under the current name."""
    if not isinstance(slot, list) or not slot:
        return slot
    at = _SLOT_TAG_AT.get(slot[0])
    if at is None or len(slot) <= at or slot[at] not in _RENAMED_SLOT_TAGS:
        return slot
    return [*slot[:at], _RENAMED_SLOT_TAGS[slot[at]], *slot[at + 1 :]]


def _lift_merge_recipe(payload: Mapping[str, Any]) -> dict[str, Any]:
    """A recorded merge or merge3 recipe: its resolutions' slots and ops, its declaration."""
    out = dict(payload)
    resolutions = out.get("resolutions")
    if isinstance(resolutions, list):
        out["resolutions"] = [
            {
                **entry,
                "slot": _lift_slot(entry.get("slot")),
                "ops": [lift_recorded_op(op) for op in entry.get("ops") or []],
            }
            if isinstance(entry, dict)
            else entry
            for entry in resolutions
        ]
    equivalences = out.get("equivalences")
    if isinstance(equivalences, Mapping) and equivalences:
        out["equivalences"] = lift_recorded_merge_op(equivalences)
    return out


def _lift_renamed_recipe(payload: dict[str, Any]) -> dict[str, Any] | None:
    """*payload* re-dumped with its retired member names and op kinds read as
    their current ones; ``None`` when a strict read accepts it or a lifted one
    does not either, so the payload is left to the caller as it is."""
    from .merge3 import MergeRecipe

    try:
        MergeRecipe.model_validate(payload)
    except ValueError:
        try:
            return MergeRecipe.model_validate(
                payload, context={LIFT_RENAMED: True}
            ).to_dict()
        except ValueError:
            return None
    return None


def lift_recorded_commit(payload: Mapping[str, Any]) -> dict[str, Any]:
    """A stored commit payload in the current vocabulary, ready to validate.

    Translates the ``merge_recipe`` key, recorded ops, and a merge recipe's
    resolutions and declaration; a retired member name or op kind inside a
    merge recipe is read as its current one. A recipe whose payload changes gets
    its content hash recomputed. A payload already current is returned unchanged.
    """
    data = _lift_recipe_key(dict(payload))
    ops = data.get("ops")
    if isinstance(ops, list):
        data["ops"] = [lift_recorded_op(op) for op in ops]
    recipe = data.get("recipe")
    if isinstance(recipe, Mapping) and recipe.get("kind") in ("merge", "merge3"):
        recorded = recipe.get("payload")
        if isinstance(recorded, Mapping):
            from .merge3 import MergeRecipe

            lifted = _lift_merge_recipe(recorded)
            lifted = _lift_renamed_recipe(lifted) or lifted
            if lifted != recorded:
                rehashed = MergeRecipe.model_validate(lifted).content_hash()
                data["recipe"] = {**recipe, "payload": lifted, "hash": rehashed}
    return data


__all__ = [
    "lift_recorded_commit",
    "lift_recorded_merge_op",
    "lift_recorded_op",
    "lift_removed_keys",
]
