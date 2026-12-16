"""Normalization of raw actor step dicts for validation."""

from __future__ import annotations

from typing import Any

#: ``source_type_field`` / ``target_type_field`` still mark an edge step, so that
#: the step model refuses them with the names that replace them.
_EDGE_ROLE_KEYS = (
    "source_role",
    "target_role",
    "source_type_field",
    "target_type_field",
)


def _steps_list(val: Any) -> list[Any]:
    """Ensure value is a list of steps (single dict becomes [dict])."""
    return val if isinstance(val, list) else [val]


def normalize_actor_step(data: dict[str, Any]) -> dict[str, Any]:
    """Normalize a raw step dict so it has 'type' and flat structure for validation."""
    if not isinstance(data, dict):
        return data
    data = dict(data)
    if "type" in data:
        # An already-typed step still owns its children. Returning here without
        # descending left a `descend` written in its own typed form unable to
        # carry the shorthand sub-steps its `{descend: {...}}` spelling accepts,
        # because `pipeline` is a union discriminated on `type`.
        if data["type"] == "descend":
            sub = (
                data.pop("apply", None) if "pipeline" not in data else data["pipeline"]
            )
            if sub is not None:
                data["pipeline"] = [normalize_actor_step(s) for s in _steps_list(sub)]
        return data

    if "vertex" in data:
        data["type"] = "vertex"
        return data

    if "edge" in data:
        inner = data.pop("edge")
        if isinstance(inner, dict):
            data.update(inner)
        data["type"] = "edge"
        return data
    if ("source" in data or "from" in data) and ("target" in data or "to" in data):
        data = dict(data)
        data["type"] = "edge"
        return data
    # A flat edge may name its ends by role only, or carry only `links`; no
    # other step has these keys.
    if "links" in data or any(key in data for key in _EDGE_ROLE_KEYS):
        data["type"] = "edge"
        return data
    if "create_edge" in data:
        raise ValueError(
            "`create_edge` is not a pipeline step; write `{edge: {...}}` or a flat "
            "edge step with `source` and `target`."
        )

    if "descend" in data:
        inner = data.pop("descend")
        if isinstance(inner, dict):
            if "pipeline" in inner:
                inner["pipeline"] = [
                    normalize_actor_step(s) for s in _steps_list(inner["pipeline"])
                ]
            elif "apply" in inner:
                inner["pipeline"] = [
                    normalize_actor_step(s) for s in _steps_list(inner["apply"])
                ]
                del inner["apply"]
            data.update(inner)
        data["type"] = "descend"
        if "pipeline" not in data and "apply" in data:
            data["pipeline"] = [
                normalize_actor_step(s) for s in _steps_list(data["apply"])
            ]
            del data["apply"]
        return data

    if "vertex_router" in data:
        inner = data.pop("vertex_router")
        if isinstance(inner, dict):
            data.update(inner)
        data["type"] = "vertex_router"
        return data

    # Flat router form. ``VertexRouterActorConfig`` infers the discriminator from a
    # bare ``type_field`` too, so a normalizer that did not would hand every
    # structural pipeline scan (referenced vertices, renames, level lookup) a step
    # with no ``type`` — and those scans would silently skip a real router. The edge
    # branches above already claimed ``source_type_field`` / ``target_type_field``.
    if "type_field" in data:
        data["type"] = "vertex_router"
        return data

    if "transform" in data:
        inner = data.pop("transform")
        if not isinstance(inner, dict):
            raise ValueError("transform step must be an object with rename or call.")
        data.update(inner)
        data["type"] = "transform"
        return data

    if "apply" in data:
        data["type"] = "descend"
        data["pipeline"] = [normalize_actor_step(s) for s in _steps_list(data["apply"])]
        del data["apply"]
        return data
    if "pipeline" in data:
        data["type"] = "descend"
        data["pipeline"] = [
            normalize_actor_step(s) for s in _steps_list(data["pipeline"])
        ]
        return data

    if "type" not in data and ("rename" in data or "call" in data):
        data = dict(data)
        data["type"] = "transform"
        return data

    return data
