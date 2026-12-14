"""The preview names a merged class's secondaries as the merge itself does."""

from __future__ import annotations

import pytest

from graflo.architecture.evolution.merge_core import _union_secondary_identities
from graflo.architecture.evolution.merge_refusals import _merged_secondary_names
from graflo.architecture.schema.vertex import Vertex

#: Each member's secondaries as ``(name or None, fields)``; ``None`` is positional.
CASES = {
    "two positional secondaries over different fields": [
        [(None, ("serial",))],
        [(None, ("tag",))],
    ],
    "a declared name wins over a positional one": [
        [(None, ("serial",)), (None, ("tag",))],
        [("by_tag", ("tag",))],
    ],
    "one field set declared on both members": [
        [("by_serial", ("serial",))],
        [(None, ("tag",)), ("by_serial", ("serial",))],
    ],
}


def _member(name: str, secondaries: list[tuple[str | None, tuple[str, ...]]]) -> Vertex:
    return Vertex.model_validate(
        {
            "name": name,
            "properties": ["id", "serial", "tag"],
            "identity": ["id"],
            "secondary_identities": [
                {"properties": list(fields), **({"name": n} if n else {})}
                for n, fields in secondaries
            ],
        }
    )


@pytest.mark.parametrize("members", list(CASES.values()), ids=list(CASES))
def test_the_plan_names_secondaries_as_the_merged_vertex_does(members) -> None:
    vertices = [_member(f"m{i}", spec) for i, spec in enumerate(members)]
    merged = Vertex.model_validate(
        {
            "name": "Z",
            "properties": ["id", "serial", "tag"],
            "identity": ["id"],
            "secondary_identities": [
                entry.model_dump(exclude_none=True)
                for entry in _union_secondary_identities(vertices, "Z", ["id"])
            ],
        }
    )
    declared = [
        (entry.name, tuple(entry.properties))
        for vertex in vertices
        for entry in vertex.secondary_identities
    ]

    assert _merged_secondary_names(declared) == {
        entry.name: tuple(entry.properties) for entry in merged.secondary_identities
    }
