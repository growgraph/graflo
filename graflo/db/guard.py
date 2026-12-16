"""Guard coverage: a read guard applies to every type of the schema it reads.

A guard is a trusted predicate over stored fields. A backend renders a missing
field as a failed match, so a type that does not declare a field the guard
names would hide every element of it and block every path through it. A
guarded read therefore refuses such a schema up front rather than answer with
less than it should.
"""

from __future__ import annotations

from graflo.architecture.schema import Schema
from graflo.filter.onto import FilterExpression
from graflo.onto import DBType


class GuardCoverageError(ValueError):
    """A guarded read over a schema with types that lack the guard's fields.

    Attributes:
        fields: The stored fields the guard names.
        uncovered: The vertex types and edges (``source-relation-target``)
            missing one of them, sorted.
    """

    def __init__(self, fields: frozenset[str], uncovered: tuple[str, ...]) -> None:
        self.fields = fields
        self.uncovered = uncovered
        super().__init__(
            f"the read guard names {sorted(fields)}, which {list(uncovered)} do "
            "not declare; a guarded read refuses a schema with a type the guard "
            "cannot apply to (lift the access aspect over the whole manifest)"
        )


def uncovered_types(stored: Schema, fields: frozenset[str]) -> tuple[str, ...]:
    """The vertex types and edges of *stored* missing one of *fields*, sorted.

    Args:
        stored: The schema in stored names
            (:func:`~graflo.architecture.evolution.sanitize.materialize_physical_schema`).
        fields: Stored field names.
    """
    core = stored.core_schema
    missing = [
        name
        for name in core.vertex_config.vertex_set
        if not fields <= {f.name for f in core.vertex_config.properties(name)}
    ]
    missing += [
        f"{edge.source}-{edge.relation or ''}-{edge.target}"
        for edge in core.edge_config.values()
        if not fields <= {f.name for f in edge.properties}
    ]
    return tuple(sorted(missing))


def check_guard_coverage(
    schema: Schema, guard: FilterExpression | None, flavor: DBType
) -> None:
    """Refuse *guard* over *schema* unless every type declares its fields.

    Args:
        schema: The logical schema the read is over.
        guard: The read guard, in stored names; ``None`` checks nothing.
        flavor: The target backend, which decides the stored names.

    Raises:
        GuardCoverageError: A vertex type or edge lacks a field *guard* names.
    """
    if guard is None:
        return
    # Deferred: physical naming sits in evolution, and most reads carry no guard.
    from graflo.architecture.evolution.sanitize import (
        materialize_physical_schema,
        with_physical_names,
    )

    fields = frozenset(guard.property_names())
    stored = materialize_physical_schema(with_physical_names(schema, flavor))
    uncovered = uncovered_types(stored, fields)
    if uncovered:
        raise GuardCoverageError(fields, uncovered)


__all__ = ["GuardCoverageError", "check_guard_coverage", "uncovered_types"]
