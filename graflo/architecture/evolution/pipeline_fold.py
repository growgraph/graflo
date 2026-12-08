"""One walk over a typed resource pipeline, for the evolution rewrites.

A rewrite is a function of one step. :func:`fold_pipeline` applies it at every
level, a ``descend``'s own level before the ``descend`` itself, and rebuilds
only the steps that change. :func:`revised` builds a changed step as a new,
validated model, so no step is ever invalid, even partway through a rewrite.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Sequence
from typing import Any, TypeVar

from pydantic import BaseModel

from graflo.architecture.contract.ingestion.resource import (
    pipeline_level,
    step_produces_vertices,
)
from graflo.architecture.contract.ingestion.steps import (
    ActorConfig,
    DescendActorConfig,
)

M = TypeVar("M", bound=BaseModel)

#: What a rewrite makes of one step: the step (itself or a new one), several
#: steps in its place, or none.
StepResult = ActorConfig | Sequence[ActorConfig] | None

#: A rewrite of one step, given where the step sits.
StepRewrite = Callable[[ActorConfig, "Scope"], StepResult]


def revised(model: M, **changes: Any) -> M:
    """*model* with *changes* (by field name), validated as a new model.

    A change equal to the current value is no change; with none, *model*
    itself is returned. The fields left alone are passed as they are, nested
    models included, so only *model* itself is validated again. *model* is
    unchanged.

    Raises:
        pydantic.ValidationError: The changed model is not valid.
    """
    changes = {
        name: value for name, value in changes.items() if getattr(model, name) != value
    }
    if not changes:
        return model
    values = {name: getattr(model, name) for name in type(model).model_fields}
    values.update(changes)
    return type(model).model_validate(values)


class Scope:
    """Where a step sits: the classes in scope at its level, and the schema's classes.

    A class is in scope at a level when a step of that level or of an
    enclosing one produces it; :attr:`declared` is the schema's classes, the
    ones an unbounded router reaches.
    """

    __slots__ = ("_level", "_outer", "_vertices", "declared")

    def __init__(
        self,
        level: Sequence[ActorConfig],
        outer: Scope | frozenset[str],
        declared: Collection[str] | None,
    ) -> None:
        self._level = level
        self._outer = outer
        self._vertices: frozenset[str] | None = None
        self.declared = declared

    @property
    def vertices(self) -> frozenset[str]:
        """The classes produced at this level or an enclosing one."""
        if self._vertices is None:
            outer = (
                self._outer.vertices if isinstance(self._outer, Scope) else self._outer
            )
            own: set[str] = set()
            for step in self._level:
                own |= step_produces_vertices(step, known_vertices=self.declared)
            self._vertices = outer | own
        return self._vertices


def _as_steps(result: StepResult) -> Sequence[ActorConfig]:
    if result is None:
        return ()
    if isinstance(result, Sequence):
        return result
    return (result,)


def _same(before: Sequence[ActorConfig], after: Sequence[ActorConfig]) -> bool:
    return len(before) == len(after) and all(
        old is new for old, new in zip(before, after, strict=True)
    )


def fold_pipeline(
    pipeline: Sequence[ActorConfig],
    rewrite: StepRewrite,
    *,
    declared: Collection[str] | None = None,
    available: Collection[str] = (),
    drop_emptied: bool = False,
) -> list[ActorConfig]:
    """*pipeline* with *rewrite* applied to every step, at every level.

    A ``descend``'s own level is folded first; the ``descend``, rebuilt over
    the result when it changed, is then given to *rewrite* like any step.
    *available* is the classes in scope from outside the pipeline; *declared*
    the schema's classes (see :class:`Scope`). With *drop_emptied*, a
    ``descend`` whose level the fold emptied goes; one that was empty stays.
    Unchanged steps are returned as they are.
    """

    def fold(
        level: Sequence[ActorConfig], outer: Scope | frozenset[str]
    ) -> list[ActorConfig]:
        scope = Scope(level, outer, declared)
        out: list[ActorConfig] = []
        for step in level:
            if isinstance(step, DescendActorConfig):
                nested = fold(step.pipeline, scope)
                if drop_emptied and step.pipeline and not nested:
                    continue
                if not _same(step.pipeline, nested):
                    step = revised(step, pipeline=nested)
            out.extend(_as_steps(rewrite(step, scope)))
        return out

    return fold(list(pipeline), frozenset(available))


def replace_at(
    pipeline: Sequence[ActorConfig],
    path: Sequence[int],
    rewrite: Callable[[list[ActorConfig]], list[ActorConfig]],
) -> list[ActorConfig]:
    """*pipeline* with the level *path* addresses replaced by ``rewrite(level)``.

    A path indexes one level's steps per element, through ``descend`` steps:
    ``[]`` is the root level. The ``descend`` steps on the path are rebuilt;
    every other step is returned as it is.

    Raises:
        ValueError: The path does not resolve (see :func:`pipeline_level`).
    """
    pipeline_level(pipeline, path)

    def at(level: Sequence[ActorConfig], rest: Sequence[int]) -> list[ActorConfig]:
        if not rest:
            return rewrite(list(level))
        out = list(level)
        step = out[rest[0]]
        if not isinstance(step, DescendActorConfig):  # pipeline_level checked
            raise ValueError(f"pipeline path {list(path)} does not resolve")
        out[rest[0]] = revised(step, pipeline=at(step.pipeline, rest[1:]))
        return out

    return at(pipeline, path)
