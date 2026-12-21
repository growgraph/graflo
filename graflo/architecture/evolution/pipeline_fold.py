"""One walk over a typed resource pipeline, for the evolution rewrites.

A rewrite is a function of one step. :func:`fold_pipeline` applies it at every
level, a ``descend``'s own level before the ``descend`` itself, and rebuilds
only the steps that change. :func:`revised` builds a changed step as a new,
validated model, so no step is ever invalid, even partway through a rewrite.

Within :func:`checking_steps`, the fold also checks each step a rewrite
changes against the op's writes: some written schema slot must disturb what
the step reads (:mod:`.references`), before or after the change.
"""

from __future__ import annotations

import functools
from collections.abc import Callable, Collection, Generator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, TypeVar

from pydantic import BaseModel

from graflo.architecture.contract.ingestion.resource import (
    pipeline_level,
    role_reach,
    step_produces_vertices,
)
from graflo.architecture.contract.ingestion.steps import (
    ActorConfig,
    DescendActorConfig,
    VertexActorConfig,
    VertexRouterActorConfig,
)
from graflo.architecture.contract.ingestion.steps.scope import level_subject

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
    fields = type(model).model_fields
    # Keyed by input name: a field whose name is not its written one
    # (`from_doc`, written `from`) is refused under its name.
    values = {fields[name].alias or name: getattr(model, name) for name in fields}
    values.update(
        {fields[name].alias or name: value for name, value in changes.items()}
    )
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
    def level(self) -> Sequence[ActorConfig]:
        """The steps of the level, as the fold found them."""
        return self._level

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


#: The op's writes and its base while :func:`checking_steps` is active.
_CHECK: ContextVar[tuple[frozenset[tuple[str, ...]], Any] | None] = ContextVar(
    "graflo_step_check", default=None
)

#: Slots a cascade writes as a consequence, not a reason: a resource is
#: rewritten because a schema write disturbs what its steps read.
_CASCADE_ROOTS = frozenset({"resource", "resource-name", "bindings"})


@contextmanager
def checking_steps(
    writes: Collection[tuple[str, ...]], base: Any = None
) -> Generator[None]:
    """Within the block, every step :func:`fold_pipeline` changes is checked.

    A changed step is accounted for when a slot in *writes*, outside the
    resources and bindings, disturbs (:func:`..footprint.depends_on`) a slot
    the step reads before or after the change; *base* is the manifest the op
    applies to, for reads that depend on it.
    """
    token = _CHECK.set((frozenset(writes), base))
    try:
        yield
    finally:
        _CHECK.reset(token)


def _check_step(
    before: ActorConfig,
    after: Sequence[ActorConfig],
    scope: Scope,
    roles: Callable[[], Mapping[str, frozenset[str] | None]],
) -> None:
    check = _CHECK.get()
    if check is None or isinstance(before, DescendActorConfig):
        return
    if len(after) == 1 and (after[0] is before or after[0] == before):
        return
    from .footprint import depends_on
    from .laws import FootprintError
    from .references import Context, reads

    writes, base = check
    ctx = Context(
        base=base, scope=scope.vertices, declared=scope.declared, roles=roles()
    )
    touched = reads(before, ctx)
    for step in after:
        touched |= reads(step, ctx)
    schema_writes = [w for w in writes if w[0] not in _CASCADE_ROOTS]
    if any(depends_on(read, w) for read in touched for w in schema_writes):
        return
    raise FootprintError(
        f"a {before.type} step changed, but nothing the op writes reaches what it "
        f"reads: {before.to_minimal_canonical_dict()} -> "
        f"{[step.to_minimal_canonical_dict() for step in after]}"
    )


def _stated(step: ActorConfig, scope: str) -> ActorConfig:
    """*step* with *scope* stated, when it maps fields and states none yet.

    A step that maps nothing reads its key by name and runs ``full`` wherever
    it stands, so it needs no statement.
    """
    if not isinstance(step, VertexActorConfig | VertexRouterActorConfig):
        return step
    maps = bool(step.from_doc) or (
        isinstance(step, VertexRouterActorConfig) and bool(step.vertex_from_map)
    )
    if maps and step.extraction_scope is None:
        return revised(step, extraction_scope=scope)
    return step


def _kept_reference(
    step: ActorConfig, keys: Mapping[str, Collection[str]]
) -> ActorConfig:
    """*step*, promoted to subject, still taking only its ``from`` if it named a key."""
    if (
        isinstance(step, VertexActorConfig)
        and step.from_doc
        and set(step.from_doc) & set(keys.get(step.vertex, ()))
    ):
        return _stated(step, "mapped_only")
    return step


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
    roles: Mapping[str, frozenset[str] | None] | None = None,
    keys: Mapping[str, Collection[str]] | None = None,
) -> list[ActorConfig]:
    """*pipeline* with *rewrite* applied to every step, at every level.

    A ``descend``'s own level is folded first; the ``descend``, rebuilt over
    the result when it changed, is then given to *rewrite* like any step.
    *available* is the classes in scope from outside the pipeline; *declared*
    the schema's classes (see :class:`Scope`). With *drop_emptied*, a
    ``descend`` whose level the fold emptied goes; one that was empty stays.
    Unchanged steps are returned as they are.

    *roles* is what each role can hold, for the check of
    :func:`checking_steps`; by default, the roles *pipeline* fills
    (:func:`role_reach`). A fold over a pipeline an earlier fold of the same op
    trimmed passes the roles of the pipeline before the trim.

    A level's subject (:func:`~graflo.architecture.contract.ingestion.steps.scope.level_subject`)
    stays where it was: when a rewrite splits it, the pieces after the first
    that map fields state ``extraction_scope: full``. With *keys* (each class's identity and
    lookup-key fields), a step promoted to subject because the rewrite dropped
    the old one, and whose ``from`` names its key, states ``mapped_only``.
    """
    held = functools.cache(lambda: roles if roles is not None else role_reach(pipeline))

    def fold(
        level: Sequence[ActorConfig], outer: Scope | frozenset[str]
    ) -> list[ActorConfig]:
        scope = Scope(level, outer, declared)
        subject = level_subject(level)
        kept: tuple[int, int] | None = None
        out: list[ActorConfig] = []
        for position, step in enumerate(level):
            if isinstance(step, DescendActorConfig):
                nested = fold(step.pipeline, scope)
                if drop_emptied and step.pipeline and not nested:
                    continue
                if not _same(step.pipeline, nested):
                    step = revised(step, pipeline=nested)
            after = _as_steps(rewrite(step, scope))
            _check_step(step, after, scope, held)
            if position == subject:
                after = [*after[:1], *(_stated(piece, "full") for piece in after[1:])]
                kept = (len(out), len(out) + len(after))
            out.extend(after)
        if subject is not None and keys is not None:
            promoted = level_subject(out)
            if promoted is not None and not (
                kept is not None and kept[0] <= promoted < kept[1]
            ):
                out[promoted] = _kept_reference(out[promoted], keys)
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
