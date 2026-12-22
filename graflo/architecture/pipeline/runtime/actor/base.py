"""Base actor classes and shared context."""

from __future__ import annotations

import warnings
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field

from graflo.architecture.contract.ingestion.transform import ProtoTransform
from graflo.architecture.graph_types import EdgeId, ExtractionContext, LocationIndex
from graflo.architecture.graph_types.edge_derivation import (
    EdgeDerivationRegistry,
)
from graflo.architecture.schema.edge import EdgeConfig
from graflo.architecture.schema.vertex import VertexConfig, VertexName
from graflo.onto import DBType


def check_reference(strict: bool | None, refusal: Callable[[], None]) -> None:
    """Run *refusal*, a check that raises ``ValueError`` on a loose reference.

    ``True`` lets the refusal raise and ``False`` skips the check. ``None``, the
    default while the 2.x default is loose, accepts the reference with a
    ``FutureWarning`` naming it.
    """
    if strict is False:
        return
    if strict:
        refusal()
        return
    try:
        refusal()
    except ValueError as exc:
        warnings.warn(
            f"{exc} Accepted because strict_references is unset; graflo 3.0 "
            "refuses it. Pass strict_references=True to refuse it now, or False "
            "to accept it.",
            FutureWarning,
            stacklevel=2,
        )


class ActorConstants:
    """Constants used throughout the actor system."""

    DESCEND_KEY: str = "key"
    DRESSING_TRANSFORMED_VALUE_KEY: str = "__value__"


@dataclass(slots=True)
class ActorInitContext:
    """Typed initialization state shared across actor tree."""

    vertex_config: VertexConfig
    edge_config: EdgeConfig
    transforms: dict[str, ProtoTransform]
    edge_derivation: EdgeDerivationRegistry = field(
        default_factory=EdgeDerivationRegistry
    )
    allowed_vertex_names: set[VertexName] | None = None
    infer_edges: bool = True
    infer_edge_only: set[EdgeId] = field(default_factory=set)
    infer_edge_except: set[EdgeId] = field(default_factory=set)
    #: ``None``: loose references are accepted with a warning (see :func:`check_reference`).
    strict_references: bool | None = None
    fail_fast: bool = False
    tolerate_transform_errors: bool = True
    target_db_flavor: DBType | None = None
    #: False: an assigned vertex the source gives no UUID refuses its record.
    mint_assigned: bool = True
    #: What each accumulator role of the resource can hold; ``None`` for any class.
    role_reach: dict[str, frozenset[VertexName] | None] = field(default_factory=dict)
    #: The resource's property group of each root type it defines (maintained
    #: manifests): a record's root of a type is its vertex carrying the group.
    root_groups: dict[VertexName, frozenset[str]] = field(default_factory=dict)


class Actor(ABC):
    """Abstract base class for all actors in the system."""

    @abstractmethod
    def __call__(
        self, ctx: ExtractionContext, lindex: LocationIndex, *nargs, **kwargs
    ) -> ExtractionContext:
        """Execute the actor's main processing logic."""

    def fetch_important_items(self) -> dict[str, object]:
        """Get a dictionary of important items for string representation."""
        return {}

    def finish_init(self, init_ctx: ActorInitContext) -> None:
        """Complete initialization of the actor."""

    def init_transforms(self, init_ctx: ActorInitContext) -> None:
        """Initialize transformations for the actor."""

    def count(self) -> int:
        """Get the count of items processed by this actor."""
        return 1

    def references_vertices(self) -> set[VertexName]:
        """Return vertex names this actor references."""
        return set()

    def _filter_items(self, items: dict[str, object]) -> dict[str, object]:
        """Filter out None and empty items."""
        return {k: v for k, v in items.items() if v is not None and v}

    def _stringify_items(self, items: dict[str, object]) -> dict[str, str]:
        """Convert items to string representation."""
        return {
            k: ", ".join(str(x) for x in v) if isinstance(v, (tuple, list)) else str(v)
            for k, v in items.items()
        }

    def _fetch_items_from_dict(self, keys: tuple[str, ...]) -> dict[str, object]:
        """Helper method to extract items from instance dict for string representation."""
        return {k: self.__dict__[k] for k in keys if k in self.__dict__}

    def __str__(self) -> str:
        """Get string representation of the actor."""
        d = self.fetch_important_items()
        d = self._filter_items(d)
        d = self._stringify_items(d)
        d_list = [[k, d[k]] for k in sorted(d)]
        d_list_b = [type(self).__name__] + [": ".join(x) for x in d_list]
        return "\n".join(d_list_b)

    __repr__ = __str__

    def fetch_actors(self, level: int, edges: list) -> tuple[int, type, str, list]:
        """Fetch actor information for tree representation."""
        return level, type(self), str(self), edges


class VertexProducingActor(Actor, ABC):
    """Abstract base for actors that produce vertex observations."""

    vertex_config: VertexConfig
    #: Whether the step describes the record itself (the first non-lookup vertex
    #: step of its level); a step whose ``from`` names its key and is not the
    #: subject defaults to ``mapped_only``. Set by the pipeline level.
    subject: bool = True

    @abstractmethod
    def references_vertices(self) -> set[VertexName]:
        """Return vertex names this actor can emit."""
        raise NotImplementedError
