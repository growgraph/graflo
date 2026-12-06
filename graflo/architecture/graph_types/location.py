"""Location indexing for nested graph traversal."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, Self

PathStep = str | int | None

_new_tuple = tuple.__new__


class LocationIndex(tuple[PathStep, ...]):
    """Immutable location of an actor's input in a nested document.

    A plain tuple of path steps: hashed and compared as a tuple (a location
    equals the tuple of its path), since it keys every per-document buffer of
    the cast. Ordered by depth only.
    """

    __slots__ = ()

    def __new__(cls, path: Iterable[PathStep] = ()) -> Self:
        return _new_tuple(cls, path)

    @property
    def path(self) -> tuple[PathStep, ...]:
        """The path steps, outermost first."""
        return self

    def extend(self, extension: tuple[PathStep, ...]) -> LocationIndex:
        return _new_tuple(LocationIndex, (*self, *extension))

    def parent(self) -> LocationIndex | None:
        if not self:
            return None
        return _new_tuple(LocationIndex, self[:-1])

    def depth(self) -> int:
        return len(self)

    def filter(self, lindex_list: list[LocationIndex]) -> list[LocationIndex]:
        """The locations of *lindex_list* at or under this one."""
        depth = len(self)
        return [t for t in lindex_list if t[:depth] == self]

    def __lt__(self, other: tuple[Any, ...]) -> bool:
        return len(self) < len(other)

    def __gt__(self, other: tuple[Any, ...]) -> bool:
        return len(self) > len(other)

    def __le__(self, other: tuple[Any, ...]) -> bool:
        return len(self) <= len(other)

    def __ge__(self, other: tuple[Any, ...]) -> bool:
        return len(self) >= len(other)

    def __repr__(self) -> str:
        return f"LocationIndex({tuple.__repr__(self)})"

    @classmethod
    def __get_pydantic_core_schema__(cls, source: Any, handler: Any) -> Any:
        """Validated from a sequence of path steps, serialized as a list."""
        from pydantic_core import core_schema

        step = core_schema.nullable_schema(
            core_schema.union_schema(
                [core_schema.str_schema(), core_schema.int_schema()]
            )
        )
        return core_schema.no_info_after_validator_function(
            cls,
            core_schema.tuple_schema([step], variadic_item_index=0),
            serialization=core_schema.plain_serializer_function_ser_schema(list),
        )
