"""nGQL identifiers: names written into a statement as one token."""

from __future__ import annotations


def ngql_name(name: str) -> str:
    """A space, tag, edge type, index or property name as one quoted nGQL token.

    nGQL has no escape inside a backtick-quoted name, so a name holding a
    backtick, which would end the token and add statement text of its own,
    is refused.

    Raises:
        ValueError: if *name* is empty or holds a backtick.
    """
    if not name:
        raise ValueError("an nGQL name must be non-empty")
    if "`" in name:
        raise ValueError(f"name {name!r} holds a backtick, which nGQL cannot quote")
    return f"`{name}`"
