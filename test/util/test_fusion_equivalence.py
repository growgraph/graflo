"""Empty observations and list subclasses do not change document fusion."""

from __future__ import annotations

import struct
from copy import deepcopy
from typing import Any

from hypothesis import given, settings
from hypothesis import strategies as st

from graflo.architecture.graph_types.merge import fuse_doc_basis
from test.hypothesis_budget import examples


def _typed(value: Any) -> Any:
    """Keep ordering and scalar types, including bool/int and float bit patterns."""
    if isinstance(value, dict):
        return (type(value), tuple((_typed(k), _typed(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return (type(value), tuple(_typed(v) for v in value))
    if isinstance(value, float):
        return (type(value), struct.pack("!d", value))
    return (type(value), value)


_scalars = st.one_of(
    st.none(), st.booleans(), st.integers(), st.floats(), st.text(max_size=12)
)
_values = st.recursive(
    _scalars,
    lambda leaves: st.one_of(
        st.lists(leaves, max_size=4),
        st.dictionaries(st.sampled_from(["x", "y"]), leaves, max_size=2),
    ),
    max_leaves=12,
)
_docs = st.dictionaries(
    st.sampled_from(["id", "tenant", "zones", "name", "payload"]), _values, max_size=5
)


def _outcome(
    docs: list[dict], keys: tuple[str, ...], union: tuple[str, ...]
) -> tuple[Any, ...]:
    """Capture values and failures for comparison."""
    try:
        return ("value", _typed(fuse_doc_basis(docs, keys, union)))
    except Exception as error:
        return ("error", type(error), _typed(error.args))


@settings(max_examples=examples(100))
@given(
    first=_docs.filter(bool),
    rest=st.lists(_docs, max_size=8),
    keys=st.sampled_from([(), ("id",), ("tenant", "id"), ("id", "id")]),
    union=st.sampled_from([(), ("zones",), ("id", "zones")]),
)
def test_empty_observations_are_neutral_for_values_errors_and_mutation(
    first: dict,
    rest: list[dict],
    keys: tuple[str, ...],
    union: tuple[str, ...],
) -> None:
    """Inserting empty observations preserves results and input mutations."""
    expanded = deepcopy([first, {}, {}, *rest, {}])
    compact = deepcopy([doc for doc in [first, *rest] if doc])

    assert _outcome(expanded, keys, union) == _outcome(compact, keys, union)
    assert _typed([doc for doc in expanded if doc]) == _typed(compact)


class _ObservationList(list[dict]):
    """A supported container whose ordinary list behaviour is unchanged."""


@settings(max_examples=examples(100))
@given(
    docs=st.lists(_docs, max_size=12),
    keys=st.sampled_from([(), ("id",), ("tenant", "id"), ("id", "id")]),
    union=st.sampled_from([(), ("zones",), ("id", "zones")]),
)
def test_plain_and_subclassed_lists_agree_on_full_fusion(
    docs: list[dict], keys: tuple[str, ...], union: tuple[str, ...]
) -> None:
    """List subclasses preserve the fusion results of ordinary lists."""
    plain = deepcopy(docs)
    general = _ObservationList(deepcopy(docs))
    if not docs:
        # Empty input is returned as-is, including its container type.
        assert fuse_doc_basis(plain, keys, union) is plain
        assert fuse_doc_basis(general, keys, union) is general
        return
    assert _outcome(plain, keys, union) == _outcome(general, keys, union)
    assert _typed(plain) == _typed(list(general))


def test_documents_fuse_on_a_list_or_mapping_identity_value() -> None:
    docs = [
        {"id": ["a", 1], "x": 1},
        {"id": ["a", 1], "y": 2},
        {"id": ("a", 1), "w": 0},
        {"id": {"k": [1]}, "z": 3},
    ]
    assert fuse_doc_basis(docs, ("id",)) == [
        {"id": ["a", 1], "x": 1, "y": 2},
        {"id": ("a", 1), "w": 0},
        {"id": {"k": [1]}, "z": 3},
    ]
