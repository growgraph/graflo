"""Relation semantics declared at merge: conflicts refused, forced per relation."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import pytest

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    CanonicalMap,
    MergeCanonicalConflictError,
    MergeManifestsOp,
    merge_manifests,
)
from graflo.architecture.evolution.ops.accept import accept_of


def _manifest(
    name: str,
    edges: list[dict[str, Any]],
    *,
    inverses: dict[str, str] | None = None,
    symmetric: list[str] | None = None,
) -> GraphManifest:
    m = GraphManifest.from_config(
        {
            "schema": {
                "metadata": {"name": name, "version": "1.0.0"},
                "graph": {
                    "vertex_config": {
                        "vertices": [
                            {
                                "name": "Person",
                                "identity": ["id"],
                                "properties": ["id"],
                            },
                            {
                                "name": "Company",
                                "identity": ["id"],
                                "properties": ["id"],
                            },
                        ]
                    },
                    "edge_config": {
                        "edges": edges,
                        "inverses": [
                            {"relation": a, "inverse": b}
                            for a, b in (inverses or {}).items()
                        ],
                        "symmetric": symmetric or [],
                    },
                },
            }
        }
    )
    m.finish_init()
    return m


OWNS = {"source": "Person", "target": "Company", "relation": "owns"}
OWNED_BY = {"source": "Company", "target": "Person", "relation": "owned_by"}
HOLDS = {"source": "Company", "target": "Person", "relation": "holds"}
KNOWS = {"source": "Person", "target": "Person", "relation": "knows"}
KNOWS_UNDIRECTED = {**KNOWS, "directed": False}


def _op(**vocabulary: Any) -> dict[str, Any]:
    return {"canonical_maps": {"both": CanonicalMap(**vocabulary)}}


def _merge(
    left: GraphManifest, right: GraphManifest, *, override: Sequence[str] = (), **vocab
) -> GraphManifest:
    op = MergeManifestsOp(
        name_conflict="union_right",
        **_op(**vocab),
        accept=(
            [{"kind": "semantics-conflict", "subjects": list(override)}]
            if override
            else []
        ),
    )
    return merge_manifests(left, right, op)


def _table(m: GraphManifest) -> tuple[set[frozenset[str]], list[str]]:
    assert m.graph_schema is not None
    config = m.graph_schema.core_schema.edge_config
    return {frozenset((p.relation, p.inverse)) for p in config.inverses}, list(
        config.symmetric
    )


def _refusal(excinfo: pytest.ExceptionInfo[MergeCanonicalConflictError]) -> str:
    assert excinfo.value.check == "semantics-conflict"
    return str(excinfo.value)


class TestDeclared:
    def test_the_vocabulary_declares_a_pair_across_the_sides(self) -> None:
        merged = _merge(
            _manifest("l", [OWNS]),
            _manifest("r", [OWNED_BY]),
            inverses={"owns": "owned_by"},
        )
        assert _table(merged) == ({frozenset({"owns", "owned_by"})}, [])

    def test_a_side_that_agrees_is_kept_once(self) -> None:
        merged = _merge(
            _manifest("l", [OWNS, OWNED_BY], inverses={"owned_by": "owns"}),
            _manifest("r", [KNOWS_UNDIRECTED]),
            inverses={"owns": "owned_by"},
            symmetric=["knows"],
        )
        assert _table(merged) == ({frozenset({"owns", "owned_by"})}, ["knows"])

    def test_semantics_name_merged_relations(self) -> None:
        op = MergeManifestsOp(
            name_conflict="union_right",
            canonical_maps={
                "right": CanonicalMap(relations={"belongs_to": "owned_by"}),
                "both": CanonicalMap(inverses={"owns": "owned_by"}),
            },
        )
        right = _manifest("r", [{**OWNED_BY, "relation": "belongs_to"}])
        merged = merge_manifests(_manifest("l", [OWNS]), right, op)
        assert _table(merged)[0] == {frozenset({"owns", "owned_by"})}


class TestASideDeclaresAnotherInverse:
    def _sides(self) -> tuple[GraphManifest, GraphManifest]:
        return (
            _manifest("l", [OWNS, HOLDS], inverses={"owns": "holds"}),
            _manifest("r", [OWNED_BY]),
        )

    def test_refused(self) -> None:
        with pytest.raises(MergeCanonicalConflictError) as info:
            _merge(*self._sides(), inverses={"owns": "owned_by"})
        message = _refusal(info)
        assert "left side pairs 'holds' with 'owns'" in message
        assert "force: accept {kind: semantics-conflict, subjects: [owns]}" in message

    def test_forced_drops_the_side_declaration(self) -> None:
        merged = _merge(
            *self._sides(), override=["owns"], inverses={"owns": "owned_by"}
        )
        assert _table(merged)[0] == {frozenset({"owns", "owned_by"})}


class TestSidesDisagreeAndTheVocabularyIsSilent:
    def _sides(self) -> tuple[GraphManifest, GraphManifest]:
        return (
            _manifest("l", [OWNS, HOLDS], inverses={"owns": "holds"}),
            _manifest("r", [OWNS, OWNED_BY], inverses={"owns": "owned_by"}),
        )

    def test_refused_typed_even_without_a_vocabulary(self) -> None:
        with pytest.raises(MergeCanonicalConflictError) as info:
            merge_manifests(
                *self._sides(),
                MergeManifestsOp(
                    name_conflict="union_right",
                ),
            )
        assert "cannot be forced" in _refusal(info)

    def test_an_override_cannot_force_it(self) -> None:
        with pytest.raises(MergeCanonicalConflictError) as info:
            _merge(
                _manifest(
                    "l", [OWNS, HOLDS, KNOWS_UNDIRECTED], inverses={"owns": "holds"}
                ),
                self._sides()[1],
                override=["owns"],
                symmetric=["knows"],
            )
        message = _refusal(info)
        assert "cannot be forced" in message
        assert "settles no forceable conflict" in message

    def test_the_vocabulary_settles_it(self) -> None:
        merged = _merge(
            *self._sides(), override=["owns"], inverses={"owns": "owned_by"}
        )
        assert _table(merged)[0] == {frozenset({"owns", "owned_by"})}


class TestSymmetricOnDirectedEdges:
    def test_refused(self) -> None:
        with pytest.raises(MergeCanonicalConflictError) as info:
            _merge(_manifest("l", [KNOWS]), _manifest("r", []), symmetric=["knows"])
        assert "stores it directed" in _refusal(info)

    def test_forced_makes_the_edges_undirected(self) -> None:
        merged = _merge(
            _manifest("l", [KNOWS]),
            _manifest("r", []),
            override=["knows"],
            symmetric=["knows"],
        )
        assert merged.graph_schema is not None
        edges = merged.graph_schema.core_schema.edge_config.edges
        assert [e.directed for e in edges if e.relation == "knows"] == [False]
        assert _table(merged)[1] == ["knows"]


class TestPairOnUndirectedEdges:
    def test_refused_and_not_forceable(self) -> None:
        undirected_owns = {**OWNS, "directed": False}
        with pytest.raises(MergeCanonicalConflictError) as info:
            _merge(
                _manifest("l", [undirected_owns]),
                _manifest("r", [OWNED_BY]),
                override=["owns"],
                inverses={"owns": "owned_by"},
            )
        assert "cannot be forced" in _refusal(info)


class TestDanglingAndStale:
    def test_an_entry_naming_no_relation_is_refused(self) -> None:
        with pytest.raises(MergeCanonicalConflictError) as info:
            _merge(_manifest("l", [OWNS]), _manifest("r", []), symmetric=["married_to"])
        assert info.value.check == "dangling-entry"

    def test_allowed_dangling_entries_are_dropped(self) -> None:
        op = MergeManifestsOp(
            name_conflict="union_right",
            canonical_maps={"both": CanonicalMap(symmetric=["married_to"])},
            accept=accept_of("dangling-entry"),
        )
        merged = merge_manifests(_manifest("l", [OWNS]), _manifest("r", []), op)
        assert _table(merged) == (set(), [])

    def test_an_override_with_no_conflict_is_refused(self) -> None:
        with pytest.raises(MergeCanonicalConflictError) as info:
            _merge(
                _manifest("l", [OWNS]),
                _manifest("r", [OWNED_BY]),
                override=["owns"],
                inverses={"owns": "owned_by"},
            )
        assert "settles no forceable conflict" in _refusal(info)

    def test_an_override_without_any_vocabulary_is_refused(self) -> None:
        op = MergeManifestsOp(
            name_conflict="union_right",
            accept=[{"kind": "semantics-conflict", "subjects": ["owns"]}],
        )
        with pytest.raises(MergeCanonicalConflictError):
            merge_manifests(_manifest("l", [OWNS]), _manifest("r", []), op)

    def test_every_conflict_is_reported_at_once(self) -> None:
        with pytest.raises(MergeCanonicalConflictError) as info:
            _merge(
                _manifest("l", [OWNS, HOLDS, KNOWS], inverses={"owns": "holds"}),
                _manifest("r", [OWNED_BY]),
                inverses={"owns": "owned_by"},
                symmetric=["knows"],
            )
        assert "2 disagreement(s)" in _refusal(info)
