"""Ambiguity policy applied when a secondary identity matches several vertices."""

from __future__ import annotations

from typing import Any

import pytest

from graflo.hq.endpoint_resolve import (
    AmbiguousEndpointError,
    AttachStats,
    EndpointResolutionStats,
    WriteStats,
    resolve_edge_endpoints,
    select_matches,
)
from graflo.onto import EndpointAmbiguityPolicy


class FakeConnection:
    """Returns canned matches and records the lookups it was asked to make."""

    def __init__(self, matches: dict[str, dict[int, list[dict[str, Any]]]]):
        self._matches = matches
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def resolve_vertices(
        self, class_name, key_docs, match_keys, return_keys, **kwargs
    ) -> dict[int, list[dict[str, Any]]]:
        self.calls.append((class_name, tuple(match_keys)))
        return self._matches.get(class_name, {})


def _resolve(db: FakeConnection, docs: list, policy: str, **overrides):
    kwargs: dict[str, Any] = {
        "source_class": "instrument",
        "target_class": "issuer",
        "source_match_properties": ["isin"],
        "target_match_properties": ["iid"],
        "source_identity_properties": ["sid"],
        "target_identity_properties": ["iid"],
        "resolve_source": True,
        "resolve_target": False,
        "policy": policy,
    }
    kwargs.update(overrides)
    return resolve_edge_endpoints(db, docs, **kwargs)


ONE_MATCH = {"instrument": {0: [{"sid": "S1"}]}}
TWO_MATCHES = {"instrument": {0: [{"sid": "S2"}, {"sid": "S1"}]}}


class TestResolution:
    def test_single_match_rewrites_to_primary_identity(self) -> None:
        db = FakeConnection(ONE_MATCH)
        docs = [({"isin": "US001"}, {"iid": "I1"}, {"share": "1"})]
        resolved, stats = _resolve(db, docs, "all")
        assert resolved == [({"sid": "S1"}, {"iid": "I1"}, {"share": "1"})]
        assert stats.written == 1 and stats.dropped == 0

    def test_unresolved_endpoint_is_only_looked_up_when_selected(self) -> None:
        """The endpoint on its primary identity is passed through untouched."""
        db = FakeConnection(ONE_MATCH)
        docs = [({"isin": "US001"}, {"iid": "I1"}, {})]
        _resolve(db, docs, "all")
        assert db.calls == [("instrument", ("isin",))]

    def test_unmatched_key_drops_the_row(self) -> None:
        db = FakeConnection({})
        docs = [({"isin": "NOPE"}, {"iid": "I1"}, {})]
        resolved, stats = _resolve(db, docs, "all")
        assert resolved == []
        assert stats.unmatched == 1 and stats.dropped == 1

    def test_partial_key_is_never_partially_matched(self) -> None:
        db = FakeConnection(ONE_MATCH)
        docs = [({"org": "acme"}, {"iid": "I1"}, {})]
        resolved, stats = _resolve(
            db, docs, "all", source_match_properties=["org", "code"]
        )
        assert resolved == []
        assert stats.unresolvable == 1 and stats.dropped == 1


class TestAmbiguityPolicy:
    def test_all_attaches_to_every_match(self) -> None:
        db = FakeConnection(TWO_MATCHES)
        docs = [({"isin": "US002"}, {"iid": "I1"}, {})]
        resolved, stats = _resolve(db, docs, "all")
        assert sorted(doc[0]["sid"] for doc in resolved) == ["S1", "S2"]
        assert stats.ambiguous == 1 and stats.written == 2

    def test_first_is_deterministic_by_primary_identity(self) -> None:
        """Backends return matches in arbitrary order, so 'first' must sort."""
        db = FakeConnection(TWO_MATCHES)
        docs = [({"isin": "US002"}, {"iid": "I1"}, {})]
        resolved, stats = _resolve(db, docs, "first")
        assert [doc[0]["sid"] for doc in resolved] == ["S1"]
        assert stats.ambiguous == 1 and stats.written == 1

    def test_skip_drops_the_ambiguous_row(self) -> None:
        db = FakeConnection(TWO_MATCHES)
        docs = [({"isin": "US002"}, {"iid": "I1"}, {})]
        resolved, stats = _resolve(db, docs, "skip")
        assert resolved == []
        assert stats.ambiguous == 1 and stats.dropped == 1

    def test_error_raises_naming_the_key(self) -> None:
        db = FakeConnection(TWO_MATCHES)
        docs = [({"isin": "US002"}, {"iid": "I1"}, {})]
        with pytest.raises(AmbiguousEndpointError, match="US002"):
            _resolve(db, docs, "error")

    def test_unambiguous_rows_are_unaffected_by_policy(self) -> None:
        db = FakeConnection(ONE_MATCH)
        docs = [({"isin": "US001"}, {"iid": "I1"}, {})]
        for policy in ("all", "first", "skip", "error"):
            resolved, stats = _resolve(db, docs, policy)
            assert [doc[0]["sid"] for doc in resolved] == ["S1"]
            assert stats.ambiguous == 0


class TestBothEndpointsResolved:
    def test_fan_out_is_the_cartesian_product(self) -> None:
        db = FakeConnection(
            {
                "instrument": {0: [{"sid": "S1"}, {"sid": "S2"}]},
                "issuer": {0: [{"iid": "I1"}, {"iid": "I2"}]},
            }
        )
        docs = [({"isin": "US001"}, {"lei": "LEI-A"}, {})]
        resolved, stats = _resolve(
            db,
            docs,
            "all",
            target_match_properties=["lei"],
            resolve_target=True,
        )
        pairs = sorted((doc[0]["sid"], doc[1]["iid"]) for doc in resolved)
        assert pairs == [("S1", "I1"), ("S1", "I2"), ("S2", "I1"), ("S2", "I2")]
        assert stats.written == 4

    def test_one_unmatched_endpoint_drops_the_row(self) -> None:
        db = FakeConnection({"instrument": {0: [{"sid": "S1"}]}})
        docs = [({"isin": "US001"}, {"lei": "NOPE"}, {})]
        resolved, stats = _resolve(
            db, docs, "all", target_match_properties=["lei"], resolve_target=True
        )
        assert resolved == []
        assert stats.dropped == 1


class TestStats:
    def test_summary_reports_findings(self) -> None:
        db = FakeConnection({})
        docs = [({"isin": "NOPE"}, {"iid": "I1"}, {})]
        _, stats = _resolve(db, docs, "all")
        assert stats.has_findings()
        assert "unmatched=1" in stats.summary()

    def test_clean_run_has_no_findings(self) -> None:
        db = FakeConnection(ONE_MATCH)
        docs = [({"isin": "US001"}, {"iid": "I1"}, {})]
        _, stats = _resolve(db, docs, "all")
        assert not stats.has_findings()


class TestSelectMatches:
    """The policy shared by edge endpoints and attached vertices."""

    FOUND = [{"sid": "S2", "extra": 1}, {"sid": "S1", "extra": 2}]

    @staticmethod
    def _describe(count: int) -> str:
        return f"instrument on ['isin']=('US002',) matched {count} vertices."

    def _select(
        self, found: list[dict[str, Any]], policy: EndpointAmbiguityPolicy
    ) -> list[dict]:
        return select_matches(
            found,
            policy=policy,
            identity_properties=["sid"],
            describe=self._describe,
        )

    def test_no_match_selects_nothing(self) -> None:
        assert self._select([], "all") == []

    def test_one_match_is_projected_onto_the_identity(self) -> None:
        policies: tuple[EndpointAmbiguityPolicy, ...] = (
            "all",
            "first",
            "skip",
            "error",
        )
        for policy in policies:
            assert self._select([{"sid": "S1", "extra": 1}], policy) == [{"sid": "S1"}]

    def test_all_selects_every_match(self) -> None:
        assert self._select(self.FOUND, "all") == [{"sid": "S2"}, {"sid": "S1"}]

    def test_first_selects_the_lowest_primary_identity(self) -> None:
        assert self._select(self.FOUND, "first") == [{"sid": "S1"}]

    def test_skip_selects_nothing_when_ambiguous(self) -> None:
        assert self._select(self.FOUND, "skip") == []

    def test_error_raises_with_the_callers_description(self) -> None:
        with pytest.raises(AmbiguousEndpointError, match="US002.*matched 2 vertices"):
            self._select(self.FOUND, "error")


class TestWriteStats:
    def test_attach_counts_accumulate_per_class(self) -> None:
        stats = WriteStats()
        stats.add_attached("pump", AttachStats(documents=2, attached=1, unmatched=1))
        stats.add_attached("pump", AttachStats(documents=1, ambiguous=1, written=2))
        pump = stats.attached["pump"]
        counts = (
            pump.documents,
            pump.attached,
            pump.unmatched,
            pump.ambiguous,
            pump.written,
        )
        assert counts == (3, 1, 1, 1, 2)
        assert pump.has_findings()
        assert "pump" in stats.summary() and "unmatched=1" in stats.summary()

    def test_endpoint_stats_accumulate_per_edge(self) -> None:
        stats = WriteStats()
        edge_id = ("instrument", "issuer", None)
        stats.add_endpoints(edge_id, EndpointResolutionStats(documents=2, written=2))
        stats.add_endpoints(
            edge_id, EndpointResolutionStats(documents=1, unmatched=1, dropped=1)
        )
        merged = stats.endpoints[edge_id]
        assert (merged.documents, merged.written, merged.unmatched) == (3, 2, 1)
        assert not stats.is_empty()
        assert "unmatched=1" in stats.summary()

    def test_a_fresh_accumulator_is_empty(self) -> None:
        assert WriteStats().is_empty()


class TestGuard:
    def test_a_guard_reaches_every_lookup(self) -> None:
        recorded: list[dict[str, Any]] = []

        class Recording(FakeConnection):
            def resolve_vertices(
                self, class_name, key_docs, match_keys, return_keys, **kwargs
            ):
                recorded.append(kwargs)
                return super().resolve_vertices(
                    class_name, key_docs, match_keys, return_keys
                )

        guard = object()
        docs = [({"isin": "US001"}, {"iid": "I1"}, {})]
        _resolve(Recording(ONE_MATCH), docs, "all", resolve_target=True, guard=guard)

        assert [kwargs.get("guard") for kwargs in recorded] == [guard, guard]

    def test_no_guard_is_passed_when_none_is_given(self) -> None:
        recorded: list[dict[str, Any]] = []

        class Recording(FakeConnection):
            def resolve_vertices(
                self, class_name, key_docs, match_keys, return_keys, **kwargs
            ):
                recorded.append(kwargs)
                return {}

        _resolve(Recording({}), [({"isin": "US001"}, {"iid": "I1"}, {})], "all")

        assert recorded == [{}]
