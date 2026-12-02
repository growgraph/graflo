"""Stable finding ids, the reviewed list, and kinds that can never be silenced."""

from __future__ import annotations

import logging
import pathlib

import pytest
import yaml
from click.testing import CliRunner

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution, inverse_advisory_delta
from graflo.architecture.evolution.ops import AddEdgesOp
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.inverse_realization import (
    SUPPRESSIBLE_KINDS,
    InverseFinding,
    check_reviewed,
)
from graflo.cli.main import graflo

FORWARD = {"source": "person", "target": "institution", "relation": "employed_by"}
SAME_SIDE = {**FORWARD, "relation": "employs"}


def _payload(edges: list[dict]) -> dict:
    return {
        "schema": {
            "metadata": {"name": "ids", "version": "1.0.0"},
            "graph": {
                "vertex_config": {
                    "vertices": [
                        {"name": "person", "identity": ["pid"], "properties": ["pid"]},
                        {
                            "name": "institution",
                            "identity": ["iid"],
                            "properties": ["iid"],
                        },
                    ]
                },
                "edge_config": {
                    "edges": edges,
                    "inverses": [{"relation": "employed_by", "inverse": "employs"}],
                },
            },
        }
    }


def _manifest(edges: list[dict]) -> GraphManifest:
    m = GraphManifest.from_config(_payload(edges))
    m.finish_init()
    return m


def _add_same_side() -> AddEdgesOp:
    return AddEdgesOp(edges=[Edge.model_validate(SAME_SIDE)])


class TestId:
    def test_the_id_ignores_the_message(self) -> None:
        a = InverseFinding(
            kind="same-side-pair",
            severity="conflict",
            relations=["a", "b"],
            message="x",
        )
        b = a.model_copy(update={"message": "reworded"})
        assert a.id == b.id

    def test_ids_are_pinned(self) -> None:
        # A changed digest moves every id a consumer has reviewed: pin it.
        a = InverseFinding(
            kind="same-side-pair",
            severity="conflict",
            relations=["employed_by", "employs"],
            edges=[
                ("person", "institution", "employed_by"),
                ("person", "institution", "employs"),
            ],
            message="",
        )
        b = InverseFinding(
            kind="property-drift",
            severity="repairable",
            relations=["a", "b"],
            message="",
        )
        assert (a.id, b.id) == (PINNED_A, PINNED_B)

    def test_the_id_changes_with_the_subject(self) -> None:
        a = InverseFinding(
            kind="property-drift",
            severity="repairable",
            relations=["a", "b"],
            message="",
        )
        b = a.model_copy(update={"relations": ["a", "c"]})
        assert a.id != b.id


class TestReviewedList:
    def test_unsuppressible_kinds_are_refused(self) -> None:
        with pytest.raises(ValueError, match="identity-drift:abc"):
            check_reviewed(["same-side-pair:abc", "identity-drift:abc"])

    def test_a_kind_added_later_is_unsuppressible_by_default(self) -> None:
        assert "some_future_kind" not in SUPPRESSIBLE_KINDS
        with pytest.raises(ValueError):
            check_reviewed(["some_future_kind:abc"])

    def test_a_bare_kind_is_not_an_id(self) -> None:
        with pytest.raises(ValueError):
            check_reviewed(["same-side-pair"])

    def test_an_old_spelling_is_refused_naming_the_new_one(self) -> None:
        with pytest.raises(OpRefusal) as info:
            check_reviewed(["same_side_pair:d22af6f8fc14"])
        assert info.value.check == "unsuppressible-finding"
        message = str(info.value)
        assert "same_side_pair:d22af6f8fc14 (same-side-pair)" in message
        assert "review again" in message


class TestApplyEvolution:
    def test_new_findings_are_logged_with_their_id(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.WARNING)
        apply_evolution(_manifest([FORWARD]), [_add_same_side()])
        [record] = [r for r in caplog.records if "declared inverses" in r.getMessage()]
        assert "[same-side-pair:" in record.getMessage()

    def test_a_reviewed_finding_is_not_logged(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        before = _manifest([FORWARD])
        delta = inverse_advisory_delta(
            before, apply_evolution(before, [_add_same_side()])
        )
        [finding] = delta.new
        caplog.set_level(logging.WARNING)
        caplog.clear()
        apply_evolution(before, [_add_same_side()], reviewed=[finding.id])
        assert not [r for r in caplog.records if "declared inverses" in r.getMessage()]

    def test_a_reviewed_unsuppressible_kind_is_refused(self) -> None:
        with pytest.raises(OpRefusal) as info:
            apply_evolution(_manifest([FORWARD]), [], reviewed=["identity-drift:abc"])
        assert info.value.check == "unsuppressible-finding"


class TestDelta:
    def test_new_reviewed_and_resolved(self) -> None:
        before = _manifest([FORWARD])
        after = apply_evolution(before, [_add_same_side()])
        raised = inverse_advisory_delta(before, after)
        assert [f.kind for f in raised.new] == ["same-side-pair"]
        silenced = inverse_advisory_delta(before, after, reviewed=[raised.new[0].id])
        assert (silenced.new, [f.id for f in silenced.reviewed]) == (
            [],
            [raised.new[0].id],
        )
        settled = inverse_advisory_delta(after, before)
        assert [f.id for f in settled.resolved] == [raised.new[0].id]


class TestAuditCli:
    def _write(self, tmp_path: pathlib.Path) -> pathlib.Path:
        path = tmp_path / "manifest.yaml"
        path.write_text(
            yaml.safe_dump(_payload([FORWARD, SAME_SIDE])), encoding="utf-8"
        )
        return path

    def test_reviewed_conflicts_leave_the_report_and_the_exit_code(
        self, tmp_path: pathlib.Path
    ) -> None:
        manifest = self._write(tmp_path)
        first = CliRunner().invoke(graflo, ["inverses", "audit", str(manifest)])
        assert first.exit_code == 1
        ids = [
            line.split()[1]
            for line in first.output.splitlines()
            if line.strip().startswith("id ")
        ]
        reviewed = tmp_path / "reviewed.txt"
        reviewed.write_text(
            "# settled 2026-12-01\n" + "\n".join(ids) + "\n", encoding="utf-8"
        )
        second = CliRunner().invoke(
            graflo, ["inverses", "audit", "--reviewed", str(reviewed), str(manifest)]
        )
        assert second.exit_code == 0, second.output
        assert f"reviewed ({len(ids)}): not shown" in second.output

    def test_an_unsuppressible_id_in_the_file_exits_2(
        self, tmp_path: pathlib.Path
    ) -> None:
        reviewed = tmp_path / "reviewed.txt"
        reviewed.write_text("identity-drift:abc\n", encoding="utf-8")
        result = CliRunner().invoke(
            graflo,
            [
                "inverses",
                "audit",
                "--reviewed",
                str(reviewed),
                str(self._write(tmp_path)),
            ],
        )
        assert result.exit_code == 2


PINNED_A = "same-side-pair:94eb914e0176"
PINNED_B = "property-drift:0dd2cb5ccb61"
