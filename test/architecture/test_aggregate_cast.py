"""How a maintained manifest casts: member keys, tombstones and parts.

A member's key digests its root's key with its own identity fields, so two
roots never share a member. A tombstone is read after the top-level transforms
and cast through its roots' steps alone. Each record splits into parts, one per
root it defines, and versions order as their tagged text.
"""

from __future__ import annotations

import asyncio
import copy
import datetime as dt
import hashlib
from decimal import Decimal
from typing import Any

import pytest
import rfc8785

from graflo.architecture.contract.ingestion.aggregate import AggregateChoices
from graflo.architecture.contract.ingestion.tombstone import tombstone_resource
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution
from graflo.architecture.evolution.aspects import LiftSpec, plan_lift
from graflo.architecture.graph_types.part import PartWrite
from graflo.architecture.pipeline.runtime.parts import PartError
from graflo.architecture.pipeline.runtime.tombstone import TombstoneError
from graflo.architecture.schema.identity_digest import (
    MEMBER_RULE,
    ensure_digest_identities_on_docs,
)
from graflo.architecture.schema.record_root import RecordRootError
from graflo.architecture.tables.aggregates import (
    VersionError,
    version_older,
    version_text,
)
from graflo.hq.document_caster import DocumentCaster
from graflo.hq.ingestion_parameters import IngestionParams

LOCATED_AT = ("Work", "Location", "LOCATED_AT")


def _config(works_pipeline: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """Works with their files, plain: the lift makes Location a member of Work."""
    return {
        "schema": {
            "metadata": {"name": "library"},
            "graph": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "Work",
                            "properties": ["id", "title"],
                            "identity": ["id"],
                        },
                        {
                            "name": "Location",
                            "properties": [{"name": "url", "type": "STRING"}],
                            "hash_identity_properties": ["url"],
                        },
                    ]
                },
                "edge_config": {
                    "edges": [
                        {
                            "source": "Work",
                            "target": "Location",
                            "relation": "LOCATED_AT",
                        }
                    ]
                },
            },
        },
        "ingestion_model": {
            "resources": [
                {
                    "name": "works",
                    "pipeline": works_pipeline
                    or [
                        {"vertex": "Work"},
                        {
                            "descend": {
                                "key": "files",
                                "pipeline": [{"vertex": "Location"}],
                            }
                        },
                    ],
                }
            ]
        },
    }


def _maintained(config: dict[str, Any] | None = None) -> GraphManifest:
    manifest = GraphManifest.from_config(copy.deepcopy(config or _config()))
    manifest.finish_init()
    spec = LiftSpec(aggregate={"works": AggregateChoices(deleted="withdrawn")})
    lifted = apply_evolution(manifest, plan_lift(manifest, spec, aspects=["aggregate"]))
    lifted.finish_init()
    location = lifted.require_schema().core_schema.vertex_config["Location"]
    assert location.member_of is not None
    return lifted


def _cast(manifest: GraphManifest, doc: dict[str, Any]) -> dict[Any, list]:
    runtime = manifest.require_ingestion_model().fetch_resource("works")
    return runtime.cast_document(doc).entities


def _member_key(work_id: str, url: str) -> str:
    payload = {
        "rule": MEMBER_RULE,
        "type": "Location",
        "root": {"type": "Work", "key": [work_id]},
        "key": {"url": url},
    }
    return hashlib.sha256(rfc8785.dumps(payload)).hexdigest()


class TestMemberKeys:
    def test_a_member_key_digests_its_root_key_and_its_own_fields(self) -> None:
        cast = _cast(_maintained(), {"id": "w1", "title": "T", "files": [{"url": "u"}]})

        assert [doc["id"] for doc in cast["Location"]] == [_member_key("w1", "u")]
        [(source, target, _)] = cast[LOCATED_AT]
        assert (source, target) == ({"id": "w1"}, {"id": _member_key("w1", "u")})

    def test_two_roots_with_one_url_hold_two_members(self) -> None:
        manifest = _maintained()
        first = _cast(manifest, {"id": "w1", "title": "T", "files": [{"url": "u"}]})
        second = _cast(manifest, {"id": "w2", "title": "T", "files": [{"url": "u"}]})

        assert first["Location"][0]["id"] != second["Location"][0]["id"]

    def test_a_record_cast_again_gives_the_same_member_key(self) -> None:
        manifest = _maintained()
        doc = {"id": "w1", "title": "T", "files": [{"url": "u"}, {"url": "v"}]}

        assert _cast(manifest, doc)["Location"] == _cast(manifest, doc)["Location"]

    def test_a_plain_manifest_keys_a_hash_vertex_by_its_own_fields(self) -> None:
        manifest = GraphManifest.from_config(_config())
        manifest.finish_init()

        first = _cast(manifest, {"id": "w1", "title": "T", "files": [{"url": "u"}]})
        second = _cast(manifest, {"id": "w2", "title": "T", "files": [{"url": "u"}]})

        assert first["Location"][0]["id"] == second["Location"][0]["id"]

    def test_a_member_without_its_root_is_refused(self) -> None:
        with pytest.raises(RecordRootError, match="and defines no 'Work'"):
            _cast(_maintained(), {"files": [{"url": "u"}]})

    def test_a_record_casting_two_roots_of_a_member_is_refused(self) -> None:
        nested = [
            {
                "descend": {
                    "key": "works",
                    "pipeline": [
                        {"vertex": "Work"},
                        {
                            "descend": {
                                "key": "files",
                                "pipeline": [{"vertex": "Location"}],
                            }
                        },
                    ],
                }
            }
        ]
        manifest = _maintained(_config(nested))
        doc = {
            "works": [
                {"id": "w1", "title": "T", "files": [{"url": "u"}]},
                {"id": "w2", "title": "T", "files": [{"url": "v"}]},
            ]
        }

        with pytest.raises(RecordRootError, match="but 2 of its 'Work' vertices"):
            _cast(manifest, doc)

    def test_a_writer_cannot_key_a_member_without_its_root(self) -> None:
        location = _maintained().require_schema().core_schema.vertex_config["Location"]

        with pytest.raises(ValueError, match="write its documents with their key"):
            ensure_digest_identities_on_docs(
                [{"url": "u"}], location, preferred_field="id"
            )

    def test_a_writer_keeps_a_member_key_it_was_given(self) -> None:
        location = _maintained().require_schema().core_schema.vertex_config["Location"]
        docs = [{"id": "k", "url": "u"}]

        ensure_digest_identities_on_docs(docs, location, preferred_field="id")

        assert docs == [{"id": "k", "url": "u"}]


def _with_transforms(*transforms: dict[str, Any]) -> dict[str, Any]:
    """The library with *transforms* at the top of the works pipeline."""
    pipeline = [
        *({"transform": {"call": t}} for t in transforms),
        {"vertex": "Work", "from": {"id": "ref", "title": "title"}},
        {"descend": {"key": "files", "pipeline": [{"vertex": "Location"}]}},
    ]
    return _config(pipeline)


TO_REF = {"function": "python:builtins.str", "input": ["work_id"], "output": ["ref"]}
TO_TITLE = {"function": "python:builtins.str", "input": ["name"], "output": ["title"]}
TO_WITHDRAWN = {
    "function": "python:builtins.bool",
    "input": ["withdrawn_on"],
    "output": ["withdrawn"],
}


def _tombstones(manifest: GraphManifest):
    cast = manifest.require_ingestion_model().fetch_resource("works").tombstones
    assert cast is not None
    return cast


class TestTombstones:
    def test_a_record_whose_deleted_field_is_true_is_a_tombstone(self) -> None:
        cast = _tombstones(_maintained())

        assert cast.is_tombstone({"id": "w1", "withdrawn": True})
        assert not cast.is_tombstone({"id": "w1", "withdrawn": False})
        assert not cast.is_tombstone({"id": "w1", "withdrawn": "yes"})

    def test_deleted_is_read_after_the_top_level_transforms(self) -> None:
        cast = _tombstones(_maintained(_with_transforms(TO_REF, TO_WITHDRAWN)))

        assert cast.is_tombstone({"work_id": 1, "withdrawn_on": "2024-01-01"})
        assert not cast.is_tombstone({"work_id": 1})

    def test_a_tombstone_names_the_key_of_each_root_it_removes(self) -> None:
        tombstone = _tombstones(_maintained()).cast({"id": "w1", "withdrawn": True})

        assert tombstone.vertices == {"Work": {"id": "w1"}}
        assert tombstone.edges == {}

    def test_a_tombstone_needs_only_the_identity(self) -> None:
        config = _with_transforms(TO_REF, TO_TITLE, TO_WITHDRAWN)
        # A missing transform input now fails the record's cast.
        config["ingestion_model"]["resources"][0]["fail_fast"] = True
        manifest = _maintained(config)
        doc = {"work_id": 7, "withdrawn_on": "x"}
        with pytest.raises(Exception, match="Missing required input keys"):
            _cast(manifest, doc)

        tombstone = _tombstones(manifest).cast(doc)

        assert tombstone.vertices == {"Work": {"id": "7"}}

    def test_a_tombstone_is_cast_through_its_roots_steps_and_what_they_read(
        self,
    ) -> None:
        manifest = _maintained(_with_transforms(TO_REF, TO_TITLE, TO_WITHDRAWN))
        model = manifest.require_ingestion_model()
        works = next(r for r in model.resources if r.name == "works")

        pruned = tombstone_resource(
            works,
            manifest.require_schema().core_schema.vertex_config,
            {t.name: t for t in model.transforms if t.name},
        )

        assert [step.model_dump(exclude_defaults=True) for step in pruned.pipeline] == [
            works.pipeline[0].model_dump(exclude_defaults=True),
            works.pipeline[3].model_dump(exclude_defaults=True),
        ]
        assert not pruned.infer_edges

    def test_a_tombstone_without_its_root_is_refused(self) -> None:
        with pytest.raises(TombstoneError, match="yields none of the roots"):
            _tombstones(_maintained()).cast({"withdrawn": True})

    def test_a_resource_without_a_deleted_field_has_no_tombstones(self) -> None:
        manifest = GraphManifest.from_config(_config())
        manifest.finish_init()

        assert (
            manifest.require_ingestion_model().fetch_resource("works").tombstones
            is None
        )


class TestTombstonesInABatch:
    def _cast(self, docs: list[dict[str, Any]], **params: Any):
        caster = DocumentCaster(_maintained().require_ingestion_model())
        return asyncio.run(
            caster.cast_batch(docs, "works", params=IngestionParams(**params))
        )

    def test_tombstones_leave_the_batch_and_name_their_roots(self) -> None:
        result = self._cast(
            [
                {"id": "w1", "title": "T", "files": [{"url": "u"}]},
                {"id": "w2", "withdrawn": True, "files": [{"url": "v"}]},
            ]
        )

        assert result.parts is not None
        assert [(p.root, p.doc, p.record) for p in result.parts] == [
            ("Work", {"id": "w1", "title": "T"}, 0)
        ]
        assert [(t.vertices, t.record) for t in result.tombstones] == [
            ({"Work": {"id": "w2"}}, 1)
        ]
        assert result.deleted == []

    def test_a_tombstone_without_a_root_is_a_document_failure(self) -> None:
        result = self._cast([{"id": "w1"}, {"withdrawn": True}], on_doc_error="skip")

        assert result.tombstones == []
        assert [f.doc_index for f in result.failures] == [1]

    def test_a_record_whose_deleted_field_cannot_be_read_fails_as_a_live_record(
        self,
    ) -> None:
        config = _with_transforms(TO_REF, TO_WITHDRAWN)
        config["ingestion_model"]["resources"][0]["fail_fast"] = True
        caster = DocumentCaster(_maintained(config).require_ingestion_model())

        result = asyncio.run(
            caster.cast_batch(
                [{"work_id": 1}], "works", params=IngestionParams(on_doc_error="skip")
            )
        )

        assert result.tombstones == []
        assert [f.doc_index for f in result.failures] == [0]


def _with_citations() -> dict[str, Any]:
    """The library with citation rows, each one Work-to-Work edge."""
    config = _config()
    config["schema"]["graph"]["edge_config"]["edges"].append(
        {"source": "Work", "target": "Work", "relation": "CITES"}
    )
    config["ingestion_model"]["resources"].append(
        {
            "name": "citations",
            "pipeline": [
                {"vertex": "Work", "from": {"id": "citing"}},
                {"vertex": "Work", "from": {"id": "cited"}},
            ],
        }
    )
    return config


def test_a_tombstone_of_an_edge_root_names_the_edge() -> None:
    manifest = GraphManifest.from_config(_with_citations())
    manifest.finish_init()
    spec = LiftSpec(aggregate={"citations": AggregateChoices(deleted="retracted")})
    lifted = apply_evolution(manifest, plan_lift(manifest, spec, aspects=["aggregate"]))
    lifted.finish_init()
    cast = lifted.require_ingestion_model().fetch_resource("citations").tombstones
    assert cast is not None

    tombstone = cast.cast({"citing": "a", "cited": "b", "retracted": True})

    assert tombstone.vertices == {}
    assert tombstone.edges == {
        ("Work", "Work", "CITES"): ({"id": "a"}, {"id": "b"}, {})
    }


class TestParts:
    """How one record's cast splits into parts."""

    def _split(self, entities: dict[Any, list]) -> list[PartWrite]:
        runtime = _maintained().require_ingestion_model().fetch_resource("works")
        assert runtime.part_split is not None
        return runtime.part_split.split(entities, None)

    def test_a_record_s_part_holds_its_root_group_members_and_member_edges(
        self,
    ) -> None:
        [part] = _cast_parts(
            _maintained(), {"id": "w1", "title": "T", "files": [{"url": "u"}]}
        )

        assert part.root == "Work"
        assert part.doc == {"id": "w1", "title": "T"}
        assert [d["url"] for d in part.members["Location"]] == ["u"]
        assert [row[0] for row in part.edges[LOCATED_AT]] == [{"id": "w1"}]
        assert part.references == {}

    def test_a_group_property_the_record_leaves_out_is_null(self) -> None:
        [part] = self._split({"Work": [{"id": "w1", "title": None}]})

        assert part.doc == {"id": "w1", "title": None}

    def test_a_field_outside_the_group_is_refused(self) -> None:
        with pytest.raises(PartError, match=r"sets \['year'\] of its 'Work' root"):
            self._split({"Work": [{"id": "w1", "title": "T", "year": 1}]})

    def test_properties_of_a_vertex_the_record_only_names_are_refused(self) -> None:
        entities = {
            "Work": [{"id": "w1", "title": "T"}, {"id": "w2", "note": "x"}],
        }

        with pytest.raises(PartError, match="names such a vertex by its key only"):
            self._split(entities)

    def test_two_roots_of_one_type_are_refused(self) -> None:
        entities = {"Work": [{"id": "w1", "title": "T"}, {"id": "w2", "title": "U"}]}

        with pytest.raises(RecordRootError, match="mapped_only"):
            self._split(entities)

    def test_an_edge_that_is_not_a_member_edge_is_refused(self) -> None:
        entities = {
            "Work": [{"id": "w1", "title": "T"}],
            ("Work", "Work", "CITES"): [({"id": "w1"}, {"id": "w2"}, {})],
        }

        with pytest.raises(PartError, match="not among its resource's member edges"):
            self._split(entities)

    def test_a_via_edge_from_another_root_is_refused(self) -> None:
        entities = {
            "Work": [{"id": "w1", "title": "T"}],
            LOCATED_AT: [({"id": "w9"}, {"id": "loc"}, {})],
        }

        with pytest.raises(PartError, match="neither end is its root"):
            self._split(entities)

    def test_a_member_without_its_root_is_refused(self) -> None:
        with pytest.raises(RecordRootError, match="defines no 'Work'"):
            self._split({"Location": [{"id": "loc", "url": "u"}]})

    def test_references_are_the_ends_of_the_part_s_edges(self) -> None:
        config = _config()
        config["schema"]["graph"]["edge_config"]["edges"].append(
            {"source": "Work", "target": "Work", "relation": "CITES"}
        )
        config["ingestion_model"]["resources"][0]["pipeline"].append(
            {
                "descend": {
                    "key": "refs",
                    "pipeline": [
                        {
                            "vertex": "Work",
                            "from": {"id": "id"},
                            "extraction_scope": "mapped_only",
                        }
                    ],
                }
            }
        )
        config["ingestion_model"]["resources"][0]["pipeline"].append(
            {
                "edge": {
                    "from": "Work",
                    "to": "Work",
                    "relation": "CITES",
                    "exclude_source": "refs",
                    "match_target": "refs",
                }
            }
        )
        # Inferred, LOCATED_AT would also join each cited work to the file.
        config["ingestion_model"]["resources"][0]["pipeline"].append(
            {
                "edge": {
                    "from": "Work",
                    "to": "Location",
                    "relation": "LOCATED_AT",
                    "exclude_source": "refs",
                }
            }
        )
        manifest = _maintained(config)
        doc = {
            "id": "w1",
            "title": "T",
            "files": [{"url": "u"}],
            "refs": [{"id": "w2"}, {"id": "w3"}],
        }

        [part] = _cast_parts(manifest, doc)

        assert part.doc == {"id": "w1", "title": "T"}
        assert sorted(d["id"] for d in part.references["Work"]) == ["w2", "w3"]
        # The member is keyed by the record's root, not by a cited work.
        assert [d["id"] for d in part.members["Location"]] == [_member_key("w1", "u")]


class TestVersionText:
    @pytest.mark.parametrize(
        "values",
        [
            [
                -1e20,
                -10,
                -1.25,
                -1.2,
                -1,
                -3e-9,
                0,
                3e-9,
                0.5,
                1,
                1.2,
                1.25,
                9,
                10,
                1e20,
            ],
            [dt.date(1999, 12, 31), dt.date(2000, 1, 1), dt.date(2024, 5, 1)],
            [
                dt.datetime(2024, 1, 1, 13, tzinfo=dt.timezone(dt.timedelta(hours=2))),
                dt.datetime(2024, 1, 1, 12, tzinfo=dt.UTC),
            ],
            ["a", "ab", "b"],
        ],
    )
    def test_text_order_is_value_order(self, values: list[Any]) -> None:
        texts = [version_text(v) for v in values]

        assert texts == sorted(texts)
        assert len(set(texts)) == len(texts)

    def test_equal_numbers_are_one_version(self) -> None:
        assert version_text(2.5) == version_text(Decimal("2.50"))
        assert version_text(3) == version_text(3.0)

    @pytest.mark.parametrize(
        "value", [True, float("nan"), dt.datetime(2024, 1, 1), [1]]
    )
    def test_a_value_that_cannot_order_versions_is_refused(self, value: Any) -> None:
        with pytest.raises(VersionError):
            version_text(value)

    def test_versions_of_two_kinds_are_refused(self) -> None:
        with pytest.raises(VersionError, match="different kinds"):
            version_older(version_text(1), version_text("1"), what="Work w1")


def _cast_parts(manifest: GraphManifest, doc: dict[str, Any]) -> list[PartWrite]:
    runtime = manifest.require_ingestion_model().fetch_resource("works")
    parts = runtime.cast_document(doc).parts
    assert parts is not None
    return parts
