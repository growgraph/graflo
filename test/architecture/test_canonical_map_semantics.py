"""Relation semantics on a canonical map: validation, composition, trimming, lowering."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import (
    CanonicalMap,
    MergeCanonicalConflictError,
    canonical_map_to_ops,
    compose_canonical_maps,
    dangling_entries,
    trim_canonical_map,
)
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.document import Schema
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.metadata import GraphMetadata
from graflo.architecture.schema.vertex import (
    Property,
    PropertyType,
    Vertex,
    VertexConfig,
)


def _manifest(name: str, edges: list[Edge]) -> GraphManifest:
    vertices = [
        Vertex(
            name=v,
            properties=[Property(name="id", type=PropertyType.STRING)],
            identity=["id"],
        )
        for v in ("Person", "Company")
    ]
    schema = Schema(
        metadata=GraphMetadata(name=name, version="1.0.0"),
        core_schema=CoreSchema(
            vertex_config=VertexConfig(vertices=vertices, force_types={}),
            edge_config=EdgeConfig(edges=edges),
        ),
    )
    m = GraphManifest.from_config({"schema": schema.to_dict(skip_defaults=False)})
    m.finish_init()
    return m


def _people() -> GraphManifest:
    return _manifest(
        "people",
        [
            Edge(source="Person", target="Company", relation="works_at"),
            Edge(source="Person", target="Person", relation="knows"),
        ],
    )


class TestModel:
    def test_semantics_round_trip(self) -> None:
        cm = CanonicalMap(
            relations={"works_at": "employed_by"},
            inverses={"employed_by": "employs"},
            symmetric=["knows"],
        )
        again = CanonicalMap.model_validate(cm.to_dict(skip_defaults=True))
        assert again == cm
        assert again.semantic_relations == {"employed_by", "employs", "knows"}

    def test_defaults_are_left_out_of_the_document(self) -> None:
        assert "inverses" not in CanonicalMap().to_dict(skip_defaults=True)
        assert "symmetric" not in CanonicalMap().to_dict(skip_defaults=True)

    def test_a_symmetric_relation_cannot_also_be_paired(self) -> None:
        with pytest.raises(ValidationError, match="at most one inverse"):
            CanonicalMap(inverses={"knows": "known_by"}, symmetric=["knows"])

    def test_semantics_on_a_name_renamed_away_is_refused(self) -> None:
        with pytest.raises(ValidationError, match="renamed away"):
            CanonicalMap(
                relations={"works_at": "employed_by"},
                inverses={"works_at": "employs"},
            )


class TestCompose:
    def test_semantics_union(self) -> None:
        out = compose_canonical_maps(
            CanonicalMap(inverses={"employed_by": "employs"}),
            CanonicalMap(symmetric=["knows"], inverses={"employs": "employed_by"}),
        )
        assert out.inverses == {"employed_by": "employs"}
        assert out.symmetric == ["knows"]

    def test_two_inverses_for_one_relation_clash(self) -> None:
        with pytest.raises(MergeCanonicalConflictError) as info:
            compose_canonical_maps(
                CanonicalMap(inverses={"employed_by": "employs"}),
                CanonicalMap(inverses={"employed_by": "hires"}),
            )
        assert info.value.check == "canonical-clash"

    def test_semantics_renamed_away_by_the_other_map(self) -> None:
        with pytest.raises(MergeCanonicalConflictError) as info:
            compose_canonical_maps(
                CanonicalMap(symmetric=["knows"]),
                CanonicalMap(relations={"knows": "acquainted_with"}),
            )
        assert info.value.check == "canonical-retarget"


class TestDanglingAndTrim:
    def test_the_inverse_table_is_read_in_normal_form(self) -> None:
        cm = CanonicalMap(
            inverses={"works_at": "employs", "employs": "works_at"},
            symmetric=["knows", "colleague", "knows"],
        )
        assert cm.inverses == {"employs": "works_at"}
        assert cm.symmetric == ["colleague", "knows"]

    def test_semantics_are_read_in_canonical_names(self) -> None:
        cm = CanonicalMap(
            relations={"works_at": "employed_by"},
            inverses={"employed_by": "employs"},
            symmetric=["knows"],
        )
        assert dangling_entries(cm, _people()) == ()

    def test_a_pair_needs_one_relation_present(self) -> None:
        cm = CanonicalMap(inverses={"owns": "owned_by"}, symmetric=["married_to"])
        entries = dangling_entries(cm, _people())
        assert [(e.kind, e.source, e.target) for e in entries] == [
            ("inverse", "owned_by", "owns"),
            ("symmetric", "married_to", None),
        ]

    def test_trim_drops_dangling_semantics_only(self) -> None:
        cm = CanonicalMap(
            inverses={"works_at": "employs", "owns": "owned_by"},
            symmetric=["knows", "married_to"],
        )
        trimmed, dropped = trim_canonical_map(cm, _people())
        assert trimmed.inverses == {"employs": "works_at"}
        assert trimmed.symmetric == ["knows"]
        assert {e.source for e in dropped} == {"owned_by", "married_to"}

    def test_a_template_edge_leaves_nothing_dangling(self) -> None:
        m = _manifest("t", [Edge(source="Person", target="Company")])
        cm = CanonicalMap(inverses={"owns": "owned_by"})
        assert dangling_entries(cm, m) == ()


class TestLowering:
    def test_names_only_map_still_lowers(self) -> None:
        ops = canonical_map_to_ops(CanonicalMap(relations={"works_at": "employed_by"}))
        assert [op.op for op in ops] == ["canonicalize"]

    def test_a_map_with_semantics_is_refused(self) -> None:
        with pytest.raises(OpRefusal) as info:
            canonical_map_to_ops(CanonicalMap(symmetric=["knows"]))
        assert info.value.check == "invalid-op"
