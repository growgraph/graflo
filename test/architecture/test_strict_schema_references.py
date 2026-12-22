"""Under ``strict_references`` a pipeline writes only what the schema declares.

An edge is declared when the schema lists it, or lists a relation-less template
between its endpoints for relations read from the data. A step that writes any
other edge, or maps a property its vertex does not declare, is refused when the
manifest loads, and so is a ``relation_map`` value that no declared edge between
the step's possible endpoint types carries. A relation or pair only the data
names is no reference: a routed step skips it at cast with a warning, and the
writer writes only declared edges. Loose manifests (``strict_references=False``)
keep loading.
"""

from __future__ import annotations

import asyncio
import copy
import logging
from pathlib import Path

import pytest
from suthing import FileHandle

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.hq.document_caster import DocumentCaster
from graflo.hq.ingestion_parameters import IngestionParams

_EXAMPLE = (
    Path(__file__).resolve().parents[2]
    / "examples"
    / "07-vertex-router-type-map"
    / "manifest.yaml"
)


def _config() -> dict:
    return copy.deepcopy(FileHandle.load(_EXAMPLE))


def _load(config: dict, *, strict: bool) -> GraphManifest:
    manifest = GraphManifest.from_config(config)
    manifest.finish_init(strict_references=strict)
    return manifest


def _cast(manifest: GraphManifest, resource: str, rows: list[dict]) -> dict:
    caster = DocumentCaster(manifest.require_ingestion_model())
    result = asyncio.run(caster.cast_batch(rows, resource, params=IngestionParams()))
    return result.graph.edges


def _add_resource(config: dict, name: str, pipeline: list[dict]) -> dict:
    config["ingestion_model"]["resources"].append({"name": name, "pipeline": pipeline})
    return config


def _undeclared_relation() -> dict:
    return _add_resource(
        _config(),
        "pilots",
        [
            {"vertex": "person", "from": {"id": "person_id"}},
            {"vertex": "vehicle", "from": {"id": "vehicle_id"}},
            {"edge": {"from": "person", "to": "vehicle", "relation": "pilots"}},
        ],
    )


def _undeclared_property() -> dict:
    return _add_resource(
        _config(),
        "people",
        [{"vertex": "person", "from": {"id": "pid", "no_such_prop": "x"}}],
    )


class TestDeclared:
    def test_an_exact_edge_and_a_relation_less_template_declare(self) -> None:
        config = EdgeConfig(
            edges=[
                Edge(source="a", target="b", relation="r"),
                Edge(source="a", target="a"),
            ]
        )

        assert config.declared(("a", "b", "r")) is not None
        assert config.declared(("a", "a", "anything")) is not None
        assert config.declared(("a", "b", "other")) is None


class TestStaticEdges:
    def test_an_undeclared_relation_is_refused_at_load(self) -> None:
        with pytest.raises(ValueError, match="does not declare"):
            _load(_undeclared_relation(), strict=True)

    def test_a_loose_manifest_still_loads_it(self) -> None:
        _load(_undeclared_relation(), strict=False)


class TestPropertyMappings:
    def test_an_undeclared_from_target_is_refused_at_load(self) -> None:
        with pytest.raises(ValueError, match="no_such_prop"):
            _load(_undeclared_property(), strict=True)

    def test_a_loose_manifest_still_loads_it(self) -> None:
        _load(_undeclared_property(), strict=False)

    def test_a_router_from_target_is_checked_against_its_routed_types(self) -> None:
        config = _config()
        router = config["ingestion_model"]["resources"][1]["pipeline"][0]
        router["vertex_router"]["vertex_from_map"] = {
            "vehicle": {"id": "source_id", "wheels": "n_wheels"}
        }

        with pytest.raises(ValueError, match="wheels"):
            _load(config, strict=True)


class TestDynamicEdges:
    @staticmethod
    def _with_pilots() -> dict:
        config = _config()
        edge = config["ingestion_model"]["resources"][1]["pipeline"][2]["edge"]
        edge["relation_map"]["PILOTS"] = "pilots"
        return config

    _ROWS = [
        {
            "source_type": "Person",
            "source_id": "1",
            "relation": "OWNS",
            "target_type": "Vehicle",
            "target_id": "4",
        },
        {
            "source_type": "Person",
            "source_id": "1",
            "relation": "PILOTS",
            "target_type": "Vehicle",
            "target_id": "4",
        },
    ]

    def test_a_mapped_relation_no_edge_carries_is_refused_at_load(self) -> None:
        with pytest.raises(ValueError, match="pilots"):
            _load(self._with_pilots(), strict=True)

    def test_a_relation_less_template_declares_a_mapped_relation(self) -> None:
        config = self._with_pilots()
        config["schema"]["graph"]["edge_config"]["edges"].append(
            {"source": "vehicle", "target": "person"}
        )

        _load(config, strict=True)

    def test_a_pair_known_only_from_the_data_is_skipped_with_a_warning(
        self, caplog
    ) -> None:
        manifest = _load(_config(), strict=True)
        rows = [
            self._ROWS[0],
            {
                "source_type": "Vehicle",
                "source_id": "4",
                "relation": "OWNS",
                "target_type": "Person",
                "target_id": "1",
            },
        ]

        with caplog.at_level(logging.WARNING):
            edges = _cast(manifest, "relations", rows)

        assert ("person", "vehicle", "owns") in edges
        assert ("vehicle", "person", "owns") not in edges
        assert any("skipped" in r.getMessage() for r in caplog.records)

    def test_a_loose_manifest_still_casts_it(self) -> None:
        manifest = _load(self._with_pilots(), strict=False)

        edges = _cast(manifest, "relations", self._ROWS)

        assert ("person", "vehicle", "pilots") in edges


class TestRelationsReadFromTheData:
    def test_a_declared_template_casts_every_relation(self) -> None:
        config = _config()
        config["schema"]["graph"]["edge_config"]["edges"].append(
            {"source": "person", "target": "vehicle"}
        )
        _add_resource(
            config,
            "uses",
            [
                {"vertex": "person", "from": {"id": "person_id"}},
                {"vertex": "vehicle", "from": {"id": "vehicle_id"}},
                {"edge": {"from": "person", "to": "vehicle", "relation_field": "how"}},
            ],
        )
        manifest = _load(config, strict=True)

        edges = _cast(
            manifest, "uses", [{"person_id": "1", "vehicle_id": "4", "how": "rents"}]
        )

        assert ("person", "vehicle", "rents") in edges

    @staticmethod
    def _open(edge: dict) -> dict:
        """A ``person -> vehicle`` step whose relation comes from ``how``."""
        return _add_resource(
            _config(),
            "uses",
            [
                {"vertex": "person", "from": {"id": "person_id"}},
                {"vertex": "vehicle", "from": {"id": "vehicle_id"}},
                {"edge": {"from": "person", "to": "vehicle", **edge}},
            ],
        )

    def test_an_open_relation_names_nothing_and_loads(self) -> None:
        """Only what the manifest names is a reference; the writer drops the rest."""
        manifest = _load(self._open({"relation_field": "how"}), strict=True)
        edge_config = manifest.require_schema().core_schema.edge_config

        assert edge_config.declared(("person", "vehicle", "owns")) is not None
        assert edge_config.declared(("person", "vehicle", "rents")) is None

    def test_a_mapped_relation_on_fixed_endpoints_must_be_declared(self) -> None:
        config = self._open({"relation_field": "how", "relation_map": {"P": "pilots"}})

        with pytest.raises(ValueError, match="'pilots'"):
            _load(config, strict=True)

    def test_a_declared_mapped_relation_on_fixed_endpoints_loads(self) -> None:
        _load(
            self._open({"relation_field": "how", "relation_map": {"O": "owns"}}),
            strict=True,
        )
