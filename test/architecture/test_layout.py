"""Generated manifests are written in one order, whatever order built them."""

from __future__ import annotations

import copy
import random
from typing import Any

import yaml

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.hashing import manifest_hash
from graflo.architecture.evolution.layout import format_manifest, layout_payload


def _raw() -> dict[str, Any]:
    return {
        "schema": {
            "metadata": {"name": "layout-demo", "version": "1.0.0"},
            "graph": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "issuer",
                            "description": "A legal entity that issues securities.",
                            "semantics": {
                                "exact_match": [
                                    "https://ex.org/Issuer",
                                    "https://ex.org/A",
                                ],
                            },
                            "properties": [
                                {"name": "lei", "type": "STRING"},
                                {"name": "iid", "type": "STRING"},
                                {"name": "name", "type": "STRING"},
                            ],
                            "identity": ["iid"],
                        },
                        {
                            "name": "instrument",
                            "properties": [
                                {"name": "sid", "type": "STRING"},
                                {"name": "isin", "type": "STRING"},
                                {"name": "code", "type": "STRING"},
                            ],
                            # Composite identity: order is meaning.
                            "identity": ["sid", "code"],
                        },
                    ]
                },
                "edge_config": {
                    "edges": [
                        {
                            "source": "instrument",
                            "target": "issuer",
                            "relation": "issuedBy",
                        },
                        {"source": "issuer", "target": "issuer", "relation": "ownedBy"},
                    ]
                },
            },
        },
        "ingestion_model": {
            "resources": [
                # Declaration order is run order: kept as written.
                {"name": "links", "pipeline": [{"vertex": "instrument"}]},
                {"name": "issuers", "pipeline": [{"vertex": "issuer"}]},
                {"name": "instruments", "pipeline": [{"vertex": "instrument"}]},
            ]
        },
        "bindings": {
            "connectors": [
                {
                    "regex": "^links\\.csv$",
                    "sub_path": "data",
                    "resource_name": "links",
                },
                {
                    "regex": "^issuers\\.csv$",
                    "sub_path": "data",
                    "resource_name": "issuers",
                },
                {
                    "regex": "^instruments\\.csv$",
                    "sub_path": "data",
                    "resource_name": "instruments",
                },
            ]
        },
    }


def _shuffled(raw: dict[str, Any], seed: int) -> dict[str, Any]:
    """*raw* with every set-like list shuffled; ordered lists untouched."""
    rng = random.Random(seed)
    out = copy.deepcopy(raw)
    graph = out["schema"]["graph"]
    rng.shuffle(graph["vertex_config"]["vertices"])
    rng.shuffle(graph["edge_config"]["edges"])
    for vertex in graph["vertex_config"]["vertices"]:
        rng.shuffle(vertex["properties"])
        if "semantics" in vertex:
            rng.shuffle(vertex["semantics"]["exact_match"])
    rng.shuffle(out["bindings"]["connectors"])
    return out


def _manifest(raw: dict[str, Any]) -> GraphManifest:
    manifest = GraphManifest.from_config(copy.deepcopy(raw))
    manifest.finish_init()
    return manifest


def test_the_same_model_in_any_order_dumps_byte_identical() -> None:
    expected = _manifest(_raw()).to_yaml_str()
    for seed in range(5):
        assert _manifest(_shuffled(_raw(), seed)).to_yaml_str() == expected


def test_set_like_lists_are_sorted_by_name() -> None:
    dumped = yaml.safe_load(_manifest(_raw()).to_yaml_str())
    core = dumped["schema"]["core_schema"]
    assert [v["name"] for v in core["vertex_config"]["vertices"]] == [
        "instrument",
        "issuer",
    ]
    assert [(e["source"], e["relation"]) for e in core["edge_config"]["edges"]] == [
        ("instrument", "issuedBy"),
        ("issuer", "ownedBy"),
    ]
    issuer = core["vertex_config"]["vertices"][1]
    assert [p["name"] for p in issuer["properties"]] == ["iid", "lei", "name"]


def test_ordered_lists_keep_their_order() -> None:
    dumped = yaml.safe_load(_manifest(_raw()).to_yaml_str())
    instrument = dumped["schema"]["core_schema"]["vertex_config"]["vertices"][0]
    assert instrument["identity"] == ["sid", "code"]
    resources = dumped["ingestion_model"]["resources"]
    assert [r["name"] for r in resources] == ["links", "issuers", "instruments"]


def test_identifying_keys_come_first() -> None:
    dumped = yaml.safe_load(_manifest(_raw()).to_yaml_str())
    edge = dumped["schema"]["core_schema"]["edge_config"]["edges"][0]
    assert list(edge)[:3] == ["source", "target", "relation"]
    connector = dumped["bindings"]["connectors"][0]
    assert next(iter(connector)) == "resource_name"


def test_grounding_survives_the_layout() -> None:
    dumped = yaml.safe_load(_manifest(_shuffled(_raw(), 3)).to_yaml_str())
    issuer = dumped["schema"]["core_schema"]["vertex_config"]["vertices"][1]
    assert issuer["description"] == "A legal entity that issues securities."
    assert issuer["semantics"]["exact_match"] == [
        "https://ex.org/A",
        "https://ex.org/Issuer",
    ]


def test_layout_changes_no_content() -> None:
    manifest = _manifest(_shuffled(_raw(), 1))
    reloaded = _manifest(yaml.safe_load(manifest.to_yaml_str()))
    assert manifest_hash(reloaded) == manifest_hash(manifest)


def test_layout_payload_is_idempotent() -> None:
    manifest = _manifest(_raw())
    once = layout_payload(manifest, manifest.to_dict(skip_defaults=True))
    assert layout_payload(manifest, copy.deepcopy(once)) == once


def test_format_keeps_authored_keys_and_adds_nothing() -> None:
    raw = _raw()
    raw["schema"]["graph"]["edge_config"]["edges"][0]["directed"] = True
    formatted = format_manifest(raw)
    core = formatted["schema"]["core_schema"]
    issued_by = core["edge_config"]["edges"][0]
    assert issued_by["directed"] is True
    # finish_init derives indexes from identities; an authored file gains none.
    assert "db_profile" not in formatted["schema"]


def test_format_is_idempotent_and_order_free() -> None:
    once = format_manifest(_shuffled(_raw(), 2))
    assert format_manifest(copy.deepcopy(once)) == once
    assert yaml.safe_dump(format_manifest(_raw()), sort_keys=False) == yaml.safe_dump(
        once, sort_keys=False
    )


def test_a_model_built_by_ops_in_either_order_dumps_the_same() -> None:
    from graflo.architecture.evolution import AddVerticesOp, apply_evolution

    custodian = {"name": "custodian", "properties": ["id", "name"], "identity": ["id"]}
    broker = {"name": "broker", "properties": ["bid"], "identity": ["bid"]}
    base = _manifest(_raw())
    one = apply_evolution(
        base, [AddVerticesOp(vertices=[custodian]), AddVerticesOp(vertices=[broker])]
    )
    other = apply_evolution(
        base, [AddVerticesOp(vertices=[broker]), AddVerticesOp(vertices=[custodian])]
    )
    assert one.to_yaml_str() == other.to_yaml_str()


def test_format_adds_no_inferred_identity_or_filled_defaults() -> None:
    raw = {
        "schema": {
            "metadata": {"name": "bare"},
            "graph": {
                "vertex_config": {
                    "vertices": [{"name": "item", "properties": ["sku"]}]
                },
                "edge_config": {"edges": []},
            },
        }
    }
    vertex = format_manifest(raw)["schema"]["core_schema"]["vertex_config"]["vertices"][
        0
    ]
    assert vertex == {"name": "item", "properties": [{"name": "sku"}]}


def test_format_keeps_only_what_carries_content_in_few_validations(
    monkeypatch,
) -> None:
    """One field that must stay among many that may go costs a few passes, not one each."""
    from graflo.architecture.evolution import layout

    vertices = [{"name": f"v{i:02d}", "properties": ["key"]} for i in range(40)]
    # Its identity is inferred from property order, which the layout sorts.
    vertices.append({"name": "odd", "properties": ["zeta", "alpha"]})
    raw = {
        "schema": {
            "metadata": {"name": "many"},
            "graph": {
                "vertex_config": {"vertices": vertices},
                "edge_config": {"edges": []},
            },
        }
    }
    passes = 0
    canonical = layout.canonical_payload

    def counted(model: Any) -> Any:
        nonlocal passes
        passes += 1
        return canonical(model)

    monkeypatch.setattr(layout, "canonical_payload", counted)
    out = format_manifest(raw)["schema"]["core_schema"]["vertex_config"]["vertices"]
    by_name = {v["name"]: v for v in out}
    assert by_name["odd"]["identity"] == ["zeta", "alpha"]
    assert all("identity" not in v for name, v in by_name.items() if name != "odd")
    assert passes < 20, passes
    assert manifest_hash(
        GraphManifest.from_config(copy.deepcopy(raw))
    ) == manifest_hash(GraphManifest.from_config(format_manifest(raw)))
