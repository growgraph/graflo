"""The aggregate contract at load: what a maintained manifest declares, and what it refuses.

A maintained manifest (``maintained: true``) gives every resource an
``aggregate`` block, and its schema marks members, derived types and roots a
container writer defines. A plain manifest carries none of these.
"""

from __future__ import annotations

import copy
from collections.abc import Callable
from typing import Any

import pytest

from graflo.architecture.contract.ingestion.aggregate import alternative_writers
from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution import apply_evolution, invert_ops
from graflo.architecture.evolution.autogenerate import diff_manifests
from graflo.architecture.evolution.canonicalize import canonical_payload
from graflo.architecture.evolution.ops import (
    RenameVertexPropertiesOp,
    RenameVerticesOp,
    SetResourceAggregatesOp,
)

LOCATED_AT = {"source": "Work", "target": "Location", "relation": "LOCATED_AT"}
AUTHORED = {"source": "Author", "target": "Work", "relation": "AUTHORED"}
ABOUT = {"source": "Work", "target": "Concept", "relation": "ABOUT"}


def _vertex(name: str, *props: str, **extra: Any) -> dict[str, Any]:
    properties = [{"name": prop, "type": "STRING"} for prop in props]
    return {"name": name, "properties": properties, **extra}


def _works_pipeline() -> list[dict[str, Any]]:
    return [
        {
            "vertex": "Work",
            "from": {"id": "id", "title": "title", "year": "year"},
            "extraction_scope": "mapped_only",
        },
        {
            "descend": {
                "key": "files",
                "pipeline": [{"vertex": "Location", "from": {"url": "url"}}],
            }
        },
        {"edge": {"from": "Work", "to": "Location", "relation": "LOCATED_AT"}},
        {
            "descend": {
                "key": "authors",
                "pipeline": [{"vertex": "Author", "from": {"aid": "aid"}}],
            }
        },
        {"edge": {"from": "Author", "to": "Work", "relation": "AUTHORED"}},
    ]


def _config() -> dict[str, Any]:
    """Works and their metrics, two writers of Work with disjoint groups."""
    return {
        "maintained": True,
        "schema": {
            "metadata": {"name": "works", "version": "1.0.0"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        _vertex(
                            "Work",
                            "id",
                            "title",
                            "year",
                            "cited_by_count",
                            identity=["id"],
                        ),
                        _vertex(
                            "Location",
                            "url",
                            hash_identity_properties=["url"],
                            member_of={"type": "Work", "via": dict(LOCATED_AT)},
                        ),
                        _vertex("Author", "aid", identity=["aid"]),
                        _vertex("Concept", "cid", identity=["cid"], derived=True),
                        _vertex(
                            "SourceRecord",
                            "source_record_id",
                            "text",
                            identity=["source_record_id"],
                        ),
                    ]
                },
                "edge_config": {
                    "edges": [
                        dict(LOCATED_AT),
                        dict(AUTHORED),
                        {**ABOUT, "derived": True},
                    ]
                },
            },
        },
        "ingestion_model": {
            "resources": [
                {
                    "name": "works",
                    "infer_edges": False,
                    "pipeline": _works_pipeline(),
                    "aggregate": {
                        "defines": [{"type": "Work", "properties": ["title", "year"]}],
                        "edges": [dict(LOCATED_AT), dict(AUTHORED)],
                        "deleted": "withdrawn",
                        "version": "updated_at",
                    },
                },
                {
                    "name": "metrics",
                    "infer_edges": False,
                    "pipeline": [
                        {
                            "vertex": "Work",
                            "from": {"id": "id", "cited_by_count": "cited_by_count"},
                            "extraction_scope": "mapped_only",
                        }
                    ],
                    "aggregate": {
                        "defines": [{"type": "Work", "properties": ["cited_by_count"]}],
                    },
                },
            ],
            "container_writers": [
                {
                    "name": "landing",
                    "aggregate": {
                        "defines": [{"type": "SourceRecord", "properties": ["text"]}]
                    },
                }
            ],
        },
    }


def _vertex_entry(config: dict[str, Any], name: str) -> dict[str, Any]:
    vertices = config["schema"]["core_schema"]["vertex_config"]["vertices"]
    return next(v for v in vertices if v["name"] == name)


def _resource(config: dict[str, Any], name: str) -> dict[str, Any]:
    resources = config["ingestion_model"]["resources"]
    return next(r for r in resources if r["name"] == name)


def _refusal(config: dict[str, Any]) -> str:
    """The message a load of *config* refuses with, through finish_init and validate."""
    messages = []
    for check in ("finish_init", "validate"):
        with pytest.raises(ValueError) as raised:
            manifest = GraphManifest.from_config(copy.deepcopy(config))
            getattr(manifest, check)()
        messages.append(str(raised.value))
    assert messages[0] == messages[1]
    return messages[0]


def test_a_maintained_manifest_with_two_writers_of_one_root_loads() -> None:
    manifest = GraphManifest.from_config(_config())
    manifest.finish_init()
    manifest.validate()
    assert manifest.maintained
    works = manifest.require_ingestion_model().resources[0].aggregate
    assert works is not None and works.root_types == ["Work"]
    assert works.vertex_roots[0].properties == ["title", "year"]


def test_maintained_enters_the_canonical_form_only_when_true() -> None:
    config = _config()
    assert canonical_payload(GraphManifest.from_config(config))["maintained"] is True
    plain = {"schema": _plain_schema(copy.deepcopy(config["schema"]))}
    assert "maintained" not in canonical_payload(GraphManifest.from_config(plain))


def _plain_schema(schema: dict[str, Any]) -> dict[str, Any]:
    for vertex in schema["core_schema"]["vertex_config"]["vertices"]:
        for mark in ("member_of", "derived"):
            vertex.pop(mark, None)
    for edge in schema["core_schema"]["edge_config"]["edges"]:
        edge.pop("derived", None)
    return schema


def _plain(config: dict[str, Any]) -> None:
    config["maintained"] = False


def _no_marks(config: dict[str, Any]) -> None:
    _plain(config)
    _plain_schema(config["schema"])


def _drop_block(config: dict[str, Any]) -> None:
    del _resource(config, "metrics")["aggregate"]


@pytest.mark.parametrize(
    ("edit", "expected"),
    [
        pytest.param(
            _no_marks,
            "works: an aggregate block needs a maintained manifest",
            id="plain-with-block",
        ),
        pytest.param(
            _plain,
            "member_of and derived need a maintained manifest",
            id="plain-with-marks",
        ),
        pytest.param(
            _drop_block,
            "metrics: a maintained manifest needs an aggregate block",
            id="maintained-without-block",
        ),
        pytest.param(
            _plain,
            "landing: a container writer needs a maintained manifest",
            id="plain-with-container-writer",
        ),
    ],
)
def test_the_manifest_kind_decides_which_declarations_it_may_carry(
    edit: Callable[[dict[str, Any]], None], expected: str
) -> None:
    config = _config()
    edit(config)
    assert expected in _refusal(config)


def _mark(name: str, **marks: Any) -> Callable[[dict[str, Any]], None]:
    def edit(config: dict[str, Any]) -> None:
        _vertex_entry(config, name).update(marks)

    return edit


def _member_of(**member_of: Any) -> Callable[[dict[str, Any]], None]:
    def edit(config: dict[str, Any]) -> None:
        _vertex_entry(config, "Location")["member_of"].update(member_of)

    return edit


def _nested_member(config: dict[str, Any]) -> None:
    vertices = config["schema"]["core_schema"]["vertex_config"]["vertices"]
    vertices.append(
        _vertex(
            "Checksum",
            "sha",
            hash_identity_properties=["sha"],
            member_of={
                "type": "Location",
                "via": {"source": "Location", "target": "Checksum"},
            },
        )
    )
    config["schema"]["core_schema"]["edge_config"]["edges"].append(
        {"source": "Location", "target": "Checksum"}
    )


def _derived_edge_to_member(config: dict[str, Any]) -> None:
    config["schema"]["core_schema"]["edge_config"]["edges"].append(
        {"source": "Concept", "target": "Location", "derived": True}
    )


@pytest.mark.parametrize(
    ("edit", "expected"),
    [
        pytest.param(
            _member_of(type="Shelf"),
            "'Location' is a member of 'Shelf', which the schema does not declare",
            id="undeclared-root",
        ),
        pytest.param(
            _member_of(via=dict(AUTHORED)),
            "'Location' is a member of 'Work' via edge ('Author', 'Work', 'AUTHORED'), "
            "which does not join 'Location' to 'Work'",
            id="via-elsewhere",
        ),
        pytest.param(
            _nested_member,
            "'Checksum' is a member of 'Location', which is itself a member of 'Work'",
            id="nested",
        ),
        pytest.param(
            _mark("Location", hash_identity_properties=[], assigned=True),
            "an assigned identity has none",
            id="assigned-member",
        ),
        pytest.param(
            _mark("Location", hash_identity_properties=[], identity=["url"]),
            "'Location' is a member, keyed by a digest of its root's key and its "
            "own identity fields; declare its identity as hash over ['url']",
            id="natural-member",
        ),
        pytest.param(
            _mark(
                "SourceRecord",
                identity=[],
                hash_identity_properties=["source_record_id"],
            ),
            "landing: defines 'SourceRecord', whose identity is hash",
            id="minted-container-root",
        ),
        pytest.param(
            _derived_edge_to_member,
            "derived edge ('Concept', 'Location', None) touches 'Location'",
            id="derived-edge-to-member",
        ),
    ],
)
def test_the_schema_refuses_marks_that_contradict_it(
    edit: Callable[[dict[str, Any]], None], expected: str
) -> None:
    config = _config()
    edit(config)
    assert expected in _refusal(config)


def test_a_type_has_one_aggregate_role() -> None:
    config = _config()
    _vertex_entry(config, "Location")["derived"] = True
    assert "member_of and derived are mutually exclusive" in _refusal(config)


def _aggregate(resource: str, **fields: Any) -> Callable[[dict[str, Any]], None]:
    def edit(config: dict[str, Any]) -> None:
        _resource(config, resource)["aggregate"].update(fields)

    return edit


def _defines(
    *roots: str, group: list[str] | None = None
) -> Callable[[dict[str, Any]], None]:
    """Metrics defines Work with *group* (its own by default), then *roots* with none."""
    parts = [{"type": "Work", "properties": group or ["cited_by_count"]}]
    return _aggregate(
        "metrics", defines=parts + [{"type": root, "properties": []} for root in roots]
    )


def _location_defined_by_metrics(config: dict[str, Any]) -> None:
    metrics = _resource(config, "metrics")
    metrics["pipeline"] = metrics["pipeline"] + [
        {"vertex": "Location", "from": {"url": "url"}}
    ]


def _authored_elsewhere(config: dict[str, Any]) -> None:
    metrics = _resource(config, "metrics")
    metrics["pipeline"] = metrics["pipeline"] + [
        {"vertex": "Author", "from": {"aid": "aid"}},
        {"edge": {"from": "Author", "to": "Work", "relation": "AUTHORED"}},
    ]
    metrics["aggregate"]["edges"] = [dict(AUTHORED)]


@pytest.mark.parametrize(
    ("edit", "expected"),
    [
        pytest.param(
            _defines("Location"),
            "metrics: defines 'Location', a member of 'Work'",
            id="defines-member",
        ),
        pytest.param(
            _defines("Concept"),
            "metrics: defines 'Concept', which is derived",
            id="defines-derived",
        ),
        pytest.param(
            _defines("Author"),
            "metrics: defines 'Author', which it does not produce",
            id="defines-unproduced",
        ),
        pytest.param(
            _defines(group=["pages"]),
            "property group of 'Work' names 'pages', which the type does not declare",
            id="undeclared-property",
        ),
        pytest.param(
            _defines(group=["id", "cited_by_count"]),
            "names 'id', an identity property, which belongs to every group",
            id="identity-in-group",
        ),
        pytest.param(
            _defines(group=["title", "cited_by_count"]),
            "property Work.title is written by ['works', 'metrics']",
            id="groups-overlap",
        ),
    ],
)
def test_roots_and_property_groups_have_one_origin(
    edit: Callable[[dict[str, Any]], None], expected: str
) -> None:
    config = _config()
    edit(config)
    assert expected in _refusal(config)


def _edges(*edges: dict[str, Any]) -> Callable[[dict[str, Any]], None]:
    return _aggregate("works", edges=[dict(e) for e in edges])


@pytest.mark.parametrize(
    ("edit", "expected"),
    [
        pytest.param(
            _authored_elsewhere,
            "edge ('Author', 'Work', 'AUTHORED') is written by ['works', 'metrics']",
            id="edge-twice",
        ),
        pytest.param(
            _edges(LOCATED_AT, AUTHORED, ABOUT),
            "works: states edge ('Work', 'Concept', 'ABOUT'), which is derived",
            id="derived-edge",
        ),
        pytest.param(
            _edges(LOCATED_AT, AUTHORED, {"source": "Work", "target": "Author"}),
            "works: states edge ('Work', 'Author', None), which the schema does not "
            "declare",
            id="undeclared-edge",
        ),
        pytest.param(
            _edges(LOCATED_AT, {**AUTHORED, "owner_property": "aid"}),
            "edge ('Author', 'Work', 'AUTHORED') belongs to the 'Work' at its target; "
            "it takes no owner_property",
            id="owner-property-on-owned-edge",
        ),
        pytest.param(
            _edges(LOCATED_AT),
            "works: writes 'Author' as a reference, which none of its edges touches",
            id="dangling-reference",
        ),
        pytest.param(
            _edges(LOCATED_AT),
            "works: writes edge ('Author', 'Work', 'AUTHORED'), which is neither among "
            "its edges nor derived",
            id="edge-outside-block",
        ),
        pytest.param(
            _edges(AUTHORED),
            "member 'Location' of 'Work': no writer states its via edge",
            id="member-without-via",
        ),
        pytest.param(
            _location_defined_by_metrics,
            "metrics: writes 'Location', a member of 'Work' whose via edge it does "
            "not state",
            id="member-written-elsewhere",
        ),
    ],
)
def test_edges_and_members_belong_to_one_aggregate(
    edit: Callable[[dict[str, Any]], None], expected: str
) -> None:
    config = _config()
    edit(config)
    assert expected in _refusal(config)


def test_an_edge_from_outside_cannot_reach_a_member() -> None:
    config = _config()
    config["schema"]["core_schema"]["edge_config"]["edges"].append(
        {"source": "Author", "target": "Location", "relation": "UPLOADED"}
    )
    metrics = _resource(config, "metrics")
    metrics["pipeline"] = metrics["pipeline"] + [
        {"vertex": "Author", "from": {"aid": "aid"}},
        {"vertex": "Location", "from": {"url": "url"}},
        {"edge": {"from": "Author", "to": "Location", "relation": "UPLOADED"}},
    ]
    metrics["aggregate"]["edges"] = [
        {"source": "Author", "target": "Location", "relation": "UPLOADED"}
    ]
    assert (
        "edge ('Author', 'Location', 'UPLOADED') touches 'Location', a member of "
        "'Work', from outside its aggregate: 'metrics' states it"
    ) in _refusal(config)


def test_a_resource_cannot_join_a_member_to_two_of_its_roots() -> None:
    """Location is read off the pipeline, which does not say whose member it is."""
    config = _config()
    uploaded = {"source": "Author", "target": "Location", "relation": "UPLOADED"}
    config["schema"]["core_schema"]["edge_config"]["edges"].append(dict(uploaded))
    _vertex_entry(config, "Author")["properties"].append(
        {"name": "name", "type": "STRING"}
    )
    works = _resource(config, "works")
    works["pipeline"][3]["descend"]["pipeline"][0]["from"]["name"] = "name"
    works["pipeline"].append(
        {"edge": {"from": "Author", "to": "Location", "relation": "UPLOADED"}}
    )
    works["aggregate"]["defines"].append({"type": "Author", "properties": ["name"]})
    works["aggregate"]["edges"].append(dict(uploaded))
    assert (
        "works: writes 'Location', a hash type, which several edges join to its roots"
    ) in _refusal(config)


def _two_rooted() -> dict[str, Any]:
    """A container writer defines SourceRecord and Batch; Assertion is SourceRecord's."""
    config = _config()
    core = config["schema"]["core_schema"]
    core["vertex_config"]["vertices"] = [
        _vertex("SourceRecord", "source_record_id", identity=["source_record_id"]),
        _vertex("Batch", "bid", identity=["bid"]),
        _vertex(
            "Assertion",
            "claim",
            hash_identity_properties=["claim"],
            member_of={"type": "SourceRecord", "via": dict(CLAIMED_IN)},
        ),
    ]
    core["edge_config"]["edges"] = [dict(CLAIMED_IN), dict(LOADED_BY)]
    config["ingestion_model"] = {
        "container_writers": [
            {
                "name": "landing",
                "aggregate": {
                    "defines": [
                        {"type": "SourceRecord", "properties": []},
                        {"type": "Batch", "properties": []},
                    ],
                    "edges": [dict(CLAIMED_IN), dict(LOADED_BY)],
                },
            }
        ]
    }
    return config


@pytest.mark.parametrize("member_end", ["source", "target"])
def test_an_edge_between_a_member_and_another_root_goes_with_the_member(
    member_end: str,
) -> None:
    config = _two_rooted()
    loaded = dict(LOADED_BY)
    if member_end == "target":
        loaded |= {"source": "Batch", "target": "Assertion"}
    config["schema"]["core_schema"]["edge_config"]["edges"][1] = dict(loaded)
    _landing(config)["edges"][1] = dict(loaded)
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()

    (writer,) = manifest.require_ingestion_model().container_writers
    assert writer.aggregate.owner_side(
        writer.aggregate.edges[1], {"Assertion": "SourceRecord"}
    ) == ("SourceRecord", member_end)


def test_an_edge_between_members_of_two_roots_is_refused() -> None:
    config = _two_rooted()
    core = config["schema"]["core_schema"]
    line = {"source": "Line", "target": "Batch", "relation": "LINE_OF"}
    cites = {"source": "Assertion", "target": "Line", "relation": "CITES"}
    core["vertex_config"]["vertices"].append(
        _vertex(
            "Line",
            "text",
            hash_identity_properties=["text"],
            member_of={"type": "Batch", "via": dict(line)},
        )
    )
    core["edge_config"]["edges"] += [dict(line), dict(cites)]
    _landing(config)["edges"] += [dict(line), dict(cites)]
    assert (
        "edge ('Assertion', 'Line', 'CITES') touches 'Line', a member of 'Batch', "
        "from outside its aggregate: 'landing' places it in the part of "
        "'SourceRecord'"
    ) in _refusal(config)


CLAIMED_IN = {"source": "Assertion", "target": "SourceRecord", "relation": "FROM"}
LOADED_BY = {"source": "Assertion", "target": "Batch", "relation": "LOADED_BY"}


def _landing(config: dict[str, Any]) -> dict[str, Any]:
    (writer,) = config["ingestion_model"]["container_writers"]
    return writer["aggregate"]


def test_a_container_writer_and_a_resource_define_one_root() -> None:
    config = _config()
    _landing(config)["defines"].append({"type": "Work", "properties": []})
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()
    manifest.validate()


def test_the_writers_are_the_resources_then_the_container_writers() -> None:
    manifest = GraphManifest.from_config(_config())
    model = manifest.require_ingestion_model()
    assert list(model.writers()) == [
        *(r.name for r in model.resources),
        *(w.name for w in model.container_writers),
    ]


def test_a_resource_cannot_state_an_edge_a_container_writer_states() -> None:
    config = _config()
    cited = {"source": "Author", "target": "SourceRecord", "relation": "CITED_IN"}
    config["schema"]["core_schema"]["edge_config"]["edges"].append(dict(cited))
    works = _resource(config, "works")
    works["pipeline"] += [
        {"vertex": "SourceRecord", "from": {"source_record_id": "rid"}},
        {"edge": {"from": "Author", "to": "SourceRecord", "relation": "CITED_IN"}},
    ]
    works["aggregate"]["edges"].append(dict(cited))
    _landing(config)["edges"] = [dict(cited)]
    assert (
        "edge ('Author', 'SourceRecord', 'CITED_IN') is written by ['works', 'landing']"
    ) in _refusal(config)


def test_a_container_writer_and_a_resource_cannot_share_a_property() -> None:
    config = _config()
    _landing(config)["defines"].append({"type": "Work", "properties": ["year"]})
    assert "property Work.year is written by ['works', 'landing']" in (_refusal(config))


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        pytest.param({"deleted": "gone"}, "takes no deleted", id="deleted"),
        pytest.param({"version": "at"}, "takes no version", id="version"),
        pytest.param(
            {"edges": [{**AUTHORED, "owner_property": "aid"}]},
            "takes no owner_property",
            id="owner-property",
        ),
        pytest.param(
            {"defines": [{"edge": dict(AUTHORED)}]},
            "takes no edge root",
            id="edge-root",
        ),
    ],
)
def test_a_container_writer_reads_no_records(
    fields: dict[str, Any], expected: str
) -> None:
    config = _config()
    _landing(config).update(fields)
    assert expected in _refusal(config)


def test_a_container_writer_and_a_resource_have_distinct_names() -> None:
    config = _config()
    config["ingestion_model"]["container_writers"][0]["name"] = "works"
    assert "works names both a resource and a container writer" in _refusal(config)


def test_a_maintained_manifest_written_by_a_container_writer_needs_no_resource() -> (
    None
):
    config = _config()
    via = {
        "source": "Assertion",
        "target": "SourceRecord",
        "relation": "wasDerivedFrom",
    }
    config["ingestion_model"] = {
        "container_writers": [
            {
                "name": "landing",
                "aggregate": {
                    "defines": [{"type": "SourceRecord", "properties": []}],
                    "edges": [dict(via)],
                },
            }
        ]
    }
    config["schema"]["core_schema"]["vertex_config"]["vertices"] = [
        _vertex("SourceRecord", "source_record_id", identity=["source_record_id"]),
        _vertex(
            "Assertion",
            "text",
            hash_identity_properties=["text"],
            member_of={"type": "SourceRecord", "via": dict(via)},
        ),
    ]
    config["schema"]["core_schema"]["edge_config"]["edges"] = [dict(via)]
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()
    manifest.validate()


def test_renames_reach_the_aggregate_declarations() -> None:
    manifest = GraphManifest.from_config(_config())
    renamed = apply_evolution(
        manifest,
        [
            RenameVertexPropertiesOp(renames={"Work": {"title": "name"}}),
            RenameVerticesOp(renames={"Work": "Paper", "Location": "File"}),
        ],
    )
    works = renamed.require_ingestion_model().resources[0].aggregate
    assert works is not None
    assert [(r.type, r.properties) for r in works.defines] == [
        ("Paper", ["name", "year"])
    ]
    assert {(e.source, e.target) for e in works.edges} == {
        ("Paper", "File"),
        ("Author", "Paper"),
    }
    member_of = renamed.require_schema().core_schema.vertex_config["File"].member_of
    assert member_of is not None
    assert (member_of.type, member_of.via.source, member_of.via.target) == (
        "Paper",
        "Paper",
        "File",
    )


def _minted_root(config: dict[str, Any]) -> None:
    del _vertex_entry(config, "Location")["member_of"]
    _resource(config, "works")["aggregate"]["defines"].append(
        {"type": "Location", "properties": []}
    )


def _relation_from_data(config: dict[str, Any]) -> None:
    _resource(config, "works")["pipeline"][4] = {
        "edge": {"from": "Author", "to": "Work", "relation_field": "role"}
    }


def _edge_root(edge: dict[str, Any]) -> Callable[..., None]:
    def edit(config: dict[str, Any]) -> None:
        _resource(config, "metrics")["aggregate"]["defines"].append(
            {"edge": dict(edge)}
        )

    return edit


VENUE_EDGE = {"source": "Venue", "target": "Editor", "relation": "EDITED_BY"}


def _venue_edge(**entry: Any) -> Callable[[dict[str, Any]], None]:
    """Works state Venue→Editor, an edge between two references."""

    def edit(config: dict[str, Any]) -> None:
        core = config["schema"]["core_schema"]
        core["vertex_config"]["vertices"] += [
            _vertex("Venue", "vid", identity=["vid"]),
            _vertex("Editor", "eid", identity=["eid"]),
        ]
        core["edge_config"]["edges"].append(
            {
                **VENUE_EDGE,
                "properties": [{"name": "work_id", "type": "STRING"}],
                "identities": [["work_id"]],
            }
        )
        works = _resource(config, "works")
        works["pipeline"] += [
            {"vertex": "Venue", "from": {"vid": "vid"}},
            {"vertex": "Editor", "from": {"eid": "eid"}},
            {"edge": {"from": "Venue", "to": "Editor", "relation": "EDITED_BY"}},
        ]
        works["aggregate"]["edges"].append({**VENUE_EDGE, **entry})

    return edit


def _two_roots(edit: Callable[[dict[str, Any]], None]) -> Callable[..., None]:
    def both(config: dict[str, Any]) -> None:
        edit(config)
        _vertex_entry(config, "Author")["properties"].append(
            {"name": "name", "type": "STRING"}
        )
        works = _resource(config, "works")
        works["pipeline"][3]["descend"]["pipeline"][0]["from"]["name"] = "name"
        works["aggregate"]["defines"].append({"type": "Author", "properties": ["name"]})

    return both


def _derived_via(config: dict[str, Any]) -> None:
    edges = config["schema"]["core_schema"]["edge_config"]["edges"]
    edges[0]["derived"] = True


def _via_without_root(config: dict[str, Any]) -> None:
    metrics = _resource(config, "metrics")
    metrics["pipeline"] += [
        {"descend": {"key": "files", "pipeline": [{"vertex": "Location"}]}},
        {"edge": {"from": "Work", "to": "Location", "relation": "LOCATED_AT"}},
    ]
    metrics["aggregate"] = {"defines": [], "edges": [dict(LOCATED_AT)]}
    _resource(config, "works")["aggregate"]["edges"] = [dict(AUTHORED)]


def _sync_block(config: dict[str, Any]) -> None:
    _resource(config, "works")["sync"] = {"owns": ["Work"]}


MENTIONS = {"source": "Work", "target": "Concept", "relation": "MENTIONS"}


def test_a_writer_states_an_edge_at_a_derived_type() -> None:
    config = _config()
    config["schema"]["core_schema"]["edge_config"]["edges"].append(dict(MENTIONS))
    works = _resource(config, "works")
    works["pipeline"].append(
        {"edge": {"from": "Work", "to": "Concept", "relation": "MENTIONS"}}
    )
    works["aggregate"]["edges"].append(dict(MENTIONS))

    manifest = GraphManifest.from_config(config)
    manifest.finish_init()

    assert manifest.maintained


@pytest.mark.parametrize(
    ("edit", "expected"),
    [
        pytest.param(
            _minted_root,
            "works: defines 'Location', whose identity is hash; a root's key is one "
            "its records carry",
            id="minted-root",
        ),
        pytest.param(
            _relation_from_data,
            "works: states edge ('Author', 'Work', 'AUTHORED'), whose relation a "
            "step reads from the data",
            id="relation-from-data",
        ),
        pytest.param(
            _edge_root(ABOUT),
            "metrics: states edge ('Work', 'Concept', 'ABOUT'), which is derived",
            id="derived-edge-root",
        ),
        pytest.param(
            _venue_edge(),
            "works: edge ('Venue', 'Editor', 'EDITED_BY') touches no root it "
            "defines; name the identity property",
            id="owner-property-missing",
        ),
        pytest.param(
            _venue_edge(owner_property="vid"),
            "works: owner_property 'vid' of edge ('Venue', 'Editor', 'EDITED_BY') "
            "is not an identity property of the edge",
            id="owner-property-not-identity",
        ),
        pytest.param(
            _two_roots(_venue_edge(owner_property="work_id")),
            "names its root by owner_property, which needs the resource to define "
            "one root",
            id="owner-property-two-roots",
        ),
        pytest.param(
            _derived_via,
            "'Location' is a member of 'Work' via edge ('Work', 'Location', "
            "'LOCATED_AT'), which is derived",
            id="derived-via",
        ),
        pytest.param(
            _via_without_root,
            "metrics: states the via edge of 'Location' without defining its root "
            "'Work'",
            id="via-without-root",
        ),
        pytest.param(_sync_block, "sync", id="sync-block"),
    ],
)
def test_each_remaining_refusal_names_its_element(
    edit: Callable[[dict[str, Any]], None], expected: str
) -> None:
    config = _config()
    edit(config)
    assert expected in _refusal(config)


# ── alternative writers ─────────────────────────────────────────────────────


def _alternatives(*marked: str) -> dict[str, Any]:
    """``imports`` writes what ``works`` does; the roots of *marked* are alternative."""
    config = _config()
    imports = copy.deepcopy(_resource(config, "works"))
    imports["name"] = "imports"
    config["ingestion_model"]["resources"].append(imports)
    for name in marked:
        _resource(config, name)["aggregate"]["defines"][0]["alternative"] = True
    return config


def test_alternative_writers_share_a_property_group_members_and_edges() -> None:
    manifest = GraphManifest.from_config(_alternatives("works", "imports"))
    manifest.finish_init()
    manifest.validate()

    assert alternative_writers(manifest.require_ingestion_model().writers()) == {
        "Work": {"works", "imports"}
    }


def test_the_mark_is_left_out_of_the_canonical_form_when_false() -> None:
    config = _config()
    _resource(config, "works")["aggregate"]["defines"][0]["alternative"] = False
    assert canonical_payload(GraphManifest.from_config(config)) == canonical_payload(
        GraphManifest.from_config(_config())
    )


@pytest.mark.parametrize("marked", ["works", "imports"])
def test_a_mark_missing_on_one_side_is_refused_naming_it(marked: str) -> None:
    (other,) = {"works", "imports"} - {marked}
    refusal = _refusal(_alternatives(marked))
    for element in (
        "property Work.title",
        "edge ('Work', 'Location', 'LOCATED_AT')",
        "edge ('Author', 'Work', 'AUTHORED')",
    ):
        assert (
            f"{element} is written by ['works', 'imports']; {other!r} does not mark "
            "'Work' alternative"
        ) in refusal


def test_a_writer_that_is_no_alternative_shares_nothing_with_one() -> None:
    config = _alternatives("works", "imports")
    _defines(group=["title", "cited_by_count"])(config)
    assert (
        "property Work.title is written by ['works', 'metrics', 'imports']; 'metrics' "
        "does not mark 'Work' alternative"
    ) in _refusal(config)


def test_an_edge_two_alternatives_place_under_different_roots_is_refused() -> None:
    """Works puts AUTHORED under Work; imports defines its Author too, and puts it there."""
    config = _alternatives("works", "imports")
    author = _vertex_entry(config, "Author")
    author["properties"].append({"name": "name", "type": "STRING"})
    for name in ("works", "imports"):
        step = _resource(config, name)["pipeline"][3]["descend"]["pipeline"][0]
        step["extraction_scope"] = "mapped_only"
    step["from"]["name"] = "name"
    imports = _resource(config, "imports")
    imports["aggregate"]["defines"].append(
        {"type": "Author", "properties": ["name"], "alternative": True}
    )
    assert _refusal(config) == (
        "aggregate: edge ('Author', 'Work', 'AUTHORED') is written by "
        "['works', 'imports']"
    )


def test_an_alternative_root_beside_an_edge_root_is_refused() -> None:
    config = _alternatives("works", "imports")
    block = _resource(config, "works")["aggregate"]
    block["edges"] = [dict(LOCATED_AT)]
    block["defines"].append({"edge": dict(AUTHORED)})
    assert "works: marks 'Work' alternative beside edge roots" in _refusal(config)


def test_a_root_listed_twice_is_refused() -> None:
    config = _config()
    _landing(config)["defines"] *= 2
    assert "landing: defines 'SourceRecord' more than once" in _refusal(config)


def test_an_alternative_mark_is_diffed_and_undone() -> None:
    config = _config()
    plain = GraphManifest.from_config(copy.deepcopy(config))
    _resource(config, "works")["aggregate"]["defines"][0]["alternative"] = True
    marked = GraphManifest.from_config(config)
    for manifest in (plain, marked):
        manifest.finish_init()

    ops, _ = diff_manifests(plain, marked)
    assert [type(op) for op in ops] == [SetResourceAggregatesOp]
    applied = apply_evolution(plain, ops, bump_version=False)
    assert canonical_payload(applied) == canonical_payload(marked)

    undo, blockers = invert_ops(ops, manifest=plain)
    assert not blockers
    restored = apply_evolution(applied, undo, bump_version=False)
    assert canonical_payload(restored) == canonical_payload(plain)


def test_an_op_on_the_model_keeps_the_alternative_marks() -> None:
    manifest = GraphManifest.from_config(_alternatives("works", "imports"))
    manifest.finish_init()
    ops = [
        RenameVerticesOp(renames={"Work": "Paper"}),
        RenameVertexPropertiesOp(renames={"Paper": {"title": "name"}}),
    ]
    blocks = apply_evolution(manifest, ops).require_ingestion_model().writers()
    assert alternative_writers(blocks) == {"Paper": {"works", "imports"}}
    assert blocks["imports"].vertex_roots[0].properties == ["name", "year"]
