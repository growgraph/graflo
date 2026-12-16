import logging

import pytest

from graflo.architecture.contract.ingestion.steps import (
    TransformActorConfig,
    VertexActorConfig,
    normalize_actor_step,
    validate_actor_step,
)
from graflo.architecture.contract.ingestion.transform import (
    DressConfig,
    KeySelectionConfig,
    ProtoTransform,
)
from graflo.architecture.graph_types import (
    ActionContext,
    ExtractionContext,
    LocationIndex,
    TransformPayload,
    VertexRep,
    merge_observation_with_transform_buffer,
)
from graflo.architecture.pipeline.runtime.actor import (
    ActorInitContext,
    ActorWrapper,
    DescendActor,
    EdgeActor,
    TransformActor,
    VertexActor,
)
from graflo.architecture.schema.edge import EdgeConfig
from graflo.architecture.schema.vertex import VertexConfig

logger = logging.getLogger(__name__)


def test_descend(resource_descend, schema_vc_openalex):
    anw = ActorWrapper(**resource_descend)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_openalex,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    assert isinstance(anw.actor, DescendActor)
    assert len(anw.actor.descendants) == 2
    assert isinstance(anw.actor.descendants[0].actor, DescendActor)
    _level, _cname, _label, edges = anw.fetch_actors(0, [])
    assert len(edges) == 3


def test_edge(action_node_edge, schema_vc_openalex):
    anw = ActorWrapper(**action_node_edge)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_openalex,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    assert isinstance(anw.actor, EdgeActor)
    assert anw.actor.edge.target == "work"


def test_transform(action_node_transform, schema_vc_openalex):
    anw = ActorWrapper(**action_node_transform)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_openalex,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    assert isinstance(anw.actor, TransformActor)


def test_mapper_value(resource_concept, schema_vc_openalex):
    test_doc = [{"wikidata": "https://www.wikidata.org/wiki/Q123", "mag": 105794591}]
    anw = ActorWrapper(*resource_concept)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_openalex,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    ctx = ActionContext()
    ctx = anw(ctx, doc=test_doc)
    assert len(ctx.acc_vertex) == 1
    assert ctx.acc_vertex["concept"][LocationIndex(path=(0,))] == [
        VertexRep(vertex={"wikidata": "Q123", "mag": 105794591})
    ]


def test_transform_shortcut(resource_openalex_works, schema_vc_openalex):
    doc = {
        "doi": "https://doi.org/10.1007/978-3-123",
        "id": "https://openalex.org/A123",
    }
    anw = ActorWrapper(*resource_openalex_works)
    transforms = {}
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_openalex,
            edge_config=EdgeConfig(),
            transforms=transforms,
        )
    )
    ctx = ActionContext()
    ctx = anw(ctx, doc=doc)
    assert ctx.acc_vertex["work"][LocationIndex(path=(0,))] == [
        VertexRep(vertex={"_key": "A123", "doi": "10.1007/978-3-123"})
    ]


def test_edge_between_levels(
    resource_openalex_works, schema_vc_openalex, sample_openalex
):
    ctx = ActionContext()
    anw = ActorWrapper(*resource_openalex_works)
    ec = EdgeConfig()
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_openalex,
            edge_config=ec,
            transforms={},
        )
    )
    ctx = anw(ctx, doc=sample_openalex)
    acc = anw.assemble(ctx)
    lindexes = list(ctx.acc_vertex["work"])

    assert len(lindexes) == 6
    assert len([li for li in lindexes if len(li) == 1]) == 1
    assert len([li for li in lindexes if len(li) > 1]) == 5
    assert len(acc[("work", "work", None)]) == 5


def test_relation_from_key(resource_deb, data_deb, schema_vc_deb):
    anw = ActorWrapper(*resource_deb)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_deb,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    ctx = ActionContext()
    ctx = anw(ctx, doc=data_deb)
    acc = anw.assemble(ctx)
    relevant_keys = [
        (u, v, r)
        for u, v, r in (k for k in acc if isinstance(k, tuple))
        if v == "package" and u == "package"
    ]
    assert len(relevant_keys) == 4
    assert {k: len(acc[k]) for k in relevant_keys} == {
        ("package", "package", "depends"): 29,
        ("package", "package", "pre_depends"): 3,
        ("package", "package", "suggests"): 2,
        ("package", "package", "breaks"): 1,
    }


def test_relation_exclude_target(resource_deb, data_deb, schema_vc_deb):
    anw = ActorWrapper(*resource_deb)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_deb,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    ctx = ActionContext()
    ctx = anw(ctx, doc=data_deb)
    acc = anw.assemble(ctx)
    assert len(acc[("maintainer", "package", None)]) == 3


def test_resource_deb_compact(resource_deb_compact, data_deb, schema_vc_deb):
    anw = ActorWrapper(*resource_deb_compact)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_deb,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    ctx = ActionContext()
    ctx = anw(ctx, doc=data_deb)
    acc = anw.assemble(ctx)
    relevant_keys = [
        (u, v, r)
        for u, v, r in (k for k in acc if isinstance(k, tuple))
        if v == "package" and u == "package"
    ]
    assert len(relevant_keys) == 4
    assert {k: len(acc[k]) for k in relevant_keys} == {
        ("package", "package", "depends"): 29,
        ("package", "package", "pre_depends"): 3,
        ("package", "package", "suggests"): 2,
        ("package", "package", "breaks"): 1,
    }


def test_relation_from_key_package_only(
    resource_deb_package_only, data_deb_relation_from_key, schema_vc_deb
):
    """Package-package edges only via relation_from_key (example 4 style). Nothing else."""
    anw = ActorWrapper(*resource_deb_package_only)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_deb,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    ctx = ActionContext()
    ctx = anw(ctx, doc=data_deb_relation_from_key)
    acc = anw.assemble(ctx)
    # Only relation_from_key edges (non-None relation)
    package_package_keys = [
        (u, v, r)
        for u, v, r in (k for k in acc if isinstance(k, tuple))
        if v == "package" and u == "package" and r is not None
    ]
    assert len(package_package_keys) == 4
    assert {k: len(acc[k]) for k in package_package_keys} == {
        ("package", "package", "depends"): 28,
        ("package", "package", "pre_depends"): 3,
        ("package", "package", "suggests"): 2,
        ("package", "package", "breaks"): 1,
    }
    # No maintainer-package or other edge types
    other_keys = [
        k for k in acc if isinstance(k, tuple) and k not in package_package_keys
    ]
    assert len(other_keys) == 0


def test_find_descendants_by_vertex_name(resource_descend, schema_vc_openalex):
    """find_descendants returns VertexActors whose name is in the given set."""
    anw = ActorWrapper(**resource_descend)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_openalex,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    # Tree: DescendActor -> [DescendActor(apply with name "a"), VertexActor("work")]
    by_name_work = anw.find_descendants(actor_type=VertexActor, name={"work"})
    assert len(by_name_work) == 1
    assert (
        isinstance(by_name_work[0].actor, VertexActor)
        and by_name_work[0].actor.name == "work"
    )
    by_name_empty = anw.find_descendants(actor_type=VertexActor, name={"nonexistent"})
    assert len(by_name_empty) == 0


def test_find_descendants_by_type_and_predicate(
    resource_openalex_works, schema_vc_openalex
):
    """find_descendants with actor_type and custom predicate works on nested tree."""
    anw = ActorWrapper(*resource_openalex_works)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_openalex,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    all_vertex_work = anw.find_descendants(actor_type=VertexActor, name={"work"})
    assert len(all_vertex_work) == 2  # top-level and under referenced_works
    assert all(
        isinstance(w.actor, VertexActor) and w.actor.name == "work"
        for w in all_vertex_work
    )
    all_transform = anw.find_descendants(actor_type=TransformActor)
    assert len(all_transform) == 3  # keep_suffix_id variants and under referenced_works
    by_predicate = anw.find_descendants(
        predicate=lambda w: isinstance(w.actor, VertexActor) and w.actor.name == "work"
    )
    assert by_predicate == all_vertex_work


def test_find_descendants_vertex_by_from_doc(
    resource_collision, vertex_config_collision
):
    """find_descendants returns VertexActors whose from_doc matches."""
    anw = ActorWrapper(*resource_collision)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vertex_config_collision,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    by_vertex = anw.find_descendants(actor_type=VertexActor, name={"person"})
    assert len(by_vertex) >= 1
    with_from = [w for w in by_vertex if w.actor.from_doc]
    assert len(with_from) == 1
    assert with_from[0].actor.from_doc == {"id": "name"}


def test_explicit_format_pipeline_vertex_from_then_edge():
    """Pipeline with vertex(from) + edge."""

    vc = VertexConfig.from_dict({"vertices": [{"name": "users", "properties": ["id"]}]})
    pipeline = [
        {"vertex": "users", "from": {"id": "follower_id"}},
        {"vertex": "users", "from": {"id": "followed_id"}},
        {"edge": {"from": "users", "to": "users"}},
    ]
    anw = ActorWrapper(pipeline=pipeline)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    assert isinstance(anw.actor, DescendActor)
    vertex_count = sum(
        1 for d in anw.actor.descendants if isinstance(d.actor, VertexActor)
    )
    edge_count = sum(1 for d in anw.actor.descendants if isinstance(d.actor, EdgeActor))
    assert vertex_count >= 2 and edge_count >= 1
    # Vertex with from parses via Pydantic config
    step = {"vertex": "users", "from": {"id": "x"}}
    config = validate_actor_step(normalize_actor_step(step))
    assert config.type == "vertex"
    assert isinstance(config, VertexActorConfig)
    assert config.from_doc == {"id": "x"}


def test_normalize_actor_step_nested_descend_apply_edge_shape():
    step = {
        "descend": {
            "key": "deps",
            "pipeline": {"edge": {"from": "package", "to": "package"}},
        }
    }
    normalized = normalize_actor_step(step)
    assert normalized["type"] == "descend"
    assert normalized["pipeline"][0]["type"] == "edge"
    assert normalized["pipeline"][0]["from"] == "package"
    assert normalized["pipeline"][0]["to"] == "package"

    config = validate_actor_step(normalized)
    assert config.type == "descend"
    assert config.pipeline[0].type == "edge"  # type: ignore[arg-type]


def test_create_edge_is_refused():
    with pytest.raises(ValueError, match="`create_edge` is not a pipeline step"):
        normalize_actor_step({"create_edge": {"from": "a", "to": "b"}})


def test_validate_actor_step_reports_clear_error_for_invalid_shape():
    with pytest.raises(ValueError, match="Invalid actor step configuration"):
        validate_actor_step(normalize_actor_step({"foo": "int", "module": "builtins"}))


def test_validate_actor_step_reports_clear_error_for_legacy_map():
    with pytest.raises(ValueError, match="`map` is legacy syntax"):
        validate_actor_step(normalize_actor_step({"transform": {"map": {"a": "b"}}}))


def test_transform_tuple_output_maps_to_vertex_index_fields_in_order():
    vc = VertexConfig.from_dict(
        {
            "vertices": [
                {
                    "name": "pair",
                    "properties": ["left", "right"],
                }
            ]
        }
    )
    pipeline = [
        {"transform": {"rename": {"unused": "unused"}}},
        {"vertex": "pair"},
    ]
    anw = ActorWrapper(pipeline=pipeline)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )

    transform_wrappers = anw.find_descendants(actor_type=TransformActor)
    assert len(transform_wrappers) == 1
    transform_wrappers[0].actor.t = lambda doc: ("L", "R")

    ctx = ActionContext()
    ctx = anw(ctx, doc={"unused": "value"})
    assert ctx.acc_vertex["pair"][LocationIndex(path=(0,))] == [
        VertexRep(vertex={"left": "L", "right": "R"}),
    ]


def test_transform_named_proto_binding_executes_with_registered_transform():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {"use": "to_int", "input": ["value"], "output": ["v"]}
                }
            }
        ]
    )
    transforms = {
        "to_int": ProtoTransform(name="to_int", module="builtins", foo="int", params={})
    }
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms=transforms,
        )
    )

    transform_wrappers = anw.find_descendants(actor_type=TransformActor)
    assert len(transform_wrappers) == 1

    ctx = ActionContext()
    ctx = anw(ctx, doc={"value": "7"})
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"v": 7}
    assert payload.positional == ()


def test_transform_named_proto_binding_inherits_input_output_from_library():
    anw = ActorWrapper(pipeline=[{"transform": {"call": {"use": "to_int"}}}])
    transforms = {
        "to_int": ProtoTransform(
            name="to_int",
            module="builtins",
            foo="int",
            params={},
            input=("value",),
            output=("v",),
        )
    }
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms=transforms,
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc={"value": "7"})
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"v": 7}
    assert payload.positional == ()


def test_transform_named_proto_binding_local_io_overrides_library_io():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {
                        "use": "to_int",
                        "input": ["raw_value"],
                        "output": ["parsed"],
                    }
                }
            }
        ]
    )
    transforms = {
        "to_int": ProtoTransform(
            name="to_int",
            module="builtins",
            foo="int",
            params={},
            input=("value",),
            output=("v",),
        )
    }
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms=transforms,
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc={"raw_value": "8", "value": "7"})
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"parsed": 8}
    assert payload.positional == ()


def test_transform_named_proto_inherits_target_keys_from_library():
    anw = ActorWrapper(
        pipeline=[
            {"transform": {"call": {"use": "snake_keys"}}},
        ]
    )
    transforms = {
        "snake_keys": ProtoTransform(
            name="snake_keys",
            module="graflo.util.transform",
            foo="camel_to_snake",
            target="keys",
        )
    }
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms=transforms,
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc={"zipCode": "NW1"})
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"zip_code": "NW1"}
    assert payload.positional == ()


def test_transform_named_proto_call_overrides_library_keys_selection():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {
                        "use": "strip_raw",
                        "keys": {"mode": "include", "names": ["raw_label"]},
                    }
                }
            }
        ]
    )
    transforms = {
        "strip_raw": ProtoTransform(
            name="strip_raw",
            module="graflo.util.transform",
            foo="remove_prefix",
            params={"prefix": "raw_"},
            target="keys",
            keys=KeySelectionConfig(mode="include", names=("raw_id",)),
        )
    }
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms=transforms,
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc={"raw_id": "1", "raw_label": "Alice"})
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"raw_id": "1", "label": "Alice"}
    assert payload.positional == ()


def test_transform_named_proto_keys_merge_fails_when_call_has_input():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {
                        "use": "snake_keys",
                        "input": ["zipCode"],
                    }
                }
            }
        ]
    )
    transforms = {
        "snake_keys": ProtoTransform(
            name="snake_keys",
            module="graflo.util.transform",
            foo="camel_to_snake",
            target="keys",
        )
    }
    with pytest.raises(ValueError, match="effective transform target is keys"):
        anw.finish_init(
            init_ctx=ActorInitContext(
                vertex_config=VertexConfig(vertices=[]),
                edge_config=EdgeConfig(),
                transforms=transforms,
            )
        )


def test_sequential_transforms_second_sees_merged_row_from_first() -> None:
    """Later transform steps read doc merged with prior transform_buffer at the same lindex."""
    anw = ActorWrapper(
        [
            {
                "transform": {
                    "call": {
                        "use": "snake_keys",
                    }
                }
            },
            {
                "transform": {
                    "call": {
                        "module": "builtins",
                        "foo": "float",
                        "input": ["prc"],
                    }
                }
            },
        ]
    )
    transforms = {
        "snake_keys": ProtoTransform(
            name="snake_keys",
            module="graflo.util.transform",
            foo="camel_to_snake",
            target="keys",
        ),
    }
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms=transforms,
        )
    )
    loc = LocationIndex(path=(0,))
    ctx = ActionContext()
    ctx = anw(ctx, doc={"PRC": "3.5", "id": 1})
    items = ctx.transform_buffer[loc]
    assert len(items) == 2
    # Key transform maps PRC -> prc; first payload is the full row with renamed keys.
    assert items[0].named["prc"] == "3.5"
    assert items[1].named == {"prc": 3.5}


def test_transform_named_proto_binding_inherits_dress_from_library():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {
                        "use": "to_int_metric",
                        "input": ["Volume"],
                    }
                }
            }
        ]
    )
    transforms = {
        "to_int_metric": ProtoTransform(
            name="to_int_metric",
            module="builtins",
            foo="int",
            params={},
            dress=DressConfig(key="name", value="value"),
        )
    }
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms=transforms,
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc={"Volume": "9000"})
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"name": "Volume", "value": 9000}
    assert payload.positional == ()


def test_transform_inline_function_without_output_defaults_to_input():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {"module": "builtins", "foo": "int", "input": "value"}
                }
            }
        ]
    )
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms={},
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc={"value": "9"})
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"value": 9}
    assert payload.positional == ()


def test_transform_inline_function_strategy_each_initializes_and_executes():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {
                        "module": "builtins",
                        "foo": "int",
                        "input": ["value"],
                        "strategy": "each",
                    }
                }
            }
        ]
    )
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms={},
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc={"value": "11"})
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"value": 11}
    assert payload.positional == ()


def test_transform_inline_function_strategy_all_receives_document():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {"module": "builtins", "foo": "dict", "strategy": "all"}
                }
            }
        ]
    )
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms={},
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc={"value": 11, "other": "x"})
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"value": 11, "other": "x"}
    assert payload.positional == ()


def test_transform_call_dress_shorthand_without_function():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {
                        "input": ["vol"],
                        "dress": {"key": "type", "value": "value"},
                    }
                }
            }
        ]
    )
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms={},
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc={"vol": 0.123})
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"type": "vol", "value": 0.123}
    assert payload.positional == ()


def test_transform_call_dress_shorthand_requires_input():
    with pytest.raises(ValueError, match="Invalid transform step"):
        ActorWrapper(
            pipeline=[
                {"transform": {"call": {"dress": {"key": "type", "value": "value"}}}}
            ]
        )


@pytest.mark.parametrize(
    "step,reason",
    [
        ({"transform": {}}, "exactly one of rename or call"),
        (
            {"transform": {"call": {"module": "m"}}},
            "Inline call functions require both call.module and call.foo",
        ),
        (
            {"transform": {"call": {"use": "x", "bogus": 1}}},
            "`call.bogus`: Extra inputs are not permitted",
        ),
        (
            {"transform": {"call": {"use": "x", "strategy": "sometimes"}}},
            "`call.strategy`: Input should be 'single', 'each' or 'all'",
        ),
        (
            {"transform": {"rename": {"a": "b"}, "when": {"field": "k"}}},
            "`when.in`: Field required",
        ),
        ({"edge": {"from": "a"}}, "edge step requires 'to'"),
    ],
)
def test_invalid_step_reports_the_rule_it_broke(step, reason):
    with pytest.raises(ValueError) as excinfo:
        ActorWrapper(pipeline=[step])

    message = str(excinfo.value)
    assert reason in message
    # The step's own kind is known, so the other kinds' complaints are noise.
    assert "Input should be 'vertex'" not in message
    assert "vertex_router" not in message


def test_transform_target_keys_updates_vertex_fields():
    vc = VertexConfig.from_dict(
        {
            "vertices": [
                {
                    "name": "entity",
                    "properties": ["id", "label"],
                    "identity": ["id"],
                }
            ]
        }
    )
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {
                        "module": "graflo.util.transform",
                        "foo": "remove_prefix",
                        "params": {"prefix": "raw_"},
                        "target": "keys",
                        "keys": {"mode": "all"},
                    }
                }
            },
            {"vertex": "entity"},
        ]
    )
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc={"raw_id": "1", "raw_label": "Alice"})
    assert ctx.acc_vertex["entity"][LocationIndex(path=(0,))] == [
        VertexRep(vertex={"id": "1", "label": "Alice"}),
    ]


def test_transform_target_keys_multiple_steps_compose_for_vertex():
    vc = VertexConfig.from_dict(
        {
            "vertices": [
                {
                    "name": "entity",
                    "properties": ["id", "label"],
                    "identity": ["id"],
                }
            ]
        }
    )
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {
                        "module": "graflo.util.transform",
                        "foo": "remove_prefix",
                        "params": {"prefix": "raw_"},
                        "target": "keys",
                        "keys": {"mode": "include", "names": ["raw_id"]},
                    }
                }
            },
            {
                "transform": {
                    "call": {
                        "module": "graflo.util.transform",
                        "foo": "remove_prefix",
                        "params": {"prefix": "raw_"},
                        "target": "keys",
                        "keys": {"mode": "include", "names": ["raw_label"]},
                    }
                }
            },
            {"vertex": "entity"},
        ]
    )
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc={"raw_id": "1", "raw_label": "Alice"})
    assert ctx.acc_vertex["entity"][LocationIndex(path=(0,))] == [
        VertexRep(vertex={"id": "1", "label": "Alice"}),
    ]


def test_transform_grouped_input_call_outputs_named_payload():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {
                        "module": "operator",
                        "foo": "add",
                        "input_groups": [
                            ["fname_parent", "lname_parent"],
                            ["fname_child", "lname_child"],
                        ],
                        "output": ["parent_name", "child_name"],
                    }
                }
            }
        ]
    )
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    ctx = ActionContext()
    ctx = anw(
        ctx,
        doc={
            "fname_parent": "Ada ",
            "lname_parent": "Lovelace",
            "fname_child": "Alan ",
            "lname_child": "Turing",
        },
    )
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"parent_name": "Ada Lovelace", "child_name": "Alan Turing"}
    assert payload.positional == ()


def test_transform_grouped_call_use_inherits_input_groups():
    anw = ActorWrapper(pipeline=[{"transform": {"call": {"use": "join_name"}}}])
    transforms = {
        "join_name": ProtoTransform(
            name="join_name",
            module="operator",
            foo="add",
            input_groups=(
                ("fname_parent", "lname_parent"),
                ("fname_child", "lname_child"),
            ),
            output=("parent_name", "child_name"),
        )
    }
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms=transforms,
        )
    )
    ctx = ActionContext()
    ctx = anw(
        ctx,
        doc={
            "fname_parent": "Ada ",
            "lname_parent": "Lovelace",
            "fname_child": "Alan ",
            "lname_child": "Turing",
        },
    )
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"parent_name": "Ada Lovelace", "child_name": "Alan Turing"}
    assert payload.positional == ()


def test_transform_grouped_call_use_accepts_inline_input_groups_override():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {
                        "use": "join_name",
                        "input_groups": [
                            ["fname_parent", "lname_parent"],
                            ["fname_child", "lname_child"],
                        ],
                        "output_groups": [["parent_name"], ["child_name"]],
                    }
                }
            }
        ]
    )
    transforms = {
        "join_name": ProtoTransform(
            name="join_name",
            module="operator",
            foo="add",
            input=("unused_left", "unused_right"),
            output=("unused_result",),
        )
    }
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms=transforms,
        )
    )
    ctx = ActionContext()
    ctx = anw(
        ctx,
        doc={
            "fname_parent": "Ada ",
            "lname_parent": "Lovelace",
            "fname_child": "Alan ",
            "lname_child": "Turing",
        },
    )
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"parent_name": "Ada Lovelace", "child_name": "Alan Turing"}
    assert payload.positional == ()


def test_transform_grouped_call_use_inline_groups_do_not_inherit_proto_output_groups():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {
                        "use": "join_name",
                        "input_groups": [
                            ["fname_parent", "lname_parent"],
                            ["fname_child", "lname_child"],
                        ],
                        "output": ["parent_name", "child_name"],
                    }
                }
            }
        ]
    )
    transforms = {
        "join_name": ProtoTransform(
            name="join_name",
            module="operator",
            foo="add",
            input_groups=(("unused_left", "unused_right"),),
            output_groups=(("unused_a", "unused_b"),),
        )
    }
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms=transforms,
        )
    )
    ctx = ActionContext()
    ctx = anw(
        ctx,
        doc={
            "fname_parent": "Ada ",
            "lname_parent": "Lovelace",
            "fname_child": "Alan ",
            "lname_child": "Turing",
        },
    )
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"parent_name": "Ada Lovelace", "child_name": "Alan Turing"}
    assert payload.positional == ()


def test_transform_call_inline_module_foo_path_remains_supported():
    anw = ActorWrapper(
        pipeline=[
            {
                "transform": {
                    "call": {
                        "module": "operator",
                        "foo": "add",
                        "input": ["first_name", "last_name"],
                        "output": ["full_name"],
                    }
                }
            }
        ]
    )
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    ctx = ActionContext()
    ctx = anw(
        ctx,
        doc={
            "first_name": "Ada ",
            "last_name": "Lovelace",
        },
    )
    payload = ctx.transform_buffer[LocationIndex(path=(0,))][0]
    assert payload.named == {"full_name": "Ada Lovelace"}
    assert payload.positional == ()


def test_multi_edges_from_row(resource_ticker, vc_ticker, ec_ticker, sample_ticker):
    ctx = ActionContext()
    anw = ActorWrapper(**resource_ticker)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc_ticker,
            edge_config=ec_ticker,
            transforms={},
        )
    )
    ctx = anw(ctx, doc=sample_ticker[0])

    acc = anw.assemble(ctx)

    assert len(acc[("ticker", "feature", None)]) == 3
    assert len({w["feature@name"] for _, _, w in acc[("ticker", "feature", None)]}) == 3


def test_multi_edges_from_row_filtered(
    resource_ticker, vc_ticker_filtered, ec_ticker, sample_ticker
):
    ctx = ActionContext()
    anw = ActorWrapper(**resource_ticker)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc_ticker_filtered,
            edge_config=ec_ticker,
            transforms={},
        )
    )
    ctx = anw(ctx, doc=sample_ticker[0])

    acc = anw.assemble(ctx)

    assert len(acc[("ticker", "feature", None)]) == 2


def test_infer_edges_are_emitted_only_during_assemble(
    resource_ticker, vc_ticker, ec_ticker, sample_ticker
):
    ctx = ActionContext()
    anw = ActorWrapper(**resource_ticker)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc_ticker,
            edge_config=ec_ticker,
            transforms={},
        )
    )
    ctx = anw(ctx, doc=sample_ticker[0])

    assert isinstance(ctx, ActionContext)
    assert all(not isinstance(k, tuple) for k in ctx.acc_global)

    acc = anw.assemble(ctx)
    assert len(acc[("ticker", "feature", None)]) == 3


def test_transform_payload_consumption_avoids_cross_vertex_self_edge():
    doc = {
        "author_id": "309238221625",
        "FullName": "Guillaume Lemaître",
        "HIndex": "10",
        "research_sector": "32057259",
    }
    vc = VertexConfig.from_dict(
        {
            "vertices": [
                {
                    "name": "author",
                    "properties": ["id", "full_name", "hindex"],
                    "identity": ["id"],
                },
                {
                    "name": "researchField",
                    "properties": ["id", "name", "level"],
                    "identity": ["id"],
                },
            ]
        }
    )
    ec = EdgeConfig.from_dict(
        {
            "edges": [
                {
                    "source": "author",
                    "target": "researchField",
                    "relation": "belongsTo",
                }
            ]
        }
    )
    pipeline = [
        {
            "vertex": "author",
            "from": {"id": "author_id", "full_name": "FullName", "hindex": "HIndex"},
        },
        {"vertex": "researchField", "from": {"id": "research_sector"}},
    ]
    anw = ActorWrapper(pipeline=pipeline)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc,
            edge_config=ec,
            transforms={},
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc=doc)
    acc = anw.assemble(ctx)

    assert acc[("author", "researchField", "belongsTo")] == [
        ({"id": "309238221625"}, {"id": "32057259"}, {})
    ]


def test_infer_edge_only_filters_greedy_edges():
    vc = VertexConfig.from_dict(
        {
            "vertices": [
                {"name": "a", "properties": ["id"], "identity": ["id"]},
                {"name": "b", "properties": ["id"], "identity": ["id"]},
                {"name": "c", "properties": ["id"], "identity": ["id"]},
            ]
        }
    )
    ec = EdgeConfig.from_dict(
        {
            "edges": [
                {"source": "a", "target": "b", "relation": "ab"},
                {"source": "a", "target": "c", "relation": "ac"},
            ]
        }
    )
    pipeline = [
        {"vertex": "a", "from": {"id": "a"}},
        {"vertex": "b", "from": {"id": "b"}},
        {"vertex": "c", "from": {"id": "c"}},
    ]

    anw = ActorWrapper(pipeline=pipeline)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc,
            edge_config=ec,
            transforms={},
            infer_edge_only={("a", "b", None)},
        )
    )
    ctx = ActionContext()
    ctx = anw(ctx, doc={"a": "1", "b": "2", "c": "3"})
    acc = anw.assemble(ctx)

    assert len(acc[("a", "b", "ab")]) == 1
    assert ("a", "c", "ac") not in acc


def test_infer_edge_except_filters_greedy_edges():
    vc = VertexConfig.from_dict(
        {
            "vertices": [
                {"name": "a", "properties": ["id"], "identity": ["id"]},
                {"name": "b", "properties": ["id"], "identity": ["id"]},
                {"name": "c", "properties": ["id"], "identity": ["id"]},
            ]
        }
    )
    ec = EdgeConfig.from_dict(
        {
            "edges": [
                {"source": "a", "target": "b", "relation": "ab"},
                {"source": "a", "target": "c", "relation": "ac"},
            ]
        }
    )
    pipeline = [
        {"vertex": "a", "from": {"id": "a"}},
        {"vertex": "b", "from": {"id": "b"}},
        {"vertex": "c", "from": {"id": "c"}},
    ]

    anw = ActorWrapper(pipeline=pipeline)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc,
            edge_config=ec,
            transforms={},
            infer_edge_except={("a", "c", None)},
        )
    )
    ctx = ActionContext()
    ctx = anw(ctx, doc={"a": "1", "b": "2", "c": "3"})
    acc = anw.assemble(ctx)

    assert len(acc[("a", "b", "ab")]) == 1
    assert ("a", "c", "ac") not in acc


def test_extraction_keeps_vertices_transform_outputs_and_edge_intents(
    resource_openalex_works, schema_vc_openalex
):
    doc = {
        "id": "https://openalex.org/A123",
        "doi": "https://doi.org/10.1007/978-3-123",
    }
    anw = ActorWrapper(*resource_openalex_works)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=schema_vc_openalex,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )

    ctx = ActionContext()
    ctx = anw(ctx, doc=doc)

    assert any(reps for by_loc in ctx.acc_vertex.values() for reps in by_loc.values())
    assert ctx.transformed
    assert all(
        isinstance(outputs, dict) and outputs for outputs in ctx.transformed.values()
    )
    assert ctx.edge_intents


def test_vertex_from_doc_does_not_steal_other_vertex_buffer_payloads() -> None:
    """from_doc Identifier must not consume pivot payloads meant for Metric."""
    vc = VertexConfig.model_validate(
        {
            "vertices": [
                {
                    "name": "Identifier",
                    "properties": ["type", "value"],
                    "identity": ["type", "value"],
                },
                {
                    "name": "Metric",
                    "properties": ["type", "value"],
                    "identity": ["type", "value"],
                },
            ]
        }
    )
    init = ActorInitContext(
        vertex_config=vc,
        edge_config=EdgeConfig(),
        transforms={},
    )
    identifier = VertexActor.from_config(
        VertexActorConfig.model_validate(
            {
                "type": "vertex",
                "vertex": "Identifier",
                "from": {"type": "itype", "value": "ivalue"},
            }
        )
    )
    metric = VertexActor.from_config(
        VertexActorConfig(type="vertex", vertex="Metric"),
    )
    identifier.finish_init(init)
    metric.finish_init(init)

    loc = LocationIndex(())
    ctx = ExtractionContext()
    ctx.transform_buffer[loc].extend(
        [
            TransformPayload(named={"type": "VOL", "value": 93115.0}),
            TransformPayload(named={"type": "PRC", "value": 42.5}),
            TransformPayload(named={"itype": "CUSIP", "ivalue": "03073T10"}),
            TransformPayload(named={"itype": "TICKER", "ivalue": "AMGP"}),
        ]
    )

    identifier(ctx, loc, doc={})
    metric(ctx, loc, doc={})

    id_docs = [rep.vertex for rep in ctx.acc_vertex["Identifier"][loc]]
    metric_docs = [rep.vertex for rep in ctx.acc_vertex["Metric"][loc]]

    assert len(id_docs) == 2
    assert {"type": "TICKER", "value": "AMGP"} in id_docs
    assert {"type": "CUSIP", "value": "03073T10"} in id_docs
    assert len(metric_docs) == 2
    assert {"type": "VOL", "value": 93115.0} in metric_docs
    assert {"type": "PRC", "value": 42.5} in metric_docs


def test_rename_partial_when_fail_fast_false() -> None:
    pipeline = [
        {
            "transform": {
                "rename": {
                    "s_context": "context",
                    "a_title": "title",
                    "number": "bkuid",
                    "missing_field": "opt",
                }
            }
        },
    ]
    anw = ActorWrapper(pipeline=pipeline)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms={},
            fail_fast=False,
        )
    )
    loc = LocationIndex(path=(0,))
    ctx = ActionContext()
    ctx = anw(
        ctx,
        doc={"s_context": "ctx1", "a_title": "t1", "number": "42"},
    )
    payload = ctx.transform_buffer[loc][0]
    assert payload.named == {"context": "ctx1", "title": "t1", "bkuid": "42"}
    assert payload.removed_keys == frozenset({"s_context", "a_title", "number"})


def test_rename_raises_when_fail_fast_true() -> None:
    pipeline = [
        {
            "transform": {
                "rename": {
                    "s_context": "context",
                    "a_title": "title",
                    "number": "bkuid",
                }
            }
        },
    ]
    anw = ActorWrapper(pipeline=pipeline)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms={},
            fail_fast=True,
        )
    )
    loc = LocationIndex(path=(0,))
    ctx = ActionContext()
    with pytest.raises(Exception, match="Missing required input keys"):
        anw(ctx, loc, doc={"s_context": "ctx1", "number": "42"})


def _scalar_transform_actor(*, fail_fast: bool) -> TransformActor:
    actor = TransformActor.from_config(
        TransformActorConfig.model_validate(
            {
                "type": "transform",
                "call": {
                    "module": "builtins",
                    "foo": "int",
                    "input": ["missing_field"],
                    "output": ["n"],
                },
            }
        )
    )
    actor.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms={},
            fail_fast=fail_fast,
        )
    )
    return actor


def test_transform_actor_scalar_observation_runs_positional_not_dict_key_guard() -> (
    None
):
    """Scalar observations bypass dict key guard and invoke the transform positionally."""
    actor = _scalar_transform_actor(fail_fast=True)
    loc = LocationIndex(path=(0,))
    ctx = ActionContext()
    ctx = actor(ctx, loc, "42")
    assert ctx.transform_buffer[loc][0].named == {"n": 42}


def test_transform_actor_dict_observation_fail_fast_raises() -> None:
    actor = _scalar_transform_actor(fail_fast=True)
    loc = LocationIndex(path=(0,))
    ctx = ActionContext()
    with pytest.raises(Exception, match="Missing required input keys"):
        actor(ctx, loc, doc={"other": "value"})


def test_transform_actor_scalar_positional_int_transform() -> None:
    actor = TransformActor.from_config(
        TransformActorConfig.model_validate(
            {
                "type": "transform",
                "call": {
                    "module": "builtins",
                    "foo": "int",
                    "strategy": "all",
                    "output": ["n"],
                },
            }
        )
    )
    actor.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms={},
            fail_fast=False,
        )
    )
    loc = LocationIndex(path=(0,))
    ctx = ActionContext()
    ctx = actor(ctx, loc, "7")
    assert ctx.transform_buffer[loc][0].named == {"n": 7}


def test_rename_removed_keys_strips_source_from_merged_view() -> None:
    observation = {
        "s_context": "ctx",
        "a_title": "title",
        "r_id": "1",
        "number": "42",
    }
    buffer = [
        TransformPayload(
            named={"context": "ctx", "title": "title", "bkuid": "42"},
            removed_keys=frozenset({"s_context", "a_title", "number"}),
        )
    ]
    merged = merge_observation_with_transform_buffer(observation, buffer)
    assert set(merged.keys()) == {"context", "title", "bkuid", "r_id"}
    assert merged["context"] == "ctx"
    assert merged["bkuid"] == "42"


def test_rename_removes_source_keys_from_vertex_effective_doc() -> None:
    vc = VertexConfig.from_dict(
        {
            "vertices": [
                {
                    "name": "resource",
                    "properties": ["context", "title", "bkuid", "r_id", "r_name"],
                }
            ]
        }
    )
    pipeline = [
        {
            "transform": {
                "rename": {
                    "s_context": "context",
                    "a_title": "title",
                    "number": "bkuid",
                }
            }
        },
        {"vertex": "resource"},
    ]
    anw = ActorWrapper(pipeline=pipeline)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    loc = LocationIndex(path=(0,))
    doc = {
        "s_context": "ctx1",
        "a_title": "t1",
        "r_id": "rid",
        "r_name": "rname",
        "number": "42",
    }
    ctx = ActionContext()
    ctx = anw(ctx, doc=doc)

    assert "s_context" not in ctx.obs_buffer[loc]
    assert "a_title" not in ctx.obs_buffer[loc]
    assert "number" not in ctx.obs_buffer[loc]
    assert ctx.obs_buffer[loc]["context"] == "ctx1"
    assert ctx.obs_buffer[loc]["bkuid"] == "42"

    vertex = ctx.acc_vertex["resource"][loc][0].vertex
    assert "s_context" not in vertex
    assert "a_title" not in vertex
    assert "number" not in vertex
    assert vertex["context"] == "ctx1"
    assert vertex["bkuid"] == "42"
    assert ctx.obs_buffer[loc]["r_id"] == "rid"


def test_rename_then_key_transform_feed_doc_excludes_source_keys() -> None:
    pipeline = [
        {
            "transform": {
                "rename": {
                    "s_context": "context",
                    "a_title": "title",
                    "number": "bkuid",
                }
            }
        },
        {
            "transform": {
                "call": {
                    "module": "graflo.util.transform",
                    "foo": "snake_to_camel",
                    "target": "keys",
                }
            }
        },
    ]
    anw = ActorWrapper(pipeline=pipeline)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=VertexConfig(vertices=[]),
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    loc = LocationIndex(path=(0,))
    doc = {
        "s_context": "ctx1",
        "a_title": "t1",
        "r_id": "rid",
        "r_name": "rname",
        "number": "42",
    }
    ctx = ActionContext()
    ctx = anw(ctx, doc=doc)

    rename_payload = ctx.transform_buffer[loc][0]
    assert rename_payload.removed_keys == frozenset({"s_context", "a_title", "number"})

    key_payload = ctx.transform_buffer[loc][1]
    assert "s_context" not in key_payload.named
    assert "sContext" not in key_payload.named
    assert "a_title" not in key_payload.named
    assert "aTitle" not in key_payload.named
    assert key_payload.named["context"] == "ctx1"
    assert key_payload.named["bkuid"] == "42"
    assert key_payload.named["rId"] == "rid"
    assert key_payload.named["rName"] == "rname"


def test_infer_vertex_from_rename_destination_keys() -> None:
    vc = VertexConfig.from_dict(
        {
            "vertices": [
                {
                    "name": "resource",
                    "properties": ["context", "title", "bkuid"],
                }
            ]
        }
    )
    pipeline = [
        {
            "transform": {
                "rename": {
                    "s_context": "context",
                    "a_title": "title",
                    "number": "bkuid",
                }
            }
        },
    ]
    anw = ActorWrapper(pipeline=pipeline)
    anw.finish_init(
        init_ctx=ActorInitContext(
            vertex_config=vc,
            edge_config=EdgeConfig(),
            transforms={},
        )
    )
    vertex_wrappers = anw.find_descendants(actor_type=VertexActor)
    assert len(vertex_wrappers) == 1
    assert vertex_wrappers[0].actor.name == "resource"

    loc = LocationIndex(path=(0,))
    ctx = ActionContext()
    ctx = anw(
        ctx,
        doc={
            "s_context": "ctx1",
            "a_title": "t1",
            "number": "42",
        },
    )
    assert ctx.acc_vertex["resource"][loc][0].vertex == {
        "context": "ctx1",
        "title": "t1",
        "bkuid": "42",
    }
