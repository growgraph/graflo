"""Tests for GraphEngine graph export/migration helpers."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.schema import CoreSchema, GraphMetadata, Schema
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.vertex import Field, Vertex, VertexConfig
from graflo.connections.onto import DBConfig
from graflo.db.conn import Connection, ConnectionCapability
from graflo.hq.graph_engine import GraphEngine
from graflo.onto import DBType


def _sample_schema() -> Schema:
    return Schema(
        metadata=GraphMetadata(name="demo"),
        core_schema=CoreSchema(
            vertex_config=VertexConfig(
                vertices=[
                    Vertex(
                        name="person",
                        properties=[Field(name="id"), Field(name="name")],
                        identity=["id"],
                    )
                ]
            ),
            edge_config=EdgeConfig(edges=[]),
        ),
    )


def test_the_default_export_reads_every_vertex_type_and_edge() -> None:
    schema = _sample_schema()
    schema.core_schema.edge_config = EdgeConfig(
        edges=[
            Edge(source="person", target="person", relation="knows"),
        ]
    )
    conn = MagicMock()
    conn.fetch_all_docs.return_value = [{"id": "1", "name": "Alice"}]
    conn.fetch_all_edges.return_value = [
        [{"id": "1"}, {"id": "2"}, {"since": 2020}],
    ]

    gc = Connection.export_graph_container(conn, schema)

    assert isinstance(gc, GraphContainer)
    assert gc.vertices["person"][0]["name"] == "Alice"
    assert ("person", "person", "knows") in gc.edges
    conn.fetch_all_docs.assert_called_once_with("person", limit=None)
    # Endpoint identity fields travel with the request so backends that store
    # an endpoint as a bare identity value can key the exported doc correctly.
    conn.fetch_all_edges.assert_called_once_with(
        "person",
        "person",
        "knows",
        match_keys_source=("id",),
        match_keys_target=("id",),
        limit=None,
    )


@patch("graflo.hq.graph_engine.ConnectionManager.open_read_connection")
@patch("graflo.hq.graph_engine.Sanitizer.sanitize_manifest")
def test_infer_schema_from_graph(mock_sanitize, mock_open) -> None:
    mock_conn = MagicMock()
    mock_conn.introspect_graph_schema.return_value = _sample_schema()
    mock_open.return_value = mock_conn
    mock_sanitize.side_effect = lambda m: m

    source = MagicMock(spec=DBConfig)
    source.connection_type = DBType.NEO4J

    engine = GraphEngine(target_db_flavor=DBType.ARANGO)
    schema = engine.infer_schema_from_graph(source)

    assert schema.metadata.name == "demo"
    mock_conn.close.assert_called_once()


@patch("graflo.hq.graph_engine.ConnectionManager.open_read_connection")
@patch("graflo.hq.graph_engine.Sanitizer.sanitize_manifest")
def test_infer_schema_from_graph_requires_only_introspection(
    mock_sanitize, mock_open
) -> None:
    """It must not demand bulk export, which is a strictly stronger claim.

    Requiring export is what limited schema inference to the three backends that
    can dump a whole graph, even though every backend can describe itself.
    """
    mock_conn = MagicMock()
    mock_conn.introspect_graph_schema.return_value = _sample_schema()
    mock_open.return_value = mock_conn
    mock_sanitize.side_effect = lambda m: m

    source = MagicMock(spec=DBConfig)
    source.connection_type = DBType.NEO4J

    GraphEngine(target_db_flavor=DBType.ARANGO).infer_schema_from_graph(source)

    assert (
        mock_open.call_args.kwargs["require"]
        is ConnectionCapability.SCHEMA_INTROSPECTION
    )


def test_migrate_graph_moves_vertices_and_edges_between_file_backends(
    tmp_path,
) -> None:
    """The whole move, with no database: seed one file backend, migrate, read back."""
    from graflo.connections.graflo_backend import GraFloBackendConfig
    from graflo.db.manager import ConnectionManager

    schema = _sample_schema()
    schema.core_schema.edge_config = EdgeConfig(
        edges=[Edge(source="person", target="person", relation="knows")]
    )
    source = GraFloBackendConfig(output_dir=tmp_path / "source")
    target = GraFloBackendConfig(output_dir=tmp_path / "target")
    with ConnectionManager(connection_config=source) as conn:
        conn.init_db(schema, recreate_schema=True)
        conn.upsert_docs_batch(
            [{"id": "1", "name": "Alice"}, {"id": "2", "name": "Bob"}],
            "person",
            match_keys=["id"],
        )
        conn.insert_edges_batch(
            [[{"id": "1"}, {"id": "2"}, {}]],
            "person",
            "person",
            "knows",
            match_keys_source=("id",),
            match_keys_target=("id",),
        )

    GraphEngine(target_db_flavor=DBType.GRAFLO_BACKEND).migrate_graph(
        source, target, recreate_schema=True
    )

    with ConnectionManager(connection_config=target) as conn:
        people = conn.fetch_all_docs("person")
        edges = conn.fetch_all_edges("person", "person", "knows")
    assert sorted(doc["name"] for doc in people) == ["Alice", "Bob"]
    assert len(edges) == 1


def _lifted_source(tmp_path):
    """A file backend holding a lifted graph: Alice in zone 1, Bob in zone 2."""
    import asyncio

    from graflo.architecture.contract.ingestion import IngestionModel
    from graflo.connections.graflo_backend import GraFloBackendConfig
    from graflo.db.manager import ConnectionManager
    from graflo.hq.db_writer import DBWriter
    from test.access_lift import lift_access

    schema = _sample_schema()
    schema.core_schema.edge_config = EdgeConfig(
        edges=[Edge(source="person", target="person", relation="knows")]
    )
    schema = lift_access(schema)
    source = GraFloBackendConfig(output_dir=tmp_path / "source")
    with ConnectionManager(connection_config=source) as conn:
        conn.init_db(schema, recreate_schema=True)
    model = IngestionModel(resources=[])
    model.finish_init(schema.core_schema)
    for key, name, zone in (("1", "Alice", 1), ("2", "Bob", 2)):
        asyncio.run(
            DBWriter(schema=schema, ingestion_model=model).write(
                GraphContainer(vertices={"person": [{"id": key, "name": name}]}),
                source,
                None,
                stamp={"access_zones": [zone]},
            )
        )
    return schema, source


def test_a_migration_copies_every_label_and_keeps_the_field_reserved(tmp_path):
    from graflo.connections.graflo_backend import GraFloBackendConfig
    from graflo.db.manager import ConnectionManager

    _schema, source = _lifted_source(tmp_path)
    target = GraFloBackendConfig(output_dir=tmp_path / "target")

    GraphEngine(target_db_flavor=DBType.GRAFLO_BACKEND).migrate_graph(
        source, target, recreate_schema=True
    )

    with ConnectionManager(connection_config=target) as conn:
        zones = {d["id"]: d["access_zones"] for d in conn.fetch_all_docs("person")}
        stored = conn.introspect_graph_schema()
    assert zones == {"1": [1], "2": [2]}
    (field,) = [
        f
        for f in stored.core_schema.vertex_config.properties("person")
        if f.name == "access_zones"
    ]
    assert field.reserved


def test_an_unmarked_label_in_an_introspected_schema_is_refused(tmp_path):
    from graflo.connections.graflo_backend import GraFloBackendConfig
    from graflo.db.manager import ConnectionManager

    governed, source = _lifted_source(tmp_path)
    target = GraFloBackendConfig(output_dir=tmp_path / "target")
    unmarked = governed.model_copy(deep=True)
    for vertex in unmarked.core_schema.vertex_config.vertices:
        for field in vertex.properties:
            field.reserved = False
    engine = GraphEngine(target_db_flavor=DBType.GRAFLO_BACKEND)

    with (
        patch.object(
            GraphEngine,
            "_introspect_and_export_from_graph",
            return_value=(unmarked, GraphContainer()),
        ),
        pytest.raises(ValueError, match=r"person\.access_zones"),
    ):
        engine.migrate_graph(source, target, recreate_schema=True)

    engine.migrate_graph(source, target, recreate_schema=True, schema=governed)
    with ConnectionManager(connection_config=target) as conn:
        zones = {d["id"]: d["access_zones"] for d in conn.fetch_all_docs("person")}
    assert zones == {"1": [1], "2": [2]}
