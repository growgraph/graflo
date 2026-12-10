"""Tests for PostgreSQL schema inference functionality.

This module tests the schema inference capabilities, including:
- GraphEngine.infer_schema_from_postgres() method
- Vertex and edge detection
- Property type mapping
- Resource creation
"""

from unittest.mock import patch

from graflo.architecture.contract.manifest import GraphManifest
from graflo.connections.onto import PostgresConfig
from graflo.connections.provider import InMemoryConnectionProvider, connector_config
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.resource_mapper import ResourceMapper
from graflo.onto import DBType


def _assert_full_bindings_contract(manifest: GraphManifest) -> None:
    bindings = manifest.require_bindings()
    ingestion_model = manifest.require_ingestion_model()

    resource_names = {resource.name for resource in ingestion_model.resources}
    assert len(bindings.connectors) > 0, "Bindings should include inferred connectors"
    assert len(bindings.resource_connector) > 0, (
        "Bindings should include resource_connector mappings"
    )
    assert len(bindings.connector_connection) > 0, (
        "Bindings should include connector_connection mappings"
    )

    mapped_resources = set()
    for mapping in bindings.resource_connector:
        if isinstance(mapping, dict):
            resource_name = mapping.get("resource")
        else:
            resource_name = mapping.resource
        if isinstance(resource_name, str):
            mapped_resources.add(resource_name)
    assert resource_names.issubset(mapped_resources), (
        "Each inferred resource should have a resource_connector mapping"
    )

    for resource_name in resource_names:
        connectors = bindings.get_connectors_for_resource(resource_name)
        assert connectors, (
            f"Expected at least one connector for resource {resource_name}"
        )
        for connector in connectors:
            conn_proxy = bindings.get_conn_proxy_for_connector(connector)
            assert conn_proxy == "postgres_source", (
                f"Expected postgres_source proxy for {resource_name}, got {conn_proxy}"
            )


def test_infer_schema_from_postgres(conn_conf, load_mock_schema):
    """Test that infer_schema_from_postgres correctly infers schema from PostgreSQL."""
    _ = load_mock_schema  # Ensure schema is loaded

    engine = GraphEngine(target_db_flavor=DBType.ARANGO)
    manifest = engine.infer_manifest(conn_conf, schema_name="public")
    schema = manifest.require_schema()
    ingestion_model = manifest.require_ingestion_model()

    # Verify schema structure
    assert schema is not None
    assert schema.core_schema.vertex_config is not None
    assert schema.core_schema.edge_config is not None
    assert schema.metadata is not None

    # Check vertex tables (users, products)
    vertex_names = [v.name for v in schema.core_schema.vertex_config.vertices]
    assert "users" in vertex_names, f"Expected 'users' in vertices, got {vertex_names}"
    assert "products" in vertex_names, (
        f"Expected 'products' in vertices, got {vertex_names}"
    )

    # Check edge tables (purchases, follows)
    # Edge objects are accessed via _edges_map, which uses edge_id (source, target, relation) as key
    edge_ids = list(schema.core_schema.edge_config._edges_map.keys())
    # Find edges by checking source/target combinations
    purchases_found = any(
        e.source == "users" and e.target == "products"
        for e in schema.core_schema.edge_config._edges_map.values()
    )
    follows_found = any(
        e.source == "users" and e.target == "users"
        for e in schema.core_schema.edge_config._edges_map.values()
    )
    assert purchases_found, (
        f"Expected purchases edge (users -> products), got edges: {edge_ids}"
    )
    assert follows_found, (
        f"Expected follows edge (users -> users), got edges: {edge_ids}"
    )

    # Verify users vertex properties
    users_vertex = next(
        v for v in schema.core_schema.vertex_config.vertices if v.name == "users"
    )
    field_names = [f.name for f in users_vertex.properties]
    assert "id" in field_names, f"Expected 'id' in users fields, got {field_names}"
    assert "name" in field_names, f"Expected 'name' in users fields, got {field_names}"
    assert "email" in field_names, (
        f"Expected 'email' in users fields, got {field_names}"
    )

    # Verify property types (id should be INT, name/email should be STRING)
    id_field = next(f for f in users_vertex.properties if f.name == "id")
    assert id_field.type is not None, "id field should have a type"
    assert id_field.type == "INT", f"Expected id type to be INT, got {id_field.type}"

    name_field = next(f for f in users_vertex.properties if f.name == "name")
    assert name_field.type is not None, "name field should have a type"
    assert name_field.type == "STRING", (
        f"Expected name type to be STRING, got {name_field.type}"
    )

    # Verify datetime property type (created_at should be DATETIME)
    created_at_field = next(
        (f for f in users_vertex.properties if f.name == "created_at"), None
    )
    if created_at_field:
        assert created_at_field.type is not None, "created_at field should have a type"
        assert created_at_field.type == "DATETIME", (
            f"Expected created_at type to be DATETIME, got {created_at_field.type}"
        )

    # Verify purchases edge structure
    purchases_edge = next(
        (
            e
            for e in schema.core_schema.edge_config._edges_map.values()
            if e.source == "users" and e.target == "products"
        ),
        None,
    )
    assert purchases_edge is not None, "purchases edge should exist"
    assert purchases_edge.source == "users", (
        f"Expected purchases.source to be 'users', got {purchases_edge.source}"
    )
    assert purchases_edge.target == "products", (
        f"Expected purchases.target to be 'products', got {purchases_edge.target}"
    )

    # Verify edge has weight configuration if applicable
    # (purchases might have quantity or price as weight)
    if purchases_edge.properties:
        assert len(purchases_edge.properties) > 0, (
            "purchases edge should have attribute fields"
        )

    # Verify resources were created
    assert len(ingestion_model.resources) > 0, "IngestionModel should have resources"
    resource_names = [r.name for r in ingestion_model.resources]
    assert "users" in resource_names, f"Expected 'users' resource, got {resource_names}"
    assert "products" in resource_names, (
        f"Expected 'products' resource, got {resource_names}"
    )
    assert "purchases" in resource_names, (
        f"Expected 'purchases' resource, got {resource_names}"
    )
    assert "follows" in resource_names, (
        f"Expected 'follows' resource, got {resource_names}"
    )
    _assert_full_bindings_contract(manifest)
    assert isinstance(engine.connection_provider, InMemoryConnectionProvider)
    bindings = manifest.require_bindings()
    for resource in ("users", "products"):
        (connector,) = bindings.get_connectors_for_resource(resource)
        connector_config(
            connector, bindings, engine.connection_provider, PostgresConfig
        )

    # Verify resource actors
    users_resource = next(r for r in ingestion_model.resources if r.name == "users")
    assert users_resource.pipeline is not None, "users resource should have pipeline"
    assert len(users_resource.pipeline) > 0, (
        "users resource should have at least one actor"
    )

    purchases_resource = next(
        r for r in ingestion_model.resources if r.name == "purchases"
    )
    assert purchases_resource.pipeline is not None, (
        "purchases resource should have pipeline"
    )
    assert len(purchases_resource.pipeline) > 0, (
        "purchases resource should have at least one actor"
    )

    print("\n" + "=" * 80)
    print("Schema Inference Results:")
    print("=" * 80)
    print(f"\nVertices ({len(schema.core_schema.vertex_config.vertices)}):")
    for v in schema.core_schema.vertex_config.vertices:
        property_types = ", ".join(
            [f"{f.name}:{f.type if f.type else 'None'}" for f in v.properties[:5]]
        )
        print(f"  - {v.name}: {property_types}...")

    print(f"\nEdges ({len(schema.core_schema.edge_config._edges_map)}):")
    for edge_id, e in schema.core_schema.edge_config._edges_map.items():
        weights_info = ""
        if e.properties:
            weight_count = len(e.properties)
            weights_info = f" (properties: {weight_count})"
        relation_info = f" [{e.relation}]" if e.relation else ""
        print(f"  - {edge_id}: {e.source} -> {e.target}{relation_info}{weights_info}")

    print(f"\nResources ({len(ingestion_model.resources)}):")
    for r in ingestion_model.resources:
        actor_types = [type(a).__name__ for a in r.pipeline]
        print(f"  - {r.name} (actors: {', '.join(actor_types)})")

    print("=" * 80)


def test_infer_schema_returns_manifest(conn_conf, load_mock_schema):
    """Test that infer_schema returns a GraphManifest with inferred blocks."""
    _ = load_mock_schema  # Ensure schema is loaded

    engine = GraphEngine(target_db_flavor=DBType.ARANGO)
    manifest = engine.infer_manifest(conn_conf, schema_name="public")

    assert isinstance(manifest, GraphManifest)
    schema = manifest.require_schema()
    ingestion_model = manifest.require_ingestion_model()

    assert schema.metadata.name == "public"
    assert len(schema.core_schema.vertex_config.vertices) > 0
    assert len(ingestion_model.resources) > 0
    _assert_full_bindings_contract(manifest)


def test_infer_schema_with_pg_catalog_fallback(conn_conf, load_mock_schema):
    """Test that schema inference works correctly when using pg_catalog fallback methods.

    This test simulates a scenario where information_schema is unavailable or unreliable,
    forcing the use of pg_catalog fallback methods. It verifies that the complete schema
    inference pipeline (from PostgreSQL schema to graflo Schema) works correctly
    using only pg_catalog methods.
    """
    _ = load_mock_schema  # Ensure schema is loaded

    # Mock the _check_information_schema_reliable method to return False
    # This forces the use of pg_catalog fallback throughout the introspection process
    # Since infer_schema() creates its own connection, we need to patch the class method
    from graflo.db.postgres import PostgresConnection

    with patch.object(
        PostgresConnection, "_check_information_schema_reliable", return_value=False
    ):
        # Test that infer_schema_from_postgres works with pg_catalog fallback
        engine = GraphEngine(target_db_flavor=DBType.ARANGO)
        manifest = engine.infer_manifest(conn_conf, schema_name="public")
        schema = manifest.require_schema()
        ingestion_model = manifest.require_ingestion_model()

        # Verify schema structure
        assert schema is not None, "Schema should be inferred"
        assert schema.core_schema.vertex_config is not None, (
            "Schema should have vertex_config"
        )
        assert schema.core_schema.edge_config is not None, (
            "Schema should have edge_config"
        )
        assert schema.metadata is not None, "Schema should have metadata"
        assert schema.metadata.name == "public", (
            f"Expected schema name 'public', got {schema.metadata.name}"
        )

        # Check vertex tables (users, products) - should be detected correctly via pg_catalog
        vertex_names = [v.name for v in schema.core_schema.vertex_config.vertices]
        assert "users" in vertex_names, (
            f"Expected 'users' in vertices when using pg_catalog, got {vertex_names}"
        )
        assert "products" in vertex_names, (
            f"Expected 'products' in vertices when using pg_catalog, got {vertex_names}"
        )
        assert len(vertex_names) == 2, (
            f"Expected 2 vertices when using pg_catalog, got {len(vertex_names)}"
        )

        # Check edge tables (purchases, follows) - should be detected correctly via pg_catalog
        edge_ids = list(schema.core_schema.edge_config._edges_map.keys())
        # Purchases edge can be in either direction (users -> products or products -> users)
        purchases_found = any(
            (e.source == "users" and e.target == "products")
            or (e.source == "products" and e.target == "users")
            for e in schema.core_schema.edge_config._edges_map.values()
        )
        follows_found = any(
            e.source == "users" and e.target == "users"
            for e in schema.core_schema.edge_config._edges_map.values()
        )
        assert purchases_found, (
            f"Expected purchases edge (users <-> products) when using pg_catalog, "
            f"got edges: {edge_ids}"
        )
        assert follows_found, (
            f"Expected follows edge (users -> users) when using pg_catalog, "
            f"got edges: {edge_ids}"
        )

        # Verify users vertex properties - should be correctly inferred via pg_catalog
        users_vertex = next(
            v for v in schema.core_schema.vertex_config.vertices if v.name == "users"
        )
        field_names = [f.name for f in users_vertex.properties]
        assert "id" in field_names, (
            f"Expected 'id' in users fields when using pg_catalog, got {field_names}"
        )
        assert "name" in field_names, (
            f"Expected 'name' in users fields when using pg_catalog, got {field_names}"
        )
        assert "email" in field_names, (
            f"Expected 'email' in users fields when using pg_catalog, got {field_names}"
        )

        # Verify property types - should be correctly mapped via pg_catalog
        id_field = next(f for f in users_vertex.properties if f.name == "id")
        assert id_field.type is not None, (
            "id field should have a type when using pg_catalog"
        )
        assert id_field.type == "INT", (
            f"Expected id type to be INT when using pg_catalog, got {id_field.type}"
        )

        name_field = next(f for f in users_vertex.properties if f.name == "name")
        assert name_field.type is not None, (
            "name field should have a type when using pg_catalog"
        )
        assert name_field.type == "STRING", (
            f"Expected name type to be STRING when using pg_catalog, got {name_field.type}"
        )

        # Verify purchases edge structure - should be correctly inferred via pg_catalog
        # Edge direction can vary, but should connect users and products
        purchases_edge = next(
            (
                e
                for e in schema.core_schema.edge_config._edges_map.values()
                if (e.source == "users" and e.target == "products")
                or (e.source == "products" and e.target == "users")
            ),
            None,
        )
        assert purchases_edge is not None, (
            "purchases edge should exist when using pg_catalog"
        )
        assert purchases_edge.source in ["users", "products"], (
            f"Expected purchases.source to be 'users' or 'products' when using pg_catalog, "
            f"got {purchases_edge.source}"
        )
        assert purchases_edge.target in ["users", "products"], (
            f"Expected purchases.target to be 'users' or 'products' when using pg_catalog, "
            f"got {purchases_edge.target}"
        )
        assert purchases_edge.source != purchases_edge.target, (
            "purchases edge should connect different tables"
        )

        # Verify resources were created - should work correctly via pg_catalog
        assert len(ingestion_model.resources) > 0, (
            "IngestionModel should have resources when using pg_catalog"
        )
        resource_names = [r.name for r in ingestion_model.resources]
        assert "users" in resource_names, (
            f"Expected 'users' resource when using pg_catalog, got {resource_names}"
        )
        assert "products" in resource_names, (
            f"Expected 'products' resource when using pg_catalog, got {resource_names}"
        )
        assert "purchases" in resource_names, (
            f"Expected 'purchases' resource when using pg_catalog, got {resource_names}"
        )
        assert "follows" in resource_names, (
            f"Expected 'follows' resource when using pg_catalog, got {resource_names}"
        )

        # Verify resource actors - should be correctly created via pg_catalog
        users_resource = next(r for r in ingestion_model.resources if r.name == "users")
        assert users_resource.pipeline is not None, (
            "users resource should have pipeline when using pg_catalog"
        )
        assert len(users_resource.pipeline) > 0, (
            "users resource should have at least one actor when using pg_catalog"
        )

        purchases_resource = next(
            r for r in ingestion_model.resources if r.name == "purchases"
        )
        assert purchases_resource.pipeline is not None, (
            "purchases resource should have pipeline when using pg_catalog"
        )
        assert len(purchases_resource.pipeline) > 0, (
            "purchases resource should have at least one actor when using pg_catalog"
        )
        _assert_full_bindings_contract(manifest)

        print("\n" + "=" * 80)
        print("Schema Inference Results (using pg_catalog fallback):")
        print("=" * 80)
        print(f"\nVertices ({len(schema.core_schema.vertex_config.vertices)}):")
        for v in schema.core_schema.vertex_config.vertices:
            property_types = ", ".join(
                [f"{f.name}:{f.type if f.type else 'None'}" for f in v.properties[:5]]
            )
            print(f"  - {v.name}: {property_types}...")

        print(f"\nEdges ({len(schema.core_schema.edge_config._edges_map)}):")
        for edge_id, e in schema.core_schema.edge_config._edges_map.items():
            weights_info = ""
            if e.properties:
                weight_count = len(e.properties)
                weights_info = f" (properties: {weight_count})"
            relation_info = f" [{e.relation}]" if e.relation else ""
            print(
                f"  - {edge_id}: {e.source} -> {e.target}{relation_info}{weights_info}"
            )

        print(f"\nResources ({len(ingestion_model.resources)}):")
        for r in ingestion_model.resources:
            actor_types = [type(a).__name__ for a in r.pipeline]
            print(f"  - {r.name} (actors: {', '.join(actor_types)})")

        print("=" * 80)


def test_infer_manifest_pruning_drops_stale_resource_connector_refs(
    conn_conf, load_mock_schema
):
    """Discarded-vertex pruning should remove now-invalid resource_connector refs."""
    _ = load_mock_schema
    engine = GraphEngine(target_db_flavor=DBType.ARANGO)
    original_method = ResourceMapper.create_bindings_with_provider_from_introspection

    def _inject_stale_mapping(self, *args, **kwargs):
        bindings, provider = original_method(self, *args, **kwargs)
        # Simulate stale contract data that may survive prune filtering.
        bindings.resource_connector.append({"resource": "users", "connector": "bla"})
        return bindings, provider

    with patch.object(
        ResourceMapper,
        "create_bindings_with_provider_from_introspection",
        autospec=True,
        side_effect=_inject_stale_mapping,
    ):
        manifest = engine.infer_manifest(
            conn_conf,
            schema_name="public",
            discard_disconnected_vertices=True,
        )

    bindings = manifest.require_bindings()
    for mapping in bindings.resource_connector:
        connector_ref = (
            mapping["connector"] if isinstance(mapping, dict) else mapping.connector
        )
        assert connector_ref != "bla", (
            "Stale connector refs should be filtered before bindings validation"
        )
