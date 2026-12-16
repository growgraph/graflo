from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from graflo.architecture.contract.ingestion import IngestionModel
from graflo.architecture.graph_types import GraphContainer
from graflo.architecture.schema import (
    CoreSchema,
    GraphMetadata,
    Schema,
)
from graflo.architecture.schema.database_features import DatabaseProfile
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.vertex import Property, Vertex, VertexConfig
from graflo.connections.onto import (
    ArangoConfig,
    NebulaConfig,
    Neo4jConfig,
    PostgresConfig,
    TigergraphConfig,
)
from graflo.hq.db_writer import DBWriter
from graflo.hq.endpoint_resolve import AmbiguousEndpointError
from graflo.hq.write_prepare import mint_identities
from graflo.onto import DBType
from test.access_lift import lift_access


class _FakeDB:
    def __init__(self):
        self.upsert_calls: list[tuple[list[dict], str, list[str]]] = []

    def upsert_docs_batch(self, docs, class_name, match_keys, **kwargs):
        self.upsert_calls.append((docs, class_name, list(match_keys)))


class _FakeConnectionManager:
    db = _FakeDB()

    def __init__(self, connection_config):
        self.connection_config = connection_config

    def __enter__(self):
        return self.db

    def __exit__(self, exc_type, exc, tb):
        return False


def _build_schema() -> Schema:
    vertex_config = VertexConfig(
        vertices=[
            Vertex(name="blank_v", properties=[], identity=[], blank=True),
            Vertex(name="target_v", properties=[Property(name="id")], identity=["id"]),
        ],
    )
    edge_config = EdgeConfig(edges=[Edge(source="blank_v", target="target_v")])
    schema = Schema(
        metadata=GraphMetadata(name="test"),
        core_schema=CoreSchema(vertex_config=vertex_config, edge_config=edge_config),
        db_profile=DatabaseProfile(db_flavor=DBType.NEO4J),
    )
    return schema


def _build_ingestion_model(schema: Schema) -> IngestionModel:
    ingestion_model = IngestionModel(resources=[])
    ingestion_model.finish_init(schema.core_schema)
    return ingestion_model


def test_push_vertices_blank_uses_python_generated_identity(monkeypatch):
    schema = _build_schema()
    writer = DBWriter(
        schema=schema,
        ingestion_model=_build_ingestion_model(schema),
        dry=False,
        max_concurrent=1,
    )
    gc = GraphContainer(vertices={"blank_v": [{}]}, edges={}, linear=[])

    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _FakeConnectionManager)

    conn_conf = ArangoConfig(uri="http://localhost:8529", username="root", password="x")
    asyncio.run(writer._push_vertices(gc, conn_conf))

    assert "_key" in gc.vertices["blank_v"][0]
    assert isinstance(gc.vertices["blank_v"][0]["_key"], str)
    assert gc.vertices["blank_v"][0]["_key"]


def test_a_blank_vertex_mirrors_an_identity_it_already_carries(monkeypatch):
    schema = _build_schema()
    writer = DBWriter(schema=schema, ingestion_model=_build_ingestion_model(schema))
    gc = GraphContainer(vertices={"blank_v": [{"id": "b-1"}]}, edges={}, linear=[])

    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _FakeConnectionManager)
    conn_conf = ArangoConfig(uri="http://localhost:8529", username="root", password="x")
    asyncio.run(writer._push_vertices(gc, conn_conf))

    assert gc.vertices["blank_v"][0] == {"id": "b-1", "_key": "b-1"}


def _assigned_writer(identity: list[str], extra: tuple[str, ...] = ()) -> DBWriter:
    vertex_config = VertexConfig(
        vertices=[
            Vertex(
                name="event",
                properties=[Property(name=name) for name in [*identity, *extra]],
                identity=identity,
                assigned=True,
            )
        ],
    )
    schema = Schema(
        metadata=GraphMetadata(name="test"),
        core_schema=CoreSchema(vertex_config=vertex_config, edge_config=EdgeConfig()),
        db_profile=DatabaseProfile(db_flavor=DBType.NEO4J),
    )
    return DBWriter(schema=schema, ingestion_model=_build_ingestion_model(schema))


@pytest.mark.parametrize(
    ("identity", "conn_conf", "default_field", "own_kept"),
    [
        (
            [],
            ArangoConfig(uri="http://localhost:8529", username="root", password="x"),
            "_key",
            False,
        ),
        (
            ["uid"],
            Neo4jConfig(uri="bolt://localhost:7687", username="u", password="p"),
            "id",
            True,
        ),
    ],
)
def test_an_assigned_vertex_mirrors_its_uuid_into_the_default_key(
    identity, conn_conf, default_field, own_kept
):
    """ArangoDB's ``_key`` is always derived from the identity; ``id`` is never overwritten.

    Off ArangoDB the copy goes into ``id`` only because the vertex declares it.
    """
    extra = ("id",) if default_field == "id" else ()
    writer = _assigned_writer(identity, extra)
    (preferred,) = writer.schema.core_schema.vertex_config.identity_properties("event")
    kept = "00000000-0000-4000-8000-000000000001"
    docs: list[dict] = [{}, {preferred: kept, default_field: "own"}]

    mint_identities(writer.context(conn_conf), "event", docs)

    assert docs[0][default_field] == docs[0][preferred]
    assert docs[1] == {preferred: kept, default_field: "own" if own_kept else kept}


def test_an_assigned_vertex_without_a_declared_id_gets_none():
    writer = _assigned_writer(["uid"])
    conn_conf = Neo4jConfig(uri="bolt://localhost:7687", username="u", password="p")
    docs: list[dict] = [{}]

    mint_identities(writer.context(conn_conf), "event", docs)

    assert docs[0]["uid"]
    assert "id" not in docs[0]


def _digest_writer(properties: list[str]) -> DBWriter:
    """A hash-keyed vertex whose digest is stored in ``uid``, not ``id``."""
    vertex_config = VertexConfig(
        vertices=[
            Vertex(
                name="software",
                properties=[
                    Property(name=name, type="STRING" if name == "serial" else None)
                    for name in properties
                ],
                identity=["uid"],
                hash_identity_properties=["serial"],
            )
        ],
    )
    schema = Schema(
        metadata=GraphMetadata(name="test"),
        core_schema=CoreSchema(vertex_config=vertex_config, edge_config=EdgeConfig()),
        db_profile=DatabaseProfile(db_flavor=DBType.NEO4J),
    )
    return DBWriter(schema=schema, ingestion_model=_build_ingestion_model(schema))


@pytest.mark.parametrize(
    "conn_conf",
    [
        TigergraphConfig(uri="http://localhost:9000", username="u", password="p"),
        Neo4jConfig(uri="bolt://localhost:7687", username="u", password="p"),
    ],
)
def test_a_renamed_digest_field_adds_no_undeclared_id(conn_conf):
    """A strict-schema backend rejects an attribute its vertex type lacks."""
    writer = _digest_writer(["serial"])
    docs: list[dict] = [{"serial": "S-1"}]

    mint_identities(writer.context(conn_conf), "software", docs)

    assert docs[0]["uid"]
    assert "id" not in docs[0]


def test_a_declared_id_receives_the_renamed_digest():
    writer = _digest_writer(["serial", "id"])
    conn_conf = TigergraphConfig(
        uri="http://localhost:9000", username="u", password="p"
    )
    docs: list[dict] = [{"serial": "S-1"}, {"serial": "S-2", "id": "own"}]

    mint_identities(writer.context(conn_conf), "software", docs)

    assert docs[0]["id"] == docs[0]["uid"]
    assert docs[1]["id"] == "own"


def test_max_concurrent_bounds_concurrent_write_calls(monkeypatch):
    """One writer instance serves sibling in-flight batches; the semaphore is
    shared, so max_concurrent bounds DB operations across all of them."""
    schema = _build_schema()
    writer = DBWriter(
        schema=schema,
        ingestion_model=_build_ingestion_model(schema),
        dry=False,
        max_concurrent=1,
    )

    state = {"active": 0, "high_water": 0}

    class _CountingDB(_FakeDB):
        def upsert_docs_batch(self, docs, class_name, match_keys, **kwargs):
            state["active"] += 1
            state["high_water"] = max(state["high_water"], state["active"])
            try:
                import time

                time.sleep(0.02)
                super().upsert_docs_batch(docs, class_name, match_keys, **kwargs)
            finally:
                state["active"] -= 1

    class _CountingConnectionManager(_FakeConnectionManager):
        db = _CountingDB()

    monkeypatch.setattr(
        "graflo.hq.db_writer.ConnectionManager", _CountingConnectionManager
    )
    conn_conf = Neo4jConfig(uri="bolt://localhost:7687", username="u", password="p")

    def _gc() -> GraphContainer:
        return GraphContainer(
            vertices={"target_v": [{"id": "a"}], "blank_v": [{}]},
            edges={},
            linear=[],
        )

    async def _two_concurrent_writes() -> None:
        await asyncio.gather(
            writer._push_vertices(_gc(), conn_conf),
            writer._push_vertices(_gc(), conn_conf),
        )

    asyncio.run(_two_concurrent_writes())
    assert state["high_water"] == 1


def _high_water_of_concurrent_writes(
    monkeypatch, conn_conf, max_concurrent: int
) -> int:
    schema = _build_schema()
    writer = DBWriter(
        schema=schema,
        ingestion_model=_build_ingestion_model(schema),
        max_concurrent=max_concurrent,
    )
    state = {"active": 0, "high_water": 0}

    class _SlowDB(_FakeDB):
        def upsert_docs_batch(self, docs, class_name, match_keys, **kwargs):
            import time

            state["active"] += 1
            state["high_water"] = max(state["high_water"], state["active"])
            time.sleep(0.02)
            state["active"] -= 1

    class _SlowConnectionManager(_FakeConnectionManager):
        db = _SlowDB()

    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _SlowConnectionManager)

    async def _writes() -> None:
        await asyncio.gather(
            *(
                # Two vertex types, so no per-collection lock serializes them.
                writer._push_vertices(
                    GraphContainer(
                        vertices={"target_v": [{"id": str(n)}], "blank_v": [{}]},
                        edges={},
                        linear=[],
                    ),
                    conn_conf,
                )
                for n in range(2)
            )
        )

    asyncio.run(_writes())
    return state["high_water"]


def test_the_file_backend_keeps_its_concurrency(monkeypatch, tmp_path):
    from graflo.connections.graph_tables import GraphTablesConfig

    conn_conf = GraphTablesConfig(root=tmp_path)

    assert _high_water_of_concurrent_writes(monkeypatch, conn_conf, 4) > 1


def test_other_targets_keep_their_concurrency(monkeypatch):
    conn_conf = ArangoConfig(uri="http://localhost:8529", username="root", password="x")

    assert _high_water_of_concurrent_writes(monkeypatch, conn_conf, 4) > 1


# -- write slots: per-relation locks and connection reuse -----------------------

_NEO4J = Neo4jConfig(uri="bolt://localhost:7687", username="u", password="p")


def _two_relation_writer(max_concurrent: int) -> DBWriter:
    vertex_config = VertexConfig(
        vertices=[
            Vertex(name="a", properties=[Property(name="id")], identity=["id"]),
            Vertex(name="b", properties=[Property(name="id")], identity=["id"]),
        ],
    )
    edge_config = EdgeConfig(
        edges=[
            Edge(source="a", target="b", relation="x"),
            Edge(source="a", target="b", relation="y"),
        ]
    )
    schema = Schema(
        metadata=GraphMetadata(name="test"),
        core_schema=CoreSchema(vertex_config=vertex_config, edge_config=edge_config),
        db_profile=DatabaseProfile(db_flavor=DBType.NEO4J),
    )
    return DBWriter(
        schema=schema,
        ingestion_model=_build_ingestion_model(schema),
        max_concurrent=max_concurrent,
    )


def _edges(*relations: str) -> GraphContainer:
    return GraphContainer(
        vertices={},
        edges={("a", "b", r): [({"id": "1"}, {"id": "2"}, {})] for r in relations},
        linear=[],
    )


class _SlowWritesDB:
    """Records how many writes overlap, vertex and edge alike."""

    def __init__(self):
        self.active = 0
        self.high_water = 0
        self.events: list[str] = []

    def _write(self, kind: str) -> None:
        import time

        self.active += 1
        self.high_water = max(self.high_water, self.active)
        self.events.append(f"start {kind}")
        time.sleep(0.05)
        self.events.append(f"end {kind}")
        self.active -= 1

    def upsert_docs_batch(self, docs, class_name, match_keys, **kwargs):
        self._write("vertex")

    def insert_edges_batch(self, **kwargs):
        self._write("edge")


def _slow_manager(
    db: Any,
    opened: list[int] | None = None,
    closed: list[int] | None = None,
) -> type:
    class _Manager:
        def __init__(self, connection_config):
            pass

        def __enter__(self):
            if opened is not None:
                opened.append(1)
            return db

        def __exit__(self, exc_type, exc, tb):
            if closed is not None:
                closed.append(1)
            return False

    return _Manager


def test_distinct_relations_write_in_parallel_on_cypher_targets(monkeypatch):
    """The per-collection lock guards one relation, not every relation."""
    writer = _two_relation_writer(max_concurrent=4)
    db = _SlowWritesDB()
    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _slow_manager(db))

    asyncio.run(writer._push_edges(_edges("x", "y"), _NEO4J))

    assert db.high_water == 2


def test_a_writer_waiting_on_a_lock_does_not_hold_a_slot(monkeypatch):
    """Writes to one relation queue on its lock; a vertex write takes the free
    slot at once instead of waiting behind a queued edge write."""
    writer = _two_relation_writer(max_concurrent=2)
    db = _SlowWritesDB()
    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _slow_manager(db))
    vertices = GraphContainer(vertices={"a": [{"id": "1"}]}, edges={}, linear=[])

    async def _vertices_once_edges_queue() -> None:
        await asyncio.sleep(0.01)
        await writer._push_vertices(vertices, _NEO4J)

    async def _writes() -> None:
        await asyncio.gather(
            writer._push_edges(_edges("x"), _NEO4J),
            writer._push_edges(_edges("x"), _NEO4J),
            _vertices_once_edges_queue(),
        )

    asyncio.run(_writes())

    assert db.events.index("start vertex") < db.events.index("end edge")


def test_a_writer_run_opens_at_most_max_concurrent_connections(monkeypatch):
    writer = _two_relation_writer(max_concurrent=2)
    db = _SlowWritesDB()
    opened: list[int] = []
    monkeypatch.setattr(
        "graflo.hq.db_writer.ConnectionManager", _slow_manager(db, opened)
    )
    vertices = GraphContainer(
        vertices={"a": [{"id": "1"}], "b": [{"id": "2"}]}, edges={}, linear=[]
    )

    async def _batches() -> None:
        for _ in range(3):
            await writer._push_vertices(vertices, _NEO4J)
            await writer._push_edges(_edges("x", "y"), _NEO4J)

    asyncio.run(_batches())
    writer.close()

    assert 0 < len(opened) <= 2


# -- extra weights: stored vertex properties copied onto a document's edges ---------


def _employment_schema() -> Schema:
    return Schema.model_validate(
        {
            "metadata": {"name": "hr"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {"name": "person", "properties": ["id"], "identity": ["id"]},
                        {"name": "org", "properties": ["id"], "identity": ["id"]},
                        {
                            "name": "contract",
                            "properties": ["id", "grade"],
                            "identity": ["id"],
                        },
                    ]
                },
                "edge_config": {
                    "edges": [
                        {"source": "person", "target": "org", "relation": "works_at"}
                    ]
                },
            },
            "db_profile": {"db_flavor": "neo4j"},
        }
    )


def _employment_model(schema: Schema) -> IngestionModel:
    model = IngestionModel.model_validate(
        {
            "resources": [
                {
                    "name": "employments",
                    "pipeline": [
                        {"vertex": "person", "from": {"id": "person"}},
                        {"vertex": "org", "from": {"id": "org"}},
                        {"vertex": "contract", "from": {"id": "contract"}},
                        {
                            "edge": {
                                "from": "person",
                                "to": "org",
                                "relation": "works_at",
                            }
                        },
                    ],
                    "extra_weights": [
                        {
                            "edge": {
                                "source": "person",
                                "target": "org",
                                "relation": "works_at",
                            },
                            "vertex_weights": [
                                {"name": "contract", "properties": ["grade"]}
                            ],
                        }
                    ],
                    "infer_edges": False,
                }
            ],
            "transforms": [],
        }
    )
    model.finish_init(schema.core_schema)
    return model


class _StoredContracts:
    """A database that holds contracts, with the grades another resource wrote."""

    stored = {"c1": {"id": "c1", "grade": "A"}, "c2": {"id": "c2", "grade": "B"}}

    def resolve_vertices(self, class_name, key_docs, match_keys, return_keys):
        assert (class_name, tuple(match_keys)) == ("contract", ("id",))
        return {
            index: [{key: self.stored[doc["id"]][key] for key in return_keys}]
            for index, doc in enumerate(key_docs)
            if doc.get("id") in self.stored
        }


def test_extra_weights_reach_the_edges_of_the_document_they_belong_to(monkeypatch):
    schema = _employment_schema()
    model = _employment_model(schema)
    runtime = model.fetch_resource("employments")
    writer = DBWriter(schema=schema, ingestion_model=model)

    class _Manager(_FakeConnectionManager):
        db = _StoredContracts()

    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _Manager)
    conn_conf = Neo4jConfig(uri="bolt://localhost:7687", username="u", password="p")

    # The second row has no contract, so contracts and rows do not line up by
    # position; the third names one the database does not hold.
    gc = GraphContainer.from_docs_list(
        [
            runtime({"person": "p1", "org": "o1", "contract": "c2"}),
            runtime({"person": "p2", "org": "o1"}),
            runtime({"person": "p3", "org": "o2", "contract": "c9"}),
            runtime({"person": "p4", "org": "o2", "contract": "c1"}),
        ]
    )

    asyncio.run(writer._enrich_extra_weights(gc, conn_conf, runtime))

    grades = {
        source["id"]: weight.get("contract@grade")
        for source, _, weight in gc.edges[("person", "org", "works_at")]
    }
    assert grades == {"p1": "B", "p2": None, "p3": None, "p4": "A"}


def test_the_cast_keeps_each_documents_entities_only_for_extra_weights():
    """``linear`` is read by ``extra_weights`` alone, so a resource without the
    rule casts without it, and a worker sends none back."""
    from graflo.hq.document_caster import DocumentCaster
    from graflo.hq.ingestion_parameters import IngestionParams

    schema = _employment_schema()
    weighted = _employment_model(schema)
    plain = _employment_model(schema)
    plain.resources[0].extra_weights = []
    plain.finish_init(schema.core_schema)
    rows = [
        {"person": "p1", "org": "o1", "contract": "c1"},
        {"person": "p2", "org": "o2"},
    ]

    def cast(model: IngestionModel) -> GraphContainer:
        result = asyncio.run(
            DocumentCaster(model).cast_batch(
                rows, resource_name="employments", params=IngestionParams()
            )
        )
        return result.graph

    assert weighted.fetch_resource("employments").keeps_linear
    assert len(cast(weighted).linear) == 2
    assert not plain.fetch_resource("employments").keeps_linear
    unweighted = cast(plain)
    assert unweighted.linear == []
    assert unweighted.edges[("person", "org", "works_at")]


def test_an_edge_the_schema_does_not_declare_is_reported_once(caplog):
    schema = _employment_schema()
    writer = DBWriter(schema=schema, ingestion_model=_employment_model(schema))
    conn_conf = Neo4jConfig(uri="bolt://localhost:7687", username="u", password="p")
    undeclared = ("org", "person", "employs")

    def _gc() -> GraphContainer:
        return GraphContainer(
            edges={undeclared: [({"id": "o1"}, {"id": "p1"}, {})]}, linear=[]
        )

    with caplog.at_level("WARNING", logger="graflo.hq.db_writer"):
        asyncio.run(writer._push_edges(_gc(), conn_conf))
        asyncio.run(writer._push_edges(_gc(), conn_conf))

    reports = [r for r in caplog.records if "does not declare" in r.getMessage()]
    assert len(reports) == 1
    assert str(undeclared) in reports[0].getMessage()


# -- attach: records written onto the vertices their secondary identity finds ----


def _pump_schema(flavor: str = "neo4j") -> Schema:
    return Schema.model_validate(
        {
            "metadata": {"name": "plant"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "pump",
                            "properties": ["id", "serial", "site", "tag", "owner"],
                            "identity": ["id"],
                            "secondary_identities": [
                                {"name": "by_serial", "properties": ["serial"]},
                                {"name": "by_site_tag", "properties": ["site", "tag"]},
                            ],
                        },
                        {
                            "name": "probe",
                            "properties": [
                                {"name": "name", "type": "STRING"},
                                "serial",
                                "owner",
                            ],
                            "hash_identity_properties": ["name"],
                            "secondary_identities": [
                                {"name": "by_serial", "properties": ["serial"]}
                            ],
                        },
                    ]
                },
                "edge_config": {"edges": []},
            },
            "db_profile": {"db_flavor": flavor},
        }
    )


def _pump_model(schema: Schema, policy: str = "all") -> IngestionModel:
    model = IngestionModel.model_validate(
        {
            "resources": [
                {
                    "name": "owners",
                    "pipeline": [{"vertex": "pump", "from": {"id": "id"}}],
                },
                {
                    "name": "attach",
                    "pipeline": [
                        {
                            "vertex": "pump",
                            "find": "by_serial",
                            "from": {"serial": "serial", "owner": "owner"},
                        }
                    ],
                },
            ],
            "transforms": [],
            "endpoints_on_ambiguous": policy,
        }
    )
    model.finish_init(schema.core_schema)
    return model


class _AttachDB:
    """Holds stored vertices; records every resolve and upsert it is asked for."""

    def __init__(self, stored: list[dict] | None = None) -> None:
        self.stored = stored or []
        self.upserts: list[dict] = []
        self.resolves: list[tuple] = []

    def upsert_docs_batch(self, docs, class_name, match_keys, **kwargs):
        self.upserts.append(
            {
                "docs": list(docs),
                "class_name": class_name,
                "match_keys": list(match_keys),
                **kwargs,
            }
        )

    def resolve_vertices(self, class_name, key_docs, match_keys, return_keys, **kw):
        self.resolves.append((class_name, tuple(match_keys), tuple(return_keys)))
        found: dict[int, list[dict]] = {}
        for position, doc in enumerate(key_docs):
            key = tuple(doc.get(f) for f in match_keys)
            if None in key:
                continue
            hits = [
                {f: node.get(f) for f in return_keys}
                for node in self.stored
                if tuple(node.get(f) for f in match_keys) == key
            ]
            if hits:
                found[position] = hits
        return found


def _manager_for(db: _AttachDB) -> type:
    class _Manager:
        def __init__(self, connection_config):
            self.connection_config = connection_config

        def __enter__(self) -> _AttachDB:
            return db

        def __exit__(self, exc_type, exc, tb):
            return False

    return _Manager


def _attach_write(
    monkeypatch,
    gc: GraphContainer,
    db: _AttachDB,
    *,
    policy: str = "all",
    dry: bool = False,
    schema: Schema | None = None,
    conn_conf=None,
    resource_name: str | None = "attach",
) -> DBWriter:
    schema = schema or _pump_schema()
    writer = DBWriter(
        schema=schema, ingestion_model=_pump_model(schema, policy), dry=dry
    )

    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _manager_for(db))
    conn_conf = conn_conf or Neo4jConfig(
        uri="bolt://localhost:7687", username="u", password="p"
    )
    asyncio.run(writer.write(gc=gc, conn_conf=conn_conf, resource_name=resource_name))
    return writer


def _attached(
    docs: list[dict], selector: str = "by_serial", vertex: str = "pump"
) -> GraphContainer:
    return GraphContainer(
        vertices={}, edges={}, attached={vertex: docs}, attached_by={vertex: selector}
    )


class TestAttachVertices:
    def test_owners_and_attached_records_are_upserted_in_separate_calls(
        self, monkeypatch
    ):
        gc = _attached([{"serial": "S1", "owner": "ann"}])
        gc.vertices["pump"] = [{"id": "c1"}]
        db = _AttachDB(stored=[{"id": "c0", "serial": "S1"}])

        writer = _attach_write(monkeypatch, gc, db)

        owners, attached = db.upserts
        assert owners["docs"] == [{"id": "c1"}]
        assert attached["docs"] == [{"serial": "S1", "owner": "ann", "id": "c0"}]
        assert attached["class_name"] == "pump" and attached["match_keys"] == ["id"]
        assert attached["update_keys"] == "doc" and attached["filter_uniques"]
        assert db.resolves == [("pump", ("serial",), ("id",))]
        stats = writer.stats.attached["pump"]
        assert (stats.documents, stats.attached, stats.written) == (1, 1, 1)

    def test_an_unmatched_record_is_counted_and_never_written(self, monkeypatch):
        gc = _attached(
            [{"serial": "S1", "owner": "ann"}, {"serial": "NOPE", "owner": "bob"}]
        )
        db = _AttachDB(stored=[{"id": "c0", "serial": "S1"}])

        writer = _attach_write(monkeypatch, gc, db)

        (attached,) = db.upserts
        assert attached["docs"] == [{"serial": "S1", "owner": "ann", "id": "c0"}]
        stats = writer.stats.attached["pump"]
        assert (stats.documents, stats.attached, stats.unmatched) == (2, 1, 1)

    def test_attaching_never_creates_a_vertex(self, monkeypatch):
        db = _AttachDB(stored=[])

        writer = _attach_write(
            monkeypatch, _attached([{"serial": "S9", "owner": "x"}]), db
        )

        assert db.upserts == []
        assert writer.stats.attached["pump"].unmatched == 1

    @pytest.mark.parametrize(
        ("policy", "ids"),
        [("all", ["c2", "c1"]), ("first", ["c1"]), ("skip", [])],
    )
    def test_an_ambiguous_record_follows_the_policy(self, monkeypatch, policy, ids):
        db = _AttachDB(
            stored=[{"id": "c2", "serial": "S1"}, {"id": "c1", "serial": "S1"}]
        )

        writer = _attach_write(
            monkeypatch,
            _attached([{"serial": "S1", "owner": "ann"}]),
            db,
            policy=policy,
        )

        written = [doc for call in db.upserts for doc in call["docs"]]
        assert [doc["id"] for doc in written] == ids
        assert all(doc["owner"] == "ann" for doc in written)
        stats = writer.stats.attached["pump"]
        assert stats.ambiguous == 1 and stats.written == len(ids)

    def test_an_ambiguous_record_raises_under_error(self, monkeypatch):
        db = _AttachDB(
            stored=[{"id": "c2", "serial": "S1"}, {"id": "c1", "serial": "S1"}]
        )
        with pytest.raises(AmbiguousEndpointError, match="S1"):
            _attach_write(
                monkeypatch,
                _attached([{"serial": "S1", "owner": "ann"}]),
                db,
                policy="error",
            )
        assert db.upserts == []

    def test_an_ambiguous_record_under_error_cancels_every_class(self, monkeypatch):
        schema = _pump_schema()
        (identity,) = schema.core_schema.vertex_config.identity_properties("probe")
        db = _AttachDB(
            stored=[
                {identity: "h1", "serial": "P1"},
                {"id": "c2", "serial": "S1"},
                {"id": "c1", "serial": "S1"},
            ]
        )
        gc = GraphContainer(
            attached={
                "probe": [{"serial": "P1", "owner": "bob"}],
                "pump": [{"serial": "S1", "owner": "ann"}],
            },
            attached_by={"probe": "by_serial", "pump": "by_serial"},
        )

        with pytest.raises(AmbiguousEndpointError, match="S1"):
            _attach_write(
                monkeypatch,
                gc,
                db,
                policy="error",
                schema=schema,
                resource_name=None,
            )
        assert db.upserts == []

    def test_a_partial_composite_key_is_unresolvable(self, monkeypatch):
        db = _AttachDB(stored=[{"id": "c0", "site": "x", "tag": "t"}])

        writer = _attach_write(
            monkeypatch,
            _attached([{"site": "x", "owner": "ann"}], selector="by_site_tag"),
            db,
            resource_name=None,
        )

        assert db.upserts == []
        stats = writer.stats.attached["pump"]
        assert (stats.documents, stats.unresolvable, stats.written) == (1, 1, 0)

    def test_a_dry_run_resolves_and_writes_nothing(self, monkeypatch):
        class _NoResolve(_AttachDB):
            def resolve_vertices(self, *args, **kwargs):
                raise AssertionError("a dry run must not read the database")

        db = _NoResolve()

        writer = _attach_write(
            monkeypatch, _attached([{"serial": "S1", "owner": "ann"}]), db, dry=True
        )

        assert db.upserts == []
        assert writer.stats.attached["pump"].documents == 1

    def test_a_hash_keyed_vertex_mirrors_the_arango_key(self, monkeypatch):
        schema = _pump_schema("arango")
        (identity,) = schema.core_schema.vertex_config.identity_properties("probe")
        db = _AttachDB(stored=[{identity: "h1", "serial": "S1"}])

        _attach_write(
            monkeypatch,
            _attached([{"serial": "S1", "owner": "ann"}], vertex="probe"),
            db,
            schema=schema,
            conn_conf=ArangoConfig(
                uri="http://localhost:8529", username="root", password="x"
            ),
            resource_name=None,
        )

        ((doc,),) = [call["docs"] for call in db.upserts]
        assert doc[identity] == "h1" and doc["_key"] == "h1"

    def test_the_summary_and_warning_report_the_counts(self, monkeypatch, caplog):
        db = _AttachDB(stored=[{"id": "c0", "serial": "S1"}])
        gc = _attached([{"serial": "S1"}, {"serial": "NOPE"}])

        with caplog.at_level("WARNING", logger="graflo.hq.db_writer"):
            writer = _attach_write(monkeypatch, gc, db)

        summary = writer.stats.summary()
        assert "pump" in summary and "unmatched=1" in summary
        assert not writer.stats.is_empty()
        (warning,) = [r.getMessage() for r in caplog.records]
        assert "pump" in warning and "by_serial" in warning and "unmatched=1" in warning

    def test_records_landing_on_one_vertex_become_one_row(self, monkeypatch):
        db = _AttachDB(stored=[{"id": "c0", "serial": "S1"}])
        gc = _attached(
            [
                {"serial": "S1", "owner": "ann", "site": "x"},
                {"serial": "S1", "owner": "bob", "tag": "t"},
            ]
        )

        writer = _attach_write(monkeypatch, gc, db)

        (call,) = db.upserts
        assert call["docs"] == [
            {"serial": "S1", "owner": "bob", "site": "x", "tag": "t", "id": "c0"}
        ]
        stats = writer.stats.attached["pump"]
        assert (stats.attached, stats.written) == (2, 1)

    @pytest.mark.parametrize("flavor", ["neo4j", "arango"])
    def test_records_landing_on_one_hash_keyed_vertex_become_one_row(
        self, monkeypatch, flavor
    ):
        schema = _pump_schema(flavor)
        (identity,) = schema.core_schema.vertex_config.identity_properties("probe")
        db = _AttachDB(
            stored=[{identity: "h1", "serial": "S1"}, {identity: "h2", "serial": "S2"}]
        )
        gc = _attached(
            [
                {"serial": "S1", "owner": "ann"},
                {"serial": "S2", "owner": "cy"},
                {"serial": "S1", "owner": "bob"},
            ],
            vertex="probe",
        )
        conn_conf = (
            ArangoConfig(uri="http://localhost:8529", username="root", password="x")
            if flavor == "arango"
            else None
        )

        writer = _attach_write(
            monkeypatch, gc, db, schema=schema, conn_conf=conn_conf, resource_name=None
        )

        (call,) = db.upserts
        assert [(d[identity], d["owner"]) for d in call["docs"]] == [
            ("h1", "bob"),
            ("h2", "cy"),
        ]
        stats = writer.stats.attached["probe"]
        assert (stats.attached, stats.written) == (3, 2)

    def test_a_match_without_a_primary_identity_is_unmatched(self, monkeypatch):
        db = _AttachDB(stored=[{"serial": "S1"}])

        writer = _attach_write(
            monkeypatch, _attached([{"serial": "S1", "owner": "ann"}]), db
        )

        assert db.upserts == []
        stats = writer.stats.attached["pump"]
        assert (stats.unmatched, stats.attached, stats.written) == (1, 0, 0)

    def test_an_attached_class_without_a_selector_is_refused(self, monkeypatch):
        gc = GraphContainer(attached={"pump": [{"serial": "S1"}]})
        db = _AttachDB(stored=[{"id": "c0", "serial": "S1"}])

        with pytest.raises(ValueError, match="'pump'.*no secondary identity"):
            _attach_write(monkeypatch, gc, db)
        assert db.resolves == [] and db.upserts == []


# -- edge endpoints found by a secondary identity --------------------------------


def _located_schema() -> Schema:
    return Schema.model_validate(
        {
            "metadata": {"name": "plant"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "pump",
                            "properties": ["id", "serial"],
                            "identity": ["id"],
                            "secondary_identities": [
                                {"name": "by_serial", "properties": ["serial"]}
                            ],
                        },
                        {"name": "site", "properties": ["id"], "identity": ["id"]},
                    ]
                },
                "edge_config": {
                    "edges": [
                        {"source": "pump", "target": "site", "relation": "at"},
                        {"source": "pump", "target": "site", "relation": "near"},
                    ]
                },
            },
            "db_profile": {"db_flavor": "neo4j"},
        }
    )


class _EdgeResolveDB(_AttachDB):
    def __init__(self, stored: list[dict]) -> None:
        super().__init__(stored)
        self.edge_inserts: list[dict] = []

    def insert_edges_batch(self, **kwargs):
        self.edge_inserts.append(kwargs)


def _push_located_edges(monkeypatch, edges: dict, db: _EdgeResolveDB) -> None:
    from graflo.architecture.graph_types.edge_derivation import (
        EdgeDerivationRegistry,
    )

    schema = _located_schema()
    model = IngestionModel.model_validate(
        {"resources": [], "endpoints_on_ambiguous": "error"}
    )
    model.finish_init(schema.core_schema)
    writer = DBWriter(schema=schema, ingestion_model=model)
    registry = EdgeDerivationRegistry()
    registry.attach("pump", "by_serial")
    resource = SimpleNamespace(edge_derivation=registry)

    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _manager_for(db))
    conn_conf = Neo4jConfig(uri="bolt://localhost:7687", username="u", password="p")
    asyncio.run(writer._push_edges(GraphContainer(edges=edges), conn_conf, resource))


class TestEdgeEndpointResolution:
    def test_an_ambiguous_endpoint_under_error_cancels_every_edge(self, monkeypatch):
        db = _EdgeResolveDB(
            stored=[
                {"id": "c1", "serial": "S1"},
                {"id": "c2", "serial": "S1"},
                {"id": "c3", "serial": "S2"},
            ]
        )
        edges = {
            ("pump", "site", "near"): [({"serial": "S2"}, {"id": "x"}, {})],
            ("pump", "site", "at"): [({"serial": "S1"}, {"id": "x"}, {})],
        }

        with pytest.raises(AmbiguousEndpointError, match="S1"):
            _push_located_edges(monkeypatch, edges, db)
        assert db.edge_inserts == []

    def test_clean_endpoints_are_resolved_then_inserted(self, monkeypatch):
        db = _EdgeResolveDB(
            stored=[{"id": "c1", "serial": "S1"}, {"id": "c3", "serial": "S2"}]
        )
        edges = {
            ("pump", "site", "near"): [({"serial": "S2"}, {"id": "x"}, {})],
            ("pump", "site", "at"): [({"serial": "S1"}, {"id": "x"}, {})],
        }

        _push_located_edges(monkeypatch, edges, db)

        written = {
            call["relation_name"]: [doc[0]["id"] for doc in call["docs_edges"]]
            for call in db.edge_inserts
        }
        assert written == {"near": ["c3"], "at": ["c1"]}


def test_attached_records_are_resolved_and_written_under_stored_names(monkeypatch):
    """``from`` and ``type`` are TigerGraph reserved words, so both are renamed."""
    schema = Schema.model_validate(
        {
            "metadata": {"name": "routes"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "route",
                            "properties": ["from", "type", "name"],
                            "identity": ["from"],
                            "secondary_identities": [
                                {"name": "by_type", "properties": ["type"]}
                            ],
                        }
                    ]
                },
                "edge_config": {"edges": []},
            },
            "db_profile": {"db_flavor": "tigergraph"},
        }
    )
    model = IngestionModel(resources=[])
    model.finish_init(schema.core_schema)
    writer = DBWriter(schema=schema, ingestion_model=model)
    db = _AttachDB(stored=[{"from_attr": "A", "type_attr": "bus"}])

    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _manager_for(db))
    gc = _attached([{"type": "bus", "name": "x"}], selector="by_type", vertex="route")
    conn_conf = TigergraphConfig(
        uri="http://localhost:14240", username="u", password="p"
    )

    asyncio.run(writer.write(gc=gc, conn_conf=conn_conf, resource_name=None))

    assert db.resolves == [("route", ("type_attr",), ("from_attr",))]
    (call,) = db.upserts
    assert call["docs"] == [{"type_attr": "bus", "name": "x", "from_attr": "A"}]
    assert call["match_keys"] == ["from_attr"]
    assert gc.attached["route"] == [{"type": "bus", "name": "x"}]


# -- PostgreSQL edge writes: keyed like the edge table ----------------------------


class _EdgeWrites:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    def insert_edges_batch(self, **kwargs):
        self.calls.append(kwargs)


def _postgres_edge_kwargs(
    monkeypatch,
    identities: list[list[str]] | None = None,
) -> dict:
    schema = Schema.model_validate(
        {
            "metadata": {"name": "hr"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {"name": "person", "properties": ["id"], "identity": ["id"]},
                        {"name": "org", "properties": ["id"], "identity": ["id"]},
                    ]
                },
                "edge_config": {
                    "edges": [
                        {
                            "source": "person",
                            "target": "org",
                            "relation": "works_at",
                            "properties": ["since", "grade"],
                            "identities": (
                                [["source", "target", "since"]]
                                if identities is None
                                else identities
                            ),
                        }
                    ]
                },
            },
            "db_profile": {"db_flavor": "postgres"},
        }
    )
    model = IngestionModel.model_validate({"resources": []})
    model.finish_init(schema.core_schema)
    writer = DBWriter(schema=schema, ingestion_model=model)
    writes = _EdgeWrites()

    class _Manager(_FakeConnectionManager):
        db = writes

    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _Manager)
    gc = GraphContainer(
        vertices={},
        edges={
            ("person", "org", "works_at"): [
                ({"id": "p1"}, {"id": "o1"}, {"since": "2020", "grade": "A"})
            ]
        },
        linear=[],
    )
    conn_conf = PostgresConfig(
        uri="postgresql://localhost:5432/db", username="u", password="p", database="db"
    )

    asyncio.run(writer._push_edges(gc, conn_conf))

    (call,) = writes.calls
    return call


def test_postgres_edges_are_written_on_their_merge_properties(monkeypatch):
    call = _postgres_edge_kwargs(monkeypatch)

    assert call["relationship_merge_properties"] == ("since",)


def test_edges_without_an_identity_are_keyed_on_their_endpoints(monkeypatch):
    """Their properties are written, never matched on."""
    call = _postgres_edge_kwargs(monkeypatch, identities=[])

    assert call.get("relationship_merge_properties") is None


def test_postgres_edges_keyed_by_relation_conflict_on_their_endpoints(monkeypatch):
    """The table name holds the relation, so it adds no key column."""
    call = _postgres_edge_kwargs(
        monkeypatch, identities=[["source", "target", "relation"]]
    )

    assert call.get("relationship_merge_properties") is None


def test_postgres_edges_keyed_by_relation_and_a_property_use_the_property(
    monkeypatch,
):
    call = _postgres_edge_kwargs(
        monkeypatch, identities=[["source", "target", "relation", "since"]]
    )

    assert call["relationship_merge_properties"] == ("since",)


def test_owner_docs_sharing_an_identity_reach_the_backend_as_one_doc(monkeypatch):
    vertex_config = VertexConfig(
        vertices=[
            Vertex(
                name="item",
                properties=[
                    Property(name="id"),
                    Property(name="a"),
                    Property(name="b"),
                ],
                identity=["id"],
            )
        ],
    )
    schema = Schema(
        metadata=GraphMetadata(name="test"),
        core_schema=CoreSchema(vertex_config=vertex_config, edge_config=EdgeConfig()),
        db_profile=DatabaseProfile(db_flavor=DBType.NEO4J),
    )
    writer = DBWriter(
        schema=schema,
        ingestion_model=_build_ingestion_model(schema),
        dry=False,
        max_concurrent=1,
    )
    gc = GraphContainer(
        vertices={
            "item": [
                {"id": "x", "a": 1, "b": 1},
                {"id": "y", "a": 5},
                {"id": "x", "b": 2},
            ]
        },
        edges={},
        linear=[],
    )

    class _RecordingConnectionManager(_FakeConnectionManager):
        db = _FakeDB()

    monkeypatch.setattr(
        "graflo.hq.db_writer.ConnectionManager", _RecordingConnectionManager
    )
    conn_conf = Neo4jConfig(uri="bolt://localhost:7687", username="u", password="p")
    asyncio.run(writer._push_vertices(gc, conn_conf))

    [(docs, _, _)] = _RecordingConnectionManager.db.upsert_calls
    assert docs == [{"id": "x", "a": 1, "b": 2}, {"id": "y", "a": 5}]


def test_statements_slice_rows_to_the_backend_bound(monkeypatch):
    from graflo.db.neo4j.conn import Neo4jConnection
    from graflo.hq.db_writer import statements

    monkeypatch.setattr(Neo4jConnection, "elements_per_statement", 2)
    conn_conf = Neo4jConfig(uri="bolt://localhost:7687", username="u", password="p")
    assert list(statements([1, 2, 3, 4, 5], conn_conf)) == [[1, 2], [3, 4], [5]]
    assert list(statements([], conn_conf)) == []


def test_a_large_vertex_batch_is_written_in_bounded_statements(monkeypatch):
    from graflo.db.neo4j.conn import Neo4jConnection

    monkeypatch.setattr(Neo4jConnection, "elements_per_statement", 2)
    vertex_config = VertexConfig(
        vertices=[
            Vertex(name="item", properties=[Property(name="id")], identity=["id"])
        ],
    )
    schema = Schema(
        metadata=GraphMetadata(name="test"),
        core_schema=CoreSchema(vertex_config=vertex_config, edge_config=EdgeConfig()),
        db_profile=DatabaseProfile(db_flavor=DBType.NEO4J),
    )
    writer = DBWriter(
        schema=schema,
        ingestion_model=_build_ingestion_model(schema),
        dry=False,
        max_concurrent=1,
    )
    gc = GraphContainer(
        vertices={"item": [{"id": str(i)} for i in range(5)]}, edges={}, linear=[]
    )

    class _RecordingConnectionManager(_FakeConnectionManager):
        db = _FakeDB()

    monkeypatch.setattr(
        "graflo.hq.db_writer.ConnectionManager", _RecordingConnectionManager
    )
    conn_conf = Neo4jConfig(uri="bolt://localhost:7687", username="u", password="p")
    asyncio.run(writer._push_vertices(gc, conn_conf))

    sizes = [len(docs) for docs, _, _ in _RecordingConnectionManager.db.upsert_calls]
    assert sizes == [2, 2, 1]


def test_a_resource_less_write_keeps_only_its_explicit_edges(tmp_path):
    """No blank-sibling join without a resource: it would pair unrelated docs."""
    from graflo.architecture.contract.manifest import GraphManifest
    from graflo.connections.graph_tables import GraphTablesConfig
    from graflo.db import ConnectionManager
    from graflo.hq.graph_engine import GraphEngine

    schema = Schema.model_validate(
        {
            "metadata": {"name": "plant"},
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": "note",
                            "properties": [{"name": "body", "type": "STRING"}],
                            "blank": True,
                        },
                        {
                            "name": "machine",
                            "properties": ["serial"],
                            "identity": ["serial"],
                        },
                    ]
                },
                "edge_config": {
                    "edges": [
                        {"source": "note", "target": "machine", "relation": "about"}
                    ]
                },
            },
        }
    )
    conn_conf = GraphTablesConfig(root=tmp_path)
    manifest = GraphManifest(
        graph_schema=schema, ingestion_model=IngestionModel(resources=[])
    )
    GraphEngine(target_db_flavor=DBType.GRAPH_TABLES).define_schema(
        manifest=manifest, target_db_config=conn_conf
    )
    ingestion_model = IngestionModel(resources=[])
    ingestion_model.finish_init(schema.core_schema)

    gc = GraphContainer(
        vertices={
            "note": [{"id": "n1", "body": "a"}, {"id": "n2", "body": "b"}],
            "machine": [{"serial": "S-1"}, {"serial": "S-2"}],
        },
        edges={("note", "machine", "about"): [({"id": "n1"}, {"serial": "S-2"}, {})]},
    )
    asyncio.run(
        DBWriter(schema=schema, ingestion_model=ingestion_model).write(
            gc=gc, conn_conf=conn_conf, resource_name=None
        )
    )

    with ConnectionManager(connection_config=conn_conf) as conn:
        edges = conn.fetch_all_edges("note", "machine", "about")
    assert len(edges) == 1


def test_closing_a_writer_closes_every_connection_it_opened(monkeypatch):
    writer = _two_relation_writer(max_concurrent=2)
    opened: list[int] = []
    closed: list[int] = []
    monkeypatch.setattr(
        "graflo.hq.db_writer.ConnectionManager",
        _slow_manager(_SlowWritesDB(), opened, closed),
    )

    asyncio.run(writer._push_edges(_edges("x", "y"), _NEO4J))
    assert closed == []
    writer.close()

    assert len(closed) == len(opened) > 0


def test_a_connection_whose_write_failed_is_not_reused(monkeypatch):
    class _FailingOnce(_SlowWritesDB):
        failed = False

        def insert_edges_batch(self, **kwargs):
            if not self.failed:
                self.failed = True
                raise RuntimeError("write failed")
            super().insert_edges_batch(**kwargs)

    writer = _two_relation_writer(max_concurrent=1)
    opened: list[int] = []
    closed: list[int] = []
    monkeypatch.setattr(
        "graflo.hq.db_writer.ConnectionManager",
        _slow_manager(_FailingOnce(), opened, closed),
    )

    with pytest.raises(RuntimeError, match="write failed"):
        asyncio.run(writer._push_edges(_edges("x"), _NEO4J))
    asyncio.run(writer._push_edges(_edges("x"), _NEO4J))

    assert (len(opened), len(closed)) == (2, 1)
    writer.close()


def test_a_connection_is_reset_before_it_is_reused(monkeypatch):
    from graflo.db.conn import Connection

    db = Mock(spec=Connection)
    db.insert_edges_batch.return_value = None
    writer = _two_relation_writer(max_concurrent=1)
    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _slow_manager(db))

    asyncio.run(writer._push_edges(_edges("x"), _NEO4J))

    db.reset_after_use.assert_called_once_with()
    writer.close()


def test_memgraph_writes_one_edge_type_at_a_time(monkeypatch):
    """Memgraph aborts concurrent transactions that change one node's edges."""
    from graflo.connections.onto import MemgraphConfig

    writer = _two_relation_writer(max_concurrent=4)
    db = _SlowWritesDB()
    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _slow_manager(db))

    asyncio.run(
        writer._push_edges(
            _edges("x", "y"), MemgraphConfig(uri="bolt://localhost:7687")
        )
    )

    assert db.high_water == 1


def test_a_connection_returned_after_close_is_closed(monkeypatch):
    """A write still running when the run closes its writer is not left open."""
    writer = _two_relation_writer(max_concurrent=1)
    opened: list[int] = []
    closed: list[int] = []
    monkeypatch.setattr(
        "graflo.hq.db_writer.ConnectionManager",
        _slow_manager(_SlowWritesDB(), opened, closed),
    )

    with writer._connection(_NEO4J):
        writer.close()

    assert len(closed) == len(opened) == 1


def test_closing_a_writer_carries_on_past_a_connection_that_fails_to_close(
    monkeypatch,
):
    writer = _two_relation_writer(max_concurrent=2)
    exits: list[int] = []

    class _Manager:
        def __init__(self, connection_config):
            pass

        def __enter__(self):
            return _SlowWritesDB()

        def __exit__(self, exc_type, exc, tb):
            exits.append(1)
            if len(exits) == 1:
                raise RuntimeError("close failed")
            return False

    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _Manager)
    with writer._connection(_NEO4J), writer._connection(_NEO4J):
        pass

    writer.close()

    assert len(exits) == 2


def test_a_cypher_edge_is_written_under_the_profile_relation_name(monkeypatch):
    """Reads and DDL use the profile's relation name; writes must too."""
    writer = _two_relation_writer(max_concurrent=1)
    writer.schema.db_profile.set_edge_name_spec(("a", "b", "x"), relation_name="X_REL")
    written: list[str] = []

    class _DB(_SlowWritesDB):
        def insert_edges_batch(self, **kwargs):
            written.append(kwargs["relation_name"])

    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _slow_manager(_DB()))

    asyncio.run(writer._push_edges(_edges("x", "y"), _NEO4J))

    assert sorted(written) == ["X_REL", "y"]


# -- a write-time guard: lookups never see a vertex the guard hides ---------------


def _zone_guard(*zones: int):
    from graflo.filter.onto import ComparisonOperator, FilterExpression

    return FilterExpression(
        kind="leaf",
        property="access_zones",
        cmp_operator=ComparisonOperator.ANY_IN,
        value=[list(zones)],
    )


class _GuardedDB:
    """Stored vertices by class; a lookup sees only those its guard passes."""

    def __init__(self, stored: dict[str, list[dict]]) -> None:
        self.stored = stored
        self.guards: list[Any] = []
        self.upserts: list[tuple[str, list[dict]]] = []
        self.edge_inserts: list[dict] = []

    def upsert_docs_batch(self, docs, class_name, match_keys, **kwargs):
        self.upserts.append((class_name, list(docs)))

    def insert_edges_batch(self, **kwargs):
        self.edge_inserts.append(kwargs)

    def resolve_vertices(
        self, class_name, key_docs, match_keys, return_keys, guard=None
    ):
        self.guards.append(guard)
        visible = [
            node
            for node in self.stored.get(class_name, [])
            if guard is None or guard.matches(node)
        ]
        found: dict[int, list[dict]] = {}
        for position, doc in enumerate(key_docs):
            key = tuple(doc.get(f) for f in match_keys)
            hits = [
                {f: node.get(f) for f in return_keys}
                for node in visible
                if None not in key and tuple(node.get(f) for f in match_keys) == key
            ]
            if hits:
                found[position] = hits
        return found


def _guarded_manager(db: _GuardedDB) -> type:
    from graflo.db.manager import ConnectionManager

    class _Manager:
        require = ConnectionManager.require

        def __init__(self, connection_config):
            pass

        def __enter__(self) -> _GuardedDB:
            return db

        def __exit__(self, exc_type, exc, tb):
            return False

    return _Manager


def _guarded_write(
    monkeypatch,
    writer: DBWriter,
    gc: GraphContainer,
    db: _GuardedDB,
    resource_name: str,
    guard=None,
    conn_conf=None,
    stamp=None,
) -> list[Any]:
    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _guarded_manager(db))
    conn_conf = conn_conf or Neo4jConfig(
        uri="bolt://localhost:7687", username="u", password="p"
    )
    return asyncio.run(
        writer.write(
            gc=gc,
            conn_conf=conn_conf,
            resource_name=resource_name,
            guard=guard,
            stamp=stamp,
        )
    )


def _located_writer(*, lifted: bool = False) -> DBWriter:
    schema = lift_access(_located_schema()) if lifted else _located_schema()
    model = IngestionModel.model_validate(
        {
            "resources": [
                {
                    "name": "located",
                    "pipeline": [
                        {"vertex": "pump"},
                        {"vertex": "site"},
                        {
                            "edge": {
                                "from": "pump",
                                "to": "site",
                                "relation": "at",
                                "source_match": "by_serial",
                            }
                        },
                    ],
                }
            ]
        }
    )
    model.finish_init(schema.core_schema)
    return DBWriter(schema=schema, ingestion_model=model)


ZONE_1 = {"access_zones": [1]}


class TestWriteGuard:
    STORED_PUMPS = [
        {"id": "c1", "serial": "S1", "access_zones": [1]},
        {"id": "c2", "serial": "S2", "access_zones": [2]},
    ]

    def test_an_edge_endpoint_hidden_by_the_guard_is_not_resolved(self, monkeypatch):
        db = _GuardedDB({"pump": self.STORED_PUMPS})
        gc = GraphContainer(
            edges={
                ("pump", "site", "at"): [
                    ({"serial": "S1"}, {"id": "x"}, {}),
                    ({"serial": "S2"}, {"id": "x"}, {}),
                ]
            }
        )

        _guarded_write(
            monkeypatch,
            _located_writer(lifted=True),
            gc,
            db,
            "located",
            guard=_zone_guard(1),
            stamp=ZONE_1,
        )

        (call,) = db.edge_inserts
        assert [source["id"] for source, _, _ in call["docs_edges"]] == ["c1"]
        assert db.guards == [_zone_guard(1)]

    def test_an_attached_record_never_lands_on_a_hidden_vertex(self, monkeypatch):
        schema = lift_access(_pump_schema())
        writer = DBWriter(schema=schema, ingestion_model=_pump_model(schema))
        db = _GuardedDB({"pump": self.STORED_PUMPS})
        gc = _attached(
            [{"serial": "S1", "owner": "ann"}, {"serial": "S2", "owner": "bob"}]
        )

        _guarded_write(
            monkeypatch, writer, gc, db, "attach", guard=_zone_guard(1), stamp=ZONE_1
        )

        ((class_name, docs),) = db.upserts
        assert class_name == "pump"
        assert docs == [
            {"serial": "S1", "owner": "ann", "access_zones": [1], "id": "c1"}
        ]
        assert writer.stats.attached["pump"].unmatched == 1

    def test_an_attach_never_relabels_a_vertex_of_another_zone(self, monkeypatch):
        schema = lift_access(_pump_schema())
        writer = DBWriter(schema=schema, ingestion_model=_pump_model(schema))
        db = _GuardedDB({"pump": self.STORED_PUMPS})
        gc = _attached(
            [{"serial": "S1", "owner": "ann"}, {"serial": "S2", "owner": "bob"}]
        )

        (refused,) = _guarded_write(monkeypatch, writer, gc, db, "attach", stamp=ZONE_1)

        assert refused.check == "zone-relabel"
        assert refused.subjects == ("'pump' record by_serial ['serial']=('S2',)",)
        ((_class_name, docs),) = db.upserts
        assert docs == [
            {"serial": "S1", "owner": "ann", "access_zones": [1], "id": "c1"}
        ]
        assert writer.stats.attached["pump"].relabel == 1

    def test_an_extra_weight_is_never_copied_from_a_hidden_vertex(self, monkeypatch):
        schema = lift_access(_employment_schema())
        model = _employment_model(schema)
        runtime = model.fetch_resource("employments")
        db = _GuardedDB(
            {
                "contract": [
                    {"id": "c1", "grade": "A", "access_zones": [1]},
                    {"id": "c2", "grade": "B", "access_zones": [2]},
                ]
            }
        )
        gc = GraphContainer.from_docs_list(
            [
                runtime({"person": "p1", "org": "o1", "contract": "c2"}),
                runtime({"person": "p4", "org": "o2", "contract": "c1"}),
            ]
        )

        _guarded_write(
            monkeypatch,
            DBWriter(schema=schema, ingestion_model=model),
            gc,
            db,
            "employments",
            guard=_zone_guard(1),
            stamp=ZONE_1,
        )

        grades = {
            source["id"]: weight.get("contract@grade")
            for source, _, weight in gc.edges[("person", "org", "works_at")]
        }
        assert grades == {"p1": None, "p4": "A"}

    def test_without_a_guard_every_lookup_runs_unguarded(self, monkeypatch):
        db = _GuardedDB({"pump": self.STORED_PUMPS})
        gc = GraphContainer(
            edges={("pump", "site", "at"): [({"serial": "S2"}, {"id": "x"}, {})]}
        )

        _guarded_write(monkeypatch, _located_writer(), gc, db, "located")

        (call,) = db.edge_inserts
        assert [source["id"] for source, _, _ in call["docs_edges"]] == ["c2"]
        assert db.guards == [None]

    def test_a_guard_on_a_backend_without_read_guards_is_refused_up_front(
        self, monkeypatch
    ):
        db = _GuardedDB({"pump": self.STORED_PUMPS})
        gc = GraphContainer(
            vertices={"site": [{"id": "x"}]},
            edges={("pump", "site", "at"): [({"serial": "S1"}, {"id": "x"}, {})]},
        )

        with pytest.raises(NotImplementedError, match="read guard"):
            _guarded_write(
                monkeypatch,
                _located_writer(),
                gc,
                db,
                "located",
                guard=_zone_guard(1),
                conn_conf=NebulaConfig(uri="http://localhost:9669"),
            )
        assert db.upserts == [] and db.edge_inserts == [] and db.guards == []


class _FailsOneClassDB(_AttachDB):
    """Fails the upsert of *failing* at once; any other class's ends after a pause."""

    def __init__(self, failing: str, stored: list[dict] | None = None) -> None:
        super().__init__(stored)
        self.failing = failing
        self.finished: list[str] = []

    def upsert_docs_batch(self, docs, class_name, match_keys, **kwargs):
        import time

        if class_name == self.failing:
            raise RuntimeError(f"{class_name} write failed")
        time.sleep(0.1)
        self.finished.append(class_name)


def test_a_failed_vertex_write_surfaces_only_once_its_siblings_end(monkeypatch):
    """A thread cannot be cancelled: the error waits for the other writes."""
    db = _FailsOneClassDB("a")
    writer = _two_relation_writer(max_concurrent=2)
    monkeypatch.setattr("graflo.hq.db_writer.ConnectionManager", _manager_for(db))
    gc = GraphContainer(
        vertices={"a": [{"id": "1"}], "b": [{"id": "2"}]}, edges={}, linear=[]
    )

    async def finished_when_it_surfaces() -> list[str]:
        with pytest.raises(RuntimeError, match="a write failed"):
            await writer._push_vertices(gc, _NEO4J)
        return list(db.finished)

    assert asyncio.run(finished_when_it_surfaces()) == ["b"]


def test_a_failed_attach_write_surfaces_only_once_its_siblings_end(monkeypatch):
    db = _FailsOneClassDB("pump", stored=[{"id": "c0", "serial": "S1", "name": "p0"}])
    gc = GraphContainer(
        vertices={},
        edges={},
        attached={
            "pump": [{"serial": "S1", "owner": "ann"}],
            "probe": [{"serial": "S1", "owner": "ann"}],
        },
        attached_by={"pump": "by_serial", "probe": "by_serial"},
    )

    with pytest.raises(RuntimeError, match="pump write failed"):
        _attach_write(monkeypatch, gc, db)

    assert db.finished == ["probe"]
