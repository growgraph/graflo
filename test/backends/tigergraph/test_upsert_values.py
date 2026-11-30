"""The TigerGraph upsert path: values as their declared types, nulls, refusals."""

from __future__ import annotations

import datetime as dt
import json
from types import SimpleNamespace
from typing import Any, cast

import pytest

from graflo.db.tigergraph import data_ops
from graflo.db.tigergraph.conn import TigerGraphConnection
from graflo.db.tigergraph.data_ops import TigerGraphWriteError, stored_attributes
from graflo.db.tigergraph.loading_job import LoadColumn, encode_value
from graflo.db.tigergraph.values import null_value, stored_value

TYPES = {
    "name": "STRING",
    "since": "STRING",
    "n": "INT",
    "x": "DOUBLE",
    "ok": "BOOL",
    "at": "DATETIME",
    "tags": "LIST<STRING>",
}


@pytest.mark.parametrize(
    ("value", "gsql_type", "stored"),
    [
        (2001, "STRING", "2001"),
        (False, "STRING", "false"),
        (1.5, "STRING", "1.5"),
        (0, "INT", 0),
        (2.5, "DOUBLE", 2.5),
        (False, "BOOL", False),
        (dt.datetime(2024, 1, 2, 3, 4, 5), "DATETIME", "2024-01-02 03:04:05"),
        (["x", None, 3], "LIST<STRING>", ["x", "3"]),
        ([None], "LIST<STRING>", []),
    ],
)
def test_a_value_is_stored_as_its_declared_type(
    value: Any, gsql_type: str, stored: Any
) -> None:
    assert stored_value(value, gsql_type) == stored


def test_a_null_attribute_holds_its_type_default() -> None:
    assert [null_value(t) for t in TYPES.values()] == [
        "",
        "",
        0,
        0,
        False,
        "1970-01-01 00:00:00",
        [],
    ]


def test_upsert_attributes_keep_falsy_values_and_write_nulls_as_defaults() -> None:
    doc = {
        "name": None,
        "since": 2001,
        "n": 0,
        "ok": False,
        "tags": ["x", None],
        "undeclared": "kept",
        "gone": None,
        "_internal": 1,
    }
    assert stored_attributes(doc, TYPES) == {
        "name": {"value": ""},
        "since": {"value": "2001"},
        "n": {"value": 0},
        "ok": {"value": False},
        "tags": {"value": ["x"]},
        "undeclared": {"value": "kept"},
    }


@pytest.mark.parametrize(
    "value",
    [None, 2001, 0, False, "", "text", 1.5, ["a", None, "b"], [None]],
)
@pytest.mark.parametrize("gsql_type", ["STRING", "LIST<STRING>"])
def test_both_writers_store_the_same_value(value: Any, gsql_type: str) -> None:
    """The loader's text for a value reads back as what the upsert sends."""
    is_list = isinstance(value, list)
    if is_list != gsql_type.startswith("LIST"):
        return
    column = LoadColumn(name="c", gsql_type=gsql_type)
    text = encode_value(value, column)
    upserted = (stored_attributes({"c": value}, {"c": gsql_type}))["c"]["value"]
    if is_list:
        assert text is not None
        assert (text.split("^") if text else []) == upserted
    else:
        assert text == upserted


# -- requests -----------------------------------------------------------------


class _FakeResponse:
    def __init__(self, payload: Any, status: int = 200) -> None:
        self._payload = payload
        self.status_code = status
        self.ok = status < 400
        self.text = json.dumps(payload)

    def json(self) -> Any:
        return self._payload


SHOW_VERTEX = """Using graph 'g'
- VERTEX Person(PRIMARY_ID pid STRING, name STRING, tags LIST<STRING>) WITH PRIMARY_ID_AS_ATTRIBUTE="true"
- VERTEX City(PRIMARY_ID cid STRING) WITH PRIMARY_ID_AS_ATTRIBUTE="true"
"""
SHOW_EDGE = """Using graph 'g'
- DIRECTED EDGE lives_in(FROM Person, TO City, since STRING, role STRING)
"""


def _conn(monkeypatch: pytest.MonkeyPatch, reply: _FakeResponse) -> tuple[Any, list]:
    conn = TigerGraphConnection.__new__(TigerGraphConnection)
    stub = cast(Any, conn)
    stub.config = SimpleNamespace(
        database="g", schema_name="g", username=None, password=None
    )
    stub.restpp_url = "http://tg.test:14240/restpp"
    stub.ssl_verify = True
    stub.api_token = None
    gsql: list[str] = []

    def execute(command: str) -> str:
        gsql.append(command)
        return SHOW_VERTEX if "SHOW VERTEX" in command else SHOW_EDGE

    stub._execute_gsql = execute
    stub._get_auth_headers = lambda use_basic_auth=False: {}
    posts: list[dict[str, Any]] = []

    def post(url: str, **kwargs: Any) -> _FakeResponse:
        posts.append({"url": url, **kwargs})
        return reply

    monkeypatch.setattr(data_ops.requests, "post", post)
    stub._gsql_calls = gsql
    return conn, posts


OK = _FakeResponse({"error": False, "results": [{}]})


def test_an_upsert_sends_values_as_the_server_declares_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn, posts = _conn(monkeypatch, OK)
    conn.upsert_docs_batch(
        [{"pid": "p1", "name": None, "tags": ["x", None]}], "Person", ["pid"]
    )
    (sent,) = posts
    assert sent["params"] is None
    assert json.loads(sent["data"]) == {
        "vertices": {
            "Person": {
                "p1": {
                    "pid": {"value": "p1"},
                    "name": {"value": ""},
                    "tags": {"value": ["x"]},
                }
            }
        }
    }


def test_edge_attributes_keep_falsy_values_and_take_their_declared_type(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn, posts = _conn(monkeypatch, OK)
    conn.insert_edges_batch(
        [({"pid": "p1"}, {"cid": "c1"}, {"since": 2001, "role": ""})],
        "Person",
        "City",
        "lives_in",
        ("pid",),
        ("cid",),
        vertex_must_exist=True,
    )
    (sent,) = posts
    assert sent["params"] == {"vertex_must_exist": "true"}
    attrs = json.loads(sent["data"])["edges"]["Person"]["p1"]["lives_in"]["City"]["c1"]
    assert attrs == {"since": {"value": "2001"}, "role": {"value": ""}}


def test_the_server_types_are_read_once_per_graph(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn, _ = _conn(monkeypatch, OK)
    for _ in range(3):
        conn.upsert_docs_batch([{"pid": "p1"}], "Person", ["pid"])
    assert len(conn._gsql_calls) == 2  # SHOW VERTEX, SHOW EDGE


@pytest.mark.parametrize(
    "reply",
    [
        _FakeResponse({"error": True, "message": "Null JSON value is not supported."}),
        _FakeResponse({"message": "bad gateway"}, status=502),
    ],
)
def test_a_rejected_vertex_batch_raises(
    monkeypatch: pytest.MonkeyPatch, reply: _FakeResponse
) -> None:
    conn, _ = _conn(monkeypatch, reply)
    with pytest.raises(TigerGraphWriteError):
        conn.upsert_docs_batch([{"pid": "p1"}], "Person", ["pid"])


def test_a_rejected_edge_batch_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    reply = _FakeResponse({"error": True, "message": "cannot be converted to STRING"})
    conn, posts = _conn(monkeypatch, reply)
    with pytest.raises(TigerGraphWriteError, match="converted to STRING"):
        conn.insert_edges_batch(
            [({"pid": "p1"}, {"cid": "c1"}, {})],
            "Person",
            "City",
            "lives_in",
            ("pid",),
            ("cid",),
        )
    assert len(posts) == 1  # no per-edge retry


# -- jobs and discriminators ----------------------------------------------------

SHOW_JOB = """Using graph 'g'
  # ENABLED
  - CREATE LOADING JOB graflo_bulk_g FOR GRAPH g {
      DEFINE FILENAME f;
      LOAD f TO VERTEX V VALUES($0, $1) USING SEPARATOR="|", HEADER="false", EOL="\\n";
    }

  - JOB s_g (schema change)
"""


def test_loading_jobs_are_listed_so_a_graph_can_be_dropped() -> None:
    from graflo.db.tigergraph.gsql_parsers import parse_show_job_output

    assert parse_show_job_output(SHOW_JOB) == ["graflo_bulk_g", "s_g"]


def test_a_fixed_relation_is_no_discriminator() -> None:
    from graflo.architecture.schema.edge import Edge
    from graflo.db.tigergraph.ddl_utils import edge_identity_discriminator_fields

    identities = [["source", "target", "relation", "role"]]
    fixed = Edge(
        source="A",
        target="B",
        relation="r",
        properties=["role"],
        identities=identities,
    )
    fixed.normalize()
    # Edge.normalize declares the token as a property; still no discriminator.
    assert "relation" in {f.name for f in fixed.properties}
    assert edge_identity_discriminator_fields(fixed) == {"role"}
    read_from_data = fixed.model_copy(update={"relation": None})
    assert edge_identity_discriminator_fields(read_from_data) == {"role", "relation"}
