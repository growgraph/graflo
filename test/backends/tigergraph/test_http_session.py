"""A TigerGraph connection sends every request over one kept-alive HTTP session."""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from typing import Any, cast

import pytest

from graflo.db.tigergraph.conn import TigerGraphConnection


class _Handler(BaseHTTPRequestHandler):
    """Answers a load with success and a cookie; records the client port and cookie."""

    protocol_version = "HTTP/1.1"
    seen: list[tuple[int, str | None]] = []

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.seen.append((self.client_address[1], self.headers.get("Cookie")))
        body = json.dumps({"error": False, "results": []}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Set-Cookie", "session=abc; Path=/")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        pass


@pytest.fixture
def server() -> Iterator[str]:
    _Handler.seen = []
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}"
    finally:
        httpd.shutdown()
        httpd.server_close()


def _conn(url: str) -> TigerGraphConnection:
    conn = TigerGraphConnection.__new__(TigerGraphConnection)
    stub = cast(Any, conn)
    stub.config = SimpleNamespace(
        database="g", schema_name="g", username=None, password=None
    )
    stub.restpp_url = f"{url}/restpp"
    stub.ssl_verify = True
    stub.api_token = None
    stub._token_cache_key = None
    stub._get_auth_headers = lambda use_basic_auth=False: {}
    return conn


def _post(conn: TigerGraphConnection) -> None:
    conn._rest._post_loading_data("g", "job", "v_Person", b"a\n", sep=",", eol="\n")


def test_requests_of_one_connection_reuse_one_tcp_connection(server: str) -> None:
    conn = _conn(server)
    _post(conn)
    _post(conn)
    conn.close()
    ports = [port for port, _ in _Handler.seen]
    assert len(ports) == 2 and ports[0] == ports[1]


def test_the_session_keeps_no_cookie_the_server_sets(server: str) -> None:
    conn = _conn(server)
    _post(conn)
    _post(conn)
    conn.close()
    assert [cookie for _, cookie in _Handler.seen] == [None, None]


def test_a_closed_connection_opens_a_new_session_when_used_again(server: str) -> None:
    conn = _conn(server)
    _post(conn)
    first = conn._http
    conn.close()
    _post(conn)
    second = conn._http
    conn.close()
    assert second is not first
    assert _Handler.seen[0][0] != _Handler.seen[1][0]


class _Refusing(BaseHTTPRequestHandler):
    """Answers every query with a 500 and a JSON message, as the GSQL server does."""

    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        body = json.dumps({"error": True, "message": "Unsupported feature"}).encode()
        self.send_response(500)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        pass


def test_a_refused_interpreted_query_reports_the_server_message() -> None:
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Refusing)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    try:
        conn = _conn(f"http://127.0.0.1:{httpd.server_address[1]}")
        cast(Any, conn).gsql_url = f"http://127.0.0.1:{httpd.server_address[1]}"
        with pytest.raises(RuntimeError, match="Unsupported feature"):
            conn._run_interpreted_query("INTERPRET QUERY () FOR GRAPH g { }")
        conn.close()
    finally:
        httpd.shutdown()
        httpd.server_close()
