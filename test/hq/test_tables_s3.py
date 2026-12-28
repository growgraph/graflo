"""A graph-tables store on object storage: every verb over an ``s3://`` root.

The bucket is served in process by moto's S3 server; DuckDB reads it through
its httpfs extension, as it would read AWS S3 or another S3-compatible store.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from uuid import uuid4

import pytest
import yaml
from click.testing import CliRunner

from graflo.cli.main import graflo as graflo_cli
from graflo.connections.grafeo import GrafeoConfig
from graflo.connections.sources import FilesConnConfig
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.tables.api import GraphTables
from graflo.hq.tables.bundles import write_bundle
from graflo.hq.tables.ddl import version_ddl
from graflo.hq.tables.diff import diff_versions
from graflo.hq.tables.files import S3Files
from graflo.hq.tables.store import TablesStore
from test.bulk.contract import ROWS_B, emit_version, export

KEY_ID = "AKIAGRAFLOTABLESTEST"
SECRET = "graflo-tables-secret-never-written"


def _httpfs_available() -> bool:
    import duckdb

    con = duckdb.connect()
    try:
        try:
            con.execute("LOAD httpfs")
        except Exception:
            con.execute("INSTALL httpfs")
            con.execute("LOAD httpfs")
        return True
    except Exception:
        return False
    finally:
        con.close()


@pytest.fixture(scope="module")
def endpoint() -> Iterator[str]:
    server_module = pytest.importorskip("moto.server")
    if not _httpfs_available():
        pytest.skip("DuckDB's httpfs extension cannot be installed here")
    server = server_module.ThreadedMotoServer(
        ip_address="127.0.0.1", port=0, verbose=False
    )
    server.start()
    host, port = server.get_host_and_port()
    try:
        yield f"http://{host}:{port}"
    finally:
        server.stop()


def _client(endpoint: str):
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=KEY_ID,
        aws_secret_access_key=SECRET,
        region_name="us-east-1",
    )


@pytest.fixture
def root(endpoint: str) -> FilesConnConfig:
    """A files connection to a new, empty bucket prefix."""
    bucket = f"gt-{uuid4().hex[:12]}"
    _client(endpoint).create_bucket(Bucket=bucket)
    return FilesConnConfig(
        root=f"s3://{bucket}/graph",
        endpoint_url=endpoint,
        region="us-east-1",
        access_key_id=KEY_ID,
        secret_access_key=SECRET,
    )


def _grafeo(label: str) -> GrafeoConfig:
    return GrafeoConfig(database=f"gf_s3_{label}_{uuid4().hex[:8]}")


def _bucket_objects(endpoint: str, conf: FilesConnConfig) -> dict[str, bytes]:
    client = _client(endpoint)
    listed = client.list_objects_v2(Bucket=conf.bucket).get("Contents", [])
    return {
        item["Key"]: client.get_object(Bucket=conf.bucket, Key=item["Key"])[
            "Body"
        ].read()
        for item in listed
    }


def test_emit_load_apply_export_and_diff_run_over_an_s3_root(
    tmp_path: Path, root: FilesConnConfig, endpoint: str
) -> None:
    engine = GraphEngine()
    a = emit_version(root, tmp_path / "emit-a")
    conf = _grafeo("rt")
    engine.tables(root).load(conf, a, mode="bulk", staging_dir=tmp_path / "load")
    # B is A plus another run: its parent's tables are read back from the bucket.
    b = emit_version(root, tmp_path / "emit-b", rows=ROWS_B)
    store = TablesStore(root)
    assert store.versions() == [a, b]
    assert store.snapshot(b).parent == a

    engine.tables(root).apply(conf, b)
    fresh = _grafeo("fresh")
    engine.tables(root).load(fresh, b, mode="bulk", staging_dir=tmp_path / "fresh")
    assert export(conf) == export(fresh)

    exported = engine.tables(root).export(conf, tmp_path / "export", page_size=2)
    diff = diff_versions(store, b, exported)
    assert not diff.changed, diff.dumps()

    keys = _bucket_objects(endpoint, root)
    assert f"graph/snapshots/{a}/snapshot.yaml" in keys
    assert any(k.endswith(".parquet") for k in keys)
    written = list(keys.values()) + [
        p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()
    ]
    for content in written:
        assert KEY_ID.encode() not in content and SECRET.encode() not in content


def test_a_run_stopped_before_its_catalog_entry_leaves_no_version(
    tmp_path: Path, root: FilesConnConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    create_text = S3Files.create_text

    def _stop(self: S3Files, relative: str, text: str) -> bool:
        if relative.startswith("catalog/") and not relative.endswith(
            "00000000000000000000.yaml"
        ):
            raise RuntimeError("connection lost")
        return create_text(self, relative, text)

    monkeypatch.setattr(S3Files, "create_text", _stop)
    with pytest.raises(RuntimeError, match="connection lost"):
        emit_version(root, tmp_path / "emit")
    store = TablesStore(root)
    assert store.versions() == []
    assert any(p.endswith(".parquet") for p in store.files.list_files("snapshots"))

    monkeypatch.setattr(S3Files, "create_text", create_text)
    version = emit_version(root, tmp_path / "emit")
    assert store.versions() == [version]


def test_ddl_and_bundles_read_an_s3_store(
    tmp_path: Path, root: FilesConnConfig
) -> None:
    version = emit_version(root, tmp_path / "emit")
    store = TablesStore(root)

    ddl = version_ddl(store, version, "duckpgq")
    assert f"'{root.root}/snapshots/{version}/vertices/Person/" in ddl

    local = tmp_path / "local"
    local_version = emit_version(local, tmp_path / "emit-local")
    out_s3, out_local = tmp_path / "bundle-s3", tmp_path / "bundle-local"
    write_bundle(store, version, "arango", out_s3)
    write_bundle(TablesStore(local), local_version, "arango", out_local)
    data = sorted(p.relative_to(out_s3) for p in out_s3.rglob("*.jsonl"))
    assert data and data == sorted(
        p.relative_to(out_local) for p in out_local.rglob("*.jsonl")
    )
    for relative in data:
        assert (out_s3 / relative).read_text() == (out_local / relative).read_text()


def test_a_version_on_s3_is_read_as_columns(
    tmp_path: Path, root: FilesConnConfig
) -> None:
    emit_version(root, tmp_path / "emit")
    with GraphTables(root).read() as version:
        assert version.table("City", ["cid"]).order("cid").fetchall() == [
            ("c1",),
            ("c2",),
            ("c3",),
        ]


def test_a_bare_s3_url_takes_credentials_from_the_standard_chain(
    tmp_path: Path,
    root: FilesConnConfig,
    endpoint: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    version = emit_version(root, tmp_path / "emit")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", KEY_ID)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", SECRET)
    monkeypatch.setenv("AWS_ENDPOINT_URL", endpoint)
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    store = TablesStore(root.root).open(create=False)

    assert store.versions() == [version]
    assert not diff_versions(store, version, version).changed


def test_the_cli_names_an_s3_root_and_its_storage(
    tmp_path: Path, root: FilesConnConfig
) -> None:
    version = emit_version(root, tmp_path / "emit")
    storage = tmp_path / "storage.yaml"
    storage.write_text(
        yaml.safe_dump(
            {
                "endpoint_url": root.endpoint_url,
                "region": "us-east-1",
                "access_key_id": KEY_ID,
                "secret_access_key": SECRET,
            }
        )
    )
    runner = CliRunner()

    result = runner.invoke(
        graflo_cli,
        ["tables", "diff", root.root, version, "--storage-path", str(storage)],
    )
    assert result.exit_code == 0, result.output
    assert f"a: {version}" in result.output

    other = tmp_path / "other.yaml"
    other.write_text(yaml.safe_dump({"root": "s3://elsewhere/graph"}))
    result = runner.invoke(
        graflo_cli,
        ["tables", "diff", root.root, version, "--storage-path", str(other)],
    )
    assert result.exit_code != 0
    assert "names the root s3://elsewhere/graph" in result.output


def test_a_root_of_another_scheme_is_refused() -> None:
    with pytest.raises(ValueError, match="local directory or an s3:// URL"):
        TablesStore("gs://bucket/graph")


def test_reading_a_root_that_holds_no_store_creates_none(tmp_path: Path) -> None:
    missing = tmp_path / "nowhere"

    result = CliRunner().invoke(
        graflo_cli, ["tables", "diff", str(missing), "20261201T000000Z-0000"]
    )

    assert result.exit_code != 0
    assert "holds no graph-tables store" in result.output
    assert not missing.exists()


def test_a_run_over_an_s3_root_carries_its_parent_s_aggregates_forward(
    tmp_path: Path, root: FilesConnConfig
) -> None:
    from graflo.connections.graph_tables import GraphTablesConfig
    from test.hq.test_aggregate_parts import _Store, _urls, _work

    store = _Store(tmp_path, define=False)
    store.conf = GraphTablesConfig(root=root)
    store.store = TablesStore(root)
    store.engine.define_schema(store.manifest, store.conf)
    store.write(works=[_work("w1", 1, "a")])

    # The second run reads the first version's aggregate tables from the bucket.
    store.write(works=[_work("w2", 1, "b")])

    assert _urls(store) == {"a", "b"}
    assert {key for key, _ in store.parts("Work")} == {"w1", "w2"}
    head = store.store.latest()
    assert head is not None
    assert store.store.snapshot(head).supports
