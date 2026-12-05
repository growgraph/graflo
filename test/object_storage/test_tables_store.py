"""A graph-tables store on the S3 service of ``docker/seaweedfs``: emit, load, export, diff, lock.

Needs the service running (``docker/start-all.sh``); skipped when its
endpoint does not answer. The in-process suite (``test/hq/test_tables_s3.py``)
covers every verb against a fake S3 server; this one checks a real one.
"""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from graflo.connections.graph_tables import GraphTablesConfig
from graflo.connections.sources import FilesConnConfig
from graflo.hq.graph_engine import GraphEngine
from graflo.hq.tables.diff import diff_versions
from graflo.hq.tables.lock import StoreLockedError, acquire, holder, release
from graflo.hq.tables.store import TablesStore
from graflo.object_storage import (
    S3EndpointConfig,
    boto3_s3_client_from_endpoint,
    ensure_bucket_exists,
)
from test.bulk.contract import emit_version


@pytest.fixture
def root() -> FilesConnConfig:
    endpoint = S3EndpointConfig.from_docker_env()
    client = boto3_s3_client_from_endpoint(endpoint)
    try:
        ensure_bucket_exists(client, endpoint.bucket)
    except Exception as exc:
        pytest.skip(f"the S3 service at {endpoint.endpoint_url} does not answer: {exc}")
    files = endpoint.to_files_conn_config()
    return files.model_copy(update={"root": f"{files.root}/tables-{uuid4().hex[:8]}"})


def test_a_version_round_trips_through_the_s3_service(
    tmp_path: Path, root: FilesConnConfig
) -> None:
    version = emit_version(root, tmp_path / "emit")
    target = GraphTablesConfig(root=tmp_path / "db")
    engine = GraphEngine()
    engine.tables(root).load(
        target, version, mode="bulk", staging_dir=tmp_path / "load"
    )

    exported = engine.tables(root).export(target, tmp_path / "export", page_size=2)

    store = TablesStore(root)
    assert store.versions() == [version, exported]
    assert not diff_versions(store, version, exported).changed


def test_the_service_lets_one_run_at_a_time_hold_the_lock(
    root: FilesConnConfig,
) -> None:
    """The lock is a conditional create: the service must refuse the second one."""
    store = TablesStore(root).open(create=True)
    acquire(store, "run-a")
    try:
        with pytest.raises(StoreLockedError, match="run-a"):
            acquire(store, "run-b")
        held = holder(store)
        assert held is not None and held.run == "run-a"
    finally:
        release(store, "run-a")
    assert holder(store) is None


def test_drop_gc_and_verify_on_the_s3_service(
    tmp_path: Path, root: FilesConnConfig
) -> None:
    first = emit_version(root, tmp_path / "first")
    second = emit_version(root, tmp_path / "second")
    tables = GraphEngine().tables(root)

    tables.drop([first])
    deleted = tables.gc().deleted

    assert f"snapshots/{first}/snapshot.yaml" in deleted
    assert [v.id for v in tables.versions()] == [second]
    assert tables.verify(digests=True) == []
