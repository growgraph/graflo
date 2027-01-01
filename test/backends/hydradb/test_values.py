"""Offline checks for HydraDB identity hashing and value conversion."""

from __future__ import annotations

import datetime as dt

import pytest

from graflo.connections.hydradb import HydraDBConfig
from graflo.db.hydradb.values import (
    HydraDBValueError,
    convert_value,
    restore_document,
    vertex_hydra_id,
)
from graflo.onto import DBType


def test_the_same_identity_hashes_to_the_same_integer() -> None:
    doc = {"id": "a1", "full_name": "Ada"}
    first = vertex_hydra_id("Author", doc, ("id", "full_name"))
    second = vertex_hydra_id("Author", doc, ("id", "full_name"))
    assert first == second
    assert first >= 0


def test_two_vertex_types_with_the_same_identity_get_different_ids() -> None:
    doc = {"id": "1"}
    assert vertex_hydra_id("Author", doc, ("id",)) != vertex_hydra_id(
        "Paper", doc, ("id",)
    )


def test_a_date_becomes_an_iso_string() -> None:
    assert convert_value(dt.date(2020, 1, 2), field="day") == "2020-01-02"


def test_a_nested_object_is_refused() -> None:
    with pytest.raises(HydraDBValueError, match="does not store"):
        convert_value({"a": 1}, field="meta")


def test_restore_puts_the_original_id_back() -> None:
    doc = restore_document(
        {"id": 99, "_graflo_key": "k", "_graflo_orig_id": "a1", "name": "Ada"}
    )
    assert doc == {"id": "a1", "name": "Ada"}


def test_from_docker_env_reads_the_local_token() -> None:
    config = HydraDBConfig.from_docker_env()
    assert config.db_type == DBType.HYDRADB
    assert config.password == "local-development-token-32-bytes"
    assert config.database == "default"
    assert config.uri is not None and "7690" in config.uri
