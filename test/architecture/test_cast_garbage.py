"""A cast leaves no reference cycles behind, so the cyclic collector has nothing
to find and allocation alone does not trigger passes over a batch being cast."""

from __future__ import annotations

import gc

import pytest
from suthing import FileHandle

from graflo.hq.caster import Caster
from test.conftest import fetch_manifest_obj


@pytest.mark.parametrize(("mode", "ext"), [("kg", "json"), ("ibes", "csv")])
def test_casting_a_record_leaves_no_cyclic_garbage(mode: str, ext: str) -> None:
    manifest = fetch_manifest_obj(mode)
    caster = Caster(manifest.require_schema(), manifest.require_ingestion_model())
    records = list(
        caster.normalize_resource(
            FileHandle.load_resource(f"test.data.{mode}", f"{mode}.{ext}.gz")
        )
    )[:20]
    runtime = caster.ingestion_model.fetch_resource(mode)
    runtime.cast_document(records[0])  # first-use caches are not garbage

    gc.collect()
    gc.disable()
    try:
        for record in records:
            runtime.cast_document(record)
        assert gc.collect() == 0
    finally:
        gc.enable()
