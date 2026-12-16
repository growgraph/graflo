"""Persisted content hashes must not drift.

Commit ids, root ids, merge- and lift-recipe addresses and connector ids are
written to disk and compared across runs. Content hashes and commit ids are
SHA-256 over RFC 8785 bytes under ``gstl/canon@1`` (spec §6.4, §7.2); a
failure here means stored ids would no longer match.
"""

from __future__ import annotations

from graflo.architecture.contract.bindings.connectors import FileConnector
from graflo.architecture.evolution.aspects.recipe import LiftRecipe
from graflo.architecture.evolution.canonicalize import canonical_bytes
from graflo.architecture.evolution.commit import compute_commit_id
from graflo.architecture.evolution.hashing import stable_hash
from graflo.architecture.evolution.merge3 import MergeRecipe
from graflo.architecture.evolution.ops import AddVertexPropertiesOp


def test_the_canonical_rendering_is_rfc8785():
    """Sorted keys, no whitespace, raw UTF-8, ECMAScript number form."""
    assert (
        canonical_bytes({"b": [1, "é", 1.0, 1e21], "a": None})
        == b'{"a":null,"b":[1,"\xc3\xa9",1,1e+21]}'
    )


def test_canonical_stable_hash_is_unchanged():
    assert (
        stable_hash({"b": [1, "é"], "a": None})
        == "142f5fdb117ff4097772c11353ab45c1a635c83f25380e0a8b7aad1a2c21b142"
    )


def test_commit_id_is_unchanged():
    op = AddVertexPropertiesOp(additions={"a": ["y"]})
    commit_id = compute_commit_id(tree="t2", ops=[op], parents=["p1"], base="t1")
    assert commit_id == "c877babc4b05"


def test_root_commit_id_is_unchanged():
    assert compute_commit_id(tree="abc", scope="scope-1") == "87de425f02a6"
    assert compute_commit_id(tree="abc") == "c38d7e292c8f"


def test_connector_hash_is_unchanged():
    connector = FileConnector(regex=r"^a.*\.csv$")
    assert (
        connector.hash
        == "01ed3090d6b09691b11b9c35c20baf55c748d0135909b8a53d28f4f5b9a8d9c2"
    )


def test_merge_recipe_content_hash_is_unchanged():
    recipe = MergeRecipe(left="l", right="r", base="b")
    assert (
        recipe.content_hash()
        == "1410dea992378213097878d0ce1f98da03c519b550baa2c538fab25d67b7f0d7"
    )


def test_lift_recipe_content_hash_is_unchanged():
    recipe = LiftRecipe(
        base="b",
        aspects=["provenance"],
        versions={"provenance": 1},
        spec={"provenance_for": ["Ticket"]},
        graflo_version="0.0.0",
    )
    assert (
        recipe.content_hash()
        == "0ae56094d531e6fe6f6b1ade9f8b6f0b6cb5dba910576d4ddd062c9ddfccdc8c"
    )
