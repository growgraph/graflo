"""A schema name reaches nGQL as one quoted token, or is refused (no Docker required)."""

from __future__ import annotations

import pytest

from graflo.architecture.schema.vertex import Property
from graflo.db.nebula.names import ngql_name
from graflo.db.nebula.query import (
    create_tag_index_ngql,
    create_tag_ngql,
    drop_space_ngql,
    fetch_docs_ngql,
    insert_vertices_ngql,
)
from graflo.filter.onto import FilterExpression
from graflo.onto import ExpressionFlavor

BREAKOUT = "x` () DROP SPACE prod #"


def test_a_name_is_one_quoted_token() -> None:
    assert ngql_name("Person") == "`Person`"
    assert ngql_name("has space-and.dot") == "`has space-and.dot`"


@pytest.mark.parametrize("name", ["", "a`b", BREAKOUT])
def test_a_name_nGQL_cannot_quote_is_refused(name: str) -> None:
    with pytest.raises(ValueError):
        ngql_name(name)


@pytest.mark.parametrize(
    "build",
    [
        lambda: drop_space_ngql(BREAKOUT),
        lambda: create_tag_ngql(BREAKOUT, []),
        lambda: create_tag_ngql("Person", [Property(name=BREAKOUT)]),
        lambda: create_tag_index_ngql("idx", "Person", [BREAKOUT]),
        lambda: fetch_docs_ngql(BREAKOUT),
        lambda: insert_vertices_ngql("Person", [BREAKOUT], [], max_bytes=1024),
    ],
)
def test_a_builder_refuses_a_name_with_a_backtick(build) -> None:
    with pytest.raises(ValueError, match="backtick"):
        build()


def test_an_ngql_filter_refuses_a_field_with_a_backtick() -> None:
    expr = FilterExpression.from_dict(["==", 1, BREAKOUT])

    with pytest.raises(ValueError, match="backtick"):
        expr(kind=ExpressionFlavor.NGQL, doc_name="v.`Person`")
    # Cypher escapes it by doubling.
    assert "``" in str(expr(kind=ExpressionFlavor.CYPHER, doc_name="n"))
