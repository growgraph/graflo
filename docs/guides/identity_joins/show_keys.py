"""Print a class's properties and the vertex each record becomes in it.

The output is Markdown: a caption, then a table whose columns are properties.
"""

import asyncio
from typing import Any

from graflo import GraphManifest
from graflo.hq.document_caster import DocumentCaster
from graflo.hq.ingestion_parameters import IngestionParams

MISSING = "·"


def _short(value: Any) -> str:
    """A 64-character digest, cut to its first eight characters."""
    text = str(value)
    return text[:8] if len(text) == 64 else text


def _code(fields: Any) -> str:
    return ", ".join(f"`{f}`" for f in fields)


def table(caption: str, header: list[str], rows: list[list[str]]) -> None:
    """Print a caption and a Markdown table, then a blank line."""
    print(caption)
    print()
    for cells in [header, ["---"] * len(header), *rows]:
        print("| " + " | ".join(c.replace("|", "\\|") for c in cells) + " |")
    print()


def describe(manifest: GraphManifest, name: str) -> None:
    """Print class *name*: how it is keyed, and each property's part in that."""
    vertex = manifest.require_schema().core_schema.vertex_config[name]
    roles: dict[str, list[str]] = {p: [] for p in vertex.property_names}
    key = _code(vertex.identity)
    if vertex.identity_funnel is not None:
        caption = f"*{name}*: key {key}, a digest of the first branch a record fills"
        for number, branch in enumerate(vertex.identity_funnel.branches, 1):
            for field in branch.properties:
                roles[field].append(f"branch {number}")
    elif vertex.hash_identity_properties:
        digest = _code(vertex.hash_identity_properties)
        caption = f"*{name}*: key {key}, a digest of {digest}"
        for field in vertex.hash_identity_properties:
            roles[field].append("in the digest")
    else:
        caption = f"*{name}*: key {key}"
    for field in vertex.identity:
        roles[field].insert(0, "key")
    for lookup in vertex.secondary_identities:
        for field in lookup.properties:
            roles[field].append(f"lookup `{lookup.name}`")
    rows = [[f"`{p}`", ", ".join(r)] for p, r in roles.items()]
    table(caption, ["property", "identity"], rows)


def _columns(identity: list[str], names: list[str]) -> list[str]:
    return [*identity, *(n for n in names if n not in identity)]


def show(
    manifest: GraphManifest,
    records: dict[str, list[dict[str, Any]]],
    classes: list[str] | None = None,
) -> None:
    """Cast each record through its resource and print the vertex it becomes.

    Rows with the same key in a class are one vertex. An edge whose target a
    record names only by a lookup shows the values its target is found by.
    *classes* limits the vertex tables to those classes.
    """
    manifest.finish_init()
    vertices = manifest.require_schema().core_schema.vertex_config
    caster = DocumentCaster(manifest.require_ingestion_model())
    cast: dict[str, list[tuple[str, dict[str, Any]]]] = {}
    links: dict[tuple[str, str, str], list[tuple[str, dict, dict]]] = {}
    for resource, rows in records.items():
        for number, row in enumerate(rows, 1):
            label = f"*{resource}* #{number}"
            graph = asyncio.run(
                caster.cast_batch([row], resource, params=IngestionParams())
            ).graph
            for name, docs in graph.vertices.items():
                cast.setdefault(name, []).extend((label, doc) for doc in docs)
            for (source, target, relation), edges in graph.edges.items():
                links.setdefault((source, target, relation), []).extend(
                    (label, source_doc, found_by) for source_doc, found_by, _ in edges
                )
    for name, docs in cast.items():
        if classes is not None and name not in classes:
            continue
        vertex = vertices[name]
        columns = _columns(vertex.identity, vertex.property_names)
        groups: dict[tuple[str, ...], list[list[str]]] = {}
        for label, doc in docs:
            values = [_short(doc[c]) if c in doc else MISSING for c in columns]
            groups.setdefault(tuple(values[: len(vertex.identity)]), []).append(
                [label, *values]
            )
        table(
            f"*{name}*, one row per record; rows with the same"
            f" {_code(vertex.identity)} are one vertex",
            ["record", *(f"`{c}`" for c in columns)],
            [row for group in groups.values() for row in group],
        )
    for (source, target, relation), edges in links.items():
        keys = vertices[source].identity
        found = list(edges[0][2])
        table(
            f"*{source}* → *{target}*, edge `{relation}`: each record's *{target}*"
            f" is found by {_code(found)} among those already written",
            [
                "record",
                *(f"*{source}* `{k}`" for k in keys),
                *(f"*{target}* `{f}`" for f in found),
            ],
            [
                [label, *(str(doc[k]) for k in keys), *(str(by[f]) for f in found)]
                for label, doc, by in edges
            ],
        )
