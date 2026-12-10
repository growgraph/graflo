"""A typed loading job for a bulk load, and the delimited text it is fed.

Pure: nothing here opens a connection. :func:`loading_job` lays out one file
variable per vertex type and one per concrete edge ``(source, relation,
target)``, columns in the order the schema DDL declares the type's attributes;
:func:`create_job_gsql` renders it. :func:`vertex_line` and :func:`edge_line`
encode one folded row, :func:`split_body` packs lines into request bodies, and
:func:`check_load_response` refuses a load that did not take every line.

Fields are separated by :data:`SEP`, rows by :data:`EOL` and list items by
:data:`LIST_SEP`. The loader rejects a line holding any control character but
tab, and has no escape: a value holding a newline, a control character or a
separator cannot be fed verbatim, so its row encodes to ``None`` and the writer
sends it another way. Values are converted by
:func:`~graflo.db.tigergraph.values.stored_value`, as the upsert path does.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from functools import cache, cached_property, partial
from typing import Any, cast

from pydantic import BaseModel, ConfigDict

from graflo.architecture.schema import Schema
from graflo.db.bulk import StoredEdgeId
from graflo.db.property_type_support import tigergraph_type_for_property
from graflo.db.tigergraph.ddl_utils import (
    edge_identity_discriminator_properties,
    tigergraph_ddl_edge_projection,
)
from graflo.db.tigergraph.document_utils import extract_id
from graflo.db.tigergraph.schema_ddl import SchemaDdlBuilder
from graflo.db.tigergraph.values import (
    ColumnKind,
    column_kind,
    converter,
    value_text,
)
from graflo.onto import DBType

#: Field separator: printable, several characters, so text rarely holds it.
SEP = "~^|^~"
#: Row terminator.
EOL = "\n"
#: Separator of the items of a ``LIST`` or ``SET`` attribute; ``SPLIT`` takes one byte.
LIST_SEP = "^"
#: Request body cap: the default ``Nginx.ClientMaxBodySize`` in front of REST++.
MAX_BODY_BYTES = 200 * 1024 * 1024

#: Characters the loader rejects in a line: every control character but tab.
_UNREADABLE = re.compile(r"[\x00-\x08\x0a-\x1f]")


class LoadRejectedError(RuntimeError):
    """The target answered a load by skipping or rejecting lines."""


class LoadColumn(BaseModel):
    """One attribute of a type, as a column of its file."""

    model_config = ConfigDict(frozen=True)

    name: str
    gsql_type: str

    @property
    def kind(self) -> ColumnKind:
        return column_kind(self.gsql_type)

    @cached_property
    def encode(self) -> Callable[[Any], str | None]:
        """:func:`encode_value` for this column, chosen once by its type."""
        return column_encoder(self.gsql_type)


class VertexLoad(BaseModel):
    """The file of one vertex type: its attributes, primary id first."""

    model_config = ConfigDict(frozen=True)

    file_var: str
    vertex_type: str
    columns: tuple[LoadColumn, ...]

    @cached_property
    def encoders(self) -> tuple[tuple[str, Callable[[Any], str | None]], ...]:
        """``(attribute, encoder)`` per column, in file order."""
        return tuple((c.name, c.encode) for c in self.columns)


class EdgeLoad(BaseModel):
    """The file of one concrete edge: source id, target id, then the type's attributes."""

    model_config = ConfigDict(frozen=True)

    file_var: str
    edge_type: str
    source_type: str
    target_type: str
    stored_id: StoredEdgeId
    columns: tuple[LoadColumn, ...]

    @cached_property
    def encoders(self) -> tuple[tuple[str, Callable[[Any], str | None]], ...]:
        """``(attribute, encoder)`` per attribute column, in file order."""
        return tuple((c.name, c.encode) for c in self.columns)


class LoadingJob(BaseModel):
    """A loading job with one file variable per vertex type and per concrete edge."""

    model_config = ConfigDict(frozen=True)

    name: str
    graph: str
    vertices: tuple[VertexLoad, ...]
    edges: tuple[EdgeLoad, ...]

    def vertex(self, vertex_type: str) -> VertexLoad:
        """The file of *vertex_type*.

        Raises:
            KeyError: The schema declares no such vertex type.
        """
        for load in self.vertices:
            if load.vertex_type == vertex_type:
                return load
        raise KeyError(f"no vertex type {vertex_type!r} in loading job {self.name}")

    def edge(self, stored_id: StoredEdgeId) -> EdgeLoad:
        """The file of the concrete edge *stored_id*.

        Raises:
            KeyError: The schema declares no such edge.
        """
        for load in self.edges:
            if load.stored_id == stored_id:
                return load
        raise KeyError(f"no edge {stored_id!r} in loading job {self.name}")


def job_name(graph: str) -> str:
    """The bulk loading job's name in *graph*."""
    return f"graflo_bulk_{graph}"


def loading_job(schema: Schema, graph: str) -> LoadingJob:
    """The loading job for *schema*, columns in its DDL's attribute order.

    *schema* is the physical schema the DDL was applied from. Edge types shared
    by several endpoint pairs get one file per pair, each with every attribute
    of the type, so pairs never mix layouts in one file.

    Raises:
        ValueError: Two files would get the same variable name.
    """
    db = schema.resolve_db_aware(DBType.TIGERGRAPH)
    vc = db.vertex_config
    ec = db.edge_config

    vertices: list[VertexLoad] = []
    for vertex in schema.core_schema.vertex_config.vertices:
        types = {f.name: tigergraph_type_for_property(f) for f in vertex.properties}
        identity = list(vc.identity_properties(vertex.name))
        names = [f.name for f in vertex.properties]
        if len(identity) == 1:
            # PRIMARY_ID (or a single PRIMARY KEY attribute) is declared first.
            names = [identity[0], *(n for n in names if n != identity[0])]
        vertex_type = vc.vertex_dbname(vertex.name)
        vertices.append(
            VertexLoad(
                file_var=f"v_{vertex_type}",
                vertex_type=vertex_type,
                columns=tuple(
                    LoadColumn(name=n, gsql_type=types.get(n, "STRING")) for n in names
                ),
            )
        )

    # Grouped by stored type as the DDL groups them, in declaration order.
    by_type: dict[str, list[Any]] = {}
    for edge in schema.core_schema.edge_config.values():
        runtime = ec.runtime(edge)
        type_name = runtime.relation_name or f"{edge.source}_{edge.target}"
        by_type.setdefault(type_name, []).append((edge, runtime))

    edges: list[EdgeLoad] = []
    seen: set[StoredEdgeId] = set()
    for type_name, members in by_type.items():
        ddl_edges = [tigergraph_ddl_edge_projection(e, ec) for e, _ in members]
        attributes = SchemaDdlBuilder._edge_type_attributes(ddl_edges, type_name)
        types = {f.name: tigergraph_type_for_property(f) for f in attributes}
        discriminators = sorted(edge_identity_discriminator_properties(ddl_edges[0]))
        columns = tuple(
            LoadColumn(name=n, gsql_type=types.get(n, "STRING"))
            for n in [
                *discriminators,
                *(f.name for f in attributes if f.name not in discriminators),
            ]
        )
        for _edge, runtime in members:
            stored_id = (
                runtime.source_storage,
                runtime.relation_name,
                runtime.target_storage,
            )
            if stored_id in seen:
                continue
            seen.add(stored_id)
            edges.append(
                EdgeLoad(
                    file_var=(
                        f"e_{runtime.source_storage}__{type_name}"
                        f"__{runtime.target_storage}"
                    ),
                    edge_type=type_name,
                    source_type=runtime.source_storage,
                    target_type=runtime.target_storage,
                    stored_id=stored_id,
                    columns=columns,
                )
            )

    file_vars = [v.file_var for v in vertices] + [e.file_var for e in edges]
    clashes = sorted({v for v in file_vars if file_vars.count(v) > 1})
    if clashes:
        raise ValueError(f"loading job file variables clash: {clashes}")
    return LoadingJob(
        name=job_name(graph), graph=graph, vertices=tuple(vertices), edges=tuple(edges)
    )


def _value_expr(index: int, column: LoadColumn) -> str:
    if column.kind == "list":
        return f'SPLIT(${index}, "{LIST_SEP}")'
    return f"${index}"


def create_job_gsql(job: LoadingJob) -> str:
    """``CREATE LOADING JOB`` for *job*: file variables with no path, fed by POST.

    Vertices load with ``NEW_VERTEX_ONLY`` (the target is empty, so a vertex
    already there was written by this load), edges with ``VERTEX_MUST_EXIST``
    and explicit endpoint types, one ``LOAD`` per file.
    """
    # EOL is the loader's default newline; POST /ddl takes both from its URL.
    using = f'SEPARATOR="{SEP}", HEADER="false"'
    lines = [f"CREATE LOADING JOB {job.name} FOR GRAPH {job.graph} {{"]
    for var in [v.file_var for v in job.vertices] + [e.file_var for e in job.edges]:
        lines.append(f"  DEFINE FILENAME {var};")
    for v in job.vertices:
        values = ", ".join(_value_expr(i, c) for i, c in enumerate(v.columns))
        lines.append(
            f"  LOAD {v.file_var} TO VERTEX {v.vertex_type} VALUES ({values}) "
            f'USING {using}, NEW_VERTEX_ONLY="true";'
        )
    for e in job.edges:
        values = ", ".join(
            [
                f"$0 {e.source_type}",
                f"$1 {e.target_type}",
                *(_value_expr(i + 2, c) for i, c in enumerate(e.columns)),
            ]
        )
        lines.append(
            f"  LOAD {e.file_var} TO EDGE {e.edge_type} VALUES ({values}) "
            f'USING {using}, VERTEX_MUST_EXIST="true";'
        )
    lines.append("}")
    return "\n".join(lines)


# -- rows ---------------------------------------------------------------------


def readable(text: str) -> bool:
    """Whether the loader reads *text* as one field, unchanged."""
    return SEP not in text and _UNREADABLE.search(text) is None


def encode_value(value: Any, column: LoadColumn) -> str | None:
    """*value* as one field of *column*: ``""`` for null, ``None`` when it cannot be fed.

    The loader stores an empty field as the type's default, which is what an
    upsert of a null stores.

    Raises:
        TypeError: The value cannot be held by the column's type.
        ValueError: A number is not finite.
    """
    return column.encode(value)


def _encode_list(convert: Callable[[Any], Any], value: Any) -> str | None:
    if value is None:
        return ""
    items = [value_text(item) for item in convert(value)]
    # SPLIT drops an empty item and splits on every separator byte.
    if any(item == "" or LIST_SEP in item for item in items):
        return None
    text = LIST_SEP.join(items)
    return text if readable(text) else None


def _encode(convert: Callable[[Any], Any], value: Any) -> str | None:
    if value is None:
        return ""
    text = value_text(convert(value))
    return text if readable(text) else None


@cache
def column_encoder(gsql_type: str) -> Callable[[Any], str | None]:
    """:func:`encode_value` for a column of *gsql_type*."""
    encode = _encode_list if column_kind(gsql_type) == "list" else _encode
    return partial(encode, converter(gsql_type))


def _line(fields: list[str | None]) -> bytes | None:
    if None in fields:
        return None
    return (SEP.join(cast(list[str], fields)) + EOL).encode("utf-8")


def vertex_line(load: VertexLoad, doc: Mapping[str, Any]) -> bytes | None:
    """One vertex row, or ``None`` when a value cannot be fed verbatim."""
    return _line([encode(doc.get(name)) for name, encode in load.encoders])


_encode_id = column_encoder("STRING")


def edge_line(
    load: EdgeLoad,
    row: tuple[Mapping[str, Any], Mapping[str, Any], Mapping[str, Any]],
    match_keys_source: Sequence[str],
    match_keys_target: Sequence[str],
) -> bytes | None:
    """One edge row: endpoint ids as the upsert path builds them, then attributes.

    ``None`` when an id or a value cannot be fed verbatim.

    Raises:
        ValueError: An endpoint has no identity value.
    """
    source, target, props = row
    fields: list[str | None] = []
    for doc, keys in ((source, match_keys_source), (target, match_keys_target)):
        vid = extract_id(
            doc if isinstance(doc, dict) else dict(doc),
            keys if isinstance(keys, list | tuple) else list(keys),
        )
        if vid is None:
            raise ValueError(f"edge endpoint {dict(doc)!r} has no value for {keys}")
        fields.append(_encode_id(vid))
    fields.extend(encode(props.get(name)) for name, encode in load.encoders)
    return _line(fields)


def split_body(
    lines: Sequence[bytes], max_bytes: int = MAX_BODY_BYTES
) -> Iterator[tuple[bytes, int]]:
    """*lines* packed in order into bodies of at most *max_bytes*, with their line counts.

    Raises:
        ValueError: One line alone exceeds *max_bytes*.
    """
    part: list[bytes] = []
    size = 0
    for line in lines:
        if len(line) > max_bytes:
            raise ValueError(
                f"a row of {len(line)} bytes exceeds the {max_bytes}-byte body cap"
            )
        if size + len(line) > max_bytes:
            yield b"".join(part), len(part)
            part, size = [], 0
        part.append(line)
        size += len(line)
    if part:
        yield b"".join(part), len(part)


# -- responses ----------------------------------------------------------------

#: The only counters a clean load may report as non-zero.
_GOOD_COUNTERS = frozenset({"validLine", "validObject"})


def _counters(node: Any, path: str, out: list[tuple[str, str, int]]) -> None:
    """Every integer counter under *node*, as ``(path, name, value)``."""
    if isinstance(node, Mapping):
        for key, value in node.items():
            here = f"{path}.{key}" if path else str(key)
            if isinstance(value, int) and not isinstance(value, bool):
                out.append((here, str(key), value))
            else:
                _counters(value, here, out)
    elif isinstance(node, list):
        for i, value in enumerate(node):
            _counters(value, f"{path}[{i}]", out)


def check_load_response(response: Any, *, lines: int) -> None:
    """Refuse a load response unless every posted line was taken.

    A loading job skips a line it cannot parse and still answers success, and
    names its counters per cause (``badCharacter``, ``notEnoughToken``, …), so
    every counter but ``validLine`` and ``validObject`` must be zero, and every
    ``validLine`` must equal *lines*.

    Raises:
        LoadRejectedError: The response reports an error, a non-zero counter
            of any other name, or fewer valid lines than *lines*.
    """
    if not isinstance(response, Mapping):
        raise LoadRejectedError(f"unexpected loading response: {response!r}")
    if response.get("error"):
        raise LoadRejectedError(
            f"loading failed: {response.get('message') or response!r}"
        )
    counters: list[tuple[str, str, int]] = []
    _counters(response.get("results", response), "", counters)
    bad = [f"{p}={v}" for p, name, v in counters if v and name not in _GOOD_COUNTERS]
    if bad:
        raise LoadRejectedError(f"loading rejected lines: {', '.join(bad)}")
    valid = [v for _, name, v in counters if name == "validLine"]
    if not valid:
        raise LoadRejectedError(f"loading response reports no validLine: {response!r}")
    short = [n for n in valid if n != lines]
    if short:
        raise LoadRejectedError(f"loading accepted {short[0]} of {lines} lines")
