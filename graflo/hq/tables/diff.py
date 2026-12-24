"""Diff two graph-tables versions by ``_key`` and ``_hash``.

For each table, the two versions' rows are joined on ``_key``: a key only in
*b* is an insert, a key only in *a* a delete, and a key in both with another
``_hash`` an update. A table one version lacks is empty there. A table whose
file entries are equal in both versions is shared: it was not touched between
them, and is not read. Any two versions diff, since each holds the whole graph.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from graflo.architecture.graph_types.identifiers import EdgeId
from graflo.architecture.tables.contract import (
    HASH,
    KEY,
    SOURCE_PREFIX,
    TARGET_PREFIX,
    is_reserved,
)
from graflo.architecture.tables.layout import (
    EDGES_DIR,
    VERTICES_DIR,
    edge_stem,
    vertex_stem,
)
from graflo.architecture.tables.manifest import (
    EdgeTable,
    TableChanges,
    TableEntry,
    VersionDiff,
)
from graflo.hq.tables.read import (
    parquet_source,
    query_rows,
    sql_ident,
    sql_literal,
    typed_select,
)
from graflo.hq.tables.store import TablesStore

DIFF_FILE = "diff.yaml"
#: The extra column of :meth:`TableJoin.upserts`: fields *a* holds and *b* clears.
CLEARED = "graflo:cleared"


@dataclass(frozen=True)
class TableJoin:
    """One table in versions *a* and *b*, and the SQL that compares them."""

    kind: Literal["vertex", "edge"]
    name: str
    a: TableEntry | None
    b: TableEntry | None
    a_source: str | None
    b_source: str | None

    @property
    def shared(self) -> bool:
        """Both versions hold the same files, so nothing changed."""
        return (
            self.a is not None and self.b is not None and self.a.files == self.b.files
        )

    @property
    def columns(self) -> dict[str, str]:
        """*b*'s columns, or *a*'s for a table *b* lacks."""
        entry = self.b if self.b is not None else self.a
        assert entry is not None
        return dict(entry.columns)

    @property
    def edge_id(self) -> EdgeId:
        entry = self.b if self.b is not None else self.a
        assert isinstance(entry, EdgeTable)
        return entry.source, entry.target, entry.relation

    def counts(self, con: Any) -> TableChanges:
        """How many rows were inserted, updated and deleted."""
        if self.shared:
            return TableChanges(shared=True)
        if self.a_source is None or self.b_source is None:
            return TableChanges(
                inserted=self.b.rows if self.b is not None else 0,
                deleted=self.a.rows if self.a is not None else 0,
            )
        key, hash_ = sql_ident(KEY), sql_ident(HASH)
        inserted, updated, deleted = con.execute(
            f"SELECT count(*) FILTER (WHERE a.{key} IS NULL), "
            f"count(*) FILTER (WHERE a.{key} IS NOT NULL AND b.{key} IS NOT NULL "
            f"AND a.{hash_} <> b.{hash_}), "
            f"count(*) FILTER (WHERE b.{key} IS NULL) "
            f"FROM (SELECT {key}, {hash_} FROM {self.a_source}) a "
            f"FULL OUTER JOIN (SELECT {key}, {hash_} FROM {self.b_source}) b "
            f"ON a.{key} = b.{key}"
        ).fetchone()
        return TableChanges(inserted=inserted, updated=updated, deleted=deleted)

    def upserts(self, con: Any) -> Iterator[dict[str, Any]]:
        """*b*'s inserted and updated rows, each with :data:`CLEARED`.

        :data:`CLEARED` lists the fields the row's *a* version holds and *b*
        leaves null, so a writer can clear them. A column *b* lacks, a field
        none of its rows sets, is null there.
        """
        if self.b_source is None:
            return
        columns = self.columns
        select = typed_select(columns, "b")
        if self.a_source is None or self.a is None:
            sql = f"SELECT {select}, []::VARCHAR[] FROM {self.b_source} b"
        else:
            key, hash_ = sql_ident(KEY), sql_ident(HASH)
            cleared = [
                f"CASE WHEN a.{sql_ident(c)} IS NOT NULL"
                + (f" AND b.{sql_ident(c)} IS NULL" if c in columns else "")
                + f" THEN {sql_literal(c)} END"
                for c in self.a.columns
                if not is_reserved(c)
            ]
            cleared_list = (
                f"list_filter([{', '.join(cleared)}], lambda x: x IS NOT NULL)"
                if cleared
                else "[]::VARCHAR[]"
            )
            sql = (
                f"SELECT {select}, {cleared_list} FROM {self.b_source} b "
                f"LEFT JOIN {self.a_source} a ON a.{key} = b.{key} "
                f"WHERE a.{key} IS NULL OR a.{hash_} <> b.{hash_}"
            )
        yield from query_rows(con, sql, columns, (CLEARED,))

    def deletes(self, con: Any) -> Iterator[dict[str, Any]]:
        """*a*'s rows whose key *b* lacks."""
        if self.a_source is None or self.a is None:
            return
        columns = dict(self.a.columns)
        yield from query_rows(con, self._deleted_sql(columns), columns)

    def survivors(self, con: Any, deleted_from: TableJoin) -> Iterator[dict[str, Any]]:
        """*b*'s rows between the endpoint pairs of rows deleted from *deleted_from*.

        Deleting an edge removes every edge of its type between its endpoints,
        so these are written again afterwards.
        """
        if self.b_source is None or deleted_from.a is None:
            return
        pair = [c for c in self.columns if c.startswith((SOURCE_PREFIX, TARGET_PREFIX))]
        gone = deleted_from._deleted_sql({c: "" for c in pair}, typed=False)
        on = " AND ".join(
            f"b.{sql_ident(c)} IS NOT DISTINCT FROM g.{sql_ident(c)}" for c in pair
        )
        sql = (
            f"SELECT {typed_select(self.columns, 'b')} FROM {self.b_source} b "
            f"SEMI JOIN (SELECT DISTINCT * FROM ({gone})) g ON {on}"
        )
        yield from query_rows(con, sql, self.columns)

    def write_changes(self, con: Any, directory: Path, changes: TableChanges) -> None:
        """Write the inserted, updated and deleted rows as Parquet under *directory*.

        A kind of change *changes* counts no row of gets no file.
        """
        directory.mkdir(parents=True, exist_ok=True)
        key, hash_ = sql_ident(KEY), sql_ident(HASH)
        queries: dict[str, str] = {}
        if self.b_source is not None:
            queries["inserted"] = (
                f"SELECT * FROM {self.b_source}"
                if self.a_source is None
                else f"SELECT b.* FROM {self.b_source} b "
                f"ANTI JOIN (SELECT {key} FROM {self.a_source}) a ON a.{key} = b.{key}"
            )
            if self.a_source is not None:
                queries["updated"] = (
                    f"SELECT b.* FROM {self.b_source} b "
                    f"JOIN (SELECT {key}, {hash_} FROM {self.a_source}) a "
                    f"ON a.{key} = b.{key} WHERE a.{hash_} <> b.{hash_}"
                )
        if self.a_source is not None:
            queries["deleted"] = self._deleted_sql({}, typed=False, star=True)
        for change, sql in queries.items():
            if not getattr(changes, change):
                continue
            path = directory / f"{change}.parquet"
            con.execute(
                f"COPY ({sql}) TO {sql_literal(str(path))} "
                "(FORMAT PARQUET, COMPRESSION ZSTD)"
            )

    def _deleted_sql(
        self, columns: dict[str, str], *, typed: bool = True, star: bool = False
    ) -> str:
        assert self.a_source is not None
        if star:
            select = "a.*"
        elif typed:
            select = typed_select(columns, "a")
        else:
            select = ", ".join(f"a.{sql_ident(c)}" for c in columns)
        if self.b_source is None:
            return f"SELECT {select} FROM {self.a_source} a"
        key = sql_ident(KEY)
        return (
            f"SELECT {select} FROM {self.a_source} a "
            f"ANTI JOIN (SELECT {key} FROM {self.b_source}) b ON a.{key} = b.{key}"
        )


def table_joins(store: TablesStore, a: str | None, b: str) -> list[TableJoin]:
    """Every table of versions *a* and *b*: vertex tables first, then edge tables.

    With no *a*, every row of *b* is an insert.
    """
    snap_a, snap_b = None if a is None else store.snapshot(a), store.snapshot(b)

    def source(entry: TableEntry | None) -> str | None:
        if entry is None or not entry.files:
            return None
        return parquet_source(store, entry.files)

    joins: list[TableJoin] = []
    for kind, tables_a, tables_b in (
        ("vertex", snap_a.vertices if snap_a else {}, snap_b.vertices),
        ("edge", snap_a.edges if snap_a else {}, snap_b.edges),
    ):
        names = [*tables_b, *(n for n in tables_a if n not in tables_b)]
        for name in names:
            entry_a, entry_b = tables_a.get(name), tables_b.get(name)
            joins.append(
                TableJoin(
                    kind=kind,  # type: ignore[arg-type]
                    name=name,
                    a=entry_a,
                    b=entry_b,
                    a_source=source(entry_a),
                    b_source=source(entry_b),
                )
            )
    return joins


def diff_versions(
    store: TablesStore, a: str, b: str, *, out: Path | None = None
) -> VersionDiff:
    """What changed from version *a* to version *b*, table by table.

    With *out*, a new or empty directory, the changed rows are written there
    too: ``vertices/<type>/`` and ``edges/<edge>/`` each hold
    ``inserted.parquet`` and ``updated.parquet`` (rows as *b* holds them) and
    ``deleted.parquet`` (as *a* holds them), for tables with such rows, and
    ``diff.yaml`` holds the counts, written last.

    Raises:
        FileNotFoundError: The store holds no such version.
        ValueError: *out* holds files.
    """
    if out is not None:
        out = Path(out)
        if out.exists() and any(out.iterdir()):
            raise ValueError(f"{out} holds files; give a new or empty directory")
    diff = VersionDiff(a=a, b=b)
    con = store.connect()
    try:
        for join in table_joins(store, a, b):
            changes = join.counts(con)
            if join.kind == "vertex":
                diff.vertices[join.name] = changes
                subdir = f"{VERTICES_DIR}/{vertex_stem(join.name)}"
            else:
                diff.edges[join.name] = changes
                subdir = f"{EDGES_DIR}/{edge_stem(join.edge_id)}"
            if out is not None and changes.changed:
                join.write_changes(con, out / subdir, changes)
    finally:
        con.close()
    if out is not None:
        out.mkdir(parents=True, exist_ok=True)
        (out / DIFF_FILE).write_text(diff.dumps())
    return diff


__all__ = ["CLEARED", "DIFF_FILE", "TableJoin", "diff_versions", "table_joins"]
