"""What a connection can be used for, on two axes: records or a graph, read or written.

Each connection config class declares its abilities as class data, so they are
known without a driver and without contacting anything. ``Role`` and the fit
checks of :mod:`graflo.connections.kinds` are derived from them.
"""

from __future__ import annotations

from enum import StrEnum


class ConnectionAbility(StrEnum):
    """One thing a connection can be used for.

    - ``READ_RECORDS``: a connector reads its rows or documents, which a
      resource then casts.
    - ``WRITE_RECORDS``: graflo writes rows or files to it that are not a graph
      database's storage (a graph-tables store writes its tables there).
    - ``READ_GRAPH``: the whole graph it holds can be read back under a schema
      (export, migrate).
    - ``WRITE_GRAPH``: graflo writes a cast graph to it.
    """

    READ_RECORDS = "read_records"
    WRITE_RECORDS = "write_records"
    READ_GRAPH = "read_graph"
    WRITE_GRAPH = "write_graph"


__all__ = ["ConnectionAbility"]
