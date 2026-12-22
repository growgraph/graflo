"""Graph runtime enumerations."""

from __future__ import annotations

from graflo.onto import BaseEnum


class EdgeMapping(BaseEnum):
    """Defines how edges are mapped between vertices.

    ALL: Maps all vertices to all vertices
    ONE_N: Maps one vertex to many vertices
    """

    ALL = "all"
    ONE_N = "1-n"


class EncodingType(BaseEnum):
    """Supported character encodings for data input/output."""

    ISO_8859 = "ISO-8859-1"
    UTF_8 = "utf-8"


class IndexType(BaseEnum):
    """The kind of a secondary index.

    PERSISTENT: Standard persistent index
    HASH: Hash-based index for fast lookups
    SKIPLIST: Sorted index using skip list data structure
    FULLTEXT: Index optimized for text search
    """

    PERSISTENT = "persistent"
    HASH = "hash"
    SKIPLIST = "skiplist"
    FULLTEXT = "fulltext"


class EdgeType(BaseEnum):
    """Whether an edge type is written by ingestion (direct) or read from structures already in the database (indirect).

    INDIRECT: Uses pre-existing DB structures and may be used after data ingestion
    DIRECT: Generated during ingestion from resource pipelines
    """

    INDIRECT = "indirect"
    DIRECT = "direct"


class EdgeDirection(BaseEnum):
    """Which orientations a read follows, relative to the anchor vertex.

    OUT: anchor is the edge source (the historical, and still default, behaviour)
    IN: anchor is the edge target
    ANY: either orientation — the correct reading of a logically undirected edge

    Not every backend can answer every value. Reverse reachability is free or
    cheap on most targets but is fixed at DDL time on TigerGraph; see
    :mod:`graflo.db.edge_direction_support`.
    """

    OUT = "out"
    IN = "in"
    ANY = "any"


class EdgeCastingType(BaseEnum):
    """Types of edge casting supported.

    PAIR: Edges are cast as pairs of vertices
    PRODUCT: Edges are cast as combinations of vertex sets
    """

    PAIR = "pair"
    PRODUCT = "product"
    COMBINATIONS = "combinations"
