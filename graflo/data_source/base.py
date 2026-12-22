"""Base classes for data source abstraction.

This module defines the abstract base class and types for all data sources.
Data sources handle data retrieval from various sources (files, APIs, databases)
and provide a unified interface for batch iteration.
"""

import abc
from collections.abc import Iterator
from typing import Any

from pydantic import PrivateAttr

from graflo.architecture.base import ConfigBaseModel
from graflo.onto import BaseEnum


class DataSourceType(BaseEnum):
    """Types of data sources supported by the system.

    FILE: File-based data sources (JSON, JSONL, CSV/TSV)
    API: REST API data sources
    SQL: SQL database data sources
    IN_MEMORY: In-memory data sources (lists, DataFrames)
    SPARQL: RDF data sources (local files via rdflib, remote endpoints via SPARQLWrapper)
    KAFKA: Kafka topic consumers (JSON object payloads)
    """

    FILE = "file"
    API = "api"
    SQL = "sql"
    IN_MEMORY = "in_memory"
    SPARQL = "sparql"
    KAFKA = "kafka"


def _as_number(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


def later_watermark(candidate: object, current: object) -> bool:
    """True when *candidate* is past *current* as a watermark.

    Two numbers (or numeric strings) compare as numbers, anything else as text.
    """
    a, b = _as_number(candidate), _as_number(current)
    if a is not None and b is not None:
        return a > b
    return str(candidate) > str(current)


class AbstractDataSource(ConfigBaseModel, abc.ABC):
    """Abstract base class for all data sources.

    Data sources handle data retrieval from various sources and provide
    a unified interface for batch iteration. They are separate from Resources,
    which handle data transformation. Many DataSources can map to the same Resource.

    Attributes:
        source_type: Type of the data source
        resource_name: Name of the resource this data source maps to
            (set externally via DataSourceRegistry)
    """

    source_type: DataSourceType
    _resource_name: str | None = PrivateAttr(default=None)

    @property
    def resource_name(self) -> str | None:
        """Get the resource name this data source maps to.

        Returns:
            Resource name or None if not set
        """
        return self._resource_name

    @resource_name.setter
    def resource_name(self, value: str | None) -> None:
        """Set the resource name this data source maps to.

        Args:
            value: Resource name to set
        """
        self._resource_name = value

    @property
    def high_water(self) -> Any:
        """Largest watermark value the current iteration has yielded.

        ``None`` for a source without a declared watermark.
        """
        return None

    @property
    def bounded(self) -> bool:
        """Whether an iteration ends on its own, at the end of the data present
        when it starts. A stream source is bounded once :meth:`bound_to_present`
        is called."""
        return True

    def bound_to_present(self) -> None:
        """Make every later iteration end at the data present when it starts.

        A maintained run reads a finite input and commits it as one version,
        so it calls this before reading. A source that ends already ignores it.
        """

    @abc.abstractmethod
    def iter_batches(
        self, batch_size: int = 1000, limit: int | None = None
    ) -> Iterator[list[dict]]:
        """Iterate over data in batches.

        This method yields batches of documents (dictionaries) from the data source.
        Each batch is a list of dictionaries representing the data items.

        Args:
            batch_size: Maximum number of items per yielded batch (last batch may
                be smaller).
            limit: Cap on **total items** read from this source (rows, JSON
                documents, SPARQL subjects after grouping, etc.), not a cap on
                batches. ``None`` means read until the source is exhausted.

        Yields:
            list[dict]: Batches of documents as dictionaries

        Raises:
            NotImplementedError: Must be implemented by subclasses
        """
        raise NotImplementedError("Subclasses must implement iter_batches")

    def acknowledge(self, batch_index: int) -> None:
        """Say that a batch has been written to the target.

        A source that keeps a read position outside the process (a Kafka
        consumer group) advances it only past acknowledged batches, so a batch
        that was read and never written is read again. Other sources ignore
        the call.

        Args:
            batch_index: Position of the batch among those the current
                :meth:`iter_batches` call yielded, from 0.
        """

    def close(self) -> None:
        """Release what :meth:`iter_batches` opened. Safe to call more than once."""

    def __iter__(self) -> Iterator[dict[str, Any]]:  # ty: ignore[incompatible-method-override]
        """Make data source iterable, yielding individual items.

        Yields:
            dict: Individual documents
        """
        for batch in self.iter_batches(batch_size=1, limit=None):
            yield from batch
