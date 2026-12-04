"""Decide how many batches of one data source may be in flight, and in what order they write.

Casting is per-document pure, so sibling batches may be cast concurrently.
Their writes are admitted in batch order (:class:`WriteTurns`): an upsert is
atomic, not ordered across concurrent transactions, and a later row of an
element must win as it does in a bulk run. A handful of configurations are
order- or state-dependent while casting too; this module is the single place
that names them and forces those sources back to strictly serial batch
processing.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from enum import StrEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from graflo.architecture.pipeline.runtime.resource import ResourceRuntime
    from graflo.hq.ingestion_parameters import IngestionParams

logger = logging.getLogger(__name__)


class SerialReason(StrEnum):
    """Why a data source must process its batches strictly one at a time."""

    USER_OVERRIDE = "user_override"
    DYNAMIC_EDGES = "dynamic_edges"
    EXTRA_WEIGHTS = "extra_weights"
    SECONDARY_IDENTITY = "secondary_identity_endpoints"


def effective_in_flight(
    runtime: ResourceRuntime | None,
    params: IngestionParams,
) -> tuple[int, SerialReason | None]:
    """Return ``(max_in_flight, reason)`` for one data source.

    ``max_in_flight`` is ``params.max_in_flight_batches`` unless a serial
    condition holds, in which case it is 1 and ``reason`` says why:

    - ``USER_OVERRIDE`` — ``max_in_flight_batches=1`` requested explicitly;
    - ``DYNAMIC_EDGES`` — dynamic edge feedback mutates the shared edge config
      *during* casting, so document order across batches is semantic;
    - ``EXTRA_WEIGHTS`` — weight enrichment reads the DB between the vertex and
      edge pushes (read-modify-write, racy across concurrent writers);
    - ``SECONDARY_IDENTITY`` — edges located by a secondary identity resolve
      their endpoints against database state, so a later batch's edges must not
      race an earlier batch's vertex writes.
    """
    if params.max_in_flight_batches == 1:
        return 1, SerialReason.USER_OVERRIDE
    if params.dynamic_edges:
        return 1, SerialReason.DYNAMIC_EDGES
    if runtime is not None:
        # getattr, not attribute access: duck-typed runtimes (test doubles,
        # minimal stubs) may not carry the full ResourceRuntime surface.
        config = getattr(runtime, "config", None)
        if config is not None and getattr(config, "extra_weights", None):
            return 1, SerialReason.EXTRA_WEIGHTS
        derivation = getattr(runtime, "edge_derivation", None)
        if derivation is not None and derivation.has_endpoint_matches():
            return 1, SerialReason.SECONDARY_IDENTITY
    return params.max_in_flight_batches, None


class WriteTurns:
    """Admits the writes of one data source's numbered batches in batch order.

    Batch *i* writes only after every batch before it has written, or failed;
    batches are numbered from 0. Casting is not held back, so it still runs
    ahead of the writes. Create one per data source, inside its event loop.
    """

    def __init__(self) -> None:
        self._next = 0
        self._changed = asyncio.Condition()

    @asynccontextmanager
    async def turn(self, index: int) -> AsyncGenerator[None]:
        """Hold batch *index*'s turn to write; the next batch's starts on exit."""
        async with self._changed:
            await self._changed.wait_for(lambda: self._next == index)
        try:
            yield
        finally:
            async with self._changed:
                self._next = index + 1
                self._changed.notify_all()
