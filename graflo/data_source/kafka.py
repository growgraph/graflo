"""Kafka topic data source implementation.

Runtime consumer for Kafka connectors. Configuration is built by
:class:`~graflo.architecture.contract.bindings.KafkaConnector.build_kafka_config`
from contract fields plus runtime credentials from a connection provider.

Requires ``confluent-kafka`` (default package dependency).
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections.abc import Iterator
from typing import Any, Literal

from pydantic import Field, PrivateAttr

from graflo.architecture.base import ConfigBaseModel
from graflo.connections.sources import KafkaSecurityProtocol
from graflo.data_source.base import AbstractDataSource, DataSourceType

logger = logging.getLogger(__name__)


class KafkaConfig(ConfigBaseModel):
    """Merged runtime configuration for Kafka consumers.

    Built exclusively via :meth:`KafkaConnector.build_kafka_config`; not intended
    for direct construction in manifests or factory helpers.
    """

    bootstrap_servers: str
    security_protocol: KafkaSecurityProtocol = "PLAINTEXT"
    client_id: str | None = None
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: str | None = None
    topics: list[str]
    group_id: str
    auto_offset_reset: Literal["earliest", "latest"] = "earliest"
    value_encoding: Literal["json"] = "json"
    include_headers: bool = False
    idle_ms: int = 2000
    max_wait_ms: int | None = None
    poll_timeout_ms: int = 500
    row_annotations: dict[str, Any] = Field(default_factory=dict)

    def to_consumer_config(self) -> dict[str, str]:
        """Build a confluent-kafka consumer config dict."""
        cfg: dict[str, str] = {
            "bootstrap.servers": self.bootstrap_servers,
            "security.protocol": self.security_protocol,
            "group.id": self.group_id,
            "auto.offset.reset": self.auto_offset_reset,
            "enable.auto.commit": "false",
        }
        if self.client_id:
            cfg["client.id"] = self.client_id
        if self.sasl_mechanism:
            cfg["sasl.mechanism"] = self.sasl_mechanism
        if self.sasl_username is not None:
            cfg["sasl.username"] = self.sasl_username
        if self.sasl_password is not None:
            cfg["sasl.password"] = self.sasl_password
        return cfg


def _import_confluent_kafka():
    from graflo.util.extras import require

    ck = require("confluent_kafka", "kafka", feature="Kafka sources")
    return ck.Consumer, ck.KafkaError, ck.KafkaException, ck.TopicPartition


#: Next offset to read on each ``(topic, partition)``.
Positions = dict[tuple[str, int], int]

#: Seconds to wait for a partition's committed offset or end from the broker.
_BROKER_TIMEOUT_S = 10.0


class _PresentEnd:
    """Where each assigned partition ended when it was assigned, and where it starts.

    A bounded read stops once every partition it holds has been read to that
    end, or has reported its end of partition: the end offset counts records
    never delivered (transaction markers, aborted records), so the position may
    stop short of it. The end is taken once per partition, at its first
    assignment, so a message produced later is left to the next read.
    """

    def __init__(self, earliest: bool) -> None:
        self._earliest = earliest
        self.ends: Positions = {}
        self.starts: Positions = {}
        self.at_eof: set[tuple[str, int]] = set()
        self.assigned: set[tuple[str, int]] | None = None

    def on_assign(self, consumer: Any, partitions: list[Any]) -> None:
        committed = consumer.committed(partitions, timeout=_BROKER_TIMEOUT_S)
        for tp, done in zip(partitions, committed, strict=True):
            key = (tp.topic, tp.partition)
            low, high = consumer.get_watermark_offsets(
                tp, timeout=_BROKER_TIMEOUT_S, cached=False
            )
            self.ends.setdefault(key, high)
            start = done.offset if done.offset >= 0 else low if self._earliest else high
            self.starts.setdefault(key, start)
        self.assigned = (self.assigned or set()) | {
            (tp.topic, tp.partition) for tp in partitions
        }

    def on_revoke(self, consumer: Any, partitions: list[Any]) -> None:
        del consumer
        if self.assigned is not None:
            self.assigned -= {(tp.topic, tp.partition) for tp in partitions}

    def reached(self, consumer: Any, topic_partition: Any) -> bool:
        """Whether every partition held is read to its end; False before the first assignment."""
        if self.assigned is None:
            return False
        held = sorted(self.assigned)
        if not held:
            return True
        positions = consumer.position([topic_partition(t, p) for t, p in held])
        return all(
            (tp.topic, tp.partition) in self.at_eof
            or max(self.starts[(tp.topic, tp.partition)], tp.offset)
            >= self.ends[(tp.topic, tp.partition)]
            for tp in positions
        )


class _OffsetLedger:
    """Which offsets may be committed, given the batches acknowledged so far.

    Each yielded batch is recorded with the positions reached when it was
    yielded, on every partition read up to then. Offsets are handed out for the
    longest run of acknowledged batches from the first one: committing past a
    batch that was not written would skip it after a restart.

    Used from the polling thread and from whoever acknowledges; every
    operation is a single container operation or reads state only it advances.
    """

    def __init__(self) -> None:
        self._positions: list[Positions] = []
        self._acknowledged: set[int] = set()
        self._committed = -1

    def record(self, positions: Positions) -> int:
        """Record a yielded batch; returns its index."""
        self._positions.append(dict(positions))
        return len(self._positions) - 1

    def acknowledge(self, batch_index: int) -> None:
        if not 0 <= batch_index < len(self._positions):
            raise ValueError(
                f"batch {batch_index} was not yielded; "
                f"{len(self._positions)} batch(es) were"
            )
        self._acknowledged.add(batch_index)

    def take_committable(self) -> Positions | None:
        """Positions to commit now, or ``None`` when there is nothing new."""
        last = self._committed
        while last + 1 in self._acknowledged:
            last += 1
        if last == self._committed:
            return None
        self._committed = last
        return dict(self._positions[last])

    @property
    def awaiting(self) -> bool:
        """Whether a yielded batch has not been committed yet."""
        return self._committed < len(self._positions) - 1


def decode_kafka_json_value(raw: bytes | str | None) -> dict[str, Any] | None:
    """Decode a UTF-8 JSON object payload into a dict.

    Non-object JSON (arrays, scalars) and invalid UTF-8/JSON return ``None``.
    """
    if raw is None:
        return None
    if isinstance(raw, bytes):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None
    else:
        text = raw
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict):
        return None
    return payload


def _decode_headers(headers: list[tuple[str, bytes | None]] | None) -> dict[str, str]:
    if not headers:
        return {}
    out: dict[str, str] = {}
    for key, value in headers:
        if value is None:
            out[key] = ""
        else:
            try:
                out[key] = value.decode("utf-8")
            except UnicodeDecodeError:
                out[key] = value.hex()
    return out


def _message_to_doc(
    msg: Any,
    *,
    row_annotations: dict[str, Any],
    include_headers: bool,
) -> dict[str, Any] | None:
    decoded = decode_kafka_json_value(msg.value())
    if decoded is None:
        return None

    key = msg.key()
    if key is None:
        key_str: str | None = None
    elif isinstance(key, bytes):
        try:
            key_str = key.decode("utf-8")
        except UnicodeDecodeError:
            key_str = key.hex()
    else:
        key_str = str(key)

    meta: dict[str, Any] = {
        "_kafka_topic": msg.topic(),
        "_kafka_partition": msg.partition(),
        "_kafka_offset": msg.offset(),
        "_kafka_key": key_str,
    }
    if include_headers:
        meta["_kafka_headers"] = _decode_headers(msg.headers())

    return {**row_annotations, **meta, **decoded}


class KafkaDataSource(AbstractDataSource):
    """Data source that consumes JSON messages from Kafka topics.

    Delivery is at least once: an offset is committed only for a batch the
    caller acknowledged, so a batch that was read and not written is read
    again by the next run.
    """

    config: KafkaConfig
    source_type: DataSourceType = DataSourceType.KAFKA

    _consumer: Any = PrivateAttr(default=None)
    _ledger: _OffsetLedger = PrivateAttr(default_factory=_OffsetLedger)
    _bounded: bool = PrivateAttr(default=False)
    # Held around every use of the consumer, so `close` never meets a poll.
    _consumer_lock: Any = PrivateAttr(default_factory=threading.Lock)

    @property
    def bounded(self) -> bool:
        """Whether a read ends at the offsets present when it starts.

        An unbounded read ends only by ``limit``, ``max_wait_ms`` or
        ``idle_ms``, and the idle stop waits for a first message.
        """
        return self._bounded

    def bound_to_present(self) -> None:
        """Read each partition only to the end it had when it was assigned.

        The idle stop is then off: the read ends when every partition is read
        to that end, at once for a topic with nothing new. ``limit`` and
        ``max_wait_ms`` still end it sooner, leaving the rest to the next read.
        """
        self._bounded = True

    def acknowledge(self, batch_index: int) -> None:
        """Mark a batch as written. Its offsets are committed with the next poll,
        or by :meth:`close`, once every earlier batch is acknowledged too."""
        self._ledger.acknowledge(batch_index)

    def close(self) -> None:
        """Commit the acknowledged batches and leave the consumer group.

        Ends a read in progress: the iterator stops at its next poll.
        """
        with self._consumer_lock:
            consumer = self._consumer
            if consumer is None:
                return
            self._consumer = None
            try:
                self._commit_acknowledged(consumer)
            finally:
                consumer.close()

    def _commit_acknowledged(self, consumer: Any) -> None:
        positions = self._ledger.take_committable()
        if not positions:
            return
        _, _, _, TopicPartition = _import_confluent_kafka()
        consumer.commit(
            offsets=[
                TopicPartition(topic, partition, offset)
                for (topic, partition), offset in sorted(positions.items())
            ],
            asynchronous=False,
        )

    def iter_batches(
        self, batch_size: int = 1000, limit: int | None = None
    ) -> Iterator[list[dict]]:
        """Poll Kafka until limit, idle timeout, or max wait is reached; once
        :meth:`bound_to_present` is called, until the offsets present at the
        start are read.

        Offsets are committed only for acknowledged batches
        (:meth:`acknowledge`); reading alone commits nothing. Call
        :meth:`close` when done. Non-JSON-object payloads are skipped with a
        warning.
        """
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")

        Consumer, KafkaError, KafkaException, TopicPartition = _import_confluent_kafka()
        self.close()
        consumer_config = self.config.to_consumer_config()
        if self._bounded:
            consumer_config["enable.partition.eof"] = "true"
        consumer = Consumer(consumer_config)
        present: _PresentEnd | None = None
        if self._bounded:
            present = _PresentEnd(earliest=self.config.auto_offset_reset == "earliest")
            consumer.subscribe(
                list(self.config.topics),
                on_assign=present.on_assign,
                on_revoke=present.on_revoke,
            )
        else:
            consumer.subscribe(list(self.config.topics))
        ledger = _OffsetLedger()
        self._ledger = ledger
        self._consumer = consumer
        positions: Positions = {}

        batch: list[dict] = []
        total = 0
        started = time.monotonic()
        last_message_at: float | None = None
        poll_timeout_s = self.config.poll_timeout_ms / 1000.0
        idle_s = (
            self.config.idle_ms / 1000.0
            if self.config.idle_ms > 0 and present is None
            else None
        )
        max_wait_s = (
            self.config.max_wait_ms / 1000.0
            if self.config.max_wait_ms is not None
            else None
        )

        try:
            while True:
                now = time.monotonic()
                if max_wait_s is not None and (now - started) >= max_wait_s:
                    break
                # Idle stop only after at least one message (avoids exiting during
                # consumer-group assignment before backlog is readable).
                if (
                    idle_s is not None
                    and last_message_at is not None
                    and (now - last_message_at) >= idle_s
                ):
                    break
                if limit is not None and total >= limit:
                    break

                with self._consumer_lock:
                    if self._consumer is not consumer:
                        # Closed from outside: nothing more to read or commit.
                        return
                    if present is not None and present.reached(
                        consumer, TopicPartition
                    ):
                        break
                    self._commit_acknowledged(consumer)
                    try:
                        msg = consumer.poll(poll_timeout_s)
                    except KafkaException as e:
                        logger.error("Kafka poll failed: %s", e)
                        raise

                if msg is None:
                    continue

                err = msg.error()
                if err is not None:
                    if err.code() == KafkaError._PARTITION_EOF:
                        if present is not None:
                            present.at_eof.add((msg.topic(), msg.partition()))
                        continue
                    raise KafkaException(err)

                last_message_at = time.monotonic()
                # Before decoding: a skipped message is consumed too.
                positions[msg.topic(), msg.partition()] = msg.offset() + 1
                doc = _message_to_doc(
                    msg,
                    row_annotations=self.config.row_annotations,
                    include_headers=self.config.include_headers,
                )
                if doc is None:
                    logger.warning(
                        "Skipping non-JSON-object Kafka message topic=%s "
                        "partition=%s offset=%s",
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                    )
                    continue

                batch.append(doc)
                total += 1

                if len(batch) >= batch_size or (limit is not None and total >= limit):
                    ledger.record(positions)
                    yield batch
                    batch = []

                if limit is not None and total >= limit:
                    break

            if batch:
                ledger.record(positions)
                yield batch
        finally:
            # A batch still waiting for its acknowledgement keeps the consumer
            # open: `close` commits it. Otherwise nothing is left to do with it.
            if self._consumer is consumer and not ledger.awaiting:
                self.close()
