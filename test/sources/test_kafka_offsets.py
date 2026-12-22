"""Which Kafka offsets are committed, and when: only for batches the caller wrote."""

from __future__ import annotations

import json
from typing import Any

import pytest

from graflo.data_source import kafka as kafka_module
from graflo.data_source.kafka import KafkaConfig, KafkaDataSource, _OffsetLedger

TOPIC = "events"


class TestOffsetLedger:
    def test_nothing_is_committable_before_an_acknowledgement(self) -> None:
        ledger = _OffsetLedger()
        ledger.record({(TOPIC, 0): 2})
        assert ledger.take_committable() is None
        assert ledger.awaiting

    def test_an_acknowledged_batch_gives_its_positions(self) -> None:
        ledger = _OffsetLedger()
        assert ledger.record({(TOPIC, 0): 2}) == 0
        ledger.acknowledge(0)
        assert ledger.take_committable() == {(TOPIC, 0): 2}
        assert not ledger.awaiting

    def test_positions_are_handed_out_once(self) -> None:
        ledger = _OffsetLedger()
        ledger.record({(TOPIC, 0): 2})
        ledger.acknowledge(0)
        ledger.take_committable()
        assert ledger.take_committable() is None

    def test_a_later_batch_waits_for_the_earlier_one(self) -> None:
        ledger = _OffsetLedger()
        ledger.record({(TOPIC, 0): 2})
        ledger.record({(TOPIC, 0): 4})
        ledger.acknowledge(1)
        assert ledger.take_committable() is None
        ledger.acknowledge(0)
        assert ledger.take_committable() == {(TOPIC, 0): 4}

    def test_a_gap_stops_the_commit_before_it(self) -> None:
        ledger = _OffsetLedger()
        for end in (2, 4, 6):
            ledger.record({(TOPIC, 0): end})
        ledger.acknowledge(0)
        ledger.acknowledge(2)
        assert ledger.take_committable() == {(TOPIC, 0): 2}
        assert ledger.awaiting

    def test_recorded_positions_are_a_snapshot(self) -> None:
        ledger = _OffsetLedger()
        positions = {(TOPIC, 0): 2}
        ledger.record(positions)
        positions[(TOPIC, 0)] = 9
        ledger.acknowledge(0)
        assert ledger.take_committable() == {(TOPIC, 0): 2}

    def test_an_unknown_batch_is_refused(self) -> None:
        ledger = _OffsetLedger()
        ledger.record({(TOPIC, 0): 2})
        with pytest.raises(ValueError, match="batch 3"):
            ledger.acknowledge(3)


class _Message:
    def __init__(self, partition: int, offset: int, value: bytes) -> None:
        self._partition, self._offset, self._value = partition, offset, value

    def topic(self) -> str:
        return TOPIC

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def value(self) -> bytes:
        return self._value

    def key(self) -> None:
        return None

    def error(self) -> None:
        return None

    def headers(self) -> None:
        return None


class _EndOfPartition(_Message):
    """The event a consumer with ``enable.partition.eof`` gives at a partition's end."""

    def __init__(self, partition: int, offset: int, error: Any) -> None:
        super().__init__(partition, offset, b"")
        self._error = error

    def error(self) -> Any:
        return self._error


def _doc(partition: int, offset: int) -> _Message:
    return _Message(partition, offset, json.dumps({"n": offset}).encode())


class _Offset:
    def __init__(self, topic: str, partition: int, offset: int) -> None:
        self.topic, self.partition, self.offset = topic, partition, offset


class _Consumer:
    """A consumer that hands out a fixed list of messages and records commits.

    *ends* and *committed* script the broker for a bounded read: each
    partition's end offset and committed offset (none when absent). The
    partitions of *ends* are assigned at the first poll.
    """

    def __init__(
        self,
        messages: list[_Message],
        ends: dict[int, int] | None = None,
        committed: dict[int, int] | None = None,
    ) -> None:
        self._messages = list(messages)
        self._ends = ends or {}
        self._committed = committed or {}
        self._on_assign: Any = None
        self._read: dict[int, int] = {}
        self.commits: list[dict[tuple[str, int], int]] = []
        self.closed = False
        self.config: dict[str, str] = {}
        self.drained_polls = 0

    def subscribe(
        self, topics: list[str], on_assign: Any = None, on_revoke: Any = None
    ) -> None:
        del topics, on_revoke
        self._on_assign = on_assign

    def committed(self, partitions: list[Any], timeout: float) -> list[_Offset]:
        del timeout
        return [
            _Offset(tp.topic, tp.partition, self._committed.get(tp.partition, -1001))
            for tp in partitions
        ]

    def get_watermark_offsets(
        self, tp: Any, timeout: float, cached: bool
    ) -> tuple[int, int]:
        del timeout, cached
        return 0, self._ends[tp.partition]

    def position(self, partitions: list[Any]) -> list[_Offset]:
        return [
            _Offset(tp.topic, tp.partition, self._read.get(tp.partition, -1001))
            for tp in partitions
        ]

    def poll(self, timeout: float) -> _Message | None:
        del timeout
        assert not self.closed
        if self._on_assign is not None:
            on_assign, self._on_assign = self._on_assign, None
            on_assign(self, [_Offset(TOPIC, p, -1001) for p in sorted(self._ends)])
            return None
        if not self._messages:
            self.drained_polls += 1
            return None
        message = self._messages.pop(0)
        if message.error() is None:
            self._read[message.partition()] = message.offset() + 1
        return message

    def commit(self, offsets: list[Any], asynchronous: bool) -> None:
        assert not asynchronous and not self.closed
        self.commits.append({(tp.topic, tp.partition): tp.offset for tp in offsets})

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def consume(monkeypatch: pytest.MonkeyPatch):
    """Build a source over scripted messages; returns ``(source, consumer)``."""
    confluent_kafka = pytest.importorskip("confluent_kafka")

    def build(
        messages: list[_Message],
        ends: dict[int, int] | None = None,
        committed: dict[int, int] | None = None,
    ) -> tuple[KafkaDataSource, _Consumer]:
        consumer = _Consumer(messages, ends, committed)

        def built(config: dict[str, str]) -> _Consumer:
            consumer.config = config
            return consumer

        monkeypatch.setattr(
            kafka_module,
            "_import_confluent_kafka",
            lambda: (
                built,
                confluent_kafka.KafkaError,
                confluent_kafka.KafkaException,
                confluent_kafka.TopicPartition,
            ),
        )
        source = KafkaDataSource(
            config=KafkaConfig(
                bootstrap_servers="broker.invalid:9092",
                topics=[TOPIC],
                group_id="g",
                # Ends the read once the script is drained. A gap between two
                # scripted messages must never reach it, even on a loaded runner.
                idle_ms=50,
                poll_timeout_ms=1,
            )
        )
        return source, consumer

    return build


class TestCommits:
    def test_reading_alone_commits_nothing(self, consume) -> None:
        source, consumer = consume([_doc(0, n) for n in range(4)])

        batches = list(source.iter_batches(batch_size=2))
        source.close()

        assert [len(batch) for batch in batches] == [2, 2]
        assert consumer.commits == []
        assert consumer.closed

    def test_an_acknowledged_batch_is_committed(self, consume) -> None:
        source, consumer = consume([_doc(0, n) for n in range(4)])
        batches = source.iter_batches(batch_size=2)

        next(batches)
        source.acknowledge(0)
        next(batches)

        assert consumer.commits == [{(TOPIC, 0): 2}]

    def test_a_batch_written_out_of_order_waits_for_the_one_before(
        self, consume
    ) -> None:
        source, consumer = consume([_doc(0, n) for n in range(6)])

        list(source.iter_batches(batch_size=2))
        source.acknowledge(0)
        source.acknowledge(2)
        source.close()

        assert consumer.commits == [{(TOPIC, 0): 2}]

    def test_close_commits_the_batches_acknowledged_after_the_last_read(
        self, consume
    ) -> None:
        source, consumer = consume([_doc(0, n) for n in range(5)])

        batches = list(source.iter_batches(batch_size=2))
        for index in range(len(batches)):
            source.acknowledge(index)
        assert not consumer.closed
        source.close()

        assert consumer.commits[-1] == {(TOPIC, 0): 5}
        assert consumer.closed

    def test_every_partition_read_so_far_is_committed(self, consume) -> None:
        source, consumer = consume(
            [_doc(0, 0), _doc(1, 0), _doc(0, 1), _doc(0, 2)],
        )

        list(source.iter_batches(batch_size=2))
        source.acknowledge(0)
        source.acknowledge(1)
        source.close()

        assert consumer.commits == [{(TOPIC, 0): 3, (TOPIC, 1): 1}]

    def test_a_skipped_message_is_covered_by_the_next_batch(self, consume) -> None:
        source, consumer = consume(
            [_doc(0, 0), _Message(0, 1, b"not json"), _doc(0, 2)]
        )

        batches = list(source.iter_batches(batch_size=2))
        source.acknowledge(0)
        source.close()

        assert [[row["n"] for row in batch] for batch in batches] == [[0, 2]]
        assert consumer.commits == [{(TOPIC, 0): 3}]

    def test_an_empty_topic_leaves_nothing_open(self, consume) -> None:
        source, consumer = consume([])
        source.config.max_wait_ms = 5

        assert list(source.iter_batches(batch_size=2)) == []
        assert consumer.closed

    def test_close_ends_a_read_in_progress(self, consume) -> None:
        source, consumer = consume([_doc(0, n) for n in range(6)])
        batches = source.iter_batches(batch_size=2)
        next(batches)

        source.close()

        assert list(batches) == []
        assert consumer.closed

    def test_close_twice_is_harmless(self, consume) -> None:
        source, consumer = consume([_doc(0, 0)])
        list(source.iter_batches(batch_size=1))
        source.close()
        source.close()
        assert consumer.closed


class TestBoundedRead:
    """A bounded read ends at the offsets present when its partitions were assigned."""

    def test_a_source_is_unbounded_until_bound(self, consume) -> None:
        source, _ = consume([])
        assert not source.bounded

        source.bound_to_present()

        assert source.bounded

    def test_messages_past_the_end_at_assignment_are_left_for_the_next_read(
        self, consume
    ) -> None:
        source, consumer = consume([_doc(0, n) for n in range(5)], ends={0: 3})
        source.config.idle_ms = 10_000_000
        source.bound_to_present()

        batches = list(source.iter_batches(batch_size=10))

        assert [[row["n"] for row in batch] for batch in batches] == [[0, 1, 2]]
        assert len(consumer._messages) == 2

    def test_an_empty_topic_ends_at_once(self, consume) -> None:
        source, consumer = consume([], ends={0: 0, 1: 0})
        source.config.idle_ms = 10_000_000
        source.bound_to_present()

        assert list(source.iter_batches(batch_size=10)) == []
        assert consumer.closed

    def test_a_partition_starts_at_its_committed_offset(self, consume) -> None:
        source, _ = consume(
            [_doc(1, 4), _doc(1, 5)], ends={0: 2, 1: 6}, committed={0: 2, 1: 4}
        )
        source.bound_to_present()

        batches = list(source.iter_batches(batch_size=10))

        assert [[row["n"] for row in batch] for batch in batches] == [[4, 5]]

    def test_every_partition_is_read_to_its_end(self, consume) -> None:
        source, _ = consume([_doc(0, 0), _doc(1, 0), _doc(1, 1)], ends={0: 1, 1: 2})
        source.bound_to_present()

        rows = [
            row["n"] for batch in source.iter_batches(batch_size=1) for row in batch
        ]

        assert rows == [0, 0, 1]

    def test_a_read_ends_at_a_partition_whose_tail_is_never_delivered(
        self, consume
    ) -> None:
        confluent_kafka = pytest.importorskip("confluent_kafka")
        eof = confluent_kafka.KafkaError(confluent_kafka.KafkaError._PARTITION_EOF)
        # Offset 2 is a transaction marker: the position stops at 2, the end is 3.
        source, consumer = consume(
            [_doc(0, 0), _doc(0, 1), _EndOfPartition(0, 3, eof)], ends={0: 3}
        )
        source.config.max_wait_ms = 2_000  # the stop of a read that missed the end
        source.bound_to_present()

        rows = [
            row["n"] for batch in source.iter_batches(batch_size=10) for row in batch
        ]

        assert rows == [0, 1]
        assert consumer.config["enable.partition.eof"] == "true"
        assert consumer.drained_polls == 0
