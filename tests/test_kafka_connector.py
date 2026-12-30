"""Unit tests for the Kafka connector: checklist cases + window/envelope/read-only cases.

The confluent-kafka consumer is faked at the module-level
``_consumer_factory`` seam (design Decision 10): the fake replays scripted
messages, resolves ``offsets_for_times`` against them, emits
``_PARTITION_EOF`` events when a partition runs dry, and records every call —
including ``commit``/``store_offsets``/``subscribe``, which must never occur.
The five-case checklist from AGENTS.md (populated / empty / idempotent /
error / schema drift) is joined by configuration precedence, window
semantics, deterministic ordering, envelope and payload projection,
lifecycle, and batching cases.
"""

import sys
from collections.abc import Iterator
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, override

import pyarrow as pa
import pytest
from confluent_kafka import (
    TIMESTAMP_CREATE_TIME,
    TIMESTAMP_NOT_AVAILABLE,
    KafkaError,
    KafkaException,
    TopicPartition,
)

from balt.connectors.kafka import KafkaConnector, KafkaStream
from balt.connectors.kafka import connector as kafka_connector
from balt.connectors.kafka.connector import KafkaSettings
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

SCHEMA = pa.schema(
    [
        pa.field("topic", pa.string()),
        pa.field("partition", pa.int32()),
        pa.field("offset", pa.int64()),
        pa.field("timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("key", pa.string(), nullable=True),
        pa.field("headers", pa.string()),
        pa.field("value", pa.string(), nullable=True),
        pa.field("kind", pa.string()),
    ]
)
SPEC = StreamSpec(name="events", schema=SCHEMA)

ENVELOPE_ONLY_SCHEMA = pa.schema([field for field in SCHEMA if field.name != "kind"])
ENVELOPE_ONLY_SPEC = StreamSpec(name="events", schema=ENVELOPE_ONLY_SCHEMA)

_ENV_VARS = (
    "BALT_KAFKA_BOOTSTRAP_SERVERS",
    "BALT_KAFKA_SECURITY_PROTOCOL",
    "BALT_KAFKA_SASL_MECHANISM",
    "BALT_KAFKA_SASL_USERNAME",
    "BALT_KAFKA_SASL_PASSWORD",
)


@pytest.fixture(autouse=True)
def _no_kafka_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_KAFKA_* variables must not leak into configuration tests."""
    for name in _ENV_VARS:
        monkeypatch.delenv(name, raising=False)


def _at(hour: int, minute: int = 0, second: int = 0) -> datetime:
    return datetime(2026, 1, 1, hour, minute, second, tzinfo=UTC)


class _FakeMessage:
    """One message (or client event) as ``Consumer.consume()`` would deliver it."""

    def __init__(
        self,
        partition: int,
        offset: int,
        ts: datetime,
        *,
        topic: str = "events",
        key: bytes | None = None,
        value: bytes | None = None,
        headers: list[tuple[str, bytes]] | None = None,
        ts_type: int = TIMESTAMP_CREATE_TIME,
        error: Any = None,
    ) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._ts_ms = int(ts.timestamp() * 1000)
        self._key = key
        self._value = value
        self._headers = headers
        self._ts_type = ts_type
        self._error = error

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def timestamp(self) -> tuple[int, int]:
        return (self._ts_type, self._ts_ms)

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes | None:
        return self._value

    def headers(self) -> list[tuple[str, bytes]] | None:
        return self._headers

    def error(self) -> Any:
        return self._error


class _Eof:
    """A ``_PARTITION_EOF`` event as delivered through ``Message.error()``."""

    def code(self) -> int:
        return KafkaError._PARTITION_EOF


class _ProtocolError:
    """A non-EOF client error as delivered through ``Message.error()``."""

    def code(self) -> int:
        return -1  # any code other than _PARTITION_EOF


class _FakeConsumer:
    """In-memory consumer replaying scripted messages through the real API shape.

    Records every method call; ``commit``/``store_offsets``/``subscribe``
    are recorded too, so tests can assert the read-only contract.
    """

    def __init__(
        self,
        config: dict[str, Any],
        messages: list[_FakeMessage],
        partitions: list[int] | None = None,
    ) -> None:
        self.config = config
        self._messages = messages
        self._partition_ids = partitions
        self.calls: list[tuple[str, Any]] = []
        self.assigned: dict[int, int] = {}
        self.paused: set[int] = set()
        self.delivered: set[tuple[int, int]] = set()
        self.eof_sent: set[int] = set()
        self.closed = False

    def list_topics(self, topic: str, timeout: float | None = None) -> SimpleNamespace:
        self.calls.append(("list_topics", topic))
        if self._partition_ids is not None:
            ids = list(self._partition_ids)
        else:
            ids = sorted({message.partition() for message in self._messages})
        return SimpleNamespace(
            topics={topic: SimpleNamespace(partitions={partition: None for partition in ids})}
        )

    def offsets_for_times(
        self, tps: list[TopicPartition], timeout: float | None = None
    ) -> list[TopicPartition]:
        self.calls.append(
            ("offsets_for_times", [(tp.topic, tp.partition, tp.offset) for tp in tps])
        )
        resolved: list[TopicPartition] = []
        for tp in tps:
            offset = -1
            for message in self._messages:
                if (
                    message.topic() == tp.topic
                    and message.partition() == tp.partition
                    and message.error() is None
                    and message.timestamp()[1] >= tp.offset
                ):
                    offset = message.offset()
                    break
            resolved.append(TopicPartition(tp.topic, tp.partition, offset))
        return resolved

    def assign(self, tps: list[TopicPartition]) -> None:
        self.calls.append(("assign", [(tp.partition, tp.offset) for tp in tps]))
        for tp in tps:
            self.assigned[tp.partition] = tp.offset

    def pause(self, tps: list[TopicPartition]) -> None:
        self.calls.append(("pause", [tp.partition for tp in tps]))
        for tp in tps:
            self.paused.add(tp.partition)

    def consume(self, num_messages: int = 1, timeout: float = -1) -> list[_FakeMessage]:
        self.calls.append(("consume", num_messages))
        batch: list[_FakeMessage] = []
        for message in self._messages:
            if len(batch) >= num_messages:
                break
            partition = message.partition()
            if partition not in self.assigned or partition in self.paused:
                continue
            if message.offset() < self.assigned[partition]:
                continue  # below the assigned start (the broker's post-seek view)
            if (partition, message.offset()) in self.delivered:
                continue
            self.delivered.add((partition, message.offset()))
            batch.append(message)
        if batch:
            return batch
        # Nothing deliverable: emit one EOF event per still-pending partition.
        for partition in sorted(self.assigned):
            if partition in self.paused or partition in self.eof_sent:
                continue
            if self._remaining(partition):
                continue
            self.eof_sent.add(partition)
            batch.append(
                _FakeMessage(
                    partition=partition,
                    offset=-1,
                    ts=datetime(1970, 1, 1, tzinfo=UTC),
                    error=_Eof(),
                )
            )
        return batch

    def commit(self, *args: Any, **kwargs: Any) -> None:
        self.calls.append(("commit", None))

    def store_offsets(self, *args: Any, **kwargs: Any) -> None:
        self.calls.append(("store_offsets", None))

    def subscribe(self, *args: Any, **kwargs: Any) -> None:
        self.calls.append(("subscribe", None))

    def close(self) -> None:
        self.closed = True
        self.calls.append(("close", None))

    def _remaining(self, partition: int) -> bool:
        start = self.assigned[partition]
        return any(
            message.partition() == partition
            and message.offset() >= start
            and (partition, message.offset()) not in self.delivered
            for message in self._messages
        )


class _BrokerDownConsumer(_FakeConsumer):
    """Raises from ``offsets_for_times`` like an unreachable cluster."""

    @override
    def offsets_for_times(
        self, tps: list[TopicPartition], timeout: float | None = None
    ) -> list[TopicPartition]:
        raise KafkaException("brokers unavailable")


class _DyingConsumer(_FakeConsumer):
    """Raises from ``consume`` like a connection dropped mid-fetch."""

    @override
    def consume(self, num_messages: int = 1, timeout: float = -1) -> list[_FakeMessage]:
        raise KafkaException("connection reset by broker")


class _Installed:
    """Holds the consumers produced by the patched factory (one per extract)."""

    def __init__(self) -> None:
        self.consumers: list[_FakeConsumer] = []

    @property
    def consumer(self) -> _FakeConsumer:
        assert self.consumers, "extract() has not created a consumer yet"
        return self.consumers[-1]


def _install(
    monkeypatch: pytest.MonkeyPatch,
    messages: list[_FakeMessage] | None = None,
    partitions: list[int] | None = None,
    consumer_cls: type[_FakeConsumer] = _FakeConsumer,
) -> _Installed:
    """Patch the consumer-factory seam with a fake replaying ``messages``."""
    installed = _Installed()
    script = MESSAGES if messages is None else messages

    def factory(config: dict[str, Any]) -> _FakeConsumer:
        consumer = consumer_cls(config, script, partitions)
        installed.consumers.append(consumer)
        return consumer

    monkeypatch.setattr(kafka_connector, "_consumer_factory", factory)
    return installed


def _connector(
    *,
    bootstrap_servers: str | None = None,
    streams: tuple[KafkaStream, ...] | None = None,
) -> KafkaConnector:
    if streams is None:
        streams = (KafkaStream(spec=SPEC, topic="events"),)
    return KafkaConnector(streams=streams, bootstrap_servers=bootstrap_servers)


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


#: Scripted delivery interleaves partitions; p0 offset 0 sits before the
#: window (seek skips it) and p0 offset 2 sits exactly at window.end.
MESSAGES: list[_FakeMessage] = [
    _FakeMessage(0, 0, _at(9, 59), key=b"stale", value=b'{"kind": "stale"}'),
    _FakeMessage(1, 0, _at(11, 59), key=b"k1", value=b'{"kind": "click"}'),
    _FakeMessage(
        0,
        1,
        _at(10, 0),
        key=b"k2",
        value=b'{"kind": "view", "extra": 1}',
        headers=[("trace", b"abc")],
    ),
    _FakeMessage(0, 2, _at(12, 0), key=b"k3", value=b'{"kind": "ignored"}'),
]


# --- streams and constructor ------------------------------------------------


def test_streams_returns_declared_specs_without_contacting_broker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    installed = _install(monkeypatch)
    connector = _connector()
    assert connector.streams() == (SPEC,)
    assert installed.consumers == []


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)


def test_duplicate_stream_names_rejected() -> None:
    with pytest.raises(ValueError, match="duplicate"):
        KafkaConnector(
            streams=(
                KafkaStream(spec=SPEC, topic="a"),
                KafkaStream(spec=SPEC, topic="b"),
            )
        )


# --- configuration ----------------------------------------------------------


def test_env_bootstrap_servers_used_when_constructor_omits_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_KAFKA_BOOTSTRAP_SERVERS", "env-broker:19092")
    installed = _install(monkeypatch)
    _connector().extract("events", WINDOW)
    assert installed.consumer.config["bootstrap.servers"] == "env-broker:19092"


def test_constructor_bootstrap_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_KAFKA_BOOTSTRAP_SERVERS", "env-broker:19092")
    installed = _install(monkeypatch)
    _connector(bootstrap_servers="ctor-broker:9092").extract("events", WINDOW)
    assert installed.consumer.config["bootstrap.servers"] == "ctor-broker:9092"


def test_default_bootstrap_when_neither_constructor_nor_env_sets_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    installed = _install(monkeypatch)
    _connector().extract("events", WINDOW)
    assert installed.consumer.config["bootstrap.servers"] == "localhost:9092"


def test_optional_sasl_settings_pass_through_when_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("BALT_KAFKA_SASL_MECHANISM", "PLAIN")
    monkeypatch.setenv("BALT_KAFKA_SASL_USERNAME", "svc-user")
    monkeypatch.setenv("BALT_KAFKA_SASL_PASSWORD", "svc-secret")
    installed = _install(monkeypatch)
    _connector().extract("events", WINDOW)
    config = installed.consumer.config
    assert config["security.protocol"] == "SASL_SSL"
    assert config["sasl.mechanism"] == "PLAIN"
    assert config["sasl.username"] == "svc-user"
    assert config["sasl.password"] == "svc-secret"


def test_consumer_config_is_read_only_with_unique_group_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    installed = _install(monkeypatch)
    _connector().extract("events", WINDOW)
    _connector().extract("events", WINDOW)
    configs = [consumer.config for consumer in installed.consumers]
    assert all(config["enable.auto.commit"] is False for config in configs)
    assert all(config["enable.partition.eof"] is True for config in configs)
    group_ids = [config["group.id"] for config in configs]
    assert all(group_id.startswith("balt-extract-") for group_id in group_ids)
    assert len(set(group_ids)) == 2  # unique per extract


def test_config_rejection_names_environment_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_KAFKA_SECURITY_PROTOCOL", "SASL_SSL")

    def factory(config: dict[str, Any]) -> Any:
        raise RuntimeError("invalid security.protocol")

    monkeypatch.setattr(kafka_connector, "_consumer_factory", factory)
    with pytest.raises(ValueError, match="BALT_KAFKA_SECURITY_PROTOCOL"):
        _connector().extract("events", WINDOW)


def test_missing_driver_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "confluent_kafka", None)
    with pytest.raises(ImportError, match=r"balt-etl\[kafka\]"):
        _connector().extract("events", WINDOW)


def test_settings_read_environment_directly(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_KAFKA_BOOTSTRAP_SERVERS", "env-broker:19092")
    assert KafkaSettings().bootstrap_servers == "env-broker:19092"


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_matches_spec(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 1 — populated window matching spec.schema."""
    _install(monkeypatch)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 2}


def test_2_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 2 — a zero-row window (all partitions exhausted) yields a valid stream."""
    _install(monkeypatch)
    later = ExtractWindow(
        start=datetime(2026, 1, 1, 13, tzinfo=UTC),
        end=datetime(2026, 1, 1, 14, tzinfo=UTC),
    )
    counts = assert_connector_contract(_connector(), later)
    assert counts == {"events": 0}


def test_3_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    installed = _install(monkeypatch)
    first = _rows_of(_connector().extract("events", WINDOW))
    second = _rows_of(_connector().extract("events", WINDOW))
    assert first == second
    assert len(installed.consumers) == 2  # a fresh consumer per extract


def test_4_malformed_payload_raises_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 4 — a non-JSON value with declared payload columns raises, zero batches."""
    messages = [_FakeMessage(0, 0, _at(10, 5), value=b"plainly not JSON")]
    _install(monkeypatch, messages)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not valid JSON"):
        emitted.extend(_connector().extract("events", WINDOW))
    assert emitted == []


def test_5a_added_source_key_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 5a — extra JSON keys in values never widen the declared schema."""
    _install(monkeypatch)
    batches = list(_connector().extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "extra" not in batches[0].schema.names


def test_5b_missing_declared_column_raises_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 5b — a declared column missing from the source raises, never NULL-fills."""
    messages = [_FakeMessage(0, 0, _at(10, 5), value=b'{"other": "x"}')]
    installed = _install(monkeypatch, messages)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="events'") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    assert "kind" in str(excinfo.value)
    assert emitted == []
    assert installed.consumer.closed


# --- window semantics -------------------------------------------------------


def test_half_open_window_filters_boundary_messages(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [
        _FakeMessage(0, 0, _at(9, 59), value=b'{"kind": "early"}'),
        _FakeMessage(0, 1, _at(10, 0), value=b'{"kind": "start"}'),
        _FakeMessage(0, 2, _at(11, 59), value=b'{"kind": "almost"}'),
        _FakeMessage(0, 3, _at(12, 0), value=b'{"kind": "late"}'),
    ]
    _install(monkeypatch, messages)
    rows = _rows_of(_connector().extract("events", WINDOW))
    assert [row["kind"] for row in rows] == ["start", "almost"]
    assert [row["offset"] for row in rows] == [1, 2]


def test_exhausted_partition_is_skipped_and_others_extracted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    messages = [
        _FakeMessage(0, 0, _at(9, 0), value=b'{"kind": "old"}'),
        _FakeMessage(1, 0, _at(10, 30), value=b'{"kind": "kept"}'),
    ]
    installed = _install(monkeypatch, messages)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 1}
    assert installed.consumer.assigned == {1: 0}  # partition 0 never assigned


def test_empty_partition_is_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [_FakeMessage(0, 0, _at(10, 30), value=b'{"kind": "kept"}')]
    installed = _install(monkeypatch, messages, partitions=[0, 1, 2])
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 1}
    assert set(installed.consumer.assigned) == {0}


def test_offsets_for_times_receives_window_start_in_epoch_ms(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    installed = _install(monkeypatch)
    _connector().extract("events", WINDOW)
    expected_ms = int(WINDOW.start.timestamp() * 1000)
    lookups = [value for name, value in installed.consumer.calls if name == "offsets_for_times"]
    assert lookups  # one lookup per partition
    for entries in lookups:
        assert all(entry[2] == expected_ms for entry in entries)


def test_historical_window_extracts_past_messages(monkeypatch: pytest.MonkeyPatch) -> None:
    # Both the messages and the window sit far in the past: results must
    # depend only on the window bounds, never on the current time.
    messages = [
        _FakeMessage(0, 0, datetime(2025, 6, 1, 12, tzinfo=UTC), value=b'{"kind": "old"}')
    ]
    _install(monkeypatch, messages)
    window = ExtractWindow(
        start=datetime(2025, 6, 1, 0, tzinfo=UTC),
        end=datetime(2025, 6, 2, 0, tzinfo=UTC),
    )
    counts = assert_connector_contract(_connector(), window)
    assert counts == {"events": 1}


def test_unavailable_timestamp_raises_naming_stream_partition_offset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    messages = [
        _FakeMessage(0, 0, _at(10, 5), ts_type=TIMESTAMP_NOT_AVAILABLE, value=b'{"kind": "x"}')
    ]
    installed = _install(monkeypatch, messages)
    with pytest.raises(ValueError, match=r"stream 'events'.*partition 0 offset 0") as excinfo:
        _connector().extract("events", WINDOW)
    assert "TIMESTAMP_NOT_AVAILABLE" in str(excinfo.value)
    assert installed.consumer.closed


def test_pause_at_window_end_stops_late_messages(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [
        _FakeMessage(0, 0, _at(10, 5), value=b'{"kind": "keep"}'),
        _FakeMessage(0, 1, _at(12, 0), value=b'{"kind": "stop"}'),
        _FakeMessage(0, 2, _at(12, 30), value=b'{"kind": "never"}'),
    ]
    installed = _install(monkeypatch, messages)
    rows = _rows_of(_connector().extract("events", WINDOW))
    # (0, 1) triggers the pause at window.end; (0, 2), even if it rides along
    # in the same fetch batch, is dropped because the partition is done.
    assert [row["offset"] for row in rows] == [0]
    assert installed.consumer.paused == {0}


def test_interleaved_delivery_is_reordered_by_partition_offset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    messages = [
        _FakeMessage(0, 0, _at(10, 5), value=b'{"kind": "a"}'),  # delivered 2nd
        _FakeMessage(1, 0, _at(10, 1), value=b'{"kind": "b"}'),  # delivered 1st
        _FakeMessage(0, 1, _at(10, 10), value=b'{"kind": "c"}'),  # delivered 4th
        _FakeMessage(1, 1, _at(10, 15), value=b'{"kind": "d"}'),  # delivered 3rd
    ]
    _install(monkeypatch, messages)
    rows = _rows_of(_connector().extract("events", WINDOW))
    assert [(row["partition"], row["offset"]) for row in rows] == [
        (0, 0),
        (0, 1),
        (1, 0),
        (1, 1),
    ]


# --- envelope and payload projection ----------------------------------------


def test_envelope_populated_from_message(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    rows = _rows_of(_connector().extract("events", WINDOW))
    assert rows[0] == {
        "topic": "events",
        "partition": 0,
        "offset": 1,
        "timestamp": _at(10, 0),
        "key": "k2",
        "headers": '[["trace","abc"]]',
        "value": '{"kind": "view", "extra": 1}',
        "kind": "view",
    }
    assert rows[1]["headers"] == "[]"  # a message without headers
    assert rows[1]["timestamp"] == _at(11, 59)


def test_duplicate_header_names_survive_as_pairs(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [
        _FakeMessage(
            0,
            0,
            _at(10, 5),
            value=b'{"kind": "x"}',
            headers=[("dup", b"1"), ("dup", b"2")],
        )
    ]
    _install(monkeypatch, messages)
    rows = _rows_of(_connector().extract("events", WINDOW))
    assert rows[0]["headers"] == '[["dup","1"],["dup","2"]]'


def test_tombstone_value_is_null_without_payload_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [_FakeMessage(0, 0, _at(10, 5), key=b"k", value=None)]
    _install(monkeypatch, messages)
    connector = _connector(streams=(KafkaStream(spec=ENVELOPE_ONLY_SPEC, topic="events"),))
    batches = list(connector.extract("events", WINDOW))
    rows = [row for batch in batches for row in batch.to_pylist()]
    assert rows[0]["value"] is None
    assert rows[0]["key"] == "k"


def test_tombstone_with_payload_columns_declared_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [_FakeMessage(0, 0, _at(10, 5), value=None)]
    installed = _install(monkeypatch, messages)
    with pytest.raises(ValueError, match="tombstoned") as excinfo:
        _connector().extract("events", WINDOW)
    assert "kind" in str(excinfo.value)
    assert installed.consumer.closed


def test_payload_missing_column_raises_naming_stream_and_column(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # one message carries kind, a later one does not: still zero batches
    messages = [
        _FakeMessage(0, 0, _at(10, 5), value=b'{"kind": "ok"}'),
        _FakeMessage(0, 1, _at(10, 6), value=b'{"nokind": true}'),
    ]
    _install(monkeypatch, messages)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="kind") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    assert "events" in str(excinfo.value)
    assert emitted == []


def test_batching_at_two_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [
        _FakeMessage(0, offset, _at(10, offset), value=b'{"kind": "x"}')
        for offset in range(5)
    ]
    _install(monkeypatch, messages)
    monkeypatch.setattr(kafka_connector, "_BATCH_ROWS", 2)
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)


# --- read-only guarantee and lifecycle --------------------------------------


def test_no_commit_store_offsets_or_subscribe(monkeypatch: pytest.MonkeyPatch) -> None:
    banned = {"commit", "store_offsets", "subscribe"}
    installed = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    assert banned.isdisjoint({name for name, _ in installed.consumer.calls})

    failed = _install(monkeypatch, consumer_cls=_DyingConsumer)
    with pytest.raises(ConnectionError):
        _connector().extract("events", WINDOW)
    assert banned.isdisjoint({name for name, _ in failed.consumer.calls})
    assert failed.consumer.assigned  # manual assign() happened


def test_close_on_success(monkeypatch: pytest.MonkeyPatch) -> None:
    installed = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    assert installed.consumer.closed


def test_connection_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    installed = _install(monkeypatch, consumer_cls=_BrokerDownConsumer)
    with pytest.raises(ConnectionError, match="kafka connection failed") as excinfo:
        _connector().extract("events", WINDOW)
    assert isinstance(excinfo.value.__cause__, KafkaException)
    assert "brokers unavailable" in str(excinfo.value)
    assert installed.consumer.closed


def test_consumption_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    installed = _install(monkeypatch, consumer_cls=_DyingConsumer)
    with pytest.raises(ConnectionError, match="kafka consumption failed") as excinfo:
        _connector().extract("events", WINDOW)
    assert isinstance(excinfo.value.__cause__, KafkaException)
    assert "connection reset by broker" in str(excinfo.value)
    assert installed.consumer.closed


def test_message_protocol_error_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [
        _FakeMessage(0, 0, _at(10, 5), value=b'{"kind": "x"}'),
        _FakeMessage(0, 1, _at(10, 6), error=_ProtocolError()),
    ]
    installed = _install(monkeypatch, messages)
    with pytest.raises(ConnectionError, match="kafka consumption failed") as excinfo:
        _connector().extract("events", WINDOW)
    assert isinstance(excinfo.value.__cause__, KafkaException)
    assert installed.consumer.closed


def test_close_on_validation_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [_FakeMessage(0, 0, _at(10, 5), value=b'{"other": "x"}')]
    installed = _install(monkeypatch, messages)
    with pytest.raises(ValueError, match="events'"):
        _connector().extract("events", WINDOW)
    assert installed.consumer.closed
