"""Kafka source connector: offset-bounded, window-bounded message streams.

Kafka topics carry whatever their producers wrote — no schema, per-producer
payload shapes — so every stream is a caller-declared binding of a
``StreamSpec`` and a topic name (the neo4j/valkey shape): no ``schemas.py``,
no topic or schema introspection. Each extract builds one throwaway,
strictly read-only consumer, resolves the first offset whose message
timestamp is at or after ``window.start`` for every partition of the bound
topic (``offsets_for_times``), assigns those offsets manually, and consumes
until messages reach ``window.end`` — half-open ``[start, end)`` — so reruns
of an unchanged topic are byte-identical.

Every record carries the fixed envelope: ``topic``, ``partition``,
``offset``, ``timestamp`` (broker timestamp as tz-aware UTC), ``key``,
``headers`` (compact JSON array of ``[name, value]`` pairs), and ``value``.
Any other declared column is projected from the message ``value`` parsed as
a JSON object; declared columns missing from an in-window message raise
before a single batch is emitted, and extra JSON keys never widen the
schema. Rows are sorted by ``(partition, offset)`` for a deterministic order
across partitions.

Consumption is strictly read-only: manual ``assign()`` only (never
``subscribe()``), ``enable.auto.commit=False``, no offset commit or store
call anywhere, and a unique per-extract ``group.id`` that exists only
because the client requires one. The ``confluent-kafka`` driver loads
lazily via the ``kafka`` extra (``pip install "balt-etl[kafka]"``).
"""

import json
import logging
import os
import uuid
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple

import pyarrow as pa
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["KafkaConnector", "KafkaSettings", "KafkaStream"]

_BOOTSTRAP_ENV = "BALT_KAFKA_BOOTSTRAP_SERVERS"
_DEFAULT_BOOTSTRAP = "localhost:9092"
_BATCH_ROWS = 10_000
_CONSUME_BATCH = 500
_CONSUME_TIMEOUT = 1.0
_METADATA_TIMEOUT = 10.0
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

#: Fixed envelope columns carried by every emitted record (delta spec).
_ENVELOPE = ("topic", "partition", "offset", "timestamp", "key", "headers", "value")

#: Client config key -> the ``BALT_KAFKA_*`` variable that supplies it.
_OPTIONAL_SETTINGS = (
    ("security_protocol", "security.protocol", "BALT_KAFKA_SECURITY_PROTOCOL"),
    ("sasl_mechanism", "sasl.mechanism", "BALT_KAFKA_SASL_MECHANISM"),
    ("sasl_username", "sasl.username", "BALT_KAFKA_SASL_USERNAME"),
    ("sasl_password", "sasl.password", "BALT_KAFKA_SASL_PASSWORD"),
)


class _Driver(NamedTuple):
    """The confluent-kafka symbols the connector uses, imported in one place."""

    Consumer: Any
    TopicPartition: Any
    KafkaError: Any
    KafkaException: Any
    timestamp_not_available: int


def _driver() -> _Driver:
    """Import the confluent-kafka driver on first use; a missing extra names the install target."""
    try:
        from confluent_kafka import (
            TIMESTAMP_NOT_AVAILABLE,
            Consumer,
            KafkaError,
            KafkaException,
            TopicPartition,
        )
    except ImportError as exc:
        raise ImportError(
            "the kafka connector requires the confluent-kafka driver; install it with "
            'pip install "balt-etl[kafka]"'
        ) from exc
    return _Driver(Consumer, TopicPartition, KafkaError, KafkaException, TIMESTAMP_NOT_AVAILABLE)


def _consumer_factory(config: dict[str, Any]) -> Any:
    """Build the confluent-kafka Consumer — the single seam tests replace."""
    return _driver().Consumer(config)


class KafkaSettings(BaseSettings):
    """Environment configuration (``BALT_KAFKA_*``) for the Kafka connector."""

    bootstrap_servers: str = _DEFAULT_BOOTSTRAP
    security_protocol: str | None = None
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: str | None = None

    model_config = SettingsConfigDict(env_prefix="BALT_KAFKA_")


@dataclass(frozen=True, slots=True)
class KafkaStream:
    """Binds a declared stream schema to one topic name."""

    spec: StreamSpec
    topic: str


class KafkaConnector:
    """Extract offset-bounded message streams from Kafka topics.

    Each stream is one topic plus one caller-declared ``StreamSpec``; the
    broker list comes from the constructor ``bootstrap_servers`` argument,
    falling back to ``BALT_KAFKA_BOOTSTRAP_SERVERS``, then ``localhost:9092``.
    """

    name = "kafka"

    def __init__(
        self,
        *,
        streams: tuple[KafkaStream, ...],
        bootstrap_servers: str | None = None,
    ) -> None:
        names = [stream.spec.name for stream in streams]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise ValueError(f"duplicate stream name(s): {duplicates!r}")
        self._streams = streams
        self._by_name = {stream.spec.name: stream for stream in streams}
        self._bootstrap_servers = bootstrap_servers

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        """Consume one window eagerly, close the consumer, validate, then emit.

        ``extract()`` is a plain function, not a generator: phases 1-2
        (consume, close, validate) finish before any batch exists, so the
        consumer is closed on every path — success, validation failure, or
        client error — even if the caller never iterates the result.
        """
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        driver = _driver()
        config, env_names = self._consumer_config()
        try:
            consumer = _consumer_factory(config)
        except Exception as exc:
            checked = f"; check {', '.join(env_names)}" if env_names else ""
            raise ValueError(f"kafka consumer configuration rejected: {exc}{checked}") from exc
        spec = definition.spec
        payload_columns = [column for column in spec.schema.names if column not in _ENVELOPE]
        try:
            try:
                assigned = _assign_window(consumer, driver, definition, window)
            except driver.KafkaException as exc:
                raise ConnectionError(f"kafka connection failed: {exc}") from exc
            try:
                entries = _consume(
                    consumer, driver, definition, window, payload_columns, assigned
                )
            except driver.KafkaException as exc:
                raise ConnectionError(f"kafka consumption failed: {exc}") from exc
        finally:
            consumer.close()
        rows = _project(spec, payload_columns, entries)
        batches = [
            pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
            for start in range(0, len(rows), _BATCH_ROWS)
        ]
        return iter(batches)

    def _resolve(self, stream: str) -> KafkaStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _consumer_config(self) -> tuple[dict[str, Any], list[str]]:
        """Resolve the client config; return it plus the env variables it drew from."""
        settings = KafkaSettings()
        env_names: list[str] = []
        bootstrap = self._bootstrap_servers
        if bootstrap is None:
            bootstrap = settings.bootstrap_servers
            if _BOOTSTRAP_ENV in os.environ:
                env_names.append(_BOOTSTRAP_ENV)
        config: dict[str, Any] = {
            "bootstrap.servers": bootstrap,
            # A unique throwaway group: group.id is mandatory for the client,
            # and nothing is ever committed under it (design Decision 8).
            "group.id": f"balt-extract-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
        }
        for attribute, key, env_name in _OPTIONAL_SETTINGS:
            value = getattr(settings, attribute)
            if value is not None:
                config[key] = value
                env_names.append(env_name)
        return config, env_names


def _epoch_us(value: datetime) -> int:
    """Exact epoch microseconds of an aware datetime (no float rounding)."""
    delta = value - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _assign_window(
    consumer: Any,
    driver: _Driver,
    definition: KafkaStream,
    window: ExtractWindow,
) -> set[int]:
    """Resolve each partition's start offset from ``window.start`` and assign it.

    ``offsets_for_times`` takes the lookup timestamp (epoch milliseconds) in
    ``TopicPartition.offset`` and returns the earliest offset whose message
    timestamp is >= it, or ``-1`` when the partition has no such message —
    exhausted partitions are skipped and never assigned.
    """
    topic = definition.topic
    start_ms = _epoch_us(window.start) // 1000
    metadata = consumer.list_topics(topic, timeout=_METADATA_TIMEOUT)
    topic_meta = metadata.topics.get(topic)
    partitions = sorted(topic_meta.partitions) if topic_meta is not None else []
    resolved = []
    for partition in partitions:
        [lookup] = consumer.offsets_for_times(
            [driver.TopicPartition(topic, partition, start_ms)]
        )
        if lookup.offset == -1:
            continue  # exhausted: nothing at or after window.start
        resolved.append(driver.TopicPartition(topic, partition, lookup.offset))
    if resolved:
        consumer.assign(resolved)
    return {topic_partition.partition for topic_partition in resolved}


def _consume(
    consumer: Any,
    driver: _Driver,
    definition: KafkaStream,
    window: ExtractWindow,
    payload_columns: Sequence[str],
    assigned: set[int],
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Pull in-window messages until every assigned partition ends or pauses.

    Per message: a ``_PARTITION_EOF`` event marks the partition done; any
    other client error is raised (translated upstream); a timestamp at or
    past ``window.end`` pauses the partition (per-partition timestamps are
    non-decreasing, so everything relevant precedes it); otherwise the
    half-open ``start <= ts < end`` filter keeps the message. The empty-poll
    timeout is pure I/O and never feeds window bounds.
    """
    spec = definition.spec
    topic = definition.topic
    start_us = _epoch_us(window.start)
    end_us = _epoch_us(window.end)
    pending = set(assigned)
    entries: list[tuple[dict[str, Any], dict[str, Any]]] = []
    while pending:
        messages = consumer.consume(num_messages=_CONSUME_BATCH, timeout=_CONSUME_TIMEOUT)
        if not messages:
            continue  # I/O poll only; window bounds never depend on it
        for message in messages:
            partition = message.partition()
            error = message.error()
            if error is not None:
                if error.code() == driver.KafkaError._PARTITION_EOF:
                    pending.discard(partition)
                    continue
                raise driver.KafkaException(error)
            if partition not in pending:
                continue  # paused, or already past EOF
            ts_type, ts_ms = message.timestamp()
            if ts_type == driver.timestamp_not_available:
                raise ValueError(
                    f"stream {spec.name!r}: message at partition {partition} offset "
                    f"{message.offset()} has no broker timestamp "
                    "(TIMESTAMP_NOT_AVAILABLE) and cannot be window-bounded"
                )
            if ts_ms * 1000 >= end_us:
                consumer.pause([driver.TopicPartition(topic, partition)])
                pending.discard(partition)
                continue
            if ts_ms * 1000 < start_us:
                continue  # below the resolved start (defensive under retention races)
            entries.append(_row(definition, message, ts_ms, payload_columns))
    return entries


def _row(
    definition: KafkaStream,
    message: Any,
    ts_ms: int,
    payload_columns: Sequence[str],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Decode one message into an envelope row plus its parsed JSON payload."""
    spec = definition.spec
    partition = message.partition()
    offset = message.offset()
    key = message.key()
    value = message.value()
    payload: dict[str, Any] = {}
    if payload_columns:
        payload = _parse_payload(spec.name, partition, offset, value, payload_columns)
    value_text = value.decode("utf-8") if value is not None else None
    row: dict[str, Any] = {
        "topic": message.topic(),
        "partition": partition,
        "offset": offset,
        "timestamp": _EPOCH + timedelta(milliseconds=ts_ms),
        "key": key.decode("utf-8") if key is not None else None,
        "headers": json.dumps(
            _header_pairs(message.headers()), separators=(",", ":"), ensure_ascii=False
        ),
        "value": value_text,
    }
    return row, payload


def _header_pairs(headers: Sequence[tuple[str, bytes | None]] | None) -> list[list[str | None]]:
    """Headers as an ordered ``[name, value]`` array — duplicates survive (a JSON object would collapse them)."""
    if not headers:
        return []
    return [
        [name, value.decode("utf-8") if value is not None else None]
        for name, value in headers
    ]


def _parse_payload(
    stream: str,
    partition: int,
    offset: int,
    value: bytes | None,
    payload_columns: Sequence[str],
) -> dict[str, Any]:
    """Parse a message value as a JSON object when payload columns are declared."""
    where = f"stream {stream!r}: message at partition {partition} offset {offset}"
    declared = sorted(payload_columns)
    if value is None:
        raise ValueError(
            f"{where} has a null (tombstoned) value but the stream declares "
            f"payload columns {declared!r}"
        )
    try:
        parsed = json.loads(value)
    except UnicodeDecodeError as exc:
        raise ValueError(f"{where} has a value that is not valid UTF-8: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ValueError(f"{where} has a value that is not valid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(
            f"{where} has a {type(parsed).__name__} value, not a JSON object; "
            f"the stream declares payload columns {declared!r}"
        )
    return parsed


def _project(
    spec: StreamSpec,
    payload_columns: Sequence[str],
    entries: list[tuple[dict[str, Any], dict[str, Any]]],
) -> list[dict[str, Any]]:
    """Phase 2: reject missing declared columns, then order by ``(partition, offset)``.

    Only declared payload columns are copied into each row — extra JSON keys
    never widen the schema, and a declared column absent from any in-window
    message raises naming the stream and the column with zero batches.
    """
    rows: list[dict[str, Any]] = []
    for row, payload in entries:
        missing = [column for column in payload_columns if column not in payload]
        if missing:
            raise ValueError(
                f"stream {spec.name!r}: declared column(s) {missing!r} missing from an "
                f"in-window message (partition {row['partition']}, offset {row['offset']}); "
                "dropped or renamed at the source?"
            )
        for column in payload_columns:
            row[column] = payload[column]
        rows.append(row)
    rows.sort(key=_row_order)
    return rows


def _row_order(row: dict[str, Any]) -> tuple[int, int]:
    """Deterministic order derived from the source itself (design Decision 6)."""
    return row["partition"], row["offset"]
