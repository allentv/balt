"""Contract case for KafkaConnector."""

from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest
from confluent_kafka import TIMESTAMP_CREATE_TIME, KafkaError, TopicPartition

from balt.connectors.kafka import KafkaConnector, KafkaStream
from balt.connectors.kafka import connector as kafka_connector
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "KafkaConnector"

_TOPIC = "events"
#: 2026-01-01T00:30:00Z in epoch milliseconds (inside the canonical window).
_MESSAGE_MS = 1_767_227_400_000


class _Eof:
    """A ``_PARTITION_EOF`` error code as delivered through ``Message.error()``."""

    def code(self) -> int:
        return KafkaError._PARTITION_EOF


class _Message:
    """One spec-exact in-window message (or a ``_PARTITION_EOF`` event)."""

    def __init__(self, error: object | None = None) -> None:
        self._error = error

    def topic(self) -> str:
        return _TOPIC

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return 0

    def timestamp(self) -> tuple[int, int]:
        return (TIMESTAMP_CREATE_TIME, _MESSAGE_MS)

    def key(self) -> bytes | None:
        return None

    def value(self) -> bytes | None:
        return b'{"id": 1}'

    def headers(self) -> list[tuple[str, bytes]]:
        return []

    def error(self) -> object | None:
        return self._error


class _Consumer:
    """In-memory consumer replaying one message, then EOF, for the gate window."""

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self.assigned: dict[int, int] = {}
        self.delivered = False
        self.eof_sent = False

    def list_topics(self, topic: str, timeout: float | None = None) -> SimpleNamespace:
        return SimpleNamespace(topics={topic: SimpleNamespace(partitions={0: None})})

    def offsets_for_times(
        self, tps: list[TopicPartition], timeout: float | None = None
    ) -> list[TopicPartition]:
        # the single message sits at/after every requested lookup timestamp
        return [TopicPartition(tp.topic, tp.partition, 0) for tp in tps]

    def assign(self, tps: list[TopicPartition]) -> None:
        for tp in tps:
            self.assigned[tp.partition] = tp.offset

    def pause(self, tps: list[TopicPartition]) -> None:
        pass

    def consume(self, num_messages: int = 1, timeout: float = -1) -> list[Any]:
        if not self.delivered and self.assigned:
            self.delivered = True
            return [_Message()]
        if self.assigned and not self.eof_sent:
            self.eof_sent = True
            return [_Message(error=_Eof())]
        return []

    def close(self) -> None:
        pass


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured KafkaConnector over an in-memory consumer fake."""
    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("topic", pa.string()),
                pa.field("partition", pa.int32()),
                pa.field("offset", pa.int64()),
                pa.field("timestamp", pa.timestamp("us", tz="UTC")),
                pa.field("key", pa.string(), nullable=True),
                pa.field("headers", pa.string()),
                pa.field("value", pa.string(), nullable=True),
                pa.field("id", pa.int64()),
            ]
        ),
    )

    def make_consumer(config: dict[str, Any]) -> _Consumer:
        return _Consumer(config)

    monkeypatch.setattr(kafka_connector, "_consumer_factory", make_consumer)
    return KafkaConnector(streams=(KafkaStream(spec=spec, topic=_TOPIC),))
