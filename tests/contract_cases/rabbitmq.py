"""Contract case for RabbitMQConnector.

The broker is faked at the module-level ``_connection`` factory seam: the
fake serves one JSON message timestamped inside the canonical window
(2026-01-01T00:00Z → 2026-01-01T01:00Z) and then an empty-queue probe, so the
canonical-window contract passes without pika or a broker.
"""

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.rabbitmq import RabbitMQConnector, RabbitMQStream
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "RabbitMQConnector"


@dataclass
class _Method:
    delivery_tag: int
    redelivered: bool
    exchange: str
    routing_key: str


@dataclass
class _Properties:
    message_id: str | None
    timestamp: int | None
    content_type: str | None
    headers: dict[str, Any] | None


class _Channel:
    """Serves exactly one in-window message, then reports the queue empty."""

    def __init__(self) -> None:
        self._served = False

    def basic_get(self, queue: str, auto_ack: bool = True) -> tuple[Any, Any, Any]:
        del queue, auto_ack
        if self._served:
            return None, None, None
        self._served = True
        method = _Method(
            delivery_tag=1, redelivered=False, exchange="orders", routing_key="order.created"
        )
        properties = _Properties(
            message_id="m-1",
            timestamp=int(datetime(2026, 1, 1, 0, 30, tzinfo=UTC).timestamp()),
            content_type="application/json",
            headers=None,
        )
        return method, properties, b'{"order_id": "order-0001", "amount": 42}'


class _Connection:
    def channel(self) -> _Channel:
        return _Channel()

    def close(self) -> None:
        pass


def _connection(url: str) -> _Connection:
    del url
    return _Connection()


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured RabbitMQConnector over a fake connection serving the canonical window."""
    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("queue", pa.string()),
                pa.field("exchange", pa.string()),
                pa.field("routing_key", pa.string()),
                pa.field("message_id", pa.string()),
                pa.field("timestamp", pa.timestamp("us", tz="UTC")),
                pa.field("content_type", pa.string()),
                pa.field("headers", pa.string()),
                pa.field("body", pa.string()),
                pa.field("order_id", pa.string()),
                pa.field("amount", pa.int64()),
            ]
        ),
    )
    monkeypatch.setattr("balt.connectors.rabbitmq.connector._connection", _connection)
    return RabbitMQConnector(streams=(RabbitMQStream(spec=spec, queue="orders"),))
