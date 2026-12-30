"""Unit tests for the RabbitMQ connector: five mandated cases + non-destructive guarantees.

The broker is faked at one seam — the module-level ``_connection`` factory in
``balt.connectors.rabbitmq.connector`` — so no pika install and no broker are
involved. The fake channel serves canned ``basic_get`` tuples in queue order
and records every broker method invoked, which lets these tests assert the
non-destructive posture directly: only ``basic_get(auto_ack=False)`` is ever
called, never ``basic_ack``/``basic_nack``/``queue_declare``/``exchange_declare``/
``basic_publish``, and the connection is closed on every path.
"""

import json
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.rabbitmq import RabbitMQConnector, RabbitMQStream
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

ENVELOPE_FIELDS = [
    pa.field("queue", pa.string()),
    pa.field("exchange", pa.string()),
    pa.field("routing_key", pa.string()),
    pa.field("message_id", pa.string()),
    pa.field("timestamp", pa.timestamp("us", tz="UTC")),
    pa.field("content_type", pa.string()),
    pa.field("headers", pa.string()),
    pa.field("body", pa.string()),
]
SCHEMA = pa.schema([*ENVELOPE_FIELDS, pa.field("order_id", pa.string()), pa.field("amount", pa.int64())])
ENVELOPE_ONLY_SCHEMA = pa.schema(ENVELOPE_FIELDS)

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)


@dataclass
class _Method:
    """GetOk method frame: everything the envelope reads, plus channel-scoped extras."""

    delivery_tag: int
    redelivered: bool
    exchange: str
    routing_key: str


@dataclass
class _Properties:
    """BasicProperties subset used by the connector."""

    message_id: str | None
    timestamp: int | None
    content_type: str | None
    headers: dict[str, Any] | None


Message = tuple[_Method, _Properties, bytes]


def _message(
    when: datetime | None,
    body: bytes,
    *,
    message_id: str | None = "m-1",
    exchange: str = "orders",
    routing_key: str = "order.created",
    content_type: str | None = "application/json",
    headers: dict[str, Any] | None = None,
) -> Message:
    method = _Method(delivery_tag=1, redelivered=False, exchange=exchange, routing_key=routing_key)
    timestamp = int(when.timestamp()) if when is not None else None
    properties = _Properties(
        message_id=message_id,
        timestamp=timestamp,
        content_type=content_type,
        headers=headers,
    )
    return method, properties, body


def _payload_body(order_id: str = "order-0001", amount: int = 42, **extra: Any) -> bytes:
    return json.dumps({"order_id": order_id, "amount": amount, **extra}).encode()


def _at(minute: int, hour: int = 10) -> datetime:
    return datetime(2026, 1, 1, hour, minute, tzinfo=UTC)


MESSAGES: list[Message] = [
    _message(_at(30), _payload_body("order-0001", 42), message_id="m-1"),
    _message(_at(45), _payload_body("order-0002", 7), message_id="m-2"),
]


class _FakeChannel:
    """Serves canned ``basic_get`` tuples in order and records every method called."""

    def __init__(self, messages: list[Message], get_error: Exception | None = None) -> None:
        self._messages = messages
        self._index = 0
        self._get_error = get_error
        #: ("basic_get", queue, auto_ack) tuples plus any forbidden broker call
        self.calls: list[tuple[str, Any, Any]] = []

    def basic_get(self, queue: str, auto_ack: bool = True) -> tuple[Any, Any, Any]:
        self.calls.append(("basic_get", queue, auto_ack))
        if self._get_error is not None:
            raise self._get_error
        if self._index >= len(self._messages):
            return None, None, None  # empty queue: (method, properties, body) are all None
        message = self._messages[self._index]
        self._index += 1
        return message

    # The connector must never call any of these; each records its invocation.
    def basic_ack(self, *args: Any, **kwargs: Any) -> None:
        self.calls.append(("basic_ack", args, kwargs))

    def basic_nack(self, *args: Any, **kwargs: Any) -> None:
        self.calls.append(("basic_nack", args, kwargs))

    def basic_reject(self, *args: Any, **kwargs: Any) -> None:
        self.calls.append(("basic_reject", args, kwargs))

    def queue_declare(self, *args: Any, **kwargs: Any) -> None:
        self.calls.append(("queue_declare", args, kwargs))

    def exchange_declare(self, *args: Any, **kwargs: Any) -> None:
        self.calls.append(("exchange_declare", args, kwargs))

    def basic_publish(self, *args: Any, **kwargs: Any) -> None:
        self.calls.append(("basic_publish", args, kwargs))


class _FakeConnection:
    """Stands in for ``pika.Connection``: fresh channel per extract, records close()."""

    def __init__(
        self,
        messages: list[Message],
        channel_error: Exception | None = None,
        get_error: Exception | None = None,
    ) -> None:
        self._messages = messages
        self._channel_error = channel_error
        self._get_error = get_error
        self.closed = False
        self.channel_count = 0
        self.channel_obj: _FakeChannel | None = None

    def channel(self) -> _FakeChannel:
        self.channel_count += 1
        if self._channel_error is not None:
            raise self._channel_error
        self.channel_obj = _FakeChannel(self._messages, self._get_error)
        return self.channel_obj

    def close(self) -> None:
        self.closed = True


def _install(
    monkeypatch: pytest.MonkeyPatch, messages: list[Message]
) -> tuple[_FakeConnection, list[str]]:
    """Patch the ``_connection`` factory seam; return it plus the URLs it was called with."""
    connection = _FakeConnection(list(messages))
    urls: list[str] = []

    def factory(url: str) -> _FakeConnection:
        urls.append(url)
        return connection

    monkeypatch.setattr("balt.connectors.rabbitmq.connector._connection", factory)
    return connection, urls


def _spec(name: str = "events", schema: pa.Schema = SCHEMA) -> StreamSpec:
    return StreamSpec(name=name, schema=schema)


def _stream(queue: str = "orders", spec: StreamSpec | None = None) -> RabbitMQStream:
    return RabbitMQStream(spec=spec if spec is not None else _spec(), queue=queue)


def _connector(
    url: str | None = None, streams: tuple[RabbitMQStream, ...] | None = None
) -> RabbitMQConnector:
    return RabbitMQConnector(
        url=url, streams=streams if streams is not None else (_stream(),)
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_rabbitmq_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_RABBITMQ_URL must not leak into configuration tests."""
    monkeypatch.delenv("BALT_RABBITMQ_URL", raising=False)


# --- configuration ---------------------------------------------------------


def test_env_url_used_when_constructor_omits_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_RABBITMQ_URL", "amqp://env-host:5672/%2F")
    _, urls = _install(monkeypatch, MESSAGES)
    list(_connector().extract("events", WINDOW))
    assert urls == ["amqp://env-host:5672/%2F"]


def test_constructor_url_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_RABBITMQ_URL", "amqp://env-host:5672/%2F")
    _, urls = _install(monkeypatch, MESSAGES)
    list(_connector(url="amqp://ctor-host:5672/%2F").extract("events", WINDOW))
    assert urls == ["amqp://ctor-host:5672/%2F"]


def test_default_url_when_neither_constructor_nor_env_sets_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, urls = _install(monkeypatch, MESSAGES)
    list(_connector().extract("events", WINDOW))
    assert urls == ["amqp://localhost:5672/%2F"]


def test_invalid_scheme_names_environment_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    connection, urls = _install(monkeypatch, MESSAGES)
    with pytest.raises(ValueError, match="BALT_RABBITMQ_URL"):
        _connector(url="bogus://host/vhost").extract("events", WINDOW)
    assert urls == []  # rejected before any connection attempt
    assert not connection.closed


def test_out_of_range_port_names_environment_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    _, urls = _install(monkeypatch, MESSAGES)
    with pytest.raises(ValueError, match="BALT_RABBITMQ_URL"):
        _connector(url="amqp://host:99999/%2F").extract("events", WINDOW)
    assert urls == []


def test_missing_extra_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "pika", None)  # forces the import to fail
    with pytest.raises(ImportError, match=r"balt-etl\[rabbitmq\]"):
        _connector().extract("events", WINDOW)


def test_unknown_stream_rejected_listing_declared_streams() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "events" in str(excinfo.value)


def test_duplicate_stream_names_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="duplicate stream name"):
        _connector(streams=(_stream(), _stream()))


def test_streams_returns_declared_specs_without_contacting_broker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection, urls = _install(monkeypatch, MESSAGES)
    connector = _connector(streams=(_stream(), _stream(queue="orders-archive", spec=_spec("other"))))
    assert connector.streams() == (_spec(), _spec("other"))
    assert urls == [] and connection.channel_count == 0


# --- failure translation -----------------------------------------------------


def test_connection_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    def factory(url: str) -> _FakeConnection:
        del url
        raise OSError("connection refused by server")

    monkeypatch.setattr("balt.connectors.rabbitmq.connector._connection", factory)
    with pytest.raises(ConnectionError, match="rabbitmq connection failed") as excinfo:
        _connector().extract("events", WINDOW)
    assert "connection refused by server" in str(excinfo.value)
    assert isinstance(excinfo.value.__cause__, OSError)


def test_channel_failure_is_chained_with_closed_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _FakeConnection(list(MESSAGES), channel_error=OSError("channel open failed"))

    def factory(url: str) -> _FakeConnection:
        del url
        return connection

    monkeypatch.setattr("balt.connectors.rabbitmq.connector._connection", factory)
    with pytest.raises(ConnectionError, match="rabbitmq connection failed") as excinfo:
        _connector().extract("events", WINDOW)
    assert "channel open failed" in str(excinfo.value)
    assert connection.closed


def test_fetch_failure_is_chained_and_closes_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _FakeConnection(list(MESSAGES), get_error=OSError("socket dropped mid-fetch"))

    def factory(url: str) -> _FakeConnection:
        del url
        return connection

    monkeypatch.setattr("balt.connectors.rabbitmq.connector._connection", factory)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="rabbitmq fetch failed") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    assert "socket dropped mid-fetch" in str(excinfo.value)
    assert isinstance(excinfo.value.__cause__, OSError)
    assert emitted == [] and connection.closed


def test_connection_closed_after_success(monkeypatch: pytest.MonkeyPatch) -> None:
    connection, _ = _install(monkeypatch, MESSAGES)
    list(_connector().extract("events", WINDOW))
    assert connection.closed


def test_connection_closed_after_validation_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    incomplete = [_message(_at(30), b'{"order_id": "order-0001"}', message_id="m-1")]
    connection, _ = _install(monkeypatch, incomplete)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="amount"):
        emitted.extend(_connector().extract("events", WINDOW))
    assert emitted == [] and connection.closed


def test_connection_closed_after_missing_timestamp_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection, _ = _install(monkeypatch, [_message(None, _payload_body(), message_id="m-9")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="m-9"):
        emitted.extend(_connector().extract("events", WINDOW))
    assert emitted == [] and connection.closed


# --- window semantics ---------------------------------------------------------


def test_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, MESSAGES)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": len(MESSAGES)}


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    connection, _ = _install(monkeypatch, [])
    connector = _connector()
    assert list(connector.extract("events", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 0}
    assert connection.closed


def test_all_messages_pre_window_yields_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [
        _message(_at(0, hour=9), _payload_body("order-0001", 1), message_id="m-1"),
        _message(_at(30, hour=9), _payload_body("order-0002", 2), message_id="m-2"),
    ]
    _install(monkeypatch, messages)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_half_open_boundaries_kept_and_dropped(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [
        _message(_at(59, hour=9), _payload_body("pre", 1), message_id="m-pre"),
        _message(_at(0), _payload_body("start", 2), message_id="m-start"),
        _message(_at(59), _payload_body("last", 3), message_id="m-last"),
        _message(_at(0, hour=12), _payload_body("frontier", 4), message_id="m-frontier"),
    ]
    _install(monkeypatch, messages)
    rows = _rows_of(_connector().extract("events", WINDOW))
    assert [row["order_id"] for row in rows] == ["start", "last"]


def test_fetching_stops_at_frontier(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [
        _message(_at(30), _payload_body("in-1", 1), message_id="m-1"),
        _message(_at(45), _payload_body("in-2", 2), message_id="m-2"),
        _message(_at(0, hour=12), _payload_body("frontier", 3), message_id="m-3"),
        _message(_at(30, hour=12), _payload_body("beyond", 4), message_id="m-4"),
    ]
    connection, _ = _install(monkeypatch, messages)
    rows = _rows_of(_connector().extract("events", WINDOW))
    assert [row["order_id"] for row in rows] == ["in-1", "in-2"]
    assert connection.channel_obj is not None
    gets = [call for call in connection.channel_obj.calls if call[0] == "basic_get"]
    assert len(gets) == 3  # stopped after fetching the frontier message


def test_pre_window_skip_fetches_until_window(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [
        _message(_at(0, hour=9), _payload_body("pre-1", 1), message_id="m-1"),
        _message(_at(30, hour=9), _payload_body("pre-2", 2), message_id="m-2"),
        _message(_at(30), _payload_body("in", 3), message_id="m-3"),
    ]
    connection, _ = _install(monkeypatch, messages)
    rows = _rows_of(_connector().extract("events", WINDOW))
    assert [row["order_id"] for row in rows] == ["in"]
    assert connection.channel_obj is not None
    gets = [call for call in connection.channel_obj.calls if call[0] == "basic_get"]
    assert len(gets) == 4  # two pre-window skips, the in-window message, then the empty probe


def test_historical_window_is_independent_of_current_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    old = ExtractWindow(
        start=datetime(2020, 6, 1, 12, tzinfo=UTC),
        end=datetime(2020, 6, 1, 13, tzinfo=UTC),
    )
    messages = [
        _message(
            datetime(2020, 6, 1, 12, 30, tzinfo=UTC),
            _payload_body("old-1", 5),
            message_id="m-old",
        )
    ]
    _install(monkeypatch, messages)
    counts = assert_connector_contract(_connector(), old)
    assert counts == {"events": 1}


def test_missing_timestamp_raises_naming_stream_and_message_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch, [_message(None, _payload_body(), message_id="m-9")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="timestamp") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    message = str(excinfo.value)
    assert "events" in message and "m-9" in message  # names the stream and the message id
    assert emitted == []


def test_queue_order_is_preserved(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [
        _message(_at(15), _payload_body(f"order-{n:04d}", n), message_id=f"m-{n}")
        for n in range(1, 4)
    ]
    _install(monkeypatch, messages)
    rows = _rows_of(_connector().extract("events", WINDOW))
    assert [row["order_id"] for row in rows] == ["order-0001", "order-0002", "order-0003"]


def test_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, MESSAGES)
    connector = _connector()
    first = _rows_of(connector.extract("events", WINDOW))
    second = _rows_of(connector.extract("events", WINDOW))
    assert first == second
    assert [row["order_id"] for row in first] == ["order-0001", "order-0002"]


# --- non-destructive guarantees ----------------------------------------------


def test_only_auto_ack_get_is_issued(monkeypatch: pytest.MonkeyPatch) -> None:
    connection, _ = _install(monkeypatch, MESSAGES)
    list(_connector().extract("events", WINDOW))
    assert connection.channel_obj is not None
    names = [call[0] for call in connection.channel_obj.calls]
    assert names == ["basic_get", "basic_get", "basic_get"]  # two messages + empty probe
    assert all(call[2] is False for call in connection.channel_obj.calls)  # auto_ack=False


def test_failed_extract_issues_no_ack_or_declare(monkeypatch: pytest.MonkeyPatch) -> None:
    incomplete = [_message(_at(30), b'{"order_id": "order-0001"}', message_id="m-1")]
    connection, _ = _install(monkeypatch, incomplete)
    with pytest.raises(ValueError, match="amount"):
        list(_connector().extract("events", WINDOW))
    assert connection.channel_obj is not None
    names = {call[0] for call in connection.channel_obj.calls}
    assert names == {"basic_get"}  # no ack/nack/declare/publish on the failure path either


# --- envelope and projection ---------------------------------------------------


def test_envelope_columns_are_populated_from_the_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    headers = {"trace": "abc", "attempt": 2}
    message = _message(
        _at(30),
        _payload_body(),
        message_id="m-7",
        exchange="orders.in",
        routing_key="order.created.v2",
        content_type="application/json",
        headers=headers,
    )
    _install(monkeypatch, [message])
    row = _rows_of(_connector().extract("events", WINDOW))[0]
    assert row["queue"] == "orders"
    assert row["exchange"] == "orders.in"
    assert row["routing_key"] == "order.created.v2"
    assert row["message_id"] == "m-7"
    assert row["timestamp"] == _at(30)
    assert row["content_type"] == "application/json"
    assert row["headers"] == '{"trace":"abc","attempt":2}'  # compact JSON object
    assert json.loads(row["body"]) == {"order_id": "order-0001", "amount": 42}


def test_absent_headers_render_as_empty_object(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, [_message(_at(30), _payload_body(), headers=None)])
    row = _rows_of(_connector().extract("events", WINDOW))[0]
    assert row["headers"] == "{}"


def test_nullable_envelope_columns_allow_missing_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    message = _message(
        _at(30),
        _payload_body(),
        message_id=None,
        content_type=None,
    )
    _install(monkeypatch, [message])
    row = _rows_of(_connector().extract("events", WINDOW))[0]
    assert row["message_id"] is None and row["content_type"] is None


def test_payload_columns_come_from_the_json_body(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, MESSAGES)
    row = _rows_of(_connector().extract("events", WINDOW))[0]
    assert row["order_id"] == "order-0001" and row["amount"] == 42


def test_envelope_only_stream_never_parses_json(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(schema=ENVELOPE_ONLY_SCHEMA)
    _install(monkeypatch, [_message(_at(30), b"not json at all")])
    rows = _rows_of(_connector(streams=(_stream(spec=spec),)).extract("events", WINDOW))
    assert rows[0]["body"] == "not json at all"


def test_binary_body_renders_null_in_envelope(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(schema=ENVELOPE_ONLY_SCHEMA)
    _install(monkeypatch, [_message(_at(30), b"\xff\xfe\x00binary")])
    rows = _rows_of(_connector(streams=(_stream(spec=spec),)).extract("events", WINDOW))
    assert rows[0]["body"] is None


def test_binary_body_with_payload_columns_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, [_message(_at(30), b"\xff\xfe\x00binary", message_id="m-4")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="m-4") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    assert "events" in str(excinfo.value)
    assert emitted == []


def test_non_json_body_with_payload_columns_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, [_message(_at(30), b"plain text, not json", message_id="m-5")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="m-5") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    assert "events" in str(excinfo.value)
    assert emitted == []


def test_non_object_json_body_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, [_message(_at(30), b"[1, 2, 3]", message_id="m-6")])
    with pytest.raises(ValueError, match="JSON object"):
        list(_connector().extract("events", WINDOW))


# --- batching ------------------------------------------------------------------


def test_batching_at_two_rows_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.rabbitmq.connector._BATCH_ROWS", 2)
    messages = [
        _message(_at(10 + n), _payload_body(f"order-{n:04d}", n), message_id=f"m-{n}")
        for n in range(1, 6)
    ]
    _install(monkeypatch, messages)
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(SCHEMA, check_metadata=False) for batch in batches)


# --- schema drift ----------------------------------------------------------------


def test_source_gained_key_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, [_message(_at(30), _payload_body(extra_key="newly_added"))])
    batches = list(_connector().extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added" not in batches[0].schema.names
    assert "newly_added" not in batches[0].to_pylist()[0]


def test_declared_column_missing_raises_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    body = b'{"order_id": "order-0001"}'  # 'amount' missing
    connection, _ = _install(monkeypatch, [_message(_at(30), body, message_id="m-1")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="amount") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    assert "events" in str(excinfo.value)  # names the stream
    assert emitted == [] and connection.closed
