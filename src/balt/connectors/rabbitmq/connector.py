"""RabbitMQ source connector: window-bounded, non-destructive queue extraction.

RabbitMQ classic queues offer no offset seek and no server-side time filter,
so the read posture is built around *never acknowledging*: every message is
pulled with ``basic_get(queue, auto_ack=False)``, rows are collected without a
single ``basic.ack``/``basic.nack``, and the connection is closed the moment
the extract ends or fails — the broker then automatically requeues every
unacked delivery, so the backlog is left exactly as found.

Window bounds derive solely from ``ExtractWindow``: the publisher-set AMQP
``timestamp`` property (epoch seconds) is converted to tz-aware UTC and
filtered against the half-open ``[start, end)`` interval; fetching stops at
the first message at or after ``window.end`` (the frontier) or when the queue
runs dry. Nothing here reads the wall clock, so reruns of an unchanged queue
are identical.

Each stream is a caller-declared ``RabbitMQStream(spec, queue)`` binding —
queues carry whatever their producers published, so no schema is
introspected. Every record carries the fixed envelope (``queue``,
``exchange``, ``routing_key``, ``message_id``, ``timestamp``,
``content_type``, ``headers``, ``body``); any other declared column is
projected from the message body parsed as a JSON object. Extra JSON keys
never widen the schema, and a declared column missing from an in-window
message raises before any batch is emitted.

The ``pika`` driver is loaded lazily via the ``rabbitmq`` extra
(``pip install "balt-etl[rabbitmq]"``); the rest of balt never needs it.
"""

import json
import logging
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlparse

import pyarrow as pa
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["RabbitMQConnector", "RabbitMQSettings", "RabbitMQStream"]

_URL_ENV = "BALT_RABBITMQ_URL"
_DEFAULT_URL = "amqp://localhost:5672/%2F"
_BATCH_ROWS = 10_000

#: Fixed envelope columns populated from the message itself (design Decision 6).
_ENVELOPE = frozenset(
    {
        "queue",
        "exchange",
        "routing_key",
        "message_id",
        "timestamp",
        "content_type",
        "headers",
        "body",
    }
)


class RabbitMQSettings(BaseSettings):
    """Environment-backed configuration for the RabbitMQ connector.

    Loads directly from ``BALT_RABBITMQ_URL``; the constructor's explicit
    ``url`` argument wins over the environment. The URL carries broker
    credentials and is never logged.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_RABBITMQ_")

    url: str = Field(
        default=_DEFAULT_URL,
        description=(
            "AMQP broker URL of the form amqp://user:pass@host/vhost "
            f"(environment variable: {_URL_ENV})."
        ),
    )


@dataclass(frozen=True, slots=True)
class RabbitMQStream:
    """Binds a declared stream schema to one AMQP queue."""

    spec: StreamSpec
    queue: str


def _pika() -> Any:
    """Import the pika driver on first use; a missing extra names the install target."""
    try:
        import pika
    except ImportError as exc:
        raise ImportError(
            "the rabbitmq connector requires the pika client; install it with "
            'pip install "balt-etl[rabbitmq]"'
        ) from exc
    return pika


def _connection(url: str) -> Any:
    """Open one thread-safe ``pika.Connection`` for an extract (the test seam).

    A URL the driver rejects becomes a config error naming ``BALT_RABBITMQ_URL``;
    the URL itself is never echoed (it carries credentials).
    """
    pika = _pika()
    try:
        parameters = pika.URLParameters(url)
    except Exception as exc:
        raise ValueError(
            f"invalid rabbitmq URL rejected by the driver ({_URL_ENV}): {exc}"
        ) from exc
    return pika.Connection(parameters)


class RabbitMQConnector:
    """Extract window-bounded message streams from RabbitMQ queues.

    Each stream is one queue plus the caller's declared ``StreamSpec``; the
    broker URL comes from the constructor, falling back to
    ``BALT_RABBITMQ_URL``, then to the local-broker default. Extraction is
    strictly non-destructive: no ack, no nack, no publish, no declaration.
    """

    name = "rabbitmq"

    def __init__(
        self,
        *,
        streams: tuple[RabbitMQStream, ...],
        url: str | None = None,
    ) -> None:
        self._url = url
        self._streams = streams
        self._by_name: dict[str, RabbitMQStream] = {}
        for stream in streams:
            if stream.spec.name in self._by_name:
                raise ValueError(f"duplicate stream name {stream.spec.name!r}")
            self._by_name[stream.spec.name] = stream

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        """Fetch, close, validate, then emit — all three phases run eagerly.

        Phase 1 resolves configuration, opens the connection, and collects
        every in-window row; ``finally`` closes the connection the moment the
        loop ends or fails, so by the time any batch exists every unacked
        delivery is already back in the queue. Phase 2 validates declared
        payload columns (zero batches on failure); phase 3 returns the
        batching iterator.
        """
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        spec = definition.spec
        url = _resolve_url(self._url)
        payload_columns = [column for column in spec.schema.names if column not in _ENVELOPE]
        try:
            connection = _connection(url)
        except (ImportError, ValueError):
            raise
        except Exception as exc:
            raise ConnectionError(f"rabbitmq connection failed: {exc}") from exc
        try:
            rows = _fetch(connection, definition, window, payload_columns)
        finally:
            connection.close()
        _validate(rows, spec, payload_columns)
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> RabbitMQStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _resolve_url(url: str | None) -> str:
    """Resolve the broker URL and reject configurations the driver could not use.

    ``url`` argument → ``BALT_RABBITMQ_URL`` → local-broker default. Errors
    name the environment variable and never echo the URL (it carries
    credentials).
    """
    resolved = url if url is not None else RabbitMQSettings().url
    try:
        parsed = urlparse(resolved)
        _ = parsed.port  # raises ValueError on an out-of-range/unparsable port
    except ValueError as exc:
        raise ValueError(
            f"invalid rabbitmq URL ({exc}); the URL comes from the constructor or the "
            f"{_URL_ENV} environment variable"
        ) from exc
    if parsed.scheme not in ("amqp", "amqps") or not parsed.hostname:
        raise ValueError(
            f"invalid rabbitmq URL: expected an amqp:// or amqps:// URL with a host; "
            f"the URL comes from the constructor or the {_URL_ENV} environment variable"
        )
    return resolved


def _fetch(
    connection: Any,
    definition: RabbitMQStream,
    window: ExtractWindow,
    payload_columns: list[str],
) -> list[dict[str, Any]]:
    """Pull messages until the frontier or an empty queue, keeping ``[start, end)``.

    Messages older than ``window.start`` are skipped (pre-window backlog); the
    first message at or after ``window.end`` stops fetching (queue delivery
    order is publish order in practice — see design.md Risks); an empty
    ``basic_get`` also stops the loop. No ack/nack/declare/publish call is
    ever issued — the connection close in the caller's ``finally`` requeues
    every unacked delivery.
    """
    try:
        channel = connection.channel()
    except Exception as exc:
        raise ConnectionError(f"rabbitmq connection failed: {exc}") from exc
    rows: list[dict[str, Any]] = []
    while True:
        try:
            method, properties, body = channel.basic_get(definition.queue, auto_ack=False)
        except Exception as exc:
            raise ConnectionError(f"rabbitmq fetch failed: {exc}") from exc
        if method is None:
            break  # queue drained
        timestamp = properties.timestamp
        if timestamp is None:
            raise ValueError(
                f"stream {definition.spec.name!r}: message id {properties.message_id!r} from "
                f"queue {definition.queue!r} has no AMQP timestamp property"
            )
        when = datetime.fromtimestamp(timestamp, tz=UTC)
        if when < window.start:
            continue  # pre-window backlog
        if when >= window.end:
            break  # frontier: never fetch past the window
        rows.append(_project(definition, method, properties, body, when, payload_columns))
    return rows


def _project(
    definition: RabbitMQStream,
    method: Any,
    properties: Any,
    body: bytes,
    when: datetime,
    payload_columns: list[str],
) -> dict[str, Any]:
    """Build one row: JSON payload first, fixed envelope last (envelope wins).

    The body is parsed as JSON only when payload columns are declared — a
    ``NULL``/binary or non-JSON body then raises naming the stream and message
    id; extra JSON keys are kept but never widen ``spec.schema`` (the batch
    schema is explicit).
    """
    spec = definition.spec
    try:
        decoded: str | None = body.decode("utf-8")
    except UnicodeDecodeError:
        decoded = None  # binary body mirrors kafka's nullable value
    row: dict[str, Any] = {}
    if payload_columns:
        row.update(_payload(decoded, properties, spec))
    row.update(
        {
            "queue": definition.queue,
            "exchange": method.exchange,
            "routing_key": method.routing_key,
            "message_id": properties.message_id,
            "timestamp": when,
            "content_type": properties.content_type,
            "headers": json.dumps(
                dict(properties.headers or {}), separators=(",", ":"), default=str
            ),
            "body": decoded,
        }
    )
    return row


def _payload(body: str | None, properties: Any, spec: StreamSpec) -> dict[str, Any]:
    """Parse the message body as the JSON object feeding the declared payload columns."""
    if body is None:
        raise ValueError(
            f"stream {spec.name!r}: message id {properties.message_id!r} has a non-UTF-8 "
            f"binary body but the stream declares payload column(s)"
        )
    try:
        parsed = json.loads(body)
    except ValueError as exc:
        raise ValueError(
            f"stream {spec.name!r}: message id {properties.message_id!r} body is not valid "
            f"JSON: {exc}"
        ) from exc
    if not isinstance(parsed, dict):
        raise ValueError(
            f"stream {spec.name!r}: message id {properties.message_id!r} body does not hold "
            f"a JSON object"
        )
    return parsed


def _validate(rows: list[dict[str, Any]], spec: StreamSpec, payload_columns: list[str]) -> None:
    """Phase 2: every in-window row must carry every declared payload column.

    Runs after the connection is closed and before any batch exists, so a
    missing declared column raises with zero batches emitted and never
    NULL-fills.
    """
    missing = sorted({column for row in rows for column in payload_columns if column not in row})
    if missing:
        raise ValueError(
            f"stream {spec.name!r}: in-window message(s) missing declared column(s) "
            f"{missing!r} (dropped or renamed?)"
        )


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    """Emit the validated rows as spec-exact batches in queue fetch order."""
    for start in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
