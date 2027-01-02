"""Amazon SQS source connector: window-bounded, non-destructive message streams.

SQS has no cursor operation at all — ``ReceiveMessage`` is the only read, and a
message leaves the queue only through an explicit ``DeleteMessage`` the
connector never issues — so windowing is client-side over the visible backlog:
every received message is filtered against the half-open
``[window.start, window.end)`` interval using the broker-assigned
``SentTimestamp`` system attribute (epoch milliseconds → tz-aware UTC, never
wall-clock), and the loop drains the ready backlog until the first empty
receive (long-polled, so empty genuinely means no ready messages). Standard
queues deliver with no ordering guarantee, so no frontier rule can soundly
stop the loop early — one out-of-window message proves nothing about later
messages.

Extraction is strictly read-only: no ``DeleteMessage``, no queue create or
delete, no ``SetQueueAttributes`` anywhere. Received messages are invisible to
other consumers while held, so each receive passes a generous per-request
``VisibilityTimeout`` and every receipt handle is returned to immediate
visibility with ``ChangeMessageVisibility(..., 0)`` in a ``finally`` — on
success and on failure, before any batch exists.

Streams are caller-declared ``AWSSqsStream(spec, queue_url)`` bindings — no
queue or schema introspection, because queue payloads are arbitrary. Every
record carries the fixed envelope (``queue``, ``message_id``,
``sent_timestamp``, ``attributes``, ``message_attributes``, ``body``); any
other declared column is projected from the body parsed as a JSON object, and
a declared column missing from an in-window message raises before any batch
is emitted. Rows are deduplicated by ``message_id``; standard queues sort by
``(sent_timestamp, message_id)`` while FIFO queues keep receive order, so an
unchanged queue yields byte-identical batches on rerun.

The ``boto3`` driver is loaded lazily via the ``aws-sqs`` extra
(``pip install "balt-etl[aws-sqs]"``); the region comes from the constructor
argument, ``BALT_AWS_SQS_REGION``, or the AWS SDK's standard region chain,
and credentials come exclusively from the SDK's standard credential chain.
"""

import base64
import importlib
import json
import logging
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["AWSSqsConnector", "AWSSqsSettings", "AWSSqsStream"]

_BATCH_ROWS = 10_000
#: Per-receive visibility override: outlasts a typical extract so receipt
#: handles stay valid until the ``finally`` releases them (a request
#: parameter, never a queue-attribute mutation).
_RECEIPT_VISIBILITY_SECONDS = 900
_MAX_MESSAGES_PER_RECEIVE = 10
#: Long polling: an empty response then genuinely means no ready messages.
_LONG_POLL_SECONDS = 10
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

#: Fixed envelope columns carried by every emitted record (delta spec);
#: any other declared column is payload projected from the JSON body.
_ENVELOPE = frozenset(
    {"queue", "message_id", "sent_timestamp", "attributes", "message_attributes", "body"}
)


class AWSSqsSettings(BaseSettings):
    """Environment configuration (``BALT_AWS_SQS_*``) for the aws-sqs connector.

    The only balt variable is ``BALT_AWS_SQS_REGION``; credentials are
    deliberately not re-plumbed — they resolve through the AWS SDK's
    standard chain (env keys, ``~/.aws`` profiles/SSO, container/instance
    providers, assume-role).
    """

    model_config = SettingsConfigDict(env_prefix="BALT_AWS_SQS_")

    region: str | None = None


def _boto3() -> Any:
    """Import boto3 on first use; a missing extra names the install target."""
    try:
        return importlib.import_module("boto3")
    except ImportError as exc:
        raise ImportError(
            "the aws-sqs connector requires the boto3 driver; install it with "
            'pip install "balt-etl[aws-sqs]"'
        ) from exc


def _client_factory(region: str | None) -> Any:
    """Build one SQS client per extract — the single seam tests replace."""
    return _boto3().client("sqs", region_name=region)


@dataclass(frozen=True, slots=True)
class AWSSqsStream:
    """Binds a declared stream schema to one queue URL."""

    spec: StreamSpec
    queue_url: str


class AWSSqsConnector:
    """Extract window-bounded message streams from SQS standard and FIFO queues.

    Each stream is one queue URL plus one caller-declared ``StreamSpec``; the
    region comes from the constructor ``region`` argument, falling back to
    ``BALT_AWS_SQS_REGION``, then the AWS SDK's standard region resolution.
    """

    name = "aws_sqs"

    def __init__(
        self,
        *,
        streams: tuple[AWSSqsStream, ...],
        region: str | None = None,
    ) -> None:
        names = [stream.spec.name for stream in streams]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise ValueError(f"duplicate stream name(s): {duplicates!r}")
        self._streams = streams
        self._by_name = {stream.spec.name: stream for stream in streams}
        self._region = region

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        """Drain one window's visible backlog, release everything, validate, then emit.

        ``extract()`` is a plain function, not a generator: phases 1-2
        (receive, release, validate) finish before any batch exists, so every
        receipt handle is returned to visibility on every path — success,
        validation failure, or API failure — even if the caller never iterates
        the result.
        """
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        spec = definition.spec
        payload_columns = [column for column in spec.schema.names if column not in _ENVELOPE]

        region = self._resolve_region()
        try:
            client = _client_factory(region)
        except ImportError:
            raise
        except Exception as exc:
            raise ConnectionError(f"aws-sqs client creation failed: {exc}") from exc

        # Phase 1: receive the visible backlog, then release every receipt
        # handle — on every path, before any batch exists.
        handles: list[str] = []
        entries: list[tuple[dict[str, Any], dict[str, Any]]] = []
        failure: Exception | None = None
        release_error: Exception | None = None
        try:
            try:
                entries = _receive(client, definition, window, payload_columns, handles)
            except Exception as exc:
                failure = exc
        finally:
            release_error = _release(client, handles)
        if failure is not None:
            raise failure
        if release_error is not None:
            raise ConnectionError(f"aws-sqs release failed: {release_error}") from release_error

        # Phase 2: validate declared payload columns before anything is emitted.
        if payload_columns:
            for row, payload in entries:
                missing = [column for column in payload_columns if column not in payload]
                if missing:
                    raise ValueError(
                        f"stream {spec.name!r}: message {row['message_id']!r} body is missing "
                        f"declared column(s) {missing}"
                    )
                row.update({column: payload[column] for column in payload_columns})

        # Phase 3: deduplicate redeliveries, then order deterministically —
        # standard queues sort on source metadata, FIFO keeps receive order.
        unique: dict[str, dict[str, Any]] = {}
        for row, _payload in entries:
            unique.setdefault(str(row["message_id"]), row)
        rows = list(unique.values())
        if not _is_fifo(definition.queue_url):
            rows.sort(key=_row_order)

        batches = [
            pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
            for start in range(0, len(rows), _BATCH_ROWS)
        ]
        return iter(batches)

    def _resolve(self, stream: str) -> AWSSqsStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _resolve_region(self) -> str | None:
        """Region precedence: constructor argument, ``BALT_AWS_SQS_REGION``, then the SDK chain."""
        if self._region:
            return self._region
        env_region = AWSSqsSettings().region
        if env_region:
            return env_region
        region = _boto3().Session().region_name
        if not region:
            raise ValueError(
                "aws-sqs: cannot resolve a region; pass region= to the constructor or set "
                "BALT_AWS_SQS_REGION (the AWS SDK's standard region chain is the fallback)"
            )
        return str(region)


def _receive(
    client: Any,
    definition: AWSSqsStream,
    window: ExtractWindow,
    payload_columns: Sequence[str],
    handles: list[str],
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Drain the visible backlog to an empty receive, decoding in-window rows.

    Every received ``ReceiptHandle`` is appended for release — including for
    pre-window and out-of-window messages, which were made invisible by the
    receive. The loop stops at the first empty response: there is no frontier
    rule because standard queues deliver with no ordering guarantee, so one
    out-of-window message proves nothing about later messages (design
    Decision 4). Window bounds come only from ``window``; the long-poll wait
    is pure I/O and never feeds them. A non-JSON body with declared payload
    columns raises here, in phase 1, with zero batches.
    """
    spec = definition.spec
    entries: list[tuple[dict[str, Any], dict[str, Any]]] = []
    while True:
        try:
            response = client.receive_message(
                QueueUrl=definition.queue_url,
                MaxNumberOfMessages=_MAX_MESSAGES_PER_RECEIVE,
                WaitTimeSeconds=_LONG_POLL_SECONDS,
                VisibilityTimeout=_RECEIPT_VISIBILITY_SECONDS,
                MessageSystemAttributeNames=["All"],
            )
        except Exception as exc:
            raise ConnectionError(f"aws-sqs receive failed: {exc}") from exc
        messages = response.get("Messages") or []
        if not messages:
            break
        for message in messages:
            handles.append(str(message["ReceiptHandle"]))
            message_id = str(message["MessageId"])
            attributes = dict(message.get("Attributes") or {})
            raw_sent = attributes.get("SentTimestamp")
            if raw_sent is None:
                raise ValueError(
                    f"stream {spec.name!r}: message {message_id!r} has no SentTimestamp "
                    "system attribute and cannot be window-bounded"
                )
            sent_timestamp = _EPOCH + timedelta(milliseconds=int(raw_sent))
            if not (window.start <= sent_timestamp < window.end):
                continue  # pre-window skip or out-of-window drop — no frontier
            entries.append(
                _entry(definition, message, attributes, sent_timestamp, payload_columns)
            )
    return entries


def _entry(
    definition: AWSSqsStream,
    message: dict[str, Any],
    attributes: dict[str, Any],
    sent_timestamp: datetime,
    payload_columns: Sequence[str],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Decode one in-window message into its envelope row plus parsed payload.

    ``body`` is decoded leniently: empty stays empty string, non-UTF-8
    binary renders ``NULL`` (mirroring kafka's nullable ``value``, so
    envelope-only extracts never crash). ``attributes`` and
    ``message_attributes`` render as compact JSON objects; binary
    message-attribute values fall back to base64 (AWS's own encoding for
    binary). Payload JSON is parsed only when the stream declares columns
    beyond the envelope — a NULL or non-JSON body then raises naming the
    stream and message id.
    """
    spec = definition.spec
    message_id = str(message["MessageId"])
    body = _body_text(message.get("Body"))
    payload: dict[str, Any] = {}
    if payload_columns:
        payload = _parse_payload(spec.name, message_id, body, payload_columns)
    row: dict[str, Any] = {
        "queue": definition.queue_url,
        "message_id": message_id,
        "sent_timestamp": sent_timestamp,
        "attributes": json.dumps(attributes, separators=(",", ":"), sort_keys=True),
        "message_attributes": json.dumps(
            dict(message.get("MessageAttributes") or {}),
            separators=(",", ":"),
            sort_keys=True,
            default=_json_default,
        ),
        "body": body,
    }
    return row, payload


def _body_text(body: object) -> str | None:
    """UTF-8 decode a message body: bytes decode, binary stays ``NULL``, strings pass through."""
    if isinstance(body, bytes):
        try:
            return body.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if body is None or isinstance(body, str):
        return body
    return str(body)


def _json_default(value: object) -> str:
    """Render SQS binary message-attribute values as base64 — JSON cannot carry bytes."""
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    raise TypeError(f"not JSON-serializable: {type(value).__name__}")


def _parse_payload(
    stream: str,
    message_id: str,
    body: str | None,
    payload_columns: Sequence[str],
) -> dict[str, Any]:
    """Parse a message body as a JSON object when payload columns are declared."""
    where = f"stream {stream!r}: message {message_id!r}"
    declared = sorted(payload_columns)
    if body is None:
        raise ValueError(
            f"{where} has a null or non-UTF-8 body but the stream declares "
            f"payload columns {declared!r}"
        )
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"{where} body is not valid JSON: {exc.msg}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(
            f"{where} body is a {type(parsed).__name__}, not a JSON object; "
            f"the stream declares payload columns {declared!r}"
        )
    return parsed


def _release(client: Any, handles: Sequence[str]) -> Exception | None:
    """Return every received message to immediate visibility; return the first failure.

    Releasing is how the read-only posture restores the backlog; the first
    failure, if any, is returned so a successful extraction still surfaces it
    while an in-flight extraction error is never masked.
    """
    error: Exception | None = None
    for handle in handles:
        try:
            client.change_message_visibility(ReceiptHandle=handle, VisibilityTimeout=0)
        except Exception as exc:
            if error is None:
                error = exc
    return error


def _is_fifo(queue_url: str) -> bool:
    """FIFO queue URLs carry the ``.fifo`` suffix (the service's own naming)."""
    return queue_url.endswith(".fifo")


def _row_order(row: dict[str, Any]) -> tuple[datetime, str]:
    """Standard-queue total order over unique messages: sent_timestamp, then message_id."""
    sent_timestamp: datetime = row["sent_timestamp"]
    return sent_timestamp, str(row["message_id"])
