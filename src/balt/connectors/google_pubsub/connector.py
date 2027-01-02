"""Google Cloud Pub/Sub source connector: window-bounded, read-only message streams.

Pub/Sub has no time- or offset-based read position for ``pull`` — the only
cursor operation, ``seek``, mutates the subscription's acknowledgment state —
so windowing is client-side over the un-acknowledged backlog: every pulled
message is filtered against the half-open ``[window.start, window.end)``
interval using the server-assigned ``publish_time`` (never wall-clock), and
extraction stops at the first pull response whose messages all sit at or
beyond ``window.end`` (or after a bounded run of consecutive empty responses).

Extraction is strictly read-only: ``acknowledge`` is never called, so nothing
is ever marked processed; every pulled ``ack_id`` is released with a zero
acknowledgment deadline before any batch is emitted, leaving the backlog
available to other consumers and byte-identical for reruns. Rows are
deduplicated by ``message_id`` and sorted by ``(publish_time, message_id)`` so
at-least-once redelivery can never change an extract's batches.

Streams are caller-declared ``GooglePubSubStream(spec, subscription)``
bindings — no subscription or schema introspection. Every record carries the
fixed envelope (``topic``, ``message_id``, ``publish_time``, ``ordering_key``,
``attributes``, ``data``); any other declared column is projected from
``data`` parsed as a JSON object, and a declared column missing from an
in-window message raises before any batch is emitted.

The ``google-cloud-pubsub`` driver is loaded lazily via the ``google-pubsub``
extra (``pip install "balt-etl[google-pubsub]"``); credentials come from the
Google client library's standard chain (``GOOGLE_APPLICATION_CREDENTIALS`` /
ADC, ``PUBSUB_EMULATOR_HOST``) and the project from the constructor or
``BALT_GOOGLE_PUBSUB_PROJECT_ID``.
"""

import json
import logging
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["GooglePubSubConnector", "GooglePubSubSettings", "GooglePubSubStream"]

_PROJECT_ENV = "BALT_GOOGLE_PUBSUB_PROJECT_ID"
_BATCH_ROWS = 10_000
_PULL_MAX_MESSAGES = 500
_MAX_CONSECUTIVE_EMPTY_PULLS = 3
#: The fixed envelope every emitted record carries; anything else is payload.
_ENVELOPE_COLUMNS = frozenset(
    {"topic", "message_id", "publish_time", "ordering_key", "attributes", "data"}
)


class GooglePubSubSettings(BaseSettings):
    """Environment configuration for the google-pubsub connector.

    The only variable is ``BALT_GOOGLE_PUBSUB_PROJECT_ID``, which resolves
    bare subscription names; a full ``projects/{project}/subscriptions/{name}``
    path in a binding needs no project at all.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_GOOGLE_PUBSUB_")

    project_id: str | None = None


def _subscriber() -> Any:
    """Build one ``SubscriberClient`` per extract; tests replace this factory with a fake."""
    try:
        from google.cloud import pubsub_v1
    except ImportError as exc:
        raise ImportError(
            "the google-pubsub connector requires the google-cloud-pubsub client; "
            'install it with pip install "balt-etl[google-pubsub]"'
        ) from exc
    return pubsub_v1.SubscriberClient()


@dataclass(frozen=True, slots=True)
class GooglePubSubStream:
    """Binds a declared stream schema to one Pub/Sub subscription."""

    spec: StreamSpec
    subscription: str


class GooglePubSubConnector:
    """Extract window-bounded message streams from Pub/Sub pull subscriptions.

    Each stream is a caller-declared ``StreamSpec`` plus a subscription name
    (resolved against ``project_id`` or ``BALT_GOOGLE_PUBSUB_PROJECT_ID``) or
    a full ``projects/{project}/subscriptions/{name}`` resource path. The
    connector never introspects subscriptions or topics beyond one read-only
    ``get_subscription`` call per extract to learn the envelope's ``topic``.
    """

    name = "google_pubsub"

    def __init__(
        self,
        *,
        streams: tuple[GooglePubSubStream, ...],
        project_id: str | None = None,
    ) -> None:
        self._project_id = project_id
        self._streams = streams
        self._by_name: dict[str, GooglePubSubStream] = {}
        for stream in streams:
            if stream.spec.name in self._by_name:
                raise ValueError(f"duplicate stream name {stream.spec.name!r}")
            self._by_name[stream.spec.name] = stream

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        subscription = definition.subscription
        full_path = subscription.startswith("projects/")
        project: str | None = None
        if not full_path:
            project = (
                self._project_id
                if self._project_id is not None
                else GooglePubSubSettings().project_id
            )
            if not project:
                raise ValueError(
                    f"google-pubsub: cannot resolve subscription {subscription!r} without a "
                    f"project; pass project_id= to the constructor or set {_PROJECT_ENV}"
                )
        client = _subscriber()
        path = subscription if full_path else client.subscription_path(project, subscription)

        # Phase 1: read (topic lookup + pull loop), then release every pulled
        # ack_id and close the client — on every path, before any batch exists.
        ack_ids: list[str] = []
        entries: list[tuple[dict[str, Any], dict[str, Any]]] = []
        failure: Exception | None = None
        release_error: Exception | None = None
        try:
            try:
                topic = _topic(client, path)
                entries = _pull(client, definition, path, topic, window, ack_ids)
            except Exception as exc:
                failure = exc
        finally:
            release_error = _release(client, path, ack_ids)
        if failure is not None:
            raise failure
        if release_error is not None:
            raise ConnectionError(f"google-pubsub release failed: {release_error}") from release_error

        spec = definition.spec
        payload_columns = [column for column in spec.schema.names if column not in _ENVELOPE_COLUMNS]

        # Phase 2: validate declared payload columns before anything is emitted.
        if payload_columns:
            for row, payload in entries:
                missing = [column for column in payload_columns if column not in payload]
                if missing:
                    raise ValueError(
                        f"stream {spec.name!r}: message {row['message_id']!r} data is missing "
                        f"declared column(s) {missing}"
                    )
                row.update({column: payload[column] for column in payload_columns})

        # Phase 3: deduplicate redeliveries and impose a total order.
        unique: dict[str, dict[str, Any]] = {}
        for row, _payload in entries:
            unique.setdefault(str(row["message_id"]), row)
        ordered = sorted(unique.values(), key=_row_order)
        return _batches(ordered, spec)

    def _resolve(self, stream: str) -> GooglePubSubStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _topic(client: Any, subscription: str) -> str:
    """Resolve the subscription's topic (one read-only ``get_subscription`` per extract)."""
    try:
        info = client.get_subscription(subscription=subscription)
    except Exception as exc:
        raise ConnectionError(f"google-pubsub subscription lookup failed: {exc}") from exc
    return str(info.topic)


def _pull(
    client: Any,
    definition: GooglePubSubStream,
    subscription: str,
    topic: str,
    window: ExtractWindow,
    ack_ids: list[str],
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Pull until the window frontier or the empty tolerance, decoding rows.

    A response containing any message before ``window.end`` keeps the loop
    running (pre-window backlog included — the frontier has not passed); the
    first response whose messages are all at or after ``window.end`` stops it,
    as do ``_MAX_CONSECUTIVE_EMPTY_PULLS`` consecutive empty responses. Every
    pulled ``ack_id`` is appended for release, and no wall-clock time is read.
    """
    spec = definition.spec
    payload_columns = [column for column in spec.schema.names if column not in _ENVELOPE_COLUMNS]
    entries: list[tuple[dict[str, Any], dict[str, Any]]] = []
    empty_pulls = 0
    while True:
        try:
            response = client.pull(subscription=subscription, max_messages=_PULL_MAX_MESSAGES)
        except Exception as exc:
            raise ConnectionError(f"google-pubsub pull failed: {exc}") from exc
        received = list(getattr(response, "received_messages", None) or ())
        if not received:
            empty_pulls += 1
            if empty_pulls >= _MAX_CONSECUTIVE_EMPTY_PULLS:
                break
            continue
        empty_pulls = 0
        frontier_passed = True
        for item in received:
            ack_ids.append(item.ack_id)
            message = item.message
            message_id = str(message.message_id)
            if message.publish_time is None:
                raise ValueError(
                    f"stream {spec.name!r}: message {message_id!r} has no publish_time"
                )
            publish_time = message.publish_time.astimezone(UTC)
            if publish_time >= window.end:
                continue  # at or beyond the frontier
            frontier_passed = False
            if publish_time < window.start:
                continue  # pre-window backlog, skipped
            entries.append(_entry(definition, topic, message, message_id, publish_time, payload_columns))
        if frontier_passed:
            break
    return entries


def _entry(
    definition: GooglePubSubStream,
    topic: str,
    message: Any,
    message_id: str,
    publish_time: datetime,
    payload_columns: list[str],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Decode one in-window message into its envelope row and parsed payload.

    ``data`` is strictly UTF-8 decoded (empty bytes become NULL); ``attributes``
    render as a compact, key-sorted JSON object. Payload JSON is parsed only
    when the stream declares columns beyond the envelope — non-JSON or NULL
    data then raises naming the stream and message id.
    """
    spec = definition.spec
    data_bytes: bytes = message.data or b""
    if data_bytes:
        try:
            data = data_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError(
                f"stream {spec.name!r}: message {message_id!r} data is not valid UTF-8"
            ) from exc
    else:
        data = None
    payload: dict[str, Any] = {}
    if payload_columns:
        if data is None:
            raise ValueError(
                f"stream {spec.name!r}: message {message_id!r} has empty data but the stream "
                f"declares payload column(s) {payload_columns}"
            )
        try:
            parsed = json.loads(data)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"stream {spec.name!r}: message {message_id!r} data is not valid JSON: {exc.msg}"
            ) from exc
        if not isinstance(parsed, dict):
            raise ValueError(
                f"stream {spec.name!r}: message {message_id!r} data is not a JSON object"
            )
        payload = parsed
    row: dict[str, Any] = {
        "topic": topic,
        "message_id": message_id,
        "publish_time": publish_time,
        "ordering_key": message.ordering_key or None,
        "attributes": json.dumps(dict(message.attributes), separators=(",", ":"), sort_keys=True),
        "data": data,
    }
    return row, payload


def _release(client: Any, subscription: str, ack_ids: list[str]) -> Exception | None:
    """Release every pulled ``ack_id`` with a zero deadline and close the client.

    Releasing is how the read-only posture restores the backlog (the documented
    nack); the first failure, if any, is returned so a successful extraction
    still surfaces it while an in-flight extraction error is never masked.
    """
    error: Exception | None = None
    if ack_ids:
        try:
            client.modify_ack_deadline(
                subscription=subscription, ack_ids=ack_ids, ack_deadline_seconds=0
            )
        except Exception as exc:
            error = exc
    try:
        client.close()
    except Exception as exc:
        if error is None:
            error = exc
    return error


def _row_order(row: dict[str, Any]) -> tuple[datetime, str]:
    """Total order over unique messages: ascending publish_time, then message_id."""
    publish_time: datetime = row["publish_time"]
    return publish_time, str(row["message_id"])


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    """Yield spec-exact batches; zero rows yield no batches (the schema is the spec's)."""
    for start in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
