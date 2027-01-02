"""OneSignal source connector: device inventory and message history streams.

``devices`` comes from the asynchronous subscription CSV export:

    POST https://api.onesignal.com/players/csv_export?app_id=<app id>

which answers with a ``csv_file_url``; the connector polls that URL while it
404s with ``NoSuchKey`` (the gzip CSV is still generating, roughly 2,000
records per second), downloads the gzip file when ready, and parses its
header-labeled rows with ``csv.DictReader``. The export carries no
created_at filter, so windowing is an exact client-side half-open
``[start, end)`` filter on each subscription's immutable ``created_at`` —
bounds derive only from the ``ExtractWindow``, never the wall clock (wall
time only paces export polling).

``notifications`` comes from the message view:

    GET https://api.onesignal.com/notifications?app_id=<app id>

using the API's time-offset pagination: ``time_offset`` is seeded with
``window.start`` minus one millisecond rendered as ISO 8601 (the cursor
excludes messages matching the seed timestamp exactly, so the seed sits just
below the inclusive start), subsequent pages follow the opaque
``next_time_offset`` verbatim in ascending ``send_after`` order, and the
walk stops at the first empty page or at the first message with
``send_after >= window.end``; every kept row is re-checked client-side
against the exact half-open interval.

Auth: both endpoints send ``Authorization: Key <REST API key>``. The key
comes only from constructor arguments or the ``BALT_ONESIGNAL_APP_ID`` /
``BALT_ONESIGNAL_REST_API_KEY`` environment variables (loaded through the
``pydantic-settings`` class ``OnesignalSettings``), is never sent to the
export file URL, and is never echoed in logs or error messages.

HTTP is the standard library behind an injectable ``transport=`` seam.
Rows are buffered before emission — sorted deterministically by the stream's
window timestamp ascending then id (NULLs first) and flushed in batches of
``_BATCH_ROWS`` — so a failed request, a failed export job, a malformed CSV
row, or schema drift aborts with zero batches.
"""

import csv
import gzip
import io
import json
import logging
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.onesignal.schemas import (
    DEVICES_CSV_COLUMNS,
    DEVICES_SPEC,
    NOTIFICATIONS_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "OnesignalApiError",
    "OnesignalConnector",
    "OnesignalSettings",
    "Transport",
]

_BASE_URL = "https://api.onesignal.com"
_EXPORT_PATH = "/players/csv_export"
_MESSAGES_PATH = "/notifications"
_ENV_PREFIX = "BALT_ONESIGNAL_"
_APP_ID_ENV = _ENV_PREFIX + "APP_ID"
_REST_API_KEY_ENV = _ENV_PREFIX + "REST_API_KEY"
# Mirrors _BATCH_ROWS in the postgres/google_play_console connectors.
_BATCH_ROWS = 10_000
# Documented maximum (and default) page size for GET /notifications.
_PAGE_LIMIT = 50
_POLL_INTERVAL_SECONDS = 5.0
# ~2 hours of polling at the documented ~2,000 rec/sec generation rate.
_POLL_MAX_ATTEMPTS = 1_440
_REQUEST_TIMEOUT_SECONDS = 30
_GZIP_MAGIC = b"\x1f\x8b"
_CONCURRENT_EXPORT = (
    "another CSV export is already running; OneSignal allows only one export per "
    "account at a time"
)
_DISABLED_EXPORTS = "CSV exports are disabled for this OneSignal account (plan limits)"
_KEY_REJECTED = (
    "the OneSignal REST API key was rejected; check BALT_ONESIGNAL_REST_API_KEY "
    "(the key value is never echoed)"
)
_DEVICE_STRING_COLUMNS = frozenset(
    {"id", "identifier", "device_model", "device_os", "language", "tags"}
)
_DEVICE_INT_COLUMNS = frozenset({"device_type", "session_count", "playtime"})
_DEVICE_TIME_COLUMNS = ("last_active", "created_at")
_DEVICE_BOOL_COLUMN = "invalid_identifier"
# Non-nullable CSV columns: an empty cell is malformed, never NULL-filled.
_DEVICE_REQUIRED_COLUMNS = frozenset({"id", "created_at"})
_MESSAGE_SCALAR_FIELDS = ("id", "name", "send_after", "queued_at")
_MESSAGE_COUNTER_FIELDS = ("successful", "failed", "errored", "clicked")
# Declared JSON field -> the message key carrying it.
_MESSAGE_NESTED_SOURCES = {"title": "headings", "body": "contents"}

Transport = Callable[[str, Mapping[str, str], bytes], tuple[int, bytes]]
"""One synchronous HTTP call: ``(url, headers, body) -> (status, raw_bytes)``."""

_SPECS: dict[str, StreamSpec] = {
    DEVICES_SPEC.name: DEVICES_SPEC,
    NOTIFICATIONS_SPEC.name: NOTIFICATIONS_SPEC,
}


class OnesignalSettings(BaseSettings):
    """Environment configuration for the OneSignal connector.

    ``OnesignalSettings()`` loads directly from the environment with no other
    arguments; each field's description names its exact variable so IDEs
    surface the setting where operators configure integrations.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    app_id: str = Field(
        min_length=1,
        description=(
            "OneSignal app id sent as the 'app_id' query parameter on the CSV "
            f"export and messages endpoints (environment variable: {_APP_ID_ENV})."
        ),
    )
    rest_api_key: str = Field(
        min_length=1,
        description=(
            "OneSignal REST API key sent as 'Authorization: Key <key>' on every "
            f"request to api.onesignal.com (environment variable: {_REST_API_KEY_ENV})."
        ),
    )


class OnesignalApiError(Exception):
    """An HTTP failure from a OneSignal endpoint.

    Carries the status, the endpoint, a snippet of the response body, and a
    named condition where one is documented (401 rejected key, 400 concurrent
    export, 403 disabled exports). The REST API key value is never echoed.
    """


class OnesignalConnector:
    """Extract window-bounded device and message streams from OneSignal.

    Two fixed streams: ``devices`` (asynchronous CSV export, windowed
    client-side on ``created_at``) and ``notifications`` (time-offset cursor
    walk, windowed on ``send_after``). Credentials come from the constructor,
    falling back to ``BALT_ONESIGNAL_APP_ID`` and
    ``BALT_ONESIGNAL_REST_API_KEY``; HTTP goes through the stdlib by default
    and accepts an injectable ``transport=`` seam, export polling an
    injectable ``sleeper=`` so tests never sleep.
    """

    name = "onesignal"

    def __init__(
        self,
        app_id: str | None = None,
        rest_api_key: str | None = None,
        *,
        transport: Transport | None = None,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self._app_id = app_id
        self._rest_api_key = rest_api_key
        self._transport = transport
        self._sleeper = sleeper

    def streams(self) -> tuple[StreamSpec, ...]:
        return (DEVICES_SPEC, NOTIFICATIONS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        app_id, rest_api_key = self._config()
        transport = self._transport if self._transport is not None else _urllib_transport
        if spec is DEVICES_SPEC:
            rows = _fetch_device_rows(transport, self._sleeper, app_id, rest_api_key, window)
            time_column = "created_at"
        else:
            rows = _fetch_message_rows(transport, app_id, rest_api_key, window)
            time_column = "send_after"
        # Buffer-then-emit: an error anywhere above raises before any batch exists.
        rows.sort(key=lambda row: _order_key(row, time_column))
        return iter(
            [
                pa.RecordBatch.from_pylist(
                    rows[offset : offset + _BATCH_ROWS], schema=spec.schema
                )
                for offset in range(0, len(rows), _BATCH_ROWS)
            ]
        )

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _SPECS[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_SPECS)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        provided = {
            name: value
            for name, value in (
                ("app_id", self._app_id),
                ("rest_api_key", self._rest_api_key),
            )
            if value is not None
        }
        try:
            settings = OnesignalSettings(**provided)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.app_id, settings.rest_api_key


def _settings_error(exc: ValidationError) -> ValueError:
    """Translate pydantic's field-level errors into an error naming the variables."""
    problems = [
        f"{_ENV_PREFIX}{str(error['loc'][0]).upper()}: {error['msg']}"
        for error in exc.errors()
    ]
    return ValueError(
        "no OneSignal configuration (set the environment variable or pass the "
        f"constructor argument): {'; '.join(problems)}"
    )


def _urllib_transport(url: str, headers: Mapping[str, str], body: bytes) -> tuple[int, bytes]:
    """Default transport: stdlib urllib (POST with a body, GET without); statuses returned as-is."""
    method = "POST" if body else "GET"
    request = urllib.request.Request(
        url, headers=dict(headers), data=body if body else None, method=method
    )
    try:
        with urllib.request.urlopen(request, timeout=_REQUEST_TIMEOUT_SECONDS) as response:
            return int(response.status), response.read()
    except urllib.error.HTTPError as exc:  # non-2xx: read the body for the error report
        return exc.code, exc.read()


def _call(
    transport: Transport, url: str, headers: Mapping[str, str], body: bytes
) -> tuple[int, bytes]:
    try:
        return transport(url, headers, body)
    except OSError as exc:
        raise ConnectionError(f"onesignal request to {url} failed: {exc}") from exc


def _http_error(
    status: int, endpoint: str, body: bytes, condition: str | None = None
) -> OnesignalApiError:
    """Build the error for a failed response: status, endpoint, body snippet, condition."""
    snippet = " ".join(body.decode("utf-8", errors="replace").split())[:200]
    if condition is None and status == 401:
        condition = _KEY_REJECTED
    message = f"onesignal request failed: HTTP {status} from {endpoint}"
    if snippet:
        message += f": {snippet}"
    if condition:
        message += f" ({condition})"
    return OnesignalApiError(message)


def _json_object(status: int, body: bytes, endpoint: str, subject: str) -> dict[str, Any]:
    """Translate one HTTP response: HTTP failure first, then the JSON object shape."""
    if not 200 <= status < 300:
        raise _http_error(status, endpoint, body)
    try:
        document = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(
            f"onesignal {subject} from {endpoint} is not valid JSON: {exc}"
        ) from exc
    if not isinstance(document, dict):
        raise ValueError(
            f"onesignal {subject} from {endpoint} must be a JSON object, "
            f"got {type(document).__name__}"
        )
    return document


# --- devices: asynchronous CSV export lifecycle -------------------------------


def _fetch_device_rows(
    transport: Transport,
    sleeper: Callable[[float], None],
    app_id: str,
    rest_api_key: str,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    payload = _request_export(transport, sleeper, app_id, rest_api_key)
    return _parse_devices_csv(payload, window)


def _request_export(
    transport: Transport,
    sleeper: Callable[[float], None],
    app_id: str,
    rest_api_key: str,
) -> bytes:
    """Submit the export, poll ``csv_file_url`` while pending, download the gzip CSV."""
    endpoint = f"{_BASE_URL}{_EXPORT_PATH}?{urllib.parse.urlencode({'app_id': app_id})}"
    headers = {
        "Authorization": f"Key {rest_api_key}",
        "Content-Type": "application/json",
    }
    status, body = _call(transport, endpoint, headers, b"{}")
    if status == 400:
        raise _http_error(status, endpoint, body, _CONCURRENT_EXPORT)
    if status == 403:
        raise _http_error(status, endpoint, body, _DISABLED_EXPORTS)
    document = _json_object(status, body, endpoint, "CSV export submission")
    file_url = document.get("csv_file_url")
    if not isinstance(file_url, str) or not file_url:
        raise ValueError(
            f"onesignal CSV export submission from {endpoint} did not carry a "
            f"'csv_file_url' string; got keys {sorted(document)}"
        )
    # The returned file URL is a pre-signed download; the REST key is only ever
    # sent to api.onesignal.com, never to the file host.
    for _ in range(_POLL_MAX_ATTEMPTS):
        status, body = _call(transport, file_url, {}, b"")
        if 200 <= status < 300:
            return body
        if status == 404 and b"NoSuchKey" in body:
            sleeper(_POLL_INTERVAL_SECONDS)  # poll pacing only, never a window bound
            continue
        raise _http_error(status, file_url, body)
    raise ConnectionError(
        f"onesignal CSV export from {file_url} was still generating after "
        f"{_POLL_MAX_ATTEMPTS} polls (~{_POLL_MAX_ATTEMPTS * _POLL_INTERVAL_SECONDS:.0f}s); "
        "OneSignal generates roughly 2,000 records per second and only one export "
        "may run per account"
    )


def _parse_devices_csv(payload: bytes, window: ExtractWindow) -> list[dict[str, Any]]:
    """Parse the gzip CSV export and keep rows in the exact half-open ``[start, end)``."""
    if not payload.startswith(_GZIP_MAGIC):
        raise ValueError(
            f"onesignal CSV export payload is not gzip-compressed CSV "
            f"(starts with {payload[:4]!r})"
        )
    try:
        text = gzip.decompress(payload).decode("utf-8-sig")
    except (OSError, EOFError, UnicodeDecodeError) as exc:
        raise ValueError(
            f"onesignal CSV export payload is not a readable gzip CSV file: {exc}"
        ) from exc
    reader = csv.DictReader(io.StringIO(text))
    header = list(reader.fieldnames or [])
    for column in DEVICES_CSV_COLUMNS:
        if column not in header:
            raise ValueError(
                f"stream 'devices': declared column {column!r} is missing from the "
                f"export CSV header (columns: {header})"
            )
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    rows: list[dict[str, Any]] = []
    for row in reader:
        projected: dict[str, Any] = {}
        for column in DEVICES_CSV_COLUMNS:
            # DictReader maps a short trailing cell to None; treat it as empty.
            cell = row.get(column) or ""
            if column in _DEVICE_REQUIRED_COLUMNS and not cell:
                raise ValueError(
                    f"stream 'devices': declared column {column!r} has no value in a "
                    "CSV row (non-nullable columns are never NULL-filled)"
                )
            if column in _DEVICE_STRING_COLUMNS:
                projected[column] = cell or None
            elif column in _DEVICE_INT_COLUMNS:
                projected[column] = None if not cell else _parse_int("devices", column, cell)
            elif column in _DEVICE_TIME_COLUMNS:
                projected[column] = (
                    None if not cell else _parse_epoch("devices", column, cell)
                )
            elif column == _DEVICE_BOOL_COLUMN:
                if not cell:
                    projected[column] = None
                elif cell == "t":
                    projected[column] = True
                elif cell == "f":
                    projected[column] = False
                else:
                    raise ValueError(
                        f"stream 'devices': declared column {column!r} value {cell!r} "
                        "is not 't' or 'f'"
                    )
        created_at = projected["created_at"]
        if not (start <= created_at < end):
            continue  # half-open [start, end): keep created_at == start, drop == end
        projected["event_date"] = created_at.date()
        rows.append(projected)
    return rows


def _parse_int(stream: str, column: str, raw: str) -> int:
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: declared column {column!r} value {raw!r} is not an integer"
        ) from exc


def _parse_epoch(stream: str, column: str, raw: str) -> datetime:
    """Parse a CSV cell holding Unix epoch seconds as a tz-aware UTC datetime."""
    try:
        return datetime.fromtimestamp(int(raw), tz=UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise ValueError(
            f"stream {stream!r}: declared column {column!r} value {raw!r} is not "
            "Unix epoch seconds"
        ) from exc


# --- notifications: time-offset cursor walk -----------------------------------


def _fetch_message_rows(
    transport: Transport,
    app_id: str,
    rest_api_key: str,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    headers = {"Authorization": f"Key {rest_api_key}"}
    time_offset = _seed_timestamp(start)
    rows: list[dict[str, Any]] = []
    while True:
        endpoint = _messages_url(app_id, time_offset)
        status, body = _call(transport, endpoint, headers, b"")
        document = _json_object(status, body, endpoint, "view-messages response")
        messages = document.get("notifications")
        if messages is None:
            return rows  # absent or null: an empty page signals the end
        if not isinstance(messages, list):
            raise ValueError(
                f"onesignal view-messages response from {endpoint} must carry a "
                f"'notifications' list, got {type(messages).__name__}"
            )
        stop = False
        for message in messages:
            if not isinstance(message, dict):
                raise ValueError(
                    f"stream 'notifications': expected message objects, "
                    f"got {type(message).__name__}"
                )
            message_id = _message_id(message)
            send_after = _message_send_after(message, message_id)
            if send_after >= end:
                stop = True  # ascending order: later pages only grow
                break
            if send_after >= start:
                rows.append(_project_message(message, send_after))
        if stop or not messages:
            return rows
        next_offset = document.get("next_time_offset")
        if not isinstance(next_offset, str) or not next_offset:
            return rows
        time_offset = next_offset  # opaque cursor: passed through verbatim


def _seed_timestamp(start: datetime) -> str:
    """``window.start`` minus one millisecond, ISO 8601 with milliseconds and ``Z``."""
    seed = start - timedelta(milliseconds=1)
    return f"{seed.strftime('%Y-%m-%dT%H:%M:%S.')}{seed.microsecond // 1000:03d}Z"


def _messages_url(app_id: str, time_offset: str) -> str:
    # No ``offset`` parameter: time_offset pagination replaces it entirely.
    query = urllib.parse.urlencode(
        {"app_id": app_id, "limit": str(_PAGE_LIMIT), "time_offset": time_offset}
    )
    return f"{_BASE_URL}{_MESSAGES_PATH}?{query}"


def _message_id(message: Mapping[str, Any]) -> str:
    raw = message.get("id")
    if not isinstance(raw, str) or not raw:
        raise ValueError(
            "stream 'notifications': declared field 'id' is missing from a message "
            "object (non-nullable columns are never NULL-filled)"
        )
    return raw


def _message_send_after(message: Mapping[str, Any], message_id: str) -> datetime:
    raw = message.get("send_after")
    if raw is None:
        raise ValueError(
            f"stream 'notifications': message {message_id!r} is missing the declared "
            "field 'send_after'"
        )
    if not isinstance(raw, str):
        raise ValueError(
            f"stream 'notifications': message {message_id!r} field 'send_after' must "
            f"be an ISO 8601 string, got {type(raw).__name__}"
        )
    subject = f"message {message_id!r}"
    return _parse_iso("notifications", "send_after", raw, subject)


def _parse_iso(stream: str, field: str, raw: str, subject: str | None = None) -> datetime:
    who = f"{subject}: " if subject is not None else ""
    try:
        moment = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: {who}declared field {field!r} value {raw!r} "
            "is not ISO 8601"
        ) from exc
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError(
            f"stream {stream!r}: {who}declared field {field!r} value {raw!r} must "
            "carry a UTC offset"
        )
    return moment.astimezone(UTC)


def _project_message(message: Mapping[str, Any], send_after: datetime) -> dict[str, Any]:
    """Project one message onto the declared fields; undeclared fields are dropped."""
    stream = "notifications"
    missing = [field for field in _MESSAGE_SCALAR_FIELDS if field not in message]
    for declared, source in _MESSAGE_NESTED_SOURCES.items():
        if source not in message:
            missing.append(declared)
    if missing:
        raise ValueError(
            f"stream {stream!r}: message object is missing the declared field(s) "
            f"{', '.join(repr(field) for field in sorted(missing))}"
        )
    name = message["name"]
    if name is not None and not isinstance(name, str):
        raise ValueError(
            f"stream {stream!r}: declared field 'name' must be a string or null, "
            f"got {type(name).__name__}"
        )
    row: dict[str, Any] = {
        "id": message["id"],
        "name": name,
        "title": _nested_en(message, "headings", "title"),
        "body": _nested_en(message, "contents", "body"),
        "send_after": send_after,
        "event_date": send_after.date(),
        "queued_at": _nullable_iso(stream, "queued_at", message["queued_at"]),
    }
    for field in _MESSAGE_COUNTER_FIELDS:
        row[field] = _parse_counter(stream, field, message[field])
    return row


def _nested_en(message: Mapping[str, Any], source: str, declared: str) -> str | None:
    value = message[source]
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ValueError(
            f"stream 'notifications': declared field {declared!r} expects {source!r} "
            f"to be an object, got {type(value).__name__}"
        )
    english = value.get("en")
    if english is None:
        return None
    if not isinstance(english, str):
        raise ValueError(
            f"stream 'notifications': declared field {declared!r} expects "
            f"{source}.'en' to be a string, got {type(english).__name__}"
        )
    return english


def _nullable_iso(stream: str, field: str, raw: Any) -> datetime | None:
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise ValueError(
            f"stream {stream!r}: declared field {field!r} must be an ISO 8601 string "
            f"or null, got {type(raw).__name__}"
        )
    return _parse_iso(stream, field, raw)


def _parse_counter(stream: str, field: str, raw: Any) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, (int, str)):
        raise ValueError(
            f"stream {stream!r}: declared field {field!r} must be an integer counter "
            f"or null, got {type(raw).__name__}"
        )
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: declared field {field!r} value {raw!r} is not an integer"
        ) from exc


def _order_key(row: dict[str, Any], time_column: str) -> tuple[tuple[bool, Any], ...]:
    """Deterministic total order: window timestamp ascending, then id; NULLs first."""
    return tuple(
        (row[column] is not None, row[column]) for column in (time_column, "id")
    )
