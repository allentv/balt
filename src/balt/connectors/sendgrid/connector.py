"""SendGrid source connector: window-bounded email streams over the v3 API.

Extracts three fixed streams from ``https://api.sendgrid.com`` (EU regional
accounts use ``https://api.eu.sendgrid.com``):

* ``messages`` — ``GET /v3/messages`` (Email Activity) filtered with
  ``query=last_event_time BETWEEN TIMESTAMP "…" AND TIMESTAMP "…"`` and
  ``limit=1000``. The endpoint has no offset or cursor pagination, so a query
  returning exactly ``limit`` rows is recursively time-sliced (bisected) until
  every sub-range fits, giving complete window coverage; a full page at a
  single-millisecond sub-range raises instead of truncating.
* ``stats`` — ``GET /v3/stats?aggregated_by=day&start_date=…&end_date=…`` with
  one row per UTC day; the window timestamp is the row's date at 00:00 UTC
  and the declared metric columns flatten from ``stats[0].metrics``.
* ``bounces`` — ``GET /v3/suppression/bounces`` with inclusive epoch-second
  ``start_time``/``end_time`` bounds derived from the window, ``limit=500``
  and ``offset`` pagination.

Authentication is ``Authorization: Bearer <api_key>`` on every request; the
key comes from the constructor ``api_key`` argument or ``BALT_SENDGRID_API_KEY``
and never appears in a URL. The base URL comes from ``base_url`` or
``BALT_SENDGRID_BASE_URL`` (default ``https://api.sendgrid.com``). Settings
load through ``SendGridSettings`` (``pydantic-settings``), whose field
descriptions name the exact variables. HTTP comes from the standard library
(``urllib``) behind an injectable ``transport=`` seam, so core stays
pyarrow-only and tests never touch the network.

Window bounds derive solely from ``ExtractWindow`` (never wall clock), and
every record is re-checked against the half-open ``[start, end)`` interval on
its window timestamp (``last_event_time``, the UTC-midnight instant of
``date``, or ``created``) because the API's bounds are inclusive at both ends.
Rows are ordered deterministically — ``(last_event_time, msg_id)``, ``date``,
``(created, email)`` — then batched at ``_BATCH_ROWS`` rows. Failed extracts
(non-2xx responses, malformed payloads, declared columns missing from a
successful response) raise before any batch is emitted.
"""

import json
import logging
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.sendgrid.schemas import (
    BOUNCES_SPEC,
    MESSAGES_SPEC,
    STATS_METRIC_COLUMNS,
    STATS_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "SendGridAPIError",
    "SendGridConnector",
    "SendGridSettings",
    "Transport",
    "TransportResponse",
]

_MESSAGES_PATH = "/v3/messages"
_STATS_PATH = "/v3/stats"
_BOUNCES_PATH = "/v3/suppression/bounces"
_BASE_URL_ENV = "BALT_SENDGRID_BASE_URL"
_API_KEY_ENV = "BALT_SENDGRID_API_KEY"
_DEFAULT_BASE_URL = "https://api.sendgrid.com"

#: /v3/messages page cap (API max); a page this full triggers a time-slice.
_MESSAGES_LIMIT = 1000
#: /v3/suppression/bounces page cap (API max); pagination stops at a short page.
_BOUNCES_LIMIT = 500
#: Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MISSING = object()

#: Declared messages columns mapped to their response keys (``event_date`` is
#: derived from ``last_event_time`` and therefore absent here).
_MESSAGE_FIELDS: dict[str, str] = {
    "msg_id": "msg_id",
    "from_email": "from_email",
    "to_email": "to_email",
    "subject": "subject",
    "status": "status",
    "opens_count": "opens_count",
    "clicks_count": "clicks_count",
    "last_event_time": "last_event_time",
}

#: Declared bounces columns mapped to their response keys (``event_date`` is
#: derived from ``created``).
_BOUNCE_FIELDS: dict[str, str] = {
    "email": "email",
    "reason": "reason",
    "status": "status",
    "created": "created",
}


class SendGridSettings(BaseSettings):
    """Environment configuration for the SendGrid connector.

    Loadable via ``SendGridSettings()`` directly from the environment; every
    field description names its ``BALT_SENDGRID_*`` variable so the class
    surfaces the exact variable in IDEs. Explicit ``SendGridConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_SENDGRID_")

    api_key: str = Field(
        description=(
            "SendGrid API key sent as 'Authorization: Bearer <key>' "
            f"(environment variable: {_API_KEY_ENV})."
        )
    )
    base_url: str = Field(
        default=_DEFAULT_BASE_URL,
        description=(
            "API base URL, default https://api.sendgrid.com (EU accounts: "
            f"https://api.eu.sendgrid.com) (environment variable: {_BASE_URL_ENV})."
        ),
    )


_ENV_VARS = {
    "api_key": _API_KEY_ENV,
    "base_url": _BASE_URL_ENV,
}


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


class SendGridAPIError(RuntimeError):
    """A non-2xx SendGrid response: HTTP status, endpoint URL, and error context."""


_BY_NAME: dict[str, StreamSpec] = {
    MESSAGES_SPEC.name: MESSAGES_SPEC,
    STATS_SPEC.name: STATS_SPEC,
    BOUNCES_SPEC.name: BOUNCES_SPEC,
}


class SendGridConnector:
    """Extract window-bounded streams from the SendGrid v3 API.

    Three fixed streams (``messages``, ``stats``, ``bounces``) are declared up
    front from the ``schemas.py`` constants. Configuration comes from
    ``api_key``/``base_url`` falling back to the ``BALT_SENDGRID_*`` environment
    variables; ``transport`` swaps the stdlib HTTP call for a test double.
    """

    name = "sendgrid"

    def __init__(
        self,
        api_key: str | None = None,
        base_url: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_key = api_key
        self._base_url = base_url
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (MESSAGES_SPEC, STATS_SPEC, BOUNCES_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        base_url, api_key = self._config()
        headers = {"Authorization": f"Bearer {api_key}", "Accept": "application/json"}
        endpoint = base_url.rstrip("/")
        if spec.name == MESSAGES_SPEC.name:
            rows = self._extract_messages(spec, endpoint + _MESSAGES_PATH, headers, window)
        elif spec.name == STATS_SPEC.name:
            rows = self._extract_stats(spec, endpoint + _STATS_PATH, headers, window)
        else:
            rows = self._extract_bounces(spec, endpoint + _BOUNCES_PATH, headers, window)
        # Everything above ran before the first batch exists: a failure at any
        # depth emits zero batches.
        batches = [
            pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)
            for offset in range(0, len(rows), _BATCH_ROWS)
        ]
        return iter(batches)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (("api_key", self._api_key), ("base_url", self._base_url))
            if value is not None
        }
        try:
            settings = SendGridSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.base_url, settings.api_key

    # -- messages: recursive time-slicing ------------------------------------

    def _extract_messages(
        self, spec: StreamSpec, endpoint: str, headers: dict[str, str], window: ExtractWindow
    ) -> list[dict[str, Any]]:
        qs_ms = _datetime_to_ms(window.start)
        qe_ms = _datetime_to_ms(window.end)
        records = self._messages_slice(
            spec, endpoint, headers, qs_ms, qe_ms, window.start, window.end
        )
        _require_columns(spec, records, _MESSAGE_FIELDS)
        rows: list[dict[str, Any]] = []
        for record in records:
            row = _project(spec, record, _MESSAGE_FIELDS)
            # The slice already applied the exact [start, end) re-check.
            row["event_date"] = row["last_event_time"].date()
            rows.append(row)
        rows.sort(key=lambda row: (row["last_event_time"], row["msg_id"] or ""))
        return rows

    def _messages_slice(
        self,
        spec: StreamSpec,
        endpoint: str,
        headers: dict[str, str],
        qs_ms: int,
        qe_ms: int,
        lo: datetime,
        hi: datetime,
    ) -> list[dict[str, Any]]:
        """Query ``[qs_ms, qe_ms]`` (inclusive BETWEEN) keeping only ``[lo, hi)``.

        A short page is a leaf: its records are re-checked against the
        caller's half-open bounds (so inclusive API boundaries cannot widen
        the window). A full page bisects at ``mid = (qs + qe) // 2`` with the
        boundary instant ``mid`` exclusive on the left and inclusive on the
        right, so every record lands in exactly one sub-range.
        """
        records = self._messages_query(spec, endpoint, headers, qs_ms, qe_ms)
        if len(records) < _MESSAGES_LIMIT:
            kept: list[dict[str, Any]] = []
            for record in records:
                moment = _window_time(spec, record, "last_event_time")
                if lo <= moment < hi:
                    kept.append(record)
            return kept
        mid_ms = (qs_ms + qe_ms) // 2
        if mid_ms == qs_ms or mid_ms == qe_ms:
            raise RuntimeError(
                f"stream {spec.name!r}: sub-range {_ms_to_text(qs_ms)} to {_ms_to_text(qe_ms)} "
                f"still returned {_MESSAGES_LIMIT} messages and cannot be split further "
                f"(denser than one page per millisecond); narrow the window"
            )
        mid = _ms_to_datetime(mid_ms)
        left = self._messages_slice(spec, endpoint, headers, qs_ms, mid_ms, lo, min(hi, mid))
        right = self._messages_slice(spec, endpoint, headers, mid_ms, qe_ms, max(lo, mid), hi)
        return left + right

    def _messages_query(
        self,
        spec: StreamSpec,
        endpoint: str,
        headers: dict[str, str],
        qs_ms: int,
        qe_ms: int,
    ) -> list[dict[str, Any]]:
        query = (
            f'last_event_time BETWEEN TIMESTAMP "{_ms_to_text(qs_ms)}" '
            f'AND TIMESTAMP "{_ms_to_text(qe_ms)}"'
        )
        url = f"{endpoint}?{urllib.parse.urlencode({'query': query, 'limit': _MESSAGES_LIMIT})}"
        payload = self._get_json(spec, url, headers)
        if (
            not isinstance(payload, dict)
            or not isinstance(payload.get("messages"), list)
            or not all(isinstance(message, dict) for message in payload["messages"])
        ):
            raise ValueError(
                f"SendGrid {spec.name!r} response from {url} is not the expected JSON "
                f"object with a 'messages' list"
            )
        return payload["messages"]

    # -- stats: one row per UTC day ------------------------------------------

    def _extract_stats(
        self, spec: StreamSpec, endpoint: str, headers: dict[str, str], window: ExtractWindow
    ) -> list[dict[str, Any]]:
        start_date = window.start.astimezone(UTC).date()
        end_date = window.end.astimezone(UTC).date()
        params = {
            "aggregated_by": "day",
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
        }
        url = f"{endpoint}?{urllib.parse.urlencode(params)}"
        payload = self._get_json(spec, url, headers)
        records = _expect_records(spec, payload, url)
        for record in records:
            stats = record.get("stats")
            if (
                not isinstance(stats, list)
                or not stats
                or not isinstance(stats[0], dict)
                or not isinstance(stats[0].get("metrics"), dict)
            ):
                raise ValueError(
                    f"SendGrid {spec.name!r} response from {url} is not the expected "
                    f"record shape with a 'stats[0].metrics' object"
                )
        _require_stats_columns(spec, records)
        rows: list[dict[str, Any]] = []
        for record in records:
            day = _parse_date(spec, record.get("date"), "date")
            # The window timestamp is the day's UTC midnight; the API bounds
            # are day-granular, so the half-open re-check happens here.
            midnight = datetime.combine(day, time.min, tzinfo=UTC)
            if not (window.start <= midnight < window.end):
                continue
            metrics = record["stats"][0]["metrics"]
            row: dict[str, Any] = {"date": day}
            for metric in STATS_METRIC_COLUMNS:
                row[metric] = _metric(metrics, metric)
            rows.append(row)
        rows.sort(key=lambda row: row["date"])
        return rows

    # -- bounces: offset pagination ------------------------------------------

    def _extract_bounces(
        self, spec: StreamSpec, endpoint: str, headers: dict[str, str], window: ExtractWindow
    ) -> list[dict[str, Any]]:
        start_s = _datetime_to_epoch_s(window.start)
        end_s = _datetime_to_epoch_s(window.end, ceil=True)
        records: list[dict[str, Any]] = []
        offset = 0
        while True:
            params = {
                "start_time": start_s,
                "end_time": end_s,
                "limit": _BOUNCES_LIMIT,
                "offset": offset,
            }
            url = f"{endpoint}?{urllib.parse.urlencode(params)}"
            page = _expect_records(spec, self._get_json(spec, url, headers), url)
            records.extend(page)
            if len(page) < _BOUNCES_LIMIT:
                break
            offset += _BOUNCES_LIMIT
        _require_columns(spec, records, _BOUNCE_FIELDS)
        rows: list[dict[str, Any]] = []
        for record in records:
            row = _project(spec, record, _BOUNCE_FIELDS)
            moment = row["created"]
            # The API's start_time/end_time are inclusive at both ends, so the
            # half-open [start, end) re-check narrows them back down.
            if not (window.start <= moment < window.end):
                continue
            row["event_date"] = moment.date()
            rows.append(row)
        rows.sort(key=lambda row: (row["created"], row["email"] or ""))
        return rows

    # -- transport seam and failure translation ------------------------------

    def _get_json(self, spec: StreamSpec, url: str, headers: dict[str, str]) -> Any:
        """One GET through the transport seam; raise actionably on any failure."""
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"sendgrid connection failed: {exc}") from exc
        if not 200 <= response.status < 300:
            raise SendGridAPIError(
                f"SendGrid request failed: HTTP {response.status} from {url}; "
                f"{_error_context(response.body)}"
            )
        try:
            return json.loads(response.body)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"SendGrid {spec.name!r} returned malformed JSON from {url}: {exc}"
            ) from exc


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_SENDGRID_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid SendGrid configuration: {exc}")
    if len(missing) == 1:
        override = f"pass {missing[0]}=... to the constructor or "
    else:
        override = "pass api_key=/base_url= to the constructor or "
    return ValueError(f"no SendGrid configuration: {override}set {', '.join(variables)}")


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: one stdlib GET returning status, body, and headers."""
    request = urllib.request.Request(url, headers=dict(headers))
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return TransportResponse(
                status=response.status,
                body=response.read().decode("utf-8", errors="replace"),
                headers=dict(response.headers.items()),
            )
    except urllib.error.HTTPError as exc:
        return TransportResponse(
            status=exc.code,
            body=exc.read().decode("utf-8", errors="replace"),
            headers=dict(exc.headers.items()) if exc.headers else {},
        )


def _error_context(body: str) -> str:
    """The response's ``errors[]`` context, falling back to a body snippet."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        payload = None
    if isinstance(payload, dict):
        errors = payload.get("errors")
        if isinstance(errors, list) and errors:
            messages = []
            for error in errors:
                if isinstance(error, dict):
                    messages.append(str(error.get("message", error)))
                else:
                    messages.append(str(error))
            return "errors: " + "; ".join(messages)
    snippet = " ".join(body.split())[:200]
    return f"body: {snippet}" if snippet else "empty body"


def _expect_records(spec: StreamSpec, payload: Any, url: str) -> list[dict[str, Any]]:
    """Validate the top-level payload shape for list-returning endpoints."""
    if not isinstance(payload, list) or not all(isinstance(record, dict) for record in payload):
        raise ValueError(
            f"SendGrid {spec.name!r} response from {url} is not the expected JSON "
            f"list of records"
        )
    return payload


def _require_columns(
    spec: StreamSpec, records: list[dict[str, Any]], field_map: dict[str, str]
) -> None:
    """Raise when a declared column is absent from every fetched record."""
    if not records:
        return
    for column, key in field_map.items():
        if all(key not in record for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} is missing from the "
                f"SendGrid response (dropped or renamed?)"
            )


def _require_stats_columns(spec: StreamSpec, records: list[dict[str, Any]]) -> None:
    """Raise when ``date`` or a declared metric is absent from every day row."""
    if not records:
        return
    if all("date" not in record for record in records):
        raise ValueError(
            f"stream {spec.name!r}: declared field 'date' is missing from the "
            f"SendGrid response (dropped or renamed?)"
        )
    for metric in STATS_METRIC_COLUMNS:
        if all(metric not in record["stats"][0]["metrics"] for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared field {metric!r} is missing from the "
                f"SendGrid response (dropped or renamed?)"
            )


def _project(spec: StreamSpec, record: dict[str, Any], field_map: dict[str, str]) -> dict[str, Any]:
    """Project one source record onto the declared columns; undeclared keys drop."""
    row: dict[str, Any] = {}
    for column, key in field_map.items():
        value = record.get(key, _MISSING)
        if value is _MISSING or value is None:
            row[column] = None
            continue
        column_type = spec.schema.field(column).type
        if isinstance(column_type, pa.TimestampType):
            # messages carry ISO 8601 text; bounces carry epoch seconds.
            if isinstance(value, bool) or not isinstance(value, int):
                row[column] = _parse_timestamp(value, spec, column)
            else:
                row[column] = _EPOCH + timedelta(seconds=value)
        elif column_type == pa.int64():
            if isinstance(value, bool) or not isinstance(value, int):
                raise ValueError(
                    f"stream {spec.name!r}: field {column!r} expected an integer, "
                    f"got {type(value).__name__}"
                )
            row[column] = value
        elif isinstance(value, str):
            row[column] = value
        else:
            raise ValueError(
                f"stream {spec.name!r}: field {column!r} expected a string, "
                f"got {type(value).__name__}"
            )
    return row


def _window_time(spec: StreamSpec, record: dict[str, Any], column: str) -> datetime:
    """Parse a record's window timestamp; it is required to apply the filter."""
    value = record.get(column, _MISSING)
    if value is _MISSING or value is None:
        raise ValueError(
            f"stream {spec.name!r}: declared field {column!r} is missing from a record; "
            f"the window filter cannot be applied"
        )
    return _parse_timestamp(value, spec, column)


def _parse_timestamp(value: Any, spec: StreamSpec, column: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} expected an ISO 8601 timestamp, "
            f"got {type(value).__name__}"
        )
    text = value.strip()
    if text[-1:] in ("Z", "z"):
        text = text[:-1] + "+00:00"
    text = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", text)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} has an unparseable timestamp {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _parse_date(spec: StreamSpec, value: Any, column: str) -> date:
    if not isinstance(value, str):
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} expected a YYYY-MM-DD date, "
            f"got {type(value).__name__}"
        )
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} has an unparseable date {value!r}"
        ) from exc


def _metric(metrics: dict[str, Any], metric: str) -> int | None:
    value = metrics.get(metric, _MISSING)
    if value is _MISSING or value is None:
        return None  # absent from this day; validated across days before projection
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(
            f"stream {STATS_SPEC.name!r}: field {metric!r} expected an integer, "
            f"got {type(value).__name__}"
        )
    return value


def _datetime_to_ms(moment: datetime) -> int:
    """Epoch milliseconds, truncated to the API's millisecond granularity."""
    delta = moment.astimezone(UTC) - _EPOCH
    return delta.days * 86_400_000 + delta.seconds * 1_000 + delta.microseconds // 1_000


def _ms_to_datetime(milliseconds: int) -> datetime:
    return _EPOCH + timedelta(milliseconds=milliseconds)


def _ms_to_text(milliseconds: int) -> str:
    moment = _ms_to_datetime(milliseconds)
    return f"{moment:%Y-%m-%dT%H:%M:%S}.{moment.microsecond // 1000:03d}Z"


def _datetime_to_epoch_s(moment: datetime, *, ceil: bool = False) -> int:
    """Epoch seconds for the bounces bounds: floor for start, ceil for end."""
    delta = moment.astimezone(UTC) - _EPOCH
    seconds = delta.days * 86_400 + delta.seconds
    if ceil and delta.microseconds:
        seconds += 1
    return seconds
