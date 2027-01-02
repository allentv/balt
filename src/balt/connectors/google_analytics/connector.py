"""Google Analytics 4 source connector: fixed-schema, window-bounded GA4 metric streams over HTTP.

Extracts three daily streams from the GA4 Data API ``runReport`` method:

    POST https://analyticsdata.googleapis.com/v1beta/properties/{propertyId}:runReport

The request's ``dateRanges`` pair is derived solely from the ``ExtractWindow``
(both endpoints are the UTC calendar dates of ``window.start``/``window.end``,
inclusive on both ends per the API), and every returned row is re-checked
client-side so only rows whose ``event_date`` — the UTC midnight of the
reported day — lies in the exact half-open ``[start, end)`` interval are
emitted. Pagination follows ``limit``/``offset`` (body identical except
``offset``) until ``rowCount`` rows have been read or a page returns no rows.
Rows are buffered, sorted into a stable order, and emitted in
``_BATCH_ROWS`` slices against exactly ``spec.schema``; a declared field
missing from a response raises naming the stream and field before any batch
exists.

Configuration comes from constructor arguments falling back to the
``BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN`` and ``BALT_GOOGLE_ANALYTICS_PROPERTY_ID``
environment variables, loaded through a ``pydantic-settings`` ``BaseSettings``
class (``GoogleAnalyticsSettings``) whose field descriptions name each
variable. The OAuth access token is acquired outside the connector — token
minting/refresh is not part of this package. HTTP uses the standard library
behind an injectable ``transport=`` seam, so core stays pyarrow-only and
tests never touch the network.
"""

import json
import logging
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.google_analytics.schemas import (
    ACTIVE_USERS_SPEC,
    EVENTS_SPEC,
    SESSIONS_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "GoogleAnalyticsConnector",
    "GoogleAnalyticsSettings",
    "Transport",
    "TransportResponse",
]

_API_VERSION = "v1beta"
_BASE_URL = f"https://analyticsdata.googleapis.com/{_API_VERSION}"
_BATCH_ROWS = 10_000
_PAGE_ROWS = 250_000  # the runReport per-request maximum
_REQUEST_TIMEOUT_SECONDS = 30
_MIDNIGHT = time.min

_ACCESS_TOKEN_ENV = "BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN"
_PROPERTY_ID_ENV = "BALT_GOOGLE_ANALYTICS_PROPERTY_ID"

_ENV_VARS = {
    "access_token": _ACCESS_TOKEN_ENV,
    "property_id": _PROPERTY_ID_ENV,
}

#: Declared column -> (API dimension|metric name). The requested dimension and
#: metric lists mirror exactly the fields declared by each stream's schema, and
#: parsing reads only these values of each response row — undeclared response
#: fields are never requested and never projected.
_FIELDS: dict[str, dict[str, tuple[str, str]]] = {
    "events": {
        "event_date": ("dimension", "date"),
        "event_name": ("dimension", "eventName"),
        "event_count": ("metric", "eventCount"),
    },
    "sessions": {
        "event_date": ("dimension", "date"),
        "sessions": ("metric", "sessions"),
        "screen_page_views": ("metric", "screenPageViews"),
    },
    "active_users": {
        "event_date": ("dimension", "date"),
        "active_users": ("metric", "activeUsers"),
        "new_users": ("metric", "newUsers"),
    },
}


class GoogleAnalyticsSettings(BaseSettings):
    """Environment configuration for the GoogleAnalytics connector.

    ``GoogleAnalyticsSettings()`` reads the environment with no other
    arguments; the connector composes explicit constructor arguments on top
    (init values win over the environment). Every field description names its
    exact environment variable so the settings surface in IDEs. The OAuth
    access token is acquired outside the connector — this class only carries
    it.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_GOOGLE_ANALYTICS_")

    access_token: str = Field(
        min_length=1,
        description=(
            "OAuth 2.0 access token sent as 'Authorization: Bearer' on every "
            "request, acquired outside the connector; environment variable "
            "BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN."
        ),
    )
    property_id: str = Field(
        min_length=1,
        description=(
            "Google Analytics 4 property id identifying the property in the "
            "runReport endpoint path; environment variable "
            "BALT_GOOGLE_ANALYTICS_PROPERTY_ID."
        ),
    )


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP POST: ``(url, headers, json_body) -> response``.
Transport = Callable[[str, Mapping[str, str], bytes], TransportResponse]

_BY_NAME: dict[str, StreamSpec] = {
    EVENTS_SPEC.name: EVENTS_SPEC,
    SESSIONS_SPEC.name: SESSIONS_SPEC,
    ACTIVE_USERS_SPEC.name: ACTIVE_USERS_SPEC,
}


class GoogleAnalyticsConnector:
    """Extract window-bounded GA4 metric streams from the ``runReport`` endpoint.

    Streams are declared, never introspected: ``streams()`` returns exactly
    ``events``, ``sessions``, and ``active_users``. Credentials come from
    constructor arguments, falling back to ``BALT_GOOGLE_ANALYTICS_*``
    environment variables, and are resolved when ``extract()`` is called.
    ``transport`` swaps the stdlib HTTP call for a test double.
    """

    name = "google_analytics"

    def __init__(
        self,
        access_token: str | None = None,
        property_id: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._access_token = access_token
        self._property_id = property_id
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (EVENTS_SPEC, SESSIONS_SPEC, ACTIVE_USERS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        access_token, property_id = self._config()
        url = f"{_BASE_URL}/properties/{property_id}:runReport"
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        fields = _FIELDS[spec.name]
        dimensions = [fields[name][1] for name in spec.schema.names if fields[name][0] == "dimension"]
        metrics = [fields[name][1] for name in spec.schema.names if fields[name][0] == "metric"]
        # Bounds come solely from the window (never the wall clock): inclusive
        # query dates over-fetch the boundary days, the exact client-side
        # [start, end) check below decides which rows are emitted.
        base_body: dict[str, Any] = {
            "dateRanges": [
                {
                    "startDate": window.start.astimezone(UTC).date().isoformat(),
                    "endDate": window.end.astimezone(UTC).date().isoformat(),
                }
            ],
            "dimensions": [{"name": name} for name in dimensions],
            "metrics": [{"name": name} for name in metrics],
            "limit": _PAGE_ROWS,
        }
        # Fetch, project, filter, and order everything before any batch exists:
        # a failed page or a drifted row raises with zero batches emitted.
        rows: list[dict[str, Any]] = []
        offset = 0
        while True:
            payload = _run_report(self._transport, url, headers, dict(base_body, offset=offset))
            page = _project_page(payload, spec, dimensions, metrics)
            rows.extend(page)
            if not page:
                break
            offset += len(page)
            if offset >= int(payload["rowCount"]):
                break
        rows = [
            row
            for row in rows
            if window.start <= datetime.combine(row["event_date"], _MIDNIGHT, tzinfo=UTC) < window.end
        ]
        if "event_name" in spec.schema.names:
            rows.sort(key=lambda row: (row["event_date"], row["event_name"]))
        else:
            rows.sort(key=lambda row: row["event_date"])
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; declared streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("access_token", self._access_token),
                ("property_id", self._property_id),
            )
            if value is not None
        }
        try:
            settings = GoogleAnalyticsSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.access_token, settings.property_id


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_GOOGLE_ANALYTICS_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[name] for name in missing if name in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid GoogleAnalytics configuration: {exc}")
    if len(missing) == 1:
        override = f"pass {missing[0]}=... to the constructor or "
    else:
        override = "pass access_token=/property_id= to the constructor or "
    return ValueError(f"no GoogleAnalytics configuration: {override}set {', '.join(variables)}")


def _stdlib_transport(url: str, headers: Mapping[str, str], body: bytes) -> TransportResponse:
    """Default transport: one stdlib POST returning status, body, and headers."""
    request = urllib.request.Request(url, headers=dict(headers), data=body, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=_REQUEST_TIMEOUT_SECONDS) as response:  # noqa: S310 - URL comes from connector config
            return TransportResponse(
                status=response.status,
                body=response.read().decode("utf-8", errors="replace"),
                headers=dict(response.headers.items()),
            )
    except urllib.error.HTTPError as exc:  # non-2xx: read the body for the error report
        return TransportResponse(
            status=exc.code,
            body=exc.read().decode("utf-8", errors="replace"),
            headers=dict(exc.headers.items()) if exc.headers else {},
        )


# --- request/response plumbing ----------------------------------------------


def _run_report(
    transport: Transport, url: str, headers: Mapping[str, str], body: dict[str, Any]
) -> dict[str, Any]:
    """POST one ``runReport`` page; translate HTTP and payload failures into actionable errors."""
    encoded = json.dumps(body).encode("utf-8")
    try:
        response = transport(url, dict(headers), encoded)
    except OSError as exc:  # URLError and friends: the endpoint could not be reached
        raise ConnectionError(f"google analytics runReport {url} could not be reached: {exc}") from exc
    if not 200 <= response.status < 300:
        detail = _detail(response.body)
        message = f"google analytics runReport {url} failed with HTTP {response.status}: {detail}"
        if response.status in (401, 403):
            raise PermissionError(message)
        if response.status == 400:
            raise ValueError(f"invalid runReport request: {message}")
        raise RuntimeError(message)
    return _document(response.body, url)


def _detail(text: str) -> str:
    """The API's reported ``error.message``, else a snippet of the raw body."""
    try:
        payload = json.loads(text)
    except ValueError:
        payload = None
    if isinstance(payload, dict):
        error = payload.get("error")
        if isinstance(error, dict):
            message = error.get("message")
            if isinstance(message, str) and message:
                return message
    snippet = " ".join(text.split())[:200]
    return snippet or "(empty body)"


def _document(text: str, url: str) -> dict[str, Any]:
    """Parse a 2xx body as ``runReport`` JSON, or raise describing the parse failure."""
    try:
        payload = json.loads(text)
    except ValueError as exc:
        raise ValueError(
            f"google analytics runReport response from {url} is not valid JSON: {exc}"
        ) from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("rowCount"), int):
        snippet = " ".join(text.split())[:200]
        raise ValueError(
            f"google analytics runReport response from {url} is not the expected "
            f"runReport JSON (no integer 'rowCount'); body: {snippet or '(empty body)'}"
        )
    return payload


def _project_page(
    payload: Mapping[str, Any],
    spec: StreamSpec,
    dimensions: list[str],
    metrics: list[str],
) -> list[dict[str, Any]]:
    """Project every row of one page onto ``spec.schema``; drift raises naming the field."""
    raw_rows = payload.get("rows", [])
    if not isinstance(raw_rows, list):
        raise ValueError(
            f"stream {spec.name!r}: runReport 'rows' must be a list, got {type(raw_rows).__name__}"
        )
    # Positional slot of each declared column among the requested values; the
    # response echoes exactly the requested dimensions and metrics in order.
    slots: dict[str, tuple[bool, int]] = {}
    for name in spec.schema.names:
        kind, api_name = _FIELDS[spec.name][name]
        if kind == "dimension":
            slots[name] = (True, dimensions.index(api_name))
        else:
            slots[name] = (False, metrics.index(api_name))
    return [_project_row(raw, spec, slots) for raw in raw_rows]


def _project_row(
    raw: object,
    spec: StreamSpec,
    slots: dict[str, tuple[bool, int]],
) -> dict[str, Any]:
    """Project one response row onto exactly ``spec.schema`` (spec-driven)."""
    if not isinstance(raw, dict):
        raise ValueError(
            f"stream {spec.name!r}: expected a JSON object row, got {type(raw).__name__}"
        )
    dims = raw.get("dimensionValues")
    values = raw.get("metricValues")
    if not isinstance(dims, list):
        raise ValueError(f"stream {spec.name!r}: response row has no 'dimensionValues' list")
    if not isinstance(values, list):
        raise ValueError(f"stream {spec.name!r}: response row has no 'metricValues' list")
    row: dict[str, Any] = {}
    for column in spec.schema:
        is_dimension, index = slots[column.name]
        cells = dims if is_dimension else values
        cell = cells[index] if index < len(cells) else None
        value = cell.get("value") if isinstance(cell, dict) else None
        if value is None:
            kind = "dimension" if is_dimension else "metric"
            raise ValueError(
                f"stream {spec.name!r}: declared field {column.name!r} missing from the "
                f"response row (no {kind} value at index {index}); the source schema has "
                f"drifted (field dropped or renamed?)"
            )
        row[column.name] = _coerce(column, value, spec.name)
    return row


def _coerce(column: pa.Field, value: Any, stream: str) -> Any:
    """Convert one ``runReport`` cell to its declared Arrow type, or fail naming the field."""
    if pa.types.is_date(column.type):
        # The GA4 `date` dimension arrives as YYYYMMDD, evaluated in the
        # property's time zone; the window filter below keeps it UTC-scoped.
        text = value if isinstance(value, str) else ""
        if len(text) == 8 and text.isdigit():
            try:
                return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
            except ValueError:
                pass
        raise ValueError(
            f"stream {stream!r}: field {column.name!r} has an unparseable date value {value!r}"
        )
    if pa.types.is_integer(column.type):
        # Metric values arrive JSON-encoded as strings (TYPE_INTEGER); accept both.
        if isinstance(value, str):
            try:
                return int(value)
            except ValueError as exc:
                raise ValueError(
                    f"stream {stream!r}: field {column.name!r} is not an integer: {value!r}"
                ) from exc
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        raise ValueError(f"stream {stream!r}: field {column.name!r} is not an integer: {value!r}")
    if pa.types.is_string(column.type):
        if not isinstance(value, str):
            raise ValueError(
                f"stream {stream!r}: field {column.name!r} must be a string, "
                f"got {type(value).__name__}"
            )
        return value
    return value


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    """Emit buffered rows in ``_BATCH_ROWS`` slices against exactly ``spec.schema``."""
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)
