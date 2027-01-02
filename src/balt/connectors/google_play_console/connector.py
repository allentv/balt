"""Google Play Console source connector: hourly vitals metric-set streams.

Endpoint: ``POST
https://playdeveloperreporting.googleapis.com/v1beta1/apps/{package}/{metricSet}:query``
for each configured metric set (``crashRateMetricSet``, ``anrRateMetricSet``).
The body carries a ``timeline_spec`` with HOURLY aggregation in UTC whose
bounds derive solely from the ``ExtractWindow``: ``start_time`` is the window
start floored to the hour (inclusive) and ``end_time`` the window end rounded
up to the hour (exclusive); every returned row's bucket start is re-checked
client-side against the exact half-open ``[start, end)`` interval, so a bucket
is emitted exactly once by the window containing its start instant.

Auth: ``Authorization: Bearer <token>`` with a pre-minted OAuth2 access token
(scope ``https://www.googleapis.com/auth/playdeveloperreporting``). Minting
and refreshing tokens happen outside the connector. Configuration comes from
the constructor's ``package_name``/``access_token`` falling back to the
``BALT_GOOGLE_PLAY_PACKAGE_NAME`` and ``BALT_GOOGLE_PLAY_ACCESS_TOKEN``
environment variables, loaded through the ``pydantic-settings`` class
``GooglePlayConsoleSettings``; nothing is ever hardcoded.

HTTP is the standard library (``urllib.request``) behind an injectable
``transport=`` constructor seam. Projection is spec-driven per the
``stream-schema-projection`` capability: the request asks for exactly the
declared dimensions and metrics, undeclared response fields (``valueLabel``,
``aggregationPeriod``, ...) are dropped, and a declared field absent from
every row of a successful response raises naming the stream and field before
any batch is emitted. ``nextPageToken`` pagination runs to completion first;
collected rows are then ordered by ``bucket_start`` ascending with the
declared dimension columns as tie-breakers and emitted in batches of 10,000,
so reruns of an unchanged window are deterministic. Google API error bodies
(``PERMISSION_DENIED``, ``RESOURCE_EXHAUSTED``, ``INVALID_ARGUMENT``) raise
with the reported status and message; no partial batch is emitted from a
failed page.
"""

import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.google_play_console.schemas import (
    CRASH_RATE_SCHEMA,
    DIMENSIONS,
    METRIC_SETS,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "GooglePlayConsoleApiError",
    "GooglePlayConsoleConnector",
    "GooglePlayConsoleSettings",
    "GooglePlayConsoleStream",
    "Transport",
]

_BASE_URL = "https://playdeveloperreporting.googleapis.com"
_QUERY_PATH = "/v1beta1/apps/{package}/{metric_set}:query"
_ENV_PREFIX = "BALT_GOOGLE_PLAY_"
_PACKAGE_ENV = _ENV_PREFIX + "PACKAGE_NAME"
_TOKEN_ENV = _ENV_PREFIX + "ACCESS_TOKEN"
_HOURLY = "HOURLY"
# Documented maximum pageSize for :query ("values above 10,000 are coerced").
_PAGE_SIZE = 10_000
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
_REQUEST_TIMEOUT_SECONDS = 30
_DERIVED_COLUMNS = frozenset({"bucket_start", "event_date"})
_DIMENSION_COLUMNS = frozenset(DIMENSIONS)
# Declared Arrow type per dimension (identical across cataloged metric sets):
# integers read ``int64Value``, everything else reads ``stringValue``.
_DIMENSION_TYPES: dict[str, pa.DataType] = {
    column: CRASH_RATE_SCHEMA.field(column).type for column in DIMENSIONS
}
_DEFAULT_METRIC_SETS: tuple[tuple[str, str], ...] = (
    ("crash_rate", "crashRateMetricSet"),
    ("anr_rate", "anrRateMetricSet"),
)

Transport = Callable[[str, Mapping[str, str], bytes], tuple[int, str]]
"""One synchronous HTTP call: ``(url, headers, json_body) -> (status, text)``."""

_MISSING = object()


class GooglePlayConsoleSettings(BaseSettings):
    """Environment configuration for the Google Play Console connector.

    ``GooglePlayConsoleSettings()`` loads directly from the environment with
    no other arguments; each field's description names its exact variable so
    IDEs surface the setting where operators configure integrations.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    package_name: str = Field(
        min_length=1,
        description=(
            "Google Play package name placed in the metric-set query path, "
            f"e.g. com.example.app (environment variable: {_PACKAGE_ENV})."
        ),
    )
    access_token: str = Field(
        min_length=1,
        description=(
            "Pre-minted OAuth2 access token sent as 'Authorization: Bearer "
            f"<token>' on every request (environment variable: {_TOKEN_ENV})."
        ),
    )


class GooglePlayConsoleApiError(Exception):
    """A Google API error body from the metric-set query endpoint.

    Carries the HTTP status together with the reported ``error.status``
    (e.g. ``PERMISSION_DENIED``, ``RESOURCE_EXHAUSTED``,
    ``INVALID_ARGUMENT``) and ``error.message``.
    """


@dataclass(frozen=True, slots=True)
class GooglePlayConsoleStream:
    """Binds a configured stream name to one cataloged metric set."""

    spec: StreamSpec
    metric_set: str
    dimensions: tuple[str, ...]
    metrics: tuple[str, ...]


class GooglePlayConsoleConnector:
    """Extract hourly, window-bounded Play app-quality metric streams.

    Each stream is one entry of ``metric_sets={"<stream>": "<metric-set-id>"}``
    (defaults: ``crash_rate`` -> ``crashRateMetricSet``, ``anr_rate`` ->
    ``anrRateMetricSet``); an id without a declared schema raises listing the
    supported metric sets, and an unknown stream name raises listing the
    configured streams. Credentials come from the constructor, falling back to
    ``BALT_GOOGLE_PLAY_PACKAGE_NAME`` and ``BALT_GOOGLE_PLAY_ACCESS_TOKEN``.
    """

    name = "google_play_console"

    def __init__(
        self,
        package_name: str | None = None,
        access_token: str | None = None,
        *,
        metric_sets: Mapping[str, str] | None = None,
        transport: Transport | None = None,
    ) -> None:
        self._package_name = package_name
        self._access_token = access_token
        self._transport = transport
        bindings = (
            dict(metric_sets)
            if metric_sets is not None
            else dict(_DEFAULT_METRIC_SETS)
        )
        self._bindings = {
            stream_name: _binding(stream_name, metric_set)
            for stream_name, metric_set in bindings.items()
        }

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in self._bindings.values())

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        package_name, access_token = self._config()
        transport = self._transport if self._transport is not None else _urllib_transport
        # Fetch every page, then project, filter, and order — an error on any
        # page or on the payload shape raises before a single batch exists.
        raw_rows = _fetch_rows(transport, package_name, access_token, definition, window)
        rows = _project(raw_rows, definition, window)
        rows.sort(key=lambda row: _order_key(row, definition.dimensions))
        return iter(
            [
                pa.RecordBatch.from_pylist(
                    rows[offset : offset + _BATCH_ROWS], schema=definition.spec.schema
                )
                for offset in range(0, len(rows), _BATCH_ROWS)
            ]
        )

    def _resolve(self, stream: str) -> GooglePlayConsoleStream:
        try:
            return self._bindings[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._bindings)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        provided = {
            name: value
            for name, value in (
                ("package_name", self._package_name),
                ("access_token", self._access_token),
            )
            if value is not None
        }
        try:
            settings = GooglePlayConsoleSettings(**provided)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.package_name, settings.access_token


def _binding(stream_name: str, metric_set: str) -> GooglePlayConsoleStream:
    """Build one stream binding, rejecting ids outside the metric-set catalog."""
    try:
        base = METRIC_SETS[metric_set]
    except KeyError:
        raise ValueError(
            f"unsupported metric set {metric_set!r}; supported metric sets: "
            f"{sorted(METRIC_SETS)}"
        ) from None
    spec = replace(base, name=stream_name)
    metrics = tuple(
        column
        for column in spec.schema.names
        if column not in _DERIVED_COLUMNS and column not in _DIMENSION_COLUMNS
    )
    return GooglePlayConsoleStream(
        spec=spec, metric_set=metric_set, dimensions=DIMENSIONS, metrics=metrics
    )


def _settings_error(exc: ValidationError) -> ValueError:
    """Translate pydantic's field-level errors into an error naming the variables."""
    problems = [
        f"{_ENV_PREFIX}{str(error['loc'][0]).upper()}: {error['msg']}"
        for error in exc.errors()
    ]
    return ValueError(
        "no Google Play Console configuration (set the environment variable or "
        f"pass the constructor argument): {'; '.join(problems)}"
    )


def _urllib_transport(url: str, headers: Mapping[str, str], body: bytes) -> tuple[int, str]:
    """Default transport: stdlib urllib POST; non-2xx statuses are returned as-is."""
    request = urllib.request.Request(url, headers=dict(headers), data=body, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=_REQUEST_TIMEOUT_SECONDS) as response:
            return int(response.status), response.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:  # non-2xx: read the body for the error report
        return exc.code, exc.read().decode("utf-8", errors="replace")


def _fetch_rows(
    transport: Transport,
    package_name: str,
    access_token: str,
    definition: GooglePlayConsoleStream,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Follow ``nextPageToken`` pagination until absent; return every raw row."""
    endpoint = _BASE_URL + _QUERY_PATH.format(
        package=urllib.parse.quote(package_name, safe=""),
        metric_set=definition.metric_set,
    )
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    payload = _request_payload(definition, window)
    rows: list[dict[str, Any]] = []
    page_token: str | None = None
    while True:
        body = payload if page_token is None else {**payload, "page_token": page_token}
        try:
            status, text = transport(endpoint, headers, json.dumps(body).encode("utf-8"))
        except OSError as exc:
            raise ConnectionError(
                f"google play console request to {endpoint} failed: {exc}"
            ) from exc
        document = _response_document(status, text, endpoint)
        rows.extend(_page_rows(document, endpoint))
        next_token = document.get("nextPageToken")
        if not next_token:
            return rows
        page_token = str(next_token)


def _request_payload(definition: GooglePlayConsoleStream, window: ExtractWindow) -> dict[str, Any]:
    """Query body: HOURLY UTC bounds derived from the window + declared projection."""
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    return {
        "timeline_spec": {
            "aggregation_period": _HOURLY,
            "start_time": _date_time(_floor_hour(start)),
            "end_time": _date_time(_ceil_hour(end)),
        },
        "dimensions": list(definition.dimensions),
        "metrics": list(definition.metrics),
        "page_size": _PAGE_SIZE,
    }


def _date_time(moment: datetime) -> dict[str, int | str]:
    """Format an hour-aligned UTC instant as a ``google.type.DateTime`` object."""
    return {
        "year": moment.year,
        "month": moment.month,
        "day": moment.day,
        "hours": moment.hour,
        "minutes": moment.minute,
        "seconds": moment.second,
        "timeZone": "UTC",
    }


def _floor_hour(moment: datetime) -> datetime:
    return moment.replace(minute=0, second=0, microsecond=0)


def _ceil_hour(moment: datetime) -> datetime:
    floored = _floor_hour(moment)
    return floored if floored == moment else floored + timedelta(hours=1)


def _response_document(status: int, text: str, endpoint: str) -> dict[str, Any]:
    """Translate one HTTP response: Google error envelope, HTTP failure, JSON shape."""
    try:
        document: Any = json.loads(text)
    except json.JSONDecodeError as exc:
        if 200 <= status < 300:
            raise ValueError(
                f"google play console response from {endpoint} is not valid JSON: {exc}"
            ) from exc
        document = None
    if not 200 <= status < 300:
        error = document.get("error") if isinstance(document, dict) else None
        if isinstance(error, dict) and (error.get("status") or error.get("message")):
            raise GooglePlayConsoleApiError(
                f"google play console metric-set query failed: HTTP {status} from "
                f"{endpoint}: {error.get('status') or 'UNKNOWN'}: "
                f"{error.get('message') or ''}"
            )
        snippet = " ".join(text.split())[:200]
        raise ConnectionError(
            f"google play console request failed: HTTP {status} from {endpoint}: {snippet}"
        )
    if not isinstance(document, dict):
        raise ValueError(
            f"google play console response from {endpoint} must be a JSON object, "
            f"got {type(document).__name__}"
        )
    return document


def _page_rows(document: dict[str, Any], endpoint: str) -> list[Any]:
    """The response's ``rows`` list; proto3 omits empty repeated fields."""
    page = document.get("rows")
    if page is None:
        return []
    if not isinstance(page, list):
        raise ValueError(
            f"google play console response from {endpoint}: 'rows' must be a "
            f"list, got {type(page).__name__}"
        )
    return page


def _project(
    raw_rows: list[dict[str, Any]],
    definition: GooglePlayConsoleStream,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Project raw response rows onto the declared schema with an exact ``[start, end)`` filter.

    The response-wide drift check runs first: a declared field absent from
    every row raises naming the stream and field before any batch is built;
    a field absent from only some rows emits NULL (record-level sparsity).
    """
    spec = definition.spec
    name = spec.name
    indexed: list[tuple[dict[str, Any], dict[str, Any], dict[str, Any]]] = []
    for raw in raw_rows:
        if not isinstance(raw, dict):
            raise ValueError(
                f"stream {name!r}: expected row objects in the response, "
                f"got {type(raw).__name__}"
            )
        indexed.append(
            (
                raw,
                _entries(raw, "dimensions", "dimension", name),
                _entries(raw, "metrics", "metric", name),
            )
        )
    declared = ("bucket_start", *definition.dimensions, *definition.metrics)
    for column in declared:
        if indexed and all(
            _extract(name, raw, column, dimensions, metrics) is _MISSING
            for raw, dimensions, metrics in indexed
        ):
            raise ValueError(
                f"stream {name!r}: declared field {column!r} is missing from every "
                f"row of the Google Play Console response (dropped or renamed?)"
            )
    rows: list[dict[str, Any]] = []
    for raw, dimensions, metrics in indexed:
        bucket_start = _extract(name, raw, "bucket_start", dimensions, metrics)
        if bucket_start is _MISSING:
            raise ValueError(
                f"stream {name!r}: row is missing the declared field 'bucket_start'"
            )
        if not (window.start <= bucket_start < window.end):
            continue  # half-open [start, end): keep bucket == start, drop bucket == end
        row: dict[str, Any] = {
            "bucket_start": bucket_start,
            "event_date": bucket_start.date(),
        }
        for column in definition.dimensions:
            value = _extract(name, raw, column, dimensions, metrics)
            row[column] = None if value is _MISSING else value
        for column in definition.metrics:
            value = _extract(name, raw, column, dimensions, metrics)
            row[column] = None if value is _MISSING else value
        rows.append(row)
    return rows


def _entries(row: dict[str, Any], field: str, name_key: str, stream: str) -> dict[str, Any]:
    """Index one row's ``dimensions``/``metrics`` entries by their declared name."""
    raw_entries = row.get(field)
    if raw_entries is None:
        return {}
    if not isinstance(raw_entries, list):
        raise ValueError(
            f"stream {stream!r}: row field {field!r} must be a list of objects, "
            f"got {type(raw_entries).__name__}"
        )
    indexed: dict[str, Any] = {}
    for entry in raw_entries:
        if not isinstance(entry, dict) or not isinstance(entry.get(name_key), str):
            raise ValueError(
                f"stream {stream!r}: row field {field!r} must contain objects with "
                f"a {name_key!r} name, got {entry!r}"
            )
        indexed[entry[name_key]] = entry
    return indexed


def _extract(
    stream: str,
    row: dict[str, Any],
    column: str,
    dimensions: dict[str, Any],
    metrics: dict[str, Any],
) -> Any:
    """Read one declared column from a row; ``_MISSING`` when absent.

    ``bucket_start`` parses the row's ``startTime``/``start_time`` DateTime
    object, dimension columns read the value key matching their declared type
    (``int64Value`` for integers, ``stringValue`` otherwise), and metric
    columns parse ``decimalValue.value`` to ``float64``. Undeclared response
    fields are never read; conversion failures name the stream and field.
    """
    if column == "bucket_start":
        raw = row.get("startTime", row.get("start_time", _MISSING))
        if raw is _MISSING:
            return _MISSING
        return _bucket_start(stream, raw)
    if column in _DIMENSION_COLUMNS:
        entry = dimensions.get(column, _MISSING)
        if entry is _MISSING:
            return _MISSING
        if pa.types.is_integer(_DIMENSION_TYPES[column]):
            return _dimension_int(stream, column, entry)
        raw = entry.get("stringValue", _MISSING)
        if raw is _MISSING:
            return _MISSING
        if not isinstance(raw, str):
            raise ValueError(
                f"stream {stream!r}: declared field {column!r} expected a stringValue "
                f"string, got {type(raw).__name__}"
            )
        return raw
    entry = metrics.get(column, _MISSING)
    if entry is _MISSING:
        return _MISSING
    return _metric_float(stream, column, entry)


def _dimension_int(stream: str, column: str, entry: dict[str, Any]) -> Any:
    raw = entry.get("int64Value", _MISSING)
    if raw is _MISSING:
        return _MISSING
    if isinstance(raw, bool) or not isinstance(raw, (int, str)):
        raise ValueError(
            f"stream {stream!r}: declared field {column!r} expected an int64Value "
            f"integer or digit string, got {raw!r}"
        )
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: declared field {column!r} int64Value {raw!r} "
            f"is not an integer"
        ) from exc


def _metric_float(stream: str, column: str, entry: dict[str, Any]) -> Any:
    decimal = entry.get("decimalValue", _MISSING)
    if decimal is _MISSING:
        return _MISSING
    if not isinstance(decimal, dict):
        raise ValueError(
            f"stream {stream!r}: declared field {column!r} expected a decimalValue "
            f"object, got {type(decimal).__name__}"
        )
    raw = decimal.get("value", _MISSING)
    if raw is _MISSING:
        return _MISSING
    if isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
        raise ValueError(
            f"stream {stream!r}: declared field {column!r} decimalValue.value "
            f"{raw!r} is not a number"
        )
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: declared field {column!r} decimalValue.value "
            f"{raw!r} is not a number"
        ) from exc


def _bucket_start(stream: str, raw: Any) -> Any:
    """Parse a row's ``google.type.DateTime`` bucket start as a UTC datetime."""
    if not isinstance(raw, dict):
        raise ValueError(
            f"stream {stream!r}: declared field 'bucket_start' must be a DateTime "
            f"object, got {type(raw).__name__}"
        )
    time_zone = raw.get("timeZone", raw.get("time_zone"))
    if time_zone not in (None, "", "UTC", "Z", "z"):
        raise ValueError(
            f"stream {stream!r}: declared field 'bucket_start': hourly buckets must "
            f"be UTC, got time zone {time_zone!r}"
        )
    try:
        return datetime(
            int(raw.get("year", 0)),
            int(raw.get("month", 0)),
            int(raw.get("day", 0)),
            int(raw.get("hours", 0)),
            int(raw.get("minutes", 0)),
            int(raw.get("seconds", 0)),
            tzinfo=UTC,
        )
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"stream {stream!r}: declared field 'bucket_start' has a malformed "
            f"DateTime {raw!r}: {exc}"
        ) from exc


def _order_key(row: dict[str, Any], dimensions: tuple[str, ...]) -> tuple[Any, ...]:
    """Stable total order: bucket start ascending, then the declared dimensions."""
    return (
        row["bucket_start"],
        tuple((row[column] is not None, row[column]) for column in dimensions),
    )
