"""X Ads analytics connector: window-bounded hourly metric streams.

Endpoints (synchronous analytics, Ads API version 12):

- ``GET https://ads-api.x.com/12/stats/accounts/{account_id}`` with ``entity``
  (``CAMPAIGN``/``PROMOTED_TWEET``), comma-separated ``entity_ids`` (at most 20
  per request), whole-hour ``start_time``/``end_time`` (end exclusive, at most a
  7-day range), ``granularity=HOUR``, ``metric_groups=ENGAGEMENT,BILLING``, and
  ``placement=ALL_ON_TWITTER``.
- ``GET https://ads-api.x.com/12/stats/accounts/{account_id}/active_entities``
  for per-extract entity discovery over the same window.

Auth: ``Authorization: Bearer <access token>`` (OAuth 2.0 user context). The
token is acquired outside the connector: credentials come from constructor
``access_token``/``account_id`` falling back to the ``BALT_X_ADS_ACCESS_TOKEN``
and ``BALT_X_ADS_ACCOUNT_ID`` environment variables, loaded through the
``pydantic-settings`` class ``XAdsSettings``; nothing is ever hardcoded. HTTP is
stdlib ``urllib`` behind an injectable ``transport=`` constructor seam so the
core dependency set stays pyarrow-only.
"""

import json
import logging
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.x_ads.schemas import CAMPAIGNS_SPEC, PROMOTED_TWEETS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["Transport", "TransportResponse", "XAdsConnector", "XAdsSettings", "XAdsStream"]

_BASE_URL = "https://ads-api.x.com/12"
_STATS_PATH = "/stats/accounts/{account_id}"
_DISCOVERY_PATH = "/stats/accounts/{account_id}/active_entities"
_ENV_PREFIX = "BALT_X_ADS_"
_ACCESS_TOKEN_ENV = _ENV_PREFIX + "ACCESS_TOKEN"
_ACCOUNT_ID_ENV = _ENV_PREFIX + "ACCOUNT_ID"
_MAX_WINDOW = timedelta(days=7)  # the synchronous endpoint's maximum range
_MAX_ENTITY_IDS = 20  # the endpoint's entity_ids cap per stats request
_BATCH_ROWS = 10_000
_REQUEST_TIMEOUT_SECONDS = 30
_GRANULARITY = "HOUR"
_METRIC_GROUPS = "ENGAGEMENT,BILLING"
_PLACEMENT = "ALL_ON_TWITTER"
_IDENTITY_COLUMNS = frozenset({"entity_id", "bucket_start", "event_date"})


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """Raw response surfaced by a transport: status, headers, and body."""

    status: int
    body: bytes
    headers: Mapping[str, str] = field(default_factory=dict)


Transport = Callable[[str, Mapping[str, str]], TransportResponse]
"""Request seam: ``(url, request headers) -> (status, response headers, body)``."""


class XAdsSettings(BaseSettings):
    """Environment configuration for the X Ads connector.

    ``XAdsSettings()`` loads directly from the environment; each field
    description names its exact variable so IDEs surface the settings.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    access_token: str = Field(
        min_length=1,
        description=(
            "X Ads OAuth 2.0 access token used as the Bearer token "
            f"(environment variable {_ACCESS_TOKEN_ENV})."
        ),
    )
    account_id: str = Field(
        min_length=1,
        description=(
            "X Ads account id placed in the stats endpoint path "
            f"(environment variable {_ACCOUNT_ID_ENV})."
        ),
    )


@dataclass(frozen=True, slots=True)
class XAdsStream:
    """Binds a declared stream spec to its entity type."""

    spec: StreamSpec
    entity: str


_DEFAULT_STREAMS = (
    XAdsStream(spec=CAMPAIGNS_SPEC, entity="CAMPAIGN"),
    XAdsStream(spec=PROMOTED_TWEETS_SPEC, entity="PROMOTED_TWEET"),
)


class XAdsConnector:
    """Extract window-bounded X Ads metric streams as Arrow batches.

    The two streams are fixed (see ``schemas.py``); configuration comes from
    the constructor falling back to ``BALT_X_ADS_ACCESS_TOKEN`` and
    ``BALT_X_ADS_ACCOUNT_ID``. Windows are snapped outward to the whole hours
    the endpoint requires, windows longer than the 7-day cap are tiled into
    consecutive sub-windows covering ``[start, end)``, and entity ids are
    discovered per extract through ``active_entities``.
    """

    name = "x_ads"

    def __init__(
        self,
        access_token: str | None = None,
        account_id: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._access_token = access_token
        self._account_id = account_id
        self._transport = transport
        self._by_name = {stream.spec.name: stream for stream in _DEFAULT_STREAMS}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in _DEFAULT_STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        settings = self._settings()
        transport = self._transport if self._transport is not None else _urllib_transport
        return _batches(definition, window, settings.access_token, settings.account_id, transport)

    def _resolve(self, stream: str) -> XAdsStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _settings(self) -> XAdsSettings:
        """Resolve configuration: explicit constructor arguments win over the environment."""
        provided = {
            name: value
            for name, value in (
                ("access_token", self._access_token),
                ("account_id", self._account_id),
            )
            if value is not None
        }
        try:
            return XAdsSettings(**provided)
        except ValidationError as exc:
            raise _settings_error(exc) from exc


def _settings_error(exc: ValidationError) -> ValueError:
    """Translate pydantic's field-level errors into an error naming the variables."""
    problems = [
        f"{_ENV_PREFIX}{str(error['loc'][0]).upper()}: {error['msg']}" for error in exc.errors()
    ]
    return ValueError(
        "no x-ads configuration (set the environment variable or pass the "
        f"constructor argument): {'; '.join(problems)}"
    )


def _urllib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: stdlib urllib; non-2xx statuses are returned as-is."""
    request = Request(url, headers=dict(headers), method="GET")
    try:
        with urlopen(request, timeout=_REQUEST_TIMEOUT_SECONDS) as response:
            return TransportResponse(
                status=int(response.status),
                body=response.read(),
                headers=dict(response.headers.items()),
            )
    except HTTPError as exc:  # non-2xx: read the body for the error report
        return TransportResponse(
            status=exc.code,
            body=exc.read(),
            headers=dict(exc.headers.items()) if exc.headers else {},
        )
    except URLError as exc:
        raise ConnectionError(f"x-ads request failed: {exc.reason}") from exc


def _batches(
    definition: XAdsStream,
    window: ExtractWindow,
    access_token: str,
    account_id: str,
    transport: Transport,
) -> Iterator[pa.RecordBatch]:
    """Discover entities, fetch every sub-window chunk, then emit sorted batches.

    All discovery, fetching, and validation completes before the first yield,
    so a failed request emits zero batches.
    """
    headers = {"Authorization": f"Bearer {access_token}", "Accept": "application/json"}
    start, end = _hour_bounds(window)
    entity_ids = _discover(definition, account_id, headers, transport, start, end)
    chunks = [
        entity_ids[offset : offset + _MAX_ENTITY_IDS]
        for offset in range(0, len(entity_ids), _MAX_ENTITY_IDS)
    ]
    rows: list[dict[str, Any]] = []
    if chunks:
        for sub_start, sub_end in _sub_windows(start, end):
            for chunk in chunks:
                payload = _stats_request(
                    definition, account_id, headers, transport, chunk, sub_start, sub_end
                )
                rows.extend(_parse_stats(definition, payload, window, sub_start, sub_end))
    rows.sort(key=_order_key)
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(
            rows[offset : offset + _BATCH_ROWS], schema=definition.spec.schema
        )


def _hour_bounds(window: ExtractWindow) -> tuple[datetime, datetime]:
    """Snap the window outward to whole hours, purely from the window itself.

    ``start`` floors to its hour and ``end`` ceils to the next hour when it is
    not already whole, so the request bounds satisfy the endpoint's whole-hour
    requirement without ever leaking outside the window's intent.
    """
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    start = start.replace(minute=0, second=0, microsecond=0)
    if end.minute or end.second or end.microsecond:
        end = end.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    return start, end


def _sub_windows(start: datetime, end: datetime) -> Iterator[tuple[datetime, datetime]]:
    """Tile ``[start, end)`` into consecutive whole-hour sub-windows of at most 7 days."""
    cursor = start
    while cursor < end:
        sub_end = min(cursor + _MAX_WINDOW, end)
        yield cursor, sub_end
        cursor = sub_end


def _discover(
    definition: XAdsStream,
    account_id: str,
    headers: Mapping[str, str],
    transport: Transport,
    start: datetime,
    end: datetime,
) -> list[str]:
    """Return the stream's entity ids active in ``[start, end)``, sorted ascending."""
    endpoint = _BASE_URL + _DISCOVERY_PATH.format(account_id=quote(account_id, safe=""))
    query = urlencode(
        [("entity", definition.entity), ("start_time", _iso(start)), ("end_time", _iso(end))]
    )
    payload = _request(endpoint, f"{endpoint}?{query}", headers, transport)
    data = payload.get("data")
    if not isinstance(data, list):
        raise ValueError(
            f"x-ads active_entities {endpoint}: expected a 'data' list of entities, "
            f"got {type(data).__name__}"
        )
    entity_ids: set[str] = set()
    for entry in data:
        if not isinstance(entry, dict):
            raise ValueError(
                f"x-ads active_entities {endpoint}: expected entity objects in 'data', "
                f"got {type(entry).__name__}"
            )
        entity_ids.add(_entity_id(f"active_entities {endpoint}", entry.get("entity_id")))
    return sorted(entity_ids)


def _stats_request(
    definition: XAdsStream,
    account_id: str,
    headers: Mapping[str, str],
    transport: Transport,
    entity_ids: list[str],
    start: datetime,
    end: datetime,
) -> dict[str, Any]:
    endpoint = _BASE_URL + _STATS_PATH.format(account_id=quote(account_id, safe=""))
    query = urlencode(
        [
            ("entity", definition.entity),
            ("entity_ids", ",".join(entity_ids)),
            ("start_time", _iso(start)),
            ("end_time", _iso(end)),
            ("granularity", _GRANULARITY),
            ("metric_groups", _METRIC_GROUPS),
            ("placement", _PLACEMENT),
        ]
    )
    return _request(endpoint, f"{endpoint}?{query}", headers, transport)


def _request(
    endpoint: str, url: str, headers: Mapping[str, str], transport: Transport
) -> dict[str, Any]:
    """Perform one GET and translate every failure mode into an actionable error."""
    try:
        response = transport(url, headers)
    except OSError as exc:
        raise ConnectionError(f"x-ads request to {endpoint} failed: {exc}") from exc
    response_headers = {key.lower(): value for key, value in response.headers.items()}
    payload, json_error = _load_json(response.body)
    status = response.status
    if status == 429:
        raise ConnectionError(
            f"x-ads rate limited: HTTP 429 from {endpoint}; "
            f"x-rate-limit-reset: {response_headers.get('x-rate-limit-reset', 'missing')}"
        )
    if status == 503:
        raise ConnectionError(
            f"x-ads service unavailable: HTTP 503 from {endpoint}; "
            f"retry-after: {response_headers.get('retry-after', 'missing')}"
        )
    if isinstance(payload, dict):
        errors = payload.get("errors")
        if isinstance(errors, list) and errors:
            messages = "; ".join(_error_messages(errors))
            if status in (401, 403):
                raise PermissionError(
                    f"x-ads authentication failed: HTTP {status} from {endpoint}: {messages}"
                )
            raise ValueError(
                f"x-ads API reported errors (HTTP {status} from {endpoint}): {messages}"
            )
    if not 200 <= status < 300:
        snippet = response.body[:500].decode("utf-8", "replace")
        if status in (401, 403):
            raise PermissionError(
                f"x-ads authentication failed: HTTP {status} from {endpoint} "
                f"(check {_ACCESS_TOKEN_ENV}): {snippet}"
            )
        raise ConnectionError(f"x-ads request failed: HTTP {status} from {endpoint}: {snippet}")
    if payload is None:
        raise ValueError(f"x-ads {endpoint}: response body is not valid JSON: {json_error}")
    if not isinstance(payload, dict):
        raise ValueError(
            f"x-ads {endpoint}: expected a JSON object response, got {type(payload).__name__}"
        )
    return payload


def _load_json(body: bytes) -> tuple[Any, str | None]:
    """Parse a response body; return ``(payload, parse error)`` without raising."""
    try:
        return json.loads(body), None
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        return None, str(exc)


def _error_messages(errors: list[Any]) -> list[str]:
    """Pull human-readable messages out of the endpoint's ``errors`` array."""
    messages: list[str] = []
    for error in errors:
        if isinstance(error, dict):
            message = error.get("message") or error.get("detail")
            if isinstance(message, str) and message:
                messages.append(message)
            else:
                messages.append(json.dumps(error, sort_keys=True))
        else:
            messages.append(str(error))
    return messages


def _parse_stats(
    definition: XAdsStream,
    payload: dict[str, Any],
    window: ExtractWindow,
    sub_start: datetime,
    sub_end: datetime,
) -> list[dict[str, Any]]:
    """Project one sub-window response onto the declared schema, then filter.

    Bucket timestamps come from the sub-window's ``start_time`` (one per
    requested hour); metric arrays must align to exactly those buckets. Each
    parsed bucket is re-checked against the half-open ``[start, end)`` window,
    so snapped request bounds never leak into the output. A declared metric
    key missing from an entity raises here, before any batch is emitted;
    undeclared response fields are dropped.
    """
    name = definition.spec.name
    spec = definition.spec
    data = payload.get("data")
    if not isinstance(data, list):
        raise ValueError(
            f"stream {name!r}: expected a 'data' list of entity entries, "
            f"got {type(data).__name__}"
        )
    expected_buckets = int((sub_end - sub_start).total_seconds() // 3600)
    metric_columns = [column for column in spec.schema.names if column not in _IDENTITY_COLUMNS]
    rows: list[dict[str, Any]] = []
    for entry in data:
        if not isinstance(entry, dict):
            raise ValueError(
                f"stream {name!r}: expected entity objects in 'data', "
                f"got {type(entry).__name__}"
            )
        entity_id = _entity_id(f"stream {name!r}", entry.get("id"))
        id_data = entry.get("id_data")
        if not isinstance(id_data, list):
            raise ValueError(
                f"stream {name!r}: entity {entity_id!r}: expected an 'id_data' list, "
                f"got {type(id_data).__name__}"
            )
        for segment in id_data:
            if not isinstance(segment, dict):
                raise ValueError(
                    f"stream {name!r}: entity {entity_id!r}: expected segment objects in "
                    f"'id_data', got {type(segment).__name__}"
                )
            metrics = segment.get("metrics")
            if not isinstance(metrics, dict):
                raise ValueError(
                    f"stream {name!r}: entity {entity_id!r}: expected a 'metrics' object, "
                    f"got {type(metrics).__name__}"
                )
            rows.extend(
                _project_segment(
                    definition,
                    metrics,
                    entity_id,
                    window,
                    sub_start,
                    metric_columns,
                    expected_buckets,
                )
            )
    return rows


def _project_segment(
    definition: XAdsStream,
    metrics: Mapping[str, Any],
    entity_id: str,
    window: ExtractWindow,
    sub_start: datetime,
    metric_columns: list[str],
    expected_buckets: int,
) -> list[dict[str, Any]]:
    """Validate one segment's metric arrays, then emit its in-window buckets."""
    name = definition.spec.name
    spec = definition.spec
    arrays: dict[str, list[Any]] = {}
    for column in metric_columns:
        if column not in metrics:
            raise ValueError(
                f"stream {name!r}: declared metric {column!r} is missing from the "
                f"response for entity {entity_id!r}"
            )
        array = metrics[column]
        if not isinstance(array, list):
            raise ValueError(
                f"stream {name!r}: metric {column!r} for entity {entity_id!r} must be an "
                f"array of hourly values, got {type(array).__name__}"
            )
        if len(array) != expected_buckets:
            raise ValueError(
                f"stream {name!r}: metric {column!r} for entity {entity_id!r} is misaligned: "
                f"{len(array)} values for {expected_buckets} requested hourly buckets "
                f"from {_iso(sub_start)}"
            )
        arrays[column] = array
    rows: list[dict[str, Any]] = []
    for index in range(expected_buckets):
        bucket_start = sub_start + timedelta(hours=index)
        if not (window.start <= bucket_start < window.end):
            continue
        row: dict[str, Any] = {
            "entity_id": entity_id,
            "bucket_start": bucket_start,
            "event_date": bucket_start.date(),
        }
        for column, array in arrays.items():
            value = array[index]
            if value is None:
                row[column] = None
            else:
                data_type = spec.schema.field(column).type
                row[column] = _convert(name, column, data_type, value)
        rows.append(row)
    return rows


def _entity_id(context: str, raw: Any) -> str:
    """Validate one response entity id and normalize it to a string."""
    if isinstance(raw, bool) or not isinstance(raw, (str, int)):
        raise ValueError(f"x-ads {context}: entity id must be a string or integer, got {raw!r}")
    return str(raw)


def _convert(name: str, column: str, data_type: pa.DataType, value: Any) -> Any:
    """Convert a present response metric to its declared Arrow type.

    Metrics arrive either as JSON numbers or as strings and are parsed with
    ``int()``; non-numeric values raise instead of being coerced silently.
    """
    try:
        if pa.types.is_integer(data_type):
            if isinstance(value, bool) or isinstance(value, float):
                raise ValueError("counters are integers, never booleans or floats")
            return int(value)
        if pa.types.is_string(data_type) and not isinstance(value, str):
            raise ValueError(f"expected a string, got {type(value).__name__}")
        return value
    except (ValueError, TypeError) as exc:
        raise ValueError(
            f"stream {name!r}: declared field {column!r}: "
            f"cannot convert {value!r} to {data_type}: {exc}"
        ) from exc


def _order_key(row: dict[str, Any]) -> tuple[str, datetime]:
    """Stable total order: entity id ascending, then bucket start time ascending."""
    return row["entity_id"], row["bucket_start"]


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
