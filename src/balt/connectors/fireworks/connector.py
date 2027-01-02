"""Fireworks billing-usage connector: window-bounded streams from the Gateway API.

Endpoint: ``GET https://api.fireworks.ai/v1/accounts/{account_id}/billingUsage``
with ``startTime`` (inclusive) and ``endTime`` (exclusive, at most 31 days
after start), the stream's ``usageType`` (``SERVERLESS``,
``DEDICATED_DEPLOYMENT``, ``TRAINING``), and explicit ``groupBy`` dimensions so
row granularity is fixed independent of account defaults.

Auth: ``Authorization: Bearer <api key>``. Credentials come from constructor
``api_key``/``account_id`` falling back to the ``BALT_FIREWORKS_API_KEY`` and
``BALT_FIREWORKS_ACCOUNT_ID`` environment variables, loaded through the
``pydantic-settings`` class ``FireworksSettings``; nothing is ever hardcoded.
HTTP is stdlib ``urllib`` behind an injectable ``transport=`` constructor seam
so the core dependency set stays pyarrow-only.
"""

import json
import logging
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.fireworks.schemas import (
    DEDICATED_USAGE_SPEC,
    SERVERLESS_USAGE_SPEC,
    TRAINING_USAGE_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["FireworksConnector", "FireworksSettings", "FireworksStream", "Transport"]

_BASE_URL = "https://api.fireworks.ai"
_ENDPOINT_PATH = "/v1/accounts/{account_id}/billingUsage"
_ENV_PREFIX = "BALT_FIREWORKS_"
_API_KEY_ENV = _ENV_PREFIX + "API_KEY"
_ACCOUNT_ID_ENV = _ENV_PREFIX + "ACCOUNT_ID"
_MAX_WINDOW = timedelta(days=31)
_BATCH_ROWS = 10_000
_REQUEST_TIMEOUT_SECONDS = 30

Transport = Callable[[str, Mapping[str, str]], tuple[int, bytes]]
"""Request seam: ``(url, headers) -> (status_code, raw_body)``."""

# Response array each usage type populates on the billing-usage endpoint.
_RESPONSE_KEYS = {
    "SERVERLESS": "serverlessCosts",
    "DEDICATED_DEPLOYMENT": "dedicatedCosts",
    "TRAINING": "trainingCosts",
}


class FireworksSettings(BaseSettings):
    """Environment configuration for the Fireworks connector.

    ``FireworksSettings()`` loads directly from the environment; each field
    description names its exact variable so IDEs surface the settings.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    api_key: str = Field(
        min_length=1,
        description=(
            f"Fireworks API key used as the Bearer token (environment variable {_API_KEY_ENV})."
        ),
    )
    account_id: str = Field(
        min_length=1,
        description=(
            "Fireworks account id placed in the billing-usage endpoint path "
            f"(environment variable {_ACCOUNT_ID_ENV})."
        ),
    )


@dataclass(frozen=True, slots=True)
class FireworksStream:
    """Binds a declared stream spec to its billing-usage request parameters."""

    spec: StreamSpec
    usage_type: str
    group_by: tuple[str, ...]


_DEFAULT_STREAMS = (
    FireworksStream(
        spec=SERVERLESS_USAGE_SPEC,
        usage_type="SERVERLESS",
        group_by=("model_name", "api_key_id"),
    ),
    FireworksStream(
        spec=DEDICATED_USAGE_SPEC,
        usage_type="DEDICATED_DEPLOYMENT",
        group_by=("deployment_name", "accelerator_type"),
    ),
    FireworksStream(
        spec=TRAINING_USAGE_SPEC,
        usage_type="TRAINING",
        group_by=("job_id", "training_session_id", "job_type", "base_model"),
    ),
)


class FireworksConnector:
    """Extract window-bounded Fireworks billing-usage streams as Arrow batches.

    The three streams are fixed (see ``schemas.py``); configuration comes from
    the constructor falling back to ``BALT_FIREWORKS_API_KEY`` and
    ``BALT_FIREWORKS_ACCOUNT_ID``. Windows longer than the API's 31-day cap are
    tiled into consecutive sub-windows that jointly cover ``[start, end)``.
    """

    name = "fireworks"

    def __init__(
        self,
        api_key: str | None = None,
        account_id: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_key = api_key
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
        return _batches(definition, window, settings.api_key, settings.account_id, transport)

    def _resolve(self, stream: str) -> FireworksStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _settings(self) -> FireworksSettings:
        """Resolve configuration: explicit constructor arguments win over the environment."""
        provided = {
            name: value
            for name, value in (("api_key", self._api_key), ("account_id", self._account_id))
            if value is not None
        }
        try:
            return FireworksSettings(**provided)
        except ValidationError as exc:
            raise _settings_error(exc) from exc


def _settings_error(exc: ValidationError) -> ValueError:
    """Translate pydantic's field-level errors into an error naming the variables."""
    problems = [
        f"{_ENV_PREFIX}{str(error['loc'][0]).upper()}: {error['msg']}" for error in exc.errors()
    ]
    return ValueError(
        "no fireworks configuration (set the environment variable or pass the "
        f"constructor argument): {'; '.join(problems)}"
    )


def _urllib_transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
    """Default transport: stdlib urllib; non-2xx statuses are returned as-is."""
    request = Request(url, headers=dict(headers), method="GET")
    try:
        with urlopen(request, timeout=_REQUEST_TIMEOUT_SECONDS) as response:
            return int(response.status), response.read()
    except HTTPError as exc:  # non-2xx: read the body for the error report
        return exc.code, exc.read()
    except URLError as exc:
        raise ConnectionError(f"fireworks request failed: {exc.reason}") from exc


def _batches(
    definition: FireworksStream,
    window: ExtractWindow,
    api_key: str,
    account_id: str,
    transport: Transport,
) -> Iterator[pa.RecordBatch]:
    """Fetch every sub-window first, then emit sorted, 10,000-row batches.

    All fetching and validation completes before the first yield, so a failed
    request emits zero batches.
    """
    rows: list[dict[str, Any]] = []
    for start, end in _sub_windows(window.start, window.end):
        payload = _request(definition, api_key, account_id, transport, start, end)
        rows.extend(_parse_buckets(definition, payload, window))
    rows.sort(key=lambda row: _order_key(row, definition.group_by))
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(
            rows[offset : offset + _BATCH_ROWS], schema=definition.spec.schema
        )


def _sub_windows(start: datetime, end: datetime) -> Iterator[tuple[datetime, datetime]]:
    """Tile ``[start, end)`` into consecutive sub-windows of at most 31 days."""
    cursor = start
    while cursor < end:
        sub_end = min(cursor + _MAX_WINDOW, end)
        yield cursor, sub_end
        cursor = sub_end


def _request(
    definition: FireworksStream,
    api_key: str,
    account_id: str,
    transport: Transport,
    start: datetime,
    end: datetime,
) -> dict[str, Any]:
    endpoint = _BASE_URL + _ENDPOINT_PATH.format(account_id=quote(account_id, safe=""))
    query = urlencode(
        [
            ("startTime", _iso(start)),
            ("endTime", _iso(end)),
            ("usageType", definition.usage_type),
            *[("groupBy", dimension) for dimension in definition.group_by],
        ]
    )
    url = f"{endpoint}?{query}"
    headers = {"Authorization": f"Bearer {api_key}", "Accept": "application/json"}
    try:
        status, body = transport(url, headers)
    except OSError as exc:
        raise ConnectionError(f"fireworks request to {endpoint} failed: {exc}") from exc
    if status in (401, 403):
        raise PermissionError(
            f"fireworks authentication failed: HTTP {status} from {endpoint} "
            f"(check the API key and account id)"
        )
    if not 200 <= status < 300:
        snippet = body[:500].decode("utf-8", "replace")
        raise ConnectionError(
            f"fireworks request failed: HTTP {status} from {endpoint}: {snippet}"
        )
    try:
        payload = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(f"fireworks {endpoint}: response body is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValueError(
            f"fireworks {endpoint}: expected a JSON object response, "
            f"got {type(payload).__name__}"
        )
    return payload


def _parse_buckets(
    definition: FireworksStream,
    payload: dict[str, Any],
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Project one sub-window response onto the declared schema, then filter.

    The client-side half-open filter runs against the window bounds, so API
    boundary behavior cannot leak rows across the window.
    """
    name = definition.spec.name
    response_key = _RESPONSE_KEYS[definition.usage_type]
    buckets = payload.get(response_key)
    if buckets is None:
        return []  # this stream had no usage in the sub-window
    if not isinstance(buckets, list):
        raise ValueError(
            f"stream {name!r}: response field {response_key!r} must be a list of "
            f"buckets, got {type(buckets).__name__}"
        )
    rows: list[dict[str, Any]] = []
    for bucket in buckets:
        if not isinstance(bucket, dict):
            raise ValueError(
                f"stream {name!r}: response field {response_key!r} must contain "
                f"bucket objects, got {type(bucket).__name__}"
            )
        bucket_start = _parse_timestamp(name, bucket.get("startTime"))
        if not (window.start <= bucket_start < window.end):
            continue
        rows.append(_project(definition, bucket, bucket_start, response_key))
    return rows


def _project(
    definition: FireworksStream,
    bucket: dict[str, Any],
    bucket_start: datetime,
    response_key: str,
) -> dict[str, Any]:
    """Map one bucket onto the declared schema: declared fields only.

    ``bucket_start`` comes from ``startTime``, ``event_date`` is its UTC date,
    group-by columns come from the ``group`` map (missing key -> NULL), and all
    remaining declared fields come from their lowerCamelCase response
    counterpart; a declared field missing from the payload raises here, before
    any batch is emitted. Undeclared response fields are dropped.
    """
    spec = definition.spec
    name = spec.name
    group = bucket.get("group") or {}
    row: dict[str, Any] = {}
    for column in spec.schema.names:
        if column == "bucket_start":
            row[column] = bucket_start
        elif column == "event_date":
            row[column] = bucket_start.date()
        elif column in definition.group_by:
            row[column] = group.get(column) or None
        else:
            api_field = _response_field(column)
            value = bucket.get(api_field)
            if value is None:
                raise ValueError(
                    f"stream {name!r}: declared field {column!r} (response "
                    f"{api_field!r}) is missing from the {response_key!r} payload"
                )
            row[column] = _convert(name, column, spec.schema.field(column).type, value)
    return row


def _convert(name: str, column: str, data_type: pa.DataType, value: Any) -> Any:
    """Convert a present response field to its declared Arrow type.

    Proto int64 counters arrive as JSON strings and are parsed with ``int()``;
    non-numeric values raise instead of being coerced silently.
    """
    try:
        if pa.types.is_integer(data_type):
            if isinstance(value, bool) or isinstance(value, float):
                raise ValueError("counters are integers, never booleans or floats")
            return int(value)
        if pa.types.is_floating(data_type):
            if isinstance(value, bool):
                raise ValueError("boolean is not a metric")
            return float(value)
        if pa.types.is_string(data_type) and not isinstance(value, str):
            raise ValueError(f"expected a string, got {type(value).__name__}")
        return value
    except (ValueError, TypeError) as exc:
        raise ValueError(
            f"stream {name!r}: declared field {column!r}: "
            f"cannot convert {value!r} to {data_type}: {exc}"
        ) from exc


def _parse_timestamp(name: str, raw: Any) -> datetime:
    """Parse a bucket ``startTime`` into a tz-aware UTC datetime."""
    if not isinstance(raw, str):
        raise ValueError(
            f"stream {name!r}: declared field 'bucket_start' (response 'startTime') "
            f"is missing or not a string, got {raw!r}"
        )
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(
            f"stream {name!r}: bucket start {raw!r} is not an ISO-8601 timestamp"
        ) from exc
    if parsed.tzinfo is None:
        raise ValueError(f"stream {name!r}: bucket start {raw!r} has no timezone")
    return parsed.astimezone(UTC)


def _response_field(column: str) -> str:
    """``prompt_tokens`` -> ``promptTokens`` (API fields are lowerCamelCase)."""
    head, *rest = column.split("_")
    return head + "".join(part.capitalize() for part in rest)


def _order_key(row: dict[str, Any], group_by: tuple[str, ...]) -> tuple[Any, ...]:
    """Stable total order: bucket start, then the declared group-by columns."""
    return (
        row["bucket_start"],
        tuple((row[column] is not None, row[column] or "") for column in group_by),
    )


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
