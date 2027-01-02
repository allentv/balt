"""Square source connector: window-bounded streams over the Square Connect API.

Endpoints (all under the configured base URL):

- ``GET /v2/payments`` — windowed with ``begin_time``/``end_time`` and sorted
  ``sort_field=CREATED_AT``/``sort_order=ASC`` (``limit`` max 100), walked
  once per location because the endpoint defaults to the main location only;
- ``POST /v2/orders/search`` — ``query.filter.date_time_filter.created_at``
  pre-filter with the paired ``CREATED_AT``/``ASC`` sort (``limit`` max
  1000), ``location_ids`` chunked to at most 10 per request;
- ``POST /v2/customers/search`` — ``query.filter.created_at`` pre-filter
  (``limit`` max 100);
- ``POST /v2/catalog/search`` — exclusive ``begin_time`` set one millisecond
  before the window start: a provable superset of the ``created_at`` window
  (``limit`` max 1000), filtered fully client-side;
- ``GET /v2/locations`` — location discovery when no override is configured.

Authentication: ``Authorization: Bearer <access token>`` — a personal access
token or a pre-obtained OAuth access token, with no token exchange, refresh,
or wall-clock expiry check — plus a pinned ``Square-Version`` header so
response shapes cannot silently change under the fixed schemas.
Configuration resolves constructor-first over the ``BALT_SQUARE_*``
environment variables; nothing is hardcoded.

HTTP uses only the standard library behind an injectable ``transport=`` seam
(core stays pyarrow + pydantic-settings). Server-side time filters only
narrow traffic: every record is re-checked against the exact half-open
``[start, end)`` window on ``created_at`` client-side, the whole window is
materialized before the first batch, rows are sorted by ``(created_at, id)``
and emitted as deterministic 10,000-row batches, so reruns of an unchanged
account are byte-identical. Failures raise actionable errors without any
in-process retry — the orchestrator re-runs the same window.
"""

import json
import logging
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

import pyarrow as pa
from pydantic import Field, ValidationError, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from balt.connectors.square.schemas import (
    CATALOG_SPEC,
    CUSTOMERS_SPEC,
    ORDERS_SPEC,
    PAYMENTS_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["SquareConnector", "SquareSettings", "Transport", "TransportResponse"]

_ENV_PREFIX = "BALT_SQUARE_"
_TOKEN_ENV = _ENV_PREFIX + "ACCESS_TOKEN"
_BASE_URL_ENV = _ENV_PREFIX + "BASE_URL"
_LOCATION_IDS_ENV = _ENV_PREFIX + "LOCATION_IDS"
_API_VERSION_ENV = _ENV_PREFIX + "API_VERSION"
_DEFAULT_BASE_URL = "https://connect.squareup.com"
_DEFAULT_API_VERSION = "2026-12-16"
_PAYMENTS_PATH = "/v2/payments"
_ORDERS_PATH = "/v2/orders/search"
_CUSTOMERS_PATH = "/v2/customers/search"
_CATALOG_PATH = "/v2/catalog/search"
_LOCATIONS_PATH = "/v2/locations"
_PAYMENTS_LIMIT = 100  # documented default and maximum
_ORDERS_LIMIT = 1_000  # documented default 500, maximum 1_000
_CUSTOMERS_LIMIT = 100  # documented default and maximum (advisory)
_CATALOG_LIMIT = 1_000  # documented maximum (larger values are ignored)
_LOCATIONS_CHUNK = 10  # SearchOrders' documented location_ids cap
_BATCH_ROWS = 10_000


class SquareSettings(BaseSettings):
    """Environment configuration for the Square connector, loadable via ``SquareSettings()``.

    Every field description names its ``BALT_SQUARE_*`` environment variable so
    the class surfaces the exact variable in IDEs; explicit ``SquareConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    access_token: str = Field(
        description=(
            "Square access token sent as `Authorization: Bearer <token>` — a personal "
            f"access token or a pre-obtained OAuth token (environment variable: {_TOKEN_ENV})."
        )
    )
    base_url: str = Field(
        default=_DEFAULT_BASE_URL,
        description=(
            "Square Connect API base URL, production https://connect.squareup.com or "
            f"sandbox https://connect.squareupsandbox.com (environment variable: {_BASE_URL_ENV})."
        ),
    )
    location_ids: Annotated[tuple[str, ...] | None, NoDecode] = Field(
        default=None,
        description=(
            "Comma-separated location IDs overriding per-location discovery; unset to "
            f"discover locations from GET /v2/locations (environment variable: {_LOCATION_IDS_ENV})."
        ),
    )
    api_version: str = Field(
        default=_DEFAULT_API_VERSION,
        description=(
            "Square API version pinned in the Square-Version request header "
            f"(environment variable: {_API_VERSION_ENV})."
        ),
    )

    @field_validator("location_ids", mode="before")
    @classmethod
    def _split_location_ids(cls, value: Any) -> Any:
        """Accept the documented comma-separated form; empty means not configured."""
        if value is None:
            return None
        parts = [part.strip() for part in value.split(",")] if isinstance(value, str) else list(value)
        return [part for part in parts if part] or None


_ENV_VARS = {
    "access_token": _TOKEN_ENV,
    "base_url": _BASE_URL_ENV,
    "location_ids": _LOCATION_IDS_ENV,
    "api_version": _API_VERSION_ENV,
}


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers, body) -> response``, where
#: ``body`` is the JSON request body of a POST and ``None`` for a GET.
Transport = Callable[[str, Mapping[str, str], bytes | None], TransportResponse]

_BY_NAME: dict[str, StreamSpec] = {
    spec.name: spec for spec in (PAYMENTS_SPEC, ORDERS_SPEC, CUSTOMERS_SPEC, CATALOG_SPEC)
}

#: Declared column -> source path within one record of the stream (nested
#: keys are flattened, e.g. ``("amount_money", "amount")`` -> ``amount``).
_SOURCE_PATHS: dict[str, tuple[tuple[str, tuple[str, ...]], ...]] = {
    PAYMENTS_SPEC.name: (
        ("id", ("id",)),
        ("created_at", ("created_at",)),
        ("updated_at", ("updated_at",)),
        ("app_id", ("app_id",)),
        ("location_id", ("location_id",)),
        ("status", ("status",)),
        ("amount", ("amount_money", "amount")),
        ("currency", ("amount_money", "currency")),
    ),
    ORDERS_SPEC.name: (
        ("id", ("id",)),
        ("created_at", ("created_at",)),
        ("updated_at", ("updated_at",)),
        ("location_id", ("location_id",)),
        ("state", ("state",)),
    ),
    CUSTOMERS_SPEC.name: (
        ("id", ("id",)),
        ("created_at", ("created_at",)),
        ("updated_at", ("updated_at",)),
    ),
    CATALOG_SPEC.name: (
        ("id", ("id",)),
        ("type", ("type",)),
        ("created_at", ("created_at",)),
        ("updated_at", ("updated_at",)),
    ),
}
_TIMESTAMP_COLUMNS = frozenset({"created_at", "updated_at"})
_INT_COLUMNS = frozenset({"amount"})
#: Top-level array key of each stream's response payload.
_RESPONSE_KEYS = {
    PAYMENTS_SPEC.name: "payments",
    ORDERS_SPEC.name: "orders",
    CUSTOMERS_SPEC.name: "customers",
    CATALOG_SPEC.name: "objects",
}


class SquareConnector:
    """Extract the fixed-schema ``payments``/``orders``/``customers``/``catalog`` streams.

    Configuration resolves constructor-first (``access_token``, ``base_url``,
    ``location_ids``, ``api_version``) with a fallback to the
    ``BALT_SQUARE_*`` environment variables; missing values raise naming the
    variable. ``transport=`` swaps the default stdlib HTTP implementation for
    a canned-response fake in tests.
    """

    name = "square"

    def __init__(
        self,
        access_token: str | None = None,
        base_url: str | None = None,
        location_ids: Sequence[str] | str | None = None,
        api_version: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._access_token = access_token
        self._base_url = base_url
        self._location_ids = location_ids
        self._api_version = api_version
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (PAYMENTS_SPEC, ORDERS_SPEC, CUSTOMERS_SPEC, CATALOG_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        base_url, token, location_ids, api_version = self._config()
        headers = {
            "Authorization": f"Bearer {token}",
            "Square-Version": api_version,
            "Accept": "application/json",
        }
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        return self._extract(spec, base_url, headers, location_ids, start, end)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str, tuple[str, ...] | None, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides: dict[str, Any] = {
            name: value
            for name, value in (
                ("access_token", self._access_token),
                ("base_url", self._base_url),
                ("location_ids", self._location_ids),
                ("api_version", self._api_version),
            )
            if value is not None
        }
        try:
            settings = SquareSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        if not settings.access_token:
            raise ValueError(
                f"no Square access token: pass access_token=... to the constructor or set {_TOKEN_ENV}"
            )
        return (
            _normalize_base_url(settings.base_url),
            settings.access_token,
            settings.location_ids,
            settings.api_version,
        )

    def _extract(
        self,
        spec: StreamSpec,
        base_url: str,
        headers: Mapping[str, str],
        location_ids: tuple[str, ...] | None,
        start: datetime,
        end: datetime,
    ) -> Iterator[pa.RecordBatch]:
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        rows: list[dict[str, Any]] = []
        if spec.name == PAYMENTS_SPEC.name:
            for location_id in self._locations(base_url, headers, location_ids):
                rows.extend(self._walk_payments(base_url, headers, location_id, start, end))
        elif spec.name == ORDERS_SPEC.name:
            locations = self._locations(base_url, headers, location_ids)
            for offset in range(0, len(locations), _LOCATIONS_CHUNK):
                rows.extend(
                    self._walk_orders(
                        base_url, headers, locations[offset : offset + _LOCATIONS_CHUNK], start, end
                    )
                )
        elif spec.name == CUSTOMERS_SPEC.name:
            rows.extend(self._walk_customers(base_url, headers, start, end))
        else:
            rows.extend(self._walk_catalog(base_url, headers, start, end))
        # Page order is not contractual: sort so unchanged-account reruns are identical.
        rows.sort(key=lambda row: (row["created_at"], row["id"]))
        yield from _batches(rows, spec)

    def _locations(
        self, base_url: str, headers: Mapping[str, str], override: tuple[str, ...] | None
    ) -> tuple[str, ...]:
        """Resolve the location list: the configured override, else GET /v2/locations."""
        if override is not None:
            return override
        endpoint = base_url + _LOCATIONS_PATH
        payload = self._request(endpoint, headers, None, key="locations")
        ids = tuple(
            location["id"]
            for location in payload["locations"]
            if isinstance(location.get("id"), str) and location["id"]
        )
        if not ids:
            raise ValueError(
                f"Square locations list from {endpoint} has no usable location id; "
                f"set {_LOCATION_IDS_ENV} to the locations to extract"
            )
        return ids

    def _walk_payments(
        self, base_url: str, headers: Mapping[str, str], location_id: str,
        start: datetime, end: datetime,
    ) -> list[dict[str, Any]]:
        params = {
            "begin_time": _iso(start),
            "end_time": _iso(end),
            "sort_field": "CREATED_AT",
            "sort_order": "ASC",
            "limit": str(_PAYMENTS_LIMIT),
            "location_id": location_id,
        }
        rows: list[dict[str, Any]] = []
        cursor: str | None = None
        while True:
            query = dict(params)
            if cursor is not None:
                query["cursor"] = cursor
            url = f"{base_url}{_PAYMENTS_PATH}?{urllib.parse.urlencode(query)}"
            payload = self._request(url, headers, None, key="payments")
            rows.extend(_page_rows(PAYMENTS_SPEC, payload["payments"], start, end))
            cursor = payload.get("cursor")
            if not cursor:
                break
        return rows

    def _walk_orders(
        self, base_url: str, headers: Mapping[str, str], locations: Sequence[str],
        start: datetime, end: datetime,
    ) -> list[dict[str, Any]]:
        body: dict[str, Any] = {
            "location_ids": list(locations),
            "query": {
                "filter": {
                    "date_time_filter": {
                        "created_at": {"start_at": _iso(start), "end_at": _iso(end)},
                    }
                },
                "sort": {"field": "CREATED_AT", "order": "ASC"},
            },
            "limit": _ORDERS_LIMIT,
        }
        return self._walk_post(base_url, headers, _ORDERS_PATH, ORDERS_SPEC, body, start, end)

    def _walk_customers(
        self, base_url: str, headers: Mapping[str, str], start: datetime, end: datetime
    ) -> list[dict[str, Any]]:
        body: dict[str, Any] = {
            "query": {"filter": {"created_at": {"start_at": _iso(start), "end_at": _iso(end)}}},
            "limit": _CUSTOMERS_LIMIT,
        }
        return self._walk_post(base_url, headers, _CUSTOMERS_PATH, CUSTOMERS_SPEC, body, start, end)

    def _walk_catalog(
        self, base_url: str, headers: Mapping[str, str], start: datetime, end: datetime
    ) -> list[dict[str, Any]]:
        # begin_time is exclusive over modified time: an object created at or
        # after `start` has updated_at >= created_at >= start > begin_time, so
        # one millisecond back is a provable superset of the created_at window.
        body: dict[str, Any] = {
            "begin_time": _iso(start - timedelta(milliseconds=1)),
            "limit": _CATALOG_LIMIT,
        }
        return self._walk_post(base_url, headers, _CATALOG_PATH, CATALOG_SPEC, body, start, end)

    def _walk_post(
        self,
        base_url: str,
        headers: Mapping[str, str],
        path: str,
        spec: StreamSpec,
        body: dict[str, Any],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """POST walk: resend the original body with only the cursor added, until no cursor."""
        endpoint = base_url + path
        post_headers = dict(headers)
        post_headers["Content-Type"] = "application/json"
        key = _RESPONSE_KEYS[spec.name]
        rows: list[dict[str, Any]] = []
        cursor: str | None = None
        while True:
            request_body = dict(body)
            if cursor is not None:
                request_body["cursor"] = cursor
            payload = self._request(
                endpoint, post_headers, json.dumps(request_body).encode("utf-8"), key=key
            )
            rows.extend(_page_rows(spec, payload[key], start, end))
            cursor = payload.get("cursor")
            if not cursor:
                break
        return rows

    def _request(
        self, url: str, headers: Mapping[str, str], body: bytes | None, *, key: str
    ) -> dict[str, Any]:
        """Perform one HTTP call and decode a 2xx payload carrying the ``key`` array."""
        try:
            response = self._transport(url, headers, body)
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Square request to {url} failed: {exc}") from exc
        if not 200 <= response.status < 300:
            raise _status_error(response.status, url, response.body)
        try:
            payload = json.loads(response.body)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Square returned malformed JSON from {url}: {exc}") from exc
        records = payload.get(key) if isinstance(payload, dict) else None
        if not isinstance(records, list) or not all(isinstance(record, dict) for record in records):
            raise ValueError(
                f"Square response from {url} is not the expected JSON object with a {key!r} "
                f"list; body: {_snippet(response.body)}"
            )
        return payload


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_SQUARE_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Square configuration: {exc}")
    if len(variables) == 1:
        missing_field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {missing_field}=... to the constructor or "
    else:
        override = "pass access_token=/base_url=/location_ids=/api_version= to the constructor or "
    return ValueError(f"no Square configuration: {override}set {', '.join(variables)}")


def _normalize_base_url(value: str) -> str:
    """Require an absolute http(s) URL; strip trailing slashes and a trailing ``/v2``."""
    url = value.strip().rstrip("/")
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"{_BASE_URL_ENV} must be an absolute http(s) URL, got {value!r}")
    if url.endswith("/v2"):
        url = url[: -len("/v2")].rstrip("/")
    return url


def _iso(value: datetime) -> str:
    """Format an instant as RFC 3339 in UTC (``Z``-style offsets written as ``+00:00``)."""
    return value.astimezone(UTC).isoformat()


def _status_error(status: int, endpoint: str, body: str) -> Exception:
    """Translate a non-2xx response into an actionable error; never retried in-process."""
    category, code, detail = _error_fields(body)
    if status in (401, 403):
        return PermissionError(
            f"Square authentication failed: HTTP {status} from {endpoint}; "
            f"category {category or 'AUTHENTICATION'}, code {code or 'UNAUTHORIZED'}"
            + (f"; {detail}" if detail else "")
            + f"; check {_TOKEN_ENV} (a revoked token, a sandbox token sent to production, "
            "or a deleted application)"
        )
    if status == 429:
        return RuntimeError(
            f"Square rate limit exceeded: HTTP {status} from {endpoint}; "
            f"category {category or 'RATE_LIMIT_ERROR'}, code {code or 'RATE_LIMITED'}; "
            f"{detail or _snippet(body)}"
        )
    if detail:
        return RuntimeError(f"Square request failed: HTTP {status} from {endpoint}; {detail}")
    return RuntimeError(f"Square request failed: HTTP {status} from {endpoint}; {_snippet(body)}")


def _error_fields(body: str) -> tuple[Any, Any, Any]:
    """The first ``errors[]`` entry's ``category``/``code``/``detail`` (``None`` if absent)."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        return None, None, None
    if not isinstance(payload, dict):
        return None, None, None
    errors = payload.get("errors")
    if not isinstance(errors, list) or not errors or not isinstance(errors[0], dict):
        return None, None, None
    first = errors[0]
    return first.get("category"), first.get("code"), first.get("detail")


def _snippet(body: str) -> str:
    """A single-line body excerpt for error messages."""
    text = " ".join(body.split())
    return text[:200] if text else "(empty body)"


def _page_rows(
    spec: StreamSpec, records: list[dict[str, Any]], start: datetime, end: datetime
) -> list[dict[str, Any]]:
    """Check one page for declared-column presence, then project it onto declared rows."""
    paths = _SOURCE_PATHS[spec.name]
    for column, path in paths:
        if records and not any(_dig(record, path)[1] for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared column {column!r} is missing from every record "
                f"of the Square response (dropped or renamed?)"
            )
    rows: list[dict[str, Any]] = []
    for record in records:
        row: dict[str, Any] = {}
        for column, path in paths:
            value, present = _dig(record, path)
            if not present or value is None:
                row[column] = None
            elif column in _TIMESTAMP_COLUMNS:
                row[column] = _parse_timestamp(value, spec.name, column)
            elif column in _INT_COLUMNS:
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
        created = row["created_at"]
        if created is None or not (start <= created < end):
            continue  # null window time excludes the record; membership is ours, not the server's
        row["event_date"] = created.date()
        rows.append(row)
    return rows


def _dig(record: Mapping[str, Any], path: tuple[str, ...]) -> tuple[Any, bool]:
    """Walk a nested path; return ``(value, present)`` — absent keys are not nulls."""
    node: Any = record
    for key in path:
        if not isinstance(node, Mapping) or key not in node:
            return None, False
        node = node[key]
    return node, True


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected an RFC 3339 timestamp, "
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
            f"stream {stream!r}: field {column!r} has an unparseable timestamp {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        raise ValueError(
            f"stream {stream!r}: field {column!r} has a naive timestamp {value!r}; "
            "RFC 3339 requires a UTC offset"
        )
    return parsed.astimezone(UTC)


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _stdlib_transport(
    url: str, headers: Mapping[str, str], body: bytes | None
) -> TransportResponse:
    """Default transport: one stdlib HTTP call returning status, body, and headers."""
    request = urllib.request.Request(
        url, data=body, headers=dict(headers), method="POST" if body is not None else "GET"
    )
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
