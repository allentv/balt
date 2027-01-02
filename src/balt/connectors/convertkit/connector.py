"""ConvertKit (Kit) source connector: window-bounded streams over the Kit API v4.

Extracts two fixed streams from ``https://api.kit.com/v4``:

- ``subscribers`` — ``GET /v4/subscribers`` with ``status=all``,
  ``sort_field=created_at&sort_order=asc``, ``per_page=500`` and day-padded
  ``created_after``/``created_before`` derived from the ``ExtractWindow``
  (one day of padding on each side so the API's date-granularity, inclusive
  or exclusive, cannot narrow the window); the exact boundary is enforced
  client-side against the half-open interval ``[start, end)`` on
  ``created_at``.
- ``campaigns`` — ``GET /v4/broadcasts`` (Kit's name for email campaigns)
  with ``per_page=500``; the endpoint's only date filters (``sent_after``/
  ``sent_before``) act on *send* time, so the connector pages everything and
  filters client-side on ``created_at``.

Authentication: the API key goes in the ``X-Kit-Api-Key`` header (never in a
URL, never as ``Authorization: Bearer`` — v4 reads that as an OAuth token).
The key comes from the constructor ``api_key`` argument or the
``BALT_CONVERTKIT_API_KEY`` environment variable (loaded through the
``ConvertKitSettings`` pydantic-settings class, whose field description names
the variable); a missing value raises an error naming
``BALT_CONVERTKIT_API_KEY``.

Pagination follows ``pagination.has_next_page``/``end_cursor`` (the next
page's ``after`` parameter) until exhausted. Projection is spec-driven:
undeclared response fields are dropped, a declared field absent from every
record of a successful response raises before any batch is emitted, and
record-level nulls are NULL, not drift. Pages are collected, re-checked
against ``[start, end)``, ordered by ``(created_at, id)`` ascending, then
batched at 10,000 rows so repeated extraction of an unchanged window is
deterministic. HTTP comes from the standard library behind an injectable
``transport=`` seam, so core stays pyarrow-only and tests never touch the
network; non-2xx responses raise ``ConvertKitAPIError`` with status,
endpoint, and a body snippet, malformed payloads raise ``ValueError``, and
transport-level failures become a chained ``ConnectionError``.
"""

import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.convertkit.schemas import CAMPAIGNS_SPEC, SUBSCRIBERS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "ConvertKitAPIError",
    "ConvertKitConnector",
    "ConvertKitSettings",
    "Transport",
    "TransportResponse",
]

_BASE_URL = "https://api.kit.com/v4"
_API_KEY_ENV = "BALT_CONVERTKIT_API_KEY"
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
# Both v4 list endpoints default to 500 per page (max 1000).
_PER_PAGE = "500"


class ConvertKitSettings(BaseSettings):
    """Environment configuration for the ConvertKit connector.

    Every field description names its ``BALT_CONVERTKIT_*`` environment
    variable so the class surfaces the exact variable in IDEs; an explicit
    ``ConvertKitConnector`` constructor argument takes precedence over the
    environment value.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_CONVERTKIT_")

    api_key: str = Field(
        description=(
            "Kit API v4 key, sent in the X-Kit-Api-Key header "
            "(environment variable: BALT_CONVERTKIT_API_KEY)."
        )
    )


_ENV_VARS = {
    "api_key": _API_KEY_ENV,
}


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]

_MISSING = object()

_BY_NAME: dict[str, StreamSpec] = {
    SUBSCRIBERS_SPEC.name: SUBSCRIBERS_SPEC,
    CAMPAIGNS_SPEC.name: CAMPAIGNS_SPEC,
}


class ConvertKitAPIError(RuntimeError):
    """A non-2xx Kit API response, carrying status, endpoint, and body snippet."""


class ConvertKitConnector:
    """Extract window-bounded streams from the Kit (ConvertKit) API v4.

    Two fixed streams (``subscribers`` and ``campaigns``) are declared up
    front from their ``StreamSpec`` constants. Configuration is the ``api_key``
    constructor argument falling back to ``BALT_CONVERTKIT_API_KEY``;
    ``transport`` swaps the stdlib HTTP call for a test double.
    """

    name = "convertkit"

    def __init__(
        self,
        api_key: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_key = api_key
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (SUBSCRIBERS_SPEC, CAMPAIGNS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        api_key = self._config()
        headers = {"X-Kit-Api-Key": api_key, "Accept": "application/json"}
        return self._extract(spec, headers, window)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> str:
        # Explicit constructor argument wins over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides: dict[str, str] = {}
        if self._api_key is not None:
            overrides["api_key"] = self._api_key
        try:
            settings = ConvertKitSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.api_key

    def _extract(
        self,
        spec: StreamSpec,
        headers: dict[str, str],
        window: ExtractWindow,
    ) -> Iterator[pa.RecordBatch]:
        endpoint = f"{_BASE_URL}{_path(spec.name)}"
        params = _params(spec.name, window)
        # Phase 1: fetch every page, keep only in-window records. Campaigns
        # deliberately send no date filters (see module docstring).
        records: list[dict[str, Any]] = []
        cursor: str | None = None
        while True:
            payload = self._fetch(spec, endpoint, headers, params, cursor)
            records.extend(payload[_RECORD_KEYS[spec.name]])
            pagination = payload.get("pagination")
            if not isinstance(pagination, dict) or not pagination.get("has_next_page"):
                break
            next_cursor = pagination.get("end_cursor")
            if not isinstance(next_cursor, str) or not next_cursor:
                break  # has_next_page without a usable cursor: no further page to ask for
            cursor = next_cursor
        # Phase 2: validate every declared column is present across the
        # response's records, then project and apply the exact window filter.
        # Nothing is emitted before validation, so failed extracts emit nothing.
        rows = _window_rows(spec, records, window)
        # Phase 3: the API's page order is not contractual: order and batch so
        # reruns of an unchanged window are identical.
        rows.sort(key=lambda row: (row["created_at"], row["id"]))
        for offset in range(0, len(rows), _BATCH_ROWS):
            yield pa.RecordBatch.from_pylist(
                rows[offset : offset + _BATCH_ROWS], schema=spec.schema
            )

    def _fetch(
        self,
        spec: StreamSpec,
        endpoint: str,
        headers: dict[str, str],
        params: dict[str, str],
        cursor: str | None,
    ) -> dict[str, Any]:
        """Return one decoded page; raise on transport, HTTP, or payload failure."""
        query = dict(params)
        if cursor is not None:
            query["after"] = cursor
        url = f"{endpoint}?{urllib.parse.urlencode(query)}"
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"convertkit connection failed: {endpoint}: {exc}") from exc
        if not 200 <= response.status < 300:
            raise ConvertKitAPIError(
                f"ConvertKit API request failed: HTTP {response.status} from {endpoint}; "
                f"body: {_body_snippet(response.body)}"
            )
        try:
            payload = json.loads(response.body)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"ConvertKit returned malformed JSON from {endpoint}: {exc}"
            ) from exc
        record_key = _RECORD_KEYS[spec.name]
        if (
            not isinstance(payload, dict)
            or not isinstance(payload.get(record_key), list)
            or not all(isinstance(record, dict) for record in payload[record_key])
        ):
            raise ValueError(
                f"ConvertKit response from {endpoint} is not the expected JSON object "
                f"with a {record_key!r} list"
            )
        return payload


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_CONVERTKIT_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid ConvertKit configuration: {exc}")
    override = "pass api_key=... to the constructor or "
    return ValueError(f"no ConvertKit configuration: {override}set {', '.join(variables)}")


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


def _body_snippet(body: str) -> str:
    """A whitespace-collapsed snippet of the response body for error messages."""
    return " ".join(body.split())[:200]


def _path(stream: str) -> str:
    # Kit v4 renamed campaigns to broadcasts; both endpoints are plain lists.
    return "/subscribers" if stream == "subscribers" else "/broadcasts"


_RECORD_KEYS = {"subscribers": "subscribers", "campaigns": "broadcasts"}


def _params(stream: str, window: ExtractWindow) -> dict[str, str]:
    """Query parameters derived solely from the window (never wall-clock time)."""
    if stream == "campaigns":
        # sent_after/sent_before act on send time, not creation time: no
        # server-side date filter; the window is applied client-side.
        return {"per_page": _PER_PAGE}
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    # Day granularity with one day of padding on each side: whichever way the
    # API interprets created_after/created_before, the full window is covered
    # and the client-side [start, end) check trims the padding.
    return {
        "status": "all",
        "sort_field": "created_at",
        "sort_order": "asc",
        "per_page": _PER_PAGE,
        "created_after": (start.date() - timedelta(days=1)).isoformat(),
        "created_before": (end.date() + timedelta(days=1)).isoformat(),
    }


def _window_rows(
    spec: StreamSpec, records: list[dict[str, Any]], window: ExtractWindow
) -> list[dict[str, Any]]:
    """Validate declared columns, then project records to in-window declared rows."""
    columns = [name for name in spec.schema.names if name != "event_date"]
    if records:
        for column in columns:
            if all(column not in record for record in records):
                raise ValueError(
                    f"stream {spec.name!r}: declared field {column!r} is missing from the "
                    f"Kit response (dropped or renamed?)"
                )
    rows: list[dict[str, Any]] = []
    for record in records:
        row: dict[str, Any] = {}
        for column in columns:
            value = record.get(column, _MISSING)
            if value is _MISSING or value is None:
                row[column] = None
            elif isinstance(spec.schema.field(column).type, pa.TimestampType):
                row[column] = _parse_timestamp(value, spec.name, column)
            elif spec.schema.field(column).type == pa.int64():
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
        created_at = row["created_at"]
        if created_at is None or not (window.start <= created_at < window.end):
            continue
        row["event_date"] = created_at.date()
        rows.append(row)
    return rows


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected an ISO 8601 timestamp, "
            f"got {type(value).__name__}"
        )
    text = value.strip()
    if text[-1:] in ("Z", "z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} has an unparseable timestamp {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)
