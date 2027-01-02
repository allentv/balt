"""Cursor source connector: window-bounded streams over the Team Admin API.

Endpoints: ``POST https://api.cursor.com/teams/daily-usage-data`` (JSON body
with ``startDate``/``endDate`` in epoch milliseconds plus ``page``/
``pageSize``, always sent) and ``GET https://api.cursor.com/teams/audit-logs``
(``startTime``/``endTime`` as ISO-8601 UTC instants plus ``page``/
``pageSize`` query parameters). Both endpoints cap a single request's range
at 30 days, so any window longer than that is split into consecutive
half-open segments of at most 30 days that exactly partition
``[start, end)``, requested in ascending order. Every returned record is
re-checked against the exact half-open bounds of the segment that requested
it, independently of the server's boundary inclusiveness; each segment pages
sequentially (1-indexed ``page``, ``pageSize=1000`` for usage /
``pageSize=500`` for audit logs) until ``hasNextPage`` is false or a page
returns fewer records than requested.

Authentication is HTTP Basic with the Team API key as the username and an
empty password (``Authorization: Basic base64("<api_key>:")``), configured
through ``BALT_CURSOR_API_KEY`` with constructor-first precedence; nothing
is hardcoded.

HTTP uses only the standard library (core stays pyarrow + pydantic-settings)
behind an injectable ``transport=`` seam. Rate limits (HTTP 429) surface the
response's ``Retry-After`` header and are never retried in-process — the
orchestrator re-runs the same window, which stays idempotent.
"""

import base64
import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.cursor.schemas import AUDIT_LOGS_SPEC, DAILY_USAGE_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "CursorAPIError",
    "CursorConnector",
    "CursorSettings",
    "CursorStream",
    "Transport",
]

_BASE_URL = "https://api.cursor.com"  # tenant-independent; tests inject the transport
_ENV_PREFIX = "BALT_CURSOR_"
_API_KEY_ENV = _ENV_PREFIX + "API_KEY"
_AUDIT_PAGE_SIZE = 500  # documented max pageSize for /teams/audit-logs
_USAGE_PAGE_SIZE = 1_000  # documented example pageSize for /teams/daily-usage-data
_MAX_RANGE = timedelta(days=30)  # both endpoints reject a longer request range
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"
#: Declared ``daily_usage`` columns whose source key is camelCase.
_USAGE_SOURCE_NAMES: Mapping[str, str] = {
    "user_id": "userId",
    "is_active": "isActive",
    "total_lines_added": "totalLinesAdded",
    "total_accepts": "totalAccepts",
    "composer_requests": "composerRequests",
    "chat_requests": "chatRequests",
    "agent_requests": "agentRequests",
    "cmdk_usages": "cmdkUsages",
    "subscription_included_reqs": "subscriptionIncludedReqs",
    "api_key_reqs": "apiKeyReqs",
    "usage_based_reqs": "usageBasedReqs",
    "bugbot_usages": "bugbotUsages",
    "most_used_model": "mostUsedModel",
    "apply_most_used_extension": "applyMostUsedExtension",
    "tab_most_used_extension": "tabMostUsedExtension",
    "client_version": "clientVersion",
}

#: One HTTP round-trip: ``(method, url, headers, body) -> response bytes``.
#: Non-2xx responses raise ``urllib.error.HTTPError``; connection-level
#: failures raise ``urllib.error.URLError`` — the connector translates both.
Transport = Callable[[str, str, Mapping[str, str], bytes | None], bytes]


class CursorSettings(BaseSettings):
    """Environment configuration for the Cursor connector.

    ``CursorSettings()`` reads the ``BALT_CURSOR_*`` variables with no other
    arguments; the connector composes explicit constructor arguments on top
    (init values win over the environment). The field description names its
    exact environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    api_key: str = Field(
        min_length=1,
        description=(
            "Cursor Team API key sent as the HTTP Basic username on every data "
            f"request; environment variable {_API_KEY_ENV}."
        ),
    )


class CursorAPIError(Exception):
    """A failed Cursor response; carries status, endpoint, and body snippet."""


@dataclass(frozen=True, slots=True)
class CursorStream:
    """Binds a declared stream spec to one Team Admin API endpoint.

    ``records_key`` is the response's record-list member, ``time_field`` the
    immutable window field, ``id_field`` the deterministic tiebreaker.
    ``source_names`` maps declared columns whose source key differs (the
    usage endpoint spells fields in camelCase); unmapped columns share their
    name with the source (the audit endpoint uses snake_case).
    """

    spec: StreamSpec
    path: str
    method: str
    records_key: str
    time_field: str
    id_field: str
    page_size: int
    source_names: Mapping[str, str]


_STREAMS: tuple[CursorStream, ...] = (
    CursorStream(
        spec=DAILY_USAGE_SPEC,
        path="/teams/daily-usage-data",
        method="POST",
        records_key="data",
        time_field="date",
        id_field="user_id",
        page_size=_USAGE_PAGE_SIZE,
        source_names=_USAGE_SOURCE_NAMES,
    ),
    CursorStream(
        spec=AUDIT_LOGS_SPEC,
        path="/teams/audit-logs",
        method="GET",
        records_key="events",
        time_field="timestamp",
        id_field="event_id",
        page_size=_AUDIT_PAGE_SIZE,
        source_names={},  # audit fields are snake_case, identical to the columns
    ),
)


class CursorConnector:
    """Extract the fixed-schema ``daily_usage`` and ``audit_logs`` streams.

    Configuration resolves constructor-first (``api_key``) with a fallback to
    ``BALT_CURSOR_API_KEY``; missing values raise naming the variable.
    ``transport=`` swaps the default stdlib HTTP implementation for a
    canned-response fake in tests.
    """

    name = "cursor"

    def __init__(
        self,
        api_key: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_key = api_key
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in _STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        api_key = self._config()
        credentials = base64.b64encode(f"{api_key}:".encode()).decode()
        headers = {
            "Accept": "application/json",
            "Authorization": f"Basic {credentials}",
        }
        if definition.method == "POST":
            headers["Content-Type"] = "application/json"
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        rows: list[dict[str, Any]] = []
        for seg_start, seg_end in _segments(start, end):
            rows.extend(self._fetch_segment(definition, headers, seg_start, seg_end))
        rows.sort(key=lambda row: (row[definition.time_field], row[definition.id_field]))
        return _batches(rows, definition.spec)

    def _resolve(self, stream: str) -> CursorStream:
        for definition in _STREAMS:
            if definition.spec.name == stream:
                return definition
        raise KeyError(
            f"unknown stream {stream!r}; configured streams: "
            f"{sorted(definition.spec.name for definition in _STREAMS)}"
        )

    def _config(self) -> str:
        # Explicit constructor argument wins: pydantic-settings ranks init
        # values above the environment; None means "not provided".
        overrides: dict[str, str] = {}
        if self._api_key is not None:
            overrides["api_key"] = self._api_key
        try:
            settings = CursorSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.api_key

    def _fetch_segment(
        self,
        definition: CursorStream,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Page through one ≤30-day segment sequentially, in ascending segment order."""
        rows: list[dict[str, Any]] = []
        page = 1  # both endpoints use 1-indexed pages
        while True:
            url, body = _request(definition, start, end, page)
            raw = _send(self._transport, definition.method, url, headers, body)
            records, page_rows, has_next = _parse_page(definition, raw, url, start, end)
            rows.extend(page_rows)
            if not has_next or len(records) < definition.page_size:
                return rows  # no next page, or a short page ends pagination
            page += 1


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_CURSOR_*`` variables."""
    missing = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        if error["type"] == "missing":
            missing.append(str(loc[-1]))
    if "api_key" in missing:
        return ValueError(
            f"no Cursor API key: pass api_key=... to the constructor or set {_API_KEY_ENV}"
        )
    return ValueError(f"invalid Cursor configuration: {exc}")


def _segments(start: datetime, end: datetime) -> list[tuple[datetime, datetime]]:
    """Split ``[start, end)`` into consecutive half-open ≤30-day segments."""
    segments: list[tuple[datetime, datetime]] = []
    seg_start = start
    while seg_start < end:
        seg_end = min(seg_start + _MAX_RANGE, end)
        segments.append((seg_start, seg_end))
        seg_start = seg_end
    return segments


def _request(definition: CursorStream, start: datetime, end: datetime, page: int) -> tuple[str, bytes | None]:
    """Build one segment request: bounds from the window segment only."""
    if definition.method == "GET":
        query = urllib.parse.urlencode(
            {
                "startTime": _fmt_bound(start),
                "endTime": _fmt_bound(end),
                "page": str(page),
                "pageSize": str(definition.page_size),
            }
        )
        return f"{_BASE_URL}{definition.path}?{query}", None
    body = json.dumps(
        {
            "startDate": _epoch_ms(start),
            "endDate": _epoch_ms(end),
            "page": page,
            "pageSize": definition.page_size,
        }
    ).encode()
    return f"{_BASE_URL}{definition.path}", body


def _fmt_bound(value: datetime) -> str:
    """ISO-8601 UTC instant with a ``Z`` suffix (server pre-filter bound only)."""
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _epoch_ms(value: datetime) -> int:
    return int(value.timestamp() * 1000)


def _send(
    transport: Transport,
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
) -> bytes:
    """One transport call with Cursor-aware error translation."""
    try:
        return transport(method, url, headers, body)
    except urllib.error.HTTPError as exc:
        raise _api_error(exc, url, _error_body(exc)) from exc
    except urllib.error.URLError as exc:
        raise ConnectionError(f"Cursor request to {url} could not be reached: {exc.reason}") from exc


def _parse_page(
    definition: CursorStream,
    body: bytes,
    url: str,
    start: datetime,
    end: datetime,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool]:
    """Decode one page: return ``(records, projected rows inside [start, end)), has_next)``."""
    payload = _decode_payload(body, url)
    records = _records_of(definition, payload, url)
    _require_declared_fields(definition, records, url)
    rows: list[dict[str, Any]] = []
    for record in records:
        when = _parse_time(definition, record)
        if when is None or not (start <= when < end):
            continue  # exact half-open filtering, independent of API inclusiveness
        rows.append(_project(definition, record, when))
    return records, rows, _has_next_of(payload, url)


def _decode_payload(body: bytes, url: str) -> dict[str, Any]:
    """Decode one response body as the documented JSON object shape, failing naming endpoint."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Cursor API response for {url} is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValueError(
            f"Cursor API response for {url} is not a JSON object "
            f"(got {type(payload).__name__})"
        )
    return cast(dict[str, Any], payload)


def _records_of(definition: CursorStream, payload: Mapping[str, Any], url: str) -> list[dict[str, Any]]:
    data = payload.get(definition.records_key)
    if not isinstance(data, list):
        raise ValueError(
            f"Cursor API response for {url} does not carry a {definition.records_key!r} "
            f"JSON array (got {type(data).__name__})"
        )
    records: list[dict[str, Any]] = []
    for item in data:
        if not isinstance(item, dict):
            raise ValueError(
                f"Cursor API response for {url} contains a non-object record entry in "
                f"{definition.records_key!r} ({type(item).__name__})"
            )
        records.append(cast(dict[str, Any], item))
    return records


def _has_next_of(payload: Mapping[str, Any], url: str) -> bool:
    """Read the documented ``pagination.hasNextPage`` flag; malformed shapes raise."""
    pagination = payload.get("pagination")
    if not isinstance(pagination, dict):
        raise ValueError(
            f"Cursor API response for {url} does not carry a 'pagination' object "
            f"(got {type(pagination).__name__})"
        )
    has_next = cast(Mapping[str, Any], pagination).get("hasNextPage")
    if not isinstance(has_next, bool):
        raise ValueError(
            f"Cursor API response for {url} has a non-boolean pagination.hasNextPage "
            f"(got {type(has_next).__name__})"
        )
    return has_next


def _require_declared_fields(
    definition: CursorStream, records: list[dict[str, Any]], url: str
) -> None:
    """Raise before any batch if a declared field is absent from every record of a page.

    ``event_date`` is derived locally, so it is never expected from the source.
    """
    if not records:
        return
    for field in definition.spec.schema:
        if field.name == _EVENT_DATE:
            continue
        source = _source_key(definition, field.name)
        if not any(source in record for record in records):
            raise ValueError(
                f"stream {definition.spec.name!r}: declared field {field.name!r} missing from "
                f"Cursor response for {url}"
            )


def _parse_time(definition: CursorStream, record: Mapping[str, Any]) -> datetime | None:
    """Parse the stream's window time field; null/absent/unparsable excludes the record."""
    value = record.get(definition.time_field)
    if value is None:
        return None  # SQL NULL semantics: never invent a window time
    if definition.time_field == "date":  # daily_usage: epoch milliseconds
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        return datetime.fromtimestamp(value / 1000, tz=UTC)
    if isinstance(value, str):  # audit_logs: ISO-8601 with Z
        try:
            parsed = datetime.fromisoformat(
                value[:-1] + "+00:00" if value.endswith("Z") else value
            )
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)
    return None


def _project(definition: CursorStream, record: Mapping[str, Any], when: datetime) -> dict[str, Any]:
    """Project one record onto exactly the declared columns (undeclared fields dropped)."""
    spec = definition.spec
    row: dict[str, Any] = {}
    for field in spec.schema:
        if field.name == _EVENT_DATE:
            row[field.name] = when.date()  # derived UTC partition column
        elif field.name == definition.time_field:
            row[field.name] = when
        elif field.name == "event_data":
            row[field.name] = _canonical_json(record.get(_source_key(definition, field.name)), spec.name)
        else:
            # JSON-absent ≡ SQL NULL (the page-level presence check above already
            # rejected columns missing from *every* record).
            row[field.name] = _coerce(
                field, record.get(_source_key(definition, field.name)), spec.name
            )
    return row


def _source_key(definition: CursorStream, column: str) -> str:
    """Map a declared column to the source's field name (camelCase usage rows)."""
    return definition.source_names.get(column, column)


def _canonical_json(value: Any, stream: str) -> str | None:
    """Serialize the ``event_data`` object to canonical JSON (sort_keys, compact)."""
    if value is None:
        return None
    if isinstance(value, str):
        return value  # already JSON text
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True, separators=(",", ":"))
    raise ValueError(
        f"stream {stream!r}: field 'event_data' must be a JSON object, "
        f"got {type(value).__name__}"
    )


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if value is None:
        return None
    field_type = field.type
    if pa.types.is_timestamp(field_type):
        if isinstance(value, str):
            try:
                parsed = datetime.fromisoformat(
                    value[:-1] + "+00:00" if value.endswith("Z") else value
                )
            except ValueError as exc:
                raise ValueError(
                    f"stream {stream!r}: field {field.name!r} is not a valid ISO-8601 "
                    f"timestamp: {value!r}"
                ) from exc
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=UTC)
            return parsed.astimezone(UTC)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return datetime.fromtimestamp(value / 1000, tz=UTC)
        raise ValueError(
            f"stream {stream!r}: field {field.name!r} must be an ISO-8601 string or "
            f"epoch milliseconds, got {type(value).__name__}"
        )
    if pa.types.is_boolean(field_type):
        if not isinstance(value, bool):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be a boolean, "
                f"got {type(value).__name__}"
            )
        return value
    if pa.types.is_integer(field_type):
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be an integer, "
                f"got {type(value).__name__}"
            )
        return value
    if pa.types.is_string(field_type):
        if not isinstance(value, str):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be a string, "
                f"got {type(value).__name__}"
            )
        return value
    return value


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _stdlib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None
) -> bytes:
    """Default transport: one HTTP round-trip via ``urllib`` (HTTPError/URLError propagate)."""
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    with urllib.request.urlopen(request) as response:  # noqa: S310 - fixed api.cursor.com URL
        return response.read()


def _error_body(exc: urllib.error.HTTPError) -> str:
    try:
        raw = exc.read()
    except Exception:  # a drained/absent body still yields an actionable error
        return ""
    return raw.decode("utf-8", errors="replace")


def _api_error(exc: urllib.error.HTTPError, url: str, body: str) -> CursorAPIError:
    snippet = body.strip()[:200]
    detail = f": {snippet}" if snippet else ""
    if exc.code == 429:
        headers = exc.headers
        retry_after = headers.get("Retry-After") if headers is not None else None
        return CursorAPIError(
            f"Cursor rate limited (status 429) for {url}{detail}; "
            f"Retry-After: {retry_after if retry_after is not None else 'unavailable'}; "
            "not retried in-process — rerun the same window"
        )
    if exc.code in (401, 403):
        return CursorAPIError(
            f"Cursor authentication failed (status {exc.code}) for {url}{detail}; "
            f"the key is invalid, revoked, or missing this endpoint's required scope — "
            f"verify {_API_KEY_ENV} holds a valid Team Admin API key"
        )
    return CursorAPIError(f"Cursor API request failed (status {exc.code}) for {url}{detail}")
