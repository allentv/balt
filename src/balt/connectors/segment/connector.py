"""Segment source connector: window-bounded Tracking Plans and rules.

Retrieval model: Segment's raw event firehose is not publicly pullable — the
Public API is an ingest surface — so this connector uses the Tracking Plan
retrieval model: read-only pulls of Tracking Plans (``GET /tracking-plans``)
and, per caller-bound plan, validation rules
(``GET /tracking-plans/{id}/rules``) from ``https://api.segmentapis.com``.

Authentication: ``Authorization: Bearer <access-token>`` plus
``Accept: application/json`` on every request. The token comes from the
constructor argument ``access_token`` or the ``BALT_SEGMENT_ACCESS_TOKEN``
environment variable (constructor wins); a missing value raises an error
naming the variable. The base URL is a module constant — tests swap the
transport instead of repointing it.

Window: neither list endpoint offers server-side time filters, so every
request carries the required ``pagination.count`` and an opaque
``pagination.cursor`` (passed back verbatim from ``data.pagination.next``),
and the half-open ``[start, end)`` check on each record's ``updatedAt`` runs
client-side. The whole window is fetched before the first batch is yielded:
a failed page can never emit partial results.

HTTP uses only the standard library (``urllib``) behind an injectable
``transport=`` seam, so core stays pyarrow-only and tests never touch the
network. There is no in-process retry: a 429 is reported actionably and the
orchestrator owns backoff.
"""

import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, cast

import pyarrow as pa
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.segment.schemas import TRACKING_PLANS_SPEC, rules_stream_spec
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "SegmentAPIError",
    "SegmentConnector",
    "SegmentSettings",
    "Transport",
    "TransportResponse",
]

_ENV_PREFIX = "BALT_SEGMENT_"
_TOKEN_ENV = _ENV_PREFIX + "ACCESS_TOKEN"
_BASE_URL = "https://api.segmentapis.com"
_PAGE_COUNT = 1000  # documented pagination.count range is 1-1000
_BATCH_ROWS = 10_000
_MISSING_TOKEN = (
    f"no Segment access token: pass access_token=... to the constructor or set {_TOKEN_ENV}"
)

#: Declared column -> source field on the API objects (all fields flat).
_PLAN_SOURCE_FIELDS: tuple[tuple[str, str], ...] = (
    ("id", "id"),
    ("name", "name"),
    ("slug", "slug"),
    ("description", "description"),
    ("type", "type"),
    ("created_at", "createdAt"),
    ("updated_at", "updatedAt"),
)
_RULE_SOURCE_FIELDS: tuple[tuple[str, str], ...] = (
    ("type", "type"),
    ("key", "key"),
    ("version", "version"),
    ("json_schema", "jsonSchema"),
    ("created_at", "createdAt"),
    ("updated_at", "updatedAt"),
    ("deprecated_at", "deprecatedAt"),
)
_TIMESTAMP_COLUMNS = frozenset({"created_at", "updated_at", "deprecated_at"})
#: Sort fallback for a nullable ``created_at`` inside the rules ordering.
_RULES_SORT_EPOCH = datetime.min.replace(tzinfo=UTC)


class SegmentSettings(BaseSettings):
    """Environment-backed configuration for the Segment connector.

    Loads directly from the ``BALT_SEGMENT_*`` environment variables with no
    arguments; the field description names its exact variable so IDEs surface
    the setting. The connector lets an explicit constructor argument win over
    this environment value.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    access_token: str | None = Field(
        default=None,
        description=(
            "Segment Public API access token sent as 'Authorization: Bearer "
            f"<token>' on every request (environment variable: {_TOKEN_ENV})."
        ),
    )


class SegmentAPIError(Exception):
    """A non-2xx Segment response; carries status, endpoint, and the API message."""


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


@dataclass(frozen=True, slots=True)
class _StreamDefinition:
    """Binds a declared stream spec; ``plan_id`` marks a bound rules stream."""

    spec: StreamSpec
    plan_id: str | None = None


class SegmentConnector:
    """Extract window-bounded Tracking Plans and rules from Segment.

    Streams: the fixed workspace-wide ``tracking_plans`` stream plus one
    caller-named rules stream per entry of ``plans={"<stream>": "<plan id>"}``
    (the slack ``channels={...}`` shape); stream names double as dataset
    names, so callers choose readable ones. Configuration resolves
    constructor-first (``access_token``) with a fallback to
    ``BALT_SEGMENT_ACCESS_TOKEN``; missing values raise naming the variable.
    ``transport=`` swaps the default stdlib HTTP implementation for a
    canned-response fake in tests.
    """

    name = "segment"

    def __init__(
        self,
        access_token: str | None = None,
        *,
        plans: Mapping[str, str] | None = None,
        transport: Transport | None = None,
    ) -> None:
        bindings = dict(plans or {})
        if "tracking_plans" in bindings:
            raise ValueError(
                "stream name 'tracking_plans' is reserved by the fixed workspace stream; "
                "choose another rules-stream name"
            )
        self._access_token = access_token
        self._transport: Transport = transport if transport is not None else _stdlib_transport
        definitions: dict[str, _StreamDefinition] = {
            "tracking_plans": _StreamDefinition(TRACKING_PLANS_SPEC)
        }
        for stream_name, plan_id in bindings.items():
            definitions[stream_name] = _StreamDefinition(
                rules_stream_spec(stream_name), plan_id=plan_id
            )
        self._definitions = definitions

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in self._definitions.values())

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        # An explicit constructor argument wins over the environment; a missing
        # value raises naming the variable either way.
        token = (
            self._access_token
            if self._access_token is not None
            else SegmentSettings().access_token
        )
        if not token:
            raise ValueError(_MISSING_TOKEN)
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        spec = definition.spec
        if definition.plan_id is None:
            rows = self._fetch_pages(
                spec, "/tracking-plans", "trackingPlans", _PLAN_SOURCE_FIELDS, headers, start, end
            )
            rows.sort(key=lambda row: row["id"] or "")
        else:
            plan_id = urllib.parse.quote(definition.plan_id, safe="")
            rows = self._fetch_pages(
                spec,
                f"/tracking-plans/{plan_id}/rules",
                "rules",
                _RULE_SOURCE_FIELDS,
                headers,
                start,
                end,
                plan_id=definition.plan_id,
            )
            rows.sort(
                key=lambda row: (
                    row["type"] or "",
                    row["key"] or "",
                    row["created_at"] or _RULES_SORT_EPOCH,
                )
            )
        # The whole window is fetched before this generator is returned: any
        # failure above raises with zero batches emitted.
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> _StreamDefinition:
        try:
            return self._definitions[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._definitions)}"
            ) from None

    def _fetch_pages(
        self,
        spec: StreamSpec,
        path: str,
        items_key: str,
        source_fields: tuple[tuple[str, str], ...],
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
        *,
        plan_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Page through one endpoint, keeping records inside ``[start, end)``."""
        rows: list[dict[str, Any]] = []
        cursor: str | None = None
        while True:
            url = _page_url(path, cursor)
            body = self._request(url, headers)
            records, next_cursor = _decode_page(spec, body, url, items_key)
            if not records:
                return rows
            _require_declared_fields(spec, records, source_fields, url)
            for record in records:
                row = _project(spec, record, source_fields, url, plan_id)
                if row is None:
                    continue
                updated_at = row["updated_at"]
                if not (start <= updated_at < end):
                    continue  # exact half-open filtering, independent of API behavior
                rows.append(row)
            if not next_cursor:
                return rows
            cursor = next_cursor

    def _request(self, url: str, headers: Mapping[str, str]) -> str:
        """Fetch ``url`` through the transport seam; return a 2xx response's body."""
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.HTTPError as exc:
            raise _api_error(exc.code, url, _http_error_body(exc)) from exc
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Segment request to {url} failed: {exc.reason}") from exc
        if not 200 <= response.status < 300:
            raise _api_error(response.status, url, response.body)
        return response.body


def _page_url(path: str, cursor: str | None) -> str:
    params: dict[str, str] = {"pagination.count": str(_PAGE_COUNT)}
    if cursor is not None:
        params["pagination.cursor"] = cursor  # opaque, passed back verbatim
    return f"{_BASE_URL}{path}?{urllib.parse.urlencode(params)}"


def _decode_page(
    spec: StreamSpec, body: str, url: str, items_key: str
) -> tuple[list[dict[str, Any]], str | None]:
    """Decode one ``{data, pagination}`` envelope; return ``(records, next cursor)``."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Segment API response for {url} is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValueError(
            f"Segment API response for {url} is not the documented {{data, pagination}} "
            f"envelope (got {type(payload).__name__})"
        )
    data = payload.get("data")
    if not isinstance(data, dict):
        raise ValueError(
            f"Segment API response for {url} is not the documented {{data, pagination}} "
            f"envelope ('data' is {type(data).__name__})"
        )
    records = data.get(items_key)
    if not isinstance(records, list) or any(not isinstance(item, dict) for item in records):
        raise ValueError(
            f"Segment API response for {url} does not contain a list of {items_key!r} objects"
        )
    pagination = data.get("pagination")
    if pagination is None:
        return cast(list[dict[str, Any]], records), None
    if not isinstance(pagination, dict):
        raise ValueError(
            f"Segment API response for {url} is not the documented {{data, pagination}} "
            f"envelope ('pagination' is {type(pagination).__name__})"
        )
    next_cursor = pagination.get("next")
    if next_cursor is None:
        return cast(list[dict[str, Any]], records), None
    if not isinstance(next_cursor, str):
        raise ValueError(
            f"Segment API response for {url} has a non-string pagination.next cursor "
            f"({type(next_cursor).__name__})"
        )
    return cast(list[dict[str, Any]], records), next_cursor


def _require_declared_fields(
    spec: StreamSpec,
    records: list[dict[str, Any]],
    source_fields: tuple[tuple[str, str], ...],
    url: str,
) -> None:
    """Raise before any batch if a declared field is absent from every record of a page."""
    for column, source_field in source_fields:
        if not any(source_field in record for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared column {column!r} missing from "
                f"Segment response for {url}"
            )


def _project(
    spec: StreamSpec,
    record: Mapping[str, Any],
    source_fields: tuple[tuple[str, str], ...],
    url: str,
    plan_id: str | None,
) -> dict[str, Any] | None:
    """Project one record onto exactly the declared columns.

    Returns ``None`` when the window field ``updated_at`` is missing, null, or
    unparsable (SQL NULL semantics: such records fall outside every window).
    """
    updated_at = _parse_timestamp(record.get("updatedAt"))
    if updated_at is None:
        return None
    row: dict[str, Any] = {}
    for column, source_field in source_fields:
        value = record.get(source_field)
        if column == "updated_at":
            row[column] = updated_at
        elif column in _TIMESTAMP_COLUMNS:
            row[column] = _checked_timestamp(spec, column, value, url)
        elif column == "json_schema":
            row[column] = (
                None
                if value is None
                else json.dumps(value, sort_keys=True, separators=(",", ":"))
            )
        else:
            row[column] = None if value is None else str(value)
    if plan_id is not None:
        row["plan_id"] = plan_id
    row["event_date"] = updated_at.date()  # derived UTC partition column
    return row


def _parse_timestamp(value: Any) -> datetime | None:
    """Parse an ISO-8601 value to an aware UTC datetime; ``None`` when unparsable."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _checked_timestamp(spec: StreamSpec, column: str, value: Any, url: str) -> datetime | None:
    """Parse a non-window timestamp column; null stays NULL, garbage raises."""
    if value is None:
        return None
    parsed = _parse_timestamp(value)
    if parsed is None:
        raise ValueError(
            f"stream {spec.name!r}: declared column {column!r} is not a valid ISO-8601 "
            f"timestamp: {value!r} in Segment response for {url}"
        )
    return parsed


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _http_error_body(exc: urllib.error.HTTPError) -> str:
    try:
        raw = exc.read()
    except Exception:  # a drained/absent body still yields an actionable error
        return ""
    return raw.decode("utf-8", errors="replace")


def _api_error(status: int, url: str, body: str) -> SegmentAPIError:
    """Translate a non-2xx response into an actionable error (no retry anywhere)."""
    detail = _error_message(body)
    if status in (401, 403):
        causes = (
            "likely causes: a missing or revoked access token "
            f"(set {_TOKEN_ENV}), a token without the Tracking Plan read-only "
            "scope, or a workspace without Protocols enabled"
        )
        suffix = f"{detail}; {causes}" if detail else causes
        return SegmentAPIError(
            f"Segment authentication failed (status {status}) for {url}: {suffix}"
        )
    if status == 429:
        suffix = detail if detail else "no message body"
        return SegmentAPIError(
            f"Segment rate limit exceeded (status 429) for {url}: {suffix} "
            "(no in-process retry is attempted)"
        )
    suffix = f": {detail}" if detail else ""
    return SegmentAPIError(f"Segment API request failed (status {status}) for {url}{suffix}")


def _error_message(body: str) -> str:
    """Extract ``errors[].message`` text from an API error body, else a snippet."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        payload = None
    if isinstance(payload, dict) and isinstance(payload.get("errors"), list):
        messages = [
            str(error["message"])
            for error in cast("list[Any]", payload["errors"])
            if isinstance(error, Mapping) and error.get("message") is not None
        ]
        if messages:
            return "; ".join(messages)
    return " ".join(body.split())[:200]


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
