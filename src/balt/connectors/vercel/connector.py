"""Vercel source connector: window-bounded streams over the REST API.

Endpoints:

- ``GET /v7/deployments`` — ``since``/``until`` carry the ``ExtractWindow``
  bounds as JavaScript epoch milliseconds, ``limit`` sizes pages, and
  ``pagination.next`` is fed back as ``until`` (the official Vercel CLI's
  cursor direction: pages walk newest-to-oldest).
- ``GET /v10/projects`` — no server-side creation-time filter (the API's
  time filters key on *updated* time), ``from`` carries ``pagination.next``
  as the continuation cursor until it is absent or unchanged.

Authentication: ``Authorization: Bearer <token>`` with the access token and
optional team scope resolved constructor-first (``token``, ``team_id``) over
the ``BALT_VERCEL_TOKEN`` and ``BALT_VERCEL_TEAM_ID`` environment variables;
when a team is resolved, ``teamId`` is appended to every request URL.

HTTP uses only the standard library behind an injectable ``transport=``
seam — no third-party SDK, so there is no optional extra. Every record is
re-checked client-side against the exact half-open ``[start, end)`` window
(the server-side bounds are only a pre-filter), the whole window is fetched
before the first batch, records are deduplicated by id, sorted by
``(created_at, id)``, and emitted as deterministic 10,000-row batches.
"""

import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from email.message import Message
from typing import Any, cast

import pyarrow as pa
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.vercel.schemas import DEPLOYMENTS_SPEC, PROJECTS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "Transport",
    "TransportResponse",
    "VercelAPIError",
    "VercelConnector",
    "VercelSettings",
]

_ENV_PREFIX = "BALT_VERCEL_"
_TOKEN_ENV = _ENV_PREFIX + "TOKEN"
_TEAM_ENV = _ENV_PREFIX + "TEAM_ID"
_BASE_URL = "https://api.vercel.com"
_DEPLOYMENTS_PATH = "/v7/deployments"
_PROJECTS_PATH = "/v10/projects"
_PAGE_LIMIT = 100
_BATCH_ROWS = 10_000
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

#: Declared column -> source key within one API object (flat scalars only;
#: nested objects like ``creator``/``team``/``link`` are never projected).
_DEPLOYMENT_PATHS: tuple[tuple[str, str], ...] = (
    ("id", "id"),
    ("project_id", "projectId"),
    ("name", "name"),
    ("url", "url"),
    ("ready_state", "readyState"),
    ("state", "state"),
    ("target", "target"),
    ("created_at", "created"),
    ("ready_at", "ready"),
)
_PROJECT_PATHS: tuple[tuple[str, str], ...] = (
    ("id", "id"),
    ("name", "name"),
    ("account_id", "accountId"),
    ("framework", "framework"),
    ("created_at", "createdAt"),
)

#: Rate-limit headers surfaced verbatim on HTTP 429 (never retried in-process).
_RATE_LIMIT_HEADERS = (
    "Retry-After",
    "X-RateLimit-Limit",
    "X-RateLimit-Remaining",
    "X-RateLimit-Reset",
)


class VercelSettings(BaseSettings):
    """Environment-backed configuration for the Vercel connector.

    Loads directly from the ``BALT_VERCEL_*`` environment variables with no
    arguments; each field description names its exact variable so IDEs surface
    the settings. The connector lets explicit constructor arguments win over
    these environment values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    token: str | None = Field(
        default=None,
        description=(
            "Vercel access token sent as `Authorization: Bearer <token>`; loaded "
            f"from the {_TOKEN_ENV} environment variable."
        ),
    )
    team_id: str | None = Field(
        default=None,
        description=(
            "Optional Vercel team scope appended to every request as `teamId`; "
            f"loaded from the {_TEAM_ENV} environment variable."
        ),
    )


class VercelAPIError(Exception):
    """A non-2xx Vercel response; carries status, endpoint, and body snippet."""


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """Raw response surfaced by a transport: body plus the response headers."""

    body: bytes
    headers: Mapping[str, str] = field(default_factory=dict)


#: Seam for HTTP: takes ``(url, headers)`` and returns the raw response.
#: Non-2xx responses raise ``urllib.error.HTTPError``; connection-level
#: failures raise ``urllib.error.URLError`` — the connector translates both.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


class VercelConnector:
    """Extract the fixed-schema ``deployments`` and ``projects`` streams.

    Configuration resolves constructor-first (``token``, ``team_id``) with a
    fallback to the ``BALT_VERCEL_*`` environment variables; a missing token
    raises naming ``BALT_VERCEL_TOKEN``. ``transport=`` swaps the default
    stdlib HTTP implementation for a canned-response fake in tests.
    """

    name = "vercel"

    def __init__(
        self,
        token: str | None = None,
        team_id: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._token = token
        self._team_id = team_id
        self._transport = transport if transport is not None else _stdlib_transport
        self._by_name = {spec.name: spec for spec in (DEPLOYMENTS_SPEC, PROJECTS_SPEC)}

    def streams(self) -> tuple[StreamSpec, ...]:
        return (DEPLOYMENTS_SPEC, PROJECTS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        settings = VercelSettings()
        token = self._token if self._token is not None else settings.token
        if not token:
            raise ValueError(
                f"no Vercel access token: pass token=... to the constructor or set {_TOKEN_ENV}"
            )
        team = self._team_id if self._team_id is not None else settings.team_id
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        if spec.name == "deployments":
            rows = self._fetch_deployments(spec, headers, team, start, end)
        else:
            rows = self._fetch_projects(spec, headers, team, start, end)
        rows.sort(key=lambda row: (row["created_at"], row["id"]))
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _request(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        try:
            return self._transport(url, headers)
        except urllib.error.HTTPError as exc:
            raise _api_error(exc, url, _error_body(exc)) from exc
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Vercel request to {url} failed: {exc.reason}") from exc

    def _fetch_deployments(
        self,
        spec: StreamSpec,
        headers: Mapping[str, str],
        team: str | None,
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Page ``/v7/deployments`` newest-to-oldest: cursor feeds back as ``until``."""
        since_ms = _to_ms(start)
        until_ms = _to_ms(end)
        seen: set[Any] = set()
        rows: list[dict[str, Any]] = []
        while True:
            params: dict[str, str] = {
                "since": str(since_ms),
                "until": str(until_ms),
                "limit": str(_PAGE_LIMIT),
            }
            if team:
                params["teamId"] = team
            url = f"{_BASE_URL}{_DEPLOYMENTS_PATH}?{urllib.parse.urlencode(params)}"
            data, records = self._page(url, headers, "deployments", spec, _DEPLOYMENT_PATHS)
            rows.extend(_window_rows(spec, records, _DEPLOYMENT_PATHS, start, end, url, seen))
            cursor = _next_cursor(data)
            if cursor is None:
                return rows
            try:
                cursor_ms = int(cursor)
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    f"Vercel API response for {url}: pagination.next {cursor!r} "
                    "is not a millisecond timestamp"
                ) from exc
            if cursor_ms == until_ms:
                return rows  # no-progress guard: a repeated cursor cannot loop
            if cursor_ms <= since_ms:
                return rows  # the remainder of the walk lies outside the window
            until_ms = cursor_ms

    def _fetch_projects(
        self,
        spec: StreamSpec,
        headers: Mapping[str, str],
        team: str | None,
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Walk ``/v10/projects`` to exhaustion on the ``from`` continuation cursor.

        The API's time filters key on *updated* time, so no server-side filter
        is sent; the client-side window on ``created_at`` decides membership.
        """
        from_cursor: str | None = None
        seen: set[Any] = set()
        rows: list[dict[str, Any]] = []
        while True:
            params: dict[str, str] = {"limit": str(_PAGE_LIMIT)}
            if from_cursor is not None:
                params["from"] = from_cursor
            if team:
                params["teamId"] = team
            url = f"{_BASE_URL}{_PROJECTS_PATH}?{urllib.parse.urlencode(params)}"
            data, records = self._page(url, headers, "projects", spec, _PROJECT_PATHS)
            rows.extend(_window_rows(spec, records, _PROJECT_PATHS, start, end, url, seen))
            cursor = _next_cursor(data)
            if cursor is None:
                return rows
            if str(cursor) == from_cursor:
                return rows  # no-progress guard: a repeated cursor cannot loop
            from_cursor = str(cursor)

    def _page(
        self,
        url: str,
        headers: Mapping[str, str],
        array_key: str,
        spec: StreamSpec,
        paths: tuple[tuple[str, str], ...],
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Fetch and decode one page, checking declared-column presence first."""
        response = self._request(url, headers)
        data, records = _decode_page(response.body, url, array_key)
        _require_declared_fields(spec, records, paths, url)
        return data, records


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: stdlib ``urllib``; HTTP/URL errors propagate to the caller."""
    request = urllib.request.Request(url, headers=dict(headers))
    with urllib.request.urlopen(request) as response:
        body = response.read()
        response_headers = {key: value for key, value in response.headers.items()}
    return TransportResponse(body=body, headers=response_headers)


def _to_ms(moment: datetime) -> int:
    """Window bound as JavaScript epoch milliseconds (integer arithmetic)."""
    return int(moment.timestamp() * 1000)


def _parse_ms(value: Any, spec: StreamSpec, column: str, url: str) -> datetime:
    """Decode one API millisecond timestamp exactly (no float rounding)."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} must be an integer millisecond "
            f"timestamp, got {type(value).__name__}: {value!r}"
        )
    return _EPOCH + timedelta(milliseconds=value)


def _decode_page(
    body: bytes, url: str, array_key: str
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Decode one response body: ``(payload object, records under ``array_key``)``."""
    try:
        data = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Vercel API response for {url} is not valid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError(
            f"Vercel API response for {url} is not a JSON object with a "
            f"{array_key!r} array (got {type(data).__name__})"
        )
    records = data.get(array_key)
    if not isinstance(records, list):
        raise ValueError(
            f"Vercel API response for {url} is missing the documented {array_key!r} "
            f"array (got {type(records).__name__})"
        )
    entries: list[dict[str, Any]] = []
    for item in records:
        if not isinstance(item, dict):
            raise ValueError(
                f"Vercel API response for {url} contains a non-object {array_key!r} "
                f"entry ({type(item).__name__})"
            )
        entries.append(cast(dict[str, Any], item))
    return cast(dict[str, Any], data), entries


def _next_cursor(data: Mapping[str, Any]) -> Any:
    """``pagination.next`` of one page, or ``None`` when paging is done."""
    pagination = data.get("pagination")
    if not isinstance(pagination, Mapping):
        return None
    return pagination.get("next")


def _require_declared_fields(
    spec: StreamSpec,
    records: list[dict[str, Any]],
    paths: tuple[tuple[str, str], ...],
    url: str,
) -> None:
    """Raise before any batch if a declared column is absent from every record of a page.

    The window time field is exempt: a missing/NULL window time excludes the
    record instead of raising (SQL NULL semantics).
    """
    if not records:
        return
    for column, source_key in paths:
        if column == "created_at":
            continue
        if not any(source_key in record for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} missing from "
                f"Vercel response for {url}"
            )


def _window_rows(
    spec: StreamSpec,
    records: list[dict[str, Any]],
    paths: tuple[tuple[str, str], ...],
    start: datetime,
    end: datetime,
    url: str,
    seen: set[Any],
) -> list[dict[str, Any]]:
    """Client-side ``[start, end)`` re-check, dedupe by id, and projection."""
    window_key = next(key for column, key in paths if column == "created_at")
    window_column = next(column for column, _key in paths if column == "created_at")
    rows: list[dict[str, Any]] = []
    for record in records:
        value = record.get(window_key)
        if value is None:
            continue  # missing/NULL window time excludes the record, never raises
        created = _parse_ms(value, spec, window_column, url)
        if not (start <= created < end):
            continue  # exact half-open filtering, independent of API inclusiveness
        row = _project(spec, record, paths, created, url)
        if row["id"] in seen:
            continue  # page overlap or cursor boundary repeats cannot double-emit
        seen.add(row["id"])
        rows.append(row)
    return rows


def _project(
    spec: StreamSpec,
    record: Mapping[str, Any],
    paths: tuple[tuple[str, str], ...],
    created: datetime,
    url: str,
) -> dict[str, Any]:
    """Project one record onto exactly the declared columns (undeclared fields dropped)."""
    row: dict[str, Any] = {}
    for column, source_key in paths:
        value = record.get(source_key)
        if column == "created_at":
            row[column] = created
        elif column == "ready_at":
            row[column] = None if value is None else _parse_ms(value, spec, column, url)
        else:
            row[column] = None if value is None else str(value)
    row["event_date"] = created.date()  # derived UTC partition column
    return row


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _error_body(exc: urllib.error.HTTPError) -> str:
    try:
        raw = exc.read()
    except Exception:  # a drained/absent body still yields an actionable error
        return ""
    return raw.decode("utf-8", errors="replace")


def _header(headers: Message | Mapping[str, str] | None, name: str) -> str | None:
    """Case-insensitive response-header lookup."""
    if not headers:
        return None
    for key, value in headers.items():
        if key.lower() == name.lower():
            return value
    return None


def _api_error(exc: urllib.error.HTTPError, url: str, body: str) -> VercelAPIError:
    snippet = body.strip()[:200]
    detail = f": {snippet}" if snippet else ""
    if exc.code in (401, 403):
        return VercelAPIError(
            f"Vercel authentication failed (status {exc.code}) for {url}{detail}; "
            f"check the token scope in {_TOKEN_ENV} and the team scope in {_TEAM_ENV}"
        )
    if exc.code == 429:
        rate_limit = ", ".join(
            f"{name}={_header(exc.headers, name) or 'missing'}" for name in _RATE_LIMIT_HEADERS
        )
        return VercelAPIError(
            f"Vercel API rate limited (status 429) for {url}{detail} "
            f"({rate_limit}); not retried"
        )
    return VercelAPIError(f"Vercel API request failed (status {exc.code}) for {url}{detail}")
