"""PostHog source connector: window-bounded events and daily active-user streams.

Two fixed-schema streams are extracted from PostHog's Query API
(``POST {host}/api/environments/{project_id}/query/`` with a ``HogQLQuery``
body, ``Authorization: Bearer <personal API key>``): ``events`` (raw rows,
keyset-paginated) and ``active_users`` (daily distinct-user counts).

Window bounds derive solely from ``ExtractWindow`` — literal UTC bounds in the
HogQL predicate plus an exact client-side half-open ``[start, end)`` re-filter,
so the contract never depends on how the instance interprets the literals.
HTTP uses the standard library (``urllib``) behind an injectable ``transport=``
seam, so core stays pyarrow-only and tests never touch the network.
"""

import json
import logging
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

from balt.connectors.posthog.schemas import ACTIVE_USERS_SPEC, EVENTS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "PostHogApiError",
    "PostHogConnector",
    "PostHogSettings",
    "Transport",
    "TransportResponse",
]

_QUERY_PATH = "/api/environments/{project_id}/query/"
_API_KEY_ENV = "BALT_POSTHOG_API_KEY"
_PROJECT_ID_ENV = "BALT_POSTHOG_PROJECT_ID"
_HOST_ENV = "BALT_POSTHOG_HOST"
_DEFAULT_HOST = "https://us.i.posthog.com"
#: Page size for keyset pagination — under the API's 50,000-row query cap.
_PAGE_ROWS = 10_000
#: Mirrors _BATCH_ROWS in the postgres/google_play_console connectors.
_BATCH_ROWS = 10_000
_REQUEST_TIMEOUT_SECONDS = 30
#: Columns the HogQL SELECT projects for each stream (``event_date`` is
#: derived client-side for ``events``; ``active_users`` selects its day).
_EVENT_COLUMNS = ("uuid", "timestamp", "event", "distinct_id", "session_id", "properties")
_ACTIVE_USER_COLUMNS = ("event_date", "active_users")


_BY_NAME: dict[str, StreamSpec] = {EVENTS_SPEC.name: EVENTS_SPEC, ACTIVE_USERS_SPEC.name: ACTIVE_USERS_SPEC}


class PostHogSettings(BaseSettings):
    """Environment configuration for the PostHog connector.

    Loadable via ``PostHogSettings()`` directly from the environment; every
    field description names its ``BALT_POSTHOG_*`` variable so the class
    surfaces the exact variable in IDEs. Explicit ``PostHogConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_POSTHOG_")

    api_key: str = Field(
        description=(
            "Personal API key with the query:read scope "
            "(environment variable: BALT_POSTHOG_API_KEY)."
        )
    )
    project_id: str = Field(
        description=(
            "PostHog project id the queries run against "
            "(environment variable: BALT_POSTHOG_PROJECT_ID)."
        )
    )
    host: str = Field(
        default=_DEFAULT_HOST,
        description=(
            "PostHog instance base URL — US Cloud, EU Cloud, or self-hosted "
            f"(environment variable: BALT_POSTHOG_HOST, default {_DEFAULT_HOST})."
        ),
    )


_ENV_VARS = {
    "api_key": _API_KEY_ENV,
    "project_id": _PROJECT_ID_ENV,
    "host": _HOST_ENV,
}


class PostHogApiError(Exception):
    """A failed PostHog Query API response.

    Carries the HTTP status together with the API's reported error detail
    (bad key, missing ``query:read`` scope, wrong project, rejected query,
    rate limit, or a plain-text gateway error).
    """


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers, json_body) -> response``.
Transport = Callable[[str, Mapping[str, str], bytes], TransportResponse]


class PostHogConnector:
    """Extract window-bounded streams from PostHog's Query API.

    Declares exactly two streams: ``events`` (keyset-paginated raw rows) and
    ``active_users`` (daily distinct-user counts). Configuration comes from
    ``api_key``/``project_id``/``host`` falling back to the
    ``BALT_POSTHOG_*`` environment variables; ``transport`` swaps the stdlib
    HTTP call for a test double.
    """

    name = "posthog"

    def __init__(
        self,
        api_key: str | None = None,
        project_id: str | None = None,
        host: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_key = api_key
        self._project_id = project_id
        self._host = host
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (EVENTS_SPEC, ACTIVE_USERS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        api_key, project_id, host = self._config()
        endpoint = host.rstrip("/") + _QUERY_PATH.format(
            project_id=urllib.parse.quote(project_id, safe="")
        )
        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        # Fetch, project, filter, and order everything before any batch exists:
        # an error on any page or on the payload shape raises with zero batches.
        if spec.name == "events":
            rows = _fetch_events(self._transport, endpoint, headers, window)
            rows.sort(key=_event_order)
        else:
            rows = _fetch_active_users(self._transport, endpoint, headers, window)
            rows.sort(key=lambda row: row["event_date"])
        return iter(
            [
                pa.RecordBatch.from_pylist(
                    rows[offset : offset + _BATCH_ROWS], schema=spec.schema
                )
                for offset in range(0, len(rows), _BATCH_ROWS)
            ]
        )

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; declared streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("api_key", self._api_key),
                ("project_id", self._project_id),
                ("host", self._host),
            )
            if value is not None
        }
        try:
            settings = PostHogSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.api_key, settings.project_id, settings.host


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_POSTHOG_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid PostHog configuration: {exc}")
    if len(missing) == 1:
        override = f"pass {missing[0]}=... to the constructor or "
    else:
        override = "pass api_key=/project_id= to the constructor or "
    return ValueError(f"no PostHog configuration: {override}set {', '.join(variables)}")


def _stdlib_transport(url: str, headers: Mapping[str, str], body: bytes) -> TransportResponse:
    """Default transport: one stdlib POST returning status, body, and headers."""
    request = urllib.request.Request(url, headers=dict(headers), data=body, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=_REQUEST_TIMEOUT_SECONDS) as response:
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


# --- HogQL construction (window bounds only, never the wall clock) -----------


def _literal(moment: datetime) -> str:
    """Render a UTC instant as a naive literal (PostHog Cloud reads these as UTC)."""
    return moment.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")


def _events_sql(start: datetime, end: datetime, cursor: datetime | None) -> str:
    """Keyset-paginated event query: window bounds, optional ``timestamp >=`` cursor.

    Never ``OFFSET`` — PostHog rejects it for personal API keys (HTTP 400) —
    and never ``now()``/relative intervals: bounds come from the window only.
    """
    clauses = [f"timestamp >= '{_literal(start)}'", f"timestamp < '{_literal(end)}'"]
    if cursor is not None:
        clauses.append(f"timestamp >= '{_literal(cursor)}'")
    return (
        "SELECT uuid, timestamp, event, distinct_id, "
        "properties.$session_id AS session_id, properties "
        "FROM events WHERE "
        + " AND ".join(clauses)
        + " ORDER BY timestamp ASC, uuid ASC LIMIT "
        + str(_PAGE_ROWS)
    )


def _active_users_sql(start: datetime, end: datetime) -> str:
    """Daily active-user query over the inclusive UTC days covering the window."""
    day_start = datetime(start.year, start.month, start.day, tzinfo=UTC)
    last_instant = end - timedelta(microseconds=1)
    day_after_end = datetime(last_instant.year, last_instant.month, last_instant.day, tzinfo=UTC)
    day_after_end += timedelta(days=1)
    return (
        "SELECT toDate(timestamp) AS event_date, uniq(distinct_id) AS active_users "
        "FROM events WHERE timestamp >= '"
        + _literal(day_start)
        + "' AND timestamp < '"
        + _literal(day_after_end)
        + "' GROUP BY event_date ORDER BY event_date ASC LIMIT "
        + str(_PAGE_ROWS)
    )


# --- request/response plumbing ----------------------------------------------


def _query(
    transport: Transport,
    endpoint: str,
    headers: Mapping[str, str],
    sql: str,
    name: str,
) -> tuple[list[str], list[list[Any]]]:
    """POST one blocking HogQL query; return ``(columns, results)``."""
    body = json.dumps(
        {"query": {"kind": "HogQLQuery", "name": name, "query": sql}}
    ).encode("utf-8")
    try:
        response = transport(endpoint, dict(headers), body)
    except OSError as exc:
        raise ConnectionError(f"posthog query request to {endpoint} failed: {exc}") from exc
    document = _document(response.status, response.body, endpoint)
    results = document.get("results")
    if not isinstance(results, list):
        query_status = document.get("query_status")
        if isinstance(query_status, str) and query_status != "completed":
            raise ValueError(
                f"posthog query did not complete: query_status={query_status!r} from "
                f"{endpoint} (no 'results' in the response)"
            )
        raise ValueError(
            f"posthog query response from {endpoint} has no 'results' list "
            f"(keys: {sorted(document)})"
        )
    columns = document.get("columns")
    if not isinstance(columns, list) or not all(isinstance(c, str) for c in columns):
        raise ValueError(
            f"posthog query response from {endpoint} has no valid 'columns' list "
            f"(keys: {sorted(document)})"
        )
    for row in results:
        if not isinstance(row, list):
            raise ValueError(
                f"posthog query response from {endpoint}: expected a list of column "
                f"values per result row, got {type(row).__name__}"
            )
    return columns, results


def _document(status: int, text: str, endpoint: str) -> dict[str, Any]:
    """Translate one HTTP response: JSON parse, HTTP failure with API detail, shape."""
    try:
        document: Any = json.loads(text)
    except json.JSONDecodeError as exc:
        if 200 <= status < 300:
            raise ValueError(
                f"posthog query response from {endpoint} is not valid JSON: {exc}"
            ) from exc
        document = None
    if not 200 <= status < 300:
        raise PostHogApiError(
            f"posthog query request failed: HTTP {status} from {endpoint}: "
            f"{_detail(document, text)}"
        )
    if not isinstance(document, dict):
        raise ValueError(
            f"posthog query response from {endpoint} must be a JSON object, "
            f"got {type(document).__name__}"
        )
    return document


def _detail(document: Any, text: str) -> str:
    """The API's reported error message, else a snippet of the raw body."""
    if isinstance(document, dict):
        for key in ("detail", "error", "message"):
            value = document.get(key)
            if isinstance(value, str) and value:
                return value
    snippet = " ".join(text.split())[:200]
    return snippet or "(empty body)"


def _index(columns: list[str], stream: str, declared: tuple[str, ...]) -> dict[str, int]:
    """Position of every selected column; a declared column absent raises now."""
    index = {name: position for position, name in enumerate(columns)}
    for name in declared:
        if name not in index:
            raise ValueError(
                f"stream {stream!r}: declared field {name!r} is missing from the "
                f"PostHog response columns {columns}"
            )
    return index


def _value(row: list[Any], index: dict[str, int], stream: str, name: str) -> Any:
    """Read one declared column from a row; absent from the row raises."""
    position = index[name]
    if position >= len(row):
        raise ValueError(
            f"stream {stream!r}: declared field {name!r} is missing from a response row"
        )
    return row[position]


def _string(value: Any) -> str | None:
    return None if value is None else str(value)


def _timestamp(value: Any, stream: str) -> datetime:
    """Parse a PostHog timestamp to UTC; naive values are read as UTC."""
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, str):
        text = value.strip()
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        try:
            moment = datetime.fromisoformat(text)
        except ValueError as exc:
            raise ValueError(
                f"stream {stream!r}: field 'timestamp' is not a parseable "
                f"timestamp: {value!r}"
            ) from exc
    else:
        raise ValueError(
            f"stream {stream!r}: field 'timestamp' must be a timestamp string, "
            f"got {type(value).__name__}"
        )
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _day(value: Any, stream: str) -> date:
    """Parse a ``toDate()`` day value; naive datetimes are read as UTC days."""
    if isinstance(value, datetime):
        moment = value.replace(tzinfo=UTC) if value.tzinfo is None else value
        return moment.astimezone(UTC).date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value.split("T", 1)[0][:10])
        except ValueError as exc:
            raise ValueError(
                f"stream {stream!r}: field 'event_date' is not a parseable day: {value!r}"
            ) from exc
    raise ValueError(
        f"stream {stream!r}: field 'event_date' must be a day value, "
        f"got {type(value).__name__}"
    )


def _count(value: Any, stream: str) -> int:
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"stream {stream!r}: field 'active_users' must be an integer count, "
            f"got {value!r}"
        ) from exc


def _properties(value: Any, stream: str) -> str | None:
    """Compact, sorted-keys JSON — byte-stable across runs (see kafka's payload)."""
    if value is None:
        return None
    document: Any = value
    if isinstance(value, str):
        try:
            document = json.loads(value)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"stream {stream!r}: field 'properties' is not valid JSON: {value!r}"
            ) from exc
    try:
        return json.dumps(document, sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"stream {stream!r}: field 'properties' cannot be re-serialized as "
            f"compact JSON: {value!r}"
        ) from exc


def _event_order(row: dict[str, Any]) -> tuple[datetime, str]:
    """Deterministic total order: timestamp ascending, then uuid ascending."""
    uuid = row["uuid"]
    return row["timestamp"], "" if uuid is None else uuid


# --- stream fetchers ---------------------------------------------------------


def _fetch_events(
    transport: Transport,
    endpoint: str,
    headers: Mapping[str, str],
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Keyset-paginate ``events`` over the window; every event exactly once."""
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    rows: list[dict[str, Any]] = []
    cursor: datetime | None = None
    boundary: datetime | None = None
    boundary_uuids: set[str | None] = set()
    while True:
        columns, results = _query(
            transport, endpoint, headers, _events_sql(start, end, cursor), "balt_events"
        )
        page, page_max = _events_page(columns, results, start, end)
        if page_max is None:
            break
        fresh = [row for row in page if row["uuid"] not in boundary_uuids]
        if len(results) >= _PAGE_ROWS and not fresh:
            raise ValueError(
                f"stream 'events': pagination stalled — a full page of {len(results)} "
                f"rows yielded no new in-window events at the boundary timestamp "
                f"{page_max.isoformat()}; a single-timestamp flood exceeds one page"
            )
        rows.extend(fresh)
        at_boundary = {row["uuid"] for row in fresh if row["timestamp"] == page_max}
        if page_max == boundary:
            boundary_uuids |= at_boundary
        else:  # cursor advanced: earlier boundary rows can never reappear
            boundary = page_max
            boundary_uuids = at_boundary
        if len(results) < _PAGE_ROWS:
            break
        cursor = page_max
    return rows


def _events_page(
    columns: list[str],
    results: list[list[Any]],
    start: datetime,
    end: datetime,
) -> tuple[list[dict[str, Any]], datetime | None]:
    """Project one page onto the declared schema, exact ``[start, end)`` filter.

    Returns the in-window rows plus the page's maximum raw timestamp (the next
    keyset cursor). Undeclared response columns are ignored and never widen the
    schema; a declared column absent from the response or a row raises before
    any batch is built.
    """
    index = _index(columns, "events", _EVENT_COLUMNS)
    rows: list[dict[str, Any]] = []
    page_max: datetime | None = None
    for raw in results:
        timestamp = _timestamp(_value(raw, index, "events", "timestamp"), "events")
        if page_max is None or timestamp > page_max:
            page_max = timestamp
        if not (start <= timestamp < end):
            continue  # half-open [start, end): keep start, drop end
        rows.append(
            {
                "event_date": timestamp.date(),
                "timestamp": timestamp,
                "uuid": _string(_value(raw, index, "events", "uuid")),
                "event": _string(_value(raw, index, "events", "event")),
                "distinct_id": _string(_value(raw, index, "events", "distinct_id")),
                "session_id": _string(_value(raw, index, "events", "session_id")),
                "properties": _properties(
                    _value(raw, index, "events", "properties"), "events"
                ),
            }
        )
    return rows, page_max


def _fetch_active_users(
    transport: Transport,
    endpoint: str,
    headers: Mapping[str, str],
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """One day-grouped query; emit exactly the days whose midnight is in-window."""
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    columns, results = _query(
        transport, endpoint, headers, _active_users_sql(start, end), "balt_active_users"
    )
    index = _index(columns, "active_users", _ACTIVE_USER_COLUMNS)
    rows: list[dict[str, Any]] = []
    for raw in results:
        event_date = _day(_value(raw, index, "active_users", "event_date"), "active_users")
        midnight = datetime.combine(event_date, time.min, tzinfo=UTC)
        if not (start <= midnight < end):
            continue  # a day is emitted only when its UTC midnight is in-window
        rows.append(
            {
                "event_date": event_date,
                "active_users": _count(
                    _value(raw, index, "active_users", "active_users"), "active_users"
                ),
            }
        )
    return rows
