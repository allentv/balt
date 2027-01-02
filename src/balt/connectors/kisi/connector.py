"""Kisi source connector: window-bounded streams over the REST API.

Endpoints:

- ``GET /groups``, ``GET /users``, ``GET /locks`` (Kisi's doors): collections
  paged with fixed ``limit``/ascending ``offset`` (page sizes 250/100/250,
  API offset ceiling 20,000). These endpoints expose no server-side time
  filter, so each record's immutable ``created_at`` is re-checked exactly
  against the half-open ``[start, end)`` window client-side.
- ``POST /event_sets`` then ``GET /event_sets/{id}`` — the documented
  successor of the retired ``GET /events``: the window bounds travel as the
  set's ISO-8601 creation-date ``interval`` (maximum 90 days; wider windows
  are split at their midpoint), the set is polled until ``finished``, and its
  pages follow ``cursor`` with ``limit=50``. Every event is still re-checked
  client-side against the exact window.

Authentication: ``Authorization: KISI-LOGIN <api_key>``, with the key from
the ``BALT_KISI_API_KEY`` environment variable (an explicit ``api_key=``
constructor argument wins). Every request also sends JSON ``Accept`` and
``Content-Type`` headers. No write endpoints are ever called — the event-set
POST only materializes a read-only snapshot of existing events.

HTTP uses only the standard library (``urllib``) behind an injectable
``transport=`` seam, so tests swap in a canned fake and no third-party SDK
or package extra exists. Failures translate to ``KisiAPIError`` (status,
endpoint, body snippet; actionable 401/403 and 429 wording) or a chained
``ConnectionError``; the connector never retries in-process.
"""

import json
import logging
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pyarrow as pa
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.kisi.schemas import (
    EVENTS_SPEC,
    GROUPS_SPEC,
    LOCKS_SPEC,
    USERS_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "KisiAPIError",
    "KisiConnector",
    "KisiSettings",
    "Transport",
    "TransportResponse",
]

_ENV_PREFIX = "BALT_KISI_"
_API_KEY_ENV = _ENV_PREFIX + "API_KEY"
_BASE_URL = "https://api.kisi.io"
#: Documented offset ceiling of the collection endpoints (``offset`` max).
_MAX_OFFSET = 20_000
#: Documented cap of the event set's creation-date interval.
_MAX_INTERVAL = timedelta(days=90)
_MAX_SPLIT_DEPTH = 32
_MAX_POLLS = 60
_POLL_DELAY = 1.0  # seconds between event-set status polls
#: Documented default and assumed maximum page size of ``GET /event_sets/{id}``.
_EVENT_PAGE_LIMIT = 50
_BATCH_ROWS = 10_000
_PARTITION_COLUMN = "event_date"
_TIME_COLUMN = "created_at"
_TIMESTAMP_COLUMNS = frozenset({_TIME_COLUMN, "updated_at", "last_accessed_at"})


class KisiSettings(BaseSettings):
    """Environment-backed configuration for the Kisi connector.

    Loads directly from ``BALT_KISI_API_KEY`` with no arguments; the field
    description names the exact variable so IDEs surface it. The connector
    lets an explicit ``api_key=`` constructor argument win over this value.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    api_key: str | None = Field(
        default=None,
        description=(
            "Kisi API key sent as `Authorization: KISI-LOGIN <api_key>`; loaded "
            f"from the {_API_KEY_ENV} environment variable."
        ),
    )


class KisiAPIError(Exception):
    """A failed Kisi API interaction; carries status, endpoint, and body snippet."""

    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        endpoint: str | None = None,
        body: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.endpoint = endpoint
        self.body = body


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """Raw response surfaced by a transport: the response body."""

    body: bytes


#: Seam for HTTP: takes ``(url, headers, method, json_body)`` and returns the
#: raw response. Non-2xx responses raise ``urllib.error.HTTPError``;
#: connection-level failures raise ``urllib.error.URLError`` — the connector
#: translates both.
Transport = Callable[[str, Mapping[str, str], str, bytes | None], TransportResponse]


@dataclass(frozen=True, slots=True)
class _Collection:
    """One offset-paginated entity endpoint: spec, path, and page size."""

    spec: StreamSpec
    path: str
    page_size: int  # per-endpoint documented maximum ``limit``


_COLLECTIONS = (
    _Collection(spec=GROUPS_SPEC, path="groups", page_size=250),
    _Collection(spec=USERS_SPEC, path="users", page_size=100),
    _Collection(spec=LOCKS_SPEC, path="locks", page_size=250),
)
_ENTITY_BY_NAME = {collection.spec.name: collection for collection in _COLLECTIONS}
_SPECS = (
    GROUPS_SPEC,
    USERS_SPEC,
    LOCKS_SPEC,
    EVENTS_SPEC,
)
_BY_NAME = {spec.name: spec for spec in _SPECS}


class KisiConnector:
    """Extract the fixed ``groups``/``users``/``locks``/``events`` streams.

    Configuration resolves constructor-first (``api_key``) with a fallback to
    ``BALT_KISI_API_KEY``; a missing value raises naming the variable.
    ``transport=`` swaps the default stdlib HTTP implementation for a
    canned-response fake in tests.
    """

    name = "kisi"

    def __init__(
        self,
        api_key: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_key = api_key
        self._transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return _SPECS

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        api_key = self._api_key if self._api_key is not None else KisiSettings().api_key
        if not api_key:
            raise ValueError(
                f"no Kisi API key: pass api_key=... to the constructor or set {_API_KEY_ENV}"
            )
        headers = {
            "Authorization": f"KISI-LOGIN {api_key}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        # The whole window is fetched before the first batch is yielded: a
        # failed request raises here and can never emit partial results.
        if stream == EVENTS_SPEC.name:
            rows = self._fetch_events(EVENTS_SPEC, headers, start, end, depth=0)
            key_column = "uuid"
        else:
            collection = _ENTITY_BY_NAME[stream]
            rows = self._fetch_collection(collection, headers, start, end)
            key_column = "id"
        rows.sort(key=lambda row: (row[_TIME_COLUMN], row[key_column]))
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _request(
        self,
        url: str,
        headers: Mapping[str, str],
        *,
        method: str = "GET",
        body: bytes | None = None,
    ) -> bytes:
        """One HTTP call through the transport seam, translated to Kisi errors."""
        try:
            response = self._transport(url, headers, method, body)
        except urllib.error.HTTPError as exc:
            raise _api_error(exc, url) from exc
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Kisi request to {url} failed: {exc.reason}") from exc
        return response.body

    # --- entity streams: groups / users / locks -------------------------------

    def _fetch_collection(
        self,
        collection: _Collection,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Page the whole collection, keeping records inside ``[start, end)``."""
        spec = collection.spec
        rows: list[dict[str, Any]] = []
        offset = 0
        while True:
            query = urllib.parse.urlencode(
                {"limit": collection.page_size, "offset": offset}
            )
            url = f"{_BASE_URL}/{collection.path}?{query}"
            body = self._request(url, headers)
            records = _decode_records(body, url)
            _require_declared_columns(spec, records, url)
            rows.extend(_window_rows(spec, records, url, start, end))
            if len(records) < collection.page_size:
                return rows  # short page: the collection is exhausted
            if offset + collection.page_size > _MAX_OFFSET:
                raise KisiAPIError(
                    f"Kisi API offset ceiling reached for stream {spec.name!r}: a full "
                    f"page returned at offset {offset} and {_MAX_OFFSET} is the maximum "
                    f"offset of {_BASE_URL}/{collection.path}; refusing to truncate — "
                    "narrow the collection (for example with place_id) or raise the "
                    "ceiling with the vendor",
                    endpoint=url,
                )
            offset += collection.page_size

    # --- events: event sets, polling, cursor pages ----------------------------

    def _fetch_events(
        self,
        spec: StreamSpec,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
        *,
        depth: int,
    ) -> list[dict[str, Any]]:
        """Create one event set for the window, poll it, then page by cursor."""
        if end - start > _MAX_INTERVAL:
            return self._split_events(spec, headers, start, end, depth=depth)
        interval = f"{start.isoformat()}/{end.isoformat()}"
        create_url = f"{_BASE_URL}/event_sets"
        payload = json.dumps({"event_set": {"interval": interval}}).encode()
        try:
            body = self._request(create_url, headers, method="POST", body=payload)
        except KisiAPIError as exc:
            if exc.status == 422:  # interval rejected by the API: split reactively
                return self._split_events(spec, headers, start, end, depth=depth)
            raise
        created = _decode_event_set(body, create_url)
        set_id = created["id"]
        self._await_finished(headers, str(set_id), created["status"], create_url)
        return self._event_pages(spec, headers, str(set_id), start, end)

    def _split_events(
        self,
        spec: StreamSpec,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
        *,
        depth: int,
    ) -> list[dict[str, Any]]:
        """Split the window at its midpoint and query each half separately.

        Sub-windows are half-open and the client-side check is exact, so an
        event on a split boundary lands in exactly one half.
        """
        if depth >= _MAX_SPLIT_DEPTH:
            raise KisiAPIError(
                f"Kisi event-set interval could not be honored for window "
                f"{start.isoformat()}..{end.isoformat()}: split depth {depth} exhausted "
                "without the API accepting the interval"
            )
        mid = start + (end - start) / 2
        if mid <= start or mid >= end:
            raise KisiAPIError(
                f"Kisi event-set interval rejected for a window too small to split: "
                f"{start.isoformat()}..{end.isoformat()}"
            )
        left = self._fetch_events(spec, headers, start, mid, depth=depth + 1)
        right = self._fetch_events(spec, headers, mid, end, depth=depth + 1)
        return left + right

    def _await_finished(
        self,
        headers: Mapping[str, str],
        set_id: str,
        status: str,
        create_url: str,
    ) -> None:
        """Poll ``GET /event_sets/{id}`` until the set reports ``finished``."""
        polls = 0
        while status != "finished":
            if status == "failed":
                raise KisiAPIError(
                    f"Kisi event set {set_id} reported status 'failed' for the window "
                    f"created by {create_url}; zero batches were emitted — re-run the "
                    "window to create a fresh event set",
                    endpoint=create_url,
                )
            if polls >= _MAX_POLLS:
                raise KisiAPIError(
                    f"Kisi event set {set_id} did not finish after {_MAX_POLLS} status "
                    "polls; re-run the window to create a fresh event set",
                    endpoint=f"{_BASE_URL}/event_sets/{set_id}",
                )
            if polls:  # a short fixed delay between polls, not before the first one
                time.sleep(_POLL_DELAY)
            polls += 1
            url = f"{_BASE_URL}/event_sets/{set_id}"
            body = self._request(url, headers)
            payload = _decode_event_set(body, url)
            status = str(payload["status"])

    def _event_pages(
        self,
        spec: StreamSpec,
        headers: Mapping[str, str],
        set_id: str,
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Follow the event set's cursor until it is null or a page is empty."""
        rows: list[dict[str, Any]] = []
        cursor: str | None = None
        while True:
            query: dict[str, str] = {"limit": str(_EVENT_PAGE_LIMIT)}
            if cursor is not None:
                query["cursor"] = cursor
            url = f"{_BASE_URL}/event_sets/{set_id}?{urllib.parse.urlencode(query)}"
            body = self._request(url, headers)
            events, cursor = _decode_event_page(body, url)
            _require_declared_columns(spec, events, url)
            rows.extend(_window_rows(spec, events, url, start, end))
            if not events or cursor is None:
                return rows


def _stdlib_transport(
    url: str, headers: Mapping[str, str], method: str, body: bytes | None
) -> TransportResponse:
    """Default transport: stdlib ``urllib``; HTTP/URL errors propagate to the caller."""
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    with urllib.request.urlopen(request, timeout=60) as response:
        return TransportResponse(body=response.read())


def _api_error(exc: urllib.error.HTTPError, url: str) -> KisiAPIError:
    """Translate one non-2xx response into an actionable ``KisiAPIError``."""
    try:
        raw = exc.read()
    except Exception:  # a drained/absent body still yields an actionable error
        raw = b""
    body = raw.decode("utf-8", errors="replace")
    snippet = body.strip()[:200]
    detail = f": {snippet}" if snippet else ""
    if exc.code in (401, 403):
        message = (
            f"Kisi authentication failed (status {exc.code}) for {url}{detail} — check "
            f"{_API_KEY_ENV}: keys can be missing or rotated, expire after 6 months of "
            "inactivity, and require organization admin/owner rights"
        )
    elif exc.code == 429:
        message = (
            f"Kisi rate limit exceeded (status 429) for {url}{detail} — documented "
            "limits: 5 requests per second per user (1 per second for "
            "POST /event_sets); no in-process retry is attempted, re-run the window"
        )
    else:
        message = f"Kisi API request failed (status {exc.code}) for {url}{detail}"
    return KisiAPIError(message, status=exc.code, endpoint=url, body=snippet)


def _decode_json(body: bytes, url: str) -> Any:
    try:
        return json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Kisi API response for {url} is not valid JSON: {exc}") from exc


def _decode_records(body: bytes, url: str) -> list[dict[str, Any]]:
    """Decode one collection page: a JSON array of record objects."""
    data = _decode_json(body, url)
    if not isinstance(data, list):
        raise ValueError(
            f"Kisi API response for {url} is not a JSON array of records "
            f"(got {type(data).__name__})"
        )
    records: list[dict[str, Any]] = []
    for item in data:
        if not isinstance(item, dict):
            raise ValueError(
                f"Kisi API response for {url} contains a non-object record entry "
                f"({type(item).__name__})"
            )
        records.append(cast(dict[str, Any], item))
    return records


def _decode_event_set(body: bytes, url: str) -> dict[str, Any]:
    """Decode an event-set object: must carry the set's ``id`` and ``status``."""
    data = _decode_json(body, url)
    if not isinstance(data, dict) or "id" not in data or "status" not in data:
        raise ValueError(
            f"Kisi API response for {url} is not an event set object with id and status"
        )
    return cast(dict[str, Any], data)


def _decode_event_page(
    body: bytes, url: str
) -> tuple[list[dict[str, Any]], str | None]:
    """Decode one event-set page: return ``(events, next cursor)``."""
    data = _decode_json(body, url)
    if not isinstance(data, dict):
        raise ValueError(
            f"Kisi API response for {url} is not an event set object "
            f"(got {type(data).__name__})"
        )
    events = data.get("events") or []
    if not isinstance(events, list):
        raise ValueError(
            f"Kisi API response for {url} does not contain a JSON array of events "
            f"(got {type(events).__name__})"
        )
    records: list[dict[str, Any]] = []
    for item in events:
        if not isinstance(item, dict):
            raise ValueError(
                f"Kisi API response for {url} contains a non-object event entry "
                f"({type(item).__name__})"
            )
        records.append(cast(dict[str, Any], item))
    cursor = data.get("cursor")
    if cursor is not None and not isinstance(cursor, str):
        raise ValueError(f"Kisi API response for {url} has a non-string cursor")
    return records, cursor


def _require_declared_columns(
    spec: StreamSpec, records: list[dict[str, Any]], url: str
) -> None:
    """Raise before any batch if a declared column is absent from every record."""
    if not records:
        return
    for column in spec.schema.names:
        if column == _PARTITION_COLUMN:
            continue  # derived locally from the window time field
        if not any(column in record for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared column {column!r} missing from "
                f"Kisi response for {url}"
            )


def _window_rows(
    spec: StreamSpec,
    records: list[dict[str, Any]],
    url: str,
    start: datetime,
    end: datetime,
) -> list[dict[str, Any]]:
    """Project records inside the exact half-open window onto declared columns."""
    rows: list[dict[str, Any]] = []
    for record in records:
        if record.get(_TIME_COLUMN) is None:
            continue  # a null window time excludes the record (SQL NULL semantics)
        created = _parse_timestamp(spec, record, _TIME_COLUMN, url)
        if not (start <= created < end):
            continue  # exact half-open filtering, independent of API inclusiveness
        rows.append(_project(spec, record, url, created))
    return rows


def _parse_timestamp(spec: StreamSpec, record: Mapping[str, Any], column: str, url: str) -> datetime:
    value = record[column]
    if not isinstance(value, str):
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} must be an ISO-8601 string, "
            f"got {type(value).__name__}"
        )
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    except ValueError as exc:
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} is not a valid ISO-8601 "
            f"timestamp: {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _project(
    spec: StreamSpec,
    record: Mapping[str, Any],
    url: str,
    created: datetime,
) -> dict[str, Any]:
    """Project one record onto exactly the declared columns (undeclared dropped)."""
    row: dict[str, Any] = {}
    for field in spec.schema:
        column = field.name
        if column == _PARTITION_COLUMN:
            row[column] = created.date()  # derived UTC partition column
            continue
        value = record.get(column)
        if value is None:
            row[column] = None  # JSON-absent ≡ SQL NULL at the record level
        elif column in _TIMESTAMP_COLUMNS:
            row[column] = _parse_timestamp(spec, record, column, url)
        else:
            row[column] = value
    return row


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)
