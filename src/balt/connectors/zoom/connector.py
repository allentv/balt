"""Zoom source connector: window-bounded users, meetings, and recordings.

Extracts three fixed streams from the Zoom REST API: account users
(``GET /users``), meeting definitions (``GET /users/{userId}/meetings`` with
``type=scheduled``, for every active account user), and cloud recording
metadata (``GET /users/{userId}/recordings``, one row per recording file, for
every active account user). Requests authenticate with
``Authorization: Bearer <access_token>``; the token comes from the
``access_token`` constructor argument or ``BALT_ZOOM_ACCESS_TOKEN`` via the
``ZoomSettings`` ``pydantic-settings`` class, and the connector never mints,
refreshes, or stores OAuth tokens itself. HTTP uses the standard library
(``urllib``) behind an injectable ``transport=`` seam, so core stays
pyarrow-only and tests never touch the network.

Bounds derive solely from ``ExtractWindow`` (never wall clock) and are
enforced half-open ``[start, end)`` client-side on each stream's time column
(``created_at`` for users/meetings, ``recording_start`` for recordings) —
the users and meetings endpoints have no creation-time filter at all. The
recordings endpoint filters by date only (maximum one month per request), so
the window is sliced into non-overlapping yyyy-mm-dd ``from``/``to`` day
ranges derived from the window alone, with the exact half-open boundary
re-checked client-side and rows deduplicated by
``(recording_start, uuid, recording_type, file_type)``. Every endpoint's
``next_page_token`` is followed to exhaustion at ``page_size=300``.

``extract()`` is a plain function: it fetches, parses, validates, sorts, and
batches eagerly before returning, so any failure — config, HTTP status,
malformed payload, missing declared field, unparseable timestamp — raises
with zero batches emitted. Ordering is deterministic per stream
(``(created_at, id)`` for users, ``(created_at, user_id, id)`` for meetings,
``(recording_start, uuid, recording_type, file_type)`` for recordings), so
re-extraction of an unchanged window is byte-identical.
"""

import json
import logging
import re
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

from balt.connectors.zoom.schemas import (
    ZOOM_MEETINGS_SPEC,
    ZOOM_RECORDINGS_SPEC,
    ZOOM_USERS_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["Transport", "TransportResponse", "ZoomConnector", "ZoomSettings"]

_BASE_URL = "https://api.zoom.us/v2"
_ACCESS_TOKEN_ENV = "BALT_ZOOM_ACCESS_TOKEN"
# The documented maximum page size for the users/meetings/recordings endpoints.
_PAGE_SIZE = "300"
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
# Columns derived by the connector rather than copied from the response.
_DERIVED_COLUMNS = frozenset({"event_date"})
# Meeting-context keys flattened into every recordings row.
_RECORDING_CONTEXT_KEYS = ("uuid", "host_id", "topic", "start_time", "duration")


class ZoomSettings(BaseSettings):
    """Environment configuration for the Zoom connector, loadable via ``ZoomSettings()``.

    Every field description names its ``BALT_ZOOM_*`` environment variable so
    the class surfaces the exact variable in IDEs; explicit ``ZoomConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_ZOOM_")

    access_token: str = Field(
        description=(
            "Zoom OAuth access token sent as 'Authorization: Bearer <token>' on every "
            f"request; the connector never mints or refreshes it (environment variable: "
            f"{_ACCESS_TOKEN_ENV})."
        )
    )


_ENV_VARS = {"access_token": _ACCESS_TOKEN_ENV}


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
    ZOOM_USERS_SPEC.name: ZOOM_USERS_SPEC,
    ZOOM_MEETINGS_SPEC.name: ZOOM_MEETINGS_SPEC,
    ZOOM_RECORDINGS_SPEC.name: ZOOM_RECORDINGS_SPEC,
}

# Deterministic total order per stream (design.md Decision 8); the identity
# tuple doubles as the tie-breaker. Tie-breakers are stringified so a record
# with a NULL identity still sorts instead of raising a TypeError, and the
# order stays a pure function of the source data.
_SORT_KEYS: dict[str, Callable[[dict[str, Any]], tuple[Any, ...]]] = {
    "users": lambda row: (row["created_at"], str(row["id"])),
    "meetings": lambda row: (row["created_at"], str(row["user_id"]), str(row["id"])),
    "recordings": lambda row: (
        row["recording_start"],
        str(row["uuid"]),
        str(row["recording_type"]),
        str(row["file_type"]),
    ),
}


class ZoomConnector:
    """Extract window-bounded users, meetings, and recordings from Zoom.

    Three fixed streams (``users``, ``meetings``, ``recordings``) are declared
    up front from the ``ZOOM_*_SPEC`` constants. Configuration is the OAuth
    access token via ``access_token=`` or ``BALT_ZOOM_ACCESS_TOKEN``;
    ``transport`` swaps the stdlib HTTP call for a test double.
    """

    name = "zoom"

    def __init__(
        self,
        *,
        access_token: str | None = None,
        transport: Transport | None = None,
    ) -> None:
        self._access_token = access_token
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (ZOOM_USERS_SPEC, ZOOM_MEETINGS_SPEC, ZOOM_RECORDINGS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        # A plain function, not a generator (design.md Decision 7): every fetch,
        # validation, and batch happens before returning, so a failed request or
        # a drift violation raises with zero batches emitted — even if the caller
        # never iterates the result.
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        headers = {
            "Authorization": f"Bearer {self._token()}",
            "Accept": "application/json",
        }
        if spec.name == ZOOM_USERS_SPEC.name:
            records = self._collect_users(headers)
            time_column = "created_at"
        elif spec.name == ZOOM_MEETINGS_SPEC.name:
            records = self._collect_meetings(headers)
            time_column = "created_at"
        else:
            records = self._collect_recordings(headers, window)
            time_column = "recording_start"
        rows = _project(spec, records, window, time_column)
        if spec.name == ZOOM_RECORDINGS_SPEC.name:
            rows = _deduplicate(rows, _SORT_KEYS[spec.name])
        rows.sort(key=_SORT_KEYS[spec.name])
        batches = [
            pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)
            for offset in range(0, len(rows), _BATCH_ROWS)
        ]
        return iter(batches)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _token(self) -> str:
        # Explicit constructor argument wins over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = (
            {} if self._access_token is None else {"access_token": self._access_token}
        )
        try:
            settings = ZoomSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.access_token

    # --- collection (phase 1: fetch every page before anything is emitted) ---

    def _collect_users(self, headers: dict[str, str]) -> list[dict[str, Any]]:
        pages = self._walk(
            "/users", headers, {"page_size": _PAGE_SIZE, "status": "active"}, "users"
        )
        return [record for _, record in pages]

    def _collect_meetings(self, headers: dict[str, str]) -> list[dict[str, Any]]:
        records: list[dict[str, Any]] = []
        for user in self._collect_users(headers):
            user_id = str(user["id"])
            path = f"/users/{urllib.parse.quote(user_id, safe='')}/meetings"
            params = {"page_size": _PAGE_SIZE, "type": "scheduled"}
            for _, meeting in self._walk(path, headers, params, "meetings"):
                records.append({**meeting, "user_id": user["id"]})
        return records

    def _collect_recordings(
        self, headers: dict[str, str], window: ExtractWindow
    ) -> list[dict[str, Any]]:
        records: list[dict[str, Any]] = []
        for user in self._collect_users(headers):
            user_id = str(user["id"])
            path = f"/users/{urllib.parse.quote(user_id, safe='')}/recordings"
            for first_day, last_day in _date_ranges(window):
                params = {"page_size": _PAGE_SIZE, "from": first_day, "to": last_day}
                for url, meeting in self._walk(path, headers, params, "meetings"):
                    files = meeting.get("recording_files")
                    if not isinstance(files, list) or not all(
                        isinstance(item, dict) for item in files
                    ):
                        raise ValueError(
                            f"Zoom response from {url} is not the expected JSON object "
                            f"with a 'recording_files' list"
                        )
                    context = {
                        key: meeting[key]
                        for key in _RECORDING_CONTEXT_KEYS
                        if key in meeting
                    }
                    records.extend({**context, **file} for file in files)
        return records

    def _walk(
        self, path: str, headers: dict[str, str], params: dict[str, str], key: str
    ) -> list[tuple[str, dict[str, Any]]]:
        """Fetch every page of the ``key`` list under ``params``, following ``next_page_token``.

        Each record is paired with the URL it came from so later validation
        errors can name the failing endpoint.
        """
        collected: list[tuple[str, dict[str, Any]]] = []
        query = dict(params)
        while True:
            url, payload = self._get(path, headers, query)
            records = payload.get(key)
            if not isinstance(records, list) or not all(
                isinstance(item, dict) for item in records
            ):
                raise ValueError(
                    f"Zoom response from {url} is not the expected JSON object "
                    f"with a {key!r} list"
                )
            collected.extend((url, record) for record in records)
            next_token = payload.get("next_page_token")
            if not next_token:
                return collected
            # Repeat identical parameters plus the token (tokens expire after
            # 15 minutes, irrelevant inside one extract).
            query = {**params, "next_page_token": str(next_token)}

    def _get(
        self, path: str, headers: dict[str, str], params: dict[str, str]
    ) -> tuple[str, dict[str, Any]]:
        url = f"{_BASE_URL}{path}?{urllib.parse.urlencode(params)}"
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Zoom request to {url} failed: {exc}") from exc
        if response.status in (401, 403):
            raise PermissionError(
                f"Zoom request rejected: HTTP {response.status} from {url}; check "
                f"{_ACCESS_TOKEN_ENV}; {_error_context(response.body)}"
            )
        if not 200 <= response.status < 300:
            raise RuntimeError(
                f"Zoom request failed: HTTP {response.status} from {url}; "
                f"{_error_context(response.body)}"
            )
        try:
            payload = json.loads(response.body)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Zoom returned malformed JSON from {url}: {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError(f"Zoom response from {url} is not the expected JSON object")
        return url, payload


# --- projection (phase 2: validate, then order and batch) ---------------------


def _project(
    spec: StreamSpec,
    records: list[dict[str, Any]],
    window: ExtractWindow,
    time_column: str,
) -> list[dict[str, Any]]:
    """Project raw response records onto ``spec.schema`` with an exact ``[start, end)`` filter.

    Every record is parsed first: a missing or unparseable ``time_column``
    raises naming the stream and the record's identity, and each declared
    column that no record carried raises naming the stream and the field —
    both before any batch can be emitted. A column absent from only some
    records is record-level sparsity and emits NULL.
    """
    rows: list[dict[str, Any]] = []
    for record in records:
        identity = _identity(record)
        row: dict[str, Any] = {}
        for column in spec.schema.names:
            if column in _DERIVED_COLUMNS:
                continue
            value = record.get(column, _MISSING)
            if value is _MISSING or value is None:
                if column == time_column:
                    raise ValueError(
                        f"stream {spec.name!r}: record {identity!r} is missing required "
                        f"timestamp {column!r}"
                    )
                row[column] = None
                continue
            field_type = spec.schema.field(column).type
            if isinstance(field_type, pa.TimestampType):
                row[column] = _parse_timestamp(value, spec.name, column, identity)
            elif field_type == pa.int64():
                row[column] = _integer(value, spec.name, column)
            elif isinstance(value, str):
                row[column] = value
            else:
                raise ValueError(
                    f"stream {spec.name!r}: field {column!r} expected a string, "
                    f"got {type(value).__name__}"
                )
        timestamp = row[time_column]
        if window.start <= timestamp < window.end:
            row["event_date"] = timestamp.date()
            rows.append(row)
    if records:
        seen: set[str] = set()
        for record in records:
            seen.update(record)
        for column in spec.schema.names:
            if column not in _DERIVED_COLUMNS and column not in seen:
                raise ValueError(
                    f"stream {spec.name!r}: declared field {column!r} is missing from "
                    f"the Zoom response (dropped or renamed?)"
                )
    return rows


def _deduplicate(
    rows: list[dict[str, Any]], key_of: Callable[[dict[str, Any]], tuple[Any, ...]]
) -> list[dict[str, Any]]:
    """Emit each recordings identity tuple once (design.md Decision 5)."""
    seen: set[tuple[Any, ...]] = set()
    unique: list[dict[str, Any]] = []
    for row in rows:
        key = key_of(row)
        if key in seen:
            continue
        seen.add(key)
        unique.append(row)
    return unique


def _identity(record: Mapping[str, Any]) -> str:
    """A record's stable identity for error messages: its ``id`` or ``uuid``."""
    for key in ("id", "uuid"):
        value = record.get(key)
        if value is not None:
            return str(value)
    return "<unknown>"


def _integer(value: Any, stream: str, column: str) -> int:
    if isinstance(value, bool):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected an integer, "
            f"got {type(value).__name__}"
        )
    if isinstance(value, int):
        return value
    # file_size is documented as a JSON number; accept integral floats.
    if isinstance(value, float) and value.is_integer():
        return int(value)
    raise ValueError(
        f"stream {stream!r}: field {column!r} expected an integer, "
        f"got {type(value).__name__}"
    )


def _parse_timestamp(value: Any, stream: str, column: str, identity: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: record {identity!r} field {column!r} expected an "
            f"ISO 8601 timestamp, got {type(value).__name__}"
        )
    text = value.strip()
    if text[-1:] in ("Z", "z"):
        text = text[:-1] + "+00:00"
    text = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", text)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: record {identity!r} has an unparseable {column!r} "
            f"value {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _date_ranges(window: ExtractWindow) -> Iterator[tuple[str, str]]:
    """Slice ``window`` into non-overlapping yyyy-mm-dd ``from``/``to`` day ranges.

    Each range stays within one calendar month (the API's documented maximum)
    and the ranges jointly cover every day the half-open window touches —
    derived from ``window`` alone, never the wall clock. The exact half-open
    boundary is still re-checked client-side per row, and rows are
    deduplicated by identity, so inclusive-looking day bounds cannot duplicate
    or drop output.
    """
    first = window.start.astimezone(UTC).date()
    last = (window.end.astimezone(UTC) - timedelta(microseconds=1)).date()
    day = first
    while day <= last:
        next_month = (day.replace(day=28) + timedelta(days=4)).replace(day=1)
        chunk_end = min(next_month - timedelta(days=1), last)
        yield day.isoformat(), chunk_end.isoformat()
        day = chunk_end + timedelta(days=1)


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_ZOOM_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Zoom configuration: {exc}")
    override = "pass access_token=... to the constructor or "
    return ValueError(f"no Zoom configuration: {override}set {', '.join(variables)}")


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


def _error_context(body: str) -> str:
    """The response body's Zoom ``message``/``reason``/``errorCode``, falling back to a snippet."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        payload = None
    parts: list[str] = []
    if isinstance(payload, dict):
        for key in ("message", "reason"):
            value = payload.get(key)
            if value:
                parts.append(f"{key}: {value}")
        error_code = payload.get("errorCode")
        if error_code is not None:
            parts.append(f"errorCode: {error_code}")
    if not parts:
        snippet = " ".join(body.split())[:200]
        if snippet:
            parts.append(snippet)
    return "; ".join(parts)
