"""Intercom source connector: window-bounded conversation streams from the search API.

Extracts from ``POST https://api.intercom.io/conversations/search`` with an
``AND`` query of ``updated_at >= start`` and ``updated_at < end`` (UNIX
seconds), sorted ``ascending`` by ``updated_at``, cursor-paginated with
``pagination.starting_after`` until ``pages.next.starting_after`` is absent or
a page's first conversation already sits at or beyond the window end.
Requests authenticate with ``Authorization: Bearer <access token>`` and pin
the ``Intercom-Version: 2.19`` header. The token comes from the constructor's
``token`` argument or the ``BALT_INTERCOM_ACCESS_TOKEN`` environment variable;
the regional API host comes from ``base_url``/``BALT_INTERCOM_BASE_URL``
(default ``https://api.intercom.io``; EU/AU workspaces use
``https://api.eu.intercom.io``/``https://api.au.intercom.io``). Neither is
ever hardcoded.

HTTP uses the standard library (``urllib.request``) behind an injectable
``transport=`` constructor seam, so core stays pyarrow-only and tests never
touch the network. ``GET /conversations`` (list) has no time filter and no
sort parameter, so the search endpoint is the window surface; because its
filters are second-granularity, the request sends superset bounds (floor for
``>= start``, ceil for ``< end``) and every parsed ``updated_at`` is
re-checked against the exact half-open ``[start, end)`` window (``== start``
kept, ``== end`` dropped). Projection is spec-driven per the
``stream-schema-projection`` capability: only declared fields are parsed,
undeclared payloads (``custom_attributes``, ``source.body``, ...) are
dropped, a declared field missing from the response raises before any batch
is emitted, and rows are buffered, deduplicated by ``id``, and emitted
ordered by ``(updated_at, id)`` ascending in batches of 10,000 for
deterministic reruns.
"""

import json
import logging
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.intercom.schemas import CONVERSATIONS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["IntercomConnector", "IntercomSettings", "Transport"]

_TOKEN_ENV = "BALT_INTERCOM_ACCESS_TOKEN"
_BASE_URL_ENV = "BALT_INTERCOM_BASE_URL"
_SEARCH_PATH = "/conversations/search"
_DEFAULT_BASE_URL = "https://api.intercom.io"
# Latest version in Intercom's published OpenAPI bundle; pinning freezes
# request/response behavior, upgrades are deliberate connector changes.
_API_VERSION = "2.19"
# Documented maximum page size for the search endpoint.
_PAGE_SIZE = 150
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

#: One synchronous HTTP call: ``(url, headers, body) -> (status, body)``.
Transport = Callable[[str, dict[str, str], str], tuple[int, str]]


class IntercomSettings(BaseSettings):
    """Environment configuration for the Intercom connector, loadable via ``IntercomSettings()``.

    Every field description names its ``BALT_INTERCOM_*`` environment variable
    so the class surfaces the exact variable in IDEs; explicit
    ``IntercomConnector`` constructor arguments take precedence over these
    environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_INTERCOM_")

    access_token: str = Field(
        description=(
            "Intercom access token sent as 'Authorization: Bearer <token>' on "
            f"every request (environment variable: {_TOKEN_ENV})."
        )
    )
    base_url: str = Field(
        default=_DEFAULT_BASE_URL,
        description=(
            "Intercom API base URL, e.g. https://api.eu.intercom.io for EU "
            f"workspaces or https://api.au.intercom.io for AU (environment "
            f"variable: {_BASE_URL_ENV})."
        ),
    )


# Declared column -> dotted path inside one conversation object (plus the
# derived ``event_date``); undeclared payloads are never read.
_FIELD_MAP: dict[str, str] = {
    "id": "id",
    "created_at": "created_at",
    "updated_at": "updated_at",
    "state": "state",
    "open": "open",
    "read": "read",
    "priority": "priority",
    "title": "title",
    "admin_assignee_id": "admin_assignee_id",
    "team_assignee_id": "team_assignee_id",
    "source_type": "source.type",
    "contact_ids": "contacts.contacts",
    "waiting_since": "waiting_since",
    "snoozed_until": "snoozed_until",
}
_TIMESTAMP_COLUMNS = frozenset({"created_at", "updated_at", "waiting_since", "snoozed_until"})
_MISSING = object()

_BY_NAME: dict[str, StreamSpec] = {CONVERSATIONS_SPEC.name: CONVERSATIONS_SPEC}


class IntercomConnector:
    """Extract window-bounded conversation streams from Intercom's search API.

    One fixed stream (``conversations``) is declared up front from
    ``CONVERSATIONS_SPEC``. Configuration comes from ``token``/``base_url``
    falling back to the ``BALT_INTERCOM_*`` environment variables;
    ``transport`` swaps the stdlib HTTP call for a test double.
    """

    name = "intercom"

    def __init__(
        self,
        token: str | None = None,
        base_url: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._token = token
        self._base_url = base_url
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (CONVERSATIONS_SPEC,)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        token, base_url = self._config()
        endpoint = base_url.rstrip("/") + _SEARCH_PATH
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Intercom-Version": _API_VERSION,
        }
        # Fetch every page, then project, filter, and order — errors on any
        # page or on the payload shape raise before a single batch is built.
        conversations = _fetch_conversations(self._transport, endpoint, headers, spec.name, window)
        rows = _project(conversations, spec, window)
        return iter(_batches(rows, spec.schema))

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (("access_token", self._token), ("base_url", self._base_url))
            if value is not None
        }
        try:
            settings = IntercomSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.access_token, settings.base_url


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_INTERCOM_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    if "access_token" in missing:
        return ValueError(
            f"no Intercom configuration: pass token=... to the constructor or set {_TOKEN_ENV}"
        )
    return ValueError(f"invalid Intercom configuration: {exc}")


def _stdlib_transport(url: str, headers: dict[str, str], body: str) -> tuple[int, str]:
    """Default transport: one stdlib POST returning ``(status, body)``."""
    request = urllib.request.Request(
        url, data=body.encode("utf-8"), headers=headers, method="POST"
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, response.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def _fetch_conversations(
    transport: Transport,
    endpoint: str,
    headers: dict[str, str],
    stream: str,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Page through ``conversations/search`` until the cursor ends or the window does."""
    conversations: dict[str, Any] = {}
    cursor: str | None = None
    while True:
        body = _request_body(window, cursor)
        try:
            status, text = transport(endpoint, dict(headers), body)
        except OSError as exc:
            raise ConnectionError(f"intercom request to {endpoint} failed: {exc}") from exc
        payload = _payload(status, text, endpoint)
        page = payload["conversations"]
        if not all(isinstance(item, dict) for item in page):
            raise _malformed(endpoint, "'conversations' must contain only objects")
        for conversation in page:
            identifier = _lookup(conversation, "id")
            if identifier is _MISSING or identifier is None:
                raise _missing_field(stream, "id")
            conversations.setdefault(str(identifier), conversation)
        if not page:
            break
        first_updated = _lookup(page[0], "updated_at")
        if first_updated is not _MISSING and _at_or_after(first_updated, window.end):
            break  # ascending sort: nothing after the page's first item is in-window
        cursor = _next_cursor(payload, endpoint)
        if cursor is None:
            break
    return list(conversations.values())


def _request_body(window: ExtractWindow, cursor: str | None) -> str:
    """The search body: half-open ``updated_at`` AND filters, ascending sort, cursor page."""
    body: dict[str, Any] = {
        "query": {
            "operator": "AND",
            "value": [
                {
                    "field": "updated_at",
                    "operator": ">=",
                    "value": str(_epoch_floor(window.start)),
                },
                {
                    "field": "updated_at",
                    "operator": "<",
                    "value": str(_epoch_ceil(window.end)),
                },
            ],
        },
        "sort": {"field": "updated_at", "order": "ascending"},
        "pagination": {"per_page": _PAGE_SIZE},
    }
    if cursor is not None:
        body["pagination"]["starting_after"] = cursor
    return json.dumps(body)


def _epoch_floor(moment: datetime) -> int:
    """UNIX seconds at or before ``moment`` — a superset-low server filter bound."""
    return _micros(moment) // 1_000_000


def _epoch_ceil(moment: datetime) -> int:
    """UNIX seconds at or after ``moment`` — a superset-high server filter bound."""
    return -(-_micros(moment) // 1_000_000)


def _micros(moment: datetime) -> int:
    """Exact epoch microseconds of a tz-aware datetime (no float rounding)."""
    delta = moment - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _at_or_after(value: Any, moment: datetime) -> bool:
    """Whether a UNIX-second timestamp is at or after ``moment`` (unparseable → False)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return _EPOCH + timedelta(seconds=value) >= moment


def _payload(status: int, text: str, endpoint: str) -> dict[str, Any]:
    """One response: raise on non-2xx or unexpected shapes, else the parsed object."""
    if not 200 <= status < 300:
        detail = _error_detail(text)
        if status == 401:
            raise PermissionError(
                f"intercom authentication failed: HTTP {status} from {endpoint}: {detail}; "
                f"check {_TOKEN_ENV} or pass token=... to the constructor"
            )
        if status == 403:
            raise PermissionError(
                f"intercom access forbidden: HTTP {status} from {endpoint}: {detail}"
            )
        raise RuntimeError(f"intercom request failed: HTTP {status} from {endpoint}: {detail}")
    try:
        parsed = json.loads(text)
    except ValueError as exc:
        raise ValueError(f"intercom returned malformed JSON from {endpoint}: {exc}") from exc
    if not isinstance(parsed, dict) or not isinstance(parsed.get("conversations"), list):
        raise _malformed(endpoint, "expected a JSON object with a 'conversations' list")
    return parsed


def _error_detail(text: str) -> str:
    """The ``error.list`` code/message from an Intercom error body, else a body snippet."""
    try:
        payload = json.loads(text)
    except ValueError:
        payload = None
    if isinstance(payload, dict):
        errors = payload.get("errors")
        if isinstance(errors, list) and errors and isinstance(errors[0], dict):
            first = errors[0]
            code = first.get("code")
            message = first.get("message")
            if isinstance(code, str) and isinstance(message, str):
                return f"{code}: {message}"
            if isinstance(message, str):
                return message
            if isinstance(code, str):
                return code
    return " ".join(text.split())[:200]


def _next_cursor(payload: dict[str, Any], endpoint: str) -> str | None:
    """``pages.next.starting_after`` for the next request, or None on the last page."""
    pages = payload.get("pages")
    if pages is None:
        return None
    if not isinstance(pages, dict):
        raise _malformed(endpoint, "'pages' must be an object")
    following = pages.get("next")
    if not isinstance(following, dict):
        return None  # omitted on the last page
    cursor = following.get("starting_after")
    return None if cursor is None else str(cursor)


def _malformed(endpoint: str, detail: str) -> ValueError:
    return ValueError(
        f"intercom response from {endpoint} is not the expected JSON object: {detail}"
    )


def _missing_field(stream: str, field: str) -> ValueError:
    return ValueError(
        f"stream {stream!r}: Intercom response is missing the declared field {field!r}"
    )


def _project(
    conversations: list[dict[str, Any]], spec: StreamSpec, window: ExtractWindow
) -> list[dict[str, Any]]:
    """Project declared columns, filter to ``[start, end)``, order by ``(updated_at, id)``."""
    for column, path in _FIELD_MAP.items():
        if conversations and all(_lookup(conv, path) is _MISSING for conv in conversations):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} is missing from the "
                f"Intercom response (dropped or renamed?)"
            )
    rows: list[dict[str, Any]] = []
    for conversation in conversations:
        if _lookup(conversation, "updated_at") is _MISSING:
            raise _missing_field(spec.name, "updated_at")
        row = {column: _cell(conversation, column, spec.name) for column in _FIELD_MAP}
        updated_at = row["updated_at"]
        if not window.start <= updated_at < window.end:
            continue  # half-open [start, end): keep == start, drop == end
        row["event_date"] = updated_at.date()
        rows.append(row)
    rows.sort(key=lambda row: (row["updated_at"], row["id"]))
    return rows


def _cell(conversation: dict[str, Any], column: str, stream: str) -> Any:
    """One declared column from one conversation; absent resolves to NULL."""
    value = _lookup(conversation, _FIELD_MAP[column])
    if value is _MISSING:
        return None
    if column in _TIMESTAMP_COLUMNS:
        return None if value is None else _timestamp(value, stream, column)
    if column == "contact_ids":
        return None if value is None else _contact_ids(value, stream)
    return value


def _lookup(conversation: dict[str, Any], path: str) -> Any:
    """Resolve a dotted path in one conversation; ``_MISSING`` when a key is absent.

    A null ancestor (e.g. ``"source": null``) resolves to ``None`` — the field
    is present as null, not absent, so record-level nullability never counts
    as schema drift.
    """
    node: Any = conversation
    for part in path.split("."):
        if node is None:
            return None
        if not isinstance(node, dict) or part not in node:
            return _MISSING
        node = node[part]
    return node


def _timestamp(value: Any, stream: str, column: str) -> datetime:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected a UNIX timestamp, "
            f"got {type(value).__name__}"
        )
    return _EPOCH + timedelta(seconds=value)


def _contact_ids(value: Any, stream: str) -> list[str]:
    if not isinstance(value, list):
        raise ValueError(
            f"stream {stream!r}: field 'contact_ids' expected a list of contact objects, "
            f"got {type(value).__name__}"
        )
    identifiers: list[str] = []
    for item in value:
        if not isinstance(item, dict) or "id" not in item:
            raise ValueError(
                f"stream {stream!r}: field 'contact_ids' expected contact objects with an 'id'"
            )
        identifiers.append(str(item["id"]))
    return identifiers


def _batches(rows: list[dict[str, Any]], schema: pa.Schema) -> list[pa.RecordBatch]:
    return [
        pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=schema)
        for offset in range(0, len(rows), _BATCH_ROWS)
    ]
