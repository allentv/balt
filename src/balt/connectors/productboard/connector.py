"""Productboard source connector: window-bounded streams over the REST API v2.

Endpoints: ``GET /v2/entities?type[]=feature&type[]=subfeature`` (the
``features`` stream), the same endpoint with ``type[]=product&type[]=component``
(``items``), and ``GET /v2/notes?createdFrom=&createdTo=`` (``notes``). Pages
are followed through the response's ``links.next`` cursor URL until it is
absent; cursors are used verbatim, never constructed or parsed.

Authentication: ``Authorization: Bearer <api-token>`` against the module
constant ``https://api.productboard.com/v2`` (v2 versioning lives in the URL).
The token comes from the constructor argument ``api_token`` or the
``BALT_PRODUCTBOARD_API_TOKEN`` environment variable; nothing is hardcoded.

Window semantics: ``features``/``items`` are windowed half-open on the
entity's ``updatedAt`` (the entities endpoint documents no time filter), and
``notes`` sends inclusive server bounds derived solely from the window
(``createdFrom``/``createdTo``) then applies the authoritative client-side
half-open check on ``createdAt``. The whole window is fetched before the
first batch is yielded, so a failed page can never emit partial results.

HTTP uses only the standard library (core stays pyarrow-only) behind an
injectable ``transport=`` seam. Every workspace-configured value travels as
one canonical-JSON ``fields`` column; schemas are declared in ``schemas.py``,
never introspected from the workspace.
"""

import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.productboard.schemas import FEATURES_SPEC, ITEMS_SPEC, NOTES_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "ProductboardAPIError",
    "ProductboardConnector",
    "ProductboardSettings",
    "Transport",
    "TransportResponse",
]

_TOKEN_ENV = "BALT_PRODUCTBOARD_API_TOKEN"
_BASE_URL = "https://api.productboard.com/v2"
_BATCH_ROWS = 10_000

#: Stream name -> entity types requested via ``type[]=`` on ``GET /v2/entities``
#: (the v2 API has no ``/items`` resource; "items" is product + component).
_ENTITY_TYPES: dict[str, tuple[str, ...]] = {
    "features": ("feature", "subfeature"),
    "items": ("product", "component"),
}

_SPEC_BY_NAME: dict[str, StreamSpec] = {
    spec.name: spec for spec in (FEATURES_SPEC, ITEMS_SPEC, NOTES_SPEC)
}

#: Declared column -> source key within one entity/note object.
_SOURCE_KEYS: dict[str, str] = {
    "id": "id",
    "type": "type",
    "created_at": "createdAt",
    "updated_at": "updatedAt",
    "fields": "fields",
}
_TIMESTAMP_COLUMNS = frozenset({"created_at", "updated_at"})
#: Column carrying the stream's window time (entities: updatedAt, notes: createdAt).
_WINDOW_COLUMN = {"notes": "created_at"}
_DEFAULT_WINDOW_COLUMN = "updated_at"


class ProductboardSettings(BaseSettings):
    """Environment-backed configuration for the Productboard connector.

    Loads directly from the ``BALT_PRODUCTBOARD_*`` environment variables with
    no arguments; each field description names its exact variable so IDEs
    surface the settings. The connector lets an explicit constructor argument
    win over this environment value.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_PRODUCTBOARD_")

    api_token: str | None = Field(
        default=None,
        description=(
            "Productboard personal access token sent as `Authorization: Bearer <token>`; "
            f"loaded from the {_TOKEN_ENV} environment variable."
        ),
    )


class ProductboardAPIError(Exception):
    """A non-2xx Productboard response; carries status, endpoint, and body context."""


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


class ProductboardConnector:
    """Extract the fixed-schema ``features``, ``items``, and ``notes`` streams.

    Configuration resolves constructor-first (``api_token``) with a fallback
    to the ``BALT_PRODUCTBOARD_API_TOKEN`` environment variable; a missing
    value raises naming the variable. ``transport=`` swaps the default stdlib
    HTTP implementation for a canned-response fake in tests.
    """

    name = "productboard"

    def __init__(
        self,
        api_token: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_token = api_token
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (FEATURES_SPEC, ITEMS_SPEC, NOTES_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        token = (
            self._api_token
            if self._api_token is not None
            else ProductboardSettings().api_token
        )
        if not token:
            raise ValueError(
                f"no Productboard API token: pass api_token=... to the constructor "
                f"or set {_TOKEN_ENV}"
            )
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        rows = self._fetch_window(spec, headers, start, end)
        if spec.name == "notes":
            # Notes come back newest-first; a total sort restores ascending
            # (created_at, id) order regardless of page boundaries.
            rows.sort(key=lambda row: (row["created_at"], row["id"]))
        else:
            rows.sort(key=lambda row: row["id"])
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _SPEC_BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_SPEC_BY_NAME)}"
            ) from None

    def _fetch_window(
        self,
        spec: StreamSpec,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        url: str | None = _initial_url(spec, start, end)
        rows: list[dict[str, Any]] = []
        while url is not None:
            body = self._request(url, headers)
            records, links = _decode_envelope(body, url)
            rows.extend(_project_page(spec, records, url, start, end))
            url = _next_link(links, url)
        return rows

    def _request(self, url: str, headers: Mapping[str, str]) -> str:
        """Fetch ``url`` through the transport seam; return a 2xx response's body."""
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Productboard request to {url} failed: {exc}") from exc
        if not 200 <= response.status < 300:
            raise _api_error(response, url)
        return response.body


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


def _initial_url(spec: StreamSpec, start: datetime, end: datetime) -> str:
    if spec.name == "notes":
        query = urllib.parse.urlencode(
            {"createdFrom": start.isoformat(), "createdTo": end.isoformat()}
        )
        return f"{_BASE_URL}/notes?{query}"
    types = _ENTITY_TYPES[spec.name]
    query = urllib.parse.urlencode({"type[]": list(types)}, doseq=True)
    return f"{_BASE_URL}/entities?{query}"


def _decode_envelope(body: str, url: str) -> tuple[list[dict[str, Any]], Mapping[str, Any]]:
    """Decode one response: return ``(data records, links)`` of the documented envelope."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Productboard API response for {url} is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise ValueError(
            f"Productboard API response for {url} is not the documented "
            f"{{'data': [...], 'links': {{...}}}} envelope "
            f"(got {type(payload).__name__})"
        )
    links = payload.get("links") or {}
    if not isinstance(links, dict):
        raise ValueError(
            f"Productboard API response for {url} has a non-object 'links' member "
            f"({type(links).__name__})"
        )
    records: list[dict[str, Any]] = []
    for item in payload["data"]:
        if not isinstance(item, dict):
            raise ValueError(
                f"Productboard API response for {url} contains a non-object record entry "
                f"({type(item).__name__})"
            )
        records.append(dict(item))
    return records, links


def _next_link(links: Mapping[str, Any], url: str) -> str | None:
    """Follow the cursor URL from ``links.next`` verbatim until it is absent."""
    next_url = links.get("next")
    if next_url is None:
        return None
    if not isinstance(next_url, str):
        raise ValueError(
            f"Productboard API response for {url} has a non-string 'links.next' member "
            f"({type(next_url).__name__})"
        )
    return next_url


def _require_declared_columns(spec: StreamSpec, records: list[dict[str, Any]], url: str) -> None:
    """Raise before any batch if a declared column is absent from every record of a page."""
    if not records:
        return
    for column, source in _SOURCE_KEYS.items():
        if not any(source in record for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared column {column!r} missing from "
                f"Productboard response for {url}"
            )


def _project_page(
    spec: StreamSpec,
    records: list[dict[str, Any]],
    url: str,
    start: datetime,
    end: datetime,
) -> list[dict[str, Any]]:
    """Project one page onto exactly the declared rows inside the half-open window."""
    _require_declared_columns(spec, records, url)
    window_source = _SOURCE_KEYS[_WINDOW_COLUMN.get(spec.name, _DEFAULT_WINDOW_COLUMN)]
    rows: list[dict[str, Any]] = []
    for record in records:
        when = _instant(record.get(window_source))
        if when is None or not (start <= when < end):
            continue  # exact half-open filtering, authoritative over server bounds
        rows.append(_project(spec, record, when))
    return rows


def _instant(value: Any) -> datetime | None:
    """ISO-8601 instant -> UTC datetime; null/non-string/unparsable -> None."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _canonical_json(value: Any) -> str | None:
    """Serialize workspace-configured fields as canonical JSON (null -> NULL)."""
    if value is None:
        return None
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _project(spec: StreamSpec, record: Mapping[str, Any], window_time: datetime) -> dict[str, Any]:
    """Project one record onto exactly the declared columns (undeclared fields dropped)."""
    row: dict[str, Any] = {}
    for column, source in _SOURCE_KEYS.items():
        if column == "fields":
            row[column] = _canonical_json(record.get(source))
        elif column in _TIMESTAMP_COLUMNS:
            row[column] = _instant(record.get(source))
        else:
            value = record.get(source)
            row[column] = None if value is None else str(value)
    row["event_date"] = window_time.date()  # derived UTC partition column
    return row


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _api_error(response: TransportResponse, url: str) -> ProductboardAPIError:
    snippet = " ".join(response.body.split())[:200]
    detail = f": {snippet}" if snippet else ""
    if response.status in (401, 403):
        return ProductboardAPIError(
            f"Productboard authentication failed (status {response.status}) for {url}{detail}; "
            f"check {_TOKEN_ENV} — the token may be missing, expired, or lack the "
            "entities:read/notes:read scopes"
        )
    if response.status == 429:
        return ProductboardAPIError(
            f"Productboard API rate limited the request (status 429) for {url}{detail}; "
            "no in-process retry is attempted — the orchestrator owns backoff"
        )
    return ProductboardAPIError(
        f"Productboard API request failed (status {response.status}) for {url}{detail}"
    )
