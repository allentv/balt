"""SafetyCulture (Mitti) source connector: window-bounded inspection metadata.

Fetches inspection metadata from the SafetyCulture data feed with
``GET {base_url}/feed/inspections`` — the long-term host is Mitti's
``https://api.mitti.com`` (the ``api.safetyculture.io`` alias still works) —
passing ``modified_after=start`` and ``modified_before=end`` as RFC 3339
instants derived solely from the ``ExtractWindow``, plus ``archived=both``
and ``completed=both`` so archived and in-progress inspections are never
silently dropped by the API defaults. Subsequent pages are requested via the
``metadata.next_page`` path exactly as returned (joined onto the configured
host, never re-encoded) until it is ``null``.

Requests authenticate with ``Authorization: Bearer <token>``; the token
comes from the constructor's ``api_token`` argument or the
``BALT_SAFETYCULTURE_API_TOKEN`` environment variable, and the base URL from
``base_url`` or ``BALT_SAFETYCULTURE_BASE_URL`` (default
``https://api.mitti.com``) — credentials are never hardcoded.

HTTP uses the standard library (``urllib.request``) behind an injectable
``transport=`` constructor seam, so core stays pyarrow-only and tests never
touch the network. Projection follows the ``stream-schema-projection``
capability: only declared fields are parsed, undeclared feed fields
(``document_no``, ``web_report_link``, …) are dropped, and a declared field
absent from a successful response raises before any batch is emitted.
Because the feed does not document its ``modified_after``/``modified_before``
boundary inclusivity, every inspection's parsed ``modified_at`` is re-checked
against the half-open ``[start, end)`` window: ``== start`` is kept,
``== end`` is dropped. Pages are collected, sorted by ``modified_at``
ascending with ``inspection_id`` as the tie-breaker, and emitted in batches
of 10,000 for deterministic reruns.
"""

import json
import logging
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.safetyculture.schemas import INSPECTIONS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "SafetyCultureApiError",
    "SafetyCultureConnector",
    "SafetyCultureSettings",
    "Transport",
    "TransportResponse",
]

_TOKEN_ENV = "BALT_SAFETYCULTURE_API_TOKEN"
_BASE_URL_ENV = "BALT_SAFETYCULTURE_BASE_URL"
_DEFAULT_BASE_URL = "https://api.mitti.com"
_FEED_PATH = "/feed/inspections"
_BATCH_ROWS = 10_000
_WINDOW_FIELD = "modified_at"
_TIMESTAMP_COLUMNS = frozenset({"created_at", "modified_at", "date_completed", "conducted_on"})
_MISSING_TOKEN = (
    f"no SafetyCulture API token: pass api_token=... to the constructor or set {_TOKEN_ENV}"
)

# Declared schema column -> feed row field; undeclared feed fields are never read.
_FIELD_MAP: dict[str, str] = {
    "inspection_id": "id",
    "name": "name",
    "archived": "archived",
    "owner_id": "owner_id",
    "owner_name": "owner_name",
    "author_id": "author_id",
    "author_name": "author_name",
    "template_id": "template_id",
    "template_name": "template_name",
    "score": "score",
    "max_score": "max_score",
    "score_percentage": "score_percentage",
    "duration": "duration",
    "created_at": "created_at",
    "modified_at": "modified_at",
    "date_completed": "date_completed",
    "conducted_on": "conducted_on",
    "location": "location",
}


class SafetyCultureSettings(BaseSettings):
    """Environment configuration for the SafetyCulture connector, ``BALT_SAFETYCULTURE_*``.

    ``SafetyCultureSettings()`` reads the environment directly with no other
    arguments; each field's description names its exact variable so IDEs
    surface the setting where operators configure integrations.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_SAFETYCULTURE_")

    api_token: str = Field(
        description=(
            "SafetyCulture (Mitti) API token sent as 'Authorization: Bearer <token>' "
            f"on every feed request (environment variable: {_TOKEN_ENV})."
        ),
    )
    base_url: str = Field(
        default=_DEFAULT_BASE_URL,
        description=(
            "Feed base URL, e.g. https://api.mitti.com or the legacy "
            f"https://api.safetyculture.io alias (environment variable: {_BASE_URL_ENV}; "
            f"default {_DEFAULT_BASE_URL})."
        ),
    )


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, headers, and body text."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


Transport = Callable[[str, Mapping[str, str]], TransportResponse]
"""Performs one GET ``url`` with ``headers`` and returns the full response."""


class SafetyCultureApiError(Exception):
    """A failed feed response; carries status, endpoint, and the reported message."""


_BY_NAME: dict[str, StreamSpec] = {"inspections": INSPECTIONS_SPEC}


class SafetyCultureConnector:
    """Extract window-bounded inspection metadata from the SafetyCulture feed.

    One fixed stream (``inspections``) is read from
    ``GET {base_url}/feed/inspections``. Configuration comes from
    ``api_token``/``base_url`` falling back to the ``BALT_SAFETYCULTURE_*``
    environment variables (base URL defaulting to ``https://api.mitti.com``);
    ``transport`` swaps the stdlib HTTP call for a test double.
    """

    name = "safetyculture"

    def __init__(
        self,
        api_token: str | None = None,
        base_url: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_token = api_token
        self._base_url = base_url
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(_BY_NAME.values())

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        token, base_url = self._config()
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        # Every page is fetched and validated before the first batch exists:
        # a failed page anywhere in the pagination raises with zero batches.
        rows: list[dict[str, Any]] = []
        for page in self._fetch_pages(base_url, headers, window):
            rows.extend(_page_rows(page, spec, start, end))
        rows.sort(key=lambda row: (row[_WINDOW_FIELD], row["inspection_id"] or ""))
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
            for name, value in (("api_token", self._api_token), ("base_url", self._base_url))
            if value is not None
        }
        try:
            settings = SafetyCultureSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        if not settings.api_token:
            raise ValueError(_MISSING_TOKEN)
        return settings.api_token, settings.base_url.rstrip("/")

    def _fetch_pages(
        self, base_url: str, headers: Mapping[str, str], window: ExtractWindow
    ) -> Iterator[list[dict[str, Any]]]:
        """Yield each page's inspections, following ``metadata.next_page`` verbatim."""
        url = _first_request_url(base_url, window)
        while True:
            payload = self._fetch(url, headers)
            yield list(payload["data"])
            next_page = payload["metadata"].get("next_page")
            if not next_page:
                return
            if not isinstance(next_page, str):
                raise _malformed(
                    url,
                    f"metadata.next_page must be a path or null, got {type(next_page).__name__}",
                )
            url = _join_next_page(base_url, next_page)

    def _fetch(self, url: str, headers: Mapping[str, str]) -> dict[str, Any]:
        try:
            response = self._transport(url, headers)
        except urllib.error.URLError as exc:
            raise ConnectionError(f"safetyculture feed request to {url} failed: {exc}") from exc
        if not 200 <= response.status < 300:
            raise _http_error(response, url)
        payload = _decode(response.body, url)
        if not isinstance(payload, dict):
            raise _malformed(
                url,
                f"expected a JSON object with 'metadata' and 'data', got {type(payload).__name__}",
            )
        if "metadata" not in payload or "data" not in payload:
            # The vendor's documented failure shape: {"code", "message", "details"}.
            if "code" in payload and "message" in payload:
                raise SafetyCultureApiError(
                    f"safetyculture feed request to {url} returned an API error: "
                    f"code={payload['code']!r}, message={payload['message']!r}"
                )
            raise _malformed(url, "expected an object with 'metadata' and 'data'")
        metadata = payload["metadata"]
        data = payload["data"]
        if not isinstance(metadata, dict) or not isinstance(data, list):
            raise _malformed(url, "'metadata' must be an object and 'data' an array")
        if not all(isinstance(inspection, dict) for inspection in data):
            raise _malformed(url, "'data' must contain inspection objects")
        return payload


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: one stdlib GET; HTTP errors fold into the response."""
    request = urllib.request.Request(url, headers=dict(headers), method="GET")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return TransportResponse(
                status=response.status,
                body=response.read().decode("utf-8", errors="replace"),
                headers=dict(response.headers),
            )
    except urllib.error.HTTPError as exc:
        return TransportResponse(
            status=exc.code,
            body=exc.read().decode("utf-8", errors="replace"),
            headers=dict(exc.headers) if exc.headers else {},
        )


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_SAFETYCULTURE_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    if "api_token" in missing:
        return ValueError(_MISSING_TOKEN)
    return ValueError(f"invalid SafetyCulture configuration: {exc}")


def _first_request_url(base_url: str, window: ExtractWindow) -> str:
    """Build the window's first feed URL: RFC 3339 bounds plus inclusion flags."""
    params = {
        "modified_after": _rfc3339(window.start),
        "modified_before": _rfc3339(window.end),
        "archived": "both",
        "completed": "both",
    }
    return f"{base_url}{_FEED_PATH}?{urllib.parse.urlencode(params)}"


def _rfc3339(moment: datetime) -> str:
    """Format a UTC instant as RFC 3339 with a ``Z`` suffix, lossless to the microsecond."""
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _join_next_page(base_url: str, next_page: str) -> str:
    """Join the feed's ``next_page`` path onto the base URL's origin, verbatim."""
    if urllib.parse.urlsplit(next_page).scheme:
        return next_page
    if not next_page.startswith("/"):
        next_page = "/" + next_page
    origin = urllib.parse.urlsplit(base_url)
    return f"{origin.scheme}://{origin.netloc}{next_page}"


def _http_error(response: TransportResponse, url: str) -> SafetyCultureApiError:
    """Build an actionable error for a non-2xx feed response."""
    detail = _error_detail(response.body)
    hint = ""
    if response.status in (401, 403):
        hint = f" (invalid or expired token: pass api_token=... or set {_TOKEN_ENV})"
    elif response.status == 429:
        rate_limit = ", ".join(
            f"{name}={value}"
            for name in ("x-ratelimit-limit", "x-ratelimit-remaining", "x-ratelimit-reset")
            if (value := _header(response.headers, name)) is not None
        )
        if rate_limit:
            hint = f" (rate limited: {rate_limit}; not auto-retried)"
    return SafetyCultureApiError(
        f"safetyculture feed request to {url} failed: HTTP {response.status}: {detail}{hint}"
    )


def _error_detail(body: str) -> str:
    """The ``{"code", "message", "details"}`` report when present, else a body snippet."""
    try:
        parsed = json.loads(body)
    except ValueError:
        parsed = None
    if isinstance(parsed, dict) and parsed.get("message"):
        code = parsed.get("code")
        prefix = f"code={code!r}, " if code is not None else ""
        return f"{prefix}message={parsed['message']!r}"
    return " ".join(body.split())[:200] or "empty response body"


def _header(headers: Mapping[str, str], name: str) -> str | None:
    """Case-insensitive response-header lookup."""
    for key, value in headers.items():
        if key.lower() == name.lower():
            return value
    return None


def _decode(body: str, url: str) -> Any:
    try:
        return json.loads(body)
    except ValueError as exc:
        raise _malformed(url, f"body is not valid JSON: {exc}") from exc


def _malformed(url: str, detail: str) -> ValueError:
    return ValueError(f"safetyculture feed response from {url} is malformed: {detail}")


def _page_rows(
    page: list[dict[str, Any]], spec: StreamSpec, start: datetime, end: datetime
) -> list[dict[str, Any]]:
    """Project one feed page onto the declared schema with an exact ``[start, end)`` filter."""
    # Schema drift: a declared field absent from every inspection of a
    # successful response raises before any row is buffered.
    for column, source in _FIELD_MAP.items():
        if page and all(source not in inspection for inspection in page):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} (source field {source!r}) "
                f"is missing from every inspection in a successful feed response"
            )
    rows: list[dict[str, Any]] = []
    for inspection in page:
        row: dict[str, Any] = {}
        for column, source in _FIELD_MAP.items():
            value = inspection.get(source)
            if column in _TIMESTAMP_COLUMNS:
                row[column] = _parse_timestamp(value, spec.name, column)
            else:
                row[column] = value
        modified = row[_WINDOW_FIELD]
        if modified is None:
            raise ValueError(
                f"stream {spec.name!r}: declared window field {_WINDOW_FIELD!r} is null on an "
                f"inspection (inspection_id={row['inspection_id']!r}); the half-open "
                f"[start, end) filter cannot be applied"
            )
        # The feed does not document boundary inclusivity: decide it here.
        if start <= modified < end:
            row["event_date"] = modified.date()
            rows.append(row)
    return rows


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime | None:
    """Parse an RFC 3339 value as a UTC datetime; ``None`` stays ``None`` (sparse)."""
    if value is None:
        return None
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
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _batches(rows: list[dict[str, Any]], schema: pa.Schema) -> list[pa.RecordBatch]:
    return [
        pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=schema)
        for offset in range(0, len(rows), _BATCH_ROWS)
    ]
