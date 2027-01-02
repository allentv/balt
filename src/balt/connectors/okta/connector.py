"""Okta source connector: window-bounded ``users`` and ``logs`` streams.

Endpoints: ``GET /api/v1/users`` with a server-side
``search=created ge "…" and created lt "…"`` pre-filter (``limit=200``), and
``GET /api/v1/logs`` as a bounded System Log query (``since``/``until``,
``sortOrder=ASCENDING``, ``limit=1000``). Both pre-filters are widened by one
second on each side; membership is always decided client-side by the exact
half-open ``[start, end)`` check on the stream's immutable time field
(``created`` for users, ``published`` for logs).

Authentication: ``Authorization: SSWS <token>`` with the org's API token,
which comes from constructor arguments (``org_url``, ``api_token``) falling
back to the ``BALT_OKTA_ORG_URL`` and ``BALT_OKTA_API_TOKEN`` environment
variables; nothing is hardcoded. The org URL may appear with or without
scheme and with a trailing slash; requests always target
``https://<host>/api/v1/…``.

Pagination follows each response's ``Link: rel="next"`` value verbatim (Okta
warns against rebuilding cursor URLs) and stops when no next link is present.
The whole window is fetched before the first batch is yielded, rows are
sorted by ``(time field, id)``, and batches are fixed-size slices, so
reruns over an unchanged org are byte-identical.

HTTP uses only the standard library (core stays pyarrow-only) behind an
injectable ``transport=`` seam: non-2xx responses raise
``urllib.error.HTTPError``, connection failures raise
``urllib.error.URLError``, and the connector translates both into actionable
errors (401/403 naming the endpoint and required read scopes, 429 surfacing
``X-Rate-Limit-*`` verbatim plus ``E0000047``) with no in-process retry.
"""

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

from balt.connectors.okta.schemas import LOGS_SPEC, USERS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "OktaAPIError",
    "OktaConnector",
    "OktaSettings",
    "Transport",
    "TransportResponse",
]

_ENV_PREFIX = "BALT_OKTA_"
_ORG_URL_ENV = _ENV_PREFIX + "ORG_URL"
_API_TOKEN_ENV = _ENV_PREFIX + "API_TOKEN"
_BATCH_ROWS = 10_000
#: Server-side pre-filter widening: Okta's literals are millisecond-precise,
#: so one extra second on each side can only admit records the exact
#: client-side half-open check then discards — never drop a boundary record.
_WIDEN = timedelta(seconds=1)

#: Declared column -> source path within one record (nested keys are
#: flattened: ``("profile", "login")`` -> ``login``).
_SOURCE_PATHS: dict[str, tuple[tuple[str, tuple[str, ...]], ...]] = {
    "users": (
        ("id", ("id",)),
        ("status", ("status",)),
        ("created", ("created",)),
        ("activated", ("activated",)),
        ("statusChanged", ("statusChanged",)),
        ("lastUpdated", ("lastUpdated",)),
        ("login", ("profile", "login")),
        ("email", ("profile", "email")),
        ("firstName", ("profile", "firstName")),
        ("lastName", ("profile", "lastName")),
    ),
    "logs": (
        ("uuid", ("uuid",)),
        ("published", ("published",)),
        ("eventType", ("eventType",)),
        ("displayMessage", ("displayMessage",)),
        ("severity", ("severity",)),
        ("outcome_result", ("outcome", "result")),
        ("actor_id", ("actor", "id")),
        ("actor_type", ("actor", "type")),
        ("actor_alternate_id", ("actor", "alternateId")),
        ("actor_display_name", ("actor", "displayName")),
        ("client_ip", ("client", "ipAddress")),
    ),
}
#: Stream -> immutable window field (also the primary sort key).
_TIME_COLUMN = {"users": "created", "logs": "published"}
#: Stream -> tie-break sort key (``id`` for users, ``uuid`` for logs).
_ID_COLUMN = {"users": "id", "logs": "uuid"}
#: Stream -> Okta pagination page size.
_PAGE_LIMIT = {"users": "200", "logs": "1000"}
#: Stream -> read scope required on the corresponding endpoint.
_READ_SCOPE = {"users": "okta.users.read", "logs": "okta.logs.read"}
_TIMESTAMP_COLUMNS: dict[str, frozenset[str]] = {
    "users": frozenset({"created", "activated", "statusChanged", "lastUpdated"}),
    "logs": frozenset({"published"}),
}


class OktaSettings(BaseSettings):
    """Environment-backed configuration for the Okta connector.

    Loads directly from the ``BALT_OKTA_*`` environment variables with no
    arguments; each field description names its exact variable so IDEs surface
    the settings. The connector lets explicit constructor arguments win over
    these environment values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    org_url: str = Field(
        description=(
            "Okta org URL, e.g. https://dev-123.okta.com (with or without scheme "
            f"or trailing slash); loaded from the {_ORG_URL_ENV} environment variable."
        )
    )
    api_token: str = Field(
        description=(
            "Okta API token sent as `Authorization: SSWS <token>`; loaded "
            f"from the {_API_TOKEN_ENV} environment variable."
        )
    )


_ENV_VARS = {
    "org_url": _ORG_URL_ENV,
    "api_token": _API_TOKEN_ENV,
}


class OktaAPIError(Exception):
    """A non-2xx Okta response; carries status, endpoint, and actionable detail."""


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """Raw response surfaced by a transport: body plus the ``Link`` header."""

    body: bytes
    link: str | None = None


#: Seam for HTTP: takes ``(url, headers)`` and returns the raw response.
#: Non-2xx responses raise ``urllib.error.HTTPError``; connection-level
#: failures raise ``urllib.error.URLError`` — the connector translates both.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


class OktaConnector:
    """Extract the fixed-schema ``users`` and ``logs`` streams from Okta.

    Configuration resolves constructor-first (``org_url``, ``api_token``)
    with a fallback to the ``BALT_OKTA_*`` environment variables; missing
    values raise naming the variable. ``transport=`` swaps the default stdlib
    HTTP implementation for a canned-response fake in tests.
    """

    name = "okta"

    def __init__(
        self,
        org_url: str | None = None,
        api_token: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._org_url = org_url
        self._api_token = api_token
        self._transport = transport if transport is not None else _stdlib_transport
        self._streams = (USERS_SPEC, LOGS_SPEC)
        self._by_name = {spec.name: spec for spec in self._streams}

    def streams(self) -> tuple[StreamSpec, ...]:
        return self._streams

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        base, token = self._config()
        headers = {"Authorization": f"SSWS {token}", "Accept": "application/json"}
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        rows = self._fetch_window(spec, base, headers, start, end)
        time_column = _TIME_COLUMN[spec.name]
        id_column = _ID_COLUMN[spec.name]
        rows.sort(key=lambda row: (row[time_column], row[id_column]))
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("org_url", self._org_url),
                ("api_token", self._api_token),
            )
            if value is not None
        }
        try:
            settings = OktaSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return _org_base(settings.org_url), settings.api_token

    def _fetch_window(
        self,
        spec: StreamSpec,
        base: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Page through one time range via verbatim ``rel="next"`` links."""
        rows: list[dict[str, Any]] = []
        url: str | None = _first_page_url(spec.name, base, start, end)
        while url is not None:
            try:
                response = self._transport(url, headers)
            except urllib.error.HTTPError as exc:
                raise _api_error(exc, url) from exc
            except urllib.error.URLError as exc:
                raise ConnectionError(f"Okta request to {url} failed: {exc.reason}") from exc
            records = _decode_records(response.body, spec, url)
            _require_declared_fields(spec, records, url)
            time_column = _TIME_COLUMN[spec.name]
            for record in records:
                when = _parse_timestamp(spec, record, time_column, url)
                if when is None or not (start <= when < end):
                    continue  # exact half-open filtering, null window time excluded
                rows.append(_project(spec, record, url, when))
            url = _link_next(response.link)
        return rows


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: stdlib ``urllib``; HTTP/URL errors propagate to the caller."""
    request = urllib.request.Request(url, headers=dict(headers))
    with urllib.request.urlopen(request, timeout=30) as response:
        body = response.read()
        link = response.headers.get("Link")
    return TransportResponse(body=body, link=link)


def _org_base(org_url: str) -> str:
    """Normalize an org URL (scheme/trailing slash tolerated) to ``https://<host>/api/v1``."""
    host = org_url.strip()
    for scheme in ("https://", "http://"):
        if host.startswith(scheme):
            host = host[len(scheme) :]
            break
    host = host.strip("/")
    if not host:
        raise ValueError(
            f"invalid Okta org URL: set {_ORG_URL_ENV} (or pass org_url=...) to a "
            f"non-empty org host, got {org_url!r}"
        )
    return f"https://{host}/api/v1"


def _stamp(when: datetime) -> str:
    """Format a bound as Okta's ISO-8601 millisecond-precision UTC literal."""
    return when.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _first_page_url(stream: str, base: str, start: datetime, end: datetime) -> str:
    if stream == "users":
        search = (
            f'created ge "{_stamp(start - _WIDEN)}" and created lt "{_stamp(end + _WIDEN)}"'
        )
        query = urllib.parse.urlencode({"search": search, "limit": _PAGE_LIMIT[stream]})
        return f"{base}/users?{query}"
    query = urllib.parse.urlencode(
        {
            "since": _stamp(start - _WIDEN),
            "until": _stamp(end + _WIDEN),
            "sortOrder": "ASCENDING",
            "limit": _PAGE_LIMIT[stream],
        }
    )
    return f"{base}/logs?{query}"


def _link_next(link: str | None) -> str | None:
    """Extract the ``rel="next"`` target from a ``Link`` response header."""
    if not link:
        return None
    for item in link.split(","):
        parts = [part.strip() for part in item.split(";")]
        if len(parts) < 2 or not parts[0].startswith("<") or not parts[0].endswith(">"):
            continue
        if any(part.startswith("rel=") and "next" in part for part in parts[1:]):
            return parts[0][1:-1]
    return None


def _decode_records(body: bytes, spec: StreamSpec, url: str) -> list[dict[str, Any]]:
    try:
        data = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"Okta API response for stream {spec.name!r} at {url} is not valid JSON: {exc}"
        ) from exc
    if not isinstance(data, list):
        raise ValueError(
            f"Okta API response for stream {spec.name!r} at {url} is not a JSON array "
            f"(got {type(data).__name__})"
        )
    records: list[dict[str, Any]] = []
    for item in data:
        if not isinstance(item, dict):
            raise ValueError(
                f"Okta API response for stream {spec.name!r} at {url} contains a "
                f"non-object record entry ({type(item).__name__})"
            )
        records.append(cast(dict[str, Any], item))
    return records


def _dig(record: Mapping[str, Any], path: tuple[str, ...]) -> tuple[Any, bool]:
    """Walk a nested path; return ``(value, present)``.

    A null intermediate (e.g. ``"client": null``) is present with a null
    value; a missing key is absent.
    """
    node: Any = record
    for key in path:
        if node is None:
            return None, True
        if not isinstance(node, Mapping) or key not in node:
            return None, False
        node = node[key]
    return node, True


def _require_declared_fields(spec: StreamSpec, records: list[dict[str, Any]], url: str) -> None:
    """Raise before any batch if a declared field is absent from every record of a page."""
    if not records:
        return
    for column, path in _SOURCE_PATHS[spec.name]:
        if not any(_dig(record, path)[1] for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} missing from "
                f"Okta response for {url}"
            )


def _parse_timestamp(
    spec: StreamSpec, record: Mapping[str, Any], column: str, url: str
) -> datetime | None:
    """Parse a declared timestamp column; absent/null -> None, otherwise strict tz-aware UTC."""
    path = dict(_SOURCE_PATHS[spec.name])[column]
    value, present = _dig(record, path)
    if not present or value is None:
        return None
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
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} is not a timezone-aware "
            f"ISO-8601 timestamp: {value!r}"
        )
    return parsed.astimezone(UTC)


def _project(
    spec: StreamSpec, record: Mapping[str, Any], url: str, when: datetime
) -> dict[str, Any]:
    """Project one record onto exactly the declared columns (undeclared fields dropped)."""
    timestamp_columns = _TIMESTAMP_COLUMNS[spec.name]
    time_column = _TIME_COLUMN[spec.name]
    row: dict[str, Any] = {}
    for column, path in _SOURCE_PATHS[spec.name]:
        if column == time_column:
            row[column] = when
        elif column in timestamp_columns:
            row[column] = _parse_timestamp(spec, record, column, url)
        else:
            value, _present = _dig(record, path)
            row[column] = None if value is None else str(value)
    row["event_date"] = when.date()  # derived UTC partition column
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


def _header(exc: urllib.error.HTTPError, name: str) -> str:
    headers = exc.headers
    if headers is None:
        return "<absent>"
    value = headers.get(name)
    if value is None:
        value = headers.get(name.lower())
    return value if value is not None else "<absent>"


def _api_error(exc: urllib.error.HTTPError, url: str) -> OktaAPIError:
    snippet = _error_body(exc).strip()[:200]
    detail = f": {snippet}" if snippet else ""
    if exc.code == 429:
        return OktaAPIError(
            f"Okta rate limit exceeded (status 429) for {url}: "
            f"X-Rate-Limit-Limit: {_header(exc, 'X-Rate-Limit-Limit')}, "
            f"X-Rate-Limit-Remaining: {_header(exc, 'X-Rate-Limit-Remaining')}, "
            f"X-Rate-Limit-Reset: {_header(exc, 'X-Rate-Limit-Reset')} "
            f"(error E0000047); no in-process retry — re-run the same window{detail}"
        )
    if exc.code in (401, 403):
        scope = "okta.logs.read" if "/logs" in url else "okta.users.read"
        return OktaAPIError(
            f"Okta authentication failed (status {exc.code}) for {url}{detail}; the API "
            f"token must carry the {scope} scope (missing, rotated, or insufficiently "
            "granted token)"
        )
    return OktaAPIError(f"Okta API request failed (status {exc.code}) for {url}{detail}")


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_OKTA_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Okta configuration: {exc}")
    if len(missing) == 1:
        override = f"pass {missing[0]}=... to the constructor or "
    else:
        override = "pass org_url=/api_token= to the constructor or "
    return ValueError(f"no Okta configuration: {override}set {', '.join(variables)}")
