"""Google Search Console source connector: window-bounded search-analytics rows.

Queries the Search Analytics API endpoint::

    POST https://www.googleapis.com/webmasters/v3/sites/{siteUrl}/searchAnalytics/query

``startDate``/``endDate`` are derived from the ExtractWindow's
America/Los_Angeles calendar dates (both inclusive at the API), and the
half-open ``[start, end)`` interval is re-enforced client-side on each row's
PT date-bucket start. Rows are paged with ``rowLimit``/``startRow``, sorted
deterministically, and emitted as fixed-schema ``search_analytics`` batches.

Auth: OAuth2 bearer token (scope
``https://www.googleapis.com/auth/webmasters.readonly``) supplied via
constructor arguments or environment variables; token acquisition and
refresh happen outside the connector:

- ``BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL`` — property to query
  (``https://www.example.com/`` or ``sc-domain:example.com``)
- ``BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN`` — OAuth2 access token

HTTP is standard-library ``urllib`` behind the injectable ``transport=``
seam; Google API failures surface with the reported status, message, and
reason. See ``README.md`` for the endpoint mapping, quota behavior, and
environment variable reference.
"""

import json
import logging
from collections.abc import Callable, Iterator, Mapping
from datetime import date, datetime, time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.google_search_console.schemas import SEARCH_ANALYTICS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["GoogleSearchConsoleConnector", "GoogleSearchConsoleSettings"]

_BASE_URL = "https://www.googleapis.com/webmasters/v3"
_SITE_URL_ENV = "BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL"
_TOKEN_ENV = "BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN"
#: The API interprets startDate/endDate in this timezone; rows carry its
#: calendar-date buckets, so window bounds and bucket starts convert to it.
_PT = ZoneInfo("America/Los_Angeles")
#: Requested dimensions, index-aligned with the declared key columns below.
_DIMENSIONS: tuple[str, ...] = ("date", "query", "page", "country", "device")
_KEY_COLUMNS: tuple[str, ...] = ("event_date", "query", "page", "country", "device")
_EVENT_DATE_COLUMN = "event_date"
_METRICS: tuple[str, ...] = ("clicks", "impressions", "ctr", "position")
_ROW_LIMIT = 25_000  # API maximum rowLimit per request
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000

#: One synchronous HTTP call: ``(url, headers, body) -> response bytes``.
#: Non-2xx responses raise ``urllib.error.HTTPError``; connection-level
#: failures raise ``urllib.error.URLError`` — the connector translates both.
Transport = Callable[[str, Mapping[str, str], bytes], bytes]


class GoogleSearchConsoleSettings(BaseSettings):
    """Search Console configuration, loadable via ``GoogleSearchConsoleSettings()``.

    ``GoogleSearchConsoleSettings()`` reads the environment with no other
    arguments; the connector composes explicit constructor arguments on top
    (init values win over the environment). Every field description names its
    exact environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_GOOGLE_SEARCH_CONSOLE_")

    site_url: str = Field(
        min_length=1,
        description=(
            "Search Console property to query, percent-encoded into the request path "
            "(https://www.example.com/ or sc-domain:example.com); environment variable "
            "BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL."
        ),
    )
    access_token: str = Field(
        min_length=1,
        description=(
            "OAuth2 access token sent as 'Authorization: Bearer <token>' (scope "
            "https://www.googleapis.com/auth/webmasters.readonly); environment variable "
            "BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "site_url": ("site url", "site_url", _SITE_URL_ENV),
    "access_token": ("access token", "access_token", _TOKEN_ENV),
}


class GoogleSearchConsoleAPIError(Exception):
    """A failed Search Console API call: status, endpoint, message, and reason."""


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no Google Search Console {label}: "
            f"pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


def _stdlib_transport(url: str, headers: Mapping[str, str], body: bytes) -> bytes:
    """Default transport: one POST via ``urllib`` (HTTPError/URLError propagate)."""
    request = Request(url, data=body, headers=dict(headers), method="POST")
    with urlopen(request) as response:  # noqa: S310 - URL comes from connector config
        return response.read()


class GoogleSearchConsoleConnector:
    """Extract the fixed-schema ``search_analytics`` stream from Search Console.

    Streams are declared, never introspected: ``streams()`` carries the fixed
    ``search_analytics`` ``StreamSpec``. Credentials come from constructor
    arguments, falling back to ``BALT_GOOGLE_SEARCH_CONSOLE_*`` environment
    variables, and are resolved when ``extract()`` is called.
    """

    name = "google_search_console"

    def __init__(
        self,
        site_url: str | None = None,
        access_token: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._site_url = site_url
        self._access_token = access_token
        self._transport = transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (SEARCH_ANALYTICS_SPEC,)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        site_url, access_token = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        return _batches(transport, spec, site_url, access_token, window)

    def _resolve(self, stream: str) -> StreamSpec:
        if stream != SEARCH_ANALYTICS_SPEC.name:
            raise KeyError(
                f"unknown stream {stream!r}; "
                f"configured streams: {[SEARCH_ANALYTICS_SPEC.name]}"
            )
        return SEARCH_ANALYTICS_SPEC

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment.
        overrides: dict[str, str] = {}
        if self._site_url is not None:
            overrides["site_url"] = self._site_url
        if self._access_token is not None:
            overrides["access_token"] = self._access_token
        try:
            settings = GoogleSearchConsoleSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.site_url, settings.access_token


def _batches(
    transport: Transport,
    spec: StreamSpec,
    site_url: str,
    access_token: str,
    window: ExtractWindow,
) -> Iterator[pa.RecordBatch]:
    """Collect every page of the window, then emit sorted batches of 10,000 rows."""
    rows = _collect(transport, spec, site_url, access_token, window)
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _collect(
    transport: Transport,
    spec: StreamSpec,
    site_url: str,
    access_token: str,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Fetch every page, enforce ``[start, end)`` on bucket starts, sort ascending."""
    url = _query_url(site_url)
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json",
    }
    # The API reads startDate/endDate as America/Los_Angeles calendar dates,
    # both inclusive; startDate <= endDate always holds because start < end.
    start_date = window.start.astimezone(_PT).date().isoformat()
    end_date = window.end.astimezone(_PT).date().isoformat()
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    start_row = 0
    while True:
        body = json.dumps(
            {
                "startDate": start_date,
                "endDate": end_date,
                "dimensions": list(_DIMENSIONS),
                "rowLimit": _ROW_LIMIT,
                "startRow": start_row,
            }
        ).encode()
        page = _decode_page(_send(transport, url, headers, body), url, spec)
        for record in page:
            row = _parse_row(spec, record, seen)
            # Exact half-open re-check: a PT day starts 7-8 hours after UTC
            # midnight, and the API's endDate is inclusive, so assignment is
            # decided by whether the bucket start instant falls in [start, end).
            bucket = datetime.combine(row[_EVENT_DATE_COLUMN], time.min, tzinfo=_PT)
            if window.start <= bucket < window.end:
                rows.append(row)
        if len(page) < _ROW_LIMIT:
            break
        start_row += _ROW_LIMIT
    # Every declared field must have appeared in some response row; `seen` is
    # empty only for a genuinely empty window, which is not drift.
    for name in spec.schema.names:
        if seen and name not in seen:
            raise ValueError(
                f"stream {spec.name!r}: declared field {name!r} missing from every row "
                "of the response; the source schema has drifted (field dropped or renamed?)"
            )
    rows.sort(key=_order)
    return rows


def _query_url(site_url: str) -> str:
    """Endpoint with the property percent-encoded into ``sites/{siteUrl}``."""
    return f"{_BASE_URL}/sites/{quote(site_url, safe='')}/searchAnalytics/query"


def _decode_page(raw: bytes, url: str, spec: StreamSpec) -> list[Any]:
    """Decode one 200 response into its list of raw row objects."""
    try:
        payload = json.loads(raw)
    except ValueError as exc:
        raise ValueError(
            f"search analytics response from {url} is not valid JSON: {exc}"
        ) from exc
    if not isinstance(payload, dict):
        raise ValueError(
            f"search analytics response from {url} must be a JSON object, "
            f"got {type(payload).__name__}"
        )
    rows = payload.get("rows")
    if rows is None:
        return []  # the API omits `rows` when the window matches nothing
    if not isinstance(rows, list):
        raise ValueError(f"search analytics response from {url} has no 'rows' list")
    return rows


def _parse_row(spec: StreamSpec, record: Any, seen: set[str]) -> dict[str, Any]:
    """Project one response row onto exactly the declared columns (spec-driven)."""
    if not isinstance(record, dict):
        raise ValueError(
            f"stream {spec.name!r}: expected a JSON object row, got {type(record).__name__}"
        )
    keys = record.get("keys")
    if not isinstance(keys, list):
        raise ValueError(
            f"stream {spec.name!r}: row has no 'keys' array matching the declared "
            f"dimensions {list(_DIMENSIONS)}; the response shape has drifted"
        )
    if len(keys) != len(_DIMENSIONS):
        if len(keys) < len(_DIMENSIONS):
            problem = f"missing dimension {_DIMENSIONS[len(keys)]!r}"
        else:
            problem = f"entries beyond dimension {_DIMENSIONS[-1]!r}"
        raise ValueError(
            f"stream {spec.name!r}: row keys {keys!r} are misaligned with the declared "
            f"dimensions {list(_DIMENSIONS)} ({problem})"
        )
    row: dict[str, Any] = {}
    for column, value in zip(_KEY_COLUMNS, keys, strict=True):
        row[column] = _parse_date(spec, value) if column == _EVENT_DATE_COLUMN else value
    seen.update(_KEY_COLUMNS)
    for name in _METRICS:
        if name not in record:
            row[name] = None  # record-level sparsity is not schema drift
            continue
        seen.add(name)
        row[name] = _coerce(spec, name, record[name])
    return row


def _parse_date(spec: StreamSpec, value: Any) -> date:
    """Parse the ``date`` dimension (``YYYY-MM-DD``) or fail naming it."""
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError as exc:
            raise ValueError(
                f"stream {spec.name!r}: dimension 'date' has an unparseable date {value!r}"
            ) from exc
    raise ValueError(
        f"stream {spec.name!r}: dimension 'date' must carry a YYYY-MM-DD value, "
        f"got {value!r}"
    )


def _coerce(spec: StreamSpec, name: str, value: Any) -> Any:
    """Convert one metric to the declared float64, or fail naming the field."""
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"stream {spec.name!r}: field {name!r} is not numeric: {value!r}"
        ) from exc


def _order(row: dict[str, Any]) -> tuple[tuple[bool, Any], ...]:
    """Ascending (event_date, query, page, country, device); NULLs sort first."""
    return tuple(
        (value is None, value)
        for value in (
            row[_EVENT_DATE_COLUMN],
            row["query"],
            row["page"],
            row["country"],
            row["device"],
        )
    )


def _send(transport: Transport, url: str, headers: Mapping[str, str], body: bytes) -> bytes:
    """One transport call with Search Console-aware error translation."""
    try:
        return transport(url, headers, body)
    except HTTPError as exc:
        raise _api_error(exc, url) from exc
    except URLError as exc:
        raise ConnectionError(
            f"search analytics query {url} could not be reached: {exc.reason}"
        ) from exc


def _api_error(exc: HTTPError, url: str) -> GoogleSearchConsoleAPIError:
    """Translate a non-2xx response: Google's error body, else a raw snippet."""
    body = _error_body(exc)
    context = f"search analytics query POST {url} failed with HTTP {exc.code} {exc.reason}"
    try:
        payload = json.loads(body)
    except ValueError:
        payload = None
    error = payload.get("error") if isinstance(payload, dict) else None
    if not isinstance(error, dict):
        snippet = " ".join(body.split())[:200]
        detail = f"error body is not JSON: {snippet}" if snippet else "error body is empty"
        return GoogleSearchConsoleAPIError(f"{context}: {detail}")
    reasons = [
        str(entry.get("reason"))
        for entry in (error.get("errors") or [])
        if isinstance(entry, dict) and entry.get("reason")
    ]
    parts: list[str] = []
    if error.get("message"):
        parts.append(str(error["message"]))
    if error.get("status") is not None:
        parts.append(f"Google status {error['status']}")
    if reasons:
        parts.append(f"reason {', '.join(reasons)}")
    if not parts:
        parts.append(f"error payload {json.dumps(error)[:200]}")
    return GoogleSearchConsoleAPIError(f"{context}: {'; '.join(parts)}")


def _error_body(exc: HTTPError) -> str:
    """The error response body, when ``urllib`` captured one."""
    fp = getattr(exc, "fp", None)
    raw = fp.read() if fp is not None else b""
    return raw.decode("utf-8", errors="replace")
