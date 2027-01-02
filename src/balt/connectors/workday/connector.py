"""Workday source connector: window-bounded streams from a RaaS custom report.

Endpoint: a single ``GET <report_url>?format=json`` per extract — the tenant's
Workday HCM custom report published through Reports-as-a-Service (RaaS).
Workday returns the whole report in one response (documented as a single
downloadable file with no paging parameters), so the connector issues one
request, parses the response's ``Report_Entry`` array, re-checks every row
against the half-open ``[start, end)`` window on ``Hire_Date`` client-side,
sorts by ``(Hire_Date, Employee_ID)``, and emits 10,000-row batches.

Authentication: HTTP Basic on every request with Integration System User
(ISU) credentials from constructor arguments (``report_url``, ``username``,
``password``) falling back to ``BALT_WORKDAY_REPORT_URL``,
``BALT_WORKDAY_USERNAME``, and ``BALT_WORKDAY_PASSWORD``; the report URL must
be an ``https`` URL. The report itself is the schema contract — no XSD,
metadata, or field-list introspection.

HTTP uses only the standard library behind an injectable ``transport=`` seam
(core stays pyarrow + pydantic-settings); tests never touch the network, and
the connector never retries in-process — the orchestrator re-runs the same
window, which stays idempotent.
"""

import base64
import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.workday.schemas import WORKERS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "Transport",
    "TransportResponse",
    "WorkdayAPIError",
    "WorkdayConnector",
    "WorkdaySettings",
]

_ENV_PREFIX = "BALT_WORKDAY_"
_REPORT_URL_ENV = _ENV_PREFIX + "REPORT_URL"
_USERNAME_ENV = _ENV_PREFIX + "USERNAME"
_PASSWORD_ENV = _ENV_PREFIX + "PASSWORD"
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"

_ENV_VARS = {
    "report_url": _REPORT_URL_ENV,
    "username": _USERNAME_ENV,
    "password": _PASSWORD_ENV,
}

#: Declared columns read straight from each ``Report_Entry`` object;
#: ``event_date`` is derived from ``Hire_Date`` and never read from the source.
_SOURCE_COLUMNS = tuple(name for name in WORKERS_SPEC.schema.names if name != _EVENT_DATE)
_HIRE_DATE = "Hire_Date"


class WorkdaySettings(BaseSettings):
    """Environment-backed configuration for the Workday connector.

    Loads directly from the ``BALT_WORKDAY_*`` environment variables with no
    arguments; each field description names its exact variable so IDEs surface
    the settings. The connector lets explicit constructor arguments win over
    these environment values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    report_url: str = Field(
        description=(
            "Full https report web-service (RaaS) URL copied from Web Services → "
            f"View URLs; loaded from the {_REPORT_URL_ENV} environment variable."
        ),
    )
    username: str = Field(
        description=(
            "Workday Integration System User (ISU) name sent as the HTTP Basic "
            f"username; loaded from the {_USERNAME_ENV} environment variable."
        ),
    )
    password: str = Field(
        description=(
            "Workday Integration System User (ISU) password sent as the HTTP Basic "
            f"password; loaded from the {_PASSWORD_ENV} environment variable."
        ),
    )


class WorkdayAPIError(Exception):
    """A non-2xx report response; carries status, endpoint, and actionable causes."""


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status code and body text."""

    status: int
    body: str


#: Seam for HTTP: one synchronous GET ``(url, headers) -> response``.
#: Connection-level failures raise ``urllib.error.URLError`` — the connector
#: translates that to a chained ``ConnectionError``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]

_BY_NAME: dict[str, StreamSpec] = {WORKERS_SPEC.name: WORKERS_SPEC}


class WorkdayConnector:
    """Extract the fixed-schema ``workers`` stream from a Workday RaaS report.

    Configuration resolves constructor-first (``report_url``, ``username``,
    ``password``) with a fallback to the ``BALT_WORKDAY_*`` environment
    variables; missing values and non-https URLs raise naming the variable.
    ``transport=`` swaps the default stdlib HTTP implementation for a
    canned-response fake in tests.
    """

    name = "workday"

    def __init__(
        self,
        report_url: str | None = None,
        username: str | None = None,
        password: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._report_url = report_url
        self._username = username
        self._password = password
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (WORKERS_SPEC,)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        report_url, username, password = self._config()
        url = _report_url_with_format(report_url)
        headers = {
            "Accept": "application/json",
            "Authorization": _basic_auth(username, password),
        }
        # The whole report is fetched and validated before the first batch is
        # yielded: a malformed body or drift error can never emit partial results.
        body = self._request(url, headers)
        entries = _decode_entries(body, url)
        _require_declared_columns(spec, entries, url)
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        rows: list[dict[str, Any]] = []
        for entry in entries:
            # Response-level checks run on the whole fetched array; windowing
            # only decides emission (design Decision 9).
            hired = _parse_hire_date(spec, entry)
            values = _validate_scalars(spec, entry)
            if hired is None or not (start <= hired < end):
                continue  # exact half-open filtering, independent of report-side filters
            row = dict(values)
            row[_HIRE_DATE] = hired
            row[_EVENT_DATE] = hired.date()  # derived UTC partition column
            rows.append(row)
        rows.sort(key=lambda row: (row[_HIRE_DATE], row["Employee_ID"] or ""))
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("report_url", self._report_url),
                ("username", self._username),
                ("password", self._password),
            )
            if value is not None
        }
        try:
            settings = WorkdaySettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        if urllib.parse.urlparse(settings.report_url).scheme != "https":
            raise ValueError(
                f"Workday report URL must be an https:// URL: pass report_url=... to "
                f"the constructor or set {_REPORT_URL_ENV} "
                f"(got {settings.report_url!r})"
            )
        return settings.report_url, settings.username, settings.password

    def _request(self, url: str, headers: Mapping[str, str]) -> str:
        """Fetch ``url`` through the transport seam; return a 2xx response's body."""
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Workday request to {url} failed: {exc}") from exc
        if not 200 <= response.status < 300:
            raise _status_error(response.status, url, response.body)
        return response.body


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_WORKDAY_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Workday configuration: {exc}")
    args = " or ".join(f"{field}=..." for field in missing)
    return ValueError(
        f"no Workday configuration: pass {args} to the constructor or "
        f"set {', '.join(variables)}"
    )


def _report_url_with_format(configured: str) -> str:
    """Ensure the request URL carries ``format=json``, preserving baked-in prompts.

    The existing query string is edited at the raw ``&``-split level so
    percent-encoded prompt parameters (e.g. ``Organization%21WID=…``) keep
    their exact bytes; a stale ``format`` parameter is replaced, not doubled.
    """
    parsed = urllib.parse.urlparse(configured)
    parts = [part for part in parsed.query.split("&") if part]
    if "format=json" in parts:
        return configured
    parts = [part for part in parts if not part.startswith("format=")]
    parts.append("format=json")
    return parsed._replace(query="&".join(parts)).geturl()


def _basic_auth(username: str, password: str) -> str:
    """``Basic base64(username:password)`` for the HTTP Basic Authorization header."""
    raw = f"{username}:{password}".encode()
    return "Basic " + base64.b64encode(raw).decode("ascii")


def _status_error(status: int, url: str, body: str) -> WorkdayAPIError:
    snippet = " ".join(body.split())[:200]
    detail = f"; {snippet}" if snippet else ""
    if status == 401:
        return WorkdayAPIError(
            f"Workday authentication failed (HTTP 401) for {url}: the Basic credentials "
            f"were rejected — wrong or rotated ISU username/password, a username missing "
            f"the @tenant suffix, or the report not shared with the ISU{detail}"
        )
    if status == 403:
        return WorkdayAPIError(
            f"Workday authorization failed (HTTP 403) for {url}: the ISU is "
            f"authenticated but not allowed to run this report — it is not shared with "
            f"the ISU or the ISU lacks the report's domain security{detail}"
        )
    return WorkdayAPIError(f"Workday report request failed: HTTP {status} from {url}{detail}")


def _decode_entries(body: str, url: str) -> list[dict[str, Any]]:
    """Decode one report response: require a JSON object carrying a ``Report_Entry`` array."""
    try:
        data = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Workday report response for {url} is not valid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError(
            f"Workday report response for {url} is not a JSON object "
            f"(got {type(data).__name__})"
        )
    if "Report_Entry" not in data:
        raise ValueError(
            f"Workday report response for {url} has no 'Report_Entry' array "
            f"(top-level keys: {sorted(data)})"
        )
    entries = data["Report_Entry"]
    if not isinstance(entries, list):
        raise ValueError(
            f"Workday report response for {url}: 'Report_Entry' is not a JSON array "
            f"(got {type(entries).__name__})"
        )
    decoded: list[dict[str, Any]] = []
    for item in entries:
        if not isinstance(item, dict):
            raise ValueError(
                f"Workday report response for {url} contains a non-object entry "
                f"({type(item).__name__})"
            )
        decoded.append(cast(dict[str, Any], item))
    return decoded


def _require_declared_columns(
    spec: StreamSpec, entries: list[dict[str, Any]], url: str
) -> None:
    """Raise before any batch if a declared column is absent from every response row."""
    if not entries:
        return
    for column in _SOURCE_COLUMNS:
        if not any(column in entry for entry in entries):
            raise ValueError(
                f"stream {spec.name!r}: declared column {column!r} missing from every "
                f"row of the Workday report response for {url}"
            )


def _parse_hire_date(spec: StreamSpec, entry: Mapping[str, Any]) -> datetime | None:
    """Parse ``Hire_Date`` as ISO-8601 UTC; ``None`` (absent or JSON null) excludes the row."""
    if _HIRE_DATE not in entry:
        return None
    value = entry[_HIRE_DATE]
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(
            f"stream {spec.name!r}: column {_HIRE_DATE!r} must be an ISO-8601 date or "
            f"timestamp string, got {type(value).__name__}"
        )
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(
            f"stream {spec.name!r}: column {_HIRE_DATE!r} is not a valid ISO-8601 "
            f"date or timestamp: {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)  # date-only (and naive) values at midnight UTC
    return parsed.astimezone(UTC)


def _validate_scalars(spec: StreamSpec, entry: Mapping[str, Any]) -> dict[str, Any]:
    """Check and coerce every non-time declared column; undeclared fields are dropped.

    An object or array where a scalar is declared raises naming stream and
    column; absent or JSON null becomes SQL NULL (Workday omits empty values).
    """
    values: dict[str, Any] = {}
    for column in _SOURCE_COLUMNS:
        if column == _HIRE_DATE:
            continue
        value = entry.get(column)
        if isinstance(value, (dict, list)):
            raise ValueError(
                f"stream {spec.name!r}: column {column!r} must hold a scalar, got "
                f"{type(value).__name__}"
            )
        values[column] = None if value is None else str(value)
    return values


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: one stdlib GET; HTTP errors return as status, URL errors propagate."""
    request = urllib.request.Request(url, headers=dict(headers))
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return TransportResponse(
                status=response.status,
                body=response.read().decode("utf-8", errors="replace"),
            )
    except urllib.error.HTTPError as exc:
        return TransportResponse(
            status=exc.code,
            body=exc.read().decode("utf-8", errors="replace"),
        )
