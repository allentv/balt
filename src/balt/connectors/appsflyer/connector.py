"""AppsFlyer source connector: window-bounded Pull API CSV reports over HTTP.

Two fixed-schema reports are read from the AppsFlyer Pull API:

- ``aggregates`` —
  ``GET https://hq.appsflyer.com/export/{app-id}/partners_by_date_report/v5``
  with inclusive ``from``/``to`` attribution dates (``yyyy-mm-dd``) covering
  the window's calendar days and ``timezone=UTC``; each row's ``Date`` is
  then re-checked client-side so only rows whose UTC midnight lies in the
  half-open ``[start, end)`` window are emitted (the boundary day is
  over-fetched, then excluded).
- ``installs`` —
  ``GET https://hq1.appsflyer.com/api/raw-data/export/app/{app-id}/installs_report/v5``
  with ``from`` = window start and ``to`` = window end rendered
  ``yyyy-mm-dd hh:mm:ss`` (``from`` inclusive, ``to`` exclusive per the
  raw-data KB), ``timezone=UTC``, and ``maximum_rows=1000000``; each row's
  ``Install Time`` is re-checked against ``[start, end)`` client-side
  regardless of how the API interprets the bounds.

Authentication is an AppsFlyer API V2.0 token sent as ``Authorization:
Bearer <token>`` on every request. Configuration comes from constructor
arguments falling back to the ``BALT_APPSFYER_APP_ID`` and
``BALT_APPSFYER_API_TOKEN`` environment variables through the
``pydantic-settings`` ``AppsflyerSettings`` class; no credential is ever
hardcoded. Bounds derive solely from ``ExtractWindow`` — never the wall
clock. Because AppsFlyer publishes no checksum on Pull API responses, every
response passes a structural integrity gate (HTTP status, non-CSV payload
detection, declared-column header check, ragged-row check, ``maximum_rows``
truncation check) before any batch can exist. HTTP uses the standard
library; tests inject a fake through the ``transport=`` constructor seam
instead of touching the network.
"""

import csv
import io
import logging
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any, cast
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.appsflyer.schemas import AGGREGATES_SPEC, INSTALLS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["AppsflyerConnector", "AppsflyerSettings", "Transport"]

_APP_ID_ENV = "BALT_APPSFYER_APP_ID"
_API_TOKEN_ENV = "BALT_APPSFYER_API_TOKEN"
_BATCH_ROWS = 10_000
_MAXIMUM_ROWS = 1_000_000
_EVENT_DATE = "event_date"

Transport = Callable[[str, Mapping[str, str]], tuple[int, bytes]]
"""Performs one GET ``url`` with ``headers`` and returns ``(status, raw body)``.

Connection-level failures raise ``urllib.error.URLError``; non-200 statuses
come back as status codes so they can be translated with context first.
"""


class AppsflyerSettings(BaseSettings):
    """AppsFlyer credentials loaded from the ``BALT_APPSFYER_*`` environment.

    ``AppsflyerSettings()`` reads the environment with no other arguments;
    the connector composes explicit constructor arguments on top (init values
    win over the environment). Every field description names its exact
    environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_APPSFYER_")

    app_id: str = Field(
        min_length=1,
        description=(
            "AppsFlyer app id used as the {app-id} path segment of both Pull API "
            f"report endpoints; environment variable {_APP_ID_ENV}."
        ),
    )
    api_token: str = Field(
        min_length=1,
        description=(
            "AppsFlyer API V2.0 token sent as 'Authorization: Bearer <token>' on "
            f"every report request; environment variable {_API_TOKEN_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "app_id": ("app id", "app_id", _APP_ID_ENV),
    "api_token": ("API token", "api_token", _API_TOKEN_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no AppsFlyer {label}: pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
    """Default transport: one stdlib GET returning ``(status, body)``."""
    request = Request(url, headers=dict(headers), method="GET")
    try:
        with urlopen(request, timeout=30) as response:  # noqa: S310 - URL from connector config
            return response.status, response.read()
    except HTTPError as exc:
        return exc.code, exc.read()


#: Declared column -> AppsFlyer CSV header label. ``event_date`` is derived
#: locally and never looked up in a header. Label drift against these maps is
#: caught by the header integrity gate (a missing label raises loudly).
_AGGREGATE_LABELS: Mapping[str, str] = {
    "date": "Date",
    "media_source": "Media Source (pid)",
    "campaign": "Campaign",
    "clicks": "Clicks",
    "installs": "Installs",
    "sessions": "Sessions",
    "loyal_users": "Loyal Users",
    "revenue": "Total revenue",
}

_INSTALLS_LABELS: Mapping[str, str] = {
    "install_time": "Install Time",
    "attributed_touch_type": "Attributed Touch Type",
    "attributed_touch_time": "Attributed Touch Time",
    "media_source": "Media Source",
    "campaign": "Campaign",
    "adset": "Adset",
    "ad": "Ad",
    "country_code": "Country Code",
    "region": "Region",
    "platform": "Platform",
    "device_type": "Device Type",
    "os_version": "OS Version",
    "app_version": "App Version",
    "appsflyer_id": "AppsFlyer ID",
    "advertising_id": "Advertising ID",
    "idfa": "IDFA",
    "customer_user_id": "Customer User ID",
    "is_retargeting": "Is Retargeting",
    "is_primary_attribution": "Is Primary Attribution",
}


@dataclass(frozen=True, slots=True)
class _Report:
    """One Pull API report: its spec, endpoint, CSV labels, and window column."""

    spec: StreamSpec
    endpoint: str  # URL template with an {app_id} path segment
    labels: Mapping[str, str]  # declared column -> CSV header label
    window_column: str  # column re-checked against the half-open window
    date_bounds: bool  # from/to as yyyy-mm-dd dates vs yyyy-mm-dd hh:mm:ss
    row_cap: bool  # send maximum_rows and treat a cap hit as truncation


_REPORTS: Mapping[str, _Report] = {
    "aggregates": _Report(
        spec=AGGREGATES_SPEC,
        endpoint="https://hq.appsflyer.com/export/{app_id}/partners_by_date_report/v5",
        labels=_AGGREGATE_LABELS,
        window_column="date",
        date_bounds=True,
        row_cap=False,
    ),
    "installs": _Report(
        spec=INSTALLS_SPEC,
        endpoint=(
            "https://hq1.appsflyer.com/api/raw-data/export/app/{app_id}/installs_report/v5"
        ),
        labels=_INSTALLS_LABELS,
        window_column="install_time",
        date_bounds=False,
        row_cap=True,
    ),
}


class AppsflyerConnector:
    """Extract window-bounded AppsFlyer aggregates and installs from the Pull API.

    Two fixed streams are declared up front (``aggregates`` and ``installs``).
    Credentials come from constructor arguments, falling back to the
    ``BALT_APPSFYER_*`` environment variables, and are resolved when
    ``extract()`` is called.
    """

    name = "appsflyer"

    def __init__(
        self,
        app_id: str | None = None,
        api_token: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._app_id = app_id
        self._api_token = api_token
        self._transport = transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(report.spec for report in _REPORTS.values())

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        report = self._resolve(stream)
        app_id, token = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        headers = {"Authorization": f"Bearer {token}"}
        url = _report_url(report, app_id, window)
        # The whole report is fetched, verified, parsed, and window-filtered
        # before the first batch: any failure raises here and can never emit
        # partial results.
        rows = _fetch_report(transport, url, headers, report, window, token, app_id)
        rows.sort(key=lambda row: _row_sort_key(report, row))
        return iter(_batches(rows, report.spec))

    def _resolve(self, stream: str) -> _Report:
        try:
            return _REPORTS[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_REPORTS)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; None means "not provided".
        overrides = {
            name: value
            for name, value in (("app_id", self._app_id), ("api_token", self._api_token))
            if value is not None
        }
        try:
            settings = AppsflyerSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.app_id, settings.api_token


def _report_url(report: _Report, app_id: str, window: ExtractWindow) -> str:
    """Build the report URL: window bounds rendered per endpoint, always UTC."""
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    if report.date_bounds:
        params = {
            "from": start.date().isoformat(),
            "to": end.date().isoformat(),
            "timezone": "UTC",
        }
    else:
        params = {
            "from": start.strftime("%Y-%m-%d %H:%M:%S"),
            "to": end.strftime("%Y-%m-%d %H:%M:%S"),
            "timezone": "UTC",
            "maximum_rows": str(_MAXIMUM_ROWS),
        }
    return f"{report.endpoint.format(app_id=app_id)}?{urlencode(params)}"


def _fetch_report(
    transport: Transport,
    url: str,
    headers: Mapping[str, str],
    report: _Report,
    window: ExtractWindow,
    token: str,
    app_id: str,
) -> list[dict[str, Any]]:
    """One pull: HTTP + integrity gate + parse + exact half-open window filter.

    Raises before returning on any failure, so the caller holds every row (or
    nothing) before the first batch is built.
    """
    stream = report.spec.name
    try:
        status, body = transport(url, headers)
    except URLError as exc:
        raise ConnectionError(
            f"appsflyer {stream} report request to {_redact(url, token)} "
            f"could not be reached: {exc.reason}"
        ) from exc
    if status != 200:
        raise _http_error(status, url, body, token, app_id, stream)
    text = _decode_csv(body, stream)
    _reject_non_csv(text, stream)
    reader = csv.DictReader(io.StringIO(text, newline=""))
    fieldnames = reader.fieldnames
    _check_header(fieldnames, report)
    raw_rows = _read_rows(reader, report, len(fieldnames or ()))
    if report.row_cap and len(raw_rows) == _MAXIMUM_ROWS:
        raise ValueError(
            f"stream {stream!r}: report contains exactly the requested "
            f"maximum_rows={_MAXIMUM_ROWS} row cap ({len(raw_rows)} rows); rows may be "
            f"missing — narrow the ExtractWindow so fewer rows match and retry"
        )
    rows: list[dict[str, Any]] = []
    for index, raw in enumerate(raw_rows, start=1):
        row = _project(report, raw, index)
        if _in_window(report, row, window):
            rows.append(row)
    return rows


def _decode_csv(body: bytes, stream: str) -> str:
    """Decode the response as UTF-8 (BOM-tolerant) or fail describing it."""
    try:
        return body.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise ValueError(
            f"appsflyer {stream} report response is not valid UTF-8 CSV: {exc}"
        ) from exc


def _snippet(payload: str, token: str = "") -> str:
    """One whitespace-normalized, token-redacted line of ``payload``."""
    snippet = " ".join(payload.split())[:200]
    if token:
        snippet = snippet.replace(token, "")
    return snippet


def _redact(text: str, token: str) -> str:
    """Strip the API token from any echoed URL or message fragment."""
    return text.replace(token, "") if token else text


def _reject_non_csv(text: str, stream: str) -> None:
    """Refuse known non-CSV payloads before csv parsing sees them.

    AppsFlyer publishes no checksum on Pull API responses and answers rate
    limits and errors with plain text or HTML; parsing one as CSV would
    silently ingest garbage.
    """
    stripped = text.strip()
    head = stripped[:200].lower()
    if head.startswith("limit reached"):
        raise RuntimeError(
            f"appsflyer {stream} report was refused: AppsFlyer report-generation quota "
            f"exceeded (see 'Report generation quotas'); AppsFlyer replied: "
            f"{_snippet(stripped)}"
        )
    if head.startswith("<!doctype") or head.startswith("<html"):
        raise ValueError(
            f"appsflyer {stream} report response is an HTML error page, not CSV: "
            f"{_snippet(stripped)}"
        )
    if not stripped:
        raise ValueError(f"appsflyer {stream} report response is empty, not CSV")
    if "," not in stripped and "\n" not in stripped:
        raise ValueError(
            f"appsflyer {stream} report response is a plain-text error payload, not CSV: "
            f"{_snippet(stripped)}"
        )


def _check_header(fieldnames: Sequence[str] | None, report: _Report) -> None:
    """The CSV header must carry every declared column, else raise naming it."""
    stream = report.spec.name
    if not fieldnames:
        raise ValueError(f"stream {stream!r}: report response has no CSV header row")
    for column, label in report.labels.items():
        if label not in fieldnames:
            raise ValueError(
                f"stream {stream!r}: declared column {column!r} is missing from the "
                f"report header (expected CSV label {label!r}); the source schema "
                f"has drifted"
            )


def _read_rows(
    reader: csv.DictReader[str], report: _Report, header_width: int
) -> list[dict[str, str]]:
    """Apply the ragged-row gate and project cells onto declared labels only."""
    stream = report.spec.name
    rows: list[dict[str, str]] = []
    for index, raw in enumerate(reader, start=1):
        # DictReader pads a short row with None and stows extras under the None
        # key, so either signature means the row disagrees with the header.
        row_map: dict[Any, Any] = dict(raw)
        short = any(value is None for value in row_map.values())
        extras = cast("list[Any]", row_map[None]) if None in row_map else []
        if short or extras:
            matched = sum(
                1 for name, value in row_map.items() if name is not None and value is not None
            )
            raise ValueError(
                f"stream {stream!r}: report row {index} has {matched + len(extras)} columns "
                f"but the CSV header has {header_width}; ragged rows are rejected"
            )
        rows.append(
            {column: cast(str, row_map[label]) for column, label in report.labels.items()}
        )
    return rows


def _project(report: _Report, raw: Mapping[str, str], index: int) -> dict[str, Any]:
    """Coerce one row onto exactly ``spec.schema``; empty non-nullable raises."""
    spec = report.spec
    stream = spec.name
    row: dict[str, Any] = {}
    for field in spec.schema:
        name = field.name
        if name == _EVENT_DATE:
            continue  # derived from the window column below
        cell = raw[name]
        if not cell.strip():
            if field.nullable:
                row[name] = None
                continue
            raise ValueError(
                f"stream {stream!r}: declared non-nullable column {name!r} is empty "
                f"in report row {index}"
            )
        row[name] = _coerce(field, cell, stream)
    window_value = row[report.window_column]
    row[_EVENT_DATE] = (
        window_value.date() if isinstance(window_value, datetime) else window_value
    )
    return row


def _coerce(field: pa.Field, cell: str, stream: str) -> Any:
    """Convert one CSV cell to its declared Arrow type, or fail naming the field."""
    name = field.name
    field_type = field.type
    value = cell.strip()
    if pa.types.is_date(field_type):
        try:
            return date.fromisoformat(value)
        except ValueError as exc:
            raise ValueError(
                f"stream {stream!r}: column {name!r} has an unparseable date {cell!r} "
                f"(expected yyyy-mm-dd)"
            ) from exc
    if pa.types.is_timestamp(field_type):
        try:
            moment = datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
        except ValueError as exc:
            raise ValueError(
                f"stream {stream!r}: column {name!r} has an unparseable timestamp "
                f"{cell!r} (expected 'yyyy-mm-dd hh:mm:ss')"
            ) from exc
        # Pull API times are UTC (timezone=UTC is always sent explicitly).
        return moment.replace(tzinfo=UTC)
    if pa.types.is_boolean(field_type):
        lowered = value.lower()
        if lowered == "true":
            return True
        if lowered == "false":
            return False
        raise ValueError(f"stream {stream!r}: column {name!r} is not TRUE/FALSE: {cell!r}")
    if pa.types.is_integer(field_type):
        try:
            return int(value)
        except ValueError as exc:
            raise ValueError(
                f"stream {stream!r}: column {name!r} is not an integer: {cell!r}"
            ) from exc
    if pa.types.is_floating(field_type):
        try:
            return float(value)
        except ValueError as exc:
            raise ValueError(
                f"stream {stream!r}: column {name!r} is not numeric: {cell!r}"
            ) from exc
    return cell  # string columns keep the exact cell text


def _in_window(report: _Report, row: Mapping[str, Any], window: ExtractWindow) -> bool:
    """Exact half-open re-check on the row's window timestamp."""
    moment = row[report.window_column]
    if isinstance(moment, datetime):
        point = moment
    else:  # aggregates carry a date: the window instant is its UTC midnight
        point = datetime.combine(moment, datetime.min.time(), tzinfo=UTC)
    return window.start <= point < window.end


def _row_sort_key(report: _Report, row: Mapping[str, Any]) -> tuple[Any, ...]:
    """Window timestamp first, then remaining declared columns, NULLs first."""
    key: tuple[Any, ...] = (row[report.window_column],)
    for field in report.spec.schema:
        if field.name == report.window_column:
            continue
        value = row[field.name]
        key += (0,) if value is None else (1, value)
    return key


def _http_error(
    status: int, url: str, body: bytes, token: str, app_id: str, stream: str
) -> Exception:
    """HTTP-level failure with status, endpoint, and a token-redacted snippet."""
    target = _redact(url, token)
    snippet = _snippet(body.decode("utf-8", errors="replace"), token)
    detail = f": {snippet}" if snippet else ""
    if status in (401, 403):
        return PermissionError(
            f"appsflyer {stream} report request to {target} failed with HTTP {status}: the "
            f"AppsFlyer API V2.0 token was rejected — pass a valid token as api_token= or "
            f"{_API_TOKEN_ENV}{detail}"
        )
    if status == 404:
        return RuntimeError(
            f"appsflyer {stream} report request to {target} failed with HTTP 404: app id "
            f"{app_id!r} has no such report endpoint{detail}"
        )
    if status == 429:
        return RuntimeError(
            f"appsflyer {stream} report request to {target} failed with HTTP 429: AppsFlyer "
            f"report-generation quota exceeded (see 'Report generation quotas'){detail}"
        )
    return RuntimeError(
        f"appsflyer {stream} report request to {target} failed with HTTP {status}{detail}"
    )


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> list[pa.RecordBatch]:
    """Flush sorted rows in fixed-size batches matching ``spec.schema``."""
    return [
        pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
        for start in range(0, len(rows), _BATCH_ROWS)
    ]
