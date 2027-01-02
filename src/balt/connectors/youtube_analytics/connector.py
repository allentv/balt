"""YouTube Analytics source connector: window-bounded daily reports over HTTP.

Reads channel-level and per-video daily aggregates from the YouTube Analytics
API ``reports.query`` method:

``GET https://youtubeanalytics.googleapis.com/v2/reports``

with fixed ``dimensions`` (``day`` for ``daily``; ``day,video`` for
``video_daily``), the fixed declared metric list in declared order,
inclusive ``startDate``/``endDate`` day bounds derived solely from the
``ExtractWindow``, and ``sort=day``; an exact client-side ``[start, end)``
filter on each row's ``day`` (its UTC midnight) keeps the half-open window
semantics exact. The response's ``columnHeaders`` drive the positional
projection onto ``spec.schema``: declared columns missing from the headers
raise before any batch, undeclared headers never widen the schema.

Authentication is a ``youtube.readonly``-scoped OAuth access token acquired
outside the connector, sent as ``Authorization: Bearer <access_token>``.
Configuration comes from constructor arguments falling back to the
``BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN`` and ``BALT_YOUTUBE_ANALYTICS_CHANNEL_ID``
environment variables; no credentials are ever hardcoded.

HTTP uses the standard library; environment configuration loads through a
``pydantic-settings`` ``BaseSettings`` class (``YouTubeAnalyticsSettings``)
whose field descriptions name each variable, so ``YouTubeAnalyticsSettings()``
reads them directly from the environment. Tests inject a fake through the
``transport=`` constructor seam instead of touching the network.
"""

import json
import logging
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.youtube_analytics.schemas import DAILY_SPEC, VIDEO_DAILY_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "Transport",
    "YouTubeAnalyticsApiError",
    "YouTubeAnalyticsConnector",
    "YouTubeAnalyticsSettings",
    "YouTubeAnalyticsStream",
]

_ACCESS_TOKEN_ENV = "BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN"
_CHANNEL_ID_ENV = "BALT_YOUTUBE_ANALYTICS_CHANNEL_ID"
_ENDPOINT = "https://youtubeanalytics.googleapis.com/v2/reports"
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"

Transport = Callable[[str, Mapping[str, str]], tuple[int, bytes]]
"""Performs one GET ``url`` with ``headers`` and returns ``(status, raw body)``.

Connection-level failures raise ``urllib.error.URLError``; non-2xx statuses
come back as status codes so Google ``error`` envelopes can be surfaced first.
"""

#: Declared metric column -> Analytics API metric name. Dimensions (``day``,
#: ``video``) plus ``views``/``likes`` share their names across the boundary.
_METRIC_API_NAMES = {
    "estimated_minutes_watched": "estimatedMinutesWatched",
    "subscribers_gained": "subscribersGained",
    "subscribers_lost": "subscribersLost",
}


def _api_name(column: str) -> str:
    """The Analytics API name for a declared schema column."""
    return _METRIC_API_NAMES.get(column, column)


class YouTubeAnalyticsApiError(Exception):
    """A Google ``error`` envelope: carries code, message, and the first reason."""


class YouTubeAnalyticsSettings(BaseSettings):
    """YouTube Analytics credentials loaded from the ``BALT_YOUTUBE_ANALYTICS_*`` environment.

    ``YouTubeAnalyticsSettings()`` reads the environment with no other
    arguments; the connector composes explicit constructor arguments on top
    (init values win over the environment). Every field description names its
    exact environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_YOUTUBE_ANALYTICS_")

    access_token: str = Field(
        min_length=1,
        description=(
            "YouTube Analytics API OAuth access token sent as 'Authorization: Bearer "
            f"<token>' on every request; environment variable {_ACCESS_TOKEN_ENV}."
        ),
    )
    channel_id: str | None = Field(
        default=None,
        description=(
            "YouTube channel id reported as 'ids=channel==<id>'; unset selects the "
            f"authenticated channel via 'ids=channel==MINE'; environment variable {_CHANNEL_ID_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "access_token": ("access token", "access_token", _ACCESS_TOKEN_ENV),
    "channel_id": ("channel id", "channel_id", _CHANNEL_ID_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no YouTube Analytics {label}: pass {ctor}=... to the constructor or set {env_var}"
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


@dataclass(frozen=True, slots=True)
class YouTubeAnalyticsStream:
    """Binds a declared stream schema to its fixed ``reports.query`` shape.

    ``dimensions`` is the request's comma-joined dimension list; row order is
    re-established client-side over ``sort_columns`` regardless of the
    server's ``sort=day`` ordering.
    """

    spec: StreamSpec
    dimensions: tuple[str, ...]
    sort_columns: tuple[str, ...]


_STREAMS: tuple[YouTubeAnalyticsStream, ...] = (
    YouTubeAnalyticsStream(spec=DAILY_SPEC, dimensions=("day",), sort_columns=("day",)),
    YouTubeAnalyticsStream(
        spec=VIDEO_DAILY_SPEC,
        dimensions=("day", "video"),
        sort_columns=("day", "video"),
    ),
)


class YouTubeAnalyticsConnector:
    """Extract window-bounded YouTube Analytics daily reports from ``reports.query``.

    Two fixed streams are declared up front (``daily`` and ``video_daily``).
    Credentials come from constructor arguments, falling back to the
    ``BALT_YOUTUBE_ANALYTICS_*`` environment variables, and are resolved when
    ``extract()`` is called.
    """

    name = "youtube-analytics"

    def __init__(
        self,
        access_token: str | None = None,
        channel_id: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._access_token = access_token
        self._channel_id = channel_id
        self._transport = transport
        self._by_name = {definition.spec.name: definition for definition in _STREAMS}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in _STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        token, ids = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        url = _reports_url(definition, ids, window)
        # The whole report is buffered before the first batch: a failed or
        # drifted response raises here and can never emit partial results.
        rows = _fetch_report(transport, url, headers, definition, window)
        rows.sort(
            key=lambda row: tuple(row[column] or "" for column in definition.sort_columns)
        )
        return iter(_batches(rows, definition.spec))

    def _resolve(self, stream: str) -> YouTubeAnalyticsStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("access_token", self._access_token),
                ("channel_id", self._channel_id),
            )
            if value is not None
        }
        try:
            settings = YouTubeAnalyticsSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        ids = f"channel=={settings.channel_id}" if settings.channel_id else "channel==MINE"
        return settings.access_token, ids


def _reports_url(
    definition: YouTubeAnalyticsStream, ids: str, window: ExtractWindow
) -> str:
    """Build the reports.query URL: window-derived inclusive day bounds, fixed shapes."""
    start = window.start.astimezone(UTC).date().isoformat()
    end = window.end.astimezone(UTC).date().isoformat()
    # event_date is derived locally; metrics are requested in declared order.
    metrics = ",".join(
        _api_name(name)
        for name in definition.spec.schema.names
        if name not in definition.dimensions and name != _EVENT_DATE
    )
    params = {
        "ids": ids,
        "startDate": start,
        "endDate": end,
        "metrics": metrics,
        "dimensions": ",".join(definition.dimensions),
        "sort": "day",
    }
    return f"{_ENDPOINT}?{urlencode(params)}"


def _fetch_report(
    transport: Transport,
    url: str,
    headers: Mapping[str, str],
    definition: YouTubeAnalyticsStream,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Fetch one reports.query response, project it, filter rows to ``[start, end)``.

    Raises before returning on Google ``error`` envelopes (surfaced first, since
    the API reports them with 4xx statuses), HTTP-level failures, payloads that
    are not the expected JSON object with a ``columnHeaders`` list, declared
    columns missing from the headers, and short rows — always with zero batches
    emitted.
    """
    spec = definition.spec
    try:
        status, body = transport(url, headers)
    except URLError as exc:
        raise ConnectionError(
            f"youtube analytics reports request to {url} could not be reached: {exc.reason}"
        ) from exc
    try:
        payload = json.loads(body)
    except ValueError as exc:
        if not 200 <= status < 300:
            raise _http_error(status, url, body) from exc
        raise ValueError(
            f"youtube analytics reports response from {url} is not valid JSON: {exc}"
        ) from exc
    if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
        raise _google_error(payload["error"], url)
    if not 200 <= status < 300:
        raise _http_error(status, url, body)
    if not isinstance(payload, dict):
        raise ValueError(
            f"youtube analytics reports response from {url} is not the expected JSON "
            f"object with a 'columnHeaders' list (got {type(payload).__name__})"
        )
    response_headers = payload.get("columnHeaders")
    if not isinstance(response_headers, list):
        raise ValueError(
            f"youtube analytics reports response from {url} is not the expected JSON "
            "object with a 'columnHeaders' list"
        )
    matched = _match_headers(spec, response_headers, url)
    raw_rows = payload.get("rows")
    if raw_rows is None:
        return []  # no data processed yet: a valid zero-row result
    if not isinstance(raw_rows, list):
        raise ValueError(
            f"youtube analytics reports response from {url} has a 'rows' field that is "
            f"not a list (got {type(raw_rows).__name__})"
        )
    rows: list[dict[str, Any]] = []
    for index, raw_row in enumerate(raw_rows):
        if not isinstance(raw_row, list) or len(raw_row) != len(response_headers):
            count = len(raw_row) if isinstance(raw_row, list) else "non-array"
            raise ValueError(
                f"stream {spec.name!r}: row {index} has {count} values, expected "
                f"{len(response_headers)} to match columnHeaders"
            )
        row: dict[str, Any] = {}
        for value, declared_name in zip(raw_row, matched, strict=True):
            if declared_name is None:
                continue  # undeclared header: its value never widens the stream
            row[declared_name] = _coerce(spec.schema.field(declared_name), value, spec.name)
        day = row["day"]
        if not isinstance(day, datetime):
            raise ValueError(
                f"stream {spec.name!r}: field 'day' must parse to a datetime, "
                f"got {type(day).__name__}"
            )
        # Exact half-open re-check: inclusive startDate/endDate bounds may
        # return boundary days; keep only rows whose day's UTC midnight lies
        # inside the window.
        if not (window.start <= day < window.end):
            continue
        row[_EVENT_DATE] = day.date()
        rows.append(row)
    return rows


def _match_headers(spec: StreamSpec, response_headers: list[Any], url: str) -> list[str | None]:
    """Match ``columnHeaders`` by API name to declared columns; raise on drift.

    Returns one entry per header: the declared column it feeds, or ``None``
    for an undeclared header (ignored, never widening the schema). A declared
    column absent from the headers raises naming the stream and the column
    before any batch is emitted.
    """
    declared = [name for name in spec.schema.names if name != _EVENT_DATE]
    by_api = {_api_name(name): name for name in declared}
    matched: list[str | None] = []
    seen: set[str] = set()
    for header in response_headers:
        if not isinstance(header, dict) or not isinstance(header.get("name"), str):
            raise ValueError(
                f"youtube analytics reports response from {url} has a columnHeaders "
                "entry without a string 'name'"
            )
        declared_name = by_api.get(header["name"])
        matched.append(declared_name)
        if declared_name is not None:
            seen.add(declared_name)
    missing = [name for name in declared if name not in seen]
    if missing:
        raise ValueError(
            f"stream {spec.name!r}: declared column(s) "
            f"{', '.join(repr(name) for name in missing)} missing from columnHeaders; "
            "the source schema has drifted (column dropped or renamed?)"
        )
    return matched


def _google_error(error: object, url: str) -> YouTubeAnalyticsApiError:
    """Build an actionable error from a Google ``error`` envelope."""
    details = error if isinstance(error, dict) else {}
    code = details.get("code", "unknown")
    message = details.get("message") or "no error message reported"
    reason = ""
    inner = details.get("errors")
    if isinstance(inner, list) and inner and isinstance(inner[0], dict) and inner[0].get("reason"):
        reason = f"; reason: {inner[0]['reason']}"
    return YouTubeAnalyticsApiError(
        f"youtube analytics reports request to {url} failed: code {code}: {message}{reason}"
    )


def _http_error(status: int, url: str, body: bytes) -> Exception:
    """HTTP-level failure with status, endpoint, and a body snippet."""
    snippet = " ".join(body.decode("utf-8", errors="replace").split())[:200]
    message = f"youtube analytics reports request to {url} failed with HTTP {status}"
    if snippet:
        message = f"{message}: {snippet}"
    if status in (401, 403):
        return PermissionError(message)
    return RuntimeError(message)


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if value is None:
        return None
    field_type = field.type
    if pa.types.is_timestamp(field_type):
        if not isinstance(value, str):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be a day string, "
                f"got {type(value).__name__}"
            )
        try:
            day = date.fromisoformat(value.strip())
        except ValueError as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} has an unparseable day {value!r}"
            ) from exc
        # Day labels are daily aggregates: materialize UTC midnight of the label.
        return datetime.combine(day, datetime.min.time(), tzinfo=UTC)
    if pa.types.is_integer(field_type):
        try:
            return int(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} is not an integer: {value!r}"
            ) from exc
    if pa.types.is_floating(field_type):
        try:
            return float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} is not numeric: {value!r}"
            ) from exc
    return value


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> list[pa.RecordBatch]:
    """Flush sorted rows in fixed-size batches matching ``spec.schema``."""
    return [
        pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
        for start in range(0, len(rows), _BATCH_ROWS)
    ]
