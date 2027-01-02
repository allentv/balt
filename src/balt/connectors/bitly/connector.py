"""Bitly source connector: window-bounded group clicks and short links over HTTP.

Reads two group-scoped endpoints of the Bitly v4 API:

- ``GET https://api-ssl.bitly.com/v4/groups/{group_guid}/clicks`` with
  ``unit=day``, ``units`` derived from the window (inclusive day bounds plus
  a guard day) and ``unit_reference`` set explicitly from ``window.end`` —
  the endpoint would otherwise default it to "now". Every returned bucket is
  re-checked client-side: the leading ``YYYY-MM-DD`` of ``ts`` becomes UTC
  midnight and the row is emitted iff that midnight lies in the half-open
  ``[start, end)`` window, so inclusive query bounds never leak a boundary
  day and no sub-day row is ever synthesized.
- ``GET /v4/groups/{group_guid}/bitlinks`` with server-side
  ``created_after``/``created_before`` epoch-second bounds guarded outward by
  one second (the bounds' inclusivity is undocumented), ``size=100``
  pagination following ``pagination.search_after`` until no token is
  returned, and the exact client-side ``[start, end)`` filter on each link's
  parsed ``created_at``.

Authentication is ``Authorization: Bearer <access token>`` (a Bitly OAuth
personal access token acquired outside the connector). Configuration comes
from constructor arguments falling back to the ``BALT_BITLY_ACCESS_TOKEN``
and ``BALT_BITLY_GROUP_GUID`` environment variables; no credentials are ever
hardcoded. Environment values load through the ``BitlySettings`` class
(``pydantic-settings``), whose field descriptions name each variable.

HTTP uses the standard library behind an injectable ``transport=`` seam, so
core stays pyarrow-only and tests never touch the network. Projection is
spec-driven: undeclared response fields are dropped, and a declared field
missing from a successful response raises naming the stream and field before
any batch is emitted. All pages are collected, filtered, and sorted (clicks
by day; links by ``created_at`` then ``id``) before the first batch exists,
so a failure on any page aborts with zero batches and an unchanged window
re-extracts to identical batches.
"""

import json
import logging
import math
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any, NoReturn

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.bitly.schemas import CLICKS_SPEC, LINKS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "BitlyConnector",
    "BitlySettings",
    "Transport",
]

_ACCESS_TOKEN_ENV = "BALT_BITLY_ACCESS_TOKEN"
_GROUP_GUID_ENV = "BALT_BITLY_GROUP_GUID"
_BASE_URL = "https://api-ssl.bitly.com/v4"
_PAGE_SIZE = 100
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"

Transport = Callable[[str, Mapping[str, str]], tuple[int, bytes]]
"""Performs one GET ``url`` with ``headers`` and returns ``(status, raw body)``.

Connection-level failures raise ``urllib.error.URLError``; non-2xx statuses
come back as status codes so Bitly error payloads can be surfaced first.
"""


class BitlySettings(BaseSettings):
    """Bitly credentials loaded from the ``BALT_BITLY_*`` environment.

    ``BitlySettings()`` reads the environment with no other arguments; the
    connector composes explicit constructor arguments on top (init values win
    over the environment). Every field description names its exact
    environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_BITLY_")

    access_token: str = Field(
        min_length=1,
        description=(
            "Bitly OAuth access token sent as 'Authorization: Bearer <token>' "
            f"on every request; environment variable {_ACCESS_TOKEN_ENV}."
        ),
    )
    group_guid: str = Field(
        min_length=1,
        description=(
            "GUID of the Bitly group whose clicks and bitlinks are extracted; "
            f"environment variable {_GROUP_GUID_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "access_token": ("access token", "access_token", _ACCESS_TOKEN_ENV),
    "group_guid": ("group guid", "group_guid", _GROUP_GUID_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no Bitly {label}: pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
    """Default transport: one stdlib GET returning ``(status, body)``."""
    request = urllib.request.Request(url, headers=dict(headers), method="GET")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310 - URL from connector config
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


class BitlyConnector:
    """Extract window-bounded Bitly group clicks and links from the v4 API.

    Two fixed streams are declared up front (``clicks`` and ``links``).
    Credentials come from constructor arguments, falling back to the
    ``BALT_BITLY_*`` environment variables, and are resolved when
    ``extract()`` is called.
    """

    name = "bitly"

    def __init__(
        self,
        access_token: str | None = None,
        group_guid: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._access_token = access_token
        self._group_guid = group_guid
        self._transport = transport
        self._by_name = {CLICKS_SPEC.name: CLICKS_SPEC, LINKS_SPEC.name: LINKS_SPEC}

    def streams(self) -> tuple[StreamSpec, ...]:
        return (CLICKS_SPEC, LINKS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        token, group_guid = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        endpoint = f"{_BASE_URL}/groups/{urllib.parse.quote(group_guid, safe='')}"
        # The whole window is buffered before the first batch: a failed page or
        # a drifted row raises here and can never emit partial results.
        if spec.name == "clicks":
            rows = _fetch_clicks(transport, endpoint, headers, window)
            rows.sort(key=lambda row: row["day"])
        else:
            rows = _fetch_links(transport, endpoint, headers, window)
            rows.sort(key=lambda row: (row["created_at"], row["id"]))
        return iter(
            [
                pa.RecordBatch.from_pylist(
                    rows[offset : offset + _BATCH_ROWS], schema=spec.schema
                )
                for offset in range(0, len(rows), _BATCH_ROWS)
            ]
        )

    def _resolve(self, stream: str) -> StreamSpec:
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
                ("group_guid", self._group_guid),
            )
            if value is not None
        }
        try:
            settings = BitlySettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.access_token, settings.group_guid


def _fetch_clicks(
    transport: Transport,
    endpoint: str,
    headers: Mapping[str, str],
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Fetch the group's daily click buckets and project in-window rows."""
    since = window.start.astimezone(UTC).date()
    until = window.end.astimezone(UTC).date()
    params = {
        "unit": "day",
        # Inclusive day bounds over-fetch at most the boundary days; the exact
        # half-open filter below drops anything outside [start, end). The extra
        # guard day keeps the endpoint's relative bucketing from ever omitting
        # the start day (surplus rows are dropped client-side).
        "units": str((until - since).days + 2),
        # The endpoint defaults unit_reference to "now"; always set it from the
        # window so extraction of a historical window is time-independent.
        "unit_reference": window.end.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S+0000"),
    }
    url = f"{endpoint}/clicks?{urllib.parse.urlencode(params)}"
    payload = _fetch_json(transport, url, headers)
    data = payload.get("data")
    if not isinstance(data, list) or not all(isinstance(row, dict) for row in data):
        raise ValueError(
            f"Bitly clicks response from {url} is not the expected JSON object "
            f"with a 'data' list of click rows"
        )
    rows: list[dict[str, Any]] = []
    for record in data:
        row = _parse_click_row(record)
        # Exact half-open re-check: the query bounds are inclusive days, so the
        # end day (and boundary rows) may come back; keep only bucket midnights
        # inside the window.
        if window.start <= row["day"] < window.end:
            rows.append(row)
    return rows


def _fetch_links(
    transport: Transport,
    endpoint: str,
    headers: Mapping[str, str],
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Page through the group's bitlinks, project in-window rows."""
    params: dict[str, str] = {
        "size": str(_PAGE_SIZE),
        # Inclusivity of these bounds is undocumented: guard outward by one
        # second so no reading of them can drop an in-window row.
        "created_after": str(math.floor(window.start.timestamp()) - 1),
        "created_before": str(math.ceil(window.end.timestamp()) + 1),
    }
    rows: list[dict[str, Any]] = []
    while True:
        url = f"{endpoint}/bitlinks?{urllib.parse.urlencode(params)}"
        payload = _fetch_json(transport, url, headers)
        links = payload.get("links")
        if not isinstance(links, list) or not all(isinstance(row, dict) for row in links):
            raise ValueError(
                f"Bitly bitlinks response from {url} is not the expected JSON object "
                f"with a 'links' list"
            )
        for record in links:
            row = _parse_link_row(record)
            if window.start <= row["created_at"] < window.end:
                rows.append(row)
        pagination = payload.get("pagination")
        token = pagination.get("search_after") if isinstance(pagination, dict) else None
        if not isinstance(token, str) or not token:
            return rows
        params["search_after"] = token


def _fetch_json(
    transport: Transport, url: str, headers: Mapping[str, str]
) -> dict[str, Any]:
    """Fetch one JSON object; raise actionable errors on any failure."""
    try:
        status, body = transport(url, headers)
    except urllib.error.URLError as exc:
        raise ConnectionError(
            f"Bitly request to {url} could not be reached: {exc.reason}"
        ) from exc
    try:
        payload = json.loads(body)
    except ValueError as exc:
        if not 200 <= status < 300:
            raise _http_error(status, url, body) from exc
        raise ValueError(f"Bitly response from {url} is not valid JSON: {exc}") from exc
    if not 200 <= status < 300:
        raise _http_error(status, url, body)
    if not isinstance(payload, dict):
        raise ValueError(
            f"Bitly response from {url} is not the expected JSON object "
            f"(got {type(payload).__name__})"
        )
    return payload


def _http_error(status: int, url: str, body: bytes) -> Exception:
    """HTTP-level failure with status, endpoint, and the reported message."""
    text = body.decode("utf-8", errors="replace")
    details: list[str] = []
    try:
        payload = json.loads(text)
    except ValueError:
        payload = None
    if isinstance(payload, dict):
        # Bitly error payloads carry {"message", "description"}.
        for key in ("message", "description"):
            value = payload.get(key)
            if isinstance(value, str) and value:
                details.append(value)
    if not details:
        snippet = " ".join(text.split())[:200]
        if snippet:
            details.append(snippet)
    message = f"Bitly request to {url} failed with HTTP {status}"
    if details:
        message = f"{message}: {'; '.join(details)}"
    if status in (401, 403):
        return PermissionError(message)
    return RuntimeError(message)


def _parse_click_row(record: dict[str, Any]) -> dict[str, Any]:
    """Project one click bucket onto the clicks schema (day from ``ts``)."""
    if "ts" not in record:
        raise ValueError(
            "stream 'clicks': declared field 'day' requires source key 'ts', which is "
            "missing from the response; the source schema has drifted (dropped or renamed?)"
        )
    day = _parse_bucket_day(record["ts"])
    if "count" not in record:
        raise ValueError(
            "stream 'clicks': declared field 'clicks' requires source key 'count', which "
            "is missing from the response; the source schema has drifted (dropped or renamed?)"
        )
    count = _require_int(record["count"], "clicks", "clicks")
    return {"day": day, "clicks": count, _EVENT_DATE: day.date()}


def _parse_bucket_day(value: Any) -> datetime:
    """The bucket day from the leading ``YYYY-MM-DD`` of ``ts`` as UTC midnight."""
    if not isinstance(value, str):
        raise ValueError(
            f"stream 'clicks': field 'ts' must carry a YYYY-MM-DD day prefix, "
            f"got {type(value).__name__}"
        )
    match = re.match(r"^(\d{4}-\d{2}-\d{2})", value)
    if match is None:
        raise ValueError(
            f"stream 'clicks': bucket timestamp {value!r} does not start with a "
            f"parseable YYYY-MM-DD date"
        )
    try:
        day = date.fromisoformat(match.group(1))
    except ValueError as exc:
        raise ValueError(
            f"stream 'clicks': bucket timestamp {value!r} does not start with a "
            f"parseable YYYY-MM-DD date"
        ) from exc
    return datetime.combine(day, datetime.min.time(), tzinfo=UTC)


def _parse_link_row(record: dict[str, Any]) -> dict[str, Any]:
    """Project one bitlink onto exactly the links schema (spec-driven)."""
    required = ("id", "link", "long_url", "created_at", "archived")
    for column in required:
        if column not in record:
            raise ValueError(
                f"stream 'links': declared field {column!r} is missing from the response; "
                f"the source schema has drifted (field dropped or renamed?)"
            )
    archived = record["archived"]
    if not isinstance(archived, bool):
        _fail("links", "archived", f"expected a boolean, got {archived!r}")
    row: dict[str, Any] = {
        "id": _require_str(record["id"], "links", "id"),
        "link": _require_str(record["link"], "links", "link"),
        "long_url": _require_str(record["long_url"], "links", "long_url"),
        "created_at": _parse_timestamp(record["created_at"], "links", "created_at"),
        "archived": archived,
    }
    # Nullable: absent or null stay NULL.
    for column in ("title", "created_by"):
        value = record.get(column)
        if value is not None and not isinstance(value, str):
            _fail("links", column, f"expected a string or null, got {type(value).__name__}")
        row[column] = value
    tags = record.get("tags")
    if tags is None:
        row["tags"] = "[]"
    elif isinstance(tags, list):
        row["tags"] = json.dumps(tags, separators=(",", ":"))
    else:
        _fail("links", "tags", f"expected a list of tags, got {type(tags).__name__}")
    row[_EVENT_DATE] = row["created_at"].date()
    return row


def _fail(stream: str, column: str, detail: str) -> NoReturn:
    raise ValueError(f"stream {stream!r}: field {column!r} {detail}")


def _require_str(value: Any, stream: str, column: str) -> str:
    if not isinstance(value, str):
        _fail(stream, column, f"expected a string, got {type(value).__name__}")
    return value


def _require_int(value: Any, stream: str, column: str) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        _fail(stream, column, f"expected an integer, got {type(value).__name__}")
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} is not an integer: {value!r}"
        ) from exc


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime:
    if not isinstance(value, str):
        _fail(stream, column, f"expected an ISO 8601 timestamp, got {type(value).__name__}")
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
