"""Instagram source connector: window-bounded Graph API account streams.

Extracts two streams from the Instagram Graph API (pinned ``v27.0``) for a
professional (business or creator) account: ``account_insights`` from
``GET /<ig-account-id>/insights`` (daily time-series metrics reshaped to
long format) and ``media`` from ``GET /<ig-account-id>/media`` (post
metadata, cursor-paginated via ``paging.next``). Requests authenticate with
``Authorization: Bearer <token>`` where the token is a Facebook Login /
system-user token with ``instagram_basic`` + ``instagram_manage_insights``
acquired outside the connector. Configuration is the constructor's
``access_token``/``account_id`` falling back to ``BALT_INSTAGRAM_ACCESS_TOKEN``
and ``BALT_INSTAGRAM_ACCOUNT_ID``, loaded through the ``InstagramSettings``
class (``pydantic-settings``), whose field descriptions name the exact
variables. HTTP comes from the standard library behind an injectable
``transport=`` seam, so core stays pyarrow-only and tests never touch the
network.

``since``/``until`` are inclusive UNIX timestamps derived purely from the
``ExtractWindow`` (never wall clock), and every parsed row is re-checked
against the exact half-open ``[start, end)`` during row construction —
``account_insights`` rows keyed on ``period_end`` (the period close),
``media`` rows on the post's ``timestamp`` — so a value exactly at
``window.end`` never leaks in. Projection is spec-driven: undeclared
response fields are dropped, a declared field missing from a returned row
raises before any batch is emitted, and a metric with no data for the range
yields zero rows (Graph's documented empty-data-set behavior) rather than a
NULL- or zero-filled one. Pages and rows are collected, ordered
(``period_end``/``metric`` and ``timestamp``/``id`` ascending), then batched
at 10,000 rows so repeated extraction of an unchanged window is
deterministic. Graph ``error`` objects raise with type, code, and message
(``OAuthException`` 190 as a ``PermissionError`` naming the token variable);
HTTP-level failures and malformed payloads raise with status/endpoint or a
parse description, always with zero batches emitted.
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

from balt.connectors.instagram.schemas import ACCOUNT_INSIGHTS_SPEC, MEDIA_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "InstagramConnector",
    "InstagramSettings",
    "Transport",
    "TransportResponse",
]

_GRAPH_VERSION = "v27.0"
_GRAPH_BASE_URL = "https://graph.facebook.com"
_ACCESS_TOKEN_ENV = "BALT_INSTAGRAM_ACCESS_TOKEN"
_ACCOUNT_ID_ENV = "BALT_INSTAGRAM_ACCOUNT_ID"
_INSIGHTS_EDGE = "insights"
_MEDIA_EDGE = "media"
# Fixed day metrics whose documented Metric Type includes time_series with
# open-ended availability (see design.md Decision 3).
_INSIGHTS_METRICS = ("reach", "viewers", "active_follower_count")
# Mirrors the account_insights schema exactly (spec-driven projection).
_MEDIA_FIELDS = ("id", "caption", "media_type", "permalink", "timestamp")
# Source may omit these documented-quirk columns; they are declared nullable.
_MEDIA_NULLABLE = frozenset({"caption", "permalink"})
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000


class InstagramSettings(BaseSettings):
    """Environment configuration for the Instagram connector, loadable via ``InstagramSettings()``.

    Every field description names its ``BALT_INSTAGRAM_*`` environment variable so
    the class surfaces the exact variable in IDEs; explicit ``InstagramConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_INSTAGRAM_")

    access_token: str = Field(
        description=(
            "Facebook Login / system-user access token with instagram_basic and "
            "instagram_manage_insights permissions "
            f"(environment variable: {_ACCESS_TOKEN_ENV})."
        )
    )
    account_id: str = Field(
        description=(
            "Instagram professional (business or creator) account id "
            f"(environment variable: {_ACCOUNT_ID_ENV})."
        )
    )


_ENV_VARS = {
    "access_token": _ACCESS_TOKEN_ENV,
    "account_id": _ACCOUNT_ID_ENV,
}


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]

_MISSING = object()


@dataclass(frozen=True, slots=True)
class _StreamBinding:
    """One stream's spec plus the Graph edge and window-key column serving it."""

    spec: StreamSpec
    edge: str
    key_field: str


_BY_NAME: dict[str, _StreamBinding] = {
    ACCOUNT_INSIGHTS_SPEC.name: _StreamBinding(
        spec=ACCOUNT_INSIGHTS_SPEC, edge=_INSIGHTS_EDGE, key_field="period_end"
    ),
    MEDIA_SPEC.name: _StreamBinding(spec=MEDIA_SPEC, edge=_MEDIA_EDGE, key_field="timestamp"),
}


class InstagramConnector:
    """Extract window-bounded streams from the Instagram Graph API.

    Two fixed streams (``account_insights`` and ``media``) are declared up
    front from their ``StreamSpec``s. Configuration comes from
    ``access_token``/``account_id`` falling back to the ``BALT_INSTAGRAM_*``
    environment variables; ``transport`` swaps the stdlib HTTP call for a
    test double.
    """

    name = "instagram"

    def __init__(
        self,
        access_token: str | None = None,
        account_id: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._access_token = access_token
        self._account_id = account_id
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (ACCOUNT_INSIGHTS_SPEC, MEDIA_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        binding = self._resolve(stream)
        access_token, account_id = self._config()
        headers = {"Authorization": f"Bearer {access_token}", "Accept": "application/json"}
        return self._extract(binding, account_id, headers, window)

    def _resolve(self, stream: str) -> _StreamBinding:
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
            for name, value in (
                ("access_token", self._access_token),
                ("account_id", self._account_id),
            )
            if value is not None
        }
        try:
            settings = InstagramSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.access_token, settings.account_id

    def _extract(
        self,
        binding: _StreamBinding,
        account_id: str,
        headers: dict[str, str],
        window: ExtractWindow,
    ) -> Iterator[pa.RecordBatch]:
        if binding.edge == _INSIGHTS_EDGE:
            rows = self._insights_rows(binding, account_id, headers, window)
        else:
            rows = self._media_rows(binding, account_id, headers, window)
        # Everything is collected, ordered, and window-re-checked first, so a
        # failure on any page aborts with zero batches.
        for offset in range(0, len(rows), _BATCH_ROWS):
            yield pa.RecordBatch.from_pylist(
                rows[offset : offset + _BATCH_ROWS], schema=binding.spec.schema
            )

    def _insights_rows(
        self,
        binding: _StreamBinding,
        account_id: str,
        headers: dict[str, str],
        window: ExtractWindow,
    ) -> list[dict[str, Any]]:
        """One insights request reshaped to long-format rows, exact-window filtered."""
        url = _edge_url(
            account_id,
            _INSIGHTS_EDGE,
            {
                "metric": ",".join(_INSIGHTS_METRICS),
                "period": "day",
                "metric_type": "time_series",
                "since": str(int(window.start.timestamp())),
                "until": str(int(window.end.timestamp())),
            },
        )
        data = self._fetch(url, headers)["data"]
        # Graph's documented empty-data-set behavior: a metric may be absent
        # entirely, or present with no values. Only when *some* entry carries
        # values does an entry without a ``values`` key count as malformed.
        has_values = any(
            isinstance(entry, dict) and isinstance(entry.get("values"), list) and entry["values"]
            for entry in data
        )
        rows: list[dict[str, Any]] = []
        for entry in data:
            if not isinstance(entry, dict):
                raise ValueError(
                    f"stream {binding.spec.name!r}: expected a JSON object in the response "
                    f"'data' array, got {type(entry).__name__}"
                )
            name = entry.get("name")
            if not isinstance(name, str):
                raise ValueError(
                    f"stream {binding.spec.name!r}: declared field 'name' is missing from the "
                    f"Instagram insights response"
                )
            if name not in _INSIGHTS_METRICS:
                continue  # undeclared metric: dropped, never emitted
            values = entry.get("values", _MISSING)
            if values is _MISSING:
                if has_values:
                    raise ValueError(
                        f"stream {binding.spec.name!r}: declared field 'values' is missing "
                        f"from the Instagram insights response for metric {name!r}"
                    )
                continue  # empty data set for this metric: zero rows, no raise
            if not isinstance(values, list):
                raise ValueError(
                    f"stream {binding.spec.name!r}: field 'values' expected a list, got "
                    f"{type(values).__name__}"
                )
            for value_entry in values:
                if not isinstance(value_entry, dict) or "value" not in value_entry:
                    raise ValueError(
                        f"stream {binding.spec.name!r}: declared field 'value' is missing "
                        f"from the Instagram insights response for metric {name!r}"
                    )
                if "end_time" not in value_entry:
                    raise ValueError(
                        f"stream {binding.spec.name!r}: declared field 'end_time' is missing "
                        f"from the Instagram insights response for metric {name!r}"
                    )
                raw = value_entry["value"]
                if isinstance(raw, bool) or not isinstance(raw, int):
                    raise ValueError(
                        f"stream {binding.spec.name!r}: field 'value' expected an integer, "
                        f"got {type(raw).__name__}"
                    )
                rows.append(
                    {
                        "metric": name,
                        "value": raw,
                        "period_end": _parse_timestamp(
                            value_entry["end_time"], binding.spec.name, "period_end"
                        ),
                    }
                )
        rows = _keep_in_window(rows, binding, window)
        rows.sort(key=lambda row: (row["period_end"], row["metric"]))
        return rows

    def _media_rows(
        self,
        binding: _StreamBinding,
        account_id: str,
        headers: dict[str, str],
        window: ExtractWindow,
    ) -> list[dict[str, Any]]:
        """The media edge scanned page by page (``paging.next``) to exhaustion."""
        url = _edge_url(
            account_id,
            _MEDIA_EDGE,
            {
                "fields": ",".join(_MEDIA_FIELDS),
                "since": str(int(window.start.timestamp())),
                "until": str(int(window.end.timestamp())),
                "limit": "100",
            },
        )
        items: list[Any] = []
        while True:
            payload = self._fetch(url, headers)
            items.extend(payload["data"])
            paging = payload.get("paging")
            next_url = paging.get("next") if isinstance(paging, dict) else None
            if not isinstance(next_url, str) or not next_url:
                break
            url = next_url
        rows: list[dict[str, Any]] = []
        for item in items:
            if not isinstance(item, dict):
                raise ValueError(
                    f"stream {binding.spec.name!r}: expected a JSON object in the response "
                    f"'data' array, got {type(item).__name__}"
                )
            row: dict[str, Any] = {}
            for column in _MEDIA_FIELDS:
                value = item.get(column, _MISSING)
                if column in _MEDIA_NULLABLE:
                    if value is _MISSING or value is None:
                        row[column] = None
                    elif isinstance(value, str):
                        row[column] = value
                    else:
                        raise ValueError(
                            f"stream {binding.spec.name!r}: field {column!r} expected a string, "
                            f"got {type(value).__name__}"
                        )
                    continue
                if value is _MISSING or value is None:
                    raise ValueError(
                        f"stream {binding.spec.name!r}: declared field {column!r} is missing "
                        f"from the Instagram media response"
                    )
                if column == "timestamp":
                    row[column] = _parse_timestamp(value, binding.spec.name, column)
                elif isinstance(value, str):
                    row[column] = value
                else:
                    raise ValueError(
                        f"stream {binding.spec.name!r}: field {column!r} expected a string, "
                        f"got {type(value).__name__}"
                    )
            rows.append(row)
        rows = _keep_in_window(rows, binding, window)
        rows.sort(key=lambda row: (row["timestamp"], row["id"]))
        return rows

    def _fetch(self, url: str, headers: Mapping[str, str]) -> dict[str, Any]:
        """GET one Graph API page; return its payload or raise with zero batches."""
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Instagram request to {_endpoint(url)} failed: {exc}") from exc
        try:
            payload: Any = json.loads(response.body)
        except json.JSONDecodeError as exc:
            if 200 <= response.status < 300:
                raise ValueError(
                    f"Instagram returned malformed JSON from {_endpoint(url)}: {exc}"
                ) from exc
            payload = None
        if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
            _raise_graph_error(url, response.status, payload["error"])
        if not 200 <= response.status < 300:
            snippet = " ".join(response.body.split())[:200]
            raise RuntimeError(
                f"Instagram request failed: HTTP {response.status} from {_endpoint(url)}; "
                f"{snippet}"
            )
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
            raise ValueError(
                f"Instagram response from {_endpoint(url)} is not the expected JSON object "
                f"with a 'data' array"
            )
        return payload


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_INSTAGRAM_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Instagram configuration: {exc}")
    if len(missing) == 1:
        override = f"pass {missing[0]}=... to the constructor or "
    else:
        override = "pass access_token=/account_id= to the constructor or "
    return ValueError(f"no Instagram configuration: {override}set {', '.join(variables)}")


def _edge_url(account_id: str, edge: str, params: Mapping[str, str]) -> str:
    """Build one pinned-version Graph API request URL (token rides the header)."""
    return (
        f"{_GRAPH_BASE_URL}/{_GRAPH_VERSION}/{urllib.parse.quote(account_id)}/{edge}"
        f"?{urllib.parse.urlencode(params)}"
    )


def _endpoint(url: str) -> str:
    """The URL without its query string, so messages never leak page cursors/tokens."""
    return url.partition("?")[0]


def _raise_graph_error(url: str, status: int, error: Mapping[str, Any]) -> None:
    """Raise with the Graph error's type, code, and message (never swallows them)."""
    message = str(error.get("message", ""))
    error_type = str(error.get("type", "GraphAPIError"))
    code = error.get("code")
    detail = f"{error_type} code {code}: {message}" if code is not None else f"{error_type}: {message}"
    if str(code) == "190" or error_type == "OAuthException":
        raise PermissionError(
            f"Instagram Graph API rejected the credentials ({detail}) from {_endpoint(url)}; "
            f"check {_ACCESS_TOKEN_ENV} (HTTP {status})"
        )
    raise RuntimeError(
        f"Instagram Graph API error ({detail}) from {_endpoint(url)} (HTTP {status})"
    )


def _keep_in_window(
    rows: list[dict[str, Any]], binding: _StreamBinding, window: ExtractWindow
) -> list[dict[str, Any]]:
    """Exact half-open ``[start, end)`` filter plus the derived ``event_date``."""
    kept: list[dict[str, Any]] = []
    for row in rows:
        key = row[binding.key_field]
        if window.start <= key < window.end:
            row["event_date"] = key.date()
            kept.append(row)
    return kept


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected an ISO 8601 timestamp, "
            f"got {type(value).__name__}"
        )
    text = value.strip()
    if text[-1:] in ("Z", "z"):
        text = text[:-1] + "+00:00"
    # Graph ISO 8601 offsets sometimes arrive as +0000 without the colon.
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
