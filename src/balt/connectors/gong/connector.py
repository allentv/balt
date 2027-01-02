"""Gong source connector: window-bounded call streams over ``GET /v2/calls``.

Extracts from ``GET {base_url}/v2/calls`` (the date-ranged call list),
paged via ``records.cursor``. Requests are Basic-auth
(``base64(accessKey:accessKeySecret)``) against the company base URL in
``BALT_GONG_BASE_URL``, using ``BALT_GONG_ACCESS_KEY`` and
``BALT_GONG_ACCESS_KEY_SECRET``; each setting is also a constructor argument
that overrides the environment. Environment values load through the
``GongSettings`` class (``pydantic-settings``), whose field descriptions name
the exact variables. HTTP comes from the standard library behind an
injectable ``transport=`` seam, so core stays pyarrow-only and tests never
touch the network.

The window maps to ``fromDateTime=start`` and ``toDateTime=end`` built purely
from the ``ExtractWindow`` (never wall clock). The API documents half-open
"started on or after / before" semantics, but every parsed ``started`` value
is re-checked against ``[start, end)`` during row construction so boundary
handling never depends on the API. Projection is spec-driven: undeclared
response fields are dropped, and a declared field missing from every call in
a response raises before any batch is emitted. Pages are collected, ordered
by ``started`` ascending with ``call_id`` as tie-breaker, then batched at
10,000 rows so repeated extraction of an unchanged window is deterministic.
A ``404`` is the endpoint's documented "No calls match the request" and
completes the extract with zero batches; every other failure raises with
status, endpoint, and the response's ``errors``/``requestId`` context.
"""

import base64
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

from balt.connectors.gong.schemas import CALLS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["GongConnector", "GongSettings", "Transport", "TransportResponse"]

_CALLS_PATH = "/v2/calls"
_BASE_URL_ENV = "BALT_GONG_BASE_URL"
_ACCESS_KEY_ENV = "BALT_GONG_ACCESS_KEY"
_ACCESS_KEY_SECRET_ENV = "BALT_GONG_ACCESS_KEY_SECRET"
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000


class GongSettings(BaseSettings):
    """Environment configuration for the Gong connector, loadable via ``GongSettings()``.

    Every field description names its ``BALT_GONG_*`` environment variable so
    the class surfaces the exact variable in IDEs; explicit ``GongConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_GONG_")

    base_url: str = Field(
        description=(
            "Company API base URL, e.g. https://us-12345.api.gong.io "
            "(environment variable: BALT_GONG_BASE_URL)."
        )
    )
    access_key: str = Field(
        description=(
            "Gong API access key used for Basic authentication "
            "(environment variable: BALT_GONG_ACCESS_KEY)."
        )
    )
    access_key_secret: str = Field(
        description=(
            "Gong API access key secret used for Basic authentication "
            "(environment variable: BALT_GONG_ACCESS_KEY_SECRET)."
        )
    )


_ENV_VARS = {
    "base_url": _BASE_URL_ENV,
    "access_key": _ACCESS_KEY_ENV,
    "access_key_secret": _ACCESS_KEY_SECRET_ENV,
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

_FIELD_MAP: dict[str, str] = {
    "call_id": "id",
    "title": "title",
    "started": "started",
    "scheduled": "scheduled",
    "duration_seconds": "duration",
    "primary_user_id": "primaryUserId",
    "direction": "direction",
    "system": "system",
    "scope": "scope",
    "media": "media",
    "language": "language",
    "workspace_id": "workspaceId",
}

_BY_NAME: dict[str, StreamSpec] = {CALLS_SPEC.name: CALLS_SPEC}


class GongConnector:
    """Extract window-bounded streams from Gong's date-ranged call list.

    One fixed stream (``calls``) is declared up front from ``CALLS_SPEC``.
    Configuration comes from ``base_url``/``access_key``/``access_key_secret``
    falling back to the ``BALT_GONG_*`` environment variables; ``transport``
    swaps the stdlib HTTP call for a test double.
    """

    name = "gong"

    def __init__(
        self,
        base_url: str | None = None,
        access_key: str | None = None,
        access_key_secret: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._base_url = base_url
        self._access_key = access_key
        self._access_key_secret = access_key_secret
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (CALLS_SPEC,)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        base_url, access_key, access_key_secret = self._config()
        endpoint = base_url.rstrip("/") + _CALLS_PATH
        credentials = base64.b64encode(
            f"{access_key}:{access_key_secret}".encode()
        ).decode("ascii")
        headers = {"Authorization": f"Basic {credentials}", "Accept": "application/json"}
        return self._extract(spec, endpoint, headers, window)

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
                ("base_url", self._base_url),
                ("access_key", self._access_key),
                ("access_key_secret", self._access_key_secret),
            )
            if value is not None
        }
        try:
            settings = GongSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.base_url, settings.access_key, settings.access_key_secret

    def _extract(
        self,
        spec: StreamSpec,
        endpoint: str,
        headers: dict[str, str],
        window: ExtractWindow,
    ) -> Iterator[pa.RecordBatch]:
        params = {
            "fromDateTime": window.start.astimezone(UTC).isoformat(),
            "toDateTime": window.end.astimezone(UTC).isoformat(),
        }
        rows: list[dict[str, Any]] = []
        cursor: str | None = None
        while True:
            payload = self._fetch(endpoint, headers, params, cursor)
            if payload is None:  # 404: the endpoint's documented empty result
                break
            rows.extend(_page_rows(spec, payload["calls"], window))
            records = payload.get("records")
            cursor = records.get("cursor") if isinstance(records, dict) else None
            if not cursor:
                break
        # The API's page order is not contractual: collect everything first,
        # then order and batch so reruns of an unchanged window are identical.
        rows.sort(key=lambda row: (row["started"], row["call_id"]))
        for offset in range(0, len(rows), _BATCH_ROWS):
            yield pa.RecordBatch.from_pylist(
                rows[offset : offset + _BATCH_ROWS], schema=spec.schema
            )

    def _fetch(
        self,
        endpoint: str,
        headers: dict[str, str],
        params: dict[str, str],
        cursor: str | None,
    ) -> dict[str, Any] | None:
        """Return one decoded page, or ``None`` when the endpoint reports no calls."""
        query = dict(params)
        if cursor is not None:
            query["cursor"] = cursor
        url = f"{endpoint}?{urllib.parse.urlencode(query)}"
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Gong request to {endpoint} failed: {exc}") from exc
        if response.status == 404:
            return None  # documented meaning: "No calls match the request"
        if response.status == 401:
            raise PermissionError(
                f"Gong authentication failed: HTTP 401 from {endpoint}; check "
                f"{_ACCESS_KEY_ENV} and {_ACCESS_KEY_SECRET_ENV}; {_error_context(response.body)}"
            )
        if response.status == 400:
            raise RuntimeError(
                f"Gong request rejected: HTTP 400 from {endpoint} (invalid parameter "
                f"or expired cursor); {_error_context(response.body)}"
            )
        if response.status == 429:
            retry_after = _header(response.headers, "Retry-After")
            wait = f"; Retry-After: {retry_after} seconds" if retry_after is not None else ""
            raise RuntimeError(
                f"Gong rate limit exceeded: HTTP 429 from {endpoint}{wait}; "
                f"{_error_context(response.body)}"
            )
        if not 200 <= response.status < 300:
            raise RuntimeError(
                f"Gong request failed: HTTP {response.status} from {endpoint}; "
                f"{_error_context(response.body)}"
            )
        try:
            payload = json.loads(response.body)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Gong returned malformed JSON from {endpoint}: {exc}") from exc
        if (
            not isinstance(payload, dict)
            or not isinstance(payload.get("calls"), list)
            or not all(isinstance(call, dict) for call in payload["calls"])
        ):
            raise ValueError(
                f"Gong response from {endpoint} is not the expected JSON object "
                f"with a 'calls' list"
            )
        return payload


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_GONG_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Gong configuration: {exc}")
    if len(variables) == 1:
        missing_field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {missing_field}=... to the constructor or "
    else:
        override = "pass base_url=/access_key=/access_key_secret= to the constructor or "
    return ValueError(f"no Gong configuration: {override}set {', '.join(variables)}")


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


def _header(headers: Mapping[str, str], name: str) -> str | None:
    """Case-insensitive response-header lookup."""
    wanted = name.lower()
    for key, value in headers.items():
        if key.lower() == wanted:
            return value
    return None


def _error_context(body: str) -> str:
    """The response's ``errors``/``requestId`` context, falling back to a body snippet."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        payload = None
    parts: list[str] = []
    if isinstance(payload, dict):
        errors = payload.get("errors")
        if isinstance(errors, list) and errors:
            parts.append("errors: " + "; ".join(str(error) for error in errors))
        request_id = payload.get("requestId")
        if request_id:
            parts.append(f"requestId: {request_id}")
    if not parts:
        snippet = " ".join(body.split())[:200]
        if snippet:
            parts.append(snippet)
    return "; ".join(parts)


def _page_rows(
    spec: StreamSpec, calls: list[dict[str, Any]], window: ExtractWindow
) -> list[dict[str, Any]]:
    """Project one page of calls to declared rows with an exact ``[start, end)`` filter."""
    for column, key in _FIELD_MAP.items():
        if calls and all(key not in call for call in calls):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} is missing from the "
                f"Gong response (dropped or renamed?)"
            )
    rows: list[dict[str, Any]] = []
    for call in calls:
        row: dict[str, Any] = {}
        for column, key in _FIELD_MAP.items():
            value = call.get(key, _MISSING)
            if value is _MISSING or value is None:
                row[column] = None
            elif isinstance(spec.schema.field(column).type, pa.TimestampType):
                row[column] = _parse_timestamp(value, spec.name, column)
            elif spec.schema.field(column).type == pa.int64():
                if isinstance(value, bool) or not isinstance(value, int):
                    raise ValueError(
                        f"stream {spec.name!r}: field {column!r} expected an integer, "
                        f"got {type(value).__name__}"
                    )
                row[column] = value
            elif isinstance(value, str):
                row[column] = value
            else:
                raise ValueError(
                    f"stream {spec.name!r}: field {column!r} expected a string, "
                    f"got {type(value).__name__}"
                )
        started = row.get("started")
        if started is None or not (window.start <= started < window.end):
            continue
        row["event_date"] = started.date()
        rows.append(row)
    return rows


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime | None:
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected an ISO 8601 timestamp, "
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
