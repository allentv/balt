"""Navan source connector: window-bounded streams over the Navan Expense API.

Endpoints (base ``https://api.navan.com/v1/expense``):

- ``GET /transactions`` with the nine transaction ``type`` families and a
  padded server-side ``transaction_date.from``/``transaction_date.to``
  pre-filter, sliced into deterministic ≤90-day sub-windows (the API caps
  date ranges at 93 days);
- ``GET /audit-logs`` with the window bounds sent verbatim as ``from``/``to``
  (documented inclusive start / exclusive end), sliced into ≤30-day
  sub-windows (the API caps ranges at 31 days).

Both streams follow keyset ``cursor`` pagination to exhaustion, re-check
every record against the exact half-open ``[start, end)`` window
client-side, and emit deterministic 10,000-row batches sorted by
``(time field, id)``.

Authentication is the OAuth 2.0 client-credentials grant against
``https://app.navan.com/ta-auth/oauth/token`` (``app-fra.navan.com`` for EU
tenants), configured through ``BALT_NAVAN_CLIENT_ID``,
``BALT_NAVAN_CLIENT_SECRET`` and ``BALT_NAVAN_REGION``; constructor
arguments win over the environment. EU requests carry Navan's mandatory
``X-ta-region=EU`` header. HTTP uses only the standard library behind an
injectable ``transport=`` seam (core stays pyarrow + pydantic-settings).
"""

import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from typing import Any, cast

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.navan.schemas import AUDIT_LOGS_SPEC, TRANSACTIONS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "NavanAPIError",
    "NavanConnector",
    "NavanSettings",
    "Transport",
    "TransportResponse",
]

_ENV_PREFIX = "BALT_NAVAN_"
_CLIENT_ID_ENV = _ENV_PREFIX + "CLIENT_ID"
_CLIENT_SECRET_ENV = _ENV_PREFIX + "CLIENT_SECRET"
_REGION_ENV = _ENV_PREFIX + "REGION"

_BASE_URL = "https://api.navan.com/v1/expense"
_TOKEN_URLS: dict[str, str] = {
    "US": "https://app.navan.com/ta-auth/oauth/token",
    "EU": "https://app-fra.navan.com/ta-auth/oauth/token",
}

#: All nine transaction families of the generic expense endpoint; ``type`` is
#: a required array and every request also needs at least one date filter.
_TRANSACTION_TYPES = (
    "TRANSACTIONS",
    "MANUAL_TRANSACTIONS",
    "CONNECT",
    "REPAYMENTS",
    "FEES",
    "ADJUSTMENTS",
    "DAILY_REBATE",
    "DISPUTE",
    "STATEMENT_PAYMENTS",
)

#: Deterministic sub-window widths derived only from the window bounds:
#: 90 days for transactions (the API caps date ranges at 93 days; ±1 day of
#: pre-filter padding still fits) and 30 days for audit logs (cap 31 days).
_TRANSACTION_SLICE_DAYS = 90
_AUDIT_SLICE_DAYS = 30
#: ``size`` (1-500) is documented for audit-logs only — never pass the
#: undocumented parameter to the transaction endpoints.
_AUDIT_PAGE_SIZE = "500"
_BATCH_ROWS = 10_000

#: Declared column -> source path within one record (nested ``event_details``
#: flattened into dotted columns). Drift is checked per page against these.
_SOURCE_PATHS: dict[str, tuple[tuple[str, tuple[str, ...]], ...]] = {
    "transactions": (
        ("_type", ("_type",)),
        ("id", ("id",)),
        ("transaction_type", ("transaction_type",)),
        ("activity_type", ("activity_type",)),
        ("transaction_date", ("transaction_date",)),
        ("posted_date", ("posted_date",)),
        ("amount", ("amount",)),
        ("currency", ("currency",)),
        ("approval_status", ("approval_status",)),
        ("vendor_name", ("vendor_name",)),
        ("employee_id", ("employee_id",)),
        ("department", ("department",)),
        ("modified_timestamp", ("modified_timestamp",)),
    ),
    "audit_logs": (
        ("audit_log_uuid", ("audit_log_uuid",)),
        ("event_timestamp", ("event_timestamp",)),
        ("actor_id", ("actor_id",)),
        ("actor_name", ("actor_name",)),
        ("company_id", ("company_id",)),
        ("resource_id", ("resource_id",)),
        ("resource_category", ("resource_category",)),
        ("event_name", ("event_name",)),
        ("resource_operation", ("resource_operation",)),
        ("event_details.subject", ("event_details", "subject")),
        ("event_details.field", ("event_details", "field")),
        ("event_details.description", ("event_details", "description")),
        ("event_details.old_value", ("event_details", "old_value")),
        ("event_details.new_value", ("event_details", "new_value")),
    ),
}

#: Deterministic emission order per stream: (time field, id).
_SORT_KEYS: dict[str, tuple[str, str]] = {
    "transactions": ("transaction_date", "id"),
    "audit_logs": ("event_timestamp", "audit_log_uuid"),
}


class NavanSettings(BaseSettings):
    """Environment-backed OAuth configuration for the Navan connector.

    Reads the ``BALT_NAVAN_*`` variables with no other arguments; each field
    description names its exact variable so IDEs surface the settings. The
    connector lets explicit constructor arguments win over these values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    client_id: str = Field(
        min_length=1,
        description=(
            "OAuth 2.0 client-credentials client id posted to the Navan token "
            f"endpoint; environment variable {_CLIENT_ID_ENV}."
        ),
    )
    client_secret: str = Field(
        min_length=1,
        description=(
            "OAuth 2.0 client-credentials client secret posted to the Navan token "
            f"endpoint; environment variable {_CLIENT_SECRET_ENV}."
        ),
    )
    region: str = Field(
        default="US",
        description=(
            "Navan tenant region: US (default, app.navan.com) or EU "
            f"(app-fra.navan.com plus the X-ta-region=EU header); "
            f"environment variable {_REGION_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS: dict[str, tuple[str, str, str]] = {
    "client_id": ("client id", "client_id", _CLIENT_ID_ENV),
    "client_secret": ("client secret", "client_secret", _CLIENT_SECRET_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems: list[str] = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(f"no Navan {label}: pass {ctor}=... to the constructor or set {env_var}")
    return ValueError("; ".join(problems))


class NavanAPIError(Exception):
    """A non-2xx Navan response; carries status, endpoint, and the API message."""


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body, and headers."""

    status: int
    body: bytes
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(method, url, headers, body) -> response``.
#: Non-2xx responses come back as a ``TransportResponse`` with ``status >= 400``
#: (the connector translates them); connection-level failures raise
#: ``urllib.error.URLError`` — the connector chains those into
#: ``ConnectionError``.
Transport = Callable[[str, str, Mapping[str, str], bytes | None], TransportResponse]


class NavanConnector:
    """Extract the fixed-schema ``transactions`` and ``audit_logs`` streams.

    Configuration resolves constructor-first (``client_id``, ``client_secret``,
    ``region``) with a fallback to the ``BALT_NAVAN_*`` environment variables;
    missing or invalid values raise naming the variable. ``transport=`` swaps
    the default stdlib HTTP implementation for a canned-response fake in tests.
    """

    name = "navan"

    def __init__(
        self,
        client_id: str | None = None,
        client_secret: str | None = None,
        region: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._client_id = client_id
        self._client_secret = client_secret
        self._region = region
        self._transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (TRANSACTIONS_SPEC, AUDIT_LOGS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        client_id, client_secret, region = self._config()
        token = self._fetch_token(client_id, client_secret, region)
        headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
        if region == "EU":
            headers["X-ta-region"] = "EU"
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        rows = self._collect(spec, headers, start, end)
        time_column, id_column = _SORT_KEYS[spec.name]
        rows.sort(key=lambda row: (row[time_column], row[id_column] or ""))
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _SPECS_BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_SPECS_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment.
        overrides: dict[str, str] = {}
        if self._client_id is not None:
            overrides["client_id"] = self._client_id
        if self._client_secret is not None:
            overrides["client_secret"] = self._client_secret
        if self._region is not None:
            overrides["region"] = self._region
        try:
            settings = NavanSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        if settings.region not in ("US", "EU"):
            raise ValueError(
                f"invalid Navan region {settings.region!r}: pass region=... to the "
                f"constructor or set {_REGION_ENV} (expected US or EU)"
            )
        return settings.client_id, settings.client_secret, settings.region

    def _fetch_token(self, client_id: str, client_secret: str, region: str) -> str:
        """POST the client-credentials grant once per extract (no ``scope``)."""
        url = _TOKEN_URLS[region]
        body = urllib.parse.urlencode(
            {
                "grant_type": "client_credentials",
                "client_id": client_id,
                "client_secret": client_secret,
            }
        ).encode()
        headers = {
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "application/json",
        }
        if region == "EU":
            headers["X-ta-region"] = "EU"
        response = self._send("POST", url, headers, body, "token request")
        suffix = _request_id_suffix(response.headers)
        payload = _decode_json(response.body, url, "Navan token response")
        if not isinstance(payload, dict):
            raise ValueError(
                f"Navan token response from {url} is not a JSON object "
                f"(got {type(payload).__name__}){suffix}"
            )
        token = payload.get("access_token")
        if not isinstance(token, str) or not token:
            raise ValueError(
                f"Navan token response from {url} does not carry an access_token "
                f"(got {type(token).__name__}){suffix}"
            )
        return token

    def _send(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes | None,
        what: str,
    ) -> TransportResponse:
        try:
            response = self._transport(method, url, headers, body)
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Navan {what} to {url} failed: {exc.reason}") from exc
        if response.status >= 400:
            raise _api_error(response, url, what)
        return response

    def _collect(
        self,
        spec: StreamSpec,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Fetch every slice and page of the window; return projected rows."""
        if spec.name == "transactions":
            build_url = _transactions_url
            project = _project_transaction
            slice_days = _TRANSACTION_SLICE_DAYS
        else:
            build_url = _audit_logs_url
            project = _project_audit_log
            slice_days = _AUDIT_SLICE_DAYS
        paths = _SOURCE_PATHS[spec.name]
        rows: list[dict[str, Any]] = []
        for slice_start, slice_end in _slices(start, end, slice_days):
            cursor: str | None = None
            while True:
                url = build_url(slice_start, slice_end, cursor)
                records, cursor = self._fetch_page(spec, paths, headers, url)
                for record in records:
                    projected = project(spec, record, url)
                    if projected is None:
                        continue  # null window time: SQL NULL semantics, excluded
                    row, instant = projected
                    # Exact half-open re-check against the window (which the
                    # padded server pre-filter only narrows) AND the slice:
                    # slices are disjoint, so padding overlap between
                    # neighbouring slices can never emit a record twice.
                    if start <= instant < end and slice_start <= instant < slice_end:
                        rows.append(row)
                if cursor is None:
                    break
        return rows

    def _fetch_page(
        self,
        spec: StreamSpec,
        paths: tuple[tuple[str, tuple[str, ...]], ...],
        headers: Mapping[str, str],
        url: str,
    ) -> tuple[list[dict[str, Any]], str | None]:
        """Fetch one page; return ``(records, next_cursor)`` (cursor ``None`` = done)."""
        response = self._send("GET", url, headers, None, f"{spec.name} request")
        suffix = _request_id_suffix(response.headers)
        payload = _decode_json(response.body, url, f"Navan {spec.name} response")
        if not isinstance(payload, dict):
            raise ValueError(
                f"Navan {spec.name} response from {url} is not a JSON object "
                f"(got {type(payload).__name__}){suffix}"
            )
        content = payload.get("content")
        if not isinstance(content, list):
            raise ValueError(
                f"Navan {spec.name} response from {url} has no 'content' list "
                f"(got {type(content).__name__}){suffix}"
            )
        records: list[dict[str, Any]] = []
        for item in content:
            if not isinstance(item, dict):
                raise ValueError(
                    f"Navan {spec.name} response from {url} contains a non-object "
                    f"record entry ({type(item).__name__}){suffix}"
                )
            records.append(cast(dict[str, Any], item))
        _require_declared_fields(spec, paths, records, url)
        next_cursor = payload.get("next_cursor")
        if payload.get("has_next") and isinstance(next_cursor, str) and next_cursor:
            return records, next_cursor
        return records, None


_SPECS_BY_NAME: dict[str, StreamSpec] = {
    TRANSACTIONS_SPEC.name: TRANSACTIONS_SPEC,
    AUDIT_LOGS_SPEC.name: AUDIT_LOGS_SPEC,
}


def _stdlib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None
) -> TransportResponse:
    """Default transport: one stdlib round-trip; non-2xx becomes a response."""
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    try:
        with urllib.request.urlopen(request) as response:
            return TransportResponse(
                status=response.status,
                body=response.read(),
                headers=dict(response.headers),
            )
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        return TransportResponse(
            status=exc.code,
            body=raw,
            headers=dict(exc.headers) if exc.headers else {},
        )


def _slices(start: datetime, end: datetime, days: int) -> Iterator[tuple[datetime, datetime]]:
    """Deterministic half-open sub-windows ``[start, start+days)``, …, last ends at ``end``."""
    step = timedelta(days=days)
    current = start
    while current < end:
        following = min(current + step, end)
        yield current, following
        current = following


def _rfc3339(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _transactions_url(slice_start: datetime, slice_end: datetime, cursor: str | None) -> str:
    """Generic transactions query with a ±1-day padded date pre-filter.

    The ``.from``/``.to`` inclusiveness is undocumented, so the server-side
    span covers the boundary days under either reading; membership is decided
    by the exact client-side re-check, never by the pre-filter.
    """
    date_from = (slice_start.date() - timedelta(days=1)).isoformat()
    date_to = ((slice_end - timedelta(microseconds=1)).date() + timedelta(days=1)).isoformat()
    params: list[tuple[str, str]] = [
        ("type", ",".join(_TRANSACTION_TYPES)),
        ("transaction_date.from", date_from),
        ("transaction_date.to", date_to),
    ]
    if cursor is not None:
        params.append(("cursor", cursor))
    query = urllib.parse.urlencode(params, safe=",")
    return f"{_BASE_URL}/transactions?{query}"


def _audit_logs_url(slice_start: datetime, slice_end: datetime, cursor: str | None) -> str:
    """Audit-logs query: window bounds verbatim (inclusive ``from`` / exclusive ``to``)."""
    params: list[tuple[str, str]] = [
        ("from", _rfc3339(slice_start)),
        ("to", _rfc3339(slice_end)),
        ("size", _AUDIT_PAGE_SIZE),
    ]
    if cursor is not None:
        params.append(("cursor", cursor))
    return f"{_BASE_URL}/audit-logs?{urllib.parse.urlencode(params)}"


def _dig(record: Mapping[str, Any], path: tuple[str, ...]) -> tuple[Any, bool]:
    """Walk a nested path; return ``(value, present)``.

    A null intermediate (e.g. ``"event_details": null``) is present with a
    null value; a missing key is absent.
    """
    node: Any = record
    for key in path:
        if node is None:
            return None, True
        if not isinstance(node, Mapping) or key not in node:
            return None, False
        node = node[key]
    return node, True


def _require_declared_fields(
    spec: StreamSpec,
    paths: tuple[tuple[str, tuple[str, ...]], ...],
    records: list[dict[str, Any]],
    url: str,
) -> None:
    """Raise before any batch if a declared column is absent from every record of a page."""
    if not records:
        return
    for column, path in paths:
        if not any(_dig(record, path)[1] for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared column {column!r} missing from "
                f"Navan response for {url}"
            )


def _parse_date(stream: str, column: str, value: Any, url: str) -> date:
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} must be a YYYY-MM-DD string, "
            f"got {type(value).__name__} (Navan response for {url})"
        )
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} is not a valid YYYY-MM-DD date: "
            f"{value!r} (Navan response for {url})"
        ) from exc


def _parse_timestamp(stream: str, column: str, value: Any, url: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} must be an ISO-8601 string, "
            f"got {type(value).__name__} (Navan response for {url})"
        )
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} is not a valid ISO-8601 "
            f"timestamp: {value!r} (Navan response for {url})"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _project_transaction(
    spec: StreamSpec, record: Mapping[str, Any], url: str
) -> tuple[dict[str, Any], datetime] | None:
    """Project one transaction onto the declared columns; ``None`` = null window time."""
    raw_date, present = _dig(record, ("transaction_date",))
    if not present or raw_date is None:
        return None  # JSON-absent ≡ SQL NULL: the record is excluded
    txn_date = _parse_date(spec.name, "transaction_date", raw_date, url)
    instant = datetime.combine(txn_date, time.min, tzinfo=UTC)  # day-midnight instant
    row: dict[str, Any] = {}
    for column, path in _SOURCE_PATHS["transactions"]:
        value, _present = _dig(record, path)
        if column == "transaction_date":
            row[column] = txn_date
        elif column == "posted_date":
            row[column] = None if value is None else _parse_date(spec.name, column, value, url)
        elif column == "modified_timestamp":
            row[column] = (
                None if value is None else _parse_timestamp(spec.name, column, value, url)
            )
        else:
            row[column] = None if value is None else str(value)
    return row, instant


def _project_audit_log(
    spec: StreamSpec, record: Mapping[str, Any], url: str
) -> tuple[dict[str, Any], datetime] | None:
    """Project one audit log onto the declared columns; ``None`` = null window time."""
    raw_ts, present = _dig(record, ("event_timestamp",))
    if not present or raw_ts is None:
        return None  # JSON-absent ≡ SQL NULL: the record is excluded
    instant = _parse_timestamp(spec.name, "event_timestamp", raw_ts, url)
    row: dict[str, Any] = {}
    for column, path in _SOURCE_PATHS["audit_logs"]:
        value, _present = _dig(record, path)
        if column == "event_timestamp":
            row[column] = instant
        else:
            row[column] = None if value is None else str(value)
    row["event_date"] = instant.date()  # derived UTC partition column
    return row, instant


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _decode_json(body: bytes, url: str, what: str) -> Any:
    try:
        return json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"{what} from {url} is not valid JSON: {exc}") from exc


def _header(headers: Mapping[str, str], name: str) -> str | None:
    lowered = name.lower()
    for key, value in headers.items():
        if key.lower() == lowered:
            return value
    return None


def _request_id_suffix(headers: Mapping[str, str]) -> str:
    """Preserve the ``ta-request-uuid`` response header in raised errors."""
    request_id = _header(headers, "ta-request-uuid")
    return f" [ta-request-uuid: {request_id}]" if request_id else ""


def _api_error(response: TransportResponse, url: str, what: str) -> NavanAPIError:
    status = response.status
    body = response.body.decode("utf-8", errors="replace")
    stripped = body.strip()
    message: str | None = None
    if stripped:
        try:
            data = json.loads(stripped)
        except json.JSONDecodeError:
            data = None
        if isinstance(data, dict):
            candidate = data.get("message") or data.get("error")
            if isinstance(candidate, str):
                message = candidate
    detail = f": {message}" if message else (f": {stripped[:200]}" if stripped else "")
    suffix = _request_id_suffix(response.headers)
    if status == 401:
        return NavanAPIError(
            f"Navan authentication failed (status {status}) for {url}: client "
            f"credentials rejected or access token invalid/expired{detail}{suffix}"
        )
    if status == 403:
        return NavanAPIError(
            f"Navan access denied (status {status}) for {url}: company not "
            f"authorized for Expense API access, missing credential scopes, or "
            f"(for audit logs) ineligible account{detail}{suffix}"
        )
    if status == 429:
        return NavanAPIError(
            f"Navan rate limit exceeded (status {status}) for {url}: no in-process "
            f"retry is attempted; response headers: {dict(response.headers)!r}{suffix}"
        )
    return NavanAPIError(
        f"Navan API request failed (status {status}) for {url}{detail}{suffix}"
    )
