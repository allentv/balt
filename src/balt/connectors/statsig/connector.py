"""Statsig source connector: window-bounded gates, configs, and audit logs.

Three fixed streams over the Statsig Console API (``https://statsigapi.net``):

- ``gates``      — ``GET /console/v1/gates`` (``includeArchived=true``),
- ``configs``    — ``GET /console/v1/dynamic_configs``,
- ``audit_logs`` — ``GET /console/v1/audit_logs``.

Every request carries ``STATSIG-API-KEY`` (a Console API key — client and
server keys cannot call this API) and ``STATSIG-API-VERSION: 20240601``. The
key comes from a constructor argument or ``BALT_STATSIG_API_KEY``, with the
constructor taking precedence; a missing value raises naming the variable.

Windows are half-open ``[start, end)`` and derived solely from the
``ExtractWindow`` (never the wall clock). Gates/configs window on the
effective change time ``lastModifiedTime ?? createdTime`` (epoch ms);
audit entries window on ``event_time`` reconstructed from ``date`` + ``time``
(parsed as UTC — the recorded design assumption). Server-side bounds narrow
traffic (day-granular ``startDate``/``endDate`` on audit requests), but the
exact client-side half-open check is authoritative.

Pagination is page-number driven (``limit=10``/``page`` from 1) and stops
when ``pagination.nextPage`` is null/absent or a page returns an empty
``data`` array. The whole window is fetched before the first batch is
yielded, rows sort by ``id`` (gates/configs) or ``(event_time, id)``
(audit), and batches are 10,000 rows — reruns of an unchanged window are
identical. HTTP uses only the standard library behind an injectable
``transport=`` seam; non-2xx responses raise with status and the API's
``message`` (401: Console-API-key cause, 403: role scope, 429: no
in-process retry — the orchestrator owns backoff), connection failures
raise a chained ``ConnectionError``, and wrong-shape bodies raise naming
the endpoint. No dependency beyond core pyarrow + pydantic-settings.
"""

import json
import logging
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

from balt.connectors.statsig.schemas import (
    AUDIT_LOGS_SPEC,
    CONFIGS_SPEC,
    GATES_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "StatsigConnector",
    "StatsigSettings",
    "Transport",
    "TransportResponse",
]

_BASE_URL = "https://statsigapi.net"
_API_KEY_ENV = "BALT_STATSIG_API_KEY"
_API_VERSION = "20240601"
_PAGE_LIMIT = 10  # the documented example value; no maximum is documented
_BATCH_ROWS = 10_000

_ENDPOINTS = {
    "gates": "/console/v1/gates",
    "configs": "/console/v1/dynamic_configs",
    "audit_logs": "/console/v1/audit_logs",
}

#: Declared column -> source field path within one record (all flat here;
#: ``event_time`` is derived from ``date`` + ``time``).
_FIELDS: dict[str, tuple[tuple[str, tuple[str, ...]], ...]] = {
    "gates": (
        ("id", ("id",)),
        ("name", ("name",)),
        ("id_type", ("idType",)),
        ("tags", ("tags",)),
        ("rules", ("rules",)),
        ("creator_id", ("creatorID",)),
        ("creator_name", ("creatorName",)),
        ("last_modifier_id", ("lastModifierID",)),
        ("last_modifier_name", ("lastModifierName",)),
        ("version", ("version",)),
        ("created_time", ("createdTime",)),
        ("last_modified_time", ("lastModifiedTime",)),
    ),
    "configs": (
        ("id", ("id",)),
        ("name", ("name",)),
        ("id_type", ("idType",)),
        ("default_value", ("defaultValue",)),
        ("tags", ("tags",)),
        ("rules", ("rules",)),
        ("creator_id", ("creatorID",)),
        ("creator_name", ("creatorName",)),
        ("last_modifier_id", ("lastModifierID",)),
        ("last_modifier_name", ("lastModifierName",)),
        ("version", ("version",)),
        ("created_time", ("createdTime",)),
        ("last_modified_time", ("lastModifiedTime",)),
    ),
    "audit_logs": (
        ("id", ("id",)),
        ("name", ("name",)),
        ("change_log", ("changeLog",)),
        ("action_type", ("actionType",)),
        ("updated_by", ("updatedBy",)),
        ("updated_by_user_id", ("updatedByUserID",)),
        ("modifier_email", ("modifierEmail",)),
        ("changes", ("changes",)),
        ("tags", ("tags",)),
        ("target_app_ids", ("targetAppIDs",)),
        ("event_time", ("date", "time")),
    ),
}

#: Declared columns whose source value is JSON, serialized canonically.
_JSON_COLUMNS = frozenset({"tags", "rules", "default_value", "changes", "target_app_ids"})


class StatsigSettings(BaseSettings):
    """Environment configuration for the Statsig connector.

    Loadable via ``StatsigSettings()`` directly from the environment; the
    field description names ``BALT_STATSIG_API_KEY`` so the class surfaces
    the exact variable in IDEs. An explicit ``StatsigConnector`` constructor
    argument takes precedence over the environment value.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_STATSIG_")

    api_key: str = Field(
        description=(
            "Statsig Console API key sent as the STATSIG-API-KEY header "
            "(environment variable: BALT_STATSIG_API_KEY)."
        )
    )


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


class StatsigConnector:
    """Extract the fixed ``gates``/``configs``/``audit_logs`` streams from Statsig.

    Configuration resolves constructor-first (``api_key``) with a fallback
    to ``BALT_STATSIG_API_KEY``; missing values raise naming the variable.
    ``transport=`` swaps the default stdlib HTTP implementation for a
    canned-response fake in tests.
    """

    name = "statsig"

    def __init__(
        self,
        api_key: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_key = api_key
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (GATES_SPEC, CONFIGS_SPEC, AUDIT_LOGS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        api_key = self._config()
        headers = {
            "STATSIG-API-KEY": api_key,
            "STATSIG-API-VERSION": _API_VERSION,
            "Accept": "application/json",
        }
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        # The whole window is fetched (and validated) before the first batch
        # is yielded: a failed page raises here and can never emit partial
        # results.
        if spec.name == "audit_logs":
            rows = self._fetch_audit(headers, start, end)
            rows.sort(key=lambda row: (row["event_time"], row["id"]))
        else:
            rows = self._fetch_objects(spec, headers, start, end)
            rows.sort(key=lambda row: row["id"])
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> str:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {"api_key": self._api_key} if self._api_key is not None else {}
        try:
            settings = StatsigSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        if not settings.api_key:
            raise ValueError(
                f"no Statsig Console API key: pass api_key=... to the constructor "
                f"or set {_API_KEY_ENV}"
            )
        return settings.api_key

    def _fetch_objects(
        self,
        spec: StreamSpec,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Page through gates/configs, keeping records whose effective change time is in ``[start, end)``."""
        params: dict[str, str] = {"limit": str(_PAGE_LIMIT)}
        if spec.name == "gates":
            params["includeArchived"] = "true"
        fields = _FIELDS[spec.name]
        endpoint = _ENDPOINTS[spec.name]
        rows: list[dict[str, Any]] = []
        page = 1
        while True:
            params["page"] = str(page)
            records, has_next = self._get(endpoint, params, headers)
            _require_declared(spec, fields, records)
            for record in records:
                effective = _effective_change_time(record)
                if effective is None or not (start <= effective < end):
                    continue  # exact half-open filtering, client-side and authoritative
                row = _project(spec, fields, record)
                row["event_date"] = effective.date()
                rows.append(row)
            if not records or not has_next:
                break
            page += 1
        return rows

    def _fetch_audit(
        self,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Page through audit logs bounded by window-derived dates, keeping entries in ``[start, end)``."""
        spec = AUDIT_LOGS_SPEC
        fields = _FIELDS[spec.name]
        endpoint = _ENDPOINTS[spec.name]
        # Day-granular server bounds always contain the window; the exact
        # client-side check below decides membership. Never omitted: the
        # API's default is a wall-clock-relative "last 90 days" search.
        params: dict[str, str] = {
            "limit": str(_PAGE_LIMIT),
            "startDate": start.date().isoformat(),
            "endDate": end.date().isoformat(),
        }
        rows: list[dict[str, Any]] = []
        page = 1
        while True:
            params["page"] = str(page)
            records, has_next = self._get(endpoint, params, headers)
            _require_declared(spec, fields, records)
            for record in records:
                event_time = _audit_event_time(record)
                if event_time is None or not (start <= event_time < end):
                    continue  # inclusive server dates corrected exactly, client-side
                row = _project(spec, fields, record)
                row["event_time"] = event_time
                row["event_date"] = event_time.date()
                rows.append(row)
            if not records or not has_next:
                break
            page += 1
        return rows

    def _get(
        self,
        endpoint: str,
        params: Mapping[str, str],
        headers: Mapping[str, str],
    ) -> tuple[list[dict[str, Any]], bool]:
        """Fetch one page; return ``(records, more pages reported)``."""
        url = f"{_BASE_URL}{endpoint}?{urllib.parse.urlencode(params)}"
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Statsig request to {endpoint} failed: {exc}") from exc
        if not 200 <= response.status < 300:
            raise _http_error(response, endpoint)
        payload = _decode_envelope(response.body, endpoint)
        records = payload["data"]
        pagination = payload.get("pagination")
        has_next = bool(pagination.get("nextPage")) if isinstance(pagination, Mapping) else False
        return records, has_next


_BY_NAME: dict[str, StreamSpec] = {
    GATES_SPEC.name: GATES_SPEC,
    CONFIGS_SPEC.name: CONFIGS_SPEC,
    AUDIT_LOGS_SPEC.name: AUDIT_LOGS_SPEC,
}


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _effective_change_time(record: Mapping[str, Any]) -> datetime | None:
    """``lastModifiedTime`` when set, else ``createdTime`` (epoch ms -> UTC)."""
    last_modified = record.get("lastModifiedTime")
    value = last_modified if last_modified is not None else record.get("createdTime")
    return _epoch_ms(value)


def _epoch_ms(value: Any) -> datetime | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        return datetime.fromtimestamp(value / 1000, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None


def _audit_event_time(record: Mapping[str, Any]) -> datetime | None:
    """Reconstruct an audit entry's timestamp from ``date`` + ``time`` as UTC."""
    date_value = record.get("date")
    time_value = record.get("time")
    if not isinstance(date_value, str) or not isinstance(time_value, str):
        return None
    date_text = date_value.strip()
    time_text = time_value.strip()
    suffix = time_text[8:].strip()
    if suffix and not suffix.startswith(("GMT+0000", "UTC")):  # never misread a non-UTC clock
        return None
    for date_format in ("%Y-%m-%d", "%a %b %d %Y"):
        try:
            parsed = datetime.strptime(
                f"{date_text} {time_text[:8]}", f"{date_format} %H:%M:%S"
            )
        except ValueError:
            continue
        return parsed.replace(tzinfo=UTC)
    return None


def _require_declared(
    spec: StreamSpec,
    fields: tuple[tuple[str, tuple[str, ...]], ...],
    records: list[dict[str, Any]],
) -> None:
    """Raise before any batch if a declared column is absent from every record of a page."""
    if not records:
        return
    for column, path in fields:
        for source_key in path:
            if all(source_key not in record for record in records):
                raise ValueError(
                    f"stream {spec.name!r}: declared column {column!r} missing from every "
                    f"record of a fetched page (source field {source_key!r} absent)"
                )


def _project(
    spec: StreamSpec,
    fields: tuple[tuple[str, tuple[str, ...]], ...],
    record: Mapping[str, Any],
) -> dict[str, Any]:
    """Project one record onto exactly the declared columns (undeclared fields dropped)."""
    row: dict[str, Any] = {}
    for column, path in fields:
        if column in ("created_time", "last_modified_time"):
            row[column] = _epoch_ms(record.get(path[0]))
            continue
        if column == "event_time":
            continue  # derived by the caller from date + time
        value = record.get(path[0])
        if value is None:
            row[column] = None
        elif column in _JSON_COLUMNS:
            row[column] = json.dumps(value, sort_keys=True, separators=(",", ":"))
        elif column == "version":
            try:
                row[column] = int(value)
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    f"stream {spec.name!r}: field {column!r} expected an integer, "
                    f"got {type(value).__name__}"
                ) from exc
        elif isinstance(value, str):
            row[column] = value
        else:
            raise ValueError(
                f"stream {spec.name!r}: field {column!r} expected a string, "
                f"got {type(value).__name__}"
            )
    return row


def _decode_envelope(body: str, endpoint: str) -> dict[str, Any]:
    try:
        payload = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Statsig response for {endpoint} is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValueError(
            f"Statsig response for {endpoint} is not the expected JSON object with "
            f"'message', 'data', and 'pagination' (got {type(payload).__name__})"
        )
    data = payload.get("data")
    if not isinstance(data, list) or not all(isinstance(item, dict) for item in data):
        raise ValueError(
            f"Statsig response for {endpoint} is not the expected JSON object with a "
            f"'data' array of records"
        )
    return payload


def _http_error(response: TransportResponse, endpoint: str) -> Exception:
    """Build the actionable error for a non-2xx response (no retry is ever attempted)."""
    message = _response_message(response.body)
    status = response.status
    if status == 401:
        return PermissionError(
            f"Statsig authentication failed: HTTP {status} from {endpoint}: {message}; "
            f"the key must be a Console API key — client and server keys cannot call "
            f"this API (check {_API_KEY_ENV})"
        )
    if status == 403:
        return PermissionError(
            f"Statsig request forbidden: HTTP {status} from {endpoint}: {message}; "
            f"the Console API key's owner is missing the required role scope"
        )
    if status == 429:
        return RuntimeError(
            f"Statsig rate limited: HTTP {status} from {endpoint}: {message}; "
            f"no automatic retry is attempted — the orchestrator owns backoff"
        )
    return RuntimeError(f"Statsig request failed: HTTP {status} from {endpoint}: {message}")


def _response_message(body: str) -> str:
    """The API's ``message`` field when present, else a whitespace-flattened snippet."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        payload = None
    if isinstance(payload, dict) and isinstance(payload.get("message"), str):
        message = payload["message"].strip()
        if message:
            return message
    snippet = " ".join(body.split())[:200]
    return snippet if snippet else "(empty response body)"


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after ``BALT_STATSIG_API_KEY``."""
    missing = [
        error
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"] and error["loc"][0] == "api_key"
    ]
    if not missing:
        return ValueError(f"invalid Statsig configuration: {exc}")
    return ValueError(
        f"no Statsig configuration: pass api_key=... to the constructor or set {_API_KEY_ENV}"
    )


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
