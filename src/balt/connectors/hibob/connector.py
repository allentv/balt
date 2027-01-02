"""HiBob ("Bob") source connector: fixed-schema, window-bounded streams over HTTP.

Extracts time-off request changes from Bob's public REST API in a single,
unpaginated response:

``GET {base_url}/timeoff/requests/changes?since={start}&to={end}&includePending=true``

Authentication is HTTP Basic with a Bob API service user (created under
Integrations → API service users):
``Authorization: Basic base64(serviceUserId:serviceToken)``.

Configuration comes from constructor arguments falling back to the
``BALT_HIBOB_SERVICE_USER_ID``, ``BALT_HIBOB_SERVICE_TOKEN``, and
``BALT_HIBOB_BASE_URL`` (default ``https://api.hibob.com/v1``) environment
variables; no credentials are ever hardcoded.

HTTP uses the standard library; environment configuration loads through a
``pydantic-settings`` ``BaseSettings`` class (``HiBobSettings``) whose field
descriptions name each variable, so ``HiBobSettings()`` loads directly from
the environment. Tests inject a fake through the ``transport=`` constructor
seam instead of touching the network.
"""

import base64
import calendar
import json
import logging
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.hibob.schemas import TIME_OFF_CHANGES_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["HiBobConnector", "HiBobSettings"]

_SERVICE_USER_ID_ENV = "BALT_HIBOB_SERVICE_USER_ID"
_SERVICE_TOKEN_ENV = "BALT_HIBOB_SERVICE_TOKEN"
_BASE_URL_ENV = "BALT_HIBOB_BASE_URL"
_DEFAULT_BASE_URL = "https://api.hibob.com/v1"
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"

Transport = Callable[[str, str, Mapping[str, str], bytes | None], bytes]

# Declared stream column -> HiBob change property; ``event_date`` is derived.
_SOURCE_FIELDS = {
    "change_type": "changeType",
    "request_id": "requestId",
    "change_reason": "changeReason",
    "employee_id": "employeeId",
    "employee_name": "employeeDisplayName",
    "employee_email": "employeeEmail",
    "policy_type": "policyTypeDisplayName",
    "request_type": "type",
    "duration_unit": "durationUnit",
    "total_duration": "totalDuration",
    "total_cost": "totalCost",
    "start_date": "startDate",
    "end_date": "endDate",
    "time_zone": "timeZone",
    "visibility": "visibility",
    "created_on": "createdOn",
    "original_request_id": "originalRequestId",
    "previous_request_id": "previousRequestId",
}


class HiBobSettings(BaseSettings):
    """HiBob service-user configuration loaded from the ``BALT_HIBOB_*`` environment.

    ``HiBobSettings()`` reads the environment with no other arguments; the
    connector composes explicit constructor arguments on top (init values win
    over the environment). Every field description names its exact environment
    variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_HIBOB_")

    service_user_id: str = Field(
        min_length=1,
        description=(
            "Bob API service-user id sent as the first half of the HTTP Basic "
            f"credentials; environment variable {_SERVICE_USER_ID_ENV}."
        ),
    )
    service_token: str = Field(
        min_length=1,
        description=(
            "Bob API service-user token sent as the second half of the HTTP Basic "
            f"credentials; environment variable {_SERVICE_TOKEN_ENV}."
        ),
    )
    base_url: str = Field(
        default=_DEFAULT_BASE_URL,
        min_length=1,
        description=(
            "Base URL of the HiBob REST API; environment variable "
            f"{_BASE_URL_ENV} (default {_DEFAULT_BASE_URL})."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "service_user_id": ("service user id", "service_user_id", _SERVICE_USER_ID_ENV),
    "service_token": ("service token", "service_token", _SERVICE_TOKEN_ENV),
    "base_url": ("base URL", "base_url", _BASE_URL_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no HiBob {label}: pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


def _stdlib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None
) -> bytes:
    """Default transport: one HTTP round-trip via ``urllib`` (HTTPError/URLError propagate)."""
    request = Request(url, data=body, headers=dict(headers), method=method)
    with urlopen(request) as response:  # noqa: S310 - URL comes from connector config
        return response.read()


class HiBobConnector:
    """Extract window-bounded streams from the HiBob time-off changes API.

    Streams are declared, never introspected: ``streams()`` returns the fixed
    ``time_off_changes`` ``StreamSpec``. Credentials come from constructor
    arguments, falling back to ``BALT_HIBOB_*`` environment variables, and are
    resolved when ``extract()`` is called.
    """

    name = "hibob"

    def __init__(
        self,
        service_user_id: str | None = None,
        service_token: str | None = None,
        base_url: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._service_user_id = service_user_id
        self._service_token = service_token
        self._base_url = base_url
        self._transport = transport
        self._by_name = {_STREAM.name: _STREAM for _STREAM in _STREAMS}

    def streams(self) -> tuple[StreamSpec, ...]:
        return _STREAMS

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        _validate_window(window)
        service_user_id, service_token, base_url = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        url = _changes_url(base_url, window)
        headers = {
            "Accept": "application/json",
            "Authorization": f"Basic {_basic_auth(service_user_id, service_token)}",
        }
        raw = _send(transport, "GET", url, headers, None)
        changes = _decode_changes(raw, url)
        rows = _changes_to_rows(changes, spec, window)
        rows.sort(
            key=lambda row: (
                row["created_on"],
                row["request_id"] or -1,
                row["change_type"] or "",
            )
        )
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> tuple[str, str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; empty constructor strings keep their
        # original fall-through (base URL) or failure (credentials) semantics.
        overrides: dict[str, str] = {}
        if self._service_user_id is not None:
            overrides["service_user_id"] = self._service_user_id
        if self._service_token is not None:
            overrides["service_token"] = self._service_token
        if self._base_url:
            overrides["base_url"] = self._base_url
        try:
            settings = HiBobSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.service_user_id, settings.service_token, settings.base_url.rstrip("/")


_STREAMS = (TIME_OFF_CHANGES_SPEC,)


def _six_month_limit(start: datetime) -> datetime:
    """Latest ``to`` Bob accepts for ``since=start``: six calendar months, day-clamped."""
    month_index = start.month - 1 + 6
    year = start.year + month_index // 12
    month = month_index % 12 + 1
    day = min(start.day, calendar.monthrange(year, month)[1])
    return start.replace(day=1, year=year, month=month).replace(day=day)


def _validate_window(window: ExtractWindow) -> None:
    """Fail fast when Bob's documented 6-month since/to range limit would reject the window."""
    limit = _six_month_limit(window.start)
    if window.end > limit:
        raise ValueError(
            f"window [{window.start.isoformat()}, {window.end.isoformat()}) exceeds HiBob's "
            f"6-month since/to range limit: with since={window.start.isoformat()} the API "
            f"accepts to no later than {limit.isoformat()}; extract multiple shorter windows"
        )


def _changes_url(base_url: str, window: ExtractWindow) -> str:
    """Build the changes URL: window bounds solely from ``ExtractWindow``, never the clock."""
    start = window.start.astimezone(UTC).isoformat()
    end = window.end.astimezone(UTC).isoformat()
    # includePending=true: the documented default (false) silently drops changes
    # on requests still in pending status.
    params = {"since": start, "to": end, "includePending": "true"}
    return f"{base_url}/timeoff/requests/changes?{urlencode(params)}"


def _basic_auth(service_user_id: str, service_token: str) -> str:
    """``base64(serviceUserId:serviceToken)`` for the HTTP Basic Authorization header."""
    raw = f"{service_user_id}:{service_token}".encode()
    return base64.b64encode(raw).decode("ascii")


def _send(
    transport: Transport,
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
) -> bytes:
    """One transport call with HiBob-aware error translation."""
    try:
        return transport(method, url, headers, body)
    except HTTPError as exc:
        detail = _error_detail(exc)
        message = (
            f"HiBob time-off changes request to {url} failed with HTTP {exc.code} {exc.reason}"
        )
        if detail:
            message = f"{message}: {detail}"
        if exc.code in (401, 403):
            raise PermissionError(message) from exc
        raise RuntimeError(message) from exc
    except URLError as exc:
        raise ConnectionError(
            f"HiBob time-off changes request to {url} could not be reached: {exc.reason}"
        ) from exc


def _decode_changes(raw: bytes, url: str) -> list[object]:
    """Decode the response body, requiring a JSON object carrying a ``changes`` array."""
    try:
        payload = json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"time-off changes response from {url} is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValueError(
            f"time-off changes response from {url} must be a JSON object, "
            f"got {type(payload).__name__}"
        )
    changes = payload.get("changes")
    if not isinstance(changes, list):
        raise ValueError(
            f"time-off changes response from {url} has no 'changes' array "
            f"(got {type(changes).__name__})"
        )
    return changes


def _error_detail(exc: HTTPError) -> str:
    """HiBob error reasons from an HTTPError body, else a truncated raw body."""
    fp = getattr(exc, "fp", None)
    raw = fp.read() if fp is not None else b""
    if not raw:
        return ""
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = None
    if isinstance(payload, dict):
        messages = [
            str(payload[key])
            for key in ("error", "message", "details")
            if isinstance(payload.get(key), str)
        ]
        if messages:
            return "; ".join(messages)
    return raw.decode("utf-8", errors="replace")[:300]


def _changes_to_rows(
    changes: list[object], spec: StreamSpec, window: ExtractWindow
) -> list[dict[str, Any]]:
    """Project changes onto exactly ``spec.schema``, then re-filter to ``[start, end)``.

    Projection is spec-driven: a declared field absent from every change raises
    before any batch, a declared field absent from some changes emits NULL, and
    undeclared response fields (the nested ``durations`` array, ...) are never
    read. Rows are buffered so ordering and validation finish before the first
    batch is emitted.
    """
    records: list[dict[str, Any]] = []
    for change in changes:
        if not isinstance(change, dict):
            raise ValueError(
                f"stream {spec.name!r}: expected a JSON object change, got {type(change).__name__}"
            )
        records.append(change)
    if not records:
        return []
    for name in spec.schema.names:
        if name == _EVENT_DATE:
            continue  # derived from created_on, which the schema must declare
        api_name = _SOURCE_FIELDS[name]
        if not any(api_name in record for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared field {name!r} missing from the response; "
                "the source schema has drifted (field dropped or renamed?)"
            )
    rows: list[dict[str, Any]] = []
    for record in records:
        row: dict[str, Any] = {}
        for field in spec.schema:
            name = field.name
            if name == _EVENT_DATE:
                continue
            api_name = _SOURCE_FIELDS[name]
            if api_name not in record or record[api_name] is None:
                if name == "created_on":
                    raise ValueError(
                        f"stream {spec.name!r}: a change carries no 'created_on' value; "
                        "cannot enforce the [start, end) window"
                    )
                row[name] = None  # record-level sparsity of a declared nullable field
                continue
            row[name] = _coerce(field, record[api_name], spec.name)
        created_on = row["created_on"]
        # Exact half-open re-check: the API does not document whether since/to
        # are inclusive, so the connector decides the boundaries itself.
        if window.start <= created_on < window.end:
            row[_EVENT_DATE] = created_on.date()
            rows.append(row)
    return rows


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    field_type = field.type
    if pa.types.is_timestamp(field_type):
        if not isinstance(value, str):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be an ISO 8601 string, "
                f"got {type(value).__name__}"
            )
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} has an unparseable "
                f"timestamp {value!r}"
            ) from exc
        # Bob's documented examples carry no offset: naive createdOn is UTC.
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)
    if pa.types.is_date32(field_type):
        if isinstance(value, str):
            try:
                return date.fromisoformat(value)
            except ValueError as exc:
                raise ValueError(
                    f"stream {stream!r}: field {field.name!r} has an unparseable "
                    f"date {value!r}"
                ) from exc
        return value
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


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    """Emit validated, ordered rows in fixed-size batches (rows already sorted)."""
    for index in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[index : index + _BATCH_ROWS], schema=spec.schema)
