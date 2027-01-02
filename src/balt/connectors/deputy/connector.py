"""Deputy source connector: window-bounded workforce streams over the Resource API.

Reads three fixed streams — ``employees``, ``timesheets``, and ``leave`` — from
``POST {base_url}/api/v1/resource/<Object>/QUERY`` (Deputy documents POST as
"always … even if you are only retrieving data out"), authenticated with the
install's permanent API token as ``Authorization: Bearer <token>``. Only QUERY
reads are ever issued: no ``BULK``, ``DELETE``, resource create/update, or
``/supervise/*`` call appears anywhere in this module.

Each QUERY carries a server-side ``search`` pre-filter on ``Created`` widened
by ±1–2 days at date granularity (a superset by construction), but the exact
half-open ``[start, end)`` check on the parsed UTC instant is authoritative;
records with a null ``Created`` are excluded. Pages sort ``{"Id": "asc"}`` and
advance ``start`` by the number of records returned with ``max = 500`` (the
documented hard cap), ending on a short page. The whole window is materialized
before the first batch is yielded — a failed page can never emit partial
results — then rows sort by ``(Created, Id)`` and emit in 10,000-row batches,
so re-extracting an unchanged window is byte-identical.

Schemas are declared in ``schemas.py``, never introspected: undeclared source
fields are dropped, and a declared column absent from every record of a fetched
page raises naming the stream and column before any batch is emitted.
Configuration comes from constructor arguments or ``BALT_DEPUTY_BASE_URL`` /
``BALT_DEPUTY_TOKEN`` (constructor wins); HTTP is standard-library only behind
an injectable ``transport=`` seam, with no in-process retry — 429s surface the
rate-limit headers and the orchestrator's rerun of the same window stays
idempotent.
"""

import json
import logging
import re
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.deputy.schemas import EMPLOYEES_SPEC, LEAVE_SPEC, TIMESHEETS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["DeputyConnector", "DeputySettings", "DeputyStream", "Transport", "TransportResponse"]

_BASE_URL_ENV = "BALT_DEPUTY_BASE_URL"
_TOKEN_ENV = "BALT_DEPUTY_TOKEN"
# Documented hard cap: "The resource API returns 500 records by default and at
# this time this limit cannot be increased."
_PAGE_MAX = 500
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
_WINDOW_FIELD = "created"
_ID_FIELD = "id"


class DeputySettings(BaseSettings):
    """Environment configuration for the Deputy connector, loadable via ``DeputySettings()``.

    Every field description names its ``BALT_DEPUTY_*`` environment variable so
    the class surfaces the exact variable in IDEs; explicit ``DeputyConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_DEPUTY_")

    base_url: str = Field(
        min_length=1,
        description=(
            "Deputy install base URL, e.g. https://acme.au.deputy.com "
            "(environment variable: BALT_DEPUTY_BASE_URL)."
        ),
    )
    token: str = Field(
        min_length=1,
        description=(
            "Deputy permanent API token from <install>/exec/devapp/oauth_clients, "
            "sent as Authorization: Bearer (environment variable: BALT_DEPUTY_TOKEN)."
        ),
    )


_ENV_VARS = {
    "base_url": _BASE_URL_ENV,
    "token": _TOKEN_ENV,
}


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP POST: ``(url, headers, json_body) -> response``.
Transport = Callable[[str, Mapping[str, str], bytes], TransportResponse]

_MISSING = object()


@dataclass(frozen=True, slots=True)
class DeputyStream:
    """Binds a declared stream schema to its Deputy Resource object.

    ``resource`` is the Resource API object name queried at
    ``/api/v1/resource/<resource>/QUERY``; ``field_map`` maps each schema
    column (except the derived ``event_date``) to the Deputy data element it
    is read from inside one record.
    """

    spec: StreamSpec
    resource: str
    field_map: dict[str, str]


_EMPLOYEES_FIELD_MAP: dict[str, str] = {
    "id": "Id",
    "company": "Company",
    "first_name": "FirstName",
    "last_name": "LastName",
    "display_name": "DisplayName",
    "active": "Active",
    "start_date": "StartDate",
    "termination_date": "TerminationDate",
    "role": "Role",
    "user": "User",
    "creator": "Creator",
    "created": "Created",
    "modified": "Modified",
}

_TIMESHEETS_FIELD_MAP: dict[str, str] = {
    "id": "Id",
    "employee": "Employee",
    "date": "Date",
    "start_time": "StartTime",
    "end_time": "EndTime",
    "mealbreak": "Mealbreak",
    "total_time": "TotalTime",
    "cost": "Cost",
    "roster": "Roster",
    "operational_unit": "OperationalUnit",
    "is_in_progress": "IsInProgress",
    "is_leave": "IsLeave",
    "leave_id": "LeaveId",
    "time_approved": "TimeApproved",
    "pay_rule_approved": "PayRuleApproved",
    "discarded": "Discarded",
    "validation_flag": "ValidationFlag",
    "creator": "Creator",
    "created": "Created",
    "modified": "Modified",
}

_LEAVE_FIELD_MAP: dict[str, str] = {
    "id": "Id",
    "employee": "Employee",
    "employee_history": "EmployeeHistory",
    "company": "Company",
    "leave_rule": "LeaveRule",
    "date_start": "DateStart",
    "date_end": "DateEnd",
    "days": "Days",
    "approver_time": "ApproverTime",
    "approver_pay": "ApproverPay",
    "comment": "Comment",
    "status": "Status",
    "approval_comment": "ApprovalComment",
    "total_hours": "TotalHours",
    "external_id": "ExternalID",
    "creator": "Creator",
    "created": "Created",
    "modified": "Modified",
}

_STREAMS: tuple[DeputyStream, ...] = (
    DeputyStream(spec=EMPLOYEES_SPEC, resource="Employee", field_map=_EMPLOYEES_FIELD_MAP),
    DeputyStream(spec=TIMESHEETS_SPEC, resource="Timesheet", field_map=_TIMESHEETS_FIELD_MAP),
    DeputyStream(spec=LEAVE_SPEC, resource="Leave", field_map=_LEAVE_FIELD_MAP),
)
_BY_NAME: dict[str, DeputyStream] = {stream.spec.name: stream for stream in _STREAMS}


class DeputyConnector:
    """Extract window-bounded streams from a Deputy install's Resource API.

    Three fixed streams (``employees``, ``timesheets``, and ``leave``) are
    declared up front from the module-level specs. Configuration comes from
    ``base_url``/``token`` falling back to the ``BALT_DEPUTY_*`` environment
    variables; ``transport`` swaps the stdlib HTTP call for a test double.
    """

    name = "deputy"

    def __init__(
        self,
        base_url: str | None = None,
        token: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._base_url = base_url
        self._token = token
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in _STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        base_url, token = self._config()
        endpoint = (
            base_url.rstrip("/") + f"/api/v1/resource/{definition.resource}/QUERY"
        )
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        return self._extract(definition, endpoint, headers, window)

    def _resolve(self, stream: str) -> DeputyStream:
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
            for name, value in (("base_url", self._base_url), ("token", self._token))
            if value is not None
        }
        try:
            settings = DeputySettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.base_url, settings.token

    def _extract(
        self,
        definition: DeputyStream,
        endpoint: str,
        headers: dict[str, str],
        window: ExtractWindow,
    ) -> Iterator[pa.RecordBatch]:
        spec = definition.spec
        rows: list[dict[str, Any]] = []
        offset = 0
        while True:
            records = self._fetch(endpoint, headers, _query_body(window, offset))
            # The whole page is projected (and may raise) before any of its
            # rows join the buffer, so a failed page emits zero batches.
            rows.extend(_page_rows(definition, records, window))
            if len(records) < _PAGE_MAX:
                break
            offset += len(records)
        # Page order is only Id-ascending; sort on the exact instants (offsets
        # differ per record) so reruns of an unchanged window are identical.
        rows.sort(key=lambda row: (row[_WINDOW_FIELD], row[_ID_FIELD]))
        for start in range(0, len(rows), _BATCH_ROWS):
            yield pa.RecordBatch.from_pylist(
                rows[start : start + _BATCH_ROWS], schema=spec.schema
            )

    def _fetch(
        self,
        endpoint: str,
        headers: dict[str, str],
        body: dict[str, Any],
    ) -> list[dict[str, Any]]:
        data = json.dumps(body).encode("utf-8")
        try:
            response = self._transport(endpoint, dict(headers), data)
        except urllib.error.URLError as exc:
            raise ConnectionError(f"deputy request to {endpoint} failed: {exc}") from exc
        detail = " ".join(response.body.split())[:200]
        if response.status in (401, 403):
            raise PermissionError(
                f"deputy request failed: HTTP {response.status} from {endpoint}: {detail}; "
                f"the permanent token is revoked, wrong for this install, or lacks access "
                f"({_TOKEN_ENV}), or the endpoint is not permitted by the install's plan "
                f"(the Employee QUERY endpoint requires Deputy Premium/Enterprise)"
            )
        if response.status == 429:
            limits = "; ".join(
                f"{name}: {value}"
                for name, value in sorted(response.headers.items())
                if "rate" in name.lower() or "retry" in name.lower()
            )
            context = f"rate-limit headers: {limits}" if limits else detail
            raise RuntimeError(
                f"deputy rate limited: HTTP 429 from {endpoint}; {context} "
                f"(no in-process retry: the orchestrator re-runs the same window)"
            )
        if not 200 <= response.status < 300:
            raise RuntimeError(
                f"deputy request failed: HTTP {response.status} from {endpoint}: {detail}"
            )
        try:
            payload = json.loads(response.body)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"deputy returned malformed JSON from {endpoint} (HTTP {response.status}): {exc}"
            ) from exc
        if not isinstance(payload, list):
            raise ValueError(
                f"deputy response from {endpoint} (HTTP {response.status}) is not the "
                f"expected JSON array"
            )
        return payload


def _query_body(window: ExtractWindow, offset: int) -> dict[str, Any]:
    """The QUERY payload for one page: widened date-granular ``Created`` bounds.

    The server-side pre-filter is widened by one day before the window's start
    date and two days past its end date so, under either date-granular or
    offset-aware interpretation, it is a superset of ``[start, end)`` — the
    exact client-side re-check in ``_page_rows`` is authoritative. Bounds derive
    solely from the window, never the wall clock.
    """
    start_date = window.start.astimezone(UTC).date() - timedelta(days=1)
    end_date = window.end.astimezone(UTC).date() + timedelta(days=2)
    return {
        "search": {
            "s1": {"field": "Created", "data": start_date.isoformat(), "type": "ge"},
            "s2": {"field": "Created", "data": end_date.isoformat(), "type": "lt"},
        },
        "sort": {"Id": "asc"},
        "start": offset,
        "max": _PAGE_MAX,
    }


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_DEPUTY_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] in ("missing", "string_too_short") and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Deputy configuration: {exc}")
    if len(variables) == 1:
        missing_field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {missing_field}=... to the constructor or "
    else:
        override = "pass base_url=/token= to the constructor or "
    return ValueError(f"no Deputy configuration: {override}set {', '.join(variables)}")


def _stdlib_transport(
    url: str, headers: Mapping[str, str], body: bytes
) -> TransportResponse:
    """Default transport: one stdlib POST returning status, body, and headers."""
    request = urllib.request.Request(url, data=body, headers=dict(headers), method="POST")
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


def _page_rows(
    definition: DeputyStream, records: list[dict[str, Any]], window: ExtractWindow
) -> list[dict[str, Any]]:
    """Project one page of records to declared rows with an exact ``[start, end)`` filter."""
    spec = definition.spec
    for record in records:
        if not isinstance(record, dict):
            raise ValueError(
                f"stream {spec.name!r}: expected object records in the Deputy response, "
                f"got {type(record).__name__}"
            )
    for column, key in definition.field_map.items():
        if records and all(key not in record for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} is missing from the "
                f"Deputy response (dropped or renamed?)"
            )
    rows: list[dict[str, Any]] = []
    for record in records:
        row: dict[str, Any] = {}
        for column, key in definition.field_map.items():
            value = record.get(key, _MISSING)
            if value is _MISSING or value is None:
                row[column] = None
            else:
                row[column] = _convert(value, spec, column)
        created = row[_WINDOW_FIELD]
        if created is None or not (window.start <= created < window.end):
            continue
        row["event_date"] = created.date()
        rows.append(row)
    return rows


def _convert(value: Any, spec: StreamSpec, column: str) -> Any:
    """Coerce one non-null source value to its declared Arrow column type."""
    field_type = spec.schema.field(column).type
    if isinstance(field_type, pa.TimestampType):
        return _parse_timestamp(value, spec.name, column)
    if field_type == pa.date32():
        return _parse_date(value, spec.name, column)
    if field_type == pa.bool_():
        if isinstance(value, bool):
            return value
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} expected a boolean, "
            f"got {type(value).__name__}"
        )
    if field_type == pa.int64():
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} expected an integer, "
            f"got {type(value).__name__}"
        )
    if field_type == pa.float64():
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return float(value)
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} expected a number, "
            f"got {type(value).__name__}"
        )
    if isinstance(value, str):
        return value
    raise ValueError(
        f"stream {spec.name!r}: field {column!r} expected a string, "
        f"got {type(value).__name__}"
    )


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime:
    """Parse an ISO-8601 offset value or a Deputy Unix integer to a UTC instant."""
    if isinstance(value, bool):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected a timestamp, "
            f"got {type(value).__name__}"
        )
    if isinstance(value, int):
        return datetime.fromtimestamp(value, tz=UTC)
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


def _parse_date(value: Any, stream: str, column: str) -> date:
    """Parse Deputy's leading ``YYYY-MM-DD`` calendar date (install-local datetimes)."""
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected a date, "
            f"got {type(value).__name__}"
        )
    text = value.strip()
    try:
        return date.fromisoformat(text[:10])
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} has an unparseable date {value!r}"
        ) from exc
