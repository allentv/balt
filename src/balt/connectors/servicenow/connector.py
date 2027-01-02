"""ServiceNow source connector: fixed-schema, window-bounded streams over the Table API.

Each stream reads ``GET https://<instance>/api/now/table/{table}`` with
``sysparm_query`` carrying a server-side encoded-query pre-filter on the
immutable ``sys_created_on`` (``sys_created_on>=<floor>^sys_created_on<<ceil>``
followed by ``^ORDERBYsys_created_on^ORDERBYsys_id``), ``sysparm_fields``
projection onto exactly the declared columns, ``sysparm_display_value=false``,
``sysparm_no_count=true``, and ``sysparm_limit``/``sysparm_offset`` pagination
(1,000-row pages, offset restarted at 0 on every extraction and advanced by
the requested page size, stopping only on an empty page). The pre-filter only
narrows traffic: every record is re-checked against the exact half-open
``[start, end)`` window client-side, and all windowed rows are sorted by
``(sys_created_on, sys_id)`` before fixed-size batches are emitted, so reruns
of an unchanged instance are identical.

Authentication is HTTP basic (``Authorization: Basic``) from constructor
arguments falling back to the ``BALT_SERVICENOW_INSTANCE``,
``BALT_SERVICENOW_USERNAME``, and ``BALT_SERVICENOW_PASSWORD`` environment
variables; missing values raise naming the variable and no credential ever
appears in errors. Only GET requests are issued — the connector never writes.

HTTP uses the standard library behind an injectable ``transport=`` seam (core
stays pyarrow + pydantic-settings); tests substitute a canned transport
instead of touching the network. Failures translate to actionable errors:
connection failures chain into ``ConnectionError``, HTTP errors raise
``ServiceNowAPIError`` naming endpoint and status (401 points at the
credential variables, 403 at roles/REST access policies), malformed bodies
raise before any batch, and the connector never retries in-process — the
orchestrator re-runs the same window, which stays idempotent.
"""

import base64
import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from urllib.error import HTTPError

import pyarrow as pa
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.servicenow.schemas import (
    CHANGE_REQUEST_SPEC,
    INCIDENT_SPEC,
    SYS_USER_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "ServiceNowAPIError",
    "ServiceNowConnector",
    "ServiceNowSettings",
    "Transport",
]

_INSTANCE_ENV = "BALT_SERVICENOW_INSTANCE"
_USERNAME_ENV = "BALT_SERVICENOW_USERNAME"
_PASSWORD_ENV = "BALT_SERVICENOW_PASSWORD"
_ENV_VARS = (_INSTANCE_ENV, _USERNAME_ENV, _PASSWORD_ENV)
_PAGE_SIZE = 1_000
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"
#: ServiceNow date/time database format: UTC, no offset (a trailing ``Z``
#: makes the Table API return zero rows).
_TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"

#: One synchronous HTTP call: ``(method, url, headers, body) -> response body``.
#: Non-2xx responses raise ``urllib.error.HTTPError``; connection-level
#: failures raise ``urllib.error.URLError`` — the connector translates both.
Transport = Callable[[str, str, Mapping[str, str], bytes | None], bytes]

#: The fixed stream set: stream name equals the ServiceNow table name.
_STREAMS: tuple[StreamSpec, ...] = (INCIDENT_SPEC, CHANGE_REQUEST_SPEC, SYS_USER_SPEC)


class ServiceNowSettings(BaseSettings):
    """ServiceNow configuration loaded from the ``BALT_SERVICENOW_*`` environment.

    ``ServiceNowSettings()`` reads the environment with no other arguments;
    the connector composes explicit constructor arguments on top (init values
    win over the environment). Every field description names its exact
    environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_SERVICENOW_")

    instance: str | None = Field(
        default=None,
        description=(
            "ServiceNow instance host (e.g. acme.service-now.com) targeted as "
            f"https://<instance>/api/now/table/{{table}}; environment variable {_INSTANCE_ENV}."
        ),
    )
    username: str | None = Field(
        default=None,
        description=(
            "ServiceNow username for HTTP basic authentication; "
            f"environment variable {_USERNAME_ENV}."
        ),
    )
    password: str | None = Field(
        default=None,
        description=(
            "ServiceNow password for HTTP basic authentication; "
            f"environment variable {_PASSWORD_ENV}."
        ),
    )


class ServiceNowAPIError(Exception):
    """A non-2xx ServiceNow response; carries status, endpoint, and body detail."""


class ServiceNowConnector:
    """Extract window-bounded streams from the ServiceNow Table API.

    Streams are declared, never introspected: ``streams()`` returns exactly
    the fixed ``incident``, ``change_request``, and ``sys_user`` specs.
    Configuration resolves constructor-first (``instance``, ``username``,
    ``password``) with a fallback to the ``BALT_SERVICENOW_*`` environment
    variables when ``extract()`` is called; ``transport=`` swaps the default
    stdlib HTTP implementation for a canned-response fake in tests.
    """

    name = "servicenow"

    def __init__(
        self,
        instance: str | None = None,
        username: str | None = None,
        password: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._instance = instance
        self._username = username
        self._password = password
        self._transport = transport if transport is not None else _stdlib_transport
        self._by_name = {spec.name: spec for spec in _STREAMS}

    def streams(self) -> tuple[StreamSpec, ...]:
        return _STREAMS

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        instance, username, password = self._config()
        credentials = base64.b64encode(f"{username}:{password}".encode()).decode()
        headers = {
            "Accept": "application/json",
            "Authorization": f"Basic {credentials}",
        }
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        rows = self._fetch_window(spec, instance, headers, start, end)
        rows.sort(key=lambda row: (row["sys_created_on"], row["sys_id"] or ""))
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> tuple[str, str, str]:
        """Resolve instance/username/password; constructor wins, env names the gap."""
        settings = ServiceNowSettings()
        instance = self._instance or settings.instance
        if not instance:
            raise ValueError(
                f"no ServiceNow instance host: pass instance=... to the constructor "
                f"or set {_INSTANCE_ENV}"
            )
        username = self._username or settings.username
        if not username:
            raise ValueError(
                f"no ServiceNow username: pass username=... to the constructor "
                f"or set {_USERNAME_ENV}"
            )
        password = self._password or settings.password
        if not password:
            raise ValueError(
                f"no ServiceNow password: pass password=... to the constructor "
                f"or set {_PASSWORD_ENV}"
            )
        return _normalize_instance(instance), username, password

    def _fetch_window(
        self,
        spec: StreamSpec,
        instance: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Offset-page one window; stop only on an empty page (Decision 6)."""
        rows: list[dict[str, Any]] = []
        offset = 0
        while True:
            url = _page_url(instance, spec, start, end, offset)
            raw = _send(self._transport, url, headers)
            records = _decode_page(raw, url)
            if not records:
                return rows  # empty page terminates, even after a short page
            _require_declared_columns(spec, records, url)
            for record in records:
                row = _project(spec, record, url)
                created = row["sys_created_on"]
                if created is None:
                    continue  # null window time excludes the record (SQL NULL)
                if not (start <= created < end):
                    continue  # exact half-open re-check; the pre-filter only narrows traffic
                rows.append(row)
            offset += _PAGE_SIZE  # the server consumed that many pre-ACL rows


def _normalize_instance(instance: str) -> str:
    """Bare host: strip a scheme prefix and trailing slashes; always https://."""
    host = instance.strip()
    lowered = host.lower()
    if lowered.startswith("https://"):
        host = host[len("https://") :]
    elif lowered.startswith("http://"):
        host = host[len("http://") :]
    return host.rstrip("/")


def _page_url(
    instance: str, spec: StreamSpec, start: datetime, end: datetime, offset: int
) -> str:
    """Build the Table API URL: encoded-query pre-filter, projection, paging."""
    floor = start.replace(microsecond=0)
    ceil = end.replace(microsecond=0)
    if end.microsecond:
        ceil += timedelta(seconds=1)  # ceil, so the pre-filter only over-selects
    query = (
        f"sys_created_on>={floor.strftime(_TIMESTAMP_FORMAT)}"
        f"^sys_created_on<{ceil.strftime(_TIMESTAMP_FORMAT)}"
        "^ORDERBYsys_created_on^ORDERBYsys_id"
    )
    # event_date is derived locally; the API only knows the declared source fields.
    fields = ",".join(name for name in spec.schema.names if name != _EVENT_DATE)
    params = {
        "sysparm_query": query,
        "sysparm_fields": fields,
        "sysparm_display_value": "false",
        "sysparm_no_count": "true",
        "sysparm_limit": str(_PAGE_SIZE),
        "sysparm_offset": str(offset),
    }
    return f"https://{instance}/api/now/table/{spec.name}?{urllib.parse.urlencode(params)}"


def _send(transport: Transport, url: str, headers: Mapping[str, str]) -> bytes:
    """One read-only GET with ServiceNow-aware error translation; never retries."""
    try:
        return transport("GET", url, headers, None)
    except HTTPError as exc:
        raise _api_error(exc, url) from exc
    except urllib.error.URLError as exc:
        raise ConnectionError(f"ServiceNow request to {url} could not be reached: {exc.reason}") from exc


def _api_error(exc: HTTPError, url: str) -> ServiceNowAPIError:
    detail = _error_detail(exc)
    message = f"ServiceNow request to {url} failed with HTTP {exc.code} {exc.reason}"
    if detail:
        message = f"{message}: {detail}"
    if exc.code == 401:
        return ServiceNowAPIError(
            f"{message}; check {_USERNAME_ENV} and {_PASSWORD_ENV} "
            "(wrong or rotated password, or the user lacks a read role)"
        )
    if exc.code == 403:
        return ServiceNowAPIError(
            f"{message}; the user lacks read roles for this table or a REST "
            "access policy blocks the request"
        )
    return ServiceNowAPIError(message)


def _error_detail(exc: HTTPError) -> str:
    """The HTTP error response body, truncated; empty when the body is drained."""
    fp = getattr(exc, "fp", None)
    raw = fp.read() if fp is not None else b""
    return raw.decode("utf-8", errors="replace")[:300]


def _decode_page(raw: bytes, url: str) -> list[dict[str, Any]]:
    """Decode one page: a JSON object whose ``result`` member is an array."""
    try:
        payload = json.loads(raw)
    except ValueError as exc:
        raise ValueError(
            f"ServiceNow table response from {url} is not valid JSON: {exc}"
        ) from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("result"), list):
        got = type(payload).__name__
        raise ValueError(
            f"ServiceNow table response from {url} must be a JSON object with an "
            f"array 'result' member (got {got})"
        )
    records: list[dict[str, Any]] = []
    for item in payload["result"]:
        if not isinstance(item, dict):
            raise ValueError(
                f"ServiceNow table response from {url} contains a non-object record "
                f"entry ({type(item).__name__})"
            )
        records.append(cast(dict[str, Any], item))
    return records


def _require_declared_columns(
    spec: StreamSpec, records: list[dict[str, Any]], url: str
) -> None:
    """Raise before any batch if a declared column is absent from an entire page."""
    for column in spec.schema.names:
        if column == _EVENT_DATE:
            continue  # derived locally, never returned by the API
        if not any(column in record for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared column {column!r} missing from "
                f"ServiceNow response for {url}; the source schema has drifted "
                "(field dropped, renamed, or hidden by an ACL?)"
            )


def _project(spec: StreamSpec, record: Mapping[str, Any], url: str) -> dict[str, Any]:
    """Project one record onto exactly ``spec.schema`` (undeclared fields dropped)."""
    row: dict[str, Any] = {}
    created: datetime | None = None
    for field in spec.schema:
        name = field.name
        if name == _EVENT_DATE:
            continue
        value = _coerce(spec, field, record.get(name), url)
        row[name] = value
        if name == "sys_created_on":
            created = cast(datetime | None, value)
    row[_EVENT_DATE] = created.date() if created is not None else None
    return row


def _coerce(spec: StreamSpec, field: pa.Field, value: Any, url: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming stream/column."""
    if isinstance(field.type, pa.TimestampType):
        return _parse_timestamp(spec, field.name, value)
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        # ServiceNow serializes booleans variably; normalize to its string form.
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, Mapping):
        # Reference field: {"link": ..., "value": <sys_id>} when non-empty.
        reference = value.get("value")
        return None if reference is None else str(reference)
    raise ValueError(
        f"stream {spec.name!r}: column {field.name!r} has an unsupported value of "
        f"type {type(value).__name__} in response for {url}"
    )


def _parse_timestamp(spec: StreamSpec, column: str, value: Any) -> datetime | None:
    """Parse the UTC ``yyyy-MM-dd HH:mm:ss`` database format; empty/null -> NULL."""
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise ValueError(
            f"stream {spec.name!r}: timestamp column {column!r} must be a "
            f"date/time string, got {type(value).__name__}"
        )
    try:
        parsed = datetime.strptime(value, _TIMESTAMP_FORMAT)
    except ValueError as exc:
        raise ValueError(
            f"stream {spec.name!r}: timestamp column {column!r} is not a ServiceNow "
            f"date/time value: {value!r}"
        ) from exc
    return parsed.replace(tzinfo=UTC)


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _stdlib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None
) -> bytes:
    """Default transport: one stdlib GET via ``urllib`` (HTTPError/URLError propagate)."""
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    with urllib.request.urlopen(request) as response:  # noqa: S310 - URL from connector config
        return response.read()
