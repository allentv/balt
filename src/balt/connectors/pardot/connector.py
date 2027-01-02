"""Pardot (Account Engagement) source connector: window-bounded v5 object records.

Extracts records from ``GET https://pi.pardot.com/api/v5/objects/<collection>``
(the Account Engagement API v5 sObject-style query endpoint) with the required
``fields`` allow-list built from the declared columns, a server-side window
filter on the configured date field (``updatedAt`` by default, ``createdAt``
when selected) bound as ``<date_field>AfterOrEqualTo=<floor(start)>`` and
``<date_field>Before=<ceil(end)>`` second-precision ``YYYY-MM-DDTHH:MM:SS+00:00``
offset literals (the ``+`` is URL-encoded), ``orderBy=<date_field> ASC``, and
``limit=1000``. Every record's parsed timestamp is re-checked client-side
against the exact half-open ``[start, end)`` interval while rows are built, and
page-token pagination follows ``nextPageToken`` — each follow-up request
carrying only the token and the declared field list, since the API rejects any
other parameter alongside a token — until no token returns. A full-size page
that comes back tokenless means the documented 100,000-record sequence cap was
hit, which raises an actionable error instead of emitting a truncated window.

Authentication sends ``Authorization: Bearer <access_token>`` plus the
``Pardot-Business-Unit-Id`` header. The token and business unit id come from
the constructor's ``access_token``/``business_unit_id`` arguments or the
``BALT_PARDOT_ACCESS_TOKEN``/``BALT_PARDOT_BUSINESS_UNIT_ID`` environment
variables, loaded through the ``PardotSettings`` ``BaseSettings`` class; the
Salesforce OAuth flow that mints the bearer token (``pardot_api`` scope)
happens outside the connector and tokens are never hardcoded.

HTTP uses the standard library (``urllib.request``) behind an injectable
``transport=`` constructor seam, so core stays pyarrow-only and tests never
touch the network. Projection follows the declared schema: ``fields`` is built
from the declared columns, undeclared response fields are dropped, and a
declared field missing from a successful response raises before any batch is
emitted.
"""

import json
import logging
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.pardot.schemas import records_stream_spec
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "PardotApiError",
    "PardotConnector",
    "PardotSettings",
    "PardotStream",
    "Transport",
    "TransportResponse",
]

_BASE_URL = "https://pi.pardot.com"
_QUERY_PATH = "/api/v5/objects"
_TOKEN_ENV = "BALT_PARDOT_ACCESS_TOKEN"
_BUSINESS_UNIT_ENV = "BALT_PARDOT_BUSINESS_UNIT_ID"
_BATCH_ROWS = 10_000
_PAGE_LIMIT = 1000  # the documented maximum page size of the v5 query endpoint
_EVENT_DATE = "event_date"
_DATE_FIELDS = ("updatedAt", "createdAt")
# Declared column -> v5 field name; the ``fields`` allow-list is built from the schema.
_V5_FIELDS = {"id": "id", "created_at": "createdAt", "updated_at": "updatedAt"}
_DATE_FIELD_COLUMNS = {"updatedAt": "updated_at", "createdAt": "created_at"}
# Safe object collection identifier (design decision 6): interpolated into the path.
_COLLECTION_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_]*")


class PardotSettings(BaseSettings):
    """Environment configuration for the Pardot connector, loaded from ``BALT_PARDOT_*``.

    ``PardotSettings()`` reads the environment directly with no other
    arguments; each field's description names its exact variable so IDEs
    surface the setting where operators configure integrations.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_PARDOT_")

    access_token: str = Field(
        min_length=1,
        description=(
            "Salesforce OAuth access token (pardot_api scope) sent as "
            f"'Authorization: Bearer <token>' on every request (environment variable: {_TOKEN_ENV})."
        ),
    )
    business_unit_id: str = Field(
        min_length=1,
        description=(
            "Pardot business unit sent as the 'Pardot-Business-Unit-Id' header on every "
            f"request (environment variable: {_BUSINESS_UNIT_ENV})."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "access_token": ("access token", "access_token", _TOKEN_ENV),
    "business_unit_id": ("business unit id", "business_unit_id", _BUSINESS_UNIT_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("setting", "settings", str(loc[-1]))
        )
        problems.append(
            f"no Pardot {label}: pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


class PardotApiError(Exception):
    """A failed v5 API response or an exhausted record sequence."""


@dataclass(frozen=True, slots=True)
class PardotStream:
    """Binds a declared stream schema to one v5 object collection."""

    spec: StreamSpec
    collection: str


class PardotConnector:
    """Extract window-bounded record streams from the Pardot v5 query API.

    Each stream is one entry of ``objects={"<stream-name>": "<v5 object
    collection>"}``; stream names double as dataset names, so callers choose
    readable ones. Access token and business unit id come from the constructor,
    falling back to ``BALT_PARDOT_ACCESS_TOKEN``/``BALT_PARDOT_BUSINESS_UNIT_ID``,
    and the window is bound to ``date_field`` (``updatedAt`` by default).
    """

    name = "pardot"

    def __init__(
        self,
        objects: Mapping[str, str],
        *,
        access_token: str | None = None,
        business_unit_id: str | None = None,
        date_field: str = "updatedAt",
        transport: Transport | None = None,
    ) -> None:
        if date_field not in _DATE_FIELDS:
            raise ValueError(
                f"invalid Pardot date field {date_field!r}: expected 'updatedAt' "
                "or 'createdAt'"
            )
        self._access_token = access_token
        self._business_unit_id = business_unit_id
        self._date_field = date_field
        self._transport = transport
        self._bindings = {
            stream_name: PardotStream(
                spec=records_stream_spec(stream_name),
                collection=_collection_name(collection),
            )
            for stream_name, collection in objects.items()
        }

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in self._bindings.values())

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        access_token, business_unit_id = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        headers = {
            "Accept": "application/json",
            "Authorization": f"Bearer {access_token}",
            "Pardot-Business-Unit-Id": business_unit_id,
        }
        # Fetch every page, then project and filter — errors on any page or on
        # the payload shape raise before a single batch is constructed.
        records = _fetch_records(
            transport, headers, definition, self._date_field, window
        )
        rows = _project(records, definition, window, self._date_field)
        return iter(_batches(rows, definition.spec.schema, self._date_field))

    def _resolve(self, stream: str) -> PardotStream:
        try:
            return self._bindings[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._bindings)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; None falls through to the environment.
        overrides: dict[str, str] = {}
        if self._access_token is not None:
            overrides["access_token"] = self._access_token
        if self._business_unit_id is not None:
            overrides["business_unit_id"] = self._business_unit_id
        try:
            settings = PardotSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.access_token, settings.business_unit_id


def _collection_name(name: str) -> str:
    """Validate an object collection name before it is interpolated into the path."""
    if _COLLECTION_NAME.fullmatch(name) is None:
        raise ValueError(
            f"invalid Pardot object collection {name!r}: expected an identifier "
            "like 'prospects' or 'opportunities'"
        )
    return name


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: stdlib urllib GET; HTTP error statuses come back as data."""
    request = urllib.request.Request(url, headers=dict(headers), method="GET")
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


def _fields_param(spec: StreamSpec) -> str:
    """The required ``fields`` allow-list, built from the declared columns."""
    return ",".join(
        _V5_FIELDS[column] for column in spec.schema.names if column != _EVENT_DATE
    )


def _first_url(collection: str, fields: str, date_field: str, window: ExtractWindow) -> str:
    """The window-bound query: filter, single-field sort, and page limit."""
    params = [
        ("fields", fields),
        (f"{date_field}AfterOrEqualTo", _literal(window.start, round_up=False)),
        (f"{date_field}Before", _literal(window.end, round_up=True)),
        ("orderBy", f"{date_field} ASC"),
        ("limit", str(_PAGE_LIMIT)),
    ]
    return f"{_BASE_URL}{_QUERY_PATH}/{collection}?{urllib.parse.urlencode(params)}"


def _token_url(collection: str, fields: str, token: str) -> str:
    """A token follow-up: the API rejects any parameter beside token and fields."""
    params = [("fields", fields), ("nextPageToken", token)]
    return f"{_BASE_URL}{_QUERY_PATH}/{collection}?{urllib.parse.urlencode(params)}"


def _literal(moment: datetime, *, round_up: bool) -> str:
    """Format a window bound as a second-precision offset ``DateTime`` literal.

    Flooring ``start`` and ceiling ``end`` only ever widen the server-side
    window; the exact half-open ``[start, end)`` re-check in ``_project``
    restores the requested bounds regardless of literal precision.
    """
    utc = moment.astimezone(UTC)
    second = utc.replace(microsecond=0)
    if round_up and utc.microsecond:
        second += timedelta(seconds=1)
    return second.strftime("%Y-%m-%dT%H:%M:%S+00:00")


def _get(transport: Transport, url: str, headers: Mapping[str, str]) -> dict[str, Any]:
    """One transport call; non-2xx responses become actionable errors."""
    try:
        response = transport(url, dict(headers))
    except urllib.error.URLError as exc:
        raise ConnectionError(f"pardot request {url} could not be reached: {exc.reason}") from exc
    if not 200 <= response.status < 300:
        raise PardotApiError(
            f"pardot request {url} failed with HTTP {response.status}: "
            f"{_error_context(response.body)}"
        )
    return _payload(response.body, url)


def _payload(body: str, url: str) -> dict[str, Any]:
    try:
        parsed = json.loads(body)
    except ValueError as exc:
        raise ValueError(f"pardot response from {url} is not valid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(
            f"pardot response from {url} must be a JSON object, "
            f"got {type(parsed).__name__}"
        )
    return parsed


def _error_context(body: str) -> str:
    """Extract the error context a failed response reports, if any."""
    try:
        payload = json.loads(body)
    except ValueError:
        payload = None
    candidates: list[Any] = []
    if isinstance(payload, dict):
        for key in ("errors", "error", "message", "errorCode"):
            value = payload.get(key)
            if isinstance(value, list):
                candidates.extend(value)
            elif value is not None:
                candidates.append(value)
    texts: list[str] = []
    for candidate in candidates:
        if isinstance(candidate, str):
            texts.append(candidate)
        elif isinstance(candidate, dict):
            for key in ("message", "errorCode", "error", "detail"):
                value = candidate.get(key)
                if isinstance(value, str):
                    texts.append(value)
    if texts:
        return "; ".join(texts)
    detail = body.strip()
    return detail[:300] if detail else "no error detail reported"


def _fetch_records(
    transport: Transport,
    headers: Mapping[str, str],
    definition: PardotStream,
    date_field: str,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Fetch every token page for the window, in query order."""
    fields = _fields_param(definition.spec)
    url = _first_url(definition.collection, fields, date_field, window)
    records: list[dict[str, Any]] = []
    while True:
        payload = _get(transport, url, headers)
        page = payload.get("values")
        if not isinstance(page, list) or not all(isinstance(record, dict) for record in page):
            raise ValueError(
                f"pardot response from {url} must carry a 'values' list of objects"
            )
        records.extend(page)
        token = payload.get("nextPageToken")
        if isinstance(token, str) and token:
            url = _token_url(definition.collection, fields, token)
            continue
        if len(page) == _PAGE_LIMIT:
            raise PardotApiError(
                f"pardot object collection {definition.collection!r} returned a full "
                f"{_PAGE_LIMIT}-record page with no nextPageToken: the API's "
                "100,000-record sequence cap was reached; narrow the window or use "
                "the asynchronous Export API instead of the query endpoint"
            )
        return records


def _project(
    records: list[dict[str, Any]],
    definition: PardotStream,
    window: ExtractWindow,
    date_field: str,
) -> list[dict[str, Any]]:
    """Project declared columns, filter to ``[start, end)``, derive ``event_date``."""
    spec = definition.spec
    event_column = _DATE_FIELD_COLUMNS[date_field]
    rows: list[dict[str, Any]] = []
    for record in records:
        row: dict[str, Any] = {}
        for column in spec.schema:
            if column.name == _EVENT_DATE:
                continue  # derived below from the configured date field
            source = _V5_FIELDS[column.name]
            if source not in record:
                raise ValueError(
                    f"stream {spec.name!r}: declared field {column.name!r} missing from the "
                    "response; the source schema has drifted (field dropped or renamed?)"
                )
            value = record[source]
            if pa.types.is_timestamp(column.type):
                row[column.name] = _timestamp(column.name, value, spec.name)
            else:
                row[column.name] = _record_id(value, spec.name)
        event = row[event_column]
        if event < window.start or event >= window.end:
            continue  # half-open [start, end): keep == start, drop == end
        row[_EVENT_DATE] = event.date()
        rows.append(row)
    return rows


def _timestamp(column: str, value: Any, stream: str) -> datetime:
    """Parse one v5 offset ``DateTime`` string to a microsecond-precision UTC datetime."""
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} must be a DateTime string, got {value!r}"
        )
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} has an unparseable timestamp {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _record_id(value: Any, stream: str) -> int:
    """Parse a v5 object record id to its integer form."""
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str) and value.isdigit():
        return int(value)
    raise ValueError(f"stream {stream!r}: field 'id' must be a record id, got {value!r}")


def _batches(rows: list[dict[str, Any]], schema: pa.Schema, date_field: str) -> list[pa.RecordBatch]:
    """Sort to a deterministic total order and emit fixed-size batches."""
    if not rows:
        return []
    event_column = _DATE_FIELD_COLUMNS[date_field]
    table = pa.Table.from_pylist(rows, schema=schema)
    # orderBy accepts a single field, so the id tie-break is restored here.
    table = table.sort_by([(event_column, "ascending"), ("id", "ascending")])
    return table.to_batches(max_chunksize=_BATCH_ROWS)
