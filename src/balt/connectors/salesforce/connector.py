"""Salesforce source connector: window-bounded sObject records over the REST query API.

Extracts records from ``GET {instance_url}/services/data/v68.0/query`` (API
v68.0, the current release) with a SOQL statement that binds the configured
date field (``LastModifiedDate`` by default, ``CreatedDate`` when selected) to
the ``ExtractWindow`` bounds as second-precision ``YYYY-MM-DDThh:mm:ssZ``
dateTime literals — SOQL literals carry no fractional seconds, so ``start`` is
floored and ``end`` ceiled to whole seconds, which only ever widens the
server-side window — ordered by ``<date_field> ASC, Id ASC``. Every record's
parsed timestamp is re-checked client-side against the exact half-open
``[start, end)`` interval while rows are built, and query-locator pagination
follows ``nextRecordsUrl`` until the response reports ``done: true``.

Authentication sends ``Authorization: Bearer <access_token>`` against the
org's instance URL. The URL and token come from the constructor's
``instance_url``/``access_token`` arguments or the
``BALT_SALESFORCE_INSTANCE_URL``/``BALT_SALESFORCE_ACCESS_TOKEN`` environment
variables, loaded through the ``SalesforceSettings`` ``BaseSettings`` class;
OAuth token acquisition (session refresh, JWT bearer flow) happens outside the
connector and tokens are never hardcoded.

HTTP uses the standard library (``urllib.request``) behind an injectable
``transport=`` constructor seam, so core stays pyarrow-only and tests never
touch the network. Projection follows the ``stream-schema-projection``
capability: the SELECT list is built from the declared columns, undeclared
response fields (custom fields, ``attributes``) are dropped, and a declared
field missing from a successful response raises before any batch is emitted.
"""

import json
import logging
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.salesforce.schemas import records_stream_spec
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "SalesforceApiError",
    "SalesforceConnector",
    "SalesforceSettings",
    "SalesforceStream",
    "Transport",
]

_INSTANCE_URL_ENV = "BALT_SALESFORCE_INSTANCE_URL"
_TOKEN_ENV = "BALT_SALESFORCE_ACCESS_TOKEN"
_QUERY_PATH = "/services/data/v68.0/query"
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"
_DATE_FIELDS = ("LastModifiedDate", "CreatedDate")
# Declared column -> SOQL field name; the SELECT list is built from the schema.
_SOQL_FIELDS = {
    "id": "Id",
    "created_date": "CreatedDate",
    "last_modified_date": "LastModifiedDate",
}
_DATE_FIELD_COLUMNS = {"LastModifiedDate": "last_modified_date", "CreatedDate": "created_date"}
# Safe sObject identifier (design decision 4): a bare or namespaced API name.
_OBJECT_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_]*(?:\.[A-Za-z][A-Za-z0-9_]*)?")


class SalesforceSettings(BaseSettings):
    """Environment configuration for the Salesforce connector, loaded from ``BALT_SALESFORCE_*``.

    ``SalesforceSettings()`` reads the environment directly with no other
    arguments; each field's description names its exact variable so IDEs
    surface the setting where operators configure integrations.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_SALESFORCE_")

    instance_url: str = Field(
        min_length=1,
        description=(
            "Salesforce org instance URL the query endpoint is called on "
            f"(environment variable: {_INSTANCE_URL_ENV})."
        ),
    )
    access_token: str = Field(
        min_length=1,
        description=(
            "Salesforce session token sent as 'Authorization: Bearer <token>' on every "
            f"request (environment variable: {_TOKEN_ENV})."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "instance_url": ("instance URL", "instance_url", _INSTANCE_URL_ENV),
    "access_token": ("access token", "access_token", _TOKEN_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no Salesforce {label}: pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


Transport = Callable[[str, Mapping[str, str]], tuple[int, bytes]]
"""Performs one GET ``url`` with ``headers`` and returns ``(status, body)``."""


class SalesforceApiError(Exception):
    """A Salesforce error body (``errorCode`` + ``message``) from a failed query."""


@dataclass(frozen=True, slots=True)
class SalesforceStream:
    """Binds a declared stream schema to one sObject API name."""

    spec: StreamSpec
    object_name: str


class SalesforceConnector:
    """Extract window-bounded record streams from the Salesforce REST query API.

    Each stream is one entry of ``objects={"<stream-name>": "<sObject API name>"}``;
    stream names double as dataset names, so callers choose readable ones.
    Instance URL and access token come from the constructor, falling back to
    ``BALT_SALESFORCE_INSTANCE_URL``/``BALT_SALESFORCE_ACCESS_TOKEN``, and the
    window is bound to ``date_field`` (``LastModifiedDate`` by default).
    """

    name = "salesforce"

    def __init__(
        self,
        objects: Mapping[str, str],
        *,
        instance_url: str | None = None,
        access_token: str | None = None,
        date_field: str = "LastModifiedDate",
        transport: Transport | None = None,
    ) -> None:
        if date_field not in _DATE_FIELDS:
            raise ValueError(
                f"invalid Salesforce date field {date_field!r}: expected 'CreatedDate' "
                "or 'LastModifiedDate'"
            )
        self._instance_url = instance_url
        self._access_token = access_token
        self._date_field = date_field
        self._transport = transport
        self._bindings = {
            stream_name: SalesforceStream(
                spec=records_stream_spec(stream_name),
                object_name=_object_api_name(sobject),
            )
            for stream_name, sobject in objects.items()
        }

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in self._bindings.values())

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        instance_url, token = self._config()
        transport = _urllib_transport if self._transport is None else self._transport
        headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
        # Fetch every page, then project and filter — errors on any page or on
        # the payload shape raise before a single batch is constructed.
        records = _fetch_records(
            transport, instance_url, headers, definition, self._date_field, window
        )
        rows = _project(records, definition, window, self._date_field)
        return iter(_batches(rows, definition.spec.schema))

    def _resolve(self, stream: str) -> SalesforceStream:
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
        if self._instance_url is not None:
            overrides["instance_url"] = self._instance_url
        if self._access_token is not None:
            overrides["access_token"] = self._access_token
        try:
            settings = SalesforceSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.instance_url.rstrip("/"), settings.access_token


def _object_api_name(name: str) -> str:
    """Validate an sObject API name before it is interpolated into SOQL."""
    if _OBJECT_NAME.fullmatch(name) is None:
        raise ValueError(
            f"invalid Salesforce object name {name!r}: expected a SOQL identifier "
            "like 'Account' or 'ns__Order__c'"
        )
    return name


def _urllib_transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
    """Default transport: stdlib urllib GET; HTTP error statuses come back as data."""
    request = urllib.request.Request(url, headers=dict(headers), method="GET")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def _fetch_records(
    transport: Transport,
    instance_url: str,
    headers: Mapping[str, str],
    definition: SalesforceStream,
    date_field: str,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Fetch every query-locator page for the window, in ``ORDER BY`` order."""
    soql = _soql(definition, date_field, window)
    url = f"{instance_url}{_QUERY_PATH}?{urllib.parse.urlencode({'q': soql})}"
    records: list[dict[str, Any]] = []
    while True:
        body = _get(transport, url, headers)
        payload = _payload(body, url)
        page = payload.get("records")
        if not isinstance(page, list) or not all(isinstance(record, dict) for record in page):
            raise ValueError(
                f"salesforce query response from {url} must carry a 'records' list of objects"
            )
        records.extend(page)
        if payload.get("done") is True:
            return records
        locator = payload.get("nextRecordsUrl")
        if not isinstance(locator, str) or not locator:
            raise ValueError(
                f"salesforce query response from {url} is not done and carries no "
                "'nextRecordsUrl' query locator"
            )
        if locator.startswith(("http://", "https://")):
            url = locator
        else:
            url = f"{instance_url}{locator}"


def _soql(definition: SalesforceStream, date_field: str, window: ExtractWindow) -> str:
    """SOQL over the declared columns: window-bound, deterministically ordered."""
    spec = definition.spec
    fields = ", ".join(_SOQL_FIELDS[name] for name in spec.schema.names if name != _EVENT_DATE)
    return (
        f"SELECT {fields} FROM {definition.object_name} "
        f"WHERE {date_field} >= {_literal(window.start, round_up=False)} "
        f"AND {date_field} < {_literal(window.end, round_up=True)} "
        f"ORDER BY {date_field} ASC, Id ASC"
    )


def _literal(moment: datetime, *, round_up: bool) -> str:
    """Format a window bound as a second-precision SOQL ``dateTime`` literal.

    Flooring ``start`` and ceiling ``end`` only ever widen the server-side
    window; the exact half-open ``[start, end)`` re-check in ``_project``
    restores the requested bounds regardless of literal precision.
    """
    utc = moment.astimezone(UTC)
    second = utc.replace(microsecond=0)
    if round_up and utc.microsecond:
        second += timedelta(seconds=1)
    return second.strftime("%Y-%m-%dT%H:%M:%SZ")


def _get(transport: Transport, url: str, headers: Mapping[str, str]) -> bytes:
    """One transport call; non-2xx responses become actionable errors."""
    try:
        status, body = transport(url, headers)
    except urllib.error.URLError as exc:
        raise ConnectionError(f"salesforce query {url} could not be reached: {exc.reason}") from exc
    if 200 <= status < 300:
        return body
    raise _api_error(status, body, url)


def _api_error(status: int, body: bytes, url: str) -> Exception:
    """Translate a failed response: Salesforce reports errors as a JSON array of codes."""
    try:
        payload = json.loads(body)
    except ValueError:
        payload = None
    entries: list[Any] = []
    if isinstance(payload, list):
        entries = payload
    elif isinstance(payload, dict):
        entries = [payload]
    for entry in entries:
        if isinstance(entry, dict) and isinstance(entry.get("errorCode"), str):
            code = entry["errorCode"]
            reason = entry.get("message", "")
            return SalesforceApiError(
                f"salesforce query {url} failed with HTTP {status}: {code}: {reason}"
            )
    message = f"salesforce query {url} failed with HTTP {status}"
    detail = body.decode("utf-8", errors="replace").strip()
    if detail:
        message = f"{message}: {detail[:300]}"
    return RuntimeError(message)


def _payload(body: bytes, url: str) -> dict[str, Any]:
    try:
        parsed = json.loads(body)
    except ValueError as exc:
        raise ValueError(f"salesforce query response from {url} is not valid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(
            f"salesforce query response from {url} must be a JSON object, "
            f"got {type(parsed).__name__}"
        )
    return parsed


def _project(
    records: list[dict[str, Any]],
    definition: SalesforceStream,
    window: ExtractWindow,
    date_field: str,
) -> list[dict[str, Any]]:
    """Project declared columns, filter to ``[start, end)``, keep server order."""
    spec = definition.spec
    event_column = _DATE_FIELD_COLUMNS[date_field]
    rows: list[dict[str, Any]] = []
    for record in records:
        row: dict[str, Any] = {}
        for field in spec.schema:
            if field.name == _EVENT_DATE:
                continue  # derived below from the configured date field
            source = _SOQL_FIELDS[field.name]
            if source not in record:
                raise ValueError(
                    f"stream {spec.name!r}: declared field {field.name!r} missing from the "
                    "response; the source schema has drifted (field dropped or renamed?)"
                )
            value = record[source]
            if pa.types.is_timestamp(field.type):
                row[field.name] = _timestamp(field.name, value, spec.name)
            else:
                row[field.name] = value  # 'id' is carried verbatim
        event = row[event_column]
        if event < window.start or event >= window.end:
            continue  # half-open [start, end): keep == start, drop == end
        row[_EVENT_DATE] = event.date()
        rows.append(row)
    return rows


def _timestamp(column: str, value: Any, stream: str) -> datetime:
    """Parse one Salesforce ``dateTime`` string to a microsecond-precision UTC datetime."""
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} must be a dateTime string, got {value!r}"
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


def _batches(rows: list[dict[str, Any]], schema: pa.Schema) -> list[pa.RecordBatch]:
    return [
        pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=schema)
        for offset in range(0, len(rows), _BATCH_ROWS)
    ]
