"""Zendesk source connector: window-bounded ticket and user streams over the incremental cursor export API.

Extracts two fixed streams — ``tickets`` and ``users`` — from
``GET {base_url}/api/v2/incremental/{stream}/cursor.json`` (Zendesk's
cursor-based Incremental Exports API). The initial request carries
``start_time`` = floor of ``window.start`` in epoch seconds, derived solely
from ``ExtractWindow`` (never the wall clock); every follow-up page carries
only the ``after_cursor`` value from the previous response — never a fresh
``start_time``, which would restart the stream. Exports arrive in update-time
order, so pagination ends at ``end_of_stream: true`` or at the first record
whose ``updated_at`` reaches ``window.end``, whichever comes first. Every
record's parsed ``updated_at`` is re-checked against the exact half-open
``[start, end)`` interval (the export itself has no end parameter), rows are
deduplicated by ``id`` (first occurrence wins), ordered by ``(updated_at,
id)`` ascending, and emitted as ``pa.RecordBatch`` slices of ``_BATCH_ROWS``
rows.

-Authentication is HTTP Basic with ``"<email>/token:<api_token>"`` as the
 user part — ``base64("<email>/token:<api_token>")`` on every request. The
instance base URL, API user email, and API token come from the constructor's
``base_url``/``email``/``api_token`` arguments or the
``BALT_ZENDESK_BASE_URL``, ``BALT_ZENDESK_EMAIL``, and
``BALT_ZENDESK_API_TOKEN`` environment variables, loaded through the
``ZendeskSettings`` ``BaseSettings`` class; credentials are never hardcoded.

HTTP uses the standard library (``urllib.request``) behind an injectable
``transport=`` constructor seam, so core stays pyarrow-only and tests never
touch the network. Projection follows the declared ``StreamSpec``: undeclared
response fields (urls, ``custom_fields``, ``tags``, ``via``, …) are dropped,
and a declared field absent from a successful response raises naming stream
and field before any batch is emitted (a present JSON ``null`` is a NULL
value, not drift).
"""

import base64
import json
import logging
import math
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

from balt.connectors.zendesk.schemas import TICKETS_SPEC, USERS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "Transport",
    "TransportResponse",
    "ZendeskConnector",
    "ZendeskSettings",
]

_BASE_URL_ENV = "BALT_ZENDESK_BASE_URL"
_EMAIL_ENV = "BALT_ZENDESK_EMAIL"
_API_TOKEN_ENV = "BALT_ZENDESK_API_TOKEN"
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"
_UPDATED_AT = "updated_at"

_BY_NAME: dict[str, StreamSpec] = {spec.name: spec for spec in (TICKETS_SPEC, USERS_SPEC)}


class ZendeskSettings(BaseSettings):
    """Environment configuration for the Zendesk connector, loaded from ``BALT_ZENDESK_*``.

    ``ZendeskSettings()`` reads the environment directly with no other
    arguments; each field's description names its exact variable so IDEs
    surface the setting where operators configure integrations.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_ZENDESK_")

    base_url: str = Field(
        min_length=1,
        description=(
            "Zendesk instance base URL, e.g. https://<subdomain>.zendesk.com "
            f"(environment variable: {_BASE_URL_ENV})."
        ),
    )
    email: str = Field(
        min_length=1,
        description=(
            "Email address of the Zendesk API user whose token authenticates requests "
            f"(environment variable: {_EMAIL_ENV})."
        ),
    )
    api_token: str = Field(
        min_length=1,
        description=(
            "Zendesk API token sent as HTTP Basic '<email>/token:<token>' on every request "
            f"(environment variable: {_API_TOKEN_ENV})."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_ENV_VARS = {
    "base_url": _BASE_URL_ENV,
    "email": _EMAIL_ENV,
    "api_token": _API_TOKEN_ENV,
}


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_ZENDESK_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field_name] for field_name in missing if field_name in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Zendesk configuration: {exc}")
    if len(missing) == 1:
        override = f"pass {missing[0]}=... to the constructor or "
    else:
        override = "pass base_url=/email=/api_token= to the constructor or "
    return ValueError(f"no Zendesk configuration: {override}set {', '.join(variables)}")


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


class ZendeskConnector:
    """Extract window-bounded ticket and user streams from the incremental cursor export API.

    Configuration comes from ``base_url``/``email``/``api_token`` falling
    back to the ``BALT_ZENDESK_BASE_URL``/``BALT_ZENDESK_EMAIL``/
    ``BALT_ZENDESK_API_TOKEN`` environment variables; ``transport`` swaps the
    stdlib HTTP call for a test double.
    """

    name = "zendesk"

    def __init__(
        self,
        base_url: str | None = None,
        email: str | None = None,
        api_token: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._base_url = base_url
        self._email = email
        self._api_token = api_token
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (TICKETS_SPEC, USERS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        base_url, email, api_token = self._config()
        headers = {"Accept": "application/json", "Authorization": _basic(email, api_token)}
        # Fetch, project, and filter the whole window before building batches —
        # errors on any page or on the payload shape raise before the first one.
        rows = _fetch_rows(self._transport, base_url, headers, spec, window)
        rows.sort(key=lambda row: (row[_UPDATED_AT], row["id"]))
        return iter(_batches(rows, spec.schema))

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
                ("email", self._email),
                ("api_token", self._api_token),
            )
            if value is not None
        }
        try:
            settings = ZendeskSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.base_url.rstrip("/"), settings.email, settings.api_token


def _basic(email: str, api_token: str) -> str:
    """HTTP Basic credential for API-token auth: ``base64("<email>/token:<token>")``."""
    credential = f"{email}/token:{api_token}".encode()
    return "Basic " + base64.b64encode(credential).decode("ascii")


def _fetch_rows(
    transport: Transport,
    base_url: str,
    headers: Mapping[str, str],
    spec: StreamSpec,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Fetch, project, and window-filter every cursor page for one stream."""
    path = f"{base_url}/api/v2/incremental/{spec.name}/cursor.json"
    start_time = math.floor(window.start.timestamp())
    url = f"{path}?{urllib.parse.urlencode({'start_time': start_time})}"
    rows: list[dict[str, Any]] = []
    seen: set[Any] = set()
    while True:
        body = _get(transport, url, headers)
        payload = _payload(body, url)
        page = payload.get(spec.name)
        if not isinstance(page, list) or not all(isinstance(record, dict) for record in page):
            raise ValueError(
                f"zendesk {spec.name} export response from {url} must carry a "
                f"'{spec.name}' list of objects"
            )
        stop = False
        for record in page:
            if _UPDATED_AT not in record:
                raise _missing_field(spec.name, _UPDATED_AT)
            updated = _timestamp(spec.name, _UPDATED_AT, record[_UPDATED_AT])
            if updated >= window.end:
                stop = True  # update-time order: nothing relevant follows this record
                break
            row = _project(record, spec, updated)
            if row[_UPDATED_AT] < window.start:
                continue  # re-check the exact half-open [start, end) bounds
            if row["id"] in seen:
                continue  # incremental pages can repeat a record across a shared timestamp
            seen.add(row["id"])
            rows.append(row)
        if stop:
            return rows
        if payload.get("end_of_stream") is True:
            return rows
        cursor = payload.get("after_cursor")
        if not isinstance(cursor, str) or not cursor:
            raise ValueError(
                f"zendesk {spec.name} export response from {url} is not end of stream "
                "and carries no 'after_cursor' cursor"
            )
        url = f"{path}?{urllib.parse.urlencode({'cursor': cursor})}"


def _project(record: dict[str, Any], spec: StreamSpec, updated: datetime) -> dict[str, Any]:
    """Project one record onto the declared schema; undeclared response keys are dropped."""
    row: dict[str, Any] = {}
    for column in spec.schema:
        name = column.name
        if name == _EVENT_DATE:
            continue  # derived from updated_at below
        if name == _UPDATED_AT:
            row[name] = updated  # already parsed for the window-end early stop
            continue
        if name not in record:
            raise _missing_field(spec.name, name)
        value = record[name]
        if pa.types.is_timestamp(column.type):
            row[name] = _timestamp(spec.name, name, value)
        else:
            row[name] = value  # 'id' and the scalar fields are carried verbatim
    row[_EVENT_DATE] = updated.date()
    return row


def _missing_field(stream: str, name: str) -> ValueError:
    return ValueError(
        f"stream {stream!r}: declared field {name!r} missing from the response; "
        "the source schema has drifted (field dropped or renamed?)"
    )


def _timestamp(stream: str, column: str, value: Any) -> datetime:
    """Parse one Zendesk ISO 8601 timestamp to a microsecond-precision UTC datetime."""
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} must be an ISO 8601 timestamp string, "
            f"got {value!r}"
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


def _get(transport: Transport, url: str, headers: Mapping[str, str]) -> str:
    """One transport call; non-2xx responses become actionable errors carrying the body."""
    try:
        response = transport(url, headers)
    except urllib.error.URLError as exc:
        raise ConnectionError(f"zendesk request to {url} could not be reached: {exc}") from exc
    if not 200 <= response.status < 300:
        message = f"zendesk request to {url} failed with HTTP {response.status}"
        detail = " ".join(response.body.split())[:300]
        if detail:
            message = f"{message}: {detail}"
        raise RuntimeError(message)
    return response.body


def _payload(body: str, url: str) -> dict[str, Any]:
    try:
        parsed = json.loads(body)
    except ValueError as exc:
        raise ValueError(f"zendesk response from {url} is not valid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(
            f"zendesk response from {url} must be a JSON object, got {type(parsed).__name__}"
        )
    return parsed


def _batches(rows: list[dict[str, Any]], schema: pa.Schema) -> list[pa.RecordBatch]:
    return [
        pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=schema)
        for offset in range(0, len(rows), _BATCH_ROWS)
    ]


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
