"""Mailgun source connector: window-bounded events and messages over Mailgun's Logs-adjacent list APIs.

Extracts two fixed streams:

- ``events`` from ``GET {api_base}/v3/{domain}/events`` with
  ``begin=<floor(start) epoch s>``, ``end=<ceil(end) epoch s>``,
  ``ascending=yes``, ``limit=300`` (the documented maximum page size).
- ``messages`` from ``GET {api_base}/v3/{domain}/messages`` with the same
  second-padded ``begin``/``end`` and a fixed ``limit`` page size.

Requests authenticate with HTTP Basic username ``api`` and the API key as
password — Mailgun's documented mechanism — so the key never appears in a
URL or query string. Configuration comes from ``api_key``/``domain``/
``api_base`` constructor arguments falling back to the ``BALT_MAILGUN_API_KEY``,
``BALT_MAILGUN_DOMAIN``, and ``BALT_MAILGUN_API_BASE`` environment variables
(EU regions set ``BALT_MAILGUN_API_BASE=https://api.eu.mailgun.net``).
HTTP comes from the standard library behind an injectable ``transport=`` seam,
so core stays pyarrow-only and tests never touch the network.

The window maps to ``begin``/``end`` derived purely from the ``ExtractWindow``
(never wall clock), padded to whole seconds so no in-window record is excluded
server-side. Because the API treats the bounds inclusively, every item's
fractional ``timestamp`` is re-checked client-side against ``[start, end)``,
so boundary semantics never depend on the API. Extraction is two-phase:
pages are fetched and followed via ``paging.next`` (issued verbatim, never
looped on a repeated URL), then every declared column is validated across the
fetched records — a column absent from every record raises with zero batches —
then rows are projected spec-driven (undeclared fields dropped, nested
``message.headers`` flattened), window-filtered, ordered by ``(timestamp, id)``
ascending, and batched at 10,000 rows so repeated extraction of an unchanged
domain is deterministic. Non-2xx responses raise ``MailgunAPIError`` with
status, endpoint, and the API's own error message; malformed payloads raise
``ValueError``; ``urllib`` failures become chained ``ConnectionError``.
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

from balt.connectors.mailgun.schemas import EVENTS_SPEC, MESSAGES_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "MailgunAPIError",
    "MailgunConnector",
    "MailgunSettings",
    "Transport",
    "TransportResponse",
]

_API_KEY_ENV = "BALT_MAILGUN_API_KEY"
_DOMAIN_ENV = "BALT_MAILGUN_DOMAIN"
_API_BASE_ENV = "BALT_MAILGUN_API_BASE"
_DEFAULT_API_BASE = "https://api.mailgun.net"
# Documented maximum page sizes for the two endpoints.
_EVENTS_LIMIT = 300
_MESSAGES_LIMIT = 100
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000


class MailgunSettings(BaseSettings):
    """Environment configuration for the Mailgun connector, loadable via ``MailgunSettings()``.

    Every field description names its ``BALT_MAILGUN_*`` environment variable so
    the class surfaces the exact variable in IDEs; explicit ``MailgunConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_MAILGUN_")

    api_key: str = Field(
        description=(
            "Mailgun private API key used for Basic authentication as user 'api' "
            f"(environment variable: {_API_KEY_ENV})."
        )
    )
    domain: str = Field(
        description=(
            "Mailgun sending domain the events/messages belong to, e.g. example.com "
            f"(environment variable: {_DOMAIN_ENV})."
        )
    )
    api_base: str = Field(
        default=_DEFAULT_API_BASE,
        description=(
            "Mailgun API base URL, default https://api.mailgun.net; EU regions use "
            f"https://api.eu.mailgun.net (environment variable: {_API_BASE_ENV})."
        ),
    )


_ENV_VARS = {
    "api_key": _API_KEY_ENV,
    "domain": _DOMAIN_ENV,
    "api_base": _API_BASE_ENV,
}


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


class MailgunAPIError(RuntimeError):
    """A non-2xx Mailgun response: carries status, endpoint, and the API's message."""


_MISSING = object()

#: Declared column -> dotted path into the API item (nested payload values
#: such as ``message.headers.from`` flatten onto their declared columns).
_EVENTS_FIELDS: dict[str, tuple[str, ...]] = {
    "id": ("id",),
    "event": ("event",),
    "timestamp": ("timestamp",),
    "recipient": ("recipient",),
    "from_address": ("message", "headers", "from"),
    "subject": ("message", "headers", "subject"),
    "severity": ("severity",),
    "tags": ("tags",),
}

_MESSAGES_FIELDS: dict[str, tuple[str, ...]] = {
    "id": ("id",),
    "event": ("event",),
    "timestamp": ("timestamp",),
    "recipient": ("recipient",),
    "from_address": ("message", "headers", "from"),
    "subject": ("message", "headers", "subject"),
    "method": ("method",),
    "severity": ("severity",),
    "storage_url": ("storage", "url"),
}


@dataclass(frozen=True, slots=True)
class _StreamPlan:
    """Per-stream request shape: endpoint segment, query params, field map."""

    path: str
    params: Mapping[str, str]
    fields: Mapping[str, tuple[str, ...]]


_BY_NAME: dict[str, StreamSpec] = {EVENTS_SPEC.name: EVENTS_SPEC, MESSAGES_SPEC.name: MESSAGES_SPEC}
_PLANS: dict[str, _StreamPlan] = {
    "events": _StreamPlan(
        path="events",
        params={"ascending": "yes", "limit": str(_EVENTS_LIMIT)},
        fields=_EVENTS_FIELDS,
    ),
    "messages": _StreamPlan(
        path="messages",
        params={"limit": str(_MESSAGES_LIMIT)},
        fields=_MESSAGES_FIELDS,
    ),
}


class MailgunConnector:
    """Extract window-bounded ``events`` and ``messages`` from the Mailgun API.

    Two fixed streams are declared up front from ``EVENTS_SPEC`` and
    ``MESSAGES_SPEC``. Configuration comes from ``api_key``/``domain``/
    ``api_base`` falling back to the ``BALT_MAILGUN_*`` environment variables;
    ``transport`` swaps the stdlib HTTP call for a test double.
    """

    name = "mailgun"

    def __init__(
        self,
        api_key: str | None = None,
        domain: str | None = None,
        api_base: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_key = api_key
        self._domain = domain
        self._api_base = api_base
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (EVENTS_SPEC, MESSAGES_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        api_key, domain, api_base = self._config()
        plan = _PLANS[spec.name]
        endpoint = f"{api_base.rstrip('/')}/v3/{domain}/{plan.path}"
        params = {
            "begin": str(math.floor(window.start.astimezone(UTC).timestamp())),
            "end": str(math.ceil(window.end.astimezone(UTC).timestamp())),
            **plan.params,
        }
        url = f"{endpoint}?{urllib.parse.urlencode(params)}"
        # Mailgun's documented auth: HTTP Basic with username "api".
        credentials = base64.b64encode(f"api:{api_key}".encode()).decode("ascii")
        headers = {"Authorization": f"Basic {credentials}", "Accept": "application/json"}
        return self._extract(spec, plan, endpoint, headers, window, url)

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
                ("api_key", self._api_key),
                ("domain", self._domain),
                ("api_base", self._api_base),
            )
            if value is not None
        }
        try:
            settings = MailgunSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.api_key, settings.domain, settings.api_base

    def _extract(
        self,
        spec: StreamSpec,
        plan: _StreamPlan,
        endpoint: str,
        headers: dict[str, str],
        window: ExtractWindow,
        url: str,
    ) -> Iterator[pa.RecordBatch]:
        # Phase 1: follow paging.next verbatim, collecting every item.
        items: list[dict[str, Any]] = []
        seen: set[str] = set()
        next_url: str | None = url
        while next_url is not None:
            if next_url in seen:
                break  # never loop on a repeated paging.next URL
            seen.add(next_url)
            payload = self._fetch(next_url, endpoint, headers)
            items.extend(payload["items"])
            paging = payload.get("paging")
            candidate = paging.get("next") if isinstance(paging, dict) else None
            next_url = candidate if isinstance(candidate, str) and candidate else None
        # Phase 2: validate declared columns across the fetched records before
        # anything is emitted (absent -> ValueError with zero batches).
        for column, path in plan.fields.items():
            if items and all(not _has_path(item, path) for item in items):
                raise ValueError(
                    f"stream {spec.name!r}: declared field {column!r} is missing from the "
                    f"Mailgun response (dropped or renamed?)"
                )
        # Phase 3: project, re-check [start, end), order, batch.
        rows: list[dict[str, Any]] = []
        for item in items:
            row = _project(spec, plan.fields, item)
            timestamp = row["timestamp"]
            if timestamp is None or not (window.start <= timestamp < window.end):
                continue
            row["event_date"] = timestamp.date()
            rows.append(row)
        # Page arrival order is not contractual: sort so reruns are identical.
        rows.sort(key=lambda row: (row["timestamp"], row["id"]))
        for offset in range(0, len(rows), _BATCH_ROWS):
            yield pa.RecordBatch.from_pylist(
                rows[offset : offset + _BATCH_ROWS], schema=spec.schema
            )

    def _fetch(
        self, url: str, endpoint: str, headers: dict[str, str]
    ) -> dict[str, Any]:
        """Return one decoded page; raise with status/endpoint/parse context on failure."""
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"mailgun connection failed: {exc}") from exc
        if not 200 <= response.status < 300:
            context = _error_context(response.body)
            if response.status == 401:
                context = f"check {_API_KEY_ENV}; {context}"
            raise MailgunAPIError(
                f"Mailgun request failed: HTTP {response.status} from {endpoint}; {context}"
            )
        try:
            payload = json.loads(response.body)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"Mailgun returned malformed JSON from {endpoint}: {exc}"
            ) from exc
        if (
            not isinstance(payload, dict)
            or not isinstance(payload.get("items"), list)
            or not all(isinstance(item, dict) for item in payload["items"])
        ):
            raise ValueError(
                f"Mailgun response from {endpoint} is not the expected JSON object "
                f"with an 'items' list"
            )
        return payload


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_MAILGUN_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field_name] for field_name in missing if field_name in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Mailgun configuration: {exc}")
    if len(variables) == 1:
        missing_field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {missing_field}=... to the constructor or "
    else:
        override = "pass api_key=/domain= to the constructor or "
    return ValueError(f"no Mailgun configuration: {override}set {', '.join(variables)}")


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


def _error_context(body: str) -> str:
    """The response's Mailgun ``message`` context, falling back to a body snippet."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        payload = None
    if isinstance(payload, dict) and isinstance(payload.get("message"), str):
        return payload["message"]
    snippet = " ".join(body.split())[:200]
    return snippet if snippet else "no response body"


def _has_path(item: dict[str, Any], path: tuple[str, ...]) -> bool:
    """Whether every step of ``path`` exists in ``item`` (null counts as present)."""
    node: Any = item
    for key in path:
        if not isinstance(node, dict) or key not in node:
            return False
        node = node[key]
    return True


def _lookup(item: dict[str, Any], path: tuple[str, ...]) -> Any:
    """Value at the dotted ``path``, or ``None`` when any step is absent."""
    node: Any = item
    for key in path:
        if not isinstance(node, dict):
            return None
        node = node.get(key, _MISSING)
        if node is _MISSING:
            return None
    return node


def _project(
    spec: StreamSpec, fields: Mapping[str, tuple[str, ...]], item: dict[str, Any]
) -> dict[str, Any]:
    """Project one API item onto the declared columns; undeclared fields are dropped."""
    row: dict[str, Any] = {}
    for column, path in fields.items():
        value = _lookup(item, path)
        if value is None:
            row[column] = None
            continue
        field_type = spec.schema.field(column).type
        if isinstance(field_type, pa.TimestampType):
            row[column] = _parse_epoch(value, spec.name, column)
        elif column == "tags":
            row[column] = _encode_tags(value, spec.name)
        elif isinstance(value, str):
            row[column] = value
        else:
            raise ValueError(
                f"stream {spec.name!r}: field {column!r} expected a string, "
                f"got {type(value).__name__}"
            )
    return row


def _encode_tags(value: Any, stream: str) -> str:
    """Tags arrive as a JSON array; store them as a compact JSON array string."""
    if isinstance(value, list):
        return json.dumps(value, separators=(",", ":"))
    if isinstance(value, str):
        return value
    raise ValueError(
        f"stream {stream!r}: field 'tags' expected a list of tags, "
        f"got {type(value).__name__}"
    )


def _parse_epoch(value: Any, stream: str, column: str) -> datetime:
    """Parse fractional epoch seconds to a tz-aware UTC microsecond timestamp."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected epoch seconds, "
            f"got {type(value).__name__}"
        )
    try:
        return datetime.fromtimestamp(float(value), tz=UTC)
    except (OverflowError, OSError) as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} has an unparseable epoch "
            f"timestamp {value!r}"
        ) from exc
