"""Mixpanel source connector: window-bounded raw events over the Raw Event Export API.

Endpoint: ``GET {host}/api/2.0/export?from_date=YYYY-MM-DD&to_date=YYYY-MM-DD&
time_in_ms=true&project_id=<id>`` — Mixpanel's Raw Event Export, which takes an
**inclusive** ``yyyy-mm-dd`` day range and answers with JSONL (one raw event
object per line). Requests are HTTP Basic auth with the project service
account's username and secret; ``project_id`` is always sent as a query
parameter (required for service accounts). The host defaults to
``https://data.mixpanel.com``; EU/India residency projects set
``BALT_MIXPANEL_HOST``. Every setting is also a constructor argument that
overrides the environment, loaded through the ``MixpanelSettings``
``pydantic-settings`` class whose field descriptions name the exact
variables. HTTP and JSONL parsing are the standard library behind an
injectable ``transport=`` seam, so core stays pyarrow-only and tests never
touch the network.

The window maps to an inclusive day range derived purely from the
``ExtractWindow`` (UTC calendar dates of ``start``/``end``, never wall clock,
over-fetching the boundary days); ``time_in_ms=true`` makes
``properties.time`` exact milliseconds, and every event is re-checked
client-side against the half-open ``[start, end)`` interval (ms epoch ->
tz-aware UTC), so date-range inclusivity and pre-2023 projects' time zone
never leak into the contract. Two-phase extract (design Decision 5): the body
is parsed line by line first — a malformed line raises before any batch
exists — then every declared field is validated (a missing ``event``,
``time``, ``distinct_id``, or ``$insert_id`` raises naming stream and field
with zero batches; ``$session_id`` is documented optional and maps to NULL;
undeclared properties never widen the schema), rows are filtered, sorted by
``(time, insert_id, event, distinct_id)``, and emitted in batches of 10,000,
so reruns of an unchanged window are deterministic. Failures (401/403, 400,
429, 5xx, transport errors, malformed JSONL) raise with status and response
detail and never emit a partial batch; 429 is raised, never retried in place
— the orchestrator retries the window idempotently via
``overwrite_partition``.
"""

import base64
import json
import logging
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

from balt.connectors.mixpanel.schemas import EVENTS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["MixpanelConnector", "MixpanelSettings", "Transport", "TransportResponse"]

_EXPORT_PATH = "/api/2.0/export"
_ENV_PREFIX = "BALT_MIXPANEL_"
_USERNAME_ENV = _ENV_PREFIX + "USERNAME"
_SECRET_ENV = _ENV_PREFIX + "SECRET"
_PROJECT_ID_ENV = _ENV_PREFIX + "PROJECT_ID"
_HOST_ENV = _ENV_PREFIX + "HOST"
_DEFAULT_HOST = "https://data.mixpanel.com"
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MISSING = object()


class MixpanelSettings(BaseSettings):
    """Environment configuration for the Mixpanel connector, loadable via ``MixpanelSettings()``.

    Every field description names its ``BALT_MIXPANEL_*`` environment
    variable so the class surfaces the exact variable in IDEs; explicit
    ``MixpanelConnector`` constructor arguments take precedence over these
    environment values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    username: str = Field(
        description=(
            "Mixpanel project service account username, used as the HTTP Basic "
            f"user (environment variable: {_USERNAME_ENV})."
        )
    )
    secret: str = Field(
        description=(
            "Mixpanel project service account secret, used as the HTTP Basic "
            f"password (environment variable: {_SECRET_ENV})."
        )
    )
    project_id: str = Field(
        description=(
            "Mixpanel project id, sent as the required 'project_id' query "
            f"parameter (environment variable: {_PROJECT_ID_ENV})."
        )
    )
    host: str = Field(
        default=_DEFAULT_HOST,
        description=(
            "Mixpanel data-residency host, e.g. https://data.mixpanel.com (US), "
            "https://data-eu.mixpanel.com (EU), or https://data-in.mixpanel.com "
            f"(India) (environment variable: {_HOST_ENV}; defaults to "
            f"{_DEFAULT_HOST})."
        ),
    )


_ENV_VARS = {
    "username": _USERNAME_ENV,
    "secret": _SECRET_ENV,
    "project_id": _PROJECT_ID_ENV,
    "host": _HOST_ENV,
}


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]

_BY_NAME: dict[str, StreamSpec] = {EVENTS_SPEC.name: EVENTS_SPEC}


class MixpanelConnector:
    """Extract window-bounded raw events from Mixpanel's Raw Event Export API.

    One fixed stream (``events``) is declared up front from ``EVENTS_SPEC``.
    Configuration comes from ``username``/``secret``/``project_id``/``host``
    falling back to the ``BALT_MIXPANEL_*`` environment variables;
    ``transport`` swaps the stdlib HTTP call for a test double.
    """

    name = "mixpanel"

    def __init__(
        self,
        username: str | None = None,
        secret: str | None = None,
        project_id: str | None = None,
        host: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._username = username
        self._secret = secret
        self._project_id = project_id
        self._host = host
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (EVENTS_SPEC,)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        username, secret, project_id, host = self._config()
        url = _export_url(host, project_id, window)
        headers = {"Authorization": _basic_auth(username, secret)}
        # Two-phase extract (design Decision 5): decode and validate the whole
        # response first — a malformed line, a missing declared field, or an
        # HTTP failure surfaces before any batch exists.
        body = self._request(url, headers)
        events = _parse_jsonl(body)
        rows: list[dict[str, Any]] = []
        for event in events:
            row = _project(spec, event)
            # Exact half-open trim: the fetched day range is inclusive.
            if window.start <= row["time"] < window.end:
                rows.append(row)
        # A total order derived from the source: reruns of an unchanged window
        # produce byte-identical batches.
        rows.sort(
            key=lambda row: (row["time"], row["insert_id"], row["event"], row["distinct_id"])
        )
        return iter(
            [
                pa.RecordBatch.from_pylist(
                    rows[offset : offset + _BATCH_ROWS], schema=spec.schema
                )
                for offset in range(0, len(rows), _BATCH_ROWS)
            ]
        )

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str, str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("username", self._username),
                ("secret", self._secret),
                ("project_id", self._project_id),
                ("host", self._host),
            )
            if value is not None
        }
        try:
            settings = MixpanelSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.username, settings.secret, settings.project_id, settings.host

    def _request(self, url: str, headers: Mapping[str, str]) -> str:
        """Fetch ``url`` through the transport seam; return a 2xx response's body."""
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Mixpanel request to {url} failed: {exc}") from exc
        if response.status in (401, 403):
            raise PermissionError(
                f"Mixpanel authentication failed: HTTP {response.status} from {url}; check "
                f"{_USERNAME_ENV} and {_SECRET_ENV} (project service account) and "
                f"{_PROJECT_ID_ENV}; {_error_context(response.body)}"
            )
        if response.status == 400:
            raise RuntimeError(
                f"Mixpanel export rejected: HTTP 400 from {url} (bad date format?); "
                f"{_error_context(response.body)}"
            )
        if response.status == 429:
            raise RuntimeError(
                f"Mixpanel rate limit exceeded: HTTP 429 from {url}; "
                f"{_error_context(response.body)} (not retried in place — the orchestrator "
                f"retries the window)"
            )
        if not 200 <= response.status < 300:
            raise RuntimeError(
                f"Mixpanel export failed: HTTP {response.status} from {url}; "
                f"{_error_context(response.body)}"
            )
        return response.body


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_MIXPANEL_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Mixpanel configuration: {exc}")
    if len(variables) == 1:
        missing_field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {missing_field}=... to the constructor or "
    else:
        override = "pass username=/secret=/project_id= to the constructor or "
    return ValueError(f"no Mixpanel configuration: {override}set {', '.join(variables)}")


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: one stdlib GET returning status, body, and headers.

    No ``Accept-Encoding`` header is set, so the body arrives as plain JSONL.
    """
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


def _basic_auth(username: str, secret: str) -> str:
    credentials = base64.b64encode(f"{username}:{secret}".encode()).decode("ascii")
    return f"Basic {credentials}"


def _export_url(host: str, project_id: str, window: ExtractWindow) -> str:
    """Build the export URL: inclusive UTC day range from the window only.

    ``from_date``/``to_date`` are the UTC calendar dates of the window bounds
    (over-fetching the boundary days); the exact ``[start, end)`` trim happens
    client-side. ``limit`` is never sent — it caps at 100,000 and would
    silently truncate (design Decision 4).
    """
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    query = urllib.parse.urlencode(
        {
            "from_date": start.date().isoformat(),
            "to_date": end.date().isoformat(),
            "time_in_ms": "true",
            "project_id": project_id,
        }
    )
    return f"{host.rstrip('/')}{_EXPORT_PATH}?{query}"


def _parse_jsonl(body: str) -> list[dict[str, Any]]:
    """Decode a JSONL response: one JSON object per line, blank lines skipped.

    Raises naming the malformed line — callers have not emitted anything yet.
    """
    events: list[dict[str, Any]] = []
    for number, line in enumerate(body.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"Mixpanel export: line {number} is not valid JSON: {exc}"
            ) from exc
        if not isinstance(event, dict):
            raise ValueError(
                f"Mixpanel export: line {number} expected a JSON object, got "
                f"{type(event).__name__}"
            )
        events.append(event)
    return events


def _project(spec: StreamSpec, event: dict[str, Any]) -> dict[str, Any]:
    """Project one raw export event onto the declared schema.

    Declared fields documented as always present (``event``, ``time``,
    ``distinct_id``, ``$insert_id``) raise naming the stream and field when
    absent — never NULL-filled; ``$session_id`` is documented optional and
    maps to NULL; undeclared properties are carried only inside the compact
    JSON ``properties`` column (design Decision 6).
    """
    name = _required_str(spec, event, "event", "event")
    properties = event.get("properties", _MISSING)
    if properties is _MISSING or not isinstance(properties, dict):
        raise ValueError(
            f"stream {spec.name!r}: declared field 'properties' is missing or not a "
            f"JSON object in the exported event"
        )
    time_value = properties.get("time", _MISSING)
    if time_value is _MISSING or time_value is None:
        raise ValueError(
            f"stream {spec.name!r}: declared field 'time' (source key "
            f"'properties.time') is missing from the exported event"
        )
    moment = _parse_ms(spec.name, time_value)
    distinct_id = _required_str(spec, properties, "distinct_id", "properties.distinct_id")
    insert_id = _required_str(spec, properties, "insert_id", "properties.$insert_id")
    session_id: str | None = properties.get("$session_id")
    if session_id is not None and not isinstance(session_id, str):
        raise ValueError(
            f"stream {spec.name!r}: field 'session_id' expected a string, got "
            f"{type(session_id).__name__}"
        )
    return {
        "event": name,
        "time": moment,
        "distinct_id": distinct_id,
        "insert_id": insert_id,
        "session_id": session_id,
        # Canonical rendering: byte-stable across runs, undeclared keys inside.
        "properties": json.dumps(properties, sort_keys=True, separators=(",", ":")),
        "event_date": moment.date(),
    }


def _required_str(
    spec: StreamSpec, source: Mapping[str, Any], column: str, source_key: str
) -> str:
    value = source.get(source_key.split(".")[-1], _MISSING)
    if value is _MISSING or value is None:
        raise ValueError(
            f"stream {spec.name!r}: declared field {column!r} (source key "
            f"{source_key!r}) is missing from the exported event"
        )
    if not isinstance(value, str):
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} expected a string, got "
            f"{type(value).__name__}"
        )
    return value


def _parse_ms(stream: str, value: Any) -> datetime:
    """Convert a ``time_in_ms=true`` epoch timestamp to tz-aware UTC, exactly.

    Integer milliseconds go through ``timedelta`` so no float rounding can
    shift the microsecond timestamp.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(
            f"stream {stream!r}: field 'time' expected a millisecond epoch timestamp, "
            f"got {type(value).__name__}"
        )
    try:
        return _EPOCH + timedelta(milliseconds=value)
    except (OverflowError, ValueError) as exc:
        raise ValueError(
            f"stream {stream!r}: field 'time' has an out-of-range epoch value {value!r}"
        ) from exc


def _error_context(body: str) -> str:
    """The response body's detail, trimmed to a readable snippet."""
    snippet = " ".join(body.split())[:200]
    return snippet or "no response detail"
