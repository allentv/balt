"""Amplitude source connector: window-bounded raw events over the Export API.

Extracts from ``GET {host}/api/2/export?start=YYYYMMDDTHH&end=YYYYMMDDTHH``,
Amplitude's Export API, which selects whole **inclusive** UTC hours by
``server_upload_time`` and answers with a ZIP archive of gzip-compressed
JSONL files. Requests are HTTP Basic auth (``base64(api_key:secret_key)``)
against ``BALT_AMPLITUDE_HOST`` (default ``https://amplitude.com``; EU
projects use ``https://analytics.eu.amplitude.com``), with each setting also
a constructor argument that overrides the environment. Environment values
load through the ``AmplitudeSettings`` class (``pydantic-settings``), whose
field descriptions name the exact variables. HTTP, ZIP, and gzip come from
the standard library behind an injectable ``transport=`` seam, so core stays
pyarrow-only and tests never touch the network.

The window maps to consecutive inclusive hour slices derived purely from the
``ExtractWindow`` (floor of ``start`` through ceil of ``end``, never wall
clock); a 404 for a slice means the hour has no export files yet and is
empty, and the documented 365-day span limit is validated before any
request. Projection is spec-driven: an exact ``[start, end)`` re-check on
``server_upload_time`` trims each slice's hour to the window,
documented-optional fields (``user_id``, ``device_id``, ``uuid``) become
NULL when absent, ``session_id == -1`` becomes NULL, an always-present field
missing from an event raises before any batch is emitted, undeclared keys
are ignored, and ``event_properties``/``user_properties`` render as compact
JSON with sorted keys. Everything is decoded and validated first, then rows
are sorted by ``(server_upload_time, event_time, event_name, insert_id,
uuid)`` and batched at 10,000 rows, so repeated extraction of an unchanged
window is deterministic. Failures (401/403, 400, 429, 5xx, transport errors,
corrupt payloads) raise with status and response detail and never emit a
partial batch; 429 is raised, never retried in place — the orchestrator
retries the window idempotently via ``overwrite_partition``.
"""

import base64
import gzip
import io
import json
import logging
import re
import urllib.error
import urllib.parse
import urllib.request
import zipfile
import zlib
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.amplitude.schemas import EVENTS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["AmplitudeConnector", "AmplitudeSettings", "Transport", "TransportResponse"]

_EXPORT_PATH = "/api/2/export"
_HOST_ENV = "BALT_AMPLITUDE_HOST"
_API_KEY_ENV = "BALT_AMPLITUDE_API_KEY"
_SECRET_KEY_ENV = "BALT_AMPLITUDE_SECRET_KEY"
_DEFAULT_HOST = "https://amplitude.com"
_EU_HOST = "https://analytics.eu.amplitude.com"
# The Export API's documented maximum range per request.
_MAX_SPAN = timedelta(days=365)
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000


class AmplitudeSettings(BaseSettings):
    """Environment configuration for the Amplitude connector, loadable via ``AmplitudeSettings()``.

    Every field description names its ``BALT_AMPLITUDE_*`` environment
    variable so the class surfaces the exact variable in IDEs; explicit
    ``AmplitudeConnector`` constructor arguments take precedence over these
    environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_AMPLITUDE_")

    api_key: str = Field(
        description=(
            "Amplitude project API key, used as the HTTP Basic username "
            "(environment variable: BALT_AMPLITUDE_API_KEY)."
        )
    )
    secret_key: str = Field(
        description=(
            "Amplitude project secret key, used as the HTTP Basic password "
            "(environment variable: BALT_AMPLITUDE_SECRET_KEY)."
        )
    )
    host: str = Field(
        default=_DEFAULT_HOST,
        description=(
            "Amplitude API host, e.g. https://amplitude.com or the EU endpoint "
            f"{_EU_HOST} (environment variable: BALT_AMPLITUDE_HOST; defaults to "
            f"{_DEFAULT_HOST})."
        ),
    )


_ENV_VARS = {
    "api_key": _API_KEY_ENV,
    "secret_key": _SECRET_KEY_ENV,
    "host": _HOST_ENV,
}


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, raw body bytes, and headers."""

    status: int
    body: bytes
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]

_MISSING = object()

#: Source keys Amplitude documents as present only when the sender set them.
_OPTIONAL_KEYS = frozenset({"user_id", "device_id", "uuid"})

#: Export record key -> declared column (``event_date`` is derived).
_FIELD_MAP: dict[str, str] = {
    "event_time": "event_time",
    "server_upload_time": "server_upload_time",
    "event_type": "event_name",
    "user_id": "user_id",
    "device_id": "device_id",
    "uuid": "uuid",
    "session_id": "session_id",
    "platform": "platform",
    "event_properties": "event_properties",
    "user_properties": "user_properties",
    "$insert_id": "insert_id",
}
_TIMESTAMP_COLUMNS = frozenset({"event_time", "server_upload_time"})
_JSON_COLUMNS = frozenset({"event_properties", "user_properties"})

_BY_NAME: dict[str, StreamSpec] = {EVENTS_SPEC.name: EVENTS_SPEC}


class AmplitudeConnector:
    """Extract window-bounded raw events from Amplitude's Export API.

    One fixed stream (``events``) is declared up front from ``EVENTS_SPEC``.
    Configuration comes from ``api_key``/``secret_key``/``host`` falling
    back to the ``BALT_AMPLITUDE_*`` environment variables; ``transport``
    swaps the stdlib HTTP call for a test double.
    """

    name = "amplitude"

    def __init__(
        self,
        api_key: str | None = None,
        secret_key: str | None = None,
        host: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_key = api_key
        self._secret_key = secret_key
        self._host = host
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (EVENTS_SPEC,)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        api_key, secret_key, host = self._config()
        # The span guard runs before any request so an oversized window fails fast.
        slices = _hour_slices(window)
        credentials = base64.b64encode(f"{api_key}:{secret_key}".encode()).decode("ascii")
        headers = {"Authorization": f"Basic {credentials}"}
        endpoint = host.rstrip("/") + _EXPORT_PATH
        # Two-phase extract (design Decision 5): decode every slice and validate
        # every projected row first — nothing is emitted until phases 1-2 finish,
        # so any failure surfaces with zero batches.
        events: list[dict[str, Any]] = []
        for hour in slices:
            body = self._fetch(endpoint, headers, hour)
            if body is None:  # 404: no export files for this hour yet
                continue
            events.extend(_archive_events(body, hour))
        rows: list[dict[str, Any]] = []
        for event in events:
            row = _project(spec, event, window)
            if row is not None:
                rows.append(row)
        # A total order derived from the source: reruns of an unchanged window
        # produce byte-identical batches.
        rows.sort(
            key=lambda row: (
                row["server_upload_time"],
                row["event_time"],
                row["event_name"],
                row["insert_id"] or "",
                row["uuid"] or "",
            )
        )
        return iter(
            [
                pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)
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

    def _config(self) -> tuple[str, str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("api_key", self._api_key),
                ("secret_key", self._secret_key),
                ("host", self._host),
            )
            if value is not None
        }
        try:
            settings = AmplitudeSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.api_key, settings.secret_key, settings.host

    def _fetch(
        self, endpoint: str, headers: dict[str, str], hour: datetime
    ) -> bytes | None:
        """Return one hour's ZIP body, or ``None`` when the hour has no export files."""
        stamp = hour.strftime("%Y%m%dT%H")
        url = f"{endpoint}?{urllib.parse.urlencode({'start': stamp, 'end': stamp})}"
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Amplitude request to {endpoint} failed: {exc}") from exc
        if response.status == 404:
            return None  # documented meaning: no export files exist for this range
        if response.status in (401, 403):
            raise PermissionError(
                f"Amplitude authentication failed: HTTP {response.status} from {endpoint}; check "
                f"{_API_KEY_ENV} and {_SECRET_KEY_ENV}; {_error_context(response.body)}"
            )
        if response.status == 400:
            raise RuntimeError(
                f"Amplitude export rejected: HTTP 400 from {endpoint} (invalid range or the "
                f"hour's export exceeds the size limit); {_error_context(response.body)}"
            )
        if response.status == 429:
            retry_after = _header(response.headers, "Retry-After")
            wait = f"; Retry-After: {retry_after} seconds" if retry_after is not None else ""
            raise RuntimeError(
                f"Amplitude rate limit exceeded: HTTP 429 from {endpoint}{wait}; "
                f"{_error_context(response.body)} (not retried in place — the orchestrator "
                f"retries the window)"
            )
        if not 200 <= response.status < 300:
            raise RuntimeError(
                f"Amplitude export failed: HTTP {response.status} from {endpoint}; "
                f"{_error_context(response.body)}"
            )
        return response.body


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_AMPLITUDE_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Amplitude configuration: {exc}")
    if len(variables) == 1:
        missing_field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {missing_field}=... to the constructor or "
    else:
        override = "pass api_key=/secret_key= to the constructor or "
    return ValueError(f"no Amplitude configuration: {override}set {', '.join(variables)}")


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: one stdlib GET returning status, raw body, and headers."""
    request = urllib.request.Request(url, headers=dict(headers))
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return TransportResponse(
                status=response.status,
                body=response.read(),
                headers=dict(response.headers.items()),
            )
    except urllib.error.HTTPError as exc:
        return TransportResponse(
            status=exc.code,
            body=exc.read(),
            headers=dict(exc.headers.items()) if exc.headers else {},
        )


def _hour_slices(window: ExtractWindow) -> list[datetime]:
    """Derive the inclusive UTC hour slices covering ``[window.start, window.end)``.

    The Export API's ``start``/``end`` are inclusive hour stamps selected by
    ``server_upload_time``, so one request per hour bounds each payload;
    bounds come from the window only, never the wall clock.
    """
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    span = end - start
    if span > _MAX_SPAN:
        raise ValueError(
            f"Amplitude Export API accepts at most 365 days per request; window "
            f"{start.isoformat()} -> {end.isoformat()} spans {span} — extract it in "
            f"shorter windows"
        )
    first = start.replace(minute=0, second=0, microsecond=0)
    last = end.replace(minute=0, second=0, microsecond=0)
    if last != end:
        last += timedelta(hours=1)  # ceil: the final partial hour needs its own slice
    hours = int((last - first).total_seconds() // 3600)
    return [first + timedelta(hours=i) for i in range(hours)]


def _archive_events(body: bytes, hour: datetime) -> list[dict[str, Any]]:
    """Decode one hour's ZIP of gzipped JSONL members into event objects.

    Raises naming the payload failure (bad archive, corrupt gzip member, or
    malformed JSON line) — callers have not emitted anything yet.
    """
    label = hour.strftime("%Y%m%dT%H")
    try:
        archive = zipfile.ZipFile(io.BytesIO(body))
    except zipfile.BadZipFile as exc:
        raise ValueError(
            f"Amplitude export for hour {label} is not a valid ZIP archive: {exc}"
        ) from exc
    events: list[dict[str, Any]] = []
    with archive:
        for member in archive.infolist():
            if member.is_dir() or not member.filename.endswith(".gz"):
                continue
            try:
                with archive.open(member) as raw, gzip.GzipFile(fileobj=raw) as gz:
                    for number, line in enumerate(gz, start=1):
                        if not line.strip():
                            continue
                        try:
                            event = json.loads(line)
                        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                            raise ValueError(
                                f"Amplitude export hour {label} member {member.filename!r} "
                                f"line {number}: malformed JSON line: {exc}"
                            ) from exc
                        if not isinstance(event, dict):
                            raise ValueError(
                                f"Amplitude export hour {label} member {member.filename!r} "
                                f"line {number}: expected a JSON object, got "
                                f"{type(event).__name__}"
                            )
                        events.append(event)
            except (gzip.BadGzipFile, EOFError, zlib.error, OSError, zipfile.BadZipFile) as exc:
                raise ValueError(
                    f"Amplitude export hour {label} member {member.filename!r}: "
                    f"corrupt gzip member: {exc}"
                ) from exc
    return events


def _project(
    spec: StreamSpec, event: dict[str, Any], window: ExtractWindow
) -> dict[str, Any] | None:
    """Project one export event to a declared row, or ``None`` outside ``[start, end)``."""
    uploaded_value = event.get("server_upload_time", _MISSING)
    if uploaded_value is _MISSING or uploaded_value is None:
        raise ValueError(
            f"stream {spec.name!r}: declared field 'server_upload_time' (source key "
            f"'server_upload_time') is missing from the export event"
        )
    uploaded = _parse_timestamp(uploaded_value, spec.name, "server_upload_time")
    # Exact half-open trim: slices are whole inclusive hours, the window is not.
    if not (window.start <= uploaded < window.end):
        return None
    row: dict[str, Any] = {"server_upload_time": uploaded}
    for source, column in _FIELD_MAP.items():
        if column == "server_upload_time":
            continue
        value = event.get(source, _MISSING)
        if value is _MISSING or value is None:
            if source in _OPTIONAL_KEYS:
                row[column] = None
                continue
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} (source key {source!r}) "
                f"is missing from the export event"
            )
        if column in _TIMESTAMP_COLUMNS:
            row[column] = _parse_timestamp(value, spec.name, column)
        elif column == "session_id":
            if value == -1:
                row[column] = None  # Amplitude's "no session tracked" placeholder
            elif isinstance(value, bool) or not isinstance(value, int):
                raise ValueError(
                    f"stream {spec.name!r}: field {column!r} expected an integer, "
                    f"got {type(value).__name__}"
                )
            else:
                row[column] = value
        elif column in _JSON_COLUMNS:
            if not isinstance(value, dict):
                raise ValueError(
                    f"stream {spec.name!r}: field {column!r} expected a JSON object, "
                    f"got {type(value).__name__}"
                )
            row[column] = json.dumps(value, sort_keys=True, separators=(",", ":"))
        elif isinstance(value, str):
            row[column] = value
        else:
            raise ValueError(
                f"stream {spec.name!r}: field {column!r} expected a string, "
                f"got {type(value).__name__}"
            )
    row["event_date"] = uploaded.date()
    return row


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime:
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


def _header(headers: Mapping[str, str], name: str) -> str | None:
    """Case-insensitive response-header lookup."""
    wanted = name.lower()
    for key, value in headers.items():
        if key.lower() == wanted:
            return value
    return None


def _error_context(body: bytes) -> str:
    """The response body's detail, trimmed to a readable snippet."""
    snippet = " ".join(body.decode("utf-8", errors="replace").split())[:200]
    return snippet or "no response detail"
