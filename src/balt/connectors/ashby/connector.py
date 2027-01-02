"""Ashby source connector: window-bounded applications and interview schedules over HTTP.

Extracts two fixed-schema streams from the Ashby public API's JSON-RPC-style
``POST`` endpoints — ``/application.list`` (permission ``candidatesRead``) and
``/interviewSchedule.list`` (permission ``interviewsRead``) — on the host in
``BALT_ASHBY_BASE_URL`` (default ``https://api.ashbyhq.com``), authenticated
with HTTP Basic where ``BALT_ASHBY_API_KEY`` is the username and the password
is blank. Each setting is also a constructor argument that overrides the
environment; environment values load through the ``AshbySettings`` class
(``pydantic-settings``), whose field descriptions name the exact variables.

Ashby's list endpoints expose no server-side filter on ``updatedAt`` (the
window column) — request schemas carry only ``limit``, ``cursor``,
``syncToken`` and creation-time/status filters that cannot express an
updated-at window — so ``extract()`` performs a stateless full pagination
(``{"limit": N}`` on the first page, the returned ``nextCursor`` on each
follow-up until ``moreDataAvailable`` is false) and re-checks every record's
parsed ``updatedAt`` against the exact half-open ``[start, end)`` while rows
are built. The stateful ``syncToken`` incremental mode is never used: its
token would have to persist between runs, which contradicts the stateless
``ExtractWindow`` contract. Pages are fully validated before any row is
buffered, then rows are sorted ``updatedAt`` ascending with the id as
tie-breaker and emitted in batches of 10,000.

Projection is spec-driven: only declared columns are read (nested
``candidate``/``job``/``currentInterviewStage`` objects are flattened, the
``interviewEvents`` array is serialized to a deterministic JSON string),
undeclared response fields are dropped, and a declared field missing from a
successful response raises before any batch is emitted. HTTP comes from the
standard library behind an injectable ``transport=`` seam, so core stays
pyarrow-only and tests never touch the network.
"""

import base64
import json
import logging
import re
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.ashby.schemas import APPLICATIONS_SPEC, INTERVIEW_SCHEDULES_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["AshbyConnector", "AshbySettings", "AshbyStream", "Transport"]

_APPLICATIONS_PATH = "/application.list"
_SCHEDULES_PATH = "/interviewSchedule.list"
_BASE_URL_ENV = "BALT_ASHBY_BASE_URL"
_API_KEY_ENV = "BALT_ASHBY_API_KEY"
_DEFAULT_BASE_URL = "https://api.ashbyhq.com"
# Documented cap: "The maximum and default value is 100."
_PAGE_SIZE = 100
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
_WINDOW_FIELD = "updated_at"


class AshbySettings(BaseSettings):
    """Environment configuration for the Ashby connector, loadable via ``AshbySettings()``.

    Every field description names its ``BALT_ASHBY_*`` environment variable so
    the class surfaces the exact variable in IDEs; explicit ``AshbyConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_ASHBY_")

    api_key: str = Field(
        description=(
            "Ashby API key, used as the Basic auth username with a blank "
            "password (environment variable: BALT_ASHBY_API_KEY)."
        )
    )
    base_url: str = Field(
        default=_DEFAULT_BASE_URL,
        description=(
            "Ashby API host, defaults to https://api.ashbyhq.com "
            "(environment variable: BALT_ASHBY_BASE_URL)."
        ),
    )


_ENV_VARS = {
    "api_key": _API_KEY_ENV,
    "base_url": _BASE_URL_ENV,
}

#: One synchronous HTTP POST: ``(url, headers, json_body) -> (status, text)``.
Transport = Callable[[str, dict[str, str], bytes], tuple[int, str]]

_MISSING = object()


@dataclass(frozen=True, slots=True)
class AshbyStream:
    """Binds a declared stream schema to its Ashby endpoint and field mapping.

    ``path`` is the endpoint's path on the API host; ``field_map`` maps each
    schema column (except the derived ``event_date``) to the dotted path it is
    read from inside one result record; ``id_column`` names the record's
    stable id column, used as the ordering tie-breaker; ``json_columns`` are
    columns whose source value is a JSON array/object serialized to a
    deterministic string.
    """

    spec: StreamSpec
    path: str
    field_map: dict[str, str]
    id_column: str
    json_columns: frozenset[str] = frozenset()


_APPLICATIONS_FIELD_MAP: dict[str, str] = {
    "application_id": "id",
    "created_at": "createdAt",
    "updated_at": "updatedAt",
    "status": "status",
    "candidate_id": "candidate.id",
    "candidate_name": "candidate.name",
    "candidate_email": "candidate.primaryEmailAddress.value",
    "stage_id": "currentInterviewStage.id",
    "stage_title": "currentInterviewStage.title",
    "job_id": "job.id",
    "job_title": "job.title",
    "archived_at": "archivedAt",
    "archive_reason": "archiveReason",
}

_SCHEDULES_FIELD_MAP: dict[str, str] = {
    "schedule_id": "id",
    "status": "status",
    "application_id": "applicationId",
    "interview_stage_id": "interviewStageId",
    "created_at": "createdAt",
    "updated_at": "updatedAt",
    "interview_events": "interviewEvents",
}

_STREAMS: tuple[AshbyStream, ...] = (
    AshbyStream(
        spec=APPLICATIONS_SPEC,
        path=_APPLICATIONS_PATH,
        field_map=_APPLICATIONS_FIELD_MAP,
        id_column="application_id",
    ),
    AshbyStream(
        spec=INTERVIEW_SCHEDULES_SPEC,
        path=_SCHEDULES_PATH,
        field_map=_SCHEDULES_FIELD_MAP,
        id_column="schedule_id",
        json_columns=frozenset({"interview_events"}),
    ),
)
_BY_NAME: dict[str, AshbyStream] = {stream.spec.name: stream for stream in _STREAMS}


class AshbyConnector:
    """Extract window-bounded streams from Ashby's ``application.list`` API family.

    Two fixed streams (``applications`` and ``interview_schedules``) are
    declared up front from the module-level specs. Configuration comes from
    ``api_key``/``base_url`` falling back to the ``BALT_ASHBY_*`` environment
    variables; ``transport`` swaps the stdlib HTTP call for a test double.
    """

    name = "ashby"

    def __init__(
        self,
        api_key: str | None = None,
        base_url: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_key = api_key
        self._base_url = base_url
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in _STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        base_url, api_key = self._config()
        endpoint = base_url.rstrip("/") + definition.path
        credentials = base64.b64encode(f"{api_key}:".encode()).decode("ascii")
        headers = {
            "Authorization": f"Basic {credentials}",
            "Accept": "application/json; version=1",
            "Content-Type": "application/json",
        }
        return self._extract(definition, endpoint, headers, window)

    def _resolve(self, stream: str) -> AshbyStream:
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
            for name, value in (("api_key", self._api_key), ("base_url", self._base_url))
            if value is not None
        }
        try:
            settings = AshbySettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.base_url, settings.api_key

    def _extract(
        self,
        definition: AshbyStream,
        endpoint: str,
        headers: dict[str, str],
        window: ExtractWindow,
    ) -> Iterator[pa.RecordBatch]:
        spec = definition.spec
        rows: list[dict[str, Any]] = []
        cursor: str | None = None
        while True:
            body: dict[str, Any] = {"limit": _PAGE_SIZE}
            if cursor is not None:
                body["cursor"] = cursor
            payload = self._fetch(endpoint, headers, body)
            # The whole page is projected (and may raise) before any of its
            # rows join the buffer, so a failed page emits zero batches.
            rows.extend(_page_rows(definition, payload["results"], window))
            if not payload.get("moreDataAvailable"):
                break
            next_cursor = payload.get("nextCursor")
            if not isinstance(next_cursor, str) or not next_cursor:
                raise ValueError(
                    f"ashby response from {endpoint}: moreDataAvailable is true but "
                    f"no nextCursor was returned"
                )
            cursor = next_cursor
        # Order is not part of the API's contract: sort for deterministic,
        # idempotent reruns before batching.
        rows.sort(key=lambda row: (row[_WINDOW_FIELD], row[definition.id_column]))
        for start in range(0, len(rows), _BATCH_ROWS):
            yield pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)

    def _fetch(
        self,
        endpoint: str,
        headers: dict[str, str],
        body: dict[str, Any],
    ) -> dict[str, Any]:
        data = json.dumps(body).encode("utf-8")
        try:
            status, text = self._transport(endpoint, dict(headers), data)
        except urllib.error.URLError as exc:
            raise ConnectionError(f"ashby request to {endpoint} failed: {exc}") from exc
        detail = " ".join(text.split())[:200]
        if status in (401, 403):
            if status == 401:
                hint = f"; set {_API_KEY_ENV}"
            elif "missing_endpoint_permission" in text:
                hint = "; the API key lacks this endpoint's permission"
            else:
                hint = f"; check {_API_KEY_ENV} (invalid or deactivated key)"
            raise PermissionError(
                f"ashby request failed: HTTP {status} from {endpoint}: {detail}{hint}"
            )
        if not 200 <= status < 300:
            raise RuntimeError(f"ashby request failed: HTTP {status} from {endpoint}: {detail}")
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"ashby returned malformed JSON from {endpoint} (HTTP {status}): {exc}"
            ) from exc
        if not isinstance(payload, dict):
            raise ValueError(
                f"ashby response from {endpoint} (HTTP {status}) is not the expected "
                f"JSON object"
            )
        if payload.get("success") is False:
            raise ValueError(
                f"ashby {endpoint} reported failure (HTTP {status}): "
                f"{_error_messages(payload.get('errors'))}"
            )
        if not isinstance(payload.get("results"), list):
            raise ValueError(
                f"ashby response from {endpoint} (HTTP {status}) is not the expected "
                f"JSON object with a 'results' list"
            )
        return payload


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_ASHBY_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Ashby configuration: {exc}")
    if len(variables) == 1:
        field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {field}=... to the constructor or "
    else:
        override = "pass api_key=/base_url= to the constructor or "
    return ValueError(f"no Ashby configuration: {override}set {', '.join(variables)}")


def _stdlib_transport(url: str, headers: dict[str, str], body: bytes) -> tuple[int, str]:
    """Default transport: one stdlib POST returning ``(status, body)``."""
    request = urllib.request.Request(url, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, response.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def _error_messages(errors: Any) -> str:
    """Join Ashby ``errors[]`` entries into one message (codes surface verbatim)."""
    if not isinstance(errors, list) or not errors:
        return "no error details reported"
    parts: list[str] = []
    for error in errors:
        if not isinstance(error, dict):
            parts.append(str(error))
            continue
        if isinstance(error.get("code"), str):
            parts.append(error["code"])
        messages = error.get("messages")
        if isinstance(messages, list):
            parts.extend(str(message) for message in messages)
        elif error.get("message") is not None:
            parts.append(str(error["message"]))
    return "; ".join(parts) if parts else "no error details reported"


def _page_rows(
    definition: AshbyStream, results: list[Any], window: ExtractWindow
) -> list[dict[str, Any]]:
    """Project one page of records to declared rows with an exact ``[start, end)`` filter."""
    spec = definition.spec
    for record in results:
        if not isinstance(record, dict):
            raise ValueError(
                f"stream {spec.name!r}: expected object records in the Ashby response, "
                f"got {type(record).__name__}"
            )
    for column, path in definition.field_map.items():
        if results and all(_lookup(record, path) is _MISSING for record in results):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} is missing from the "
                f"Ashby response (dropped or renamed?)"
            )
    rows: list[dict[str, Any]] = []
    for record in results:
        row: dict[str, Any] = {}
        for column, path in definition.field_map.items():
            value = _lookup(record, path)
            if value is _MISSING or value is None:
                row[column] = None
            elif isinstance(spec.schema.field(column).type, pa.TimestampType):
                row[column] = _parse_timestamp(value, spec.name, column)
            elif column in definition.json_columns:
                row[column] = json.dumps(value, sort_keys=True, separators=(",", ":"))
            elif isinstance(value, str):
                row[column] = value
            else:
                raise ValueError(
                    f"stream {spec.name!r}: field {column!r} expected a string, "
                    f"got {type(value).__name__}"
                )
        updated = row.get(_WINDOW_FIELD)
        if updated is None or not (window.start <= updated < window.end):
            continue
        row["event_date"] = updated.date()
        rows.append(row)
    return rows


def _lookup(record: Any, path: str) -> Any:
    """Resolve a dotted path in one record; return ``_MISSING`` when a key is absent.

    A null ancestor (e.g. ``"candidate": null``) resolves to ``None`` — the
    field is present as null, not absent, so record-level nullability never
    counts as schema drift.
    """
    node = record
    for part in path.split("."):
        if node is None:
            return None
        if not isinstance(node, dict) or part not in node:
            return _MISSING
        node = node[part]
    return node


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
